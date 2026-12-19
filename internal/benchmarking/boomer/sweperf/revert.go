// Copyright 2026 The Agent Substrate Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package sweperf

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/benchmarking/boomer/boomerutil"
	"go.ate.dev/substrate/internal/benchmarking/boomer/dynconfig"
	bmetrics "go.ate.dev/substrate/internal/benchmarking/boomer/metrics"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

const (
	episodeResetRecreate = "recreate"
	episodeResetRevert   = "revert"

	revertActorMetric = "RevertActor"
	crashCountMetric  = "CrashCount"

	maxConsecutiveResumeFailures = 3

	faultTierBeforeEpisode = "tier1_before_episode"
	faultTierPolicy        = "tier2_policy"
	faultTierDuringEpisode = "tier3_during_episode"
)

// errJobExit marks an async /status reply whose in-sandbox job failed or
// exited non-zero.
var errJobExit = errors.New("job exec failed")

func resolveEpisodeReset(k knobs) string {
	if k.EpisodeReset == "" {
		return episodeResetRecreate
	}
	return k.EpisodeReset
}

func resolveLifecycleMode(k knobs) string {
	if k.LifecycleMode == "" {
		return dynconfig.LifecycleModeAsync
	}
	return k.LifecycleMode
}

func validateEpisodeReset(k knobs) error {
	reset := resolveEpisodeReset(k)
	switch reset {
	case episodeResetRecreate:
		if k.LifecycleMode == dynconfig.LifecycleModeNone {
			return fmt.Errorf("sweperf does not support lifecycle_mode %q with sweperf_episode_reset %q: every cycle ends in a suspend", k.LifecycleMode, episodeResetRecreate)
		}
	case episodeResetRevert:
		if k.LifecycleMode != dynconfig.LifecycleModeNone {
			return fmt.Errorf("sweperf_episode_reset %q requires lifecycle_mode %q: suspending between cycles advances the durable snapshot past the golden snapshot", episodeResetRevert, dynconfig.LifecycleModeNone)
		}
	default:
		return fmt.Errorf("invalid sweperf_episode_reset %q: must be %q or %q", k.EpisodeReset, episodeResetRecreate, episodeResetRevert)
	}
	return nil
}

func isPolicyError(err error) bool {
	return errors.Is(err, errSyncExit) || errors.Is(err, errJobExit)
}

// effectiveEpisodeReset returns the episode reset mode snapshotted for u,
// falling back to live dynconfig when u was built directly in a test.
func (u *sweperfUser) effectiveEpisodeReset() string {
	if u.episodeReset != "" {
		return u.episodeReset
	}
	if u.cfg != nil {
		return resolveEpisodeReset(dynconfig.Get[knobs](u.cfg.Dyn))
	}
	return episodeResetRecreate
}

// effectiveLifecycleMode returns the lifecycle mode snapshotted for u,
// falling back to live dynconfig when u was built directly in a test.
func (u *sweperfUser) effectiveLifecycleMode() string {
	if u.lifecycleMode != "" {
		return u.lifecycleMode
	}
	if u.cfg != nil {
		return resolveLifecycleMode(dynconfig.Get[knobs](u.cfg.Dyn))
	}
	return dynconfig.LifecycleModeAsync
}

// episodeNum returns u's 1-based episode index, defaulting to 1 when zero.
func (u *sweperfUser) episodeNum() int {
	if u.episode <= 0 {
		return 1
	}
	return u.episode
}

// episodeID identifies one episode on an actor as "<actor>#<episode>".
func (u *sweperfUser) episodeID() string {
	return fmt.Sprintf("%s#%d", u.actorName, u.episodeNum())
}

// handleResumeFailure records metrics and state for a non-canceled ResumeActor
// failure, marking the actor for replacement on terminal or persistent errors.
func (u *sweperfUser) handleResumeFailure(cycleNum int, resumeStart time.Time, res resumeOutcome) {
	tier := faultTierDuringEpisode
	if cycleNum == 1 {
		tier = faultTierBeforeEpisode
	}
	u.loopFailed = true
	u.loopRetries++
	u.capacityRetries += res.retries
	u.noteFailure("resume", cycleNum, tier)

	switch boomerutil.ClassifyLifecycleFailure(res.err) {
	case boomerutil.ReplaceNow:
		u.aborted = true
		u.needsReplace = true
	case boomerutil.ReplaceIfPersistent:
		u.consecutiveResumeFailures++
		if u.consecutiveResumeFailures >= maxConsecutiveResumeFailures {
			u.aborted = true
			u.needsReplace = true
		}
	case boomerutil.RetryLater:
	}

	bmetrics.RecordFailure(derivedMetricMethod, resumeToFirstExecMetric, u.userClass,
		time.Since(resumeStart), "ResumeActor failed")
	slog.Error("ResumeActor failed in step",
		slog.String("actor", u.actorName),
		slog.String("episode_id", u.episodeID()),
		slog.String("fault_tier", tier),
		slog.Int("cycle", cycleNum),
		slog.Int("resume_retries", res.retries),
		slog.Bool("gave_up", res.gaveUp),
		slog.Float64("wall_ms", boomerutil.MsFloat(time.Since(resumeStart))),
	)
}

// revert calls RevertActor through boomerutil.RetryOnConflict and records only
// the final attempt on RevertActor and RevertActor_rtt. A canceled context
// records no metrics and leaves u.reverted false.
func (u *sweperfUser) revert(ctx context.Context) (time.Duration, bool) {
	start := time.Now()
	var (
		attempts      int
		latency       time.Duration
		clientLatency time.Duration
		source        string
	)
	err := boomerutil.RetryOnConflict(ctx, func() error {
		attempts++
		var callErr error
		latency, clientLatency, source, callErr = u.timedCall(ctx, revertActorMetric, func(callCtx context.Context, tr *metadata.MD) error {
			_, err := u.cfg.APIStub.RevertActor(callCtx, &ateapi.RevertActorRequest{
				Actor: u.ref(),
			}, grpc.Trailer(tr))
			return err
		})
		return callErr
	})
	wall := time.Since(start)
	if canceled(ctx) {
		return wall, false
	}

	u.recordRPC(revertActorMetric, latency, clientLatency, source, err, true)
	u.reverted = true
	u.revertDur = latency
	if attempts > 1 {
		u.revertDur = wall
	}
	if err != nil {
		u.loopFailed = true
		u.noteFailure("revert", u.cycleIndex, faultTierDuringEpisode)
		u.needsReplace = true
		slog.Error("RevertActor failed",
			slog.String("actor", u.actorName),
			slog.String("episode_id", u.episodeID()),
			slog.String("fault_tier", faultTierDuringEpisode),
			slog.Int("attempts", attempts),
			slog.String("err", err.Error()),
		)
		return wall, false
	}
	return wall, true
}

// resetForNextEpisode clears all per-episode fields so u can run the next
// episode on the same reverted actor.
func (u *sweperfUser) resetForNextEpisode(nextChunks []chunk) {
	u.chunks = nextChunks
	u.cycleIndex = 0
	u.awake = false
	u.episode = u.episodeNum() + 1
	u.reused = true
	u.episodeReset = episodeResetRevert
	u.lifecycleMode = dynconfig.LifecycleModeNone

	u.taskStart = time.Time{}
	u.startupDur = 0
	u.loopCEL = 0
	u.loopWall = 0
	u.loopThink = 0
	u.loopRetries = 0
	u.capacityRetries = 0
	u.resumeMax = 0
	u.ttfeMax = 0
	u.revertDur = 0
	u.reverted = false

	u.loopFailed = false
	u.aborted = false
	u.needsReplace = false
	u.failStep = ""
	u.failCycle = 0
	u.faultTier = ""
	u.consecutiveResumeFailures = 0
}

// finishEpisode closes out a finished or aborted episode. In recreate mode it
// records task metrics and deletes the actor. In revert mode it rewinds the
// actor for reuse unless the actor must be replaced or live config switched
// away from revert or this template.
func (r *sweperfRuntime) finishEpisode(gid int64, u *sweperfUser, releaseCycle func()) {
	if r.runCtx.Err() != nil {
		return
	}

	if u.effectiveEpisodeReset() != episodeResetRevert {
		u.recordTaskMetrics()
		r.retireUser(gid, u, releaseCycle)
		return
	}

	// Check live dynconfig before RevertActor so a mid-run switch out of revert
	// mode or to another template retires the actor instead of rewinding it.
	dyn := dynconfig.Get[knobs](r.cfg.Dyn)
	tmpl, totalSteps, numCycles := resolveConfigFrom(dyn)
	if resolveEpisodeReset(dyn) != episodeResetRevert || (u.templateName != "" && tmpl != u.templateName) {
		u.needsReplace = true
	}

	if u.needsReplace {
		u.recordTaskMetrics()
		r.retireUser(gid, u, releaseCycle)
		return
	}

	revertWall, ok := u.revert(r.runCtx)
	if r.runCtx.Err() != nil {
		return
	}
	u.loopWall += revertWall
	u.recordTaskMetrics()
	if !ok {
		r.retireUser(gid, u, releaseCycle)
		return
	}
	u.resetForNextEpisode(generateDynamicChunks(totalSteps, numCycles))
}
