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
	"encoding/json"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/ateinterceptors"
	"go.ate.dev/substrate/internal/benchmarking/boomer/boomerutil"
	"go.ate.dev/substrate/internal/benchmarking/boomer/dynconfig"
	"go.ate.dev/substrate/internal/benchmarking/boomer/userclass"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const revertFailedMsg = "RevertActor failed"

// revertControlClient embeds fakeControlClient to add RevertActor stubbing
// without modifying sweperf_test.go.
type revertControlClient struct {
	*fakeControlClient
	revertErr       error
	revertErrs      []error
	revertDelay     time.Duration
	revertElapsedUs string
	onRevert        func(ctx context.Context)
	revertReqs      []*ateapi.RevertActorRequest
}

func (c *revertControlClient) RevertActor(ctx context.Context, in *ateapi.RevertActorRequest, opts ...grpc.CallOption) (*ateapi.RevertActorResponse, error) {
	if c.onRevert != nil {
		c.onRevert(ctx)
	}
	c.mu.Lock()
	c.calls = append(c.calls, "RevertActor")
	c.revertReqs = append(c.revertReqs, in)
	delay := c.revertDelay
	elapsedUs := c.revertElapsedUs
	var err error
	if len(c.revertErrs) > 0 {
		err = c.revertErrs[0]
		c.revertErrs = c.revertErrs[1:]
	} else {
		err = c.revertErr
	}
	c.mu.Unlock()

	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return nil, status.Error(codes.Canceled, ctx.Err().Error())
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, status.Error(codes.Canceled, err.Error())
	}
	if elapsedUs != "" {
		setTrailer(opts, metadata.Pairs(ateinterceptors.ServerElapsedTrailer, elapsedUs))
	}
	if err != nil {
		return nil, err
	}
	return &ateapi.RevertActorResponse{}, nil
}

func (c *revertControlClient) recordedRevertReqs() []*ateapi.RevertActorRequest {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]*ateapi.RevertActorRequest(nil), c.revertReqs...)
}

func newRevertBubbleConfig(handler http.Handler) (*userclass.Config, *revertControlClient) {
	cfg, base := newBubbleConfig(handler)
	ctrl := &revertControlClient{fakeControlClient: base}
	cfg.APIStub = ctrl
	return cfg, ctrl
}

func revertKnobs(totalSteps, numCycles int, wait time.Duration) knobs {
	return knobs{
		WaitTime: dynconfig.WaitTime{
			MinWait: dynconfig.Seconds(wait),
			MaxWait: dynconfig.Seconds(wait),
		},
		Lifecycle:      dynconfig.Lifecycle{LifecycleMode: dynconfig.LifecycleModeNone},
		EpisodeReset:   episodeResetRevert,
		TotalSteps:     totalSteps,
		NumCycles:      numCycles,
		PollIntervalMs: 10,
	}
}

func TestRevertEpisodeLifecycleAndReuse(t *testing.T) {
	t.Run("reuses actor across two 2-cycle episodes", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			logs := captureLogs(t)
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.URL.Path == "/execute":
					time.Sleep(5 * time.Millisecond)
					json.NewEncoder(w).Encode(executeResponse{JobID: "job-1", Status: "ACCEPTED"})
				case r.URL.Path == "/status" && r.URL.Query().Get("job_id") != "":
					exitCode := 0
					json.NewEncoder(w).Encode(jobStatusResponse{
						JobID: "job-1", Status: "COMPLETED", ExitCode: &exitCode, ExecutionDurationMs: 1200,
					})
				case r.URL.Path == "/status":
					time.Sleep(10 * time.Millisecond)
					json.NewEncoder(w).Encode(statusResponse{Status: "up"})
				default:
					http.NotFound(w, r)
				}
			})

			cfg, ctrl := newRevertBubbleConfig(handler)
			cfg.Dyn = dynconfig.Static(revertKnobs(10, 2, 50*time.Millisecond))
			ctrl.resumeDelay = 15 * time.Millisecond
			ctrl.resumeElapsedUs = "4000"
			ctrl.revertDelay = 20 * time.Millisecond
			ctrl.revertElapsedUs = "6000"

			// Episode 1 revert reports trailer and delay; episode 2 revert takes
			// 0ms without a trailer to verify revert_ms: 0 is still emitted.
			revertCalls := 0
			ctrl.onRevert = func(context.Context) {
				ctrl.mu.Lock()
				defer ctrl.mu.Unlock()
				revertCalls++
				if revertCalls == 2 {
					ctrl.revertDelay = 0
					ctrl.revertElapsedUs = ""
				}
			}

			r := newSweperfRuntime(cfg)
			before := readStats(t)

			r.iterate() // Ep 1 Cyc 1
			r.iterate() // Ep 1 Cyc 2 + RevertActor
			r.iterate() // Ep 2 Cyc 1 (real ResumeActor from golden snapshot)
			r.iterate() // Ep 2 Cyc 2 + RevertActor

			wantCalls := []string{"CreateAtespace", "CreateActor", "RevertActor", "ResumeActor", "RevertActor"}
			if got := ctrl.recordedCalls(); !reflect.DeepEqual(got, wantCalls) {
				t.Errorf("recordedCalls = %v, want %v", got, wantCalls)
			}

			if got := recordedSince(t, before, revertActorMetric, "success"); got.count != 2 || got.sumMs != 6 {
				t.Errorf("RevertActor success = %+v, want count=2 sumMs=6", got)
			}
			if got := recordedSince(t, before, revertActorMetric+"_rtt", "success"); got.count != 1 || got.sumMs < 20 {
				t.Errorf("RevertActor_rtt success = %+v, want count=1 sumMs>=20", got)
			}
			for _, name := range []string{"ResumeActor", "ResumeActor_rtt", "ResumeWithRetry", "ResumeToFirstExec"} {
				if got := recordedSince(t, before, name, "success"); got.count != 1 {
					t.Errorf("%s success count = %d, want 1 (episode 2 cycle 1 only)", name, got.count)
				}
			}
			if got := recordedSince(t, before, taskCELMetric, "success"); got.count != 2 {
				t.Errorf("TaskCEL success count = %d, want 2", got.count)
			}
			if got := recordedSince(t, before, taskWallClockMetric, "success"); got.count != 2 {
				t.Errorf("TaskWallClock success count = %d, want 2", got.count)
			}

			lines := logs()
			cycles := linesWith(lines, completedCycleMsg)
			if len(cycles) != 4 {
				t.Fatalf("completed cycles = %d, want 4", len(cycles))
			}
			for _, idx := range []int{0, 1, 3} {
				c := cycles[idx]
				for _, key := range []string{"resume_ms", "resume_with_retry_ms", "resume_retries", "ttfe_ms"} {
					if _, present := c[key]; present {
						t.Errorf("resident cycle %d emitted %s = %v, want omitted", idx, key, c[key])
					}
				}
			}
			ep2c1 := cycles[2]
			if ep2c1["resume_ms"] != 4.0 || ep2c1["resume_retries"] != 0.0 {
				t.Errorf("ep2 cycle 1 resume_ms=%v resume_retries=%v, want 4, 0", ep2c1["resume_ms"], ep2c1["resume_retries"])
			}
			if ttfe, _ := ep2c1["ttfe_ms"].(float64); ttfe < 20 {
				t.Errorf("ep2 cycle 1 ttfe_ms = %v, want >= 20", ep2c1["ttfe_ms"])
			}

			recs := linesWith(lines, taskRecordMsg)
			if len(recs) != 2 {
				t.Fatalf("task records = %d, want 2", len(recs))
			}
			rec1, rec2 := recs[0], recs[1]
			actor1, _ := rec1["actor"].(string)
			actor2, _ := rec2["actor"].(string)
			if !strings.HasPrefix(actor1, "sb-") || actor1 != actor2 {
				t.Fatalf("actors = %q and %q, want same sb- actor reused", actor1, actor2)
			}
			reqs := ctrl.recordedRevertReqs()
			if len(reqs) != 2 || reqs[0].GetActor().GetName() != actor1 || reqs[1].GetActor().GetName() != actor1 {
				t.Errorf("RevertActor requests = %v, want two calls for %q", reqs, actor1)
			}

			wantRec1 := map[string]any{
				"episode_id":     actor1 + "#1",
				"episode":        1.0,
				"reused":         false,
				"episode_reset":  episodeResetRevert,
				"lifecycle_mode": dynconfig.LifecycleModeNone,
				"fault_tier":     "",
				"failed":         false,
				"think_ms":       50.0,
				"resume_max_ms":  0.0,
				"revert_ms":      6.0,
			}
			for k, v := range wantRec1 {
				if rec1[k] != v {
					t.Errorf("rec1[%q] = %v, want %v", k, rec1[k], v)
				}
			}
			if rec1["startup_ms"].(float64) < 10 {
				t.Errorf("rec1 startup_ms = %v, want >= 10", rec1["startup_ms"])
			}
			if _, ok := rec1["ttfe_max_ms"]; ok {
				t.Errorf("rec1 ttfe_max_ms = %v, want omitted on episode 1", rec1["ttfe_max_ms"])
			}
			if minWall := cycles[0]["wall_ms"].(float64) + cycles[1]["wall_ms"].(float64) + 20.0; rec1["wall_ms"].(float64) < minWall {
				t.Errorf("rec1 wall_ms = %v, want >= %v including revert wall", rec1["wall_ms"], minWall)
			}

			wantRec2 := map[string]any{
				"episode_id":     actor1 + "#2",
				"episode":        2.0,
				"reused":         true,
				"episode_reset":  episodeResetRevert,
				"lifecycle_mode": dynconfig.LifecycleModeNone,
				"fault_tier":     "",
				"failed":         false,
				"startup_ms":     0.0,
				"think_ms":       50.0,
				"resume_max_ms":  4.0,
			}
			for k, v := range wantRec2 {
				if rec2[k] != v {
					t.Errorf("rec2[%q] = %v, want %v", k, rec2[k], v)
				}
			}
			if gotRevert, ok := rec2["revert_ms"]; !ok || gotRevert != 0.0 {
				t.Errorf("rec2 revert_ms = (%v, present=%v), want (0, true)", gotRevert, ok)
			}
			if ttfeMax, _ := rec2["ttfe_max_ms"].(float64); ttfeMax < 20 {
				t.Errorf("rec2 ttfe_max_ms = %v, want >= 20", rec2["ttfe_max_ms"])
			}

			ep1End, _ := time.Parse(time.RFC3339Nano, rec1["end"].(string))
			ep2Start, _ := time.Parse(time.RFC3339Nano, rec2["task_start"].(string))
			if gap := ep2Start.Sub(ep1End); gap < 50*time.Millisecond {
				t.Errorf("ep2 task_start - ep1 end = %v, want >= 50ms inter-episode wait", gap)
			}

			r.shutdown(context.Background())
		})
	})

	t.Run("1-cycle episode excludes inter-episode wait from think_ms", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			logs := captureLogs(t)
			cfg, _ := newRevertBubbleConfig(asyncJobHandler())
			cfg.Dyn = dynconfig.Static(revertKnobs(5, 1, 80*time.Millisecond))
			r := newSweperfRuntime(cfg)

			r.iterate() // Ep 1
			r.iterate() // Ep 2

			recs := linesWith(logs(), taskRecordMsg)
			if len(recs) != 2 {
				t.Fatalf("task records = %d, want 2", len(recs))
			}
			for i, rec := range recs {
				if rec["think_ms"] != 0.0 {
					t.Errorf("episode %d think_ms = %v, want 0", i+1, rec["think_ms"])
				}
			}
			r.shutdown(context.Background())
		})
	})

	t.Run("resets per-episode metrics and counters across reused episodes", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			logs := captureLogs(t)
			var mu sync.Mutex
			syncExec := false
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/execute" {
					mu.Lock()
					useSync := syncExec
					mu.Unlock()
					if useSync {
						json.NewEncoder(w).Encode(executeResponse{Status: "COMPLETED", ExitCode: 0})
						return
					}
					time.Sleep(10 * time.Millisecond)
				}
				asyncJobHandler().ServeHTTP(w, r)
			})

			cfg, ctrl := newRevertBubbleConfig(handler)
			k := revertKnobs(5, 1, 0)
			k.ResumeRetryBudget = dynconfig.Seconds(5 * time.Second)
			cfg.Dyn = dynconfig.Static(k)
			r := newSweperfRuntime(cfg)

			// Episode 1 runs cleanly and reverts to SUSPENDED.
			r.iterate()

			// Episode 2 fails cycle 1 resume once (Internal -> retries=1,
			// fail_step="resume", fail_cycle=1, fault_tier="tier1_before_episode"),
			// then retries with one capacity refusal (capacity_retries=1,
			// resume_max_ms>=50, ttfe_max_ms>=60) and reverts with an 8ms trailer.
			ctrl.mu.Lock()
			ctrl.resumeErrs = []error{
				status.Error(codes.Internal, "transient resume error"),
				status.Error(codes.ResourceExhausted, "no worker has room"),
				nil,
			}
			ctrl.resumeDelay = 5 * time.Millisecond
			ctrl.resumeElapsedUs = "25000"
			ctrl.revertDelay = 15 * time.Millisecond
			ctrl.revertElapsedUs = "8000"
			ctrl.mu.Unlock()

			r.iterate() // Ep 2 resume attempt 1 fails with Internal
			r.iterate() // Ep 2 resume attempt 2 retries ResourceExhausted, executes, reverts

			// Episode 3 resumes cleanly with a smaller 2ms server latency, no
			// retries, a synchronous /execute reply (no async ack -> no ttfe_max_ms),
			// and a 0ms revert without a trailer.
			mu.Lock()
			syncExec = true
			mu.Unlock()
			ctrl.mu.Lock()
			ctrl.resumeDelay = 2 * time.Millisecond
			ctrl.resumeElapsedUs = "2000"
			ctrl.revertDelay = 0
			ctrl.revertElapsedUs = ""
			ctrl.mu.Unlock()

			r.iterate() // Ep 3

			recs := linesWith(logs(), taskRecordMsg)
			if len(recs) != 3 {
				t.Fatalf("task records = %d, want 3", len(recs))
			}
			rec2, rec3 := recs[1], recs[2]
			if rec2["retries"] != 1.0 || rec2["capacity_retries"] != 1.0 || rec2["failed"] != true || rec2["fail_step"] != "resume" || rec2["fail_cycle"] != 1.0 || rec2["fault_tier"] != faultTierBeforeEpisode {
				t.Errorf("rec2 = %v, want retries=1 capacity_retries=1 failed=true fail_step=resume fail_cycle=1 fault_tier=%q", rec2, faultTierBeforeEpisode)
			}
			if got, _ := rec2["resume_max_ms"].(float64); got < 50 {
				t.Errorf("rec2 resume_max_ms = %v, want >= 50", rec2["resume_max_ms"])
			}
			if got, _ := rec2["ttfe_max_ms"].(float64); got < 60 {
				t.Errorf("rec2 ttfe_max_ms = %v, want >= 60", rec2["ttfe_max_ms"])
			}
			if rec2["revert_ms"] != 8.0 {
				t.Errorf("rec2 revert_ms = %v, want 8", rec2["revert_ms"])
			}

			wantRec3 := map[string]any{
				"actor":            rec2["actor"],
				"episode":          3.0,
				"reused":           true,
				"startup_ms":       0.0,
				"retries":          0.0,
				"capacity_retries": 0.0,
				"resume_max_ms":    2.0,
				"revert_ms":        0.0,
				"failed":           false,
				"fail_step":        "",
				"fail_cycle":       0.0,
				"fault_tier":       "",
			}
			for key, want := range wantRec3 {
				if rec3[key] != want {
					t.Errorf("rec3[%q] = %v, want %v", key, rec3[key], want)
				}
			}
			if _, hasTTFE := rec3["ttfe_max_ms"]; hasTTFE {
				t.Errorf("rec3 emitted ttfe_max_ms = %v, want omitted after reset", rec3["ttfe_max_ms"])
			}
			r.shutdown(context.Background())
		})
	})
}

func TestRevertActorConflictRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := captureLogs(t)
		cfg, ctrl := newRevertBubbleConfig(asyncJobHandler())
		cfg.Dyn = dynconfig.Static(revertKnobs(5, 1, 0))
		conflict := status.Error(codes.Aborted, boomerutil.ConcurrentUpdateMsg)
		ctrl.revertErrs = []error{conflict, conflict, nil}
		ctrl.revertElapsedUs = "3000"

		r := newSweperfRuntime(cfg)
		before := readStats(t)

		r.iterate() // Ep 1 hits 2 conflicts then succeeds on 3rd attempt
		r.iterate() // Ep 2 reuses the same actor

		if got := recordedSince(t, before, revertActorMetric, "success"); got.count != 2 {
			t.Errorf("RevertActor successes = %d, want 2", got.count)
		}
		if got := recordedSince(t, before, revertActorMetric, "failure"); got.count != 0 {
			t.Errorf("RevertActor failures = %d, want 0", got.count)
		}
		if got := recordedSince(t, before, revertActorMetric+"_rtt", "success"); got.count != 2 {
			t.Errorf("RevertActor_rtt successes = %d, want 2", got.count)
		}
		// 3 attempts for Ep 1 + 1 attempt for Ep 2.
		if got := len(ctrl.recordedRevertReqs()); got != 4 {
			t.Errorf("RevertActor RPC attempts = %d, want 4", got)
		}

		recs := linesWith(logs(), taskRecordMsg)
		if len(recs) != 2 {
			t.Fatalf("task records = %d, want 2", len(recs))
		}
		if recs[0]["failed"] != false || recs[0]["fault_tier"] != "" {
			t.Errorf("ep1 failed=%v fault_tier=%v, want false and empty", recs[0]["failed"], recs[0]["fault_tier"])
		}
		// Second conflict waits at least boomerutil.ConflictRetryBackoff (50ms).
		if got, _ := recs[0]["revert_ms"].(float64); got < 50 {
			t.Errorf("ep1 revert_ms = %v, want >= 50 reflecting conflict retry total", recs[0]["revert_ms"])
		}
		if recs[1]["actor"] != recs[0]["actor"] || recs[1]["reused"] != true {
			t.Errorf("ep2 actor=%v reused=%v, want same actor %v reused=true", recs[1]["actor"], recs[1]["reused"], recs[0]["actor"])
		}

		for _, c := range ctrl.recordedCalls() {
			if c == "DeleteActor" {
				t.Errorf("DeleteActor called before shutdown: %v", ctrl.recordedCalls())
			}
		}
		r.shutdown(context.Background())
	})
}

func TestRevertActorFailureReplacesActor(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "Internal", err: status.Error(codes.Internal, "revert failed")},
		{name: "FailedPrecondition", err: status.Error(codes.FailedPrecondition, "no local snapshot")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				logs := captureLogs(t)
				cfg, ctrl := newRevertBubbleConfig(asyncJobHandler())
				cfg.Dyn = dynconfig.Static(revertKnobs(5, 1, 0))
				ctrl.revertErrs = []error{tc.err}

				r := newSweperfRuntime(cfg)
				before := readStats(t)

				r.iterate() // Ep 1 fails RevertActor and retires actor
				r.iterate() // Ep 2 creates a fresh actor and succeeds

				if got := recordedSince(t, before, revertActorMetric, "failure"); got.count != 1 {
					t.Errorf("RevertActor failures = %d, want 1", got.count)
				}
				if got := recordedSince(t, before, taskCELMetric, "failure"); got.count != 1 {
					t.Errorf("TaskCEL failures = %d, want 1", got.count)
				}
				if got := recordedSince(t, before, taskWallClockMetric, "failure"); got.count != 1 {
					t.Errorf("TaskWallClock failures = %d, want 1", got.count)
				}

				lines := logs()
				recs := linesWith(lines, taskRecordMsg)
				if len(recs) != 2 {
					t.Fatalf("task records = %d, want 2", len(recs))
				}
				rec1, rec2 := recs[0], recs[1]
				actor1, _ := rec1["actor"].(string)

				failLine := onlyLine(t, lines, revertFailedMsg)
				if failLine["actor"] != actor1 || failLine["episode_id"] != actor1+"#1" || failLine["fault_tier"] != faultTierDuringEpisode {
					t.Errorf("RevertActor failed log = %v, want actor=%q episode_id=%q fault_tier=%q",
						failLine, actor1, actor1+"#1", faultTierDuringEpisode)
				}

				if rec1["failed"] != true || rec1["fail_step"] != "revert" || rec1["fail_cycle"] != 1.0 || rec1["fault_tier"] != faultTierDuringEpisode {
					t.Errorf("rec1 = %v, want failed=true fail_step=revert fail_cycle=1 fault_tier=%q", rec1, faultTierDuringEpisode)
				}
				if _, ok := rec1["revert_ms"]; !ok {
					t.Errorf("rec1 missing revert_ms after failed RevertActor")
				}
				if rec2["actor"] == actor1 || rec2["reused"] != false || rec2["episode"] != 1.0 || rec2["failed"] != false {
					t.Errorf("rec2 = %v, want fresh actor with reused=false episode=1 failed=false", rec2)
				}

				wantCalls := []string{"CreateAtespace", "CreateActor", "RevertActor", "DeleteActor", "CreateActor", "RevertActor"}
				if got := ctrl.recordedCalls(); !reflect.DeepEqual(got, wantCalls) {
					t.Errorf("recordedCalls = %v, want %v", got, wantCalls)
				}
				r.shutdown(context.Background())
			})
		})
	}
}

func TestCrashFailFastReplacesActor(t *testing.T) {
	crashedErr := status.Error(codes.Aborted, "actor benchmark-test/sb-1 crashed")

	for _, tc := range []struct {
		name  string
		knobs knobs
	}{
		{
			name: "recreate mode",
			knobs: knobs{
				Lifecycle:         dynconfig.Lifecycle{LifecycleMode: dynconfig.LifecycleModeAsync},
				EpisodeReset:      episodeResetRecreate,
				TotalSteps:        10,
				NumCycles:         2,
				PollIntervalMs:    10,
				ResumeRetryBudget: dynconfig.Seconds(5 * time.Second),
			},
		},
		{
			name: "revert mode",
			knobs: knobs{
				Lifecycle:         dynconfig.Lifecycle{LifecycleMode: dynconfig.LifecycleModeNone},
				EpisodeReset:      episodeResetRevert,
				TotalSteps:        5,
				NumCycles:         1,
				PollIntervalMs:    10,
				ResumeRetryBudget: dynconfig.Seconds(5 * time.Second),
			},
		},
	} {
		t.Run("crashed/"+tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				logs := captureLogs(t)
				cfg, ctrl := newRevertBubbleConfig(asyncJobHandler())
				cfg.Dyn = dynconfig.Static(tc.knobs)
				r := newSweperfRuntime(cfg)

				// Run one iteration so the actor is suspended (via RevertActor in
				// revert mode or SuspendActorAsync in recreate mode) before resume crashes.
				r.iterate()

				before := readStats(t)
				beforeCalls := len(ctrl.recordedCalls())
				ctrl.mu.Lock()
				ctrl.resumeErrs = []error{crashedErr}
				ctrl.mu.Unlock()

				// Next iteration hits ACTOR_STATE_CRASHED on ResumeActor.
				r.iterate()

				newCalls := ctrl.recordedCalls()[beforeCalls:]
				wantCalls := []string{"ResumeActor", "DeleteActor"}
				if !reflect.DeepEqual(newCalls, wantCalls) {
					t.Errorf("calls on crash = %v, want %v (no retries, no RevertActor)", newCalls, wantCalls)
				}
				if got := recordedSince(t, before, crashCountMetric, "failure"); got.count != 1 {
					t.Errorf("CrashCount failures = %d, want 1", got.count)
				}
				if got := recordedSince(t, before, resumeActorRefusedMetric, "failure"); got.count != 0 {
					t.Errorf("ResumeActorRefused failures = %d, want 0", got.count)
				}
				if got := recordedSince(t, before, resumeRetryGiveUpMetric, "failure"); got.count != 0 {
					t.Errorf("ResumeRetryGiveUp failures = %d, want 0", got.count)
				}

				recs := linesWith(logs(), taskRecordMsg)
				last := recs[len(recs)-1]
				if last["failed"] != true || last["fail_step"] != "resume" {
					t.Errorf("crashed task record = %v, want failed=true fail_step=resume", last)
				}
				if _, hasRevert := last["revert_ms"]; hasRevert {
					t.Errorf("crashed episode record emitted revert_ms = %v, want omitted", last["revert_ms"])
				}

				// Next iteration creates a replacement actor.
				beforeReplace := len(ctrl.recordedCalls())
				r.iterate()
				replaceCalls := ctrl.recordedCalls()[beforeReplace:]
				if len(replaceCalls) == 0 || replaceCalls[0] != "CreateActor" {
					t.Errorf("calls after crash retirement = %v, want CreateActor first", replaceCalls)
				}
				r.shutdown(context.Background())
			})
		})
	}

	t.Run("three consecutive persistent resume failures replace actor and success resets counter", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			logs := captureLogs(t)
			cfg, ctrl := newRevertBubbleConfig(asyncJobHandler())
			cfg.Dyn = dynconfig.Static(revertKnobs(5, 1, 0))
			r := newSweperfRuntime(cfg)

			// Episode 1 completes and reverts cleanly.
			r.iterate()

			internalErr := status.Error(codes.Internal, "atelet error")
			ctrl.mu.Lock()
			// Two failures, one success (resets counter), then three consecutive failures.
			ctrl.resumeErrs = []error{internalErr, internalErr, nil, internalErr, internalErr, internalErr}
			ctrl.mu.Unlock()

			// Episode 2: two failures do not retire the actor.
			r.iterate()
			r.iterate()
			for _, c := range ctrl.recordedCalls() {
				if c == "DeleteActor" {
					t.Fatalf("actor retired after only 2 persistent failures: %v", ctrl.recordedCalls())
				}
			}
			// Third call succeeds, resets consecutiveResumeFailures, completes Ep 2 and reverts.
			r.iterate()

			// Episode 3: first two failures must not retire (counter was reset on Ep 2).
			beforeEp3 := len(ctrl.recordedCalls())
			r.iterate()
			r.iterate()
			for _, c := range ctrl.recordedCalls()[beforeEp3:] {
				if c == "DeleteActor" || c == "RevertActor" {
					t.Fatalf("unexpected retire/revert after 2 failures post-reset: %v", ctrl.recordedCalls()[beforeEp3:])
				}
			}
			// Third consecutive failure retires without calling RevertActor.
			r.iterate()
			ep3Calls := ctrl.recordedCalls()[beforeEp3:]
			wantEp3 := []string{"ResumeActor", "ResumeActor", "ResumeActor", "DeleteActor"}
			if !reflect.DeepEqual(ep3Calls, wantEp3) {
				t.Errorf("ep3 calls = %v, want %v", ep3Calls, wantEp3)
			}
			recs := linesWith(logs(), taskRecordMsg)
			if len(recs) != 3 {
				t.Fatalf("task records = %d, want 3", len(recs))
			}
			if recs[2]["failed"] != true || recs[2]["fail_step"] != "resume" || recs[2]["retries"] != 3.0 {
				t.Errorf("ep3 record = %v, want failed=true fail_step=resume retries=3", recs[2])
			}
			r.shutdown(context.Background())
		})
	})

	t.Run("RetryLater keeps actor without replace or revert", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			cfg, ctrl := newRevertBubbleConfig(asyncJobHandler())
			cfg.Dyn = dynconfig.Static(revertKnobs(5, 1, 0))
			r := newSweperfRuntime(cfg)

			// Episode 1 completes and reverts cleanly.
			r.iterate()

			capErr := status.Error(codes.ResourceExhausted, "no worker has room")
			ctrl.mu.Lock()
			ctrl.resumeErrs = []error{capErr, capErr, capErr, capErr, nil}
			ctrl.mu.Unlock()

			beforeEp2 := len(ctrl.recordedCalls())
			for range 4 {
				r.iterate()
			}
			for _, c := range ctrl.recordedCalls()[beforeEp2:] {
				if c == "DeleteActor" || c == "RevertActor" {
					t.Fatalf("RetryLater triggered %s: %v", c, ctrl.recordedCalls()[beforeEp2:])
				}
			}
			// Fifth attempt succeeds and reuses the same actor.
			r.iterate()
			wantEp2 := []string{"ResumeActor", "ResumeActor", "ResumeActor", "ResumeActor", "ResumeActor", "RevertActor"}
			if got := ctrl.recordedCalls()[beforeEp2:]; !reflect.DeepEqual(got, wantEp2) {
				t.Errorf("ep2 calls = %v, want %v", got, wantEp2)
			}
			r.shutdown(context.Background())
		})
	})
}

func TestThreeTierFaultClassification(t *testing.T) {
	t.Run("tier1_before_episode on CreateActor failure", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			logs := captureLogs(t)
			cfg, ctrl := newRevertBubbleConfig(asyncJobHandler())
			cfg.Dyn = dynconfig.Static(revertKnobs(5, 1, 0))
			ctrl.createActorErr = status.Error(codes.Internal, "quota")

			r := newSweperfRuntime(cfg)
			r.iterate()

			line := onlyLine(t, logs(), startupFailedMsg)
			actor, _ := line["actor"].(string)
			if line["episode_id"] != actor+"#1" || line["fault_tier"] != faultTierBeforeEpisode {
				t.Errorf("startup failure log = %v, want episode_id=%q fault_tier=%q", line, actor+"#1", faultTierBeforeEpisode)
			}
			r.shutdown(context.Background())
		})
	})

	t.Run("tier1_before_episode on pollLiveness failure", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			logs := captureLogs(t)
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				http.Error(w, "not up", http.StatusServiceUnavailable)
			})
			cfg, _ := newRevertBubbleConfig(handler)
			cfg.Dyn = dynconfig.Static(revertKnobs(5, 1, 0))

			r := newSweperfRuntime(cfg)
			r.iterate()

			line := onlyLine(t, logs(), startupFailedMsg)
			actor, _ := line["actor"].(string)
			if line["episode_id"] != actor+"#1" || line["fault_tier"] != faultTierBeforeEpisode {
				t.Errorf("liveness failure log = %v, want episode_id=%q fault_tier=%q", line, actor+"#1", faultTierBeforeEpisode)
			}
			r.shutdown(context.Background())
		})
	})

	t.Run("tier1_before_episode on cycle 1 ResumeActor failure", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			logs := captureLogs(t)
			cfg, ctrl := newRevertBubbleConfig(asyncJobHandler())
			cfg.Dyn = dynconfig.Static(revertKnobs(5, 1, 0))
			r := newSweperfRuntime(cfg)

			// Episode 1 completes and reverts cleanly.
			r.iterate()
			ctrl.mu.Lock()
			ctrl.resumeErrs = []error{status.Error(codes.Aborted, "actor crashed")}
			ctrl.mu.Unlock()
			// Episode 2 cycle 1 fails resume before execute.
			r.iterate()

			lines := logs()
			failLine := onlyLine(t, lines, "ResumeActor failed in step")
			actor, _ := failLine["actor"].(string)
			if failLine["episode_id"] != actor+"#2" || failLine["fault_tier"] != faultTierBeforeEpisode {
				t.Errorf("resume fail log = %v, want episode_id=%q fault_tier=%q", failLine, actor+"#2", faultTierBeforeEpisode)
			}
			recs := linesWith(lines, taskRecordMsg)
			if len(recs) != 2 || recs[1]["fault_tier"] != faultTierBeforeEpisode || recs[1]["episode_id"] != actor+"#2" {
				t.Errorf("ep2 record = %v, want fault_tier=%q episode_id=%q", recs, faultTierBeforeEpisode, actor+"#2")
			}
			r.shutdown(context.Background())
		})
	})

	for _, tc := range []struct {
		name    string
		handler func(failFirst *bool) http.Handler
	}{
		{
			name: "sync non-zero exit",
			handler: func(failFirst *bool) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path == "/status" && r.URL.Query().Get("job_id") == "" {
						json.NewEncoder(w).Encode(statusResponse{Status: "up"})
						return
					}
					if r.URL.Path == "/execute" && *failFirst {
						*failFirst = false
						json.NewEncoder(w).Encode(executeResponse{Status: "FAILED", ExitCode: 1, Stderr: "test failed"})
						return
					}
					asyncJobHandler().ServeHTTP(w, r)
				})
			},
		},
		{
			name: "async COMPLETED non-zero exit",
			handler: func(failFirst *bool) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path == "/status" && r.URL.Query().Get("job_id") != "" && *failFirst {
						*failFirst = false
						exitCode := 2
						json.NewEncoder(w).Encode(jobStatusResponse{JobID: "job-1", Status: "COMPLETED", ExitCode: &exitCode})
						return
					}
					asyncJobHandler().ServeHTTP(w, r)
				})
			},
		},
		{
			name: "async FAILED job",
			handler: func(failFirst *bool) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path == "/status" && r.URL.Query().Get("job_id") != "" && *failFirst {
						*failFirst = false
						exitCode := 1
						json.NewEncoder(w).Encode(jobStatusResponse{JobID: "job-1", Status: "FAILED", ExitCode: &exitCode, Error: "command failed"})
						return
					}
					asyncJobHandler().ServeHTTP(w, r)
				})
			},
		},
	} {
		t.Run("tier2_policy/"+tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				logs := captureLogs(t)
				failFirst := true
				cfg, ctrl := newRevertBubbleConfig(tc.handler(&failFirst))
				cfg.Dyn = dynconfig.Static(revertKnobs(10, 2, 0))
				r := newSweperfRuntime(cfg)

				// Cycle 1 fails with a policy error, aborts episode 1 without
				// running cycle 2, and rewinds via RevertActor.
				r.iterate()
				// Episode 2 runs both cycles cleanly on the same actor.
				r.iterate()
				r.iterate()

				lines := logs()
				execFail := onlyLine(t, lines, "execute steps failed")
				actor, _ := execFail["actor"].(string)
				if execFail["episode_id"] != actor+"#1" || execFail["fault_tier"] != faultTierPolicy {
					t.Errorf("exec fail log = %v, want episode_id=%q fault_tier=%q", execFail, actor+"#1", faultTierPolicy)
				}

				recs := linesWith(lines, taskRecordMsg)
				if len(recs) != 2 {
					t.Fatalf("task records = %d, want 2", len(recs))
				}
				rec1, rec2 := recs[0], recs[1]
				if rec1["failed"] != true || rec1["fail_step"] != "execute" || rec1["fail_cycle"] != 1.0 || rec1["fault_tier"] != faultTierPolicy {
					t.Errorf("rec1 = %v, want failed=true fail_step=execute fail_cycle=1 fault_tier=%q", rec1, faultTierPolicy)
				}
				if _, ok := rec1["revert_ms"]; !ok {
					t.Errorf("rec1 missing revert_ms after policy abort revert")
				}
				if rec2["actor"] != actor || rec2["reused"] != true || rec2["failed"] != false || rec2["fail_step"] != "" || rec2["fail_cycle"] != 0.0 || rec2["fault_tier"] != "" {
					t.Errorf("rec2 = %v, want clean reused episode on %q with fail_step/fail_cycle/fault_tier reset", rec2, actor)
				}
				wantCalls := []string{"CreateAtespace", "CreateActor", "RevertActor", "ResumeActor", "RevertActor"}
				if got := ctrl.recordedCalls(); !reflect.DeepEqual(got, wantCalls) {
					t.Errorf("recordedCalls = %v, want %v", got, wantCalls)
				}
				r.shutdown(context.Background())
			})
		})
	}

	t.Run("tier3_during_episode on resident HTTP 503 with zero spurious ResumeToFirstExec failures", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			logs := captureLogs(t)
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/execute" {
					http.Error(w, "router 503", http.StatusServiceUnavailable)
					return
				}
				asyncJobHandler().ServeHTTP(w, r)
			})
			cfg, _ := newRevertBubbleConfig(handler)
			cfg.Dyn = dynconfig.Static(revertKnobs(10, 2, 0))
			r := newSweperfRuntime(cfg)

			before := readStats(t)
			r.iterate()

			if got := recordedSince(t, before, resumeToFirstExecMetric, "failure"); got.count != 0 {
				t.Errorf("ResumeToFirstExec failures = %d on resident cycle HTTP 503, want 0", got.count)
			}
			if got := recordedSince(t, before, resumeToFirstExecMetric, "success"); got.count != 0 {
				t.Errorf("ResumeToFirstExec successes = %d on resident cycle HTTP 503, want 0", got.count)
			}

			lines := logs()
			execFail := onlyLine(t, lines, "execute steps failed")
			if execFail["fault_tier"] != faultTierDuringEpisode {
				t.Errorf("exec fail fault_tier = %v, want %q", execFail["fault_tier"], faultTierDuringEpisode)
			}
			rec := onlyLine(t, lines, taskRecordMsg)
			if rec["failed"] != true || rec["fail_step"] != "execute" || rec["fault_tier"] != faultTierDuringEpisode {
				t.Errorf("task record = %v, want failed=true fail_step=execute fault_tier=%q", rec, faultTierDuringEpisode)
			}
			r.shutdown(context.Background())
		})
	})

	t.Run("tier3_during_episode on cycle 2 ResumeActor and SuspendActorAsync failures", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			logs := captureLogs(t)
			cfg, ctrl := newRevertBubbleConfig(asyncJobHandler())
			cfg.Dyn = dynconfig.Static(knobs{
				Lifecycle:      dynconfig.Lifecycle{LifecycleMode: dynconfig.LifecycleModeAsync},
				EpisodeReset:   episodeResetRecreate,
				TotalSteps:     10,
				NumCycles:      2,
				PollIntervalMs: 10,
			})
			r := newSweperfRuntime(cfg)

			// Cycle 1 fails SuspendActorAsync.
			ctrl.suspendErr = status.Error(codes.Internal, "suspend failed")
			r.iterate()
			ctrl.suspendErr = nil
			// Cycle 2 fails ResumeActor with crashed verdict.
			ctrl.resumeErr = status.Error(codes.Aborted, "actor crashed")
			r.iterate()

			lines := logs()
			suspLine := onlyLine(t, lines, "SuspendActorAsync failed")
			actor, _ := suspLine["actor"].(string)
			if suspLine["episode_id"] != actor+"#1" || suspLine["fault_tier"] != faultTierDuringEpisode {
				t.Errorf("suspend fail log = %v, want episode_id=%q fault_tier=%q", suspLine, actor+"#1", faultTierDuringEpisode)
			}
			resumeLine := onlyLine(t, lines, "ResumeActor failed in step")
			if resumeLine["episode_id"] != actor+"#1" || resumeLine["fault_tier"] != faultTierDuringEpisode {
				t.Errorf("cycle 2 resume fail log = %v, want episode_id=%q fault_tier=%q", resumeLine, actor+"#1", faultTierDuringEpisode)
			}
			rec := onlyLine(t, lines, taskRecordMsg)
			if rec["fail_step"] != "suspend" || rec["fault_tier"] != faultTierDuringEpisode {
				t.Errorf("task record = %v, want fail_step=suspend fault_tier=%q", rec, faultTierDuringEpisode)
			}
			r.shutdown(context.Background())
		})
	})

	t.Run("tier2_policy upgrades to tier3_during_episode when RevertActor also fails", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			logs := captureLogs(t)
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/execute" {
					json.NewEncoder(w).Encode(executeResponse{Status: "FAILED", ExitCode: 1, Stderr: "policy err"})
					return
				}
				asyncJobHandler().ServeHTTP(w, r)
			})
			cfg, ctrl := newRevertBubbleConfig(handler)
			cfg.Dyn = dynconfig.Static(revertKnobs(10, 2, 0))
			ctrl.revertErr = status.Error(codes.Internal, "revert failed")

			r := newSweperfRuntime(cfg)
			r.iterate()

			rec := onlyLine(t, logs(), taskRecordMsg)
			if rec["failed"] != true || rec["fail_step"] != "execute" || rec["fail_cycle"] != 1.0 || rec["fault_tier"] != faultTierDuringEpisode {
				t.Errorf("upgraded record = %v, want fail_step=execute fail_cycle=1 fault_tier=%q", rec, faultTierDuringEpisode)
			}
			r.shutdown(context.Background())
		})
	})
}

func TestRevertShutdownCancelsInFlightRevertAndSweeps(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := captureLogs(t)
		cfg, ctrl := newRevertBubbleConfig(asyncJobHandler())
		cfg.Dyn = dynconfig.Static(revertKnobs(5, 1, 0))

		entered := make(chan struct{})
		var once sync.Once
		ctrl.onRevert = func(ctx context.Context) {
			once.Do(func() { close(entered) })
			<-ctx.Done()
		}

		r := newSweperfRuntime(cfg)
		before := readStats(t)

		done := make(chan struct{})
		go func() {
			defer close(done)
			r.iterate()
		}()
		<-entered

		r.shutdown(context.Background())
		<-done

		for _, name := range []string{revertActorMetric, revertActorMetric + "_rtt", taskCELMetric, taskWallClockMetric} {
			for _, st := range []string{"success", "failure"} {
				if got := recordedSince(t, before, name, st); got.count != 0 {
					t.Errorf("%s (%s) count = %d after canceled revert, want 0", name, st, got.count)
				}
			}
		}

		lines := logs()
		if recs := linesWith(lines, taskRecordMsg); len(recs) != 0 {
			t.Errorf("task records logged on canceled revert: %v", recs)
		}
		if fails := linesWith(lines, revertFailedMsg); len(fails) != 0 {
			t.Errorf("RevertActor failed logged on canceled revert: %v", fails)
		}
		finished := onlyLine(t, lines, "sweperf shutdown finished")
		if finished["actors_left"] != 0.0 {
			t.Errorf("actors_left = %v, want 0", finished["actors_left"])
		}
		wantCalls := []string{"CreateAtespace", "CreateActor", "RevertActor", "DeleteActor"}
		if got := ctrl.recordedCalls(); !reflect.DeepEqual(got, wantCalls) {
			t.Errorf("recordedCalls = %v, want %v", got, wantCalls)
		}
	})
}

func TestRevertModeMidRunDynconfigSwitch(t *testing.T) {
	t.Run("revert+none to recreate+async mid-episode finishes resident and retires without revert", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			logs := captureLogs(t)
			cfg, ctrl := newRevertBubbleConfig(asyncJobHandler())
			h := dynconfig.NewHolder(knobsCodec)
			if _, _, err := h.Apply([]byte(`{
				"sweperf_episode_reset": "revert",
				"lifecycle_mode": "none",
				"sweperf_total_steps": 10,
				"sweperf_num_cycles": 2,
				"sweperf_poll_interval_ms": 10
			}`)); err != nil {
				t.Fatalf("Apply initial: %v", err)
			}
			cfg.Dyn = h
			r := newSweperfRuntime(cfg)

			// Cycle 1 starts and stays resident in revert+none.
			r.iterate()

			// Switch live config to recreate+async mid-episode.
			if _, _, err := h.Apply([]byte(`{
				"sweperf_episode_reset": "recreate",
				"lifecycle_mode": "async",
				"sweperf_total_steps": 10,
				"sweperf_num_cycles": 2,
				"sweperf_poll_interval_ms": 10
			}`)); err != nil {
				t.Fatalf("Apply switch: %v", err)
			}

			// Cycle 2 finishes the episode without SuspendActor or RevertActor and retires.
			r.iterate()

			wantEp1 := []string{"CreateAtespace", "CreateActor", "DeleteActor"}
			if got := ctrl.recordedCalls(); !reflect.DeepEqual(got, wantEp1) {
				t.Errorf("calls after switch = %v, want %v", got, wantEp1)
			}
			rec1 := onlyLine(t, logs(), taskRecordMsg)
			if rec1["episode_reset"] != episodeResetRevert || rec1["lifecycle_mode"] != dynconfig.LifecycleModeNone {
				t.Errorf("rec1 mode = %v/%v, want revert/none", rec1["episode_reset"], rec1["lifecycle_mode"])
			}
			if _, ok := rec1["revert_ms"]; ok {
				t.Errorf("rec1 emitted revert_ms = %v after skipping RevertActor", rec1["revert_ms"])
			}

			// Next episode starts fresh in recreate+async.
			beforeNext := len(ctrl.recordedCalls())
			r.iterate()
			wantNext := []string{"CreateActor", "ResumeActor", "SuspendActor"}
			if got := ctrl.recordedCalls()[beforeNext:]; !reflect.DeepEqual(got, wantNext) {
				t.Errorf("next episode cycle 1 calls = %v, want %v", got, wantNext)
			}
			r.shutdown(context.Background())
		})
	})

	t.Run("template change mid-episode in revert mode retires instead of reverting", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			logs := captureLogs(t)
			cfg, ctrl := newRevertBubbleConfig(asyncJobHandler())
			h := dynconfig.NewHolder(knobsCodec)
			if _, _, err := h.Apply([]byte(`{
				"sweperf_template": "sweperf-astropy-7336",
				"sweperf_episode_reset": "revert",
				"lifecycle_mode": "none",
				"sweperf_total_steps": 10,
				"sweperf_num_cycles": 2,
				"sweperf_poll_interval_ms": 10
			}`)); err != nil {
				t.Fatalf("Apply initial: %v", err)
			}
			cfg.Dyn = h
			r := newSweperfRuntime(cfg)

			r.iterate() // Cycle 1 on astropy
			if _, _, err := h.Apply([]byte(`{
				"sweperf_template": "sweperf-django-11099",
				"sweperf_episode_reset": "revert",
				"lifecycle_mode": "none",
				"sweperf_total_steps": 10,
				"sweperf_num_cycles": 1,
				"sweperf_poll_interval_ms": 10
			}`)); err != nil {
				t.Fatalf("Apply template switch: %v", err)
			}
			r.iterate() // Cycle 2 finishes astropy and retires via DeleteActor
			r.iterate() // Next episode starts on django and reverts

			recs := linesWith(logs(), taskRecordMsg)
			if len(recs) != 2 {
				t.Fatalf("task records = %d, want 2", len(recs))
			}
			if recs[0]["template"] != "sweperf-astropy-7336" {
				t.Errorf("rec0 template = %v, want sweperf-astropy-7336", recs[0]["template"])
			}
			if _, ok := recs[0]["revert_ms"]; ok {
				t.Errorf("rec0 emitted revert_ms = %v after template switch", recs[0]["revert_ms"])
			}
			if recs[1]["template"] != "sweperf-django-11099" || recs[1]["actor"] == recs[0]["actor"] {
				t.Errorf("rec1 = %v, want new actor on sweperf-django-11099", recs[1])
			}
			wantCalls := []string{"CreateAtespace", "CreateActor", "DeleteActor", "CreateActor", "RevertActor"}
			if got := ctrl.recordedCalls(); !reflect.DeepEqual(got, wantCalls) {
				t.Errorf("recordedCalls = %v, want %v", got, wantCalls)
			}
			r.shutdown(context.Background())
		})
	})

	t.Run("recreate+async to revert+none mid-episode finishes in recreate without revert", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			logs := captureLogs(t)
			cfg, ctrl := newRevertBubbleConfig(asyncJobHandler())
			h := dynconfig.NewHolder(knobsCodec)
			if _, _, err := h.Apply([]byte(`{
				"sweperf_episode_reset": "recreate",
				"lifecycle_mode": "async",
				"sweperf_total_steps": 9,
				"sweperf_num_cycles": 3,
				"sweperf_poll_interval_ms": 10
			}`)); err != nil {
				t.Fatalf("Apply initial: %v", err)
			}
			cfg.Dyn = h
			r := newSweperfRuntime(cfg)

			// Cycle 1 runs and suspends in recreate+async.
			r.iterate()

			// Switch live config to revert+none mid-episode.
			if _, _, err := h.Apply([]byte(`{
				"sweperf_episode_reset": "revert",
				"lifecycle_mode": "none",
				"sweperf_total_steps": 9,
				"sweperf_num_cycles": 1,
				"sweperf_poll_interval_ms": 10
			}`)); err != nil {
				t.Fatalf("Apply switch: %v", err)
			}

			// Cycles 2 and 3 finish in snapshotted recreate+async (SuspendActor on cycle 2, DeleteActor on cycle 3).
			r.iterate()
			r.iterate()

			wantEp1 := []string{
				"CreateAtespace", "CreateActor",
				"ResumeActor", "SuspendActor",
				"ResumeActor", "SuspendActor",
				"ResumeActor", "DeleteActor",
			}
			if got := ctrl.recordedCalls(); !reflect.DeepEqual(got, wantEp1) {
				t.Errorf("calls in ep1 = %v, want %v", got, wantEp1)
			}
			rec1 := onlyLine(t, logs(), taskRecordMsg)
			if rec1["episode_reset"] != episodeResetRecreate || rec1["lifecycle_mode"] != dynconfig.LifecycleModeAsync {
				t.Errorf("rec1 mode = %v/%v, want recreate/async", rec1["episode_reset"], rec1["lifecycle_mode"])
			}
			if _, ok := rec1["revert_ms"]; ok {
				t.Errorf("rec1 emitted revert_ms = %v in recreate mode", rec1["revert_ms"])
			}

			// Next episode starts fresh in revert+none and reverts cleanly.
			beforeNext := len(ctrl.recordedCalls())
			r.iterate()
			wantNext := []string{"CreateActor", "RevertActor"}
			if got := ctrl.recordedCalls()[beforeNext:]; !reflect.DeepEqual(got, wantNext) {
				t.Errorf("next episode calls = %v, want %v", got, wantNext)
			}
			r.shutdown(context.Background())
		})
	})
}
