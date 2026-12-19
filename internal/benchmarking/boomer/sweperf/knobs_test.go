// Copyright 2026 The Agent Substrate Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package sweperf

import (
	"testing"
	"time"

	"go.ate.dev/substrate/internal/benchmarking/boomer/dynconfig"
)

// The codec takes a payload naming every key the class reads and refuses
// the values it cannot run on.
func TestKnobsCodec(t *testing.T) {
	h := dynconfig.NewHolder(knobsCodec)
	if got := dynconfig.Get[knobs](h); got != (knobs{}) {
		t.Fatalf("fresh holder = %+v, want the zero defaults", got)
	}
	if _, _, err := h.Apply([]byte(`{
		"min_wait_time": 0.1, "max_wait_time": 0.5,
		"sweperf_template": "sweperf-astropy-7336",
		"sweperf_total_steps": 21,
		"sweperf_num_cycles": 4,
		"sweperf_poll_interval_ms": 100,
		"lifecycle_mode": "async",
		"resume_mode": "explicit"
	}`)); err != nil {
		t.Fatalf("Apply(valid): %v", err)
	}
	want := knobs{
		WaitTime:       dynconfig.WaitTime{MinWait: dynconfig.Seconds(100 * time.Millisecond), MaxWait: dynconfig.Seconds(500 * time.Millisecond)},
		Template:       "sweperf-astropy-7336",
		TotalSteps:     21,
		NumCycles:      4,
		PollIntervalMs: 100,
		Lifecycle:      dynconfig.Lifecycle{LifecycleMode: dynconfig.LifecycleModeAsync, ResumeMode: dynconfig.ResumeModeExplicit},
	}
	if got := dynconfig.Get[knobs](h); got != want {
		t.Errorf("decoded =\n %+v, want\n %+v", got, want)
	}

	for _, tc := range []struct {
		name    string
		payload string
		want    knobs
	}{
		{
			name:    "recreate with async",
			payload: `{"sweperf_episode_reset": "recreate", "lifecycle_mode": "async", "resume_mode": "explicit"}`,
			want: knobs{
				EpisodeReset: episodeResetRecreate,
				Lifecycle:    dynconfig.Lifecycle{LifecycleMode: dynconfig.LifecycleModeAsync, ResumeMode: dynconfig.ResumeModeExplicit},
			},
		},
		{
			name:    "revert with none",
			payload: `{"sweperf_episode_reset": "revert", "lifecycle_mode": "none", "resume_mode": "explicit"}`,
			want: knobs{
				EpisodeReset: episodeResetRevert,
				Lifecycle:    dynconfig.Lifecycle{LifecycleMode: dynconfig.LifecycleModeNone, ResumeMode: dynconfig.ResumeModeExplicit},
			},
		},
		{
			name:    "revert with none and default resume mode",
			payload: `{"sweperf_episode_reset": "revert", "lifecycle_mode": "none"}`,
			want: knobs{
				EpisodeReset: episodeResetRevert,
				Lifecycle:    dynconfig.Lifecycle{LifecycleMode: dynconfig.LifecycleModeNone},
			},
		},
	} {
		t.Run("valid/"+tc.name, func(t *testing.T) {
			vh := dynconfig.NewHolder(knobsCodec)
			if _, _, err := vh.Apply([]byte(tc.payload)); err != nil {
				t.Fatalf("Apply(%s): %v", tc.payload, err)
			}
			if got := dynconfig.Get[knobs](vh); got != tc.want {
				t.Errorf("decoded =\n %+v, want\n %+v", got, tc.want)
			}
		})
	}

	for name, payload := range map[string]string{
		"negative total steps":             `{"sweperf_total_steps": -1}`,
		"negative num cycles":              `{"sweperf_num_cycles": -1}`,
		"negative poll interval":           `{"sweperf_poll_interval_ms": -1}`,
		"max wait below min wait":          `{"min_wait_time": 2, "max_wait_time": 1}`,
		"lifecycle mode none":              `{"lifecycle_mode": "none"}`,
		"recreate with lifecycle none":     `{"sweperf_episode_reset": "recreate", "lifecycle_mode": "none"}`,
		"revert without lifecycle mode":    `{"sweperf_episode_reset": "revert"}`,
		"revert with lifecycle mode async": `{"sweperf_episode_reset": "revert", "lifecycle_mode": "async"}`,
		"revert with lifecycle mode sync":  `{"sweperf_episode_reset": "revert", "lifecycle_mode": "sync"}`,
		"revert with implicit resume mode": `{"sweperf_episode_reset": "revert", "lifecycle_mode": "none", "resume_mode": "implicit"}`,
		"unknown episode reset":            `{"sweperf_episode_reset": "fork", "lifecycle_mode": "none"}`,
		"unknown lifecycle mode":           `{"lifecycle_mode": "hibernate"}`,
		"implicit resume mode":             `{"resume_mode": "implicit"}`,
	} {
		t.Run(name, func(t *testing.T) {
			if _, _, err := h.Apply([]byte(payload)); err == nil {
				t.Errorf("Apply(%s) took the payload, want a refusal", payload)
			}
			if got := dynconfig.Get[knobs](h); got != want {
				t.Errorf("a refused payload changed the config to %+v", got)
			}
		})
	}
}
