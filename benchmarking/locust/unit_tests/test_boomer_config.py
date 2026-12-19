# Copyright 2026 The Agent Substrate Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Unit tests for common/boomer_config.py."""

import contextlib
import json
import sys
import types
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from common import boomer_config


class TestBoomerConfig(unittest.TestCase):
    def test_build_config_json_lifecycle_mode_none(self):
        raw = boomer_config.build_config_json([
            "--lifecycle-mode=none",
            "--agentsession-script=personal-assistant-light",
        ])
        parsed = json.loads(raw)
        self.assertEqual(parsed["lifecycle_mode"], "none")
        self.assertEqual(
            parsed["agentsession_script"], "personal-assistant-light"
        )

    def test_build_config_json_snapshot_steps(self):
        raw = boomer_config.build_config_json([
            "--lifecycle-mode",
            "sync",
            "--agentsession-snapshot-steps",
            "3,10,20,30,40,50,61",
        ])
        parsed = json.loads(raw)
        self.assertEqual(parsed["lifecycle_mode"], "sync")
        self.assertEqual(
            parsed["agentsession_snapshot_steps"], "3,10,20,30,40,50,61"
        )

    def test_build_config_json_phase_in_and_retry_budget(self):
        raw = boomer_config.build_config_json([
            "--agentsession-phase-in",
            "300",
            "--agentsession-resume-retry-budget",
            "0",
            "--sweperf-resume-retry-budget",
            "60",
        ])
        parsed = json.loads(raw)
        self.assertEqual(parsed["agentsession_phase_in"], 300.0)
        self.assertEqual(parsed["agentsession_resume_retry_budget"], 0.0)
        self.assertEqual(parsed["sweperf_resume_retry_budget"], 60.0)

    def test_build_config_json_turnover(self):
        raw = boomer_config.build_config_json([
            "--agentsession-awake",
            "650",
            "--target-rps",
            "2.5",
        ])
        parsed = json.loads(raw)
        self.assertEqual(parsed["agentsession_awake"], 650)
        self.assertEqual(parsed["target_rps"], 2.5)

    def test_build_config_json_burst_size(self):
        raw = boomer_config.build_config_json([
            "--target-rps",
            "200",
            "--burst-size",
            "50",
        ])
        parsed = json.loads(raw)
        self.assertEqual(parsed["target_rps"], 200.0)
        self.assertEqual(parsed["burst_size"], 50)

    def test_build_config_json_sweperf_episode_reset(self):
        raw = boomer_config.build_config_json([
            "--sweperf-episode-reset=revert",
            "--lifecycle-mode=none",
        ])
        parsed = json.loads(raw)
        self.assertEqual(parsed["sweperf_episode_reset"], "revert")
        self.assertEqual(parsed["lifecycle_mode"], "none")

        raw_recreate = boomer_config.build_config_json([
            "--sweperf-episode-reset",
            "recreate",
        ])
        self.assertEqual(
            json.loads(raw_recreate)["sweperf_episode_reset"], "recreate"
        )

        # Unset flags are omitted so boomer keeps its default.
        raw_omitted = boomer_config.build_config_json([
            "--sweperf-template=sweperf-astropy-7336",
        ])
        self.assertNotIn("sweperf_episode_reset", json.loads(raw_omitted))

    def test_web_ui_flags_registered_for_sweperf_revert(self):
        class RecordingParser:
            def __init__(self):
                self.args = {}

            def add_argument(self, flag, **kwargs):
                self.args[flag] = kwargs

        # Allow running with stdlib unittest when locust is not installed.
        stubs = {}
        if "locust" not in sys.modules:
            try:
                import locust  # noqa: F401
            except ModuleNotFoundError:
                locust_mod = types.ModuleType("locust")
                locust_mod.events = types.SimpleNamespace(
                    init_command_line_parser=types.SimpleNamespace(
                        add_listener=lambda fn: fn
                    )
                )
                arg_mod = types.ModuleType("locust.argument_parser")
                arg_mod.LocustArgumentParser = object
                stubs = {
                    "locust": locust_mod,
                    "locust.argument_parser": arg_mod,
                }

        ctx = (
            mock.patch.dict(sys.modules, stubs)
            if stubs
            else contextlib.nullcontext()
        )
        with ctx:
            from common import lifecycle_mode, sweperf_config

            parser = RecordingParser()
            lifecycle_mode.add_lifecycle_mode_arguments(parser)
            sweperf_config.add_sweperf_arguments(parser)

        lm = parser.args["--lifecycle-mode"]
        self.assertIs(lm["include_in_web_ui"], True)
        self.assertEqual(lm["env_var"], "LOCUST_LIFECYCLE_MODE")
        self.assertEqual(lm["choices"], ["sync", "async", "none"])
        self.assertEqual(lm["default"], "async")

        er = parser.args["--sweperf-episode-reset"]
        self.assertIs(er["include_in_web_ui"], True)
        self.assertEqual(er["env_var"], "LOCUST_SWEPERF_EPISODE_RESET")
        self.assertEqual(er["choices"], ["recreate", "revert"])
        self.assertEqual(er["default"], "recreate")


if __name__ == "__main__":
    unittest.main()
