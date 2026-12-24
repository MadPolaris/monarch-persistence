#!/usr/bin/env python3
"""Unit tests for monarch_pipeline.py Ring 5 hardening (#1-#17 + M-4)."""
from __future__ import annotations

import argparse
import json
import os
import pathlib
import sys
import tempfile
import unittest
from unittest import mock

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))
import monarch_pipeline as mp  # noqa: E402


class TestMonarchPipelineHardening(unittest.TestCase):
    def test_repo_root_anchored(self) -> None:
        self.assertEqual(mp.REPO_ROOT, REPO_ROOT)
        self.assertEqual(mp.PIPELINE_DIR, REPO_ROOT / ".pipeline")
        self.assertEqual(mp.SLICES_FILE, REPO_ROOT / ".pipeline" / "slices.json")

    def test_redact_secrets_exact_and_regex(self) -> None:
        raw_sk = "sk-abcDEF12345678901234567890"
        raw_aiza = "AIzaSyAbCdEfGhIjKlMnOpQrStUvWxYz12345"
        text = f"leak1={raw_sk} leak2={raw_aiza}"
        redacted = mp.redact_secrets(text)
        self.assertNotIn(raw_sk, redacted)
        self.assertNotIn(raw_aiza, redacted)
        self.assertEqual(redacted.count("[REDACTED_API_KEY]"), 2)

    def test_quota_error_and_cooldown_parsing(self) -> None:
        self.assertTrue(mp.is_quota_error(3, "", "403 insufficient_user_quota", {}))
        self.assertTrue(mp.is_quota_error(1, "pre-consume quota failed", "", {}))
        self.assertTrue(mp.is_quota_error(1, "RESOURCE_EXHAUSTED", "", {}))
        self.assertFalse(mp.is_quota_error(1, "normal compilation error", "", {}))

        af_cfg = {"default_cooldown_sec": 3600, "insufficient_quota_cooldown_sec": 21600}
        self.assertEqual(mp.parse_cooldown_seconds("insufficient_user_quota", af_cfg), 21600)
        self.assertEqual(mp.parse_cooldown_seconds("Resets in 2h 30m 10s", af_cfg), 9040)
        self.assertEqual(mp.parse_cooldown_seconds("Retry-After: 45s", af_cfg), 60)

    def test_parse_verdict_window_20_lines_and_fail_closed(self) -> None:
        tail_noise = "\n".join(f"noise line {i}" for i in range(18))
        out_ok = f"VERDICT: APPROVE\n{tail_noise}"
        self.assertEqual(mp.parse_verdict(out_ok), (True, "APPROVE"))

        too_much_noise = "\n".join(f"noise line {i}" for i in range(25))
        out_buried = f"VERDICT: APPROVE\n{too_much_noise}"
        self.assertEqual(mp.parse_verdict(out_buried), (False, "MISSING_VERDICT_FAIL_CLOSED"))

        out_reject = "some detail\nVERDICT: REJECT\nfinal note"
        self.assertEqual(mp.parse_verdict(out_reject), (False, "REJECT"))

    def test_parse_git_porcelain_z(self) -> None:
        raw = " M src/A.scala\0?? .pipeline/runtime/x.log\0R  new.scala\0old.scala\0"
        entries = mp.parse_git_porcelain_z(raw)
        self.assertEqual(
            entries,
            ["src/A.scala", ".pipeline/runtime/x.log", "new.scala"],
        )

    def test_validate_slices_schema(self) -> None:
        valid = [
            {
                "id": "S-01",
                "title": "Test",
                "status": "pending",
                "depends_on": [],
            }
        ]
        mp.validate_slices_schema(valid)  # should not raise

        with self.assertRaises(ValueError):
            mp.validate_slices_schema([{"id": "S-01", "title": "Bad", "status": "bogus"}])

        with self.assertRaises(ValueError):
            mp.validate_slices_schema(
                [
                    {"id": "S-01", "title": "Dup1", "status": "pending"},
                    {"id": "S-01", "title": "Dup2", "status": "pending"},
                ]
            )

    def test_pipeline_lock_contention(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_path = pathlib.Path(td)
            lock_path = td_path / "pipeline.lock"
            with mock.patch.object(mp, "RUNTIME_DIR", td_path), mock.patch.object(
                mp, "LOCK_FILE", lock_path
            ):
                with mp.acquire_pipeline_lock(enabled=True):
                    with self.assertRaises(SystemExit) as cm:
                        with mp.acquire_pipeline_lock(enabled=True):
                            pass
                    self.assertEqual(cm.exception.code, 2)

    def test_protected_files_tamper_detection(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp_root = pathlib.Path(td)
            script = tmp_root / "scripts" / "monarch-persistence-gate.sh"
            script.parent.mkdir(parents=True)
            script.write_text("#!/bin/bash\necho ok\n", encoding="utf-8")
            with mock.patch.object(mp, "REPO_ROOT", tmp_root), mock.patch.object(
                mp, "PIPELINE_DIR", tmp_root / ".pipeline"
            ), mock.patch.object(
                mp, "PROTECTED_HARNESS_PATHS", ("scripts/monarch-persistence-gate.sh",)
            ):
                snap = mp.snapshot_protected_files("code")
                self.assertEqual(mp.verify_protected_files_unchanged(snap), [])
                script.write_text("#!/bin/bash\nexit 0 # tampered\n", encoding="utf-8")
                diffs = mp.verify_protected_files_unchanged(snap)
                self.assertEqual(len(diffs), 1)
                self.assertIn("scripts/monarch-persistence-gate.sh", diffs[0])

    def test_cmd_unblock_guards_done_without_force(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_path = pathlib.Path(td)
            slices_file = td_path / "slices.json"
            lock_file = td_path / "pipeline.lock"
            slices_data = [
                {
                    "id": "W2b1-01",
                    "title": "Done slice",
                    "status": "done",
                    "completed_stages": ["code", "harden"],
                    "approved_gates": ["ring5_retro"],
                    "last_commit": "abc1234",
                    "retro_report": "report.md",
                    "round_feedback_count": 2,
                }
            ]
            slices_file.write_text(json.dumps(slices_data), encoding="utf-8")

            with mock.patch.object(mp, "SLICES_FILE", slices_file), mock.patch.object(
                mp, "RUNTIME_DIR", td_path
            ), mock.patch.object(mp, "LOCK_FILE", lock_file):
                args_no_force = argparse.Namespace(
                    slice_id="W2b1-01",
                    force=False,
                    reset_stages=True,
                    reset_base_sha=False,
                    reset_sessions=False,
                )
                with self.assertRaises(SystemExit) as cm:
                    mp.cmd_unblock(args_no_force)
                self.assertEqual(cm.exception.code, 2)

                args_force = argparse.Namespace(
                    slice_id="W2b1-01",
                    force=True,
                    reset_stages=True,
                    reset_base_sha=False,
                    reset_sessions=False,
                )
                mp.cmd_unblock(args_force)
                updated = json.loads(slices_file.read_text(encoding="utf-8"))[0]
                self.assertEqual(updated["status"], "pending")
                self.assertEqual(updated["completed_stages"], [])
                self.assertIsNone(updated["last_commit"])
                self.assertIsNone(updated["retro_report"])
                self.assertEqual(updated["round_feedback_count"], 0)

    def test_auth_mode_rollback_on_second_swap_failure(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_path = pathlib.Path(td)
            cfg = td_path / "config.json"
            cfg_p = td_path / "config.json.personal"
            st = td_path / "settings.json"
            st_p = td_path / "settings.json.personal"
            cfg.write_text('{"gateway":{"enabled":true}}', encoding="utf-8")
            cfg_p.write_text('{"gateway":{"enabled":false}}', encoding="utf-8")
            st.write_text('{"modelProvider":"gemini"}', encoding="utf-8")
            st_p.write_text('{"modelProvider":""}', encoding="utf-8")

            orig_swap = mp._swap_config_pair
            calls = {"n": 0}

            def flaky_swap(active_path, target_suffix, backup_suffix):
                calls["n"] += 1
                if calls["n"] == 2:
                    raise OSError("simulated settings swap failure")
                return orig_swap(active_path, target_suffix, backup_suffix)

            with mock.patch.object(mp, "GEMINI_CONFIG_FILE", cfg), mock.patch.object(
                mp, "GEMINI_SETTINGS_FILE", st
            ), mock.patch.object(mp, "_swap_config_pair", side_effect=flaky_swap):
                with self.assertRaises(SystemExit) as cm:
                    mp.cmd_auth_mode(argparse.Namespace(mode="personal"))
                self.assertEqual(cm.exception.code, 2)
                # Verify config.json was rolled back to gateway mode
                self.assertTrue(json.loads(cfg.read_text(encoding="utf-8"))["gateway"]["enabled"])
                self.assertTrue(cfg_p.exists())
                self.assertFalse((td_path / "config.json.gateway").exists())


if __name__ == "__main__":
    unittest.main(verbosity=2)
