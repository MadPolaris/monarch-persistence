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

    def test_audit_start_and_done_events_and_stats_parity(self) -> None:
        """Acceptance probe: start event lands on disk before phase finishes; stats parity holds."""
        with tempfile.TemporaryDirectory() as td:
            td_path = pathlib.Path(td)
            audit_file = td_path / "audit.jsonl"
            feedback_file = td_path / "feedback.md"
            cfg_file = td_path / "pipeline_config.json"
            guardrail_file = td_path / "AGENTS.md"
            prompt_file = td_path / "prompt.md"
            cfg_file.write_text("{}", encoding="utf-8")
            guardrail_file.write_text("# Guardrails\n", encoding="utf-8")
            prompt_file.write_text("# Prompt\n", encoding="utf-8")

            observed_before_finish: list[tuple[str, list[dict]]] = []

            def read_audit_rows() -> list[dict]:
                if not audit_file.exists():
                    return []
                return [
                    json.loads(line)
                    for line in audit_file.read_text(encoding="utf-8").splitlines()
                    if line.strip()
                ]

            def fake_run_agent(*args, **kwargs):
                is_reviewer = kwargs.get("is_reviewer", False)
                phase = "reviewer" if is_reviewer else "worker"
                rows = read_audit_rows()
                observed_before_finish.append((phase, rows))
                # Verify start event for this phase is ALREADY on disk before completion
                self.assertTrue(rows, f"Expected start event on disk before {phase} finished")
                self.assertEqual(rows[-1]["phase"], phase)
                self.assertEqual(rows[-1]["event"], "start")
                self.assertNotIn("elapsed_sec", rows[-1])
                if is_reviewer:
                    return 0, "VERDICT: APPROVE\n", 12.5, {"conversation_id": "rev-1"}
                return 0, "worker done", 34.5, {"conversation_id": "wrk-1"}

            def fake_run_gate(*args, **kwargs):
                rows = read_audit_rows()
                observed_before_finish.append((rows[-1]["phase"], rows))
                self.assertEqual(rows[-1]["event"], "start")
                self.assertNotIn("elapsed_sec", rows[-1])
                if rows[-1]["phase"] == "pre_gate_baseline":
                    return False, "baseline gap", 5.2, "echo gate", {"rc": 1, "findings_count": 1}
                return True, "ok", 8.3, "echo gate", {"rc": 0, "findings_count": 0}

            slice_obj = {"id": "W-TEST-01", "title": "Probe", "slice_spec": "ProbeSpec"}
            profile_cfg = {
                "stages": {
                    "harden": {
                        "worker_prompt": str(prompt_file),
                        "reviewer_prompt": str(prompt_file),
                        "guardrails_files": [str(guardrail_file)],
                        "worker_models": ["gemini-4-neon-high"],
                        "reviewer_model": "gemini-4-neon-high",
                        "max_retries": 1,
                        "gate_timeout_sec": 60,
                        "pre_gate_baseline": True,
                        "gates": ["echo gate"],
                    }
                }
            }
            config = {"agent": {"resume_worker_sessions": False}, "git": {"auto_commit": False}}

            with mock.patch.object(mp, "AUDIT_LOG_FILE", audit_file), mock.patch.object(
                mp, "FEEDBACK_FILE", feedback_file
            ), mock.patch.object(mp, "CONFIG_FILE", cfg_file), mock.patch.object(
                mp, "snapshot_protected_files", return_value={}
            ), mock.patch.object(
                mp, "collect_cross_repo_diff", return_value="diff"
            ), mock.patch.object(
                mp, "run_agent", side_effect=fake_run_agent
            ), mock.patch.object(
                mp, "run_gate", side_effect=fake_run_gate
            ):
                outcome, _, err = mp.run_stage(
                    slice_obj=slice_obj,
                    profile_name="scala-persistence",
                    profile_cfg=profile_cfg,
                    stage_name="harden",
                    config=config,
                    slice_packet_text="# Packet",
                    dry_run=False,
                    no_git_commit=True,
                )
                self.assertEqual(outcome, "ok", err)

                all_rows = read_audit_rows()
                # 4 phases (pre_gate_baseline, worker, gate, reviewer) x (start + done) = 8 rows
                self.assertEqual(len(all_rows), 8)
                self.assertEqual(
                    [(r["phase"], r["event"]) for r in all_rows],
                    [
                        ("pre_gate_baseline", "start"),
                        ("pre_gate_baseline", "done"),
                        ("worker", "start"),
                        ("worker", "done"),
                        ("gate", "start"),
                        ("gate", "done"),
                        ("reviewer", "start"),
                        ("reviewer", "done"),
                    ],
                )
                for r in all_rows:
                    self.assertIn("ts", r)
                    self.assertEqual(r["slice_id"], "W-TEST-01")
                    self.assertEqual(r["stage"], "harden")
                    if r["event"] == "start":
                        self.assertNotIn("elapsed_sec", r)
                    else:
                        self.assertIn("elapsed_sec", r)

                # Default load_slice_audit excludes start rows; include_start=True returns all 8
                done_only = mp.load_slice_audit("W-TEST-01")
                self.assertEqual(len(done_only), 4)
                self.assertEqual(len(mp.load_slice_audit("W-TEST-01", include_start=True)), 8)

                # Replay stats parity: new audit (start+done, filtered by event!='start') == legacy (done-only without event)
                legacy_rows = [{k: v for k, v in r.items() if k != "event"} for r in done_only]

                def compute_stats(rows: list[dict]) -> dict:
                    ev = [a for a in rows if a.get("slice_id") == "W-TEST-01" and a.get("event") != "start"]
                    return {
                        "workerRuns": sum(1 for a in ev if a.get("phase") == "worker"),
                        "reviewerRuns": sum(1 for a in ev if a.get("phase") == "reviewer"),
                        "gateRuns": sum(1 for a in ev if a.get("phase") == "gate"),
                        "gatePass": sum(1 for a in ev if a.get("phase") == "gate" and a.get("ok")),
                        "elapsed": round(sum(a.get("elapsed_sec") or 0 for a in ev), 2),
                    }

                self.assertEqual(compute_stats(all_rows), compute_stats(legacy_rows))
                self.assertEqual(
                    compute_stats(all_rows),
                    {"workerRuns": 1, "reviewerRuns": 1, "gateRuns": 1, "gatePass": 1, "elapsed": 60.5},
                )

    def test_worker_timeout_skips_gate_before_final_attempt(self) -> None:
        """Worker rc=124 on Attempt 1 (< max_retries) must skip heavy Gate and jump straight to Attempt 2."""
        with tempfile.TemporaryDirectory() as td:
            td_path = pathlib.Path(td)
            audit_file = td_path / "audit.jsonl"
            feedback_file = td_path / "feedback.md"
            rf_dir = td_path / "round_feedback"
            cfg_file = td_path / "pipeline_config.json"
            guardrail_file = td_path / "AGENTS.md"
            prompt_file = td_path / "prompt.md"
            cfg_file.write_text("{}", encoding="utf-8")
            guardrail_file.write_text("# Guardrails\n", encoding="utf-8")
            prompt_file.write_text("# Prompt\n", encoding="utf-8")

            worker_calls = {"n": 0}
            gate_calls = {"n": 0}

            def fake_run_agent(*args, **kwargs):
                if kwargs.get("is_reviewer"):
                    return 0, "VERDICT: APPROVE\n", 5.0, {"conversation_id": "rev-1"}
                worker_calls["n"] += 1
                if worker_calls["n"] == 1:
                    return 124, "timeout", 1200.0, {"conversation_id": "wrk-1"}
                return 0, "done", 10.0, {"conversation_id": "wrk-1"}

            def fake_run_gate(*args, **kwargs):
                gate_calls["n"] += 1
                return True, "ok", 3.0, "echo gate", {"rc": 0, "findings_count": 0}

            slice_obj = {"id": "W-TO-01", "title": "Timeout Probe", "slice_spec": "ProbeSpec"}
            profile_cfg = {
                "stages": {
                    "harden": {
                        "worker_prompt": str(prompt_file),
                        "reviewer_prompt": str(prompt_file),
                        "guardrails_files": [str(guardrail_file)],
                        "worker_models": ["gemini-4-neon-high", "gemini-4-neon-high"],
                        "reviewer_model": "gemini-4-neon-high",
                        "max_retries": 2,
                        "gate_timeout_sec": 60,
                        "pre_gate_baseline": False,
                        "gates": ["echo gate"],
                    }
                }
            }
            config = {"agent": {"resume_worker_sessions": True, "max_worker_resumes": 1}, "git": {"auto_commit": False}}

            with mock.patch.object(mp, "AUDIT_LOG_FILE", audit_file), mock.patch.object(
                mp, "FEEDBACK_FILE", feedback_file
            ), mock.patch.object(mp, "ROUND_FEEDBACK_DIR", rf_dir), mock.patch.object(
                mp, "CONFIG_FILE", cfg_file
            ), mock.patch.object(mp, "snapshot_protected_files", return_value={}), mock.patch.object(
                mp, "collect_cross_repo_diff", return_value="diff"
            ), mock.patch.object(mp, "run_agent", side_effect=fake_run_agent), mock.patch.object(
                mp, "run_gate", side_effect=fake_run_gate
            ):
                outcome, _, err = mp.run_stage(
                    slice_obj=slice_obj,
                    profile_name="scala-persistence",
                    profile_cfg=profile_cfg,
                    stage_name="harden",
                    config=config,
                    slice_packet_text="# Packet",
                    dry_run=False,
                    no_git_commit=True,
                )
                self.assertEqual(outcome, "ok", err)
                self.assertEqual(worker_calls["n"], 2)
                self.assertEqual(gate_calls["n"], 1, "Attempt 1 timeout must NOT invoke Gate")

    def test_ring5_retro_appends_improvements_and_fail_closed_validation(self) -> None:
        """Acceptance probe: retro appends valid improvement entries without altering history; bad JSON fails closed."""
        with tempfile.TemporaryDirectory() as td:
            td_path = pathlib.Path(td)
            imp_file = td_path / "improvements.json"
            retro_dir = td_path / "retro"
            audit_file = td_path / "audit.jsonl"
            rf_dir = td_path / "round_feedback"
            guardrail_file = td_path / "AGENTS.md"
            prompt_file = td_path / "retro.md"
            guardrail_file.write_text("# Guardrails\n", encoding="utf-8")
            prompt_file.write_text("# Retro Prompt\n", encoding="utf-8")

            seed = [
                {
                    "date": "2026-12-24",
                    "link": "gate",
                    "problem": "seed problem",
                    "fix": "seed fix",
                    "expect": "cycle↓",
                }
            ]
            imp_file.write_text(json.dumps(seed, ensure_ascii=False), encoding="utf-8")

            retro_output = (
                "# Report\n\n"
                "```json improvements_entries\n"
                "[\n"
                "  {\n"
                '    "date": "2026-12-25",\n'
                '    "link": "pipeline",\n'
                '    "problem": "W2b1-03 worker rc=124 triggered 30m gate",\n'
                '    "fix": "monarch_pipeline.py timeout short-circuit",\n'
                '    "expect": "cycle(min/rule)↓"\n'
                "  }\n"
                "]\n"
                "```\n"
            )

            cfg = {
                "ring5_retrospective": {
                    "enabled": True,
                    "trigger": "always",
                    "model": "gemini-4-neon-high",
                    "prompt_file": str(prompt_file),
                    "guardrails_files": [str(guardrail_file)],
                    "evolution_targets": ["AGENTS.md"],
                }
            }
            slice_obj = {"id": "W2b1-03", "title": "Test", "slice_start_sha": "626c5da"}

            with mock.patch.object(mp, "IMPROVEMENTS_FILE", imp_file), mock.patch.object(
                mp, "RETRO_DIR", retro_dir
            ), mock.patch.object(mp, "AUDIT_LOG_FILE", audit_file), mock.patch.object(
                mp, "ROUND_FEEDBACK_DIR", rf_dir
            ), mock.patch.object(
                mp, "collect_cross_repo_diff", return_value="diff"
            ), mock.patch.object(
                mp, "run_agent", return_value=(0, retro_output, 12.3, {"conversation_id": "r5-1"})
            ):
                ok, report_path, _, err = mp.run_ring5_retrospective(
                    slice_obj=slice_obj,
                    profile_name="scala-persistence",
                    config=cfg,
                    slice_packet_text="# Packet",
                    dry_run=False,
                )
                self.assertTrue(ok, err)
                self.assertIsNotNone(report_path)

                updated = json.loads(imp_file.read_text(encoding="utf-8"))
                self.assertEqual(len(updated), 2)
                self.assertEqual(updated[0], seed[0], "Historical entries must remain untouched")
                self.assertEqual(updated[1]["link"], "pipeline")
                self.assertEqual(updated[1]["date"], "2026-12-25")

            # Fail-closed checks on malformed JSON / invalid link
            imp_file.write_text("{broken json", encoding="utf-8")
            with self.assertRaises(ValueError):
                mp.validate_improvements_file(imp_file)

            imp_file.write_text(
                json.dumps([{"date": "2026-12-25", "link": "unknown_link", "problem": "p", "fix": "f", "expect": "e"}]),
                encoding="utf-8",
            )
            with self.assertRaises(ValueError):
                mp.validate_improvements_file(imp_file)

    def test_worker_resume_usage_delta_and_dashboard_dedup(self) -> None:
        # 1. Pure compute_delta_usage unit checks (fresh, resumed growth, quota-abort identical)
        d1, c1 = mp.compute_delta_usage(
            {"input_tokens": 647648, "output_tokens": 25678, "cache_read_tokens": 5693618, "total_tokens": 673326},
            None,
        )
        self.assertEqual(d1["input_tokens"], 647648)
        self.assertEqual(c1["input_tokens"], 647648)

        d2, c2 = mp.compute_delta_usage(
            {"input_tokens": 1317712, "output_tokens": 31176, "cache_read_tokens": 8115011, "total_tokens": 1348888},
            c1,
        )
        self.assertEqual(d2["input_tokens"], 670064)
        self.assertEqual(d2["output_tokens"], 5498)
        self.assertEqual(d2["cache_read_tokens"], 2421393)
        self.assertEqual(c2["input_tokens"], 1317712)

        # Identical cumulative usage (e.g. quota rc=3 zero-turn abort) -> zero delta
        d3, c3 = mp.compute_delta_usage(
            {"input_tokens": 1317712, "output_tokens": 31176, "cache_read_tokens": 8115011, "total_tokens": 1348888},
            c2,
        )
        self.assertEqual(d3["input_tokens"], 0)
        self.assertEqual(d3["output_tokens"], 0)
        self.assertEqual(c3["input_tokens"], 1317712)

        # 2. End-to-end execute_stage resume flow writes delta usage + usage_is_delta + cumulative_usage
        with tempfile.TemporaryDirectory() as tmp:
            td = pathlib.Path(tmp)
            prompt_file = td / "prompt.md"
            prompt_file.write_text("# Role\n", encoding="utf-8")
            audit_file = td / "audit.jsonl"
            fb_file = td / "feedback.md"
            rf_dir = td / "round_feedback"
            cfg_file = td / "pipeline_config.json"
            cfg_file.write_text("{}", encoding="utf-8")

            profile_cfg = {
                "guardrails": [],
                "stages": {
                    "harden": {
                        "worker_prompt": str(prompt_file),
                        "reviewer_prompt": str(prompt_file),
                        "worker_models": ["m1"],
                        "reviewer_model": "m2",
                        "max_retries": 3,
                        "pre_gate_baseline": False,
                        "gates": ["echo gate"],
                    }
                },
            }
            cfg = {
                "agent": {"resume_worker_sessions": True, "max_worker_resumes": 2},
                "git": {"auto_commit": False},
            }
            slice_obj = {"id": "S-DELTA", "title": "delta usage test", "worker_sessions": {}}

            calls = {"worker": 0}

            def fake_run_agent(**kwargs):
                if kwargs.get("is_reviewer"):
                    return (
                        0,
                        "VERDICT: APPROVE\n",
                        2.0,
                        {"conversation_id": "rev-1", "usage": {"input_tokens": 1000, "output_tokens": 200}},
                    )
                calls["worker"] += 1
                if calls["worker"] == 1:
                    return (
                        124,
                        "timeout",
                        1200.0,
                        {
                            "conversation_id": "conv-shared",
                            "usage": {"input_tokens": 600, "output_tokens": 100, "cache_read_tokens": 5000},
                        },
                    )
                return (
                    0,
                    "done",
                    300.0,
                    {
                        "conversation_id": "conv-shared",
                        "usage": {"input_tokens": 1000, "output_tokens": 140, "cache_read_tokens": 7500},
                    },
                )

            with (
                mock.patch.object(mp, "AUDIT_LOG_FILE", audit_file),
                mock.patch.object(mp, "FEEDBACK_FILE", fb_file),
                mock.patch.object(mp, "ROUND_FEEDBACK_DIR", rf_dir),
                mock.patch.object(mp, "CONFIG_FILE", cfg_file),
                mock.patch.object(mp, "snapshot_protected_files", return_value={}),
                mock.patch.object(mp, "collect_cross_repo_diff", return_value="diff"),
                mock.patch.object(mp, "run_agent", side_effect=fake_run_agent),
                mock.patch.object(mp, "run_gate", return_value=(True, "ok", 1.0, "echo gate", {"rc": 0, "findings_count": 0})),
            ):
                status, _, err = mp.run_stage(
                    slice_obj=slice_obj,
                    profile_name="scala-persistence",
                    profile_cfg=profile_cfg,
                    stage_name="harden",
                    config=cfg,
                    slice_packet_text="# Packet",
                    dry_run=False,
                    no_git_commit=True,
                )

            self.assertEqual(status, "ok", err)
            rows = [json.loads(ln) for ln in audit_file.read_text(encoding="utf-8").splitlines() if ln.strip()]
            w_done = [r for r in rows if r.get("phase") == "worker" and r.get("event") == "done"]
            self.assertEqual(len(w_done), 2)
            self.assertTrue(w_done[0]["usage_is_delta"])
            self.assertTrue(w_done[1]["usage_is_delta"])
            self.assertEqual(w_done[0]["usage"]["input_tokens"], 600)
            self.assertEqual(w_done[1]["usage"]["input_tokens"], 400)
            self.assertEqual(w_done[1]["usage"]["output_tokens"], 40)
            self.assertEqual(w_done[1]["cumulative_usage"]["input_tokens"], 1000)
            self.assertEqual(sum(r["usage"]["input_tokens"] for r in w_done), 1000)

            r_done = [r for r in rows if r.get("phase") == "reviewer" and r.get("event") == "done"]
            self.assertEqual(len(r_done), 1)
            self.assertTrue(r_done[0]["usage_is_delta"])

    def test_parse_reviewer_findings_handles_level4_numbered_defect_headings(self):
        sample = """### Concrete Defects Found

#### 1. Cross-Entity Identity Check Bypass (CRITICAL)
- **Origin**: `origin: code-defect`
- Counterexample details.

#### 2. Inactive Slot Projection Race (HIGH)
- **Origin**: `origin: code-defect`

#### 3. Missing Negative Probe (MEDIUM)
- **Origin**: `origin: test-gap`

FINDINGS_COUNT: 3
VERDICT: REJECT
"""
        parsed = mp.parse_reviewer_findings(sample, "REJECT")
        self.assertEqual(parsed["findings_count"], 3)
        self.assertEqual(parsed["findings_by_origin"], {"code-defect": 2, "test-gap": 1})

    def test_parse_reviewer_findings_honors_explicit_findings_count_trailer(self):
        sample = "Summary of issues without standard numbering.\nFINDINGS_COUNT: 4\nVERDICT: REJECT\n"
        parsed = mp.parse_reviewer_findings(sample, "REJECT")
        self.assertEqual(parsed["findings_count"], 4)

    def test_load_prior_audit_cumulative_usage_prevents_restart_double_count(self):
        with tempfile.TemporaryDirectory() as td:
            audit_file = pathlib.Path(td) / "audit.jsonl"
            audit_file.write_text(
                json.dumps(
                    {
                        "conversation_id": "conv-restarted",
                        "usage": {"input_tokens": 600, "output_tokens": 100},
                        "cumulative_usage": {"input_tokens": 1500, "output_tokens": 300},
                        "usage_is_delta": True,
                    }
                )
                + "\n",
                encoding="utf-8",
            )
            with mock.patch.object(mp, "AUDIT_LOG_FILE", audit_file):
                prior = mp.load_prior_audit_cumulative_usage("conv-restarted")
                merged = mp.merge_usage_watermarks(None, prior)
                delta, next_cum = mp.compute_delta_usage({"input_tokens": 1900, "output_tokens": 380}, merged)
                self.assertEqual(delta, {"input_tokens": 400, "output_tokens": 80})
                self.assertEqual(next_cum, {"input_tokens": 1900, "output_tokens": 380})

    def test_worker_cache_ceiling_resets_session_and_zero_turn_crash_zeros_delta(self):
        with tempfile.TemporaryDirectory() as tmp:
            td = pathlib.Path(tmp)
            prompt_file = td / "prompt.md"
            prompt_file.write_text("# Role\n", encoding="utf-8")
            audit_file = td / "audit.jsonl"
            fb_file = td / "feedback.md"
            rf_dir = td / "round_feedback"
            cfg_file = td / "pipeline_config.json"
            cfg_file.write_text("{}", encoding="utf-8")

            profile_cfg = {
                "guardrails": [],
                "stages": {
                    "code": {
                        "worker_prompt": str(prompt_file),
                        "reviewer_prompt": str(prompt_file),
                        "worker_models": ["m1"],
                        "reviewer_model": "m2",
                        "max_retries": 2,
                        "pre_gate_baseline": False,
                        "gates": ["echo gate"],
                    }
                },
            }
            cfg = {
                "agent": {
                    "resume_worker_sessions": True,
                    "max_worker_resumes": 3,
                    "max_resume_cache_read_tokens": 8_000_000,
                },
                "git": {"auto_commit": False},
            }
            slice_obj = {
                "id": "S-CACHE",
                "title": "cache ceiling test",
                "worker_sessions": {"code": "conv-heavy"},
                "worker_session_usage": {"conv-heavy": {"cache_read_tokens": 9_500_000, "input_tokens": 500_000}},
            }
            seen_resumes = []

            def fake_run_agent(**kwargs):
                if kwargs.get("is_reviewer"):
                    return (0, "FINDINGS_COUNT: 0\nVERDICT: APPROVE\n", 1.0, {"conversation_id": "rev-c"})
                seen_resumes.append(kwargs.get("resume_conversation_id"))
                if len(seen_resumes) == 1:
                    return (
                        3,
                        "crash before turn",
                        5.0,
                        {"conversation_id": "conv-fresh-1", "num_turns": 0, "usage": {"input_tokens": 943540}},
                    )
                return (
                    0,
                    "ok",
                    10.0,
                    {"conversation_id": "conv-fresh-2", "num_turns": 2, "usage": {"input_tokens": 120000}},
                )

            with (
                mock.patch.object(mp, "AUDIT_LOG_FILE", audit_file),
                mock.patch.object(mp, "FEEDBACK_FILE", fb_file),
                mock.patch.object(mp, "ROUND_FEEDBACK_DIR", rf_dir),
                mock.patch.object(mp, "CONFIG_FILE", cfg_file),
                mock.patch.object(mp, "snapshot_protected_files", return_value={}),
                mock.patch.object(mp, "collect_cross_repo_diff", return_value="diff"),
                mock.patch.object(mp, "run_agent", side_effect=fake_run_agent),
                mock.patch.object(mp, "run_gate", return_value=(True, "ok", 1.0, "echo gate", {"rc": 0, "findings_count": 0})),
            ):
                status, _, err = mp.run_stage(
                    slice_obj=slice_obj,
                    profile_name="readside-backend",
                    profile_cfg=profile_cfg,
                    stage_name="code",
                    config=cfg,
                    slice_packet_text="# Packet",
                    dry_run=False,
                    no_git_commit=True,
                )

            self.assertEqual(status, "ok", err)
            self.assertIsNone(seen_resumes[0], "Session exceeding cache ceiling must reset to fresh session")
            rows = [json.loads(ln) for ln in audit_file.read_text(encoding="utf-8").splitlines() if ln.strip()]
            w_done = [r for r in rows if r.get("phase") == "worker" and r.get("event") == "done"]
            self.assertEqual(w_done[0]["usage"]["input_tokens"], 0, "rc=3 zero-turn crash must not inflate usage delta")
            self.assertEqual(w_done[1]["usage"]["input_tokens"], 120000)

    def test_validate_ears_infra_and_cross_wave_partition(self) -> None:
        """Ring 5 regression: infra slices allow empty ears_files and cross-wave EARS updates enforce specify<->impl parity without dragging unrelated old-wave files."""
        with tempfile.TemporaryDirectory() as td:
            specs = pathlib.Path(td) / "slice_specs"
            (specs / "wave_2a1").mkdir(parents=True)
            (specs / "wave_2b4").mkdir(parents=True)
            (specs / "wave_2a1" / "host_depart.ears").write_text("# @req: REQ-5.1\n", encoding="utf-8")
            (specs / "wave_2a1" / "host_unrelated.ears").write_text("# @req: REQ-5.1\n", encoding="utf-8")
            (specs / "wave_2b4" / "custody_reserve.ears").write_text("# @req: REQ-5.1\n", encoding="utf-8")

            with mock.patch.object(mp, "SLICE_SPECS_DIR", specs):
                # 1. infra empty ears_files allowed; rules empty ears_files rejected
                infra_errs = mp.validate_slice_ears_files(
                    {"id": "W2b3-02", "slice_kind": "infra", "ears_files": []},
                    require_tck_match=False,
                )
                self.assertEqual(infra_errs, [])
                rules_errs = mp.validate_slice_ears_files(
                    {"id": "W2b4-01a", "slice_kind": "rules", "ears_files": []},
                    require_tck_match=False,
                )
                self.assertTrue(any("EARS_FILES_EMPTY" in e for e in rules_errs))

                # 2. Clean cross-wave update passes without demanding wave_2a1/host_unrelated.ears
                clean_slices = [
                    {
                        "id": "W2b4-00",
                        "stages": ["specify"],
                        "ears_files": ["wave_2b4/custody_reserve.ears", "wave_2a1/host_depart.ears"],
                    },
                    {
                        "id": "W2b4-01a",
                        "stages": ["code", "harden"],
                        "ears_files": ["wave_2b4/custody_reserve.ears", "wave_2a1/host_depart.ears"],
                    },
                ]
                errs, summaries = mp.validate_wave_ears_partition(clean_slices)
                self.assertEqual(errs, [])
                self.assertEqual(len(summaries), 1)
                self.assertIn("1/1 .ears + 1 cross-wave", summaries[0])

                # 3. Cross-wave file in specify but unassigned to any impl slice fails closed
                missing_impl = [
                    {
                        "id": "W2b4-00",
                        "stages": ["specify"],
                        "ears_files": ["wave_2b4/custody_reserve.ears", "wave_2a1/host_depart.ears"],
                    },
                    {
                        "id": "W2b4-01a",
                        "stages": ["code", "harden"],
                        "ears_files": ["wave_2b4/custody_reserve.ears"],
                    },
                ]
                errs_missing, _ = mp.validate_wave_ears_partition(missing_impl)
                self.assertTrue(any("CROSS_WAVE_EARS_UNASSIGNED" in e for e in errs_missing))

                # 4. Cross-wave file claimed by two impl slices fails closed
                overlap_impl = [
                    {
                        "id": "W2b4-00",
                        "stages": ["specify"],
                        "ears_files": ["wave_2b4/custody_reserve.ears", "wave_2a1/host_depart.ears"],
                    },
                    {
                        "id": "W2b4-01a",
                        "stages": ["code", "harden"],
                        "ears_files": ["wave_2b4/custody_reserve.ears", "wave_2a1/host_depart.ears"],
                    },
                    {
                        "id": "W2b4-02",
                        "stages": ["code", "harden"],
                        "ears_files": ["wave_2a1/host_depart.ears"],
                    },
                ]
                errs_overlap, _ = mp.validate_wave_ears_partition(overlap_impl)
                self.assertTrue(any("CROSS_WAVE_EARS_OVERLAP" in e for e in errs_overlap))


class TestRing5PipelineHardening(unittest.TestCase):
    """Ring 5 regression tests for W2b1-W2b4 forensic findings:
    1. parse_reviewer_findings respects standalone FINDINGS_COUNT trailer even with nested numbered steps.
    2. collect_cross_repo_diff preserves primary Untracked Manifest above diff truncation & does not let clean extra repos steal budget.
    """

    def test_parse_reviewer_findings_prefers_explicit_trailer_over_nested_lists(self):
        sample = """### Adversarial Code Review
#### Findings
1. **First real defect** — `origin: code-defect`
   - Steps:
     1. step one
     2. step two
     3. step three
2. **Second real defect** — `origin: test-gap`
   - Counterexample:
     1. sub-case a
     2. sub-case b

FINDINGS_COUNT: 2
VERDICT: REJECT
"""
        parsed = mp.parse_reviewer_findings(sample, "REJECT")
        self.assertEqual(parsed["findings_count"], 2)
        self.assertEqual(parsed["findings_by_origin"], {"code-defect": 1, "test-gap": 1})

    def test_collect_cross_repo_diff_keeps_manifest_and_reallocates_clean_extra_budget(self):
        big_diff = "+" + ("x" * 25_000) + "\n"
        fake_manifest = "- `src/main/scala/NewFileA.scala` (1234 bytes, 40 lines)\n- `src/main/scala/NewFileB.scala` (5678 bytes, 150 lines)"
        cfg = {
            "git": {
                "extra_diff_repos": [
                    {"label": f"clean-{i}", "path": f"/nonexistent/clean-{i}"}
                    for i in range(7)
                ]
            }
        }

        def fake_subproc(cmd, timeout_sec=15, **kwargs):
            if cmd[:2] == ["git", "status"]:
                return 0, " M Foo.scala\n?? src/main/scala/NewFileA.scala\n", "", 0.01
            if cmd[:3] == ["git", "diff", "--stat"]:
                return 0, " Foo.scala | 500 ++++\n", "", 0.01
            if cmd[:2] == ["git", "diff"]:
                return 0, big_diff, "", 0.01
            return 0, "", "", 0.01

        with mock.patch.object(mp, "run_subprocess", side_effect=fake_subproc), \
             mock.patch.object(mp, "_collect_untracked_manifest", return_value=fake_manifest):
            out = mp.collect_cross_repo_diff(cfg, base_ref="HEAD", max_chars=20_000)
            # Manifest MUST appear BEFORE raw diff and NEVER be truncated away
            self.assertIn("src/main/scala/NewFileA.scala", out)
            self.assertIn("src/main/scala/NewFileB.scala", out)
            self.assertLess(out.index("Untracked New Files Manifest"), out.index("### git diff HEAD"))
            # With 7 clean extra repos, primary diff MUST get well over the old 20000//8=2500 budget (>14k chars!)
            self.assertGreater(len(out), 15_000)

    def test_pre_gate_tool_fault_aborts_without_dispatching_worker(self):
        """R-36: pre_gate_baseline failure_kind=tool_fault (e.g. OOM) MUST fast-fail instead of dispatching Worker."""
        with tempfile.TemporaryDirectory() as td:
            td_path = pathlib.Path(td)
            audit_file = td_path / "audit.jsonl"
            feedback_file = td_path / "feedback.md"
            rf_dir = td_path / "round_feedback"
            cfg_file = td_path / "pipeline_config.json"
            guardrail_file = td_path / "AGENTS.md"
            prompt_file = td_path / "prompt.md"
            cfg_file.write_text("{}", encoding="utf-8")
            guardrail_file.write_text("# Guardrails\n", encoding="utf-8")
            prompt_file.write_text("# Prompt\n", encoding="utf-8")

            worker_called = {"n": 0}

            def fake_run_agent(*args, **kwargs):
                worker_called["n"] += 1
                return 0, "should not run", 1.0, {}

            def fake_run_gate(*args, **kwargs):
                return False, "java.lang.OutOfMemoryError", 10.0, "gate --tier2", {
                    "rc": 1,
                    "failure_kind": "tool_fault",
                    "findings_count": 0,
                }

            slice_obj = {"id": "W-TOOLFAULT", "title": "OOM probe", "slice_spec": "ProbeSpec"}
            profile_cfg = {
                "stages": {
                    "harden": {
                        "worker_prompt": str(prompt_file),
                        "reviewer_prompt": str(prompt_file),
                        "guardrails_files": [str(guardrail_file)],
                        "worker_models": ["gemini-4-neon-high"],
                        "reviewer_model": "gemini-4-neon-high",
                        "max_retries": 2,
                        "gate_timeout_sec": 60,
                        "pre_gate_baseline": True,
                        "gates": ["gate --tier2"],
                    }
                }
            }
            config = {"agent": {"resume_worker_sessions": False}, "git": {"auto_commit": False}}
            with mock.patch.object(mp, "AUDIT_LOG_FILE", audit_file), mock.patch.object(
                mp, "FEEDBACK_FILE", feedback_file
            ), mock.patch.object(mp, "ROUND_FEEDBACK_DIR", rf_dir), mock.patch.object(
                mp, "CONFIG_FILE", cfg_file
            ), mock.patch.object(mp, "run_agent", side_effect=fake_run_agent), mock.patch.object(
                mp, "run_gate", side_effect=fake_run_gate
            ):
                outcome, _, err = mp.run_stage(
                    slice_obj=slice_obj,
                    profile_name="scala-persistence",
                    profile_cfg=profile_cfg,
                    stage_name="harden",
                    config=config,
                    slice_packet_text="# Packet",
                    dry_run=False,
                    no_git_commit=True,
                )
                self.assertEqual(outcome, "failed")
                self.assertIn("PRE_GATE_TOOL_FAULT", err or "")
                self.assertEqual(worker_called["n"], 0)

    def test_cold_start_rc3_auto_retries_and_audit_rows_include_run_id(self):
        """R-36: cold-start rc=3 (<90s, resumed=False) auto-retries without burning attempt; all audit rows carry run_id."""
        with tempfile.TemporaryDirectory() as td:
            td_path = pathlib.Path(td)
            audit_file = td_path / "audit.jsonl"
            feedback_file = td_path / "feedback.md"
            cfg_file = td_path / "pipeline_config.json"
            guardrail_file = td_path / "AGENTS.md"
            prompt_file = td_path / "prompt.md"
            cfg_file.write_text("{}", encoding="utf-8")
            guardrail_file.write_text("# Guardrails\n", encoding="utf-8")
            prompt_file.write_text("# Prompt\n", encoding="utf-8")

            worker_calls = {"n": 0}

            def fake_run_agent(*args, **kwargs):
                if kwargs.get("is_reviewer"):
                    return 0, "VERDICT: APPROVE\n", 5.0, {"conversation_id": "rev-r36"}
                worker_calls["n"] += 1
                if worker_calls["n"] == 1:
                    return 3, "transient cold start failure", 22.0, {"conversation_id": "wrk-fail"}
                return 0, "worker ok", 15.0, {"conversation_id": "wrk-ok"}

            def fake_run_gate(*args, **kwargs):
                return True, "ok", 2.0, "echo gate", {"rc": 0, "findings_count": 0}

            slice_obj = {"id": "W-RC3", "title": "RC3 probe", "slice_spec": "ProbeSpec"}
            profile_cfg = {
                "stages": {
                    "code": {
                        "worker_prompt": str(prompt_file),
                        "reviewer_prompt": str(prompt_file),
                        "guardrails_files": [str(guardrail_file)],
                        "worker_models": ["gemini-4-neon-high"],
                        "reviewer_model": "gemini-4-neon-high",
                        "max_retries": 1,
                        "gate_timeout_sec": 60,
                        "gates": ["echo gate"],
                    }
                }
            }
            config = {"agent": {"resume_worker_sessions": False}, "git": {"auto_commit": False}}
            with mock.patch.object(mp, "AUDIT_LOG_FILE", audit_file), mock.patch.object(
                mp, "FEEDBACK_FILE", feedback_file
            ), mock.patch.object(mp, "CONFIG_FILE", cfg_file), mock.patch.object(
                mp, "snapshot_protected_files", return_value={}
            ), mock.patch.object(mp, "collect_cross_repo_diff", return_value="diff"), mock.patch.object(
                mp, "run_agent", side_effect=fake_run_agent
            ), mock.patch.object(mp, "run_gate", side_effect=fake_run_gate), mock.patch.object(
                mp.time, "sleep", return_value=None
            ):
                outcome, _, err = mp.run_stage(
                    slice_obj=slice_obj,
                    profile_name="scala-persistence",
                    profile_cfg=profile_cfg,
                    stage_name="code",
                    config=config,
                    slice_packet_text="# Packet",
                    dry_run=False,
                    no_git_commit=True,
                )
                self.assertEqual(outcome, "ok", err)
                self.assertEqual(worker_calls["n"], 2)
                rows = [json.loads(ln) for ln in audit_file.read_text(encoding="utf-8").splitlines() if ln.strip()]
                for r in rows:
                    if r.get("phase") in ("worker", "reviewer"):
                        self.assertTrue(r.get("run_id"), f"Missing run_id on {r}")


if __name__ == "__main__":
    unittest.main(verbosity=2)
