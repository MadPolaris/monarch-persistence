#!/usr/bin/env python3
"""
Monarch 0.4.0 Deterministic Outer Pipeline Orchestrator (v3 — Single-Source Harness)
====================================================================================
Zero-dependency Python 3.10+ outer scheduler for UB-Mode + Six-Ring Feedback Loop:
  - Single-source gates: delegates 100% to authoritative repo gate scripts
    (e.g. ./scripts/monarch-persistence-gate.sh --tier0 / --tier1 / --tier2).
    Legacy built-in purity/weak-assertion checks are permanently retired.
  - Auto-records `slice_start_sha` at slice start and substitutes `{slice_spec}`,
    `{slice_start_sha}`, `{slice_id}`, `{stage}`, `{tier2_extra_args}` in gates.
  - Native `agy` CLI stdin execution (`pass_assembled_via_stdin: true`, verified
    model IDs from `agy models`, clean stdout/stderr).
  - Stage-level Human Gate (`human_gate: true` / `--stop-after <stage>`) +
    `approve <slice_id>` sign-off command.
  - Cross-stage feedback accumulation (`.pipeline/round_feedback/<slice_id>.jsonl`)
    feeding an end-of-round Ring 5 Attribution & Tooling/Gate/Skill Hardening
    report + mandatory human discussion gate before marking a slice `done`.
  - Cross-repo read-only diff (`extra_diff_repos`, e.g. `../knowledge_base/monarch`)
    while restricting auto-commit strictly to the current code sub-repo.
  - Single-source guardrails: directly reads repo `AGENTS.md` and
    `monarch_guardrails_catalog.md` (`C-01..C-12`, `R-01..R-13`) with zero copy.

Usage:
  python3 monarch_pipeline.py init
  python3 monarch_pipeline.py slice --spec ../knowledge_base/monarch/monarch_v0_4_rewrite_execution_plan.md --focus "Wave 2b1"
  python3 monarch_pipeline.py status
  python3 monarch_pipeline.py run --dry-run
  python3 monarch_pipeline.py run --dry-run --simulate-approvals
  python3 monarch_pipeline.py run --slice-id W2b1-01
  python3 monarch_pipeline.py approve W2b1-01 --note "Step 1 EARS + Contract TCK approved"
  python3 monarch_pipeline.py unblock W2b1-01
  python3 monarch_pipeline.py retro W2b1-01
"""

from __future__ import annotations

import argparse
import contextlib
import copy
import datetime as dt
import fcntl
import hashlib
import json
import os
import pathlib
import re
import shlex
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from typing import Any, Iterator, Optional


# =============================================================================
# Constants & Paths (Anchored to Repository Root — Never CWD-Dependent)
# =============================================================================

REPO_ROOT = pathlib.Path(__file__).resolve().parent
SLICE_SPECS_DIR = (REPO_ROOT / ".." / "knowledge_base" / "monarch" / "slice_specs").resolve()
MONARCH_KB_DIR = SLICE_SPECS_DIR.parent
TEST_SCALA_DIR = REPO_ROOT / "src" / "test" / "scala"
PIPELINE_DIR = REPO_ROOT / ".pipeline"
CONFIG_FILE = PIPELINE_DIR / "pipeline_config.json"
SLICES_FILE = PIPELINE_DIR / "slices.json"
SLICE_PACKET_FILE = PIPELINE_DIR / "slice_packet.md"
FEEDBACK_FILE = PIPELINE_DIR / "feedback.md"
ROUND_FEEDBACK_DIR = PIPELINE_DIR / "round_feedback"
RETRO_DIR = PIPELINE_DIR / "retro"
RUNTIME_DIR = PIPELINE_DIR / "runtime"
LOCK_FILE = RUNTIME_DIR / "pipeline.lock"
KEY_POOL_STATE_FILE = RUNTIME_DIR / "key_pool_state.json"
LOGS_DIR = PIPELINE_DIR / "logs"
IMPROVEMENTS_FILE = REPO_ROOT / "tools" / "dashboard" / "improvements.json"
IMPROVEMENTS_ALLOWED_LINKS = frozenset(
    {"specifier", "code", "harden", "gate", "ledger", "reviewer", "pipeline"}
)
IMPROVEMENTS_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
IMPROVEMENTS_BLOCK_RE = re.compile(
    r"```json\s+improvements_entries\s*\n(.*?)```", re.DOTALL | re.IGNORECASE
)
AUDIT_LOG_FILE = LOGS_DIR / "audit.jsonl"
GATE_STEPS_LOG_FILE = LOGS_DIR / "gate_steps.jsonl"
GATE_STEPS_DIR = LOGS_DIR / "gate_steps"

GEMINI_CONFIG_FILE = pathlib.Path.home() / ".gemini" / "config" / "config.json"
GEMINI_SETTINGS_FILE = pathlib.Path.home() / ".gemini" / "antigravity-cli" / "settings.json"

_ACTIVE_SECRET_VALUES: set[str] = set()
SECRET_REGEX_PATTERNS = (
    re.compile(r"\bsk-[A-Za-z0-9_-]{20,}\b"),
    re.compile(r"\bAIza[0-9A-Za-z_-]{20,}\b"),
)

STAGES_ORDER = ("specify", "code", "harden")
VERDICT_RE = re.compile(r"^\s*VERDICT:\s*(APPROVE|REJECT)\s*$", re.IGNORECASE)

PROTECTED_HARNESS_PATHS = (
    "monarch_pipeline.py",
    ".pipeline/pipeline_config.json",
    "scripts/monarch-persistence-gate.sh",
    "scripts/gate-step-recorder.mjs",
    "scripts/verify-wave2b2-binding.mjs",
    "scripts/verify-coverage-matrix-probes.mjs",
    "scripts/scala-mutation-gate.mjs",
    "scripts/scala-crap-gate.mjs",
    "scripts/verify-p0-contract.mjs",
)

SINGLE_SOURCE_GUARDRAILS = [
    "AGENTS.md",
    "../.agents/skills/ub-mode-workflow/references/monarch_guardrails_catalog.md",
]


# =============================================================================
# Default Configuration (v3 — Native agy + Multi-Profile + Single-Source Gates)
# =============================================================================

DEFAULT_CONFIG: dict[str, Any] = {
    "$schema_version": "monarch-pipeline-v3",
    "default_profile": "scala-persistence",
    "agent": {
        "$comment": (
            "Verified empirically against local `/Users/zhongdj/.local/bin/agy`: "
            "`-p` requires an inline argument and ignores piped stdin, whereas "
            "invoking `agy` without `-p` with piped stdin (`pass_assembled_via_stdin: true`) "
            "automatically enters non-interactive print mode, exits 0, and emits clean text on stdout."
        ),
        "worker_command_template": [
            "agy",
            "--model",
            "{model}",
            "--mode",
            "auto",
            "--disable-slash-commands",
            "--output-format",
            "text",
            "--print-timeout",
            "{timeout_sec}s",
        ],
        "reviewer_command_template": [
            "agy",
            "--model",
            "{model}",
            "--disable-slash-commands",
            "--output-format",
            "text",
            "--print-timeout",
            "{timeout_sec}s",
        ],
        "pass_assembled_via_stdin": True,
        "timeout_sec": 900,
        "env": {},
        "auth_failover": {
            "enabled": True,
            "primary_mode": "personal",
            "use_no_server": True,
            "personal_settings": {"modelProvider": ""},
            "personal_unset_env": ["GEMINI_API_KEY", "GOOGLE_GEMINI_BASE_URL", "GEMINI_MODEL"],
            "tenant_settings": {"modelProvider": "gemini"},
            "target_env_var": "GEMINI_API_KEY",
            "extra_env_from_zshrc": ["GOOGLE_GEMINI_BASE_URL"],
            "keys_file": "~/.config/monarch_pipeline/gemini_keys.env",
            "zshrc_fallback": "~/.zshrc",
            "default_cooldown_sec": 3600,
            "insufficient_quota_cooldown_sec": 21600,
        },
    },
    "git": {
        "require_clean_worktree": True,
        "auto_commit": True,
        "commit_prefix": "pipeline",
        "extra_diff_repos": [
            {
                "label": "knowledge_base/monarch (parent repo, read-only diff — never auto-committed)",
                "path": "../knowledge_base/monarch",
            }
        ],
    },
    "slicer": {
        "model": "gemini-4-carbon-high",
        "prompt_file": ".pipeline/prompts/slicer.md",
        "guardrails_files": SINGLE_SOURCE_GUARDRAILS,
    },
    "ring5_retrospective": {
        "enabled": True,
        "trigger": "always",
        "human_gate": True,
        "model": "gemini-4-carbon-high",
        "prompt_file": ".pipeline/prompts/ring5_retrospective.md",
        "guardrails_files": SINGLE_SOURCE_GUARDRAILS,
        "evolution_targets": [
            "../metarch-truthsrc/lib/ears/",
            "scripts/monarch-persistence-gate.sh",
            "scripts/verify-p0-contract.mjs",
            "../knowledge_base/monarch/slice_specs/verify-slice-traceability.mjs",
            "../.agents/skills/ub-mode-workflow/SKILL.md",
            "../.agents/skills/ub-mode-workflow/references/monarch_guardrails_catalog.md",
            "AGENTS.md",
        ],
    },
    "profiles": {
        "scala-persistence": {
            "description": "monarch-persistence Wave 2b1+ / monarch-control-plane (UB-Mode + Epoch 7 Six-Gate Authority)",
            "stages": {
                "specify": {
                    "worker_prompt": ".pipeline/prompts/specifier.md",
                    "reviewer_prompt": ".pipeline/prompts/spec_reviewer.md",
                    "guardrails_files": SINGLE_SOURCE_GUARDRAILS,
                    "worker_models": [
                        "gemini-4-neon-high",
                        "gemini-4-neon-high",
                        "gemini-4-carbon-high",
                    ],
                    "reviewer_model": "gemini-4-neon-high",
                    "max_retries": 3,
                    "gate_timeout_sec": 300,
                    "human_gate": True,
                    "gates": [
                        "./scripts/monarch-persistence-gate.sh --tier0",
                    ],
                },
                "code": {
                    "worker_prompt": ".pipeline/prompts/coder.md",
                    "reviewer_prompt": ".pipeline/prompts/code_reviewer.md",
                    "guardrails_files": SINGLE_SOURCE_GUARDRAILS,
                    "worker_models": [
                        "gemini-helium-medium",
                        "gemini-4-neon-high",
                        "gemini-4-carbon-high",
                    ],
                    "reviewer_model": "gemini-4-neon-high",
                    "max_retries": 3,
                    "gate_timeout_sec": 900,
                    "human_gate": False,
                    "gates": [
                        "./scripts/monarch-persistence-gate.sh --tier1 \"*{slice_spec}\"",
                    ],
                },
                "harden": {
                    "worker_prompt": ".pipeline/prompts/harden_qa.md",
                    "reviewer_prompt": ".pipeline/prompts/final_reviewer.md",
                    "guardrails_files": SINGLE_SOURCE_GUARDRAILS,
                    "worker_models": [
                        "gemini-helium-medium",
                        "gemini-4-neon-high",
                        "gemini-4-neon-high",
                    ],
                    "reviewer_model": "gemini-4-neon-high",
                    "max_retries": 3,
                    "gate_timeout_sec": 1800,
                    "human_gate": False,
                    "gates": [
                        "./scripts/monarch-persistence-gate.sh --tier2 --changed-since {slice_start_sha} {tier2_extra_args}",
                    ],
                },
            },
        },
        "readside-backend": {
            "description": "Wave 2b2 monarch-readside projection fold, invariants I-1..I-10, SQLite WAL & read-only REST/SSE API",
            "stages": {
                "specify": {
                    "worker_prompt": ".pipeline/prompts/specifier.md",
                    "reviewer_prompt": ".pipeline/prompts/spec_reviewer.md",
                    "guardrails_files": SINGLE_SOURCE_GUARDRAILS,
                    "worker_models": [
                        "gemini-4-neon-high",
                        "gemini-4-neon-high",
                        "gemini-4-carbon-high",
                    ],
                    "reviewer_model": "gemini-4-neon-high",
                    "max_retries": 3,
                    "gate_timeout_sec": 300,
                    "human_gate": True,
                    "gates": [
                        "./scripts/monarch-persistence-gate.sh --tier0",
                    ],
                },
                "code": {
                    "worker_prompt": ".pipeline/prompts/coder.md",
                    "reviewer_prompt": ".pipeline/prompts/code_reviewer.md",
                    "guardrails_files": SINGLE_SOURCE_GUARDRAILS,
                    "worker_models": [
                        "gemini-helium-medium",
                        "gemini-4-neon-high",
                        "gemini-4-carbon-high",
                    ],
                    "reviewer_model": "gemini-4-neon-high",
                    "max_retries": 3,
                    "gate_timeout_sec": 900,
                    "human_gate": False,
                    "gates": [
                        "./scripts/monarch-persistence-gate.sh --tier1 \"*{slice_spec}\"",
                    ],
                },
                "harden": {
                    "worker_prompt": ".pipeline/prompts/harden_qa.md",
                    "reviewer_prompt": ".pipeline/prompts/final_reviewer.md",
                    "guardrails_files": SINGLE_SOURCE_GUARDRAILS,
                    "worker_models": [
                        "gemini-helium-medium",
                        "gemini-4-neon-high",
                        "gemini-4-neon-high",
                    ],
                    "reviewer_model": "gemini-4-neon-high",
                    "max_retries": 3,
                    "gate_timeout_sec": 1800,
                    "human_gate": False,
                    "gates": [
                        "./scripts/monarch-persistence-gate.sh --tier2 --changed-since {slice_start_sha} {tier2_extra_args}",
                    ],
                },
            },
        },
        "monitor-frontend": {
            "description": "Wave 2b2 monitoring/control UI state-machine & protocol layer (4K layout verified via browser screenshots)",
            "stages": {
                "specify": {
                    "worker_prompt": ".pipeline/prompts/specifier.md",
                    "reviewer_prompt": ".pipeline/prompts/spec_reviewer.md",
                    "guardrails_files": SINGLE_SOURCE_GUARDRAILS,
                    "worker_models": [
                        "gemini-4-neon-high",
                        "gemini-4-carbon-high",
                    ],
                    "reviewer_model": "gemini-4-neon-high",
                    "max_retries": 3,
                    "gate_timeout_sec": 300,
                    "human_gate": True,
                    "gates": [
                        "./scripts/monarch-persistence-gate.sh --tier0",
                    ],
                },
                "code": {
                    "worker_prompt": ".pipeline/prompts/coder.md",
                    "reviewer_prompt": ".pipeline/prompts/code_reviewer.md",
                    "guardrails_files": SINGLE_SOURCE_GUARDRAILS,
                    "worker_models": [
                        "gemini-helium-medium",
                        "gemini-4-neon-high",
                    ],
                    "reviewer_model": "gemini-4-neon-high",
                    "max_retries": 3,
                    "gate_timeout_sec": 600,
                    "human_gate": False,
                    "gates": [
                        "npm --prefix monitor-ui run typecheck",
                        "npm --prefix monitor-ui run test",
                        "npm --prefix monitor-ui run lint",
                        "./scripts/monarch-persistence-gate.sh --tier1 \"*MonitorUi*Spec\"",
                    ],
                },
                "harden": {
                    "worker_prompt": ".pipeline/prompts/harden_qa.md",
                    "reviewer_prompt": ".pipeline/prompts/final_reviewer.md",
                    "guardrails_files": SINGLE_SOURCE_GUARDRAILS,
                    "worker_models": [
                        "gemini-helium-medium",
                        "gemini-4-neon-high",
                    ],
                    "reviewer_model": "gemini-4-neon-high",
                    "max_retries": 3,
                    "gate_timeout_sec": 900,
                    "human_gate": False,
                    "pre_gate_baseline": True,
                    "gates": [
                        "npm --prefix monitor-ui run build",
                        "npm --prefix monitor-ui run lint",
                        "npm --prefix monitor-ui run test",
                        "npm --prefix monitor-ui run test:e2e",
                        "./scripts/monarch-persistence-gate.sh --tier1 \"*MonitorUi*Spec\"",
                    ],
                },
            },
        },
    },
}

SAMPLE_SLICES: list[dict[str, Any]] = [
    {
        "id": "W2b1-01",
        "profile": "scala-persistence",
        "title": "WorkOrderEntity (P3 activation/tombstone, passive Feeder cursor & CONWIP ledger)",
        "status": "pending",
        "depends_on": [],
        "slice_spec": "WorkOrder*Spec",
        "tier2_extra_args": "",
        "reqs": ["REQ-3.1", "REQ-3.2", "REQ-6.1"],
        "anti_regression": ["F-04", "F-06", "C-06", "R-11", "R-12", "R-13"],
        "target_files": [
            "src/main/protobuf/work_order.proto",
            "src/main/scala/net/imadz/monarch/persistence/workorder/WorkOrderEntity.scala",
            "src/main/scala/net/imadz/monarch/persistence/workorder/WorkOrderSerializer.scala",
            "src/test/scala/net/imadz/monarch/persistence/workorder/WorkOrderEntitySpec.scala",
            "src/test/scala/net/imadz/monarch/persistence/workorder/WorkOrderSerializerSpec.scala",
        ],
        "ears_focus": "WorkOrder durable/transient split, TombstoneTimerTick clock-skew auto-rearm, passive Feeder cursor & CONWIP closure",
        "slice_start_sha": None,
        "completed_stages": [],
        "approved_gates": [],
        "pending_human_gate": None,
        "retro_report": None,
        "round_feedback_count": 0,
        "last_commit": None,
        "blocked_reason": None,
        "human_signoff_log": [],
    },
    {
        "id": "W2b1-02",
        "profile": "scala-persistence",
        "title": "LotEntity (S2 conservation, Multi-Hold, Breakpoint dispatch gate, ApplyDisposition & Topology edges)",
        "status": "pending",
        "depends_on": ["W2b1-01"],
        "slice_spec": "Lot*Spec",
        "tier2_extra_args": "",
        "reqs": ["REQ-3.3", "REQ-3.9", "REQ-3.10", "REQ-4.1"],
        "anti_regression": ["F-03", "F-11", "F-13", "C-08", "C-09", "C-10", "C-11", "R-11", "R-12", "R-13"],
        "target_files": [
            "src/main/protobuf/lot.proto",
            "src/main/scala/net/imadz/monarch/persistence/lot/LotEntity.scala",
            "src/main/scala/net/imadz/monarch/persistence/lot/LotSerializer.scala",
            "src/test/scala/net/imadz/monarch/persistence/lot/LotEntitySpec.scala",
            "src/test/scala/net/imadz/monarch/persistence/lot/LotSerializerSpec.scala",
        ],
        "ears_focus": "Lot x HoldKind x awaitingToken x decisionPending Cartesian closure, DecisionTimeoutTick auto-rearm, 4-step Contract TCK Drivers",
        "slice_start_sha": None,
        "completed_stages": [],
        "approved_gates": [],
        "pending_human_gate": None,
        "retro_report": None,
        "round_feedback_count": 0,
        "last_commit": None,
        "blocked_reason": None,
        "human_signoff_log": [],
    },
    {
        "id": "W2b1-03",
        "profile": "scala-persistence",
        "title": "monarch-control-plane standalone process & 15m/60m BreakpointWait escalation (never auto-release)",
        "status": "pending",
        "depends_on": ["W2b1-02"],
        "slice_spec": "ControlPlane*Spec",
        "tier2_extra_args": "",
        "reqs": ["REQ-3.9", "REQ-3.10", "REQ-5.1"],
        "anti_regression": ["F-13", "C-12", "R-02", "R-10", "R-12", "R-13"],
        "target_files": [
            "src/main/scala/net/imadz/monarch/persistence/controlplane/ControlPlaneActor.scala",
            "src/main/scala/net/imadz/monarch/persistence/controlplane/ControlPlaneHttpRoutes.scala",
            "src/test/scala/net/imadz/monarch/persistence/controlplane/ControlPlaneActorSpec.scala",
        ],
        "ears_focus": "ControlPlane BreakpointWaitTimerTick 15m/60m escalation auto-rearm, private-key isolation, 3-tier authz & mandatory audit",
        "slice_start_sha": None,
        "completed_stages": [],
        "approved_gates": [],
        "pending_human_gate": None,
        "retro_report": None,
        "round_feedback_count": 0,
        "last_commit": None,
        "blocked_reason": None,
        "human_signoff_log": [],
    },
]


# =============================================================================
# Utilities: Logging, Atomic I/O, Subprocess, Signals
# =============================================================================

class Ansi:
    RED = "\033[31m"
    GREEN = "\033[32m"
    YELLOW = "\033[33m"
    CYAN = "\033[36m"
    MAGENTA = "\033[35m"
    BOLD = "\033[1m"
    RESET = "\033[0m"


def use_color() -> bool:
    return sys.stdout.isatty() and os.environ.get("NO_COLOR") is None


def register_secrets(values: list[str]) -> None:
    for v in values:
        if v and len(v) >= 8:
            _ACTIVE_SECRET_VALUES.add(v)


def redact_secrets(text: str, extra_secrets: Optional[list[str]] = None) -> str:
    if not text:
        return text
    secrets = set(_ACTIVE_SECRET_VALUES)
    if extra_secrets:
        for s in extra_secrets:
            if s and len(s) >= 8:
                secrets.add(s)
    redacted = text
    for sec in sorted(secrets, key=len, reverse=True):
        if sec in redacted:
            redacted = redacted.replace(sec, "[REDACTED_API_KEY]")
    for pat in SECRET_REGEX_PATTERNS:
        redacted = pat.sub("[REDACTED_API_KEY]", redacted)
    return redacted


@contextlib.contextmanager
def acquire_pipeline_lock(enabled: bool = True) -> Iterator[None]:
    """Exclusive non-blocking flock preventing concurrent runs or lost updates."""
    if not enabled:
        yield
        return
    RUNTIME_DIR.mkdir(parents=True, exist_ok=True)
    lock_fh = LOCK_FILE.open("a+", encoding="utf-8")
    try:
        try:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            lock_fh.seek(0)
            holder = lock_fh.read().strip() or "unknown pid"
            log(
                f"Another monarch_pipeline.py instance holds {LOCK_FILE} ({holder}). "
                "Wait for it to exit before running mutating commands.",
                "ERROR",
            )
            sys.exit(2)
        lock_fh.seek(0)
        lock_fh.truncate()
        lock_fh.write(f"pid={os.getpid()} ts={dt.datetime.now(dt.timezone.utc).isoformat()}\n")
        lock_fh.flush()
        yield
    finally:
        try:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)
        finally:
            lock_fh.close()


def sha256_file(path: pathlib.Path) -> str:
    if not path.exists() or not path.is_file():
        return "MISSING"
    return hashlib.sha256(path.read_bytes()).hexdigest()


def snapshot_protected_files(stage_name: str) -> dict[str, str]:
    """Capture SHA-256 of harness, gate scripts, prompts, and locked Contract TCKs before Worker runs."""
    snap: dict[str, str] = {}
    for rel in PROTECTED_HARNESS_PATHS:
        p = REPO_ROOT / rel
        if p.exists():
            snap[rel] = sha256_file(p)
    prompts_dir = PIPELINE_DIR / "prompts"
    if prompts_dir.exists():
        for pf in sorted(prompts_dir.glob("*.md")):
            rel = str(pf.relative_to(REPO_ROOT))
            snap[rel] = sha256_file(pf)
    if stage_name in ("code", "harden"):
        test_root = REPO_ROOT / "src" / "test" / "scala"
        if test_root.exists():
            for tck in sorted(test_root.rglob("*EarsContractSpec.scala")):
                rel = str(tck.relative_to(REPO_ROOT))
                snap[rel] = sha256_file(tck)
    return snap


def verify_protected_files_unchanged(before: dict[str, str]) -> list[str]:
    violations: list[str] = []
    for rel, prev_hash in before.items():
        cur_hash = sha256_file(REPO_ROOT / rel)
        if cur_hash != prev_hash:
            violations.append(f"{rel} (before={prev_hash[:10]}, after={cur_hash[:10]})")
    return violations


def _redact_obj(obj: Any) -> Any:
    if isinstance(obj, str):
        return redact_secrets(obj)
    if isinstance(obj, list):
        return [_redact_obj(x) for x in obj]
    if isinstance(obj, dict):
        return {k: _redact_obj(v) for k, v in obj.items()}
    return obj


def log(msg: str, level: str = "INFO") -> None:
    msg = redact_secrets(str(msg))
    ts = dt.datetime.now().strftime("%H:%M:%S")
    prefix = f"[{ts}] [{level}]"
    if use_color():
        color = {
            "INFO": Ansi.CYAN,
            "OK": Ansi.GREEN,
            "WARN": Ansi.YELLOW,
            "ERROR": Ansi.RED,
            "STAGE": Ansi.BOLD,
            "GATE": Ansi.MAGENTA,
        }.get(level, "")
        print(f"{color}{prefix}{Ansi.RESET} {msg}", flush=True)
    else:
        print(f"{prefix} {msg}", flush=True)


def atomic_write_text(path: pathlib.Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(dir=str(path.parent), prefix=f".{path.name}.", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(content)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_name, path)
    except Exception:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)
        raise


def atomic_write_json(path: pathlib.Path, data: Any) -> None:
    atomic_write_text(path, json.dumps(data, indent=2, ensure_ascii=False) + "\n")


def append_jsonl(path: pathlib.Path, record: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = _redact_obj({"ts": dt.datetime.now(dt.timezone.utc).isoformat(), **record})
    with path.open("a", encoding="utf-8") as f:
        f.write(json.dumps(payload, ensure_ascii=False) + "\n")


def append_audit(record: dict[str, Any], dry_run: bool = False) -> None:
    if dry_run:
        return
    append_jsonl(AUDIT_LOG_FILE, record)


def append_gate_step_records(records: list[dict[str, Any]], dry_run: bool = False) -> None:
    """Fail-closed append of structured per-step gate records to .pipeline/logs/gate_steps.jsonl."""
    if dry_run or not records:
        return
    GATE_STEPS_LOG_FILE.parent.mkdir(parents=True, exist_ok=True)
    with GATE_STEPS_LOG_FILE.open("a", encoding="utf-8") as f:
        for rec in records:
            payload = _redact_obj({"ts": rec.get("ts_end") or dt.datetime.now(dt.timezone.utc).isoformat(), **rec})
            f.write(json.dumps(payload, ensure_ascii=False) + "\n")
        f.flush()
        os.fsync(f.fileno())


_GATE_TOOL_FAULT_RCS = frozenset({124, 126, 127, 137, 143})
_GATE_TOOL_FAULT_PATTERNS = (
    re.compile(r"java\.lang\.OutOfMemoryError", re.IGNORECASE),
    re.compile(r"NoClassDefFoundError|ClassNotFoundException", re.IGNORECASE),
    re.compile(r"Broken pipe|EPIPE|\bFIFO\b", re.IGNORECASE),
    re.compile(r"Traceback \(most recent call last\)"),
    re.compile(r"SyntaxError:|ReferenceError:|TypeError:"),
    re.compile(r"command not found|binary not found|No such file or directory", re.IGNORECASE),
    re.compile(r"grep error \(rc=", re.IGNORECASE),
    re.compile(r"Warm worker infra error", re.IGNORECASE),
    re.compile(r"ERROR \[(?:slice-traceability|gate-accounting)\]:"),
    re.compile(r"FAIL \[HYGIENE_BASELINE_MISSING\]"),
    re.compile(r"timed out after \d+|\[TIMEOUT after \d+s\]", re.IGNORECASE),
    re.compile(r"\bEACCES\b|\bENOENT\b"),
)
_GATE_REAL_FINDING_PATTERNS = (
    re.compile(r"^FAIL\s+\[", re.MULTILINE),
    re.compile(r"^FAIL:", re.MULTILINE),
    re.compile(r"\b\d+\s+(?:new\s+)?(?:contract alignment |traceability |hygiene |binding )?violation(?: group)?\(s\)", re.IGNORECASE),
    re.compile(r"\*\*\*\s+.*FAILED\s+\*\*\*"),
    re.compile(r"Tests:\s+succeeded\s+\d+,\s+failed\s+[1-9]\d*", re.IGNORECASE),
    re.compile(r"^\[FAIL\]", re.MULTILINE),
    re.compile(r"^\s*-\s+\[ERROR\]", re.MULTILINE),
    re.compile(r"CRAP.*FAIL|MUTATION.*FAIL|GATE FAILED", re.IGNORECASE),
    re.compile(r"found\s+[1-9]\d*\s+binary incompatibilit", re.IGNORECASE),
    re.compile(r"^\[error\]", re.MULTILINE),
    re.compile(r"files? (?:are |must be )?not formatted", re.IGNORECASE),
    re.compile(r"\b\d+\s+failed\b", re.IGNORECASE),
    re.compile(r"error TS\d+:", re.IGNORECASE),
)


def classify_gate_failure(rc: int, phase: str, output: str) -> Optional[str]:
    """Deterministic failure_kind classifier (null | real | baseline | tool_fault | unknown). Never guesses."""
    if rc == 0:
        return None
    if rc in _GATE_TOOL_FAULT_RCS:
        return "tool_fault"
    for pat in _GATE_TOOL_FAULT_PATTERNS:
        if pat.search(output or ""):
            return "tool_fault"
    if phase == "pre_gate_baseline":
        return "baseline"
    for pat in _GATE_REAL_FINDING_PATTERNS:
        if pat.search(output or ""):
            return "real"
    return "unknown"


def infer_gate_tier(rendered_gate: str) -> str:
    m = re.search(r"--(tier[0-3])\b", rendered_gate or "")
    if m:
        return m.group(1)
    return "custom"


def infer_custom_gate_step_name(cmd: list[str]) -> str:
    if not cmd:
        return "gate_command"
    if cmd[0] == "npm":
        for i, tok in enumerate(cmd):
            if tok == "run" and i + 1 < len(cmd):
                return f"npm_{re.sub(r'[^A-Za-z0-9_]+', '_', cmd[i + 1])}"
    return re.sub(r"[^A-Za-z0-9_]+", "_", pathlib.Path(cmd[0]).stem) or "gate_command"


def round_feedback_path(slice_id: str) -> pathlib.Path:
    safe_id = re.sub(r"[^A-Za-z0-9_.-]+", "_", slice_id)
    return ROUND_FEEDBACK_DIR / f"{safe_id}.jsonl"


def record_round_feedback(
    slice_id: str,
    stage: str,
    attempt: int,
    source: str,
    model: Optional[str],
    detail_key: str,
    body: str,
    dry_run: bool = False,
) -> None:
    if dry_run:
        return
    append_jsonl(
        round_feedback_path(slice_id),
        {
            "slice_id": slice_id,
            "stage": stage,
            "attempt": attempt,
            "source": source,
            "model": model,
            "key": detail_key,
            "excerpt": body[-24000:],
        },
    )


def load_round_feedback(slice_id: str) -> list[dict[str, Any]]:
    p = round_feedback_path(slice_id)
    if not p.exists():
        return []
    items: list[dict[str, Any]] = []
    for line in p.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            items.append(json.loads(line))
        except json.JSONDecodeError:
            items.append({"raw": line})
    return items


def load_slice_audit(slice_id: str, include_start: bool = False) -> list[dict[str, Any]]:
    if not AUDIT_LOG_FILE.exists():
        return []
    rows: list[dict[str, Any]] = []
    for line in AUDIT_LOG_FILE.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        try:
            obj = json.loads(line)
            if obj.get("slice_id") == slice_id:
                if not include_start and obj.get("event") == "start":
                    continue
                rows.append(obj)
        except json.JSONDecodeError:
            continue
    return rows


def validate_improvements_entries(
    entries: Any, source_label: str = "tools/dashboard/improvements.json"
) -> list[dict[str, str]]:
    if not isinstance(entries, list):
        raise ValueError(f"{source_label}: root must be a JSON array")
    validated: list[dict[str, str]] = []
    required = ("date", "link", "problem", "fix", "expect")
    optional = ("after",)
    allowed = set(required) | set(optional)
    for idx, item in enumerate(entries):
        if not isinstance(item, dict):
            raise ValueError(f"{source_label}[{idx}]: entry must be a JSON object")
        extra = set(item.keys()) - allowed
        if extra:
            raise ValueError(f"{source_label}[{idx}]: unexpected field(s): {sorted(extra)}")
        for k in required:
            v = item.get(k)
            if not isinstance(v, str) or not v.strip():
                raise ValueError(f"{source_label}[{idx}]: '{k}' must be a non-empty string")
        for k in optional:
            if k in item and item[k] is not None:
                if not isinstance(item[k], str) or not item[k].strip():
                    raise ValueError(f"{source_label}[{idx}]: '{k}' must be a non-empty string when present")
        if not IMPROVEMENTS_DATE_RE.match(item["date"].strip()):
            raise ValueError(f"{source_label}[{idx}]: 'date' must match YYYY-MM-DD, got {item['date']!r}")
        if item["link"].strip() not in IMPROVEMENTS_ALLOWED_LINKS:
            raise ValueError(
                f"{source_label}[{idx}]: 'link' must be one of {sorted(IMPROVEMENTS_ALLOWED_LINKS)}, got {item['link']!r}"
            )
        cleaned = {k: item[k].strip() for k in required}
        for k in optional:
            if k in item and item[k] is not None:
                cleaned[k] = item[k].strip()
        validated.append(cleaned)
    return validated


def validate_improvements_file(path: Optional[pathlib.Path] = None) -> list[dict[str, str]]:
    target = path or IMPROVEMENTS_FILE
    if not target.exists():
        return []
    try:
        raw = json.loads(target.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise ValueError(f"{target}: invalid JSON ({exc})") from exc
    return validate_improvements_entries(raw, source_label=str(target))


def extract_retro_improvements(retro_markdown: str) -> list[dict[str, str]]:
    """Extract optional ```json improvements_entries ...``` array emitted by Ring 5 retro."""
    matches = IMPROVEMENTS_BLOCK_RE.findall(retro_markdown or "")
    if not matches:
        return []
    combined: list[dict[str, str]] = []
    for raw_block in matches:
        parsed = json.loads(raw_block.strip())
        combined.extend(validate_improvements_entries(parsed, source_label="ring5_retro:improvements_entries"))
    return combined


def append_improvements_entries(
    new_entries: list[dict[str, str]],
    path: Optional[pathlib.Path] = None,
    dry_run: bool = False,
) -> int:
    """Append validated improvement entries to improvements.json without mutating history."""
    target = path or IMPROVEMENTS_FILE
    existing = validate_improvements_file(target)
    validated_new = validate_improvements_entries(new_entries, source_label="ring5_retro:new_entries")
    if not validated_new:
        return 0
    existing_keys = {(e["date"], e["link"], e["problem"]) for e in existing}
    to_append = [e for e in validated_new if (e["date"], e["link"], e["problem"]) not in existing_keys]
    if not to_append:
        return 0
    if not dry_run:
        merged = existing + to_append
        target.parent.mkdir(parents=True, exist_ok=True)
        atomic_write_text(target, json.dumps(merged, indent=2, ensure_ascii=False) + "\n")
        # Fail-closed re-parse verification after write
        validate_improvements_file(target)
    return len(to_append)


def load_config() -> dict[str, Any]:
    if not CONFIG_FILE.exists():
        log(f"Config not found at {CONFIG_FILE}. Run `init` first.", "ERROR")
        sys.exit(2)
    return json.loads(CONFIG_FILE.read_text(encoding="utf-8"))


def validate_slices_schema(slices: Any, source_label: str = ".pipeline/slices.json") -> list[dict[str, Any]]:
    if not isinstance(slices, list):
        raise ValueError(f"{source_label}: root must be a JSON array")
    seen_ids: set[str] = set()
    for idx, s in enumerate(slices):
        if not isinstance(s, dict):
            raise ValueError(f"{source_label}[{idx}]: slice entry must be a JSON object")
        sid = s.get("id")
        title = s.get("title")
        if not isinstance(sid, str) or not sid.strip():
            raise ValueError(f"{source_label}[{idx}]: missing non-empty string 'id'")
        if sid in seen_ids:
            raise ValueError(f"{source_label}[{idx}]: duplicate slice id '{sid}'")
        seen_ids.add(sid)
        if not isinstance(title, str) or not title.strip():
            raise ValueError(f"{source_label}[{idx}] ({sid}): missing non-empty string 'title'")
        valid_statuses = {
            "pending",
            "in_progress",
            "awaiting_human_gate",
            "awaiting_ring5_review",
            "awaiting_quota",
            "blocked",
            "done",
        }
        status_val = s.get("status", "pending")
        if status_val not in valid_statuses:
            raise ValueError(f"{source_label}[{idx}] ({sid}): invalid 'status' {status_val!r}")
        if "stages" in s and s["stages"] is not None:
            if not isinstance(s["stages"], list) or not all(st in STAGES_ORDER for st in s["stages"]):
                raise ValueError(f"{source_label}[{idx}] ({sid}): invalid 'stages' {s['stages']!r}")
        if "depends_on" in s and not isinstance(s["depends_on"], list):
            raise ValueError(f"{source_label}[{idx}] ({sid}): 'depends_on' must be a list")
        if "ears_files" in s and s["ears_files"] is not None:
            ef = s["ears_files"]
            if not isinstance(ef, list) or not all(isinstance(x, str) and x.strip() for x in ef):
                raise ValueError(f"{source_label}[{idx}] ({sid}): 'ears_files' must be a list of non-empty relative paths")
            if len(set(ef)) != len(ef):
                raise ValueError(f"{source_label}[{idx}] ({sid}): 'ears_files' contains duplicate entries")
            for x in ef:
                if x.startswith("/") or ".." in pathlib.Path(x).parts or x.endswith(".zh.ears"):
                    raise ValueError(f"{source_label}[{idx}] ({sid}): invalid ears_files entry {x!r}")
        valid_kinds = {"spec", "rules", "infra", "e2e", "ui"}
        if "slice_kind" in s and s["slice_kind"] is not None:
            if s["slice_kind"] not in valid_kinds:
                raise ValueError(f"{source_label}[{idx}] ({sid}): invalid 'slice_kind' {s['slice_kind']!r}")
        s.setdefault("slice_kind", None)
        s.setdefault("ears_files", [])
        s.setdefault("profile", None)
        s.setdefault("slice_spec", "")
        s.setdefault("tier2_extra_args", "")
        s.setdefault("slice_start_sha", None)
        s.setdefault("completed_stages", [])
        s.setdefault("approved_gates", [])
        s.setdefault("pending_human_gate", None)
        s.setdefault("retro_report", None)
        s.setdefault("round_feedback_count", 0)
        s.setdefault("last_commit", None)
        s.setdefault("blocked_reason", None)
        s.setdefault("human_signoff_log", [])
        s.setdefault("worker_sessions", {})
        s.setdefault("worker_session_usage", {})
    return slices


def load_slices() -> list[dict[str, Any]]:
    if not SLICES_FILE.exists():
        log(f"Slices file not found at {SLICES_FILE}. Run `init` or `slice` first.", "ERROR")
        sys.exit(2)
    try:
        raw = json.loads(SLICES_FILE.read_text(encoding="utf-8"))
        return validate_slices_schema(raw, str(SLICES_FILE))
    except Exception as e:
        log(f"Invalid slices ledger ({SLICES_FILE}): {e}", "ERROR")
        sys.exit(2)


def save_slice_merged(updated_slice: dict[str, Any]) -> None:
    """Reload latest slices.json and update only the active slice to prevent lost updates."""
    latest = load_slices() if SLICES_FILE.exists() else []
    replaced = False
    for i, item in enumerate(latest):
        if item.get("id") == updated_slice.get("id"):
            merged = copy.deepcopy(updated_slice)
            if not merged.get("ears_files") and item.get("ears_files"):
                merged["ears_files"] = copy.deepcopy(item["ears_files"])
            latest[i] = merged
            replaced = True
            break
    if not replaced:
        latest.append(copy.deepcopy(updated_slice))
    atomic_write_json(SLICES_FILE, latest)


def scan_locked_tck_headers() -> dict[str, list[tuple[str, str]]]:
    """Scan *EarsContractSpec.scala headers -> {ears_basename: [(rel_tck_path, sourceSha256), ...]}."""
    result: dict[str, list[tuple[str, str]]] = {}
    if not TEST_SCALA_DIR.exists():
        return result
    src_re = re.compile(r"^//\s*source:\s*(\S+)\s*$", re.MULTILINE)
    sha_re = re.compile(r"^//\s*sourceSha256:\s*([a-f0-9]{64})\s*$", re.MULTILINE)
    for tck_path in sorted(TEST_SCALA_DIR.rglob("*EarsContractSpec.scala")):
        text = tck_path.read_text(encoding="utf-8")
        m_src = src_re.search(text)
        m_sha = sha_re.search(text)
        if not m_src or not m_sha:
            continue
        rel = tck_path.relative_to(REPO_ROOT).as_posix()
        result.setdefault(m_src.group(1), []).append((rel, m_sha.group(1)))
    return result


def _committed_ears_sha256(rel_ears: str) -> tuple[bool, str]:
    """Return (ok, sha256_or_error) for HEAD:slice_specs/<rel_ears> in knowledge_base/monarch (R-16)."""
    if not (MONARCH_KB_DIR / ".git").exists():
        return (True, "")
    rc, out, err, _ = run_subprocess(
        ["git", "-C", str(MONARCH_KB_DIR), "show", f"HEAD:slice_specs/{rel_ears}"],
        timeout_sec=15,
    )
    if rc != 0:
        return (False, (err or out or "not committed in HEAD").strip().splitlines()[0])
    return (True, hashlib.sha256(out.encode("utf-8")).hexdigest())


def validate_slice_ears_files(
    slice_obj: dict[str, Any],
    tck_map: Optional[dict[str, list[tuple[str, str]]]] = None,
    require_tck_match: bool = True,
) -> list[str]:
    """Fail-closed validation of a slice's explicit ears_files manifest against disk, R-16 git HEAD, and locked TCK headers."""
    sid = slice_obj.get("id", "<unknown>")
    slice_kind = slice_obj.get("slice_kind")
    ears_files = slice_obj.get("ears_files")
    errors: list[str] = []
    if slice_kind in ("e2e", "infra") and (not ears_files):
        return errors
    if not isinstance(ears_files, list) or len(ears_files) == 0:
        errors.append(f"[{sid}] EARS_FILES_EMPTY: slice must declare a non-empty 'ears_files' list in .pipeline/slices.json.")
        return errors

    if tck_map is None and require_tck_match:
        tck_map = scan_locked_tck_headers()

    seen: set[str] = set()
    for rel in ears_files:
        if not isinstance(rel, str) or not rel.strip():
            errors.append(f"[{sid}] EARS_FILE_INVALID: empty entry in ears_files.")
            continue
        if rel in seen:
            errors.append(f"[{sid}] EARS_FILE_DUPLICATE: duplicate entry '{rel}' in ears_files.")
            continue
        seen.add(rel)
        if rel.endswith(".zh.ears") or not rel.endswith(".ears"):
            errors.append(f"[{sid}] EARS_FILE_INVALID: '{rel}' must be a canonical .ears file (not .zh.ears).")
            continue
        full_path = (SLICE_SPECS_DIR / rel).resolve()
        try:
            full_path.relative_to(SLICE_SPECS_DIR)
        except ValueError:
            errors.append(f"[{sid}] EARS_FILE_OUTSIDE_ROOT: '{rel}' escapes {SLICE_SPECS_DIR}.")
            continue
        if not full_path.is_file():
            errors.append(f"[{sid}] EARS_FILE_MISSING: '{rel}' does not exist at {full_path}.")
            continue

        live_sha = hashlib.sha256(full_path.read_bytes()).hexdigest()

        # R-16: verify EARS file matches committed HEAD in knowledge_base/monarch
        ok_git, git_sha_or_err = _committed_ears_sha256(rel)
        if not ok_git:
            errors.append(f"[{sid}] UNCOMMITTED_EARS_R16: '{rel}' not committed in knowledge_base/monarch HEAD ({git_sha_or_err}).")
        elif git_sha_or_err and git_sha_or_err != live_sha:
            errors.append(
                f"[{sid}] UNCOMMITTED_EARS_R16: '{rel}' working tree sha256 ({live_sha[:12]}) != committed HEAD ({git_sha_or_err[:12]})."
            )

        if require_tck_match and tck_map is not None:
            bn = full_path.name
            matches = tck_map.get(bn, [])
            if not matches:
                errors.append(f"[{sid}] EARS_TCK_MISSING: '{rel}' has no locked *EarsContractSpec.scala with '// source: {bn}'.")
            else:
                for tck_rel, tck_sha in matches:
                    if tck_sha != live_sha:
                        errors.append(
                            f"[{sid}] EARS_TCK_SHA_MISMATCH: '{rel}' ({live_sha[:12]}) != {tck_rel} sourceSha256 ({tck_sha[:12]})."
                        )
    return errors


def _slice_primary_wave(slice_id: str) -> Optional[str]:
    m = re.match(r"^W([0-9]+[a-z0-9]*)-", slice_id or "")
    if not m:
        return None
    return f"wave_{m.group(1)}"


def validate_wave_ears_partition(slices: list[dict[str, Any]]) -> tuple[list[str], list[str]]:
    """Verify per-wave EARS partition completeness: union(non-specify slices) == all <wave>/*.ears (excl .zh.ears), zero overlap/omission, plus cross-wave updated slice parity."""
    errors: list[str] = []
    summaries: list[str] = []

    primary_waves: set[str] = set()
    for s in slices:
        pw = _slice_primary_wave(s.get("id", ""))
        if pw and (SLICE_SPECS_DIR / pw).is_dir():
            primary_waves.add(pw)

    for wave in sorted(primary_waves):
        wave_dir = SLICE_SPECS_DIR / wave
        disk_set = {
            p.relative_to(SLICE_SPECS_DIR).as_posix()
            for p in sorted(wave_dir.glob("*.ears"))
            if not p.name.endswith(".zh.ears")
        }

        impl_owner: dict[str, str] = {}
        impl_slices_in_wave: list[str] = []
        spec_slices_in_wave: list[tuple[str, set[str]]] = []
        cross_spec_files: set[str] = set()
        cross_impl_owner: dict[str, str] = {}

        for s in slices:
            sid = s.get("id", "<unknown>")
            ef_all = list(s.get("ears_files") or [])
            ef_wave = [r for r in ef_all if pathlib.Path(r).parts[:1] == (wave,)]
            is_member = _slice_primary_wave(sid) == wave
            stages = list(s.get("stages") or STAGES_ORDER)

            if is_member:
                ef_cross = [r for r in ef_all if pathlib.Path(r).parts[:1] != (wave,)]
                if stages == ["specify"]:
                    cross_spec_files.update(ef_cross)
                else:
                    for rel in ef_cross:
                        if rel in cross_impl_owner:
                            errors.append(
                                f"[{wave}] CROSS_WAVE_EARS_OVERLAP: '{rel}' claimed by both {cross_impl_owner[rel]} and {sid}."
                            )
                        else:
                            cross_impl_owner[rel] = sid

            if not ef_wave:
                continue
            if stages == ["specify"]:
                spec_slices_in_wave.append((sid, set(ef_wave)))
                continue
            impl_slices_in_wave.append(f"{sid}({len(ef_wave)})")
            for rel in ef_wave:
                if rel in impl_owner:
                    errors.append(
                        f"[{wave}] EARS_PARTITION_OVERLAP: '{rel}' claimed by both {impl_owner[rel]} and {sid}."
                    )
                else:
                    impl_owner[rel] = sid

        impl_union = set(impl_owner.keys())
        missing = sorted(disk_set - impl_union)
        extra = sorted(impl_union - disk_set)
        if missing:
            errors.append(f"[{wave}] EARS_PARTITION_MISSING: {len(missing)} wave .ears file(s) unassigned: {', '.join(missing)}")
        if extra:
            errors.append(f"[{wave}] EARS_PARTITION_EXTRA: {len(extra)} non-disk file(s) listed: {', '.join(extra)}")

        for sid, spec_set in spec_slices_in_wave:
            spec_missing = sorted(disk_set - spec_set)
            spec_extra = sorted(spec_set - disk_set)
            if spec_missing:
                errors.append(f"[{wave}:{sid}] SPECIFY_SLICE_MISSING: missing {len(spec_missing)} file(s): {', '.join(spec_missing)}")
            if spec_extra:
                errors.append(f"[{wave}:{sid}] SPECIFY_SLICE_EXTRA: unknown {len(spec_extra)} file(s): {', '.join(spec_extra)}")

        cross_impl_set = set(cross_impl_owner.keys())
        cross_missing = sorted(cross_spec_files - cross_impl_set)
        cross_extra = sorted(cross_impl_set - cross_spec_files)
        if cross_missing:
            errors.append(
                f"[{wave}] CROSS_WAVE_EARS_UNASSIGNED: {len(cross_missing)} cross-wave file(s) in specify slice not assigned to any impl slice: {', '.join(cross_missing)}"
            )
        if cross_extra:
            errors.append(
                f"[{wave}] CROSS_WAVE_SPECIFY_MISSING: {len(cross_extra)} cross-wave file(s) in impl slice(s) omitted from specify slice: {', '.join(cross_extra)}"
            )

        if not missing and not extra and not cross_missing and not cross_extra:
            cross_note = f" + {len(cross_spec_files)} cross-wave" if cross_spec_files else ""
            summaries.append(
                f"{wave}: {len(impl_union)}/{len(disk_set)} .ears{cross_note} partitioned cleanly across {', '.join(impl_slices_in_wave)}"
                + (f" (specify: {', '.join(f'{sid}({len(ss) + len(cross_spec_files)})' for sid, ss in spec_slices_in_wave)})" if spec_slices_in_wave else "")
            )

    return errors, summaries


def resolve_profile(config: dict[str, Any], slice_obj: dict[str, Any], cli_profile: Optional[str]) -> tuple[str, dict[str, Any]]:
    profiles = config.get("profiles")
    if profiles:
        name = cli_profile or slice_obj.get("profile") or config.get("default_profile", "scala-persistence")
        if name not in profiles:
            log(f"Unknown profile '{name}'. Available: {sorted(profiles.keys())}", "ERROR")
            sys.exit(2)
        return name, profiles[name]
    if "stages" in config:
        return "legacy", {"stages": config["stages"]}
    log("Invalid pipeline_config.json: missing `profiles` (or legacy `stages`).", "ERROR")
    sys.exit(2)


def resolve_guardrail_paths(cfg_section: dict[str, Any]) -> list[pathlib.Path]:
    paths: list[str] = []
    if "guardrails_files" in cfg_section and cfg_section["guardrails_files"]:
        paths.extend(cfg_section["guardrails_files"])
    elif "guardrails_file" in cfg_section and cfg_section["guardrails_file"]:
        paths.append(cfg_section["guardrails_file"])
    resolved: list[pathlib.Path] = []
    for raw in paths:
        p = pathlib.Path(raw)
        if not p.exists():
            raise FileNotFoundError(
                f"Single-source guardrail file missing: {p} (cwd={os.getcwd()})"
            )
        resolved.append(p)
    return resolved


def run_subprocess(
    cmd: list[str],
    timeout_sec: int,
    stdin_text: Optional[str] = None,
    extra_env: Optional[dict[str, str]] = None,
    unset_env: Optional[list[str]] = None,
) -> tuple[int, str, str, float]:
    """Run subprocess in its own process group with clean timeout kill."""
    env = os.environ.copy()
    if unset_env:
        for k in unset_env:
            env.pop(k, None)
    if extra_env:
        env.update(extra_env)

    start = time.monotonic()
    proc = subprocess.Popen(
        cmd,
        stdin=subprocess.PIPE if stdin_text is not None else subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
        start_new_session=True,
    )
    try:
        stdout, stderr = proc.communicate(input=stdin_text, timeout=timeout_sec)
        elapsed = time.monotonic() - start
        return proc.returncode, stdout, stderr, elapsed
    except subprocess.TimeoutExpired:
        try:
            os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
            time.sleep(2)
            if proc.poll() is None:
                os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
        except ProcessLookupError:
            pass
        stdout, stderr = proc.communicate()
        elapsed = time.monotonic() - start
        return 124, stdout, stderr + f"\n[TIMEOUT after {timeout_sec}s]", elapsed
    except KeyboardInterrupt:
        try:
            os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
        except ProcessLookupError:
            pass
        raise


# =============================================================================
# Git Helpers (Current Code Sub-Repo + Read-Only Extra Diff Repos)
# =============================================================================

def is_git_repo(cwd_path: Optional[pathlib.Path] = None) -> bool:
    cmd = ["git"]
    if cwd_path is not None:
        cmd.extend(["-C", str(cwd_path)])
    cmd.extend(["rev-parse", "--is-inside-work-tree"])
    rc, _, _, _ = run_subprocess(cmd, timeout_sec=10)
    return rc == 0


def git_head_short_sha() -> Optional[str]:
    rc, out, _, _ = run_subprocess(["git", "rev-parse", "--short", "HEAD"], timeout_sec=10)
    if rc == 0 and out.strip():
        return out.strip()
    return None


def parse_git_porcelain_z(raw_out: str) -> list[str]:
    """Parse `git status --porcelain -z` safely (handles renames & quoted/spaced paths)."""
    paths: list[str] = []
    entries = raw_out.split("\0")
    i = 0
    while i < len(entries):
        rec = entries[i]
        i += 1
        if not rec or len(rec) < 4:
            continue
        status_xy = rec[:2]
        path_a = rec[3:]
        paths.append(path_a)
        if "R" in status_xy or "C" in status_xy:
            if i < len(entries):
                i += 1
    return paths


def git_is_clean() -> bool:
    rc, out, _, _ = run_subprocess(["git", "status", "--porcelain", "-z"], timeout_sec=15)
    if rc != 0:
        return False
    dirty = [p for p in parse_git_porcelain_z(out) if not p.startswith(".pipeline/")]
    return len(dirty) == 0


def _collect_untracked_manifest(repo_root: pathlib.Path, rel_scope: Optional[str], max_files: int = 120) -> str:
    """List untracked files compactly (path + size/lines) instead of dumping full text into stdin."""
    cmd = ["git", "-C", str(repo_root), "ls-files", "--others", "--exclude-standard"]
    if rel_scope and rel_scope != ".":
        cmd.extend(["--", rel_scope])
    rc, out, _, _ = run_subprocess(cmd, timeout_sec=15)
    if rc != 0 or not out.strip():
        return ""
    rows: list[str] = []
    for rel_file in sorted(out.splitlines()):
        if (
            rel_file.startswith(".pipeline/")
            or "__pycache__/" in rel_file
            or rel_file.endswith(".pyc")
            or "/generated_bdd/" in rel_file
            or rel_file.endswith(".feature")
        ):
            continue
        full = repo_root / rel_file
        if not full.is_file():
            continue
        try:
            raw = full.read_bytes()
            line_count = raw.count(b"\n") + (1 if raw and not raw.endswith(b"\n") else 0)
            rows.append(f"- `{rel_file}` ({len(raw)} bytes, {line_count} lines)")
        except OSError:
            rows.append(f"- `{rel_file}`")
        if len(rows) >= max_files:
            rows.append(f"... [TRUNCATED after {max_files} untracked files]")
            break
    if not rows:
        return ""
    return (
        "Untracked new files are listed by path/size below (NOT dumped inline to keep reviewer stdin lean). "
        "Use read-only file reads to inspect the exact files relevant to this review:\n"
        + "\n".join(rows)
    )


def collect_cross_repo_diff(
    config: dict[str, Any],
    base_ref: str = "HEAD",
    max_chars: int = 48_000,
) -> str:
    """Collect lean unified diff + non-truncatable file manifest from sub-repo AND read-only extra_diff_repos.

    Budget discipline (Ring 5 W2b1-W2b4 forensic fix):
      1. Complete file manifests (`git status --short`, `git diff --stat`, `Untracked New Files Manifest`)
         are placed BEFORE raw unified diff hunks and are NEVER truncated away.
      2. Clean extra_diff_repos consume only their tiny `(no uncommitted changes)` header (~100 chars)
         instead of stealing equal 1/(1+N) budget from the primary code sub-repo.
      3. When extra repos have changes, primary code sub-repo still keeps >= 70% of remaining diff budget.
    """
    extra_entries = config.get("git", {}).get("extra_diff_repos", [])

    def trim_diff_body(text: str, budget: int) -> str:
        if len(text) > budget:
            return text[: max(1000, budget)] + f"\n\n... [DIFF BODY TRUNCATED: {len(text) - max(1000, budget)} chars omitted; open files from manifest above directly]"
        return text

    # 1. Primary code sub-repo: collect manifest (never truncated) + diff body separately
    cwd = REPO_ROOT
    rc_stat, stat_out, _, _ = run_subprocess(["git", "status", "--short"], timeout_sec=15)
    rc_dstat, dstat_out, _, _ = run_subprocess(["git", "diff", "--stat", base_ref], timeout_sec=15)
    rc_diff, diff_out, _, _ = run_subprocess(["git", "diff", base_ref], timeout_sec=30)
    untracked_sub = _collect_untracked_manifest(cwd, None)

    sub_manifest_parts = []
    if rc_stat == 0 and stat_out.strip():
        sub_manifest_parts.append(f"### git status --short\n```\n{stat_out.strip()}\n```")
    if rc_dstat == 0 and dstat_out.strip():
        sub_manifest_parts.append(f"### git diff --stat {base_ref}\n```\n{dstat_out.strip()}\n```")
    if untracked_sub:
        sub_manifest_parts.append(f"### Untracked New Files Manifest\n{untracked_sub}")
    sub_diff_block = f"### git diff {base_ref}\n```diff\n{diff_out.strip()}\n```" if (rc_diff == 0 and diff_out.strip()) else ""

    # 2. Extra read-only diff repos: collect first so clean repos do NOT steal budget
    extra_records: list[dict[str, Any]] = []
    for entry in extra_entries:
        if isinstance(entry, str):
            label = entry
            raw_path = entry
        else:
            raw_path = entry["path"]
            label = entry.get("label", raw_path)

        target = pathlib.Path(raw_path).resolve()
        if not target.exists():
            extra_records.append({"header": f"## Extra Diff Repo: {label} (`{raw_path}`)", "manifest": "(path not found)", "diff": "", "dirty": False})
            continue

        git_dir_arg = target if target.is_dir() else target.parent
        rc_top, top_out, _, _ = run_subprocess(
            ["git", "-C", str(git_dir_arg), "rev-parse", "--show-toplevel"],
            timeout_sec=10,
        )
        if rc_top != 0 or not top_out.strip():
            extra_records.append({"header": f"## Extra Diff Repo: {label} (`{raw_path}`)", "manifest": "(not inside a git repo)", "diff": "", "dirty": False})
            continue

        top_root = pathlib.Path(top_out.strip()).resolve()
        try:
            rel_scope = str(target.relative_to(top_root))
        except ValueError:
            rel_scope = "."

        status_cmd = ["git", "-C", str(top_root), "status", "--short", "--", rel_scope]
        diff_cmd = ["git", "-C", str(top_root), "diff", "HEAD", "--", rel_scope]
        rc_es, es_out, _, _ = run_subprocess(status_cmd, timeout_sec=15)
        rc_ed, ed_out, _, _ = run_subprocess(diff_cmd, timeout_sec=30)
        untracked_extra = _collect_untracked_manifest(top_root, rel_scope)

        ex_manifest_parts = []
        if rc_es == 0 and es_out.strip():
            ex_manifest_parts.append(f"### git status --short -- {rel_scope}\n```\n{es_out.strip()}\n```")
        if untracked_extra:
            ex_manifest_parts.append(f"### Untracked New Files Manifest under {rel_scope}\n{untracked_extra}")
        ex_diff_block = f"### git diff HEAD -- {rel_scope}\n```diff\n{ed_out.strip()}\n```" if (rc_ed == 0 and ed_out.strip()) else ""
        dirty = bool(ex_manifest_parts or ex_diff_block)
        extra_records.append(
            {
                "header": f"## Extra Read-Only Repo: {label} (`{raw_path}`)",
                "manifest": "\n\n".join(ex_manifest_parts) if ex_manifest_parts else "(no uncommitted changes)",
                "diff": ex_diff_block,
                "dirty": dirty,
            }
        )

    # 3. Dynamic budget redistribution: reserve full manifests first, then allocate >= 70% diff budget to primary
    sub_header = f"## Primary Code Sub-Repo (`{cwd.name}`)"
    sub_manifest_text = "\n\n".join(sub_manifest_parts)
    fixed_overhead = len(sub_header) + len(sub_manifest_text) + sum(
        len(r["header"]) + len(r["manifest"]) + 16 for r in extra_records
    )
    remaining_for_diffs = max(8_000, max_chars - fixed_overhead)
    dirty_extras_with_diff = [r for r in extra_records if r["diff"]]
    if not dirty_extras_with_diff:
        primary_diff_budget = remaining_for_diffs
        extra_diff_budget = 0
    elif not sub_diff_block:
        primary_diff_budget = 0
        extra_diff_budget = max(4_000, remaining_for_diffs // len(dirty_extras_with_diff))
    else:
        primary_diff_budget = max(int(remaining_for_diffs * 0.70), 8_000)
        extra_diff_budget = max(4_000, (remaining_for_diffs - primary_diff_budget) // len(dirty_extras_with_diff))

    sections: list[str] = []
    primary_parts = [sub_header]
    if sub_manifest_text:
        primary_parts.append(sub_manifest_text)
    if sub_diff_block:
        primary_parts.append(trim_diff_body(sub_diff_block, primary_diff_budget))
    if not sub_manifest_text and not sub_diff_block:
        primary_parts.append(f"(no diff against {base_ref} in current sub-repo)")
    sections.append("\n\n".join(primary_parts))

    for r in extra_records:
        parts = [r["header"], r["manifest"]]
        if r["diff"]:
            parts.append(trim_diff_body(r["diff"], extra_diff_budget))
        sections.append("\n\n".join(parts))

    return "\n\n".join(sections)


def git_commit_checkpoint(message: str, dry_run: bool) -> Optional[str]:
    """Commit checkpoint STRICTLY in the current code sub-repo, excluding .pipeline/ and monarch_pipeline.py."""
    if dry_run:
        log(f"[DRY-RUN] sub-repo-only git add & commit -m {message!r} (extra_diff_repos & .pipeline/ NEVER committed)", "INFO")
        return "dry-run-sha"
    run_subprocess(
        [
            "git",
            "add",
            "-A",
            "--",
            ".",
            ":(exclude).pipeline",
            ":(exclude)monarch_pipeline.py",
        ],
        timeout_sec=30,
    )
    rc_staged, staged_out, _, _ = run_subprocess(["git", "diff", "--cached", "--name-only"], timeout_sec=15)
    staged_files = [ln.strip() for ln in staged_out.splitlines() if ln.strip()] if rc_staged == 0 else []
    if not staged_files:
        log(
            "No code sub-repo changes to commit (cross-repo edits & .pipeline/ remain uncommitted by design); keeping current HEAD.",
            "INFO",
        )
    else:
        rc, out, err, _ = run_subprocess(["git", "commit", "-m", message], timeout_sec=30)
        if rc != 0:
            log(f"Git commit failed: {err or out}", "ERROR")
            return None
    return git_head_short_sha()


# =============================================================================
# Single-Source Deterministic Gate Runner (Zero Built-In Duplicates)
# =============================================================================

def expand_gate_template(gate_spec: str, slice_obj: dict[str, Any], stage_name: str) -> tuple[bool, str, list[str]]:
    if gate_spec.startswith("builtin:"):
        return (
            False,
            f"DEPRECATED_BUILTIN_GATE: '{gate_spec}' is disabled to preserve single-source truth. "
            "Delegate to ./scripts/monarch-persistence-gate.sh (--tier0 / --tier1 / --tier2).",
            [],
        )

    slice_spec = (slice_obj.get("slice_spec") or "").strip()
    slice_start_sha = (slice_obj.get("slice_start_sha") or "").strip()
    tier2_extra_args = (slice_obj.get("tier2_extra_args") or "").strip()

    if "{slice_spec}" in gate_spec and not slice_spec:
        return (
            False,
            f"MISSING_SLICE_PLACEHOLDER: slice '{slice_obj['id']}' must define non-empty `slice_spec` for gate: {gate_spec}",
            [],
        )
    if "{slice_start_sha}" in gate_spec and not slice_start_sha:
        return (
            False,
            f"MISSING_SLICE_PLACEHOLDER: slice '{slice_obj['id']}' has no recorded `slice_start_sha` for gate: {gate_spec}",
            [],
        )

    rendered = gate_spec.format(
        slice_id=slice_obj["id"],
        stage=stage_name,
        slice_spec=slice_spec,
        slice_start_sha=slice_start_sha,
        tier2_extra_args=tier2_extra_args,
    ).strip()

    cmd = shlex.split(rendered)
    return True, rendered, cmd


def run_gate(
    gate_spec: str,
    slice_obj: dict[str, Any],
    stage_name: str,
    timeout_sec: int,
    dry_run: bool,
    profile_name: str = "",
    phase: str = "gate",
    attempt: int = 1,
    run_id: Optional[str] = None,
) -> tuple[bool, str, float, str, dict[str, Any]]:
    """Run an authoritative gate command and record fail-closed per-step accounting.

    Never alters the underlying gate pass/fail decision, except fail-closed when
    accounting itself errors (accounting failure NEVER produces a fake-green gate).
    """
    start = time.monotonic()
    ts_start = dt.datetime.now(dt.timezone.utc).isoformat()
    ok_expand, rendered, cmd = expand_gate_template(gate_spec, slice_obj, stage_name)
    tier = infer_gate_tier(rendered)
    if not ok_expand:
        elapsed = time.monotonic() - start
        return (
            False,
            rendered,
            elapsed,
            gate_spec,
            {
                "rc": 2,
                "tier": tier,
                "failure_kind": "tool_fault",
                "findings_count": None,
                "failed_step": "gate_expand",
                "steps_recorded": 0,
            },
        )

    if dry_run:
        log(f"[DRY-RUN] Gate: {' '.join(shlex.quote(c) for c in cmd)}", "INFO")
        return (
            True,
            f"[DRY-RUN] skipped {rendered}",
            0.0,
            rendered,
            {
                "rc": 0,
                "tier": tier,
                "failure_kind": None,
                "findings_count": 0,
                "failed_step": None,
                "steps_recorded": 0,
            },
        )

    is_monarch_gate_script = any(
        pathlib.Path(tok).name == "monarch-persistence-gate.sh" for tok in cmd[:2]
    )
    run_id = run_id or (dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ") + f"_{os.getpid()}")
    safe_slice = re.sub(r"[^A-Za-z0-9_.-]+", "_", str(slice_obj.get("id", "unknown")))
    step_log_dir = GATE_STEPS_DIR / f"{run_id}_{safe_slice}_{stage_name}_{phase}_a{attempt}"
    tmp_steps_file: Optional[pathlib.Path] = None
    extra_env: Optional[dict[str, str]] = None

    try:
        step_log_dir.mkdir(parents=True, exist_ok=True)
        if is_monarch_gate_script:
            fd, tmp_path = tempfile.mkstemp(
                dir=str(step_log_dir), prefix=".steps_", suffix=".jsonl"
            )
            os.close(fd)
            tmp_steps_file = pathlib.Path(tmp_path)
            extra_env = {
                "MONARCH_GATE_STEPS_FILE": str(tmp_steps_file),
                "MONARCH_GATE_LOG_DIR": str(step_log_dir),
                "MONARCH_GATE_PHASE": phase,
            }
    except Exception as exc:
        err_msg = f"ERROR [gate-accounting]: failed to prepare step accounting dir {step_log_dir}: {exc}"
        log(err_msg, "ERROR")
        return (
            False,
            err_msg,
            time.monotonic() - start,
            rendered,
            {
                "rc": 1,
                "tier": tier,
                "failure_kind": "tool_fault",
                "findings_count": None,
                "failed_step": "gate_accounting_init",
                "steps_recorded": 0,
            },
        )

    rc, stdout, stderr, elapsed = run_subprocess(cmd, timeout_sec=timeout_sec, extra_env=extra_env)
    ts_end = dt.datetime.now(dt.timezone.utc).isoformat()
    combined = (stdout + ("\n--- STDERR ---\n" + stderr if stderr.strip() else "")).strip()

    enriched_steps: list[dict[str, Any]] = []
    accounting_error: Optional[str] = None
    base_meta = {
        "run_id": run_id,
        "slice_id": slice_obj.get("id"),
        "profile": profile_name,
        "stage": stage_name,
        "phase": phase,
        "attempt": attempt,
        "gate": rendered,
    }

    try:
        if tmp_steps_file is not None and tmp_steps_file.exists():
            raw_lines = [
                ln.strip()
                for ln in tmp_steps_file.read_text(encoding="utf-8").splitlines()
                if ln.strip()
            ]
            for idx, ln in enumerate(raw_lines, 1):
                obj = json.loads(ln)
                if not isinstance(obj, dict) or "step" not in obj or "ok" not in obj:
                    raise ValueError(f"malformed step record at line {idx} in {tmp_steps_file}")
                # Convert absolute log_path under REPO_ROOT to repo-relative path for portability
                lp = obj.get("log_path")
                if isinstance(lp, str):
                    try:
                        obj["log_path"] = pathlib.Path(lp).resolve().relative_to(REPO_ROOT).as_posix()
                    except ValueError:
                        pass
                enriched_steps.append({**base_meta, **obj})
            tmp_steps_file.unlink(missing_ok=True)

        if is_monarch_gate_script:
            # Whole-gate timeout (rc=124) kills the active sub-step before recorder runs,
            # or an early pre-step check (e.g. bad args / missing dir) exited before any record_step.
            if rc != 0 and (not enriched_steps or all(s.get("ok") is True for s in enriched_steps)):
                full_log = step_log_dir / f"99_{tier}_gate_wrapper.log"
                atomic_write_text(full_log, combined + "\n")
                rel_log = full_log.resolve().relative_to(REPO_ROOT).as_posix()
                step_name = "gate_timeout" if rc == 124 else "gate_preflight"
                fk = "tool_fault" if rc == 124 else classify_gate_failure(rc, phase, combined)
                enriched_steps.append(
                    {
                        **base_meta,
                        "ts_start": ts_start,
                        "ts_end": ts_end,
                        "elapsed_sec": round(elapsed, 3),
                        "tier": tier,
                        "step": step_name,
                        "ok": False,
                        "rc": rc,
                        "failure_kind": fk,
                        "findings_count": None,
                        "log_path": rel_log,
                    }
                )
            elif rc == 0 and not enriched_steps:
                raise RuntimeError(
                    f"gate '{rendered}' exited 0 but emitted 0 per-step accounting records"
                )
        else:
            # Non-monarch-persistence-gate.sh command (e.g., monitor-frontend npm gate)
            step_name = infer_custom_gate_step_name(cmd)
            full_log = step_log_dir / f"01_{tier}_{step_name}.log"
            atomic_write_text(full_log, combined + "\n")
            rel_log = full_log.resolve().relative_to(REPO_ROOT).as_posix()
            fk = classify_gate_failure(rc, phase, combined)
            enriched_steps.append(
                {
                    **base_meta,
                    "ts_start": ts_start,
                    "ts_end": ts_end,
                    "elapsed_sec": round(elapsed, 3),
                    "tier": tier,
                    "step": step_name,
                    "ok": rc == 0,
                    "rc": rc,
                    "failure_kind": fk,
                    "findings_count": 0 if rc == 0 else None,
                    "log_path": rel_log,
                }
            )

        append_gate_step_records(enriched_steps, dry_run=dry_run)
    except Exception as exc:
        accounting_error = f"ERROR [gate-accounting]: failed to persist step records for '{rendered}': {exc}"
        log(accounting_error, "ERROR")
        if tmp_steps_file is not None:
            tmp_steps_file.unlink(missing_ok=True)

    failed_steps = [s for s in enriched_steps if not s.get("ok")]
    last_failed = failed_steps[-1] if failed_steps else None
    numeric_findings = [
        int(s["findings_count"])
        for s in enriched_steps
        if isinstance(s.get("findings_count"), int) and not isinstance(s.get("findings_count"), bool)
    ]
    total_findings: Optional[int]
    if rc == 0 and accounting_error is None:
        total_findings = 0
    elif last_failed is not None and isinstance(last_failed.get("findings_count"), int):
        total_findings = int(last_failed["findings_count"])
    elif numeric_findings and any(n > 0 for n in numeric_findings):
        total_findings = sum(numeric_findings)
    else:
        total_findings = None

    gate_ok = (rc == 0) and (accounting_error is None)
    if accounting_error is not None:
        combined = (combined + "\n\n" + accounting_error).strip()

    summary: dict[str, Any] = {
        "run_id": run_id,
        "rc": rc if accounting_error is None else (rc if rc != 0 else 1),
        "tier": tier,
        "failure_kind": (
            "tool_fault"
            if accounting_error is not None
            else (last_failed.get("failure_kind") if last_failed else classify_gate_failure(rc, phase, combined))
        ),
        "findings_count": None if accounting_error is not None else total_findings,
        "failed_step": (
            "gate_accounting_persist"
            if accounting_error is not None and last_failed is None
            else (last_failed.get("step") if last_failed else None)
        ),
        "steps_recorded": len(enriched_steps),
        "gate_steps_log": GATE_STEPS_LOG_FILE.relative_to(REPO_ROOT).as_posix(),
    }
    return gate_ok, combined, elapsed, rendered, summary


# =============================================================================
# Zero-Restart, Zero-Exposure Auth Failover (Personal Primary -> Tenant Key Pool)
# =============================================================================

QUOTA_ERROR_PATTERNS = (
    re.compile(r"insufficient_user_quota", re.IGNORECASE),
    re.compile(r"pre-consume quota failed", re.IGNORECASE),
    re.compile(r"RESOURCE_EXHAUSTED", re.IGNORECASE),
    re.compile(r"Individual quota reached", re.IGNORECASE),
    re.compile(r"\bquota\s+exceeded\b", re.IGNORECASE),
    re.compile(r"\brate\s*limit(?:ed|s)?\b", re.IGNORECASE),
    re.compile(r"\b(?:HTTP|Error|Status|code)\s*[:=]?\s*429\b", re.IGNORECASE),
    re.compile(r"Too Many Requests", re.IGNORECASE),
)
SLOT_MODEL_UNAVAILABLE_PATTERNS = (
    re.compile(r"invalid model selection.*is not recognized as a known model", re.IGNORECASE),
    re.compile(r"NOT_FOUND\s*\(code\s*404\)", re.IGNORECASE),
)
RESET_DURATION_RE = re.compile(
    r"Resets?\s+in\s+(?:(\d+)\s*h)?\s*(?:(\d+)\s*m)?\s*(?:(\d+)\s*s)?",
    re.IGNORECASE,
)
RETRY_AFTER_RE = re.compile(r"retry[-_\s]?after\s*[:=]?\s*(\d+)\s*s?", re.IGNORECASE)


def secret_fingerprint(val: str) -> str:
    if not val:
        return "none"
    return hashlib.sha256(val.encode("utf-8")).hexdigest()[:8]


def detect_gemini_config_mode() -> tuple[str, dict[str, Any]]:
    """Detect whether ~/.gemini/config/config.json is currently in 'gateway' or 'personal' mode."""
    info: dict[str, Any] = {
        "config_exists": GEMINI_CONFIG_FILE.exists(),
        "settings_exists": GEMINI_SETTINGS_FILE.exists(),
        "config_personal_backup": (GEMINI_CONFIG_FILE.parent / "config.json.personal").exists(),
        "config_gateway_backup": (GEMINI_CONFIG_FILE.parent / "config.json.gateway").exists(),
        "settings_personal_backup": (GEMINI_SETTINGS_FILE.parent / "settings.json.personal").exists(),
        "settings_gateway_backup": (GEMINI_SETTINGS_FILE.parent / "settings.json.gateway").exists(),
        "gateway_enabled": False,
        "settings_model_provider": None,
    }
    if GEMINI_CONFIG_FILE.exists():
        try:
            cfg = json.loads(GEMINI_CONFIG_FILE.read_text(encoding="utf-8"))
            gw = cfg.get("gateway") or {}
            info["gateway_enabled"] = bool(gw.get("enabled", False))
        except Exception:
            pass
    if GEMINI_SETTINGS_FILE.exists():
        try:
            st = json.loads(GEMINI_SETTINGS_FILE.read_text(encoding="utf-8"))
            info["settings_model_provider"] = st.get("modelProvider")
        except Exception:
            pass
    mode = "gateway" if info["gateway_enabled"] else "personal"
    return mode, info


def _parse_env_assignments_from_file(
    path: pathlib.Path,
    target_var: str,
    extra_vars: list[str],
    include_commented_target: bool = True,
) -> tuple[list[tuple[str, bool, str]], dict[str, str]]:
    """Parse (value, is_active, source_label) for target_var and active values for extra_vars."""
    found_keys: list[tuple[str, bool, str]] = []
    extra_found: dict[str, str] = {}
    if not path.exists():
        return found_keys, extra_found
    try:
        lines = path.read_text(encoding="utf-8", errors="ignore").splitlines()
    except OSError:
        return found_keys, extra_found

    all_vars = [target_var] + list(extra_vars)
    var_pat = "|".join(re.escape(v) for v in all_vars)
    line_re = re.compile(rf"^\s*(#?)\s*(?:export\s+)?({var_pat})\s*=\s*(.+)$")
    for lineno, line in enumerate(lines, 1):
        m = line_re.match(line)
        if not m:
            continue
        commented = bool(m.group(1))
        var_name = m.group(2)
        raw_val = m.group(3).strip()
        # Strip inline shell comments only if unquoted
        if not ((raw_val.startswith('"') and raw_val.endswith('"')) or (raw_val.startswith("'") and raw_val.endswith("'"))):
            raw_val = raw_val.split(" #", 1)[0].strip()
        val = raw_val.strip().strip('"').strip("'")
        if not val:
            continue
        if var_name == target_var:
            if commented and not include_commented_target:
                continue
            found_keys.append((val, not commented, f"{path.name}:L{lineno}"))
        elif var_name in extra_vars and not commented and var_name not in extra_found:
            extra_found[var_name] = val
    return found_keys, extra_found


def load_auth_pool(config: dict[str, Any]) -> tuple[list[dict[str, Any]], dict[str, str], str]:
    """Load in-memory auth slots (slot 0 personal if eligible, followed by tenant keys).

    Secrets remain strictly in memory and are immediately registered for log/audit redaction.
    """
    af_cfg = config.get("agent", {}).get("auth_failover") or {}
    disk_mode, _ = detect_gemini_config_mode()
    if not af_cfg.get("enabled", False):
        return [], {}, disk_mode

    target_var = str(af_cfg.get("target_env_var", "GEMINI_API_KEY"))
    extra_var_names = list(af_cfg.get("extra_env_from_zshrc") or ["GOOGLE_GEMINI_BASE_URL"])
    extra_env: dict[str, str] = {}
    for ev in extra_var_names:
        if os.environ.get(ev):
            extra_env[ev] = os.environ[ev]

    raw_candidates: list[tuple[str, bool, str]] = []

    keys_file_raw = af_cfg.get("keys_file")
    if keys_file_raw:
        kf = pathlib.Path(os.path.expanduser(str(keys_file_raw)))
        k_items, e_items = _parse_env_assignments_from_file(kf, target_var, extra_var_names, include_commented_target=False)
        raw_candidates.extend(k_items)
        for k, v in e_items.items():
            extra_env.setdefault(k, v)

    zshrc_raw = af_cfg.get("zshrc_fallback")
    if zshrc_raw:
        zf = pathlib.Path(os.path.expanduser(str(zshrc_raw)))
        k_items, e_items = _parse_env_assignments_from_file(zf, target_var, extra_var_names, include_commented_target=True)
        raw_candidates.extend(k_items)
        for k, v in e_items.items():
            extra_env.setdefault(k, v)

    # Also include active process env key if not already present
    env_key = os.environ.get(target_var, "").strip()
    if env_key:
        raw_candidates.append((env_key, True, f"env:{target_var}"))

    # Deduplicate while preserving priority: active (uncommented / env) keys first, then commented keys in order
    dedup: dict[str, tuple[bool, str]] = {}
    ordered_keys: list[str] = []
    for val, is_active, src in raw_candidates:
        if val not in dedup:
            dedup[val] = (is_active, src)
            ordered_keys.append(val)
        elif is_active and not dedup[val][0]:
            dedup[val] = (True, src)

    active_first = [k for k in ordered_keys if dedup[k][0]] + [k for k in ordered_keys if not dedup[k][0]]
    register_secrets(active_first)

    slots: list[dict[str, Any]] = []
    primary_mode = str(af_cfg.get("primary_mode", "personal"))
    if primary_mode == "personal":
        slots.append(
            {
                "slot_id": "personal",
                "kind": "personal",
                "fingerprint": "oauth",
                "active_in_source": disk_mode == "personal",
                "eligible": disk_mode == "personal",
                "ineligible_reason": (
                    None
                    if disk_mode == "personal"
                    else "config.json has gateway.enabled=true; run `auth-mode personal` to enable personal OAuth primary"
                ),
                "secret": None,
                "source": "~/.gemini/config/config.json",
                "settings": af_cfg.get("personal_settings", {"modelProvider": ""}),
                "unset_env": list(af_cfg.get("personal_unset_env") or ["GEMINI_API_KEY", "GOOGLE_GEMINI_BASE_URL", "GEMINI_MODEL"]),
                "extra_env": {},
            }
        )

    if af_cfg.get("tenant_fallback_enabled", True):
        tenant_settings = af_cfg.get("tenant_settings", {"modelProvider": "gemini"})
        for idx, key_val in enumerate(active_first, 1):
            is_active, src = dedup[key_val]
            slot_env = dict(extra_env)
            slot_env[target_var] = key_val
            slots.append(
                {
                    "slot_id": f"tenant#{idx}",
                    "kind": "tenant",
                    "fingerprint": secret_fingerprint(key_val),
                    "active_in_source": is_active,
                    "eligible": True,
                    "ineligible_reason": None,
                    "secret": key_val,
                    "source": src,
                    "settings": tenant_settings,
                    "unset_env": [],
                    "extra_env": slot_env,
                }
            )

    return slots, extra_env, disk_mode


def load_key_pool_state() -> dict[str, dict[str, Any]]:
    if not KEY_POOL_STATE_FILE.exists():
        return {}
    try:
        data = json.loads(KEY_POOL_STATE_FILE.read_text(encoding="utf-8"))
        if isinstance(data, dict) and isinstance(data.get("slots"), dict):
            return data["slots"]
    except Exception:
        pass
    return {}


def save_key_pool_state(slots_state: dict[str, dict[str, Any]]) -> None:
    safe_slots: dict[str, dict[str, Any]] = {}
    for fp_key, entry in slots_state.items():
        safe_slots[fp_key] = {
            "slot_id": entry.get("slot_id"),
            "kind": entry.get("kind"),
            "fingerprint": entry.get("fingerprint"),
            "cooldown_until": entry.get("cooldown_until", 0),
            "last_error": redact_secrets(str(entry.get("last_error", "")))[:300],
            "updated_at": entry.get("updated_at"),
        }
    atomic_write_json(KEY_POOL_STATE_FILE, {"slots": safe_slots})


def is_quota_error(rc: int, text: str, stderr: str, meta: dict[str, Any]) -> bool:
    if rc == 0:
        return False
    combined = "\n".join(
        [
            text or "",
            stderr or "",
            str(meta.get("error") or ""),
            str(meta.get("finished_reason") or ""),
        ]
    )
    if "print_timeout" in combined or "DEADLINE_EXCEEDED" in combined:
        return False
    return any(pat.search(combined) for pat in QUOTA_ERROR_PATTERNS)


def is_slot_model_unavailable_error(rc: int, text: str, stderr: str, meta: dict[str, Any]) -> bool:
    if rc == 0:
        return False
    combined = "\n".join(
        [
            text or "",
            stderr or "",
            str(meta.get("error") or ""),
            str(meta.get("finished_reason") or ""),
        ]
    )
    return any(pat.search(combined) for pat in SLOT_MODEL_UNAVAILABLE_PATTERNS)


def parse_cooldown_seconds(text: str, af_cfg: dict[str, Any]) -> int:
    m = RESET_DURATION_RE.search(text or "")
    if m and any(m.groups()):
        h = int(m.group(1) or 0)
        mins = int(m.group(2) or 0)
        s = int(m.group(3) or 0)
        total = h * 3600 + mins * 60 + s
        if total > 0:
            return total + 30
    m2 = RETRY_AFTER_RE.search(text or "")
    if m2:
        val = int(m2.group(1))
        if val > 0:
            return val + 15
    if re.search(r"insufficient_user_quota|pre-consume quota failed", text or "", re.IGNORECASE):
        return int(af_cfg.get("insufficient_quota_cooldown_sec", 21600))
    return int(af_cfg.get("default_cooldown_sec", 3600))


# =============================================================================
# Agent Invocation & Verdict Parsing
# =============================================================================

def assemble_prompt(
    role_prompt_path: pathlib.Path,
    context_files: list[tuple[str, pathlib.Path]],
    extra_sections: Optional[list[tuple[str, str]]] = None,
    dry_run: bool = False,
) -> tuple[pathlib.Path, str]:
    parts: list[str] = []
    if role_prompt_path.exists():
        parts.append(role_prompt_path.read_text(encoding="utf-8").strip())
    else:
        raise FileNotFoundError(f"Role prompt not found: {role_prompt_path}")

    for label, fpath in context_files:
        if fpath.exists():
            text = fpath.read_text(encoding="utf-8").strip()
            if text:
                parts.append(f"\n---\n## Context: {label} (`{fpath}`)\n\n{text}")
        else:
            raise FileNotFoundError(f"Context file not found: {fpath}")

    if extra_sections:
        for label, body in extra_sections:
            if body.strip():
                parts.append(f"\n---\n## {label}\n\n{body.strip()}")

    full_text = "\n\n".join(parts) + "\n"
    assembled_path = RUNTIME_DIR / "assembled_prompt.md"
    if not dry_run:
        atomic_write_text(assembled_path, full_text)
    return assembled_path, full_text


def load_prior_audit_cumulative_usage(conv_id: str) -> Optional[dict[str, int]]:
    """Recover highest prior cumulative usage for `conv_id` from `AUDIT_LOG_FILE` across process restarts."""
    if not conv_id or not AUDIT_LOG_FILE.exists():
        return None
    best: dict[str, int] = {}
    try:
        for raw_ln in AUDIT_LOG_FILE.read_text(encoding="utf-8", errors="replace").splitlines():
            ln = raw_ln.strip()
            if not ln or conv_id not in ln:
                continue
            try:
                rec = json.loads(ln)
            except Exception:
                continue
            if rec.get("conversation_id") != conv_id:
                continue
            src = rec.get("cumulative_usage") if isinstance(rec.get("cumulative_usage"), dict) else rec.get("usage")
            if not isinstance(src, dict):
                continue
            for k, v in src.items():
                if isinstance(v, (int, float)) and not isinstance(v, bool):
                    iv = int(v)
                    if iv > best.get(k, 0):
                        best[k] = iv
    except Exception:
        return None
    return best if best else None


def merge_usage_watermarks(
    mem_prev: Optional[dict[str, Any]],
    disk_prev: Optional[dict[str, int]],
) -> Optional[dict[str, int]]:
    if not mem_prev and not disk_prev:
        return None
    merged: dict[str, int] = {}
    for src in (mem_prev or {}, disk_prev or {}):
        for k, v in src.items():
            if isinstance(v, (int, float)) and not isinstance(v, bool):
                iv = int(v)
                if iv > merged.get(k, 0):
                    merged[k] = iv
    return merged if merged else None


def compute_delta_usage(
    raw_usage: dict[str, Any],
    prev_cumulative: Optional[dict[str, Any]],
) -> tuple[dict[str, int], dict[str, int]]:
    """Convert cumulative `agy --resume` usage totals into a per-attempt delta and updated watermark."""
    prev = prev_cumulative or {}
    delta: dict[str, int] = {}
    next_cum: dict[str, int] = {
        k: int(v) for k, v in prev.items() if isinstance(v, (int, float)) and not isinstance(v, bool)
    }
    for k, v in raw_usage.items():
        if isinstance(v, (int, float)) and not isinstance(v, bool):
            cur = int(v)
            prev_val = next_cum.get(k, 0)
            delta[k] = max(0, cur - prev_val)
            next_cum[k] = max(cur, prev_val)
    return delta, next_cum


def parse_agy_json_output(raw_stdout: str) -> tuple[str, dict[str, Any]]:
    """Parse `agy --output-format json` payload, gracefully falling back to plain text."""
    stripped = raw_stdout.strip()
    if not stripped:
        return "", {}
    try:
        obj = json.loads(stripped)
        if isinstance(obj, dict) and "response" in obj:
            meta: dict[str, Any] = {}
            if obj.get("conversation_id"):
                meta["conversation_id"] = obj["conversation_id"]
            if obj.get("num_turns") is not None:
                meta["num_turns"] = obj["num_turns"]
            if isinstance(obj.get("usage"), dict):
                meta["usage"] = obj["usage"]
            if obj.get("status"):
                meta["status"] = obj["status"]
            if obj.get("error"):
                meta["error"] = obj["error"]
            if isinstance(obj.get("denied_actions"), list) and obj["denied_actions"]:
                meta["denied_actions"] = obj["denied_actions"]
            return str(obj.get("response") or ""), meta
    except json.JSONDecodeError:
        pass
    return raw_stdout, {}


def run_agent(
    config: dict[str, Any],
    model: str,
    role_prompt_path: pathlib.Path,
    context_files: list[tuple[str, pathlib.Path]],
    extra_sections: Optional[list[tuple[str, str]]] = None,
    log_tag: str = "agent",
    is_reviewer: bool = False,
    resume_conversation_id: Optional[str] = None,
    fallback_extra_sections: Optional[list[tuple[str, str]]] = None,
    timeout_override_sec: Optional[int] = None,
    dry_run: bool = False,
) -> tuple[int, str, float, dict[str, Any]]:
    # Reviewers MUST NEVER resume a prior conversation (guarantees zero author blind spots).
    effective_resume_id = None if is_reviewer else resume_conversation_id
    agent_cfg = config["agent"]
    timeout_sec = int(timeout_override_sec if timeout_override_sec is not None else agent_cfg.get("timeout_sec", 1200))
    if is_reviewer and "reviewer_command_template" in agent_cfg:
        template = agent_cfg["reviewer_command_template"]
    elif not is_reviewer and "worker_command_template" in agent_cfg:
        template = agent_cfg["worker_command_template"]
    else:
        template = agent_cfg["command_template"]
    use_stdin = bool(agent_cfg.get("pass_assembled_via_stdin", True))

    def build_prompt_and_cmd(
        resume_id: Optional[str],
        slot: Optional[dict[str, Any]],
    ) -> tuple[pathlib.Path, str, list[str]]:
        if resume_id:
            parts = [
                "# Incremental Fix Turn (Resumed Persistent Stage Worker Session)\n"
                "You already hold the full role rules, Slice Packet, and single-source guardrails in this conversation.\n"
                "Address ONLY the new gate/review feedback below cleanly, preserve all previous fixes, and verify the stage gate."
            ]
            if extra_sections:
                for label, body in extra_sections:
                    if body.strip():
                        parts.append(f"\n---\n## {label}\n\n{body.strip()}")
            prompt_text = "\n\n".join(parts) + "\n"
            prompt_path = RUNTIME_DIR / "assembled_prompt.md"
            if not dry_run:
                atomic_write_text(prompt_path, prompt_text)
        else:
            full_extras = (
                fallback_extra_sections
                if (fallback_extra_sections is not None and resume_conversation_id is not None)
                else extra_sections
            )
            prompt_path, prompt_text = assemble_prompt(
                role_prompt_path,
                context_files,
                full_extras,
                dry_run=dry_run,
            )

        cmd_list = [
            arg.format(
                model=model,
                assembled_prompt_file=str(prompt_path),
                role_prompt_file=str(role_prompt_path),
                timeout_sec=timeout_sec,
            )
            for arg in template
        ]
        if slot is not None and cmd_list:
            af_cfg = agent_cfg.get("auth_failover") or {}
            extra_flags: list[str] = []
            if af_cfg.get("use_no_server", True) and "--no-server" not in cmd_list:
                extra_flags.append("--no-server")
            if slot.get("settings") is not None and "--settings" not in cmd_list:
                extra_flags.extend(["--settings", json.dumps(slot["settings"], separators=(",", ":"))])
            cmd_list = [cmd_list[0]] + extra_flags + cmd_list[1:]
        if resume_id and cmd_list:
            cmd_list = [cmd_list[0], "--resume", resume_id] + cmd_list[1:]
        return prompt_path, prompt_text, cmd_list

    af_cfg = agent_cfg.get("auth_failover") or {}
    all_slots, _, _ = load_auth_pool(config) if af_cfg.get("enabled", False) else ([], {}, "unknown")
    pool_state = load_key_pool_state() if all_slots else {}
    now_ts = time.time()

    eligible_slots: list[dict[str, Any]] = []
    earliest_reset: Optional[float] = None
    if all_slots:
        for sl in all_slots:
            if not sl.get("eligible", True):
                continue
            state_key = sl["fingerprint"] if sl["kind"] == "tenant" else "personal"
            cooldown_until = float(pool_state.get(state_key, {}).get("cooldown_until", 0) or 0)
            if cooldown_until > now_ts:
                if earliest_reset is None or cooldown_until < earliest_reset:
                    earliest_reset = cooldown_until
                continue
            eligible_slots.append(sl)
        if not eligible_slots:
            reset_str = (
                dt.datetime.fromtimestamp(earliest_reset).strftime("%Y-%m-%d %H:%M:%S")
                if earliest_reset
                else "unknown"
            )
            err_msg = (
                f"[AUTH-FAILOVER] All eligible auth slots are currently in cooldown. "
                f"Earliest reset: {reset_str}. Run `python3 -B monarch_pipeline.py key-status` for details."
            )
            log(err_msg, "ERROR")
            return 3, err_msg, 0.0, {"error": err_msg, "all_slots_exhausted": True}
    else:
        eligible_slots = [None]  # type: ignore[list-item]

    if dry_run:
        first_slot = eligible_slots[0]
        assembled_path, full_text, cmd = build_prompt_and_cmd(effective_resume_id, first_slot)
        mode_hint = "stdin=assembled_prompt" if use_stdin else f"file={assembled_path}"
        role_kind = "Reviewer/Fresh" if is_reviewer else (f"Worker/Resume:{effective_resume_id[:8]}" if effective_resume_id else "Worker/New")
        slot_hint = f", slot={first_slot['slot_id']}:{first_slot['fingerprint']}" if first_slot else ""
        log(
            f"[DRY-RUN] Agent [{role_kind}] ({model}{slot_hint}, {mode_hint}, {len(full_text)} chars): "
            f"{' '.join(shlex.quote(c) for c in cmd)}",
            "INFO",
        )
        if is_reviewer:
            return 0, "[DRY-RUN]\nVERDICT: APPROVE\n", 0.0, {"conversation_id": "dry-run-reviewer-conv"}
        return 0, "[DRY-RUN] worker completed\n", 0.0, {"conversation_id": effective_resume_id or "dry-run-worker-conv"}

    total_elapsed = 0.0
    current_resume_id = effective_resume_id
    last_result: tuple[int, str, float, dict[str, Any]] = (3, "No auth slot executed", 0.0, {})

    for slot_idx, slot in enumerate(eligible_slots):
        if slot_idx > 0 and current_resume_id:
            # Switching auth slot: cannot resume conversation owned by a different key/account
            current_resume_id = None
        assembled_path, full_text, cmd = build_prompt_and_cmd(current_resume_id, slot)
        stdin_text = full_text if use_stdin else None

        merged_env = dict(agent_cfg.get("env") or {})
        unset_vars: list[str] = []
        if slot is not None:
            merged_env.update(slot.get("extra_env") or {})
            unset_vars = list(slot.get("unset_env") or [])

        rc, stdout, stderr, elapsed = run_subprocess(
            cmd,
            timeout_sec=timeout_sec,
            stdin_text=stdin_text,
            extra_env=merged_env or None,
            unset_env=unset_vars or None,
        )
        total_elapsed += elapsed
        stdout_safe = redact_secrets(stdout)
        stderr_safe = redact_secrets(stderr)

        expect_json = agent_cfg.get("output_format") == "json" or ("--output-format" in cmd and "json" in cmd)
        parsed_text, meta = parse_agy_json_output(stdout_safe) if expect_json else (stdout_safe, {})
        final_text = redact_secrets(parsed_text if parsed_text.strip() else (stdout_safe if stdout_safe.strip() else stderr_safe))
        if slot is not None:
            meta["auth_slot"] = slot["slot_id"]
            meta["auth_fingerprint"] = slot["fingerprint"]

        # Fail closed on headless permission denials or explicit JSON ERROR payloads even if agy exited 0
        denied_actions = meta.get("denied_actions") or []
        if rc == 0 and (denied_actions or meta.get("status") == "ERROR"):
            rc = 2
            reason = (
                f"denied_actions={json.dumps(denied_actions, ensure_ascii=False)}"
                if denied_actions
                else f"status=ERROR error={meta.get('error', '')}"
            )
            log(f"[FAIL-CLOSED] Agent '{log_tag}' exited rc=0 but aborted ({reason}); overriding rc -> 2.", "ERROR")
            final_text = redact_secrets(f"[AGENT_ABORTED_FAIL_CLOSED: {reason}]\n{final_text}\n{stderr_safe}".strip())

        ts = dt.datetime.now().strftime("%Y%m%d_%H%M%S")
        safe_model = re.sub(r"[^A-Za-z0-9_.-]+", "_", model)
        slot_suffix = f"_{re.sub(r'[^A-Za-z0-9_.-]+', '_', slot['slot_id'])}" if slot is not None and slot_idx > 0 else ""
        log_file = LOGS_DIR / f"{ts}_{log_tag}{slot_suffix}_{safe_model}.log"
        usage_line = json.dumps(meta.get("usage")) if meta.get("usage") else "N/A"
        slot_line = f"{slot['slot_id']} (fp={slot['fingerprint']})" if slot is not None else "default"
        atomic_write_text(
            log_file,
            redact_secrets(
                f"CMD: {cmd}\nAUTH_SLOT: {slot_line}\nSTDIN: {use_stdin} ({len(full_text)} chars)\n"
                f"CONVERSATION_ID: {meta.get('conversation_id', 'N/A')} (resumed={current_resume_id or 'none'}, turns={meta.get('num_turns', 'N/A')})\n"
                f"USAGE: {usage_line}\nRC: {rc}\nELAPSED: {elapsed:.2f}s\n\n"
                f"=== RESPONSE ===\n{final_text}\n\n=== STDERR ===\n{stderr_safe}\n"
            ),
        )
        last_result = (rc, final_text, total_elapsed, meta)

        is_quota = slot is not None and is_quota_error(rc, final_text, stderr_safe, meta)
        is_model_unavail = (
            slot is not None
            and not is_quota
            and is_slot_model_unavailable_error(rc, final_text, stderr_safe, meta)
        )
        if is_quota or is_model_unavail:
            cooldown_sec = (
                parse_cooldown_seconds(final_text + "\n" + stderr_safe, af_cfg)
                if is_quota
                else int(af_cfg.get("model_unavailable_cooldown_sec", 1800))
            )
            reason_label = "quota exhaustion" if is_quota else "model unavailable / 404"
            state_key = slot["fingerprint"] if slot["kind"] == "tenant" else "personal"
            pool_state[state_key] = {
                "slot_id": slot["slot_id"],
                "kind": slot["kind"],
                "fingerprint": slot["fingerprint"],
                "cooldown_until": time.time() + cooldown_sec,
                "last_error": (meta.get("error") or final_text or stderr_safe)[:240],
                "updated_at": dt.datetime.now(dt.timezone.utc).isoformat(),
            }
            save_key_pool_state(pool_state)
            has_next = slot_idx + 1 < len(eligible_slots)
            next_label = eligible_slots[slot_idx + 1]["slot_id"] if has_next else "NONE"
            log(
                f"[AUTH-FAILOVER] Slot {slot['slot_id']} (fp={slot['fingerprint']}) hit {reason_label} (rc={rc}); "
                f"cooling {cooldown_sec}s -> rotating to {next_label} without consuming stage retries.",
                "WARN",
            )
            append_audit(
                {
                    "phase": "auth_failover",
                    "event": "done",
                    "log_tag": log_tag,
                    "from_slot": slot["slot_id"],
                    "from_fp": slot["fingerprint"],
                    "to_slot": next_label,
                    "cooldown_sec": cooldown_sec,
                    "rc": rc,
                },
                dry_run=dry_run,
            )
            if has_next:
                continue
            meta["all_slots_exhausted"] = True
            last_result = (rc, final_text, total_elapsed, meta)
        return last_result

    return last_result


def parse_verdict(output: str) -> tuple[bool, str]:
    """Fail-closed verdict parser: checks last 20 non-empty lines for VERDICT: APPROVE|REJECT."""
    lines = [ln.strip() for ln in output.splitlines() if ln.strip()]
    for ln in reversed(lines[-20:]):
        m = VERDICT_RE.match(ln)
        if m:
            verdict = m.group(1).upper()
            return (verdict == "APPROVE", verdict)
    return (False, "MISSING_VERDICT_FAIL_CLOSED")


_FINDINGS_SECTION_RE = re.compile(
    r"^(#{2,4})\s+(?:\d+\.\s*)?(?:Concrete\s+Defects|Blocking\s+Defects|Defects\s+Found|Findings|Review\s+Findings)\b.*$",
    re.IGNORECASE,
)
_HEADING_LEVEL_RE = re.compile(r"^(#{1,6})\s+\S")
_NEXT_HEADING_RE = re.compile(r"^#{1,4}\s+\S")
_NUMBERED_ITEM_RE = re.compile(r"^\s{0,1}(?:#{3,6}\s+)?(?:(?:Defect|Finding)\s+)?(\d+)[\.\):]\s+\S", re.IGNORECASE)
_HEADING_NUMBERED_DEFECT_RE = re.compile(r"^\s*#{3,5}\s+(?:(?:Defect|Finding)\s+)?(\d+)[\.\):]\s+\S", re.IGNORECASE)
_EXPLICIT_FINDINGS_COUNT_RE = re.compile(r"^\s*FINDINGS_COUNT\s*:\s*(\d+)\s*$", re.IGNORECASE)
_BULLET_FINDING_TAG_RE = re.compile(r"^\s*[-*]\s+\*\*`?\[?(?:F|D|B|ISSUE)[-_]?\d+\]?`?\*\*")
_INLINE_FINDING_ID_RE = re.compile(r"^\s*(?:\d+\.\s+|[-*]\s+)(?:\*\*)?`?\[((?:F|D|B)[-_]?\d+)\]`?(?:\*\*)?")
_ORIGIN_TAG_RE = re.compile(r"\borigin\s*:\s*`?(spec-gap|code-defect|test-gap)`?", re.IGNORECASE)
_SEVERITY_TAG_RE = re.compile(
    r"(?:\bseverity\s*:\s*|[\[(])(critical|blocker|blocking|high|medium|major|minor|low|non-blocking)\b",
    re.IGNORECASE,
)


def _normalize_severity(raw: str) -> str:
    s = raw.lower()
    if s in ("blocker", "blocking"):
        return "blocking"
    if s == "major":
        return "high"
    if s == "minor":
        return "low"
    return s


def parse_reviewer_findings(output: str, verdict: str) -> dict[str, Any]:
    """Deterministically extract findings_count and origin/severity distributions from reviewer output.

    Never guesses:
      - APPROVE with no defect section / explicit 'no blocking defects' -> findings_count = 0.
      - REJECT with parseable findings items -> exact item count + origin/severity breakdown (when tagged).
      - REJECT or non-zero rc where findings cannot be reliably parsed -> findings_count = None.
    """
    text = output or ""
    if verdict.startswith("REVIEWER_RC_") or verdict == "MISSING_VERDICT_FAIL_CLOSED":
        return {
            "findings_count": None,
            "findings_by_origin": None,
            "findings_by_severity": None,
        }

    lines = text.splitlines()
    explicit_count: Optional[int] = None
    for ln in reversed(lines):
        m_cnt = _EXPLICIT_FINDINGS_COUNT_RE.match(ln.strip())
        if m_cnt:
            explicit_count = int(m_cnt.group(1))
            break

    in_section = False
    section_level = 0
    section_lines: list[str] = []
    section_heading = ""
    for ln in lines:
        stripped = ln.strip()
        m_sec = _FINDINGS_SECTION_RE.match(stripped)
        if m_sec:
            in_section = True
            section_level = len(m_sec.group(1))
            section_heading = stripped
            section_lines = []
            continue
        if in_section:
            m_hdr = _HEADING_LEVEL_RE.match(stripped)
            if m_hdr and len(m_hdr.group(1)) <= section_level and not _FINDINGS_SECTION_RE.match(stripped):
                break
            if VERDICT_RE.match(stripped) or _EXPLICIT_FINDINGS_COUNT_RE.match(stripped):
                break
            section_lines.append(ln)

    if verdict == "APPROVE":
        # APPROVE reviews may still have a "Final Release Review Findings" summary section listing verified checks.
        # Only count findings if explicit finding IDs [F-xx] or origin tags appear; otherwise 0 blocking defects.
        explicit_ids = {m.group(1).upper() for ln in lines for m in [_INLINE_FINDING_ID_RE.match(ln)] if m}
        if not explicit_ids:
            return {
                "findings_count": 0,
                "findings_by_origin": {},
                "findings_by_severity": {},
            }

    # Group items inside the findings section (or full text if [F-xx] tags / #### N. headings exist)
    item_blocks: list[list[str]] = []
    if section_lines:
        cur_block: list[str] = []
        for ln in section_lines:
            if _NUMBERED_ITEM_RE.match(ln) or _BULLET_FINDING_TAG_RE.match(ln):
                if cur_block:
                    item_blocks.append(cur_block)
                cur_block = [ln]
            elif cur_block:
                cur_block.append(ln)
        if cur_block:
            item_blocks.append(cur_block)

    if not item_blocks:
        # Fallback 1: scan full text for top-level `[F-01]` style tagged findings or `#### 1. Defect` headings
        cur_block = []
        for ln in lines:
            if _INLINE_FINDING_ID_RE.match(ln) or _HEADING_NUMBERED_DEFECT_RE.match(ln):
                if cur_block:
                    item_blocks.append(cur_block)
                cur_block = [ln]
            elif cur_block:
                if VERDICT_RE.match(ln.strip()) or _EXPLICIT_FINDINGS_COUNT_RE.match(ln.strip()):
                    item_blocks.append(cur_block)
                    cur_block = []
                else:
                    cur_block.append(ln)
        if cur_block:
            item_blocks.append(cur_block)

    if not item_blocks:
        return {
            "findings_count": explicit_count,
            "findings_by_origin": None,
            "findings_by_severity": None,
        }

    by_origin: dict[str, int] = {}
    by_severity: dict[str, int] = {}
    heading_is_blocking = bool(re.search(r"\bblocking\b", section_heading, re.IGNORECASE))

    for blk in item_blocks:
        joined = "\n".join(blk)
        m_orig = _ORIGIN_TAG_RE.search(joined)
        if m_orig:
            key = m_orig.group(1).lower()
            by_origin[key] = by_origin.get(key, 0) + 1
        m_sev = _SEVERITY_TAG_RE.search(blk[0]) or _SEVERITY_TAG_RE.search(joined)
        if m_sev:
            skey = _normalize_severity(m_sev.group(1))
            by_severity[skey] = by_severity.get(skey, 0) + 1
        elif heading_is_blocking:
            by_severity["blocking"] = by_severity.get("blocking", 0) + 1

    return {
        "findings_count": explicit_count if explicit_count is not None else len(item_blocks),
        "findings_by_origin": by_origin if by_origin else None,
        "findings_by_severity": by_severity if by_severity else None,
    }


# =============================================================================
# Core Pipeline Execution (3 Stages + Human Gate + Ring 5 Retrospective)
# =============================================================================

def render_slice_packet(s: dict[str, Any], profile_name: str, dry_run: bool = False) -> str:
    ears_list = s.get("ears_files") or []
    ears_block = (
        "".join(f"  - `{f}`\n" for f in ears_list)
        if ears_list
        else "  - (none declared — specify stage must populate `ears_files` before locking)\n"
    )
    content = (
        f"# Slice Packet: {s['id']} — {s['title']}\n\n"
        f"- **Profile**: `{profile_name}`\n"
        f"- **Slice Base Commit (`slice_start_sha`)**: `{s.get('slice_start_sha') or 'pending'}`\n"
        f"- **Target Test Spec Pattern (`slice_spec`)**: `{s.get('slice_spec') or 'N/A'}`\n"
        f"- **Associated REQs**: {', '.join(s.get('reqs', [])) or 'N/A'}\n"
        f"- **Anti-Regression Rules (MUST NOT VIOLATE)**: {', '.join(s.get('anti_regression', [])) or 'N/A'}\n"
        f"- **EARS Files (`ears_files`, authoritative scope relative to `slice_specs/`)**:\n"
        + ears_block
        + f"- **Target Files**:\n"
        + "".join(f"  - `{f}`\n" for f in s.get("target_files", []))
        + f"- **EARS / Z3 / Contract TCK Focus**: {s.get('ears_focus', 'N/A')}\n"
    )
    if not dry_run:
        atomic_write_text(SLICE_PACKET_FILE, content)
    return content


def select_model(models: list[str], attempt: int) -> str:
    idx = min(max(attempt - 1, 0), len(models) - 1)
    return models[idx]


def run_stage(
    slice_obj: dict[str, Any],
    profile_name: str,
    profile_cfg: dict[str, Any],
    stage_name: str,
    config: dict[str, Any],
    slice_packet_text: str,
    dry_run: bool,
    no_git_commit: bool,
    start_at_gate: bool = False,
    review_base: str = "HEAD",
    seed_feedback_text: Optional[str] = None,
    persist_cb: Optional[Any] = None,
) -> tuple[str, Optional[str], Optional[str]]:
    """Run a single pipeline stage.

    Returns (outcome, commit_sha, error_or_reason) where outcome is one of:
      - "ok": stage passed gates and Reviewer APPROVED
      - "awaiting_quota": all auth slots are in cooldown (did NOT consume retries or block slice)
      - "failed": circuit breaker or fatal error
    """
    stage_cfg = profile_cfg["stages"][stage_name]
    max_retries = int(stage_cfg.get("max_retries", 3))
    gate_timeout = int(stage_cfg.get("gate_timeout_sec", 600))
    worker_models: list[str] = stage_cfg["worker_models"]
    reviewer_model: str = stage_cfg["reviewer_model"]

    worker_prompt = pathlib.Path(stage_cfg["worker_prompt"])
    reviewer_prompt = pathlib.Path(stage_cfg["reviewer_prompt"])
    guardrail_paths = resolve_guardrail_paths(stage_cfg)
    gates: list[str] = stage_cfg.get("gates", [])

    guardrail_contexts = [(f"Single-Source Guardrail ({p})", p) for p in guardrail_paths]
    snapshot_hashes = {
        "config": sha256_file(CONFIG_FILE)[:12],
        "guardrails": {str(p): sha256_file(p)[:12] for p in guardrail_paths},
    }
    resume_enabled = bool(config.get("agent", {}).get("resume_worker_sessions", True))
    max_worker_resumes = int(config.get("agent", {}).get("max_worker_resumes", 0))
    max_resume_cache_read_tokens = int(config.get("agent", {}).get("max_resume_cache_read_tokens", 8_000_000))
    worker_sessions: dict[str, str] = slice_obj.setdefault("worker_sessions", {})
    worker_resume_counts: dict[str, int] = slice_obj.setdefault("worker_resume_counts", {})
    worker_session_usage: dict[str, dict[str, int]] = slice_obj.setdefault("worker_session_usage", {})
    stage_run_id = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ") + f"_{os.getpid()}"

    if not dry_run:
        atomic_write_text(FEEDBACK_FILE, seed_feedback_text or "")

    # Optional Baseline Pre-Check (e.g. harden): run authoritative gate ONCE before Attempt 1 Worker.
    # If already green, skip Attempt 1 Worker and jump straight to Final Reviewer; otherwise feed exact failures.
    pre_gate_baseline = bool(stage_cfg.get("pre_gate_baseline", False))
    pre_gate_passed_summaries: Optional[list[str]] = None
    if pre_gate_baseline and not start_at_gate and not seed_feedback_text and gates:
        log(
            f"[{slice_obj['id']}:{stage_name}] Running baseline pre-gate check before Attempt 1 Worker...",
            "INFO",
        )
        all_ok = True
        pre_summaries: list[str] = []
        for g in gates:
            _, pre_rendered_gate, _ = expand_gate_template(g, slice_obj, stage_name)
            append_audit(
                {
                    "slice_id": slice_obj["id"],
                    "profile": profile_name,
                    "stage": stage_name,
                    "phase": "pre_gate_baseline",
                    "attempt": 0,
                    "event": "start",
                    "run_id": stage_run_id,
                    "gate": pre_rendered_gate,
                },
                dry_run=dry_run,
            )
            ok, g_out, g_elapsed, rendered_gate, g_summary = run_gate(
                g,
                slice_obj,
                stage_name,
                gate_timeout,
                dry_run,
                profile_name=profile_name,
                phase="pre_gate_baseline",
                attempt=0,
                run_id=stage_run_id,
            )
            append_audit(
                {
                    "slice_id": slice_obj["id"],
                    "profile": profile_name,
                    "stage": stage_name,
                    "phase": "pre_gate_baseline",
                    "attempt": 0,
                    "event": "done",
                    "run_id": stage_run_id,
                    "gate": rendered_gate,
                    "ok": ok,
                    "elapsed_sec": round(g_elapsed, 2),
                    **g_summary,
                },
                dry_run=dry_run,
            )
            if not ok:
                if g_summary.get("failure_kind") == "tool_fault":
                    err_msg = (
                        f"PRE_GATE_TOOL_FAULT: Baseline pre-gate '{rendered_gate}' failed with tool_fault "
                        f"({g_elapsed:.1f}s) — aborting stage instead of dispatching blind Worker (R-36)."
                    )
                    log(f"[{slice_obj['id']}:{stage_name}] {err_msg}", "ERROR")
                    record_round_feedback(
                        slice_obj["id"], stage_name, 0, "pre_gate_tool_fault", "gate", "tool_fault", g_out[-8000:], dry_run=dry_run
                    )
                    return "failed", None, err_msg
                log(
                    f"[{slice_obj['id']}:{stage_name}] Baseline pre-gate found gaps: {rendered_gate} ({g_elapsed:.1f}s) "
                    "— seeding exact diagnostics into Attempt 1 Worker.",
                    "INFO",
                )
                fb_body = f"# BASELINE PRE-GATE DIAGNOSTICS: `{rendered_gate}`\n\n```\n{g_out[-24000:]}\n```\n"
                if not dry_run:
                    atomic_write_text(FEEDBACK_FILE, fb_body)
                all_ok = False
                break
            pre_summaries.append(f"- `{rendered_gate}`: PASS ({g_elapsed:.1f}s, baseline pre-check)")
        if all_ok:
            log(
                f"[{slice_obj['id']}:{stage_name}] Baseline pre-gate ALREADY GREEN — skipping Attempt 1 Worker and jumping to Fresh Reviewer!",
                "OK",
            )
            pre_gate_passed_summaries = pre_summaries

    for attempt in range(1, max_retries + 1):
        worker_timed_out = False
        skip_gate_run = False
        if attempt == 1 and pre_gate_passed_summaries is not None:
            model = "baseline-precheck-skip"
            skip_gate_run = True
        elif start_at_gate and attempt == 1:
            model = "handoff-existing"
            log(
                f"[{slice_obj['id']}:{stage_name}] Attempt {attempt}/{max_retries} — "
                f"Handoff (--start-at-gate): skipping Worker, running gates + Adversarial Reviewer directly "
                f"(review_base={review_base})",
                "STAGE",
            )
        else:
            model = select_model(worker_models, attempt)
            prior_resumes = int(worker_resume_counts.get(stage_name, 0))
            saved_conv_id = worker_sessions.get(stage_name)
            prior_cache_read = int((worker_session_usage.get(saved_conv_id) or {}).get("cache_read_tokens", 0)) if saved_conv_id else 0
            cache_over_ceiling = (
                max_resume_cache_read_tokens > 0 and prior_cache_read > max_resume_cache_read_tokens
            )
            can_resume = resume_enabled and prior_resumes < max_worker_resumes and not cache_over_ceiling
            active_conv_id = saved_conv_id if can_resume else None
            if resume_enabled and saved_conv_id and not can_resume:
                reset_reason = (
                    f"cache_read_tokens={prior_cache_read} > {max_resume_cache_read_tokens}"
                    if cache_over_ceiling
                    else f"{prior_resumes} resume(s) >= max_worker_resumes={max_worker_resumes}"
                )
                log(
                    f"[{slice_obj['id']}:{stage_name}] Resetting worker session ({reset_reason}) to prevent context snowballing.",
                    "INFO",
                )
                worker_sessions.pop(stage_name, None)
                worker_resume_counts[stage_name] = 0
            resume_label = f", resume={active_conv_id[:8]}" if active_conv_id else ", new-session"
            log(f"[{slice_obj['id']}:{stage_name}] Attempt {attempt}/{max_retries} — Worker ({model}{resume_label})", "STAGE")

            worker_extra: list[tuple[str, str]] = []
            full_worker_extra: list[tuple[str, str]] = [("Slice Packet", slice_packet_text)]
            if not active_conv_id:
                worker_extra.append(("Slice Packet", slice_packet_text))
            if not dry_run and FEEDBACK_FILE.exists():
                fb_text = FEEDBACK_FILE.read_text(encoding="utf-8").strip()
                if fb_text:
                    worker_extra.append(("Previous Gate/Review Feedback", fb_text))
                    full_worker_extra.append(("Previous Gate/Review Feedback", fb_text))
            elif dry_run and seed_feedback_text:
                worker_extra.append(("Previous Gate/Review Feedback", seed_feedback_text))
                full_worker_extra.append(("Previous Gate/Review Feedback", seed_feedback_text))

            protected_before = {} if dry_run else snapshot_protected_files(stage_name)
            stage_worker_timeout = stage_cfg.get("worker_timeout_sec")
            max_cold_rc3_retries = 2
            cold_rc3_retries = 0
            while True:
                append_audit(
                    {
                        "slice_id": slice_obj["id"],
                        "profile": profile_name,
                        "stage": stage_name,
                        "phase": "worker",
                        "attempt": attempt,
                        "event": "start",
                        "run_id": stage_run_id,
                        "model": model,
                        "resumed": bool(active_conv_id),
                    },
                    dry_run=dry_run,
                )
                rc, worker_out, w_elapsed, w_meta = run_agent(
                    config=config,
                    model=model,
                    role_prompt_path=worker_prompt,
                    context_files=guardrail_contexts,
                    extra_sections=worker_extra,
                    fallback_extra_sections=full_worker_extra,
                    log_tag=f"{slice_obj['id']}_{stage_name}_worker_a{attempt}",
                    is_reviewer=False,
                    resume_conversation_id=active_conv_id,
                    timeout_override_sec=int(stage_worker_timeout) if stage_worker_timeout is not None else None,
                    dry_run=dry_run,
                )
                if resume_enabled and w_meta.get("conversation_id"):
                    worker_sessions[stage_name] = w_meta["conversation_id"]
                    if active_conv_id:
                        worker_resume_counts[stage_name] = prior_resumes + 1
                    else:
                        worker_resume_counts[stage_name] = 0
                    if persist_cb and not dry_run:
                        persist_cb()

                audit_rec: dict[str, Any] = {
                    "slice_id": slice_obj["id"],
                    "profile": profile_name,
                    "stage": stage_name,
                    "phase": "worker",
                    "attempt": attempt,
                    "event": "done",
                    "run_id": stage_run_id,
                    "model": model,
                    "resumed": bool(active_conv_id),
                    "conversation_id": w_meta.get("conversation_id"),
                    "rc": rc,
                    "elapsed_sec": round(w_elapsed, 2),
                    "snapshot_hashes": snapshot_hashes,
                }
                if w_meta.get("usage"):
                    conv_id = w_meta.get("conversation_id")
                    mem_prev = worker_session_usage.get(conv_id) if conv_id else None
                    disk_prev = load_prior_audit_cumulative_usage(conv_id) if conv_id else None
                    prev_cum = merge_usage_watermarks(mem_prev, disk_prev)
                    delta_usage, next_cum = compute_delta_usage(w_meta["usage"], prev_cum)
                    if rc != 0 and w_meta.get("num_turns") == 0:
                        delta_usage = {k: 0 for k in delta_usage}
                    if conv_id:
                        worker_session_usage[conv_id] = next_cum
                        if persist_cb and not dry_run:
                            persist_cb()
                    audit_rec["usage"] = delta_usage
                    audit_rec["usage_is_delta"] = True
                    audit_rec["cumulative_usage"] = next_cum
                if w_meta.get("auth_slot"):
                    audit_rec["auth_slot"] = w_meta["auth_slot"]
                    audit_rec["auth_fingerprint"] = w_meta.get("auth_fingerprint")
                append_audit(audit_rec, dry_run=dry_run)

                if (
                    rc == 3
                    and not active_conv_id
                    and w_elapsed < 90.0
                    and not w_meta.get("all_slots_exhausted")
                    and cold_rc3_retries < max_cold_rc3_retries
                ):
                    cold_rc3_retries += 1
                    log(
                        f"[{slice_obj['id']}:{stage_name}] Transient cold-start rc=3 ({w_elapsed:.1f}s); "
                        f"auto-retrying ({cold_rc3_retries}/{max_cold_rc3_retries}) after 5s backoff (R-36)...",
                        "WARN",
                    )
                    if not dry_run:
                        time.sleep(5)
                    continue
                break

            # Enforce Worker filesystem boundary: fail-closed if harness, gates, prompts, or locked TCKs were modified
            if not dry_run and protected_before:
                tamper_violations = verify_protected_files_unchanged(protected_before)
                if tamper_violations:
                    err_msg = (
                        "WORKER_PROTECTED_FILE_TAMPER: Worker modified protected harness/gate/locked-TCK file(s): "
                        + ", ".join(tamper_violations)
                    )
                    log(f"[{slice_obj['id']}:{stage_name}] {err_msg}", "ERROR")
                    record_round_feedback(
                        slice_obj["id"], stage_name, attempt, "tamper_violation", model, "PROTECTED_FILE", err_msg, dry_run=dry_run
                    )
                    return "failed", None, err_msg

            if w_meta.get("all_slots_exhausted"):
                return "awaiting_quota", None, worker_out

            if rc == 124:
                worker_timed_out = True
                msg = (
                    f"Worker hit hard timeout (rc=124) after {w_elapsed:.1f}s on Attempt {attempt}/{max_retries}. "
                    + (
                        "Skipping heavy deterministic gate on partial work and resuming directly in next attempt."
                        if attempt < max_retries
                        else "Exhausted retries on timeout — skipping heavy gate & reviewer on partial work (inspect working tree and resume with --start-at-gate if edits are complete)."
                    )
                )
                log(f"[{slice_obj['id']}:{stage_name}] {msg}", "WARN" if attempt < max_retries else "ERROR")
                if not dry_run:
                    existing_fb = FEEDBACK_FILE.read_text(encoding="utf-8").strip() if FEEDBACK_FILE.exists() else ""
                    combined_fb = f"# WORKER TIMEOUT (rc=124, Attempt {attempt})\n{msg}\n\n---\n{existing_fb}" if existing_fb else f"# WORKER TIMEOUT (rc=124, Attempt {attempt})\n{msg}\n"
                    atomic_write_text(FEEDBACK_FILE, combined_fb)
                record_round_feedback(
                    slice_obj["id"], stage_name, attempt, "worker_timeout", model, "rc=124", msg, dry_run=dry_run
                )
                if attempt < max_retries:
                    continue
                return "failed", None, msg
            elif rc != 0:
                msg = f"Worker process exited with code {rc} (model={model}):\n{worker_out[-4000:]}"
                if not dry_run:
                    existing_fb = FEEDBACK_FILE.read_text(encoding="utf-8").strip() if FEEDBACK_FILE.exists() else ""
                    combined_fb = f"{msg}\n\n---\n{existing_fb}" if existing_fb else msg
                    atomic_write_text(FEEDBACK_FILE, combined_fb)
                record_round_feedback(
                    slice_obj["id"], stage_name, attempt, "worker_error", model, f"rc={rc}", msg, dry_run=dry_run
                )
                log(f"[{slice_obj['id']}:{stage_name}] Worker failed (rc={rc}), retrying...", "WARN")
                continue

        # 1. Deterministic Hard Gates (Single-Source Delegation)
        gate_failed = False
        gate_summaries: list[str] = list(pre_gate_passed_summaries) if skip_gate_run and pre_gate_passed_summaries else []
        if not skip_gate_run:
            for g in gates:
                _, gate_start_label, _ = expand_gate_template(g, slice_obj, stage_name)
                append_audit(
                    {
                        "slice_id": slice_obj["id"],
                        "profile": profile_name,
                        "stage": stage_name,
                        "phase": "gate",
                        "attempt": attempt,
                        "event": "start",
                        "run_id": stage_run_id,
                        "gate": gate_start_label,
                    },
                    dry_run=dry_run,
                )
                ok, g_out, g_elapsed, rendered_gate, g_summary = run_gate(
                    g,
                    slice_obj,
                    stage_name,
                    gate_timeout,
                    dry_run,
                    profile_name=profile_name,
                    phase="gate",
                    attempt=attempt,
                    run_id=stage_run_id,
                )
                append_audit(
                    {
                        "slice_id": slice_obj["id"],
                        "profile": profile_name,
                        "stage": stage_name,
                        "phase": "gate",
                        "attempt": attempt,
                        "event": "done",
                        "gate": rendered_gate,
                        "ok": ok,
                        "elapsed_sec": round(g_elapsed, 2),
                        **g_summary,
                    },
                    dry_run=dry_run,
                )
                if not ok:
                    log(f"[{slice_obj['id']}:{stage_name}] Gate FAILED: {rendered_gate} ({g_elapsed:.1f}s)", "WARN")
                    fb_body = f"# GATE FAILED: `{rendered_gate}`\n\n```\n{g_out[-24000:]}\n```\n"
                    if not dry_run:
                        atomic_write_text(FEEDBACK_FILE, fb_body)
                    record_round_feedback(
                        slice_obj["id"], stage_name, attempt, "gate_fail", model, rendered_gate, g_out, dry_run=dry_run
                    )
                    gate_failed = True
                    break
                log(f"[{slice_obj['id']}:{stage_name}] Gate PASSED: {rendered_gate} ({g_elapsed:.1f}s)", "OK")
                gate_summaries.append(f"- `{rendered_gate}`: PASS ({g_elapsed:.1f}s)")

        if gate_failed:
            continue

        # 2. Adversarial Reviewer (ALWAYS Fresh Read-Only Context + Lean Cross-Repo Diff)
        extra_repos = [
            e["path"] if isinstance(e, dict) else e
            for e in config.get("git", {}).get("extra_diff_repos", [])
        ]
        log(
            f"[{slice_obj['id']}:{stage_name}] All gates green. Launching Fresh Adversarial Reviewer "
            f"({reviewer_model}, review_base={review_base}, extra_diff_repos={extra_repos})...",
            "INFO",
        )
        diff_text = (
            f"(dry-run lean cross-repo diff: sub-repo vs {review_base} + {extra_repos})"
            if dry_run
            else collect_cross_repo_diff(config, base_ref=review_base)
        )
        reviewer_extras: list[tuple[str, str]] = [
            ("Slice Packet", slice_packet_text),
            ("Deterministic Gates Passed", "\n".join(gate_summaries)),
            ("Lean Cross-Repo Diff & Untracked Manifest", diff_text),
        ]
        if worker_timed_out:
            reviewer_extras.insert(
                1,
                (
                    "Worker Execution Notice [WORKER_TIMED_OUT_RC124]",
                    "WARNING: The Worker process hit the hard timeout (rc=124) before exiting cleanly. "
                    "Deterministic gates passed on disk, but inspect carefully for half-finished edits, "
                    "abandoned refactors, or missing edge-case coverage.",
                ),
            )
        append_audit(
            {
                "slice_id": slice_obj["id"],
                "profile": profile_name,
                "stage": stage_name,
                "phase": "reviewer",
                "attempt": attempt,
                "event": "start",
                "run_id": stage_run_id,
                "model": reviewer_model,
            },
            dry_run=dry_run,
        )
        r_rc, review_out, r_elapsed, r_meta = run_agent(
            config=config,
            model=reviewer_model,
            role_prompt_path=reviewer_prompt,
            context_files=guardrail_contexts,
            extra_sections=reviewer_extras,
            log_tag=f"{slice_obj['id']}_{stage_name}_reviewer_a{attempt}",
            is_reviewer=True,
            resume_conversation_id=None,
            dry_run=dry_run,
        )
        if r_meta.get("all_slots_exhausted"):
            return "awaiting_quota", None, review_out

        approved, verdict_label = parse_verdict(review_out) if r_rc == 0 else (False, f"REVIEWER_RC_{r_rc}")
        findings_info = parse_reviewer_findings(review_out, verdict_label)
        r_audit: dict[str, Any] = {
            "slice_id": slice_obj["id"],
            "profile": profile_name,
            "stage": stage_name,
            "phase": "reviewer",
            "attempt": attempt,
            "event": "done",
            "run_id": stage_run_id,
            "model": reviewer_model,
            "conversation_id": r_meta.get("conversation_id"),
            "rc": r_rc,
            "verdict": verdict_label,
            "findings_count": findings_info["findings_count"],
            "elapsed_sec": round(r_elapsed, 2),
            "snapshot_hashes": snapshot_hashes,
        }
        if findings_info["findings_by_origin"] is not None:
            r_audit["findings_by_origin"] = findings_info["findings_by_origin"]
        if findings_info["findings_by_severity"] is not None:
            r_audit["findings_by_severity"] = findings_info["findings_by_severity"]
        if r_meta.get("usage"):
            r_audit["usage"] = r_meta["usage"]
            r_audit["usage_is_delta"] = True
        if r_meta.get("auth_slot"):
            r_audit["auth_slot"] = r_meta["auth_slot"]
            r_audit["auth_fingerprint"] = r_meta.get("auth_fingerprint")
        append_audit(r_audit, dry_run=dry_run)

        if approved:
            log(f"[{slice_obj['id']}:{stage_name}] Reviewer APPROVED ({r_elapsed:.1f}s).", "OK")
            sha: Optional[str] = None
            if config["git"].get("auto_commit", True) and not no_git_commit and (dry_run or is_git_repo()):
                prefix = config["git"].get("commit_prefix", "pipeline")
                msg = f"{prefix}({slice_obj['id']}/{stage_name}): verified"
                sha = git_commit_checkpoint(msg, dry_run=dry_run)
                if sha is None:
                    return "failed", None, f"git commit failed at {stage_name}"
            if not dry_run:
                atomic_write_text(FEEDBACK_FILE, "")
            return "ok", sha, None

        log(f"[{slice_obj['id']}:{stage_name}] Reviewer REJECTED ({verdict_label}). Recording & feeding back...", "WARN")
        fb_body = f"# ADVERSARIAL REVIEWER REJECTED ({verdict_label})\n\n{review_out[-40000:]}\n"
        if not dry_run:
            atomic_write_text(FEEDBACK_FILE, fb_body)
        record_round_feedback(
            slice_obj["id"], stage_name, attempt, "reviewer_reject", reviewer_model, verdict_label, review_out, dry_run=dry_run
        )

    reason = f"Circuit breaker tripped at stage '{stage_name}' after {max_retries} attempts. See {FEEDBACK_FILE}"
    log(f"[{slice_obj['id']}:{stage_name}] {reason}", "ERROR")
    return "failed", None, reason


def run_ring5_retrospective(
    slice_obj: dict[str, Any],
    profile_name: str,
    config: dict[str, Any],
    slice_packet_text: str,
    dry_run: bool,
) -> tuple[bool, Optional[pathlib.Path], int, Optional[str]]:
    """End-of-round Ring 5 cross-stage attribution & harness hardening proposal."""
    retro_cfg = config.get("ring5_retrospective", {})
    if not retro_cfg.get("enabled", True):
        return True, None, 0, None

    feedback_items = load_round_feedback(slice_obj["id"])
    trigger = retro_cfg.get("trigger", "always")
    if trigger == "on_feedback" and not feedback_items:
        log(f"[{slice_obj['id']}:ring5_retro] 0 accumulated feedback items and trigger=on_feedback; skipping.", "INFO")
        return True, None, 0, None

    model = retro_cfg.get("model", "gemini-4-carbon-high")
    prompt_file = pathlib.Path(retro_cfg["prompt_file"])
    guardrail_paths = resolve_guardrail_paths(retro_cfg)
    guardrail_contexts = [(f"Single-Source Guardrail ({p})", p) for p in guardrail_paths]

    audit_items = load_slice_audit(slice_obj["id"])
    evolution_targets = "\n".join(f"- `{t}`" for t in retro_cfg.get("evolution_targets", []))
    base_sha = slice_obj.get("slice_start_sha") or "HEAD"
    diff_text = (
        f"(dry-run full-slice diff from {base_sha}..HEAD + extra_diff_repos)"
        if dry_run
        else collect_cross_repo_diff(config, base_ref=base_sha)
    )

    def _compact_feedback_items(items: list[dict[str, Any]], per_item_excerpt_cap: int = 12000) -> list[dict[str, Any]]:
        compacted: list[dict[str, Any]] = []
        for item in items[-20:]:
            entry = dict(item)
            excerpt = entry.get("excerpt")
            if isinstance(excerpt, str):
                # R-37 / R-41: Jump directly to Findings section (stripping verbose coverage tables & attack matrix)
                if entry.get("source") == "reviewer_reject" and len(excerpt) > per_item_excerpt_cap:
                    findings_match = re.search(r"(?m)^#{2,3}\s+(?:3\.\s+)?Findings\b", excerpt)
                    if findings_match:
                        excerpt = excerpt[findings_match.start() :]
                    else:
                        kept_lines = [ln for ln in excerpt.splitlines() if not ln.lstrip().startswith("|")]
                        excerpt = "\n".join(kept_lines)
                if len(excerpt) > per_item_excerpt_cap:
                    excerpt = (
                        excerpt[: per_item_excerpt_cap // 2]
                        + f"\n... [EXCERPT TRUNCATED: {len(excerpt)} chars -> {per_item_excerpt_cap}] ...\n"
                        + excerpt[-(per_item_excerpt_cap // 2) :]
                    )
                entry["excerpt"] = excerpt
            compacted.append(entry)
        return compacted

    compact_fb = _compact_feedback_items(feedback_items)
    feedback_json = json.dumps(compact_fb, indent=2, ensure_ascii=False)
    if len(feedback_json) > 48_000:
        compact_fb = _compact_feedback_items(feedback_items, per_item_excerpt_cap=3000)
        feedback_json = json.dumps(compact_fb, indent=2, ensure_ascii=False)
    feedback_markdown = (
        feedback_json
        if feedback_items
        else "(0 gate/reviewer failures recorded during this 3-stage round; focus on latent risks, assertion strength, and workflow/tooling efficiency.)"
    )
    audit_json = json.dumps(audit_items[-60:], indent=2, ensure_ascii=False)
    if len(audit_json) > 20_000:
        audit_json = audit_json[-20_000:] + "\n... [TRUNCATED TO 20000 CHARS]"
    audit_markdown = (
        audit_json
        if audit_items
        else "(no audit records yet / dry-run)"
    )

    existing_improvements = validate_improvements_file()
    improvements_context = (
        json.dumps(existing_improvements[-15:], indent=2, ensure_ascii=False)
        if existing_improvements
        else "[]"
    )
    log(
        f"[{slice_obj['id']}:ring5_retro] Running End-of-Round Ring 5 Attribution & Tooling Evolution "
        f"({model}, accumulated_feedback={len(feedback_items)})...",
        "STAGE",
    )
    retro_run_id = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ") + f"_{os.getpid()}"
    append_audit(
        {
            "slice_id": slice_obj["id"],
            "profile": profile_name,
            "stage": "ring5_retro",
            "phase": "retrospective",
            "attempt": 1,
            "event": "start",
            "run_id": retro_run_id,
            "model": model,
        },
        dry_run=dry_run,
    )
    rc, retro_out, elapsed, retro_meta = run_agent(
        config=config,
        model=model,
        role_prompt_path=prompt_file,
        context_files=guardrail_contexts,
        extra_sections=[
            ("Slice Packet", slice_packet_text),
            ("Accumulated 3-Stage Round Feedback Ledger", f"```json\n{feedback_markdown}\n```"),
            ("Slice Audit Telemetry", f"```json\n{audit_markdown}\n```"),
            ("Existing Dashboard Improvements Timeline (`tools/dashboard/improvements.json`)", f"```json\n{improvements_context}\n```"),
            ("Authorized Harness / Tooling / Skill Hardening Targets", evolution_targets),
            (f"Full Slice Cross-Repo Diff (from `{base_sha}`)", diff_text),
        ],
        log_tag=f"{slice_obj['id']}_ring5_retro",
        is_reviewer=True,
        dry_run=dry_run,
    )
    retro_audit: dict[str, Any] = {
        "slice_id": slice_obj["id"],
        "profile": profile_name,
        "stage": "ring5_retro",
        "phase": "retrospective",
        "attempt": 1,
        "event": "done",
        "run_id": retro_run_id,
        "model": model,
        "conversation_id": retro_meta.get("conversation_id"),
        "rc": rc,
        "feedback_count": len(feedback_items),
        "elapsed_sec": round(elapsed, 2),
    }
    if retro_meta.get("usage"):
        retro_audit["usage"] = retro_meta["usage"]
        retro_audit["usage_is_delta"] = True
    if retro_meta.get("auth_slot"):
        retro_audit["auth_slot"] = retro_meta["auth_slot"]
        retro_audit["auth_fingerprint"] = retro_meta.get("auth_fingerprint")
    append_audit(retro_audit, dry_run=dry_run)
    if rc != 0:
        return False, None, len(feedback_items), f"Ring 5 retrospective failed (rc={rc}): {retro_out[-1000:]}"

    safe_id = re.sub(r"[^A-Za-z0-9_.-]+", "_", slice_obj["id"])
    report_path = RETRO_DIR / f"{safe_id}_ring5_attribution.md"
    if dry_run:
        log(f"[DRY-RUN] Would write Ring 5 Attribution & Hardening Proposal to {report_path}", "OK")
    else:
        header = (
            f"# Ring 5 Round Attribution & Harness Hardening Proposal — {slice_obj['id']}\n\n"
            f"- **Generated At**: {dt.datetime.now(dt.timezone.utc).isoformat()}\n"
            f"- **Profile**: `{profile_name}`\n"
            f"- **Slice Base SHA**: `{base_sha}`\n"
            f"- **Accumulated Cross-Stage Feedback Count**: {len(feedback_items)}\n"
            f"- **Status**: Awaiting Human Discussion & Tooling/Gate/Skill Sign-Off\n\n---\n\n"
        )
        full_report = header + retro_out.strip() + "\n"
        if report_path.exists():
            ts_arch = dt.datetime.now().strftime("%Y%m%d_%H%M%S")
            archive_path = RETRO_DIR / f"{safe_id}_ring5_attribution_{ts_arch}.md"
            shutil.copy2(report_path, archive_path)
        atomic_write_text(report_path, full_report)
        log(f"[{slice_obj['id']}:ring5_retro] Proposal saved to {report_path} ({elapsed:.1f}s).", "OK")

    try:
        new_improvements = extract_retro_improvements(retro_out)
        for entry in new_improvements:
            entry.setdefault("after", slice_obj["id"])
        added = append_improvements_entries(new_improvements, dry_run=dry_run)
        if added > 0:
            if dry_run:
                log(f"[DRY-RUN] Would append {added} improvement entry(ies) to {IMPROVEMENTS_FILE}", "OK")
            else:
                log(f"[{slice_obj['id']}:ring5_retro] Appended {added} improvement entry(ies) to {IMPROVEMENTS_FILE}.", "OK")
    except (ValueError, json.JSONDecodeError) as exc:
        return False, report_path, len(feedback_items), f"Ring 5 improvements.json validation/append failed (fail-closed): {exc}"

    return True, report_path, len(feedback_items), None


# =============================================================================
# CLI Commands
# =============================================================================

def cmd_init(_args: argparse.Namespace) -> None:
    (PIPELINE_DIR / "prompts").mkdir(parents=True, exist_ok=True)
    ROUND_FEEDBACK_DIR.mkdir(parents=True, exist_ok=True)
    RETRO_DIR.mkdir(parents=True, exist_ok=True)
    RUNTIME_DIR.mkdir(parents=True, exist_ok=True)
    LOGS_DIR.mkdir(parents=True, exist_ok=True)

    if not CONFIG_FILE.exists():
        atomic_write_json(CONFIG_FILE, DEFAULT_CONFIG)
        log(f"Created {CONFIG_FILE}", "OK")
    else:
        log(f"Kept existing {CONFIG_FILE}", "INFO")

    if not SLICES_FILE.exists():
        atomic_write_json(SLICES_FILE, SAMPLE_SLICES)
        log(f"Created sample {SLICES_FILE}", "OK")
    else:
        log(f"Kept existing {SLICES_FILE}", "INFO")

    log(
        "Initialization complete. Guardrails are referenced directly from AGENTS.md and "
        "monarch_guardrails_catalog.md (zero duplicate copy).",
        "OK",
    )


def cmd_slice(args: argparse.Namespace) -> None:
    config = load_config()
    spec_path = pathlib.Path(args.spec)
    if not spec_path.exists():
        log(f"Spec file not found: {spec_path}", "ERROR")
        sys.exit(2)

    slicer_cfg = config["slicer"]
    model = slicer_cfg["model"]
    prompt_file = pathlib.Path(slicer_cfg["prompt_file"])
    guardrail_paths = resolve_guardrail_paths(slicer_cfg)

    with acquire_pipeline_lock(enabled=not args.dry_run):
        log(f"Launching Slicer ({model}) on {spec_path} (focus: {args.focus})...", "STAGE")
        rc, out, elapsed, _ = run_agent(
            config=config,
            model=model,
            role_prompt_path=prompt_file,
            context_files=[("Baseline / Execution Plan", spec_path)]
            + [(f"Single-Source Guardrail ({p})", p) for p in guardrail_paths],
            extra_sections=[("Target Wave / Focus", args.focus)],
            log_tag="slicer",
            is_reviewer=True,
            dry_run=args.dry_run,
        )
        if args.dry_run:
            return
        if rc != 0:
            log(f"Slicer failed (rc={rc}):\n{out[-2000:]}", "ERROR")
            sys.exit(1)

        m = re.search(r"```json\s*(\[.*\])\s*```", out, re.DOTALL)
        raw_json = m.group(1) if m else out.strip()
        try:
            if not m:
                start_idx = raw_json.find("[")
                if start_idx >= 0:
                    parsed, _ = json.JSONDecoder().raw_decode(raw_json, start_idx)
                else:
                    parsed = json.loads(raw_json)
            else:
                parsed = json.loads(raw_json)
            if not isinstance(parsed, list):
                raise ValueError("Expected a JSON array of slices")
            for s in parsed:
                if not isinstance(s, dict):
                    raise ValueError("Each slice entry must be a JSON object")
                s.setdefault("profile", config.get("default_profile", "scala-persistence"))
                s.setdefault("status", "pending")
                s.setdefault("depends_on", [])
                s.setdefault("slice_spec", "")
                s.setdefault("tier2_extra_args", "")
                s.setdefault("slice_start_sha", None)
                s.setdefault("completed_stages", [])
                s.setdefault("approved_gates", [])
                s.setdefault("pending_human_gate", None)
                s.setdefault("retro_report", None)
                s.setdefault("round_feedback_count", 0)
                s.setdefault("last_commit", None)
                s.setdefault("blocked_reason", None)
                s.setdefault("human_signoff_log", [])
            validate_slices_schema(parsed)
        except Exception as e:
            raw_out_path = RUNTIME_DIR / "slicer_raw_output.txt"
            atomic_write_text(raw_out_path, out)
            log(f"Failed to parse/validate Slicer JSON ({e}). Raw output saved to {raw_out_path}", "ERROR")
            sys.exit(1)

        if SLICES_FILE.exists():
            ts = dt.datetime.now().strftime("%Y%m%d_%H%M%S")
            backup_path = RUNTIME_DIR / f"slices.json.bak.{ts}"
            atomic_write_text(backup_path, SLICES_FILE.read_text(encoding="utf-8"))
            log(f"Backed up existing slices.json to {backup_path}", "INFO")

        atomic_write_json(SLICES_FILE, parsed)
        log(f"Generated {len(parsed)} slices in {SLICES_FILE} ({elapsed:.1f}s).", "OK")
        log("HUMAN GATE: Review & approve .pipeline/slices.json before running `run`.", "GATE")


def cmd_key_status(args: argparse.Namespace) -> None:
    config = load_config()
    if args.reset_cooldown:
        if KEY_POOL_STATE_FILE.exists():
            KEY_POOL_STATE_FILE.unlink()
        log("Cleared all auth slot cooldown states.", "OK")

    slots, extra_env, disk_mode = load_auth_pool(config)
    pool_state = load_key_pool_state()
    now_ts = time.time()

    print(f"\nAuth Failover Pool Status (disk_mode={disk_mode}, base_url_set={'GOOGLE_GEMINI_BASE_URL' in extra_env})")
    print(f"{'SLOT':<12} {'KIND':<10} {'FP':<10} {'ACTIVE':<8} {'STATE':<28} {'SOURCE'}")
    print("-" * 96)
    for sl in slots:
        state_key = sl["fingerprint"] if sl["kind"] == "tenant" else "personal"
        st = pool_state.get(state_key, {})
        cooldown_until = float(st.get("cooldown_until", 0) or 0)
        if not sl.get("eligible", True):
            state_str = "SKIPPED (gateway disk mode)"
        elif cooldown_until > now_ts:
            rem = int(cooldown_until - now_ts)
            until_str = dt.datetime.fromtimestamp(cooldown_until).strftime("%H:%M:%S")
            state_str = f"COOLDOWN ({rem}s -> {until_str})"
        else:
            state_str = "READY"
        active_str = "yes" if sl.get("active_in_source") else "no"
        print(f"{sl['slot_id']:<12} {sl['kind']:<10} {sl['fingerprint']:<10} {active_str:<8} {state_str:<28} {sl['source']}")
        if sl.get("ineligible_reason"):
            print(f"             └─ {sl['ineligible_reason']}")
        elif cooldown_until > now_ts and st.get("last_error"):
            print(f"             └─ last_error: {redact_secrets(str(st['last_error']))[:120]}")
    print()


def _swap_config_pair(active_path: pathlib.Path, target_suffix: str, backup_suffix: str) -> None:
    src_target = active_path.parent / f"{active_path.name}.{target_suffix}"
    dst_backup = active_path.parent / f"{active_path.name}.{backup_suffix}"
    if not src_target.exists():
        raise FileNotFoundError(f"Missing target profile file: {src_target}")
    if dst_backup.exists():
        raise FileExistsError(f"Backup file already exists (refusing to overwrite): {dst_backup}")
    if active_path.exists():
        os.replace(active_path, dst_backup)
    os.replace(src_target, active_path)


def cmd_auth_mode(args: argparse.Namespace) -> None:
    mode, info = detect_gemini_config_mode()
    action = args.mode
    if action == "status":
        print(f"\nGemini CLI Disk Auth Mode: {mode}")
        print(f"  ~/.gemini/config/config.json:             exists={info['config_exists']} gateway.enabled={info['gateway_enabled']}")
        print(f"    backups: .personal={info['config_personal_backup']} .gateway={info['config_gateway_backup']}")
        print(f"  ~/.gemini/antigravity-cli/settings.json:  exists={info['settings_exists']} modelProvider={info['settings_model_provider']!r}")
        print(f"    backups: .personal={info['settings_personal_backup']} .gateway={info['settings_gateway_backup']}")
        print()
        return

    if action == mode:
        log(f"Already in '{mode}' disk mode; no files changed.", "OK")
        return

    if action == "personal":
        target_suffix, backup_suffix = "personal", "gateway"
    else:
        target_suffix, backup_suffix = "gateway", "personal"

    # Pre-validate BOTH pairs before touching either file (all-or-nothing)
    for active_path in (GEMINI_CONFIG_FILE, GEMINI_SETTINGS_FILE):
        src_target = active_path.parent / f"{active_path.name}.{target_suffix}"
        dst_backup = active_path.parent / f"{active_path.name}.{backup_suffix}"
        if not src_target.exists():
            log(f"Cannot switch to '{action}': missing {src_target}", "ERROR")
            sys.exit(2)
        if dst_backup.exists():
            log(f"Cannot switch to '{action}': backup {dst_backup} already exists (clean up manually first).", "ERROR")
            sys.exit(2)

    _swap_config_pair(GEMINI_CONFIG_FILE, target_suffix, backup_suffix)
    try:
        _swap_config_pair(GEMINI_SETTINGS_FILE, target_suffix, backup_suffix)
    except Exception as exc:
        log(f"settings.json swap failed ({exc}); rolling back config.json swap.", "ERROR")
        try:
            _swap_config_pair(GEMINI_CONFIG_FILE, backup_suffix, target_suffix)
        except Exception as rb_exc:
            log(f"CRITICAL: config.json rollback also failed ({rb_exc}); inspect ~/.gemini/config/ manually.", "ERROR")
        sys.exit(2)
    new_mode, _ = detect_gemini_config_mode()
    log(
        f"Switched Gemini CLI disk auth mode: {mode} -> {new_mode} "
        f"(swapped config.json & settings.json; backups saved as .{backup_suffix}).",
        "OK",
    )


def cmd_status(_args: argparse.Namespace) -> None:
    slices = load_slices()
    print(f"\n{'ID':<10} {'PROFILE':<18} {'STATUS':<21} {'BASE':<9} {'STAGES':<20} {'COMMIT':<9} TITLE")
    print("-" * 116)
    for s in slices:
        prof = s.get("profile") or "default"
        stages = ",".join(s.get("completed_stages", [])) or "-"
        base = s.get("slice_start_sha") or "-"
        sha = s.get("last_commit") or "-"
        print(f"{s['id']:<10} {prof:<18} {s['status']:<21} {base:<9} {stages:<20} {sha:<9} {s['title']}")
        if s.get("pending_human_gate"):
            print(f"           └─ HUMAN GATE PENDING: {s['pending_human_gate']} (approve via: python3 monarch_pipeline.py approve {s['id']})")
        if s.get("retro_report"):
            print(f"           └─ RING 5 RETRO REPORT: {s['retro_report']} (round_feedback={s.get('round_feedback_count', 0)})")
        if s.get("blocked_reason"):
            print(f"           └─ BLOCKED: {s['blocked_reason']}")
    print()


def cmd_validate_ears(args: argparse.Namespace) -> None:
    slices = load_slices()
    tck_map = scan_locked_tck_headers()
    all_errors: list[str] = []
    checked_slices: list[str] = []

    target_slices = [s for s in slices if not args.slice_id or s["id"] == args.slice_id]
    if args.slice_id and not target_slices:
        log(f"Slice ID '{args.slice_id}' not found in {SLICES_FILE}.", "ERROR")
        sys.exit(2)

    for s in target_slices:
        errs = validate_slice_ears_files(s, tck_map=tck_map, require_tck_match=True)
        all_errors.extend(errs)
        if not errs:
            checked_slices.append(f"{s['id']}({len(s.get('ears_files', []))})")

    part_summaries: list[str] = []
    if not args.slice_id:
        part_errs, part_summaries = validate_wave_ears_partition(slices)
        all_errors.extend(part_errs)

    if all_errors:
        log(f"FAIL [validate-ears]: {len(all_errors)} violation(s) found:", "ERROR")
        for err in all_errors:
            print(f"  - {err}", file=sys.stderr)
        sys.exit(1)

    log(f"PASS [validate-ears]: per-slice EARS + R-16 HEAD + TCK sourceSha256 verified for {', '.join(checked_slices)}", "OK")
    for summary in part_summaries:
        log(f"PASS [wave-partition]: {summary}", "OK")


def cmd_approve(args: argparse.Namespace) -> None:
    with acquire_pipeline_lock(enabled=True):
        slices = load_slices()
        target: Optional[dict[str, Any]] = None
        for s in slices:
            if s["id"] == args.slice_id:
                target = s
                break
        if target is None:
            log(f"Slice '{args.slice_id}' not found.", "ERROR")
            sys.exit(2)

        gate = target.get("pending_human_gate")
        if target["status"] not in ("awaiting_human_gate", "awaiting_ring5_review") or not gate:
            log(
                f"Slice '{args.slice_id}' is not paused at a human gate (status={target['status']}, pending_human_gate={gate}).",
                "ERROR",
            )
            sys.exit(2)

        approved = list(target.get("approved_gates", []))
        if gate not in approved:
            approved.append(gate)
        target["approved_gates"] = approved
        target["pending_human_gate"] = None
        target.setdefault("human_signoff_log", []).append(
            {
                "ts": dt.datetime.now(dt.timezone.utc).isoformat(),
                "gate": gate,
                "note": args.note or "Approved by human operator",
            }
        )

        slice_stages = list(target.get("stages") or STAGES_ORDER)
        completed = list(target.get("completed_stages", []))
        remaining_stages = [st for st in slice_stages if st not in completed]

        if gate == "ring5_retro" or (not remaining_stages and "harden" not in slice_stages):
            target["status"] = "done"
            next_hint = "Slice marked DONE. Run `python3 monarch_pipeline.py run` to continue to downstream slices."
        else:
            target["status"] = "pending"
            next_hint = f"Stage '{gate}' human gate approved. Run `python3 monarch_pipeline.py run --slice-id {args.slice_id}` to proceed."

        save_slice_merged(target)
        append_audit(
            {
                "slice_id": args.slice_id,
                "stage": gate,
                "phase": "human_approve",
                "event": "done",
                "note": args.note or "",
                "new_status": target["status"],
            },
            dry_run=False,
        )
        log(f"Approved gate '{gate}' for slice '{args.slice_id}'. {next_hint}", "OK")


def cmd_unblock(args: argparse.Namespace) -> None:
    with acquire_pipeline_lock(enabled=True):
        slices = load_slices()
        target: Optional[dict[str, Any]] = None
        for s in slices:
            if s["id"] == args.slice_id:
                target = s
                break
        if target is None:
            log(f"Slice '{args.slice_id}' not found.", "ERROR")
            sys.exit(2)
        if target.get("status") == "done" and not getattr(args, "force", False):
            log(
                f"Refusing to unblock DONE slice '{args.slice_id}' without --force "
                "(protects completed slices from accidental reset).",
                "ERROR",
            )
            sys.exit(2)
        target["status"] = "pending"
        target["blocked_reason"] = None
        target["pending_human_gate"] = None
        if args.reset_stages:
            target["completed_stages"] = []
            target["approved_gates"] = []
            target["last_commit"] = None
            target["retro_report"] = None
            target["round_feedback_count"] = 0
        if args.reset_base_sha:
            target["slice_start_sha"] = None
        if args.reset_sessions:
            target["worker_sessions"] = {}
            target["worker_session_usage"] = {}
        save_slice_merged(target)
        log(f"Unblocked slice '{args.slice_id}' (status -> pending).", "OK")


def cmd_retro(args: argparse.Namespace) -> None:
    with acquire_pipeline_lock(enabled=not args.dry_run):
        config = load_config()
        slices = load_slices()
        target = next((s for s in slices if s["id"] == args.slice_id), None)
        if target is None:
            log(f"Slice '{args.slice_id}' not found.", "ERROR")
            sys.exit(2)
        profile_name, _ = resolve_profile(config, target, args.profile)
        packet = render_slice_packet(target, profile_name, dry_run=args.dry_run)
        ok, report_path, fb_count, err = run_ring5_retrospective(
            target, profile_name, config, packet, dry_run=args.dry_run
        )
        if not ok:
            log(f"Retrospective failed: {err}", "ERROR")
            sys.exit(1)
        if not args.dry_run and report_path is not None:
            target["retro_report"] = str(report_path)
            target["round_feedback_count"] = fb_count
            save_slice_merged(target)


def cmd_run(args: argparse.Namespace) -> None:
    with acquire_pipeline_lock(enabled=not args.dry_run):
        _cmd_run_locked(args)


def _cmd_run_locked(args: argparse.Namespace) -> None:
    config = load_config()
    slices = load_slices()
    working_slices = copy.deepcopy(slices) if args.dry_run else slices

    if args.simulate_approvals and not args.dry_run:
        log("--simulate-approvals is ONLY permitted together with --dry-run.", "ERROR")
        sys.exit(2)

    if not args.dry_run and config["git"].get("require_clean_worktree", True):
        if args.start_at_gate or args.seed_feedback:
            log(
                "Handoff/Seed-Feedback mode: allowing existing uncommitted changes in working tree.",
                "INFO",
            )
        elif is_git_repo() and not git_is_clean():
            log("Git working tree is dirty in current sub-repo. Commit or stash changes before running pipeline.", "ERROR")
            sys.exit(2)

    done_ids = {s["id"] for s in working_slices if s["status"] == "done"}

    for s in working_slices:
        if args.slice_id and s["id"] != args.slice_id:
            continue
        if s["status"] == "done":
            continue
        if s["status"] in ("awaiting_human_gate", "awaiting_ring5_review"):
            gate = s.get("pending_human_gate")
            log(
                f"Slice {s['id']} is PAUSED at human gate '{gate}' (status={s['status']}). "
                f"Review & run `python3 monarch_pipeline.py approve {s['id']}` before resuming.",
                "GATE",
            )
            sys.exit(0)
        if s["status"] == "blocked":
            log(f"Slice {s['id']} is BLOCKED ({s.get('blocked_reason')}). Fix & run `unblock {s['id']}`.", "ERROR")
            sys.exit(1)
        if s["status"] == "awaiting_quota":
            log(f"Resuming slice {s['id']} from awaiting_quota...", "INFO")

        def persist_slices(current_slice: dict[str, Any] = s) -> None:
            if not args.dry_run:
                save_slice_merged(current_slice)

        missing_deps = set(s.get("depends_on", [])) - done_ids
        if missing_deps:
            log(f"Skipping {s['id']}: waiting on {sorted(missing_deps)}", "INFO")
            continue

        profile_name, profile_cfg = resolve_profile(config, s, args.profile)

        # Fail-closed EARS ledger + R-16 + TCK sourceSha256 preflight check before starting slice
        slice_stages_preview: list[str] = list(s.get("stages") or STAGES_ORDER)
        completed_preview: list[str] = list(s.get("completed_stages", []))
        is_fresh_specify_only = (
            slice_stages_preview == ["specify"]
            and "specify" not in completed_preview
            and not (s.get("ears_files") or [])
        )
        try:
            validate_improvements_file()
        except ValueError as exc:
            log(f"Pre-start improvements.json validation FAILED (fail-closed): {exc}", "ERROR")
            sys.exit(2)

        if not is_fresh_specify_only:
            ears_errs = validate_slice_ears_files(s, require_tck_match=True)
            if ears_errs:
                log(f"[{s['id']}] Pre-start EARS ledger validation FAILED (fail-closed):", "ERROR")
                for err_line in ears_errs:
                    log(f"  - {err_line}", "ERROR")
                sys.exit(2)
            log(
                f"[{s['id']}] EARS ledger verified: {len(s.get('ears_files', []))} file(s) exist, "
                "committed in HEAD (R-16), and match locked TCK sourceSha256.",
                "OK",
            )

        # Auto-record slice_start_sha once at slice start (preserved across resumes)
        if not s.get("slice_start_sha"):
            detected_sha = git_head_short_sha()
            if detected_sha:
                s["slice_start_sha"] = detected_sha
                log(
                    f"[{s['id']}] Recorded slice_start_sha={detected_sha} "
                    f"({'in-memory dry-run' if args.dry_run else 'persisted to slices.json'})",
                    "INFO",
                )
            elif args.dry_run:
                s["slice_start_sha"] = "dry-run-base-sha"
                log(
                    f"[{s['id']}] [DRY-RUN] git HEAD unavailable in current environment; "
                    "using placeholder slice_start_sha=dry-run-base-sha",
                    "INFO",
                )
            else:
                log(
                    f"[{s['id']}] Cannot resolve git HEAD for slice_start_sha. Ensure you run inside a git repo.",
                    "ERROR",
                )
                sys.exit(2)

        log(
            f"================ Starting Slice {s['id']} (profile={profile_name}, base={s['slice_start_sha']}): "
            f"{s['title']} ================",
            "STAGE",
        )
        s["status"] = "in_progress"
        s["blocked_reason"] = None
        persist_slices()
        slice_packet_text = render_slice_packet(s, profile_name, dry_run=args.dry_run)

        completed: list[str] = list(s.get("completed_stages", []))
        approved_gates: list[str] = list(s.get("approved_gates", []))
        slice_stages: list[str] = list(s.get("stages") or STAGES_ORDER)
        start_idx = STAGES_ORDER.index(args.from_stage) if args.from_stage else 0
        pending_start_at_gate = bool(args.start_at_gate)
        pending_seed_feedback: Optional[str] = None
        if args.seed_feedback:
            seed_path = pathlib.Path(args.seed_feedback)
            if not seed_path.exists():
                log(f"Seed feedback file not found: {seed_path}", "ERROR")
                sys.exit(2)
            pending_seed_feedback = seed_path.read_text(encoding="utf-8")

        try:
            for idx, stage_name in enumerate(STAGES_ORDER):
                if stage_name not in slice_stages:
                    continue
                if idx < start_idx:
                    continue
                if not args.from_stage and stage_name in completed:
                    log(f"[{s['id']}:{stage_name}] Already completed, skipping.", "INFO")
                    continue

                stage_start_at_gate = pending_start_at_gate
                stage_review_base = args.review_base if stage_start_at_gate else "HEAD"
                stage_seed_feedback = pending_seed_feedback
                pending_start_at_gate = False
                pending_seed_feedback = None

                outcome, sha, err = run_stage(
                    slice_obj=s,
                    profile_name=profile_name,
                    profile_cfg=profile_cfg,
                    stage_name=stage_name,
                    config=config,
                    slice_packet_text=slice_packet_text,
                    dry_run=args.dry_run,
                    no_git_commit=args.no_git_commit,
                    start_at_gate=stage_start_at_gate,
                    review_base=stage_review_base,
                    seed_feedback_text=stage_seed_feedback,
                    persist_cb=persist_slices,
                )
                if outcome == "awaiting_quota":
                    s["status"] = "awaiting_quota"
                    s["blocked_reason"] = err
                    persist_slices()
                    log(
                        f"[{s['id']}:{stage_name}] PAUSED (awaiting_quota): {err}\n"
                        f"  Check `python3 monarch_pipeline.py key-status` and re-run `python3 monarch_pipeline.py run --slice-id {s['id']}` once a slot cools down.",
                        "WARN",
                    )
                    sys.exit(3)
                if outcome != "ok":
                    s["status"] = "blocked"
                    s["blocked_reason"] = err
                    persist_slices()
                    sys.exit(1)

                if stage_name not in completed:
                    completed.append(stage_name)
                s["completed_stages"] = completed
                if sha:
                    s["last_commit"] = sha
                persist_slices()

                stage_human_gate = bool(profile_cfg["stages"][stage_name].get("human_gate", False))
                forced_stop = args.stop_after == stage_name
                if (stage_human_gate or forced_stop) and stage_name not in approved_gates:
                    if args.dry_run and args.simulate_approvals:
                        log(
                            f"[DRY-RUN] Stage '{stage_name}' HUMAN GATE triggered (simulated approval via --simulate-approvals).",
                            "GATE",
                        )
                        approved_gates.append(stage_name)
                        s["approved_gates"] = approved_gates
                    else:
                        s["status"] = "awaiting_human_gate"
                        s["pending_human_gate"] = stage_name
                        persist_slices()
                        log(
                            f"HUMAN GATE PAUSE after '{stage_name}' for slice {s['id']}!\n"
                            f"  Review artifacts (EARS, monarch_types.json, locked *EarsContractSpec.scala, --tier0 output).\n"
                            f"  Once signed off, run:\n"
                            f"    python3 monarch_pipeline.py approve {s['id']} --note \"Step 1 spec approved\"\n"
                            f"    python3 monarch_pipeline.py run --slice-id {s['id']}",
                            "GATE",
                        )
                        return

            # End-of-Round Ring 5 Attribution & Tooling/Gate/Skill Hardening Gate
            # (Runs after full implementation rounds containing `harden`; skipped for spec-only lock slices)
            if "harden" in slice_stages:
                ok_retro, report_path, fb_count, retro_err = run_ring5_retrospective(
                    slice_obj=s,
                    profile_name=profile_name,
                    config=config,
                    slice_packet_text=slice_packet_text,
                    dry_run=args.dry_run,
                )
                if not ok_retro:
                    s["status"] = "blocked"
                    s["blocked_reason"] = retro_err
                    persist_slices()
                    sys.exit(1)

                if report_path is not None:
                    s["retro_report"] = str(report_path)
                s["round_feedback_count"] = fb_count
                persist_slices()

                retro_human_gate = bool(config.get("ring5_retrospective", {}).get("human_gate", True))
                if report_path is not None and retro_human_gate and "ring5_retro" not in approved_gates:
                    if args.dry_run and args.simulate_approvals:
                        log(
                            f"[DRY-RUN] End-of-Round RING 5 HUMAN DISCUSSION GATE triggered "
                            f"(report={report_path}; simulated approval via --simulate-approvals).",
                            "GATE",
                        )
                        approved_gates.append("ring5_retro")
                        s["approved_gates"] = approved_gates
                    else:
                        s["status"] = "awaiting_ring5_review"
                        s["pending_human_gate"] = "ring5_retro"
                        persist_slices()
                        log(
                            f"RING 5 HUMAN DISCUSSION GATE after 3-stage round for slice {s['id']}!\n"
                            f"  Attribution & Hardening Proposal: {report_path}\n"
                            f"  Discuss root causes & harden workflow/gates/compiler/skills (metarch-truthsrc, gate scripts, R-xx),\n"
                            f"  then close this slice and unlock downstream slices via:\n"
                            f"    python3 monarch_pipeline.py approve {s['id']} --note \"Ring 5 upgrades applied\"",
                            "GATE",
                        )
                        return

        except KeyboardInterrupt:
            log(f"\nInterrupted during slice {s['id']}. Saving state as blocked.", "WARN")
            s["status"] = "blocked"
            s["blocked_reason"] = "Interrupted by user (SIGINT)"
            persist_slices()
            sys.exit(130)

        s["status"] = "done"
        s["pending_human_gate"] = None
        done_ids.add(s["id"])
        persist_slices()
        log(f"================ Slice {s['id']} DONE ================\n", "OK")

        if args.slice_id:
            break

    log("All eligible slices completed.", "OK")


# =============================================================================
# Argument Parser
# =============================================================================

def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="monarch_pipeline.py",
        description="Monarch 0.4.0 Deterministic Outer Pipeline Orchestrator (v3)",
    )
    sub = p.add_subparsers(dest="command", required=True)

    sub.add_parser("init", help="Scaffold .pipeline/ config and sample slices.json (zero duplicate guardrails)")

    p_slice = sub.add_parser("slice", help="Run Slicer agent to generate .pipeline/slices.json")
    p_slice.add_argument("--spec", required=True, help="Path to baseline/execution plan markdown")
    p_slice.add_argument("--focus", required=True, help="Wave or section focus (e.g. 'Wave 2b1')")
    p_slice.add_argument("--dry-run", action="store_true", help="Print command without invoking agent")

    sub.add_parser("status", help="Show backlog slice statuses, base SHAs, pending human gates, and Ring 5 reports")

    p_ve = sub.add_parser("validate-ears", help="Fail-closed validation of slices.json ears_files ledger, R-16 commits, TCK sourceSha256, and wave partition")
    p_ve.add_argument("--slice-id", help="Validate only a specific slice ID (skips full-wave partition check)")

    p_ks = sub.add_parser("key-status", help="Show Personal + Tenant 5-Key failover pool status (fingerprints only, zero secrets)")
    p_ks.add_argument("--reset-cooldown", action="store_true", help="Clear all recorded slot cooldown timers")

    p_am = sub.add_parser("auth-mode", help="Inspect or atomically switch ~/.gemini personal vs gateway config pairs")
    p_am.add_argument("mode", nargs="?", default="status", choices=("status", "personal", "gateway"), help="Target mode or 'status'")

    p_approve = sub.add_parser("approve", help="Approve a paused stage Human Gate or Ring 5 Attribution Gate")
    p_approve.add_argument("slice_id", help="Slice ID to approve (e.g. W2b1-01)")
    p_approve.add_argument("--note", default="", help="Human sign-off note / hardening decision summary")

    p_unblock = sub.add_parser("unblock", help="Reset a blocked slice back to pending after manual fix")
    p_unblock.add_argument("slice_id", help="Slice ID to unblock (e.g. W2b1-01)")
    p_unblock.add_argument("--force", action="store_true", help="Allow unblocking a DONE slice (dangerous)")
    p_unblock.add_argument("--reset-stages", action="store_true", help="Also clear completed_stages, approved_gates, last_commit, retro_report")
    p_unblock.add_argument("--reset-base-sha", action="store_true", help="Also clear slice_start_sha so next run captures fresh HEAD")
    p_unblock.add_argument("--reset-sessions", action="store_true", help="Also clear saved persistent worker conversation IDs")

    p_retro = sub.add_parser("retro", help="Run Ring 5 Attribution & Hardening analysis for a slice")
    p_retro.add_argument("slice_id", help="Slice ID to analyze")
    p_retro.add_argument("--profile", help="Override profile name")
    p_retro.add_argument("--dry-run", action="store_true", help="Simulate without invoking agent")

    p_run = sub.add_parser("run", help="Execute backlog slices through Specify -> [Human Gate] -> Code -> Harden -> Ring 5 Retro")
    p_run.add_argument("--slice-id", help="Run only a specific slice ID")
    p_run.add_argument("--profile", help="Override config profile (e.g. scala-persistence, readside-backend, monitor-frontend)")
    p_run.add_argument("--from-stage", choices=STAGES_ORDER, help="Force start from a specific stage")
    p_run.add_argument("--stop-after", choices=STAGES_ORDER, help="Force a Human Gate pause after the given stage")
    p_run.add_argument(
        "--start-at-gate",
        action="store_true",
        help="Handoff mode: skip Attempt 1 Worker on the first stage and jump straight to Gates + Adversarial Reviewer (allows dirty worktree)",
    )
    p_run.add_argument(
        "--review-base",
        default="HEAD",
        help="Git base ref for primary sub-repo diff when using --start-at-gate (default: HEAD; use e.g. HEAD~1 if changes were already committed)",
    )
    p_run.add_argument(
        "--seed-feedback",
        help="Seed initial feedback markdown file into Attempt 1 Worker (allows dirty worktree)",
    )
    p_run.add_argument("--dry-run", action="store_true", help="Simulate pipeline without invoking agents, gates, or disk writes")
    p_run.add_argument(
        "--simulate-approvals",
        action="store_true",
        help="With --dry-run only: simulate human gate approvals to preview the full 3-stage + Ring 5 flow",
    )
    p_run.add_argument("--no-git-commit", action="store_true", help="Skip automatic sub-repo git checkpoint commits")

    return p


def main() -> None:
    os.chdir(REPO_ROOT)
    parser = build_parser()
    args = parser.parse_args()
    handlers = {
        "init": cmd_init,
        "slice": cmd_slice,
        "status": cmd_status,
        "validate-ears": cmd_validate_ears,
        "key-status": cmd_key_status,
        "auth-mode": cmd_auth_mode,
        "approve": cmd_approve,
        "unblock": cmd_unblock,
        "retro": cmd_retro,
        "run": cmd_run,
    }
    handlers[args.command](args)


if __name__ == "__main__":
    main()
