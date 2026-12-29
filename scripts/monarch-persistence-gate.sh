#!/usr/bin/env bash
# Deterministic Tiered Engineering Gate for monarch-persistence (UB-Mode Runtime Six-Gate Authority)
#
# Usage:
#   ./scripts/monarch-persistence-gate.sh --tier0
#   ./scripts/monarch-persistence-gate.sh --tier1 [TestOnlyPattern]
#   ./scripts/monarch-persistence-gate.sh --tier2 --changed-since <base-commit> [--allow-empty] [--jobs N]
#   ./scripts/monarch-persistence-gate.sh --tier3 [--allow-empty] [--jobs N] [--cold-jvm]

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
cd "${REPO_ROOT}"

export TESTCONTAINERS_RYUK_DISABLED="${TESTCONTAINERS_RYUK_DISABLED:-true}"
export TESTCONTAINERS_CHECKS_DISABLE="${TESTCONTAINERS_CHECKS_DISABLE:-true}"
export SBT_OPTS="${SBT_OPTS:--Xms1G -Xmx4G -XX:ReservedCodeCacheSize=512M -XX:+UseG1GC}"

MODE=""
TEST_PATTERN=""
CHANGED_SINCE=""
JOBS=""
ALLOW_EMPTY="false"
ALLOW_MISSING_KB="false"
SPEC_LOCK="false"
TCK_SCOPE=""
EXTRA_MUTATION_ARGS=()
STEPS_OUT="${MONARCH_GATE_STEPS_FILE:-}"
GATE_LOG_DIR="${MONARCH_GATE_LOG_DIR:-}"
GATE_PHASE="${MONARCH_GATE_PHASE:-gate}"
STEP_SEQ=0

while [[ $# -gt 0 ]]; do
  case "$1" in
    --tier0|--tier1|--tier2|--tier3)
      MODE="$1"
      shift
      if [[ "${MODE}" == "--tier1" && $# -gt 0 && "${1:-}" != --* ]]; then
        TEST_PATTERN="$1"
        shift
      fi
      ;;
    --changed-since)
      CHANGED_SINCE="$2"
      shift 2
      ;;
    --jobs)
      JOBS="$2"
      shift 2
      ;;
    --allow-empty)
      ALLOW_EMPTY="true"
      EXTRA_MUTATION_ARGS+=("$1")
      shift
      ;;
    --allow-missing-kb)
      ALLOW_MISSING_KB="true"
      shift
      ;;
    --spec-lock)
      SPEC_LOCK="true"
      shift
      ;;
    --tck-scope)
      TCK_SCOPE="$2"
      shift 2
      ;;
    --steps-out)
      STEPS_OUT="$2"
      shift 2
      ;;
    --cold-jvm|--verbose)
      EXTRA_MUTATION_ARGS+=("$1")
      shift
      ;;
    -h|--help)
      sed -n '2,9p' "$0"
      exit 0
      ;;
    *)
      echo "Unknown argument: $1" >&2
      exit 2
      ;;
  esac
done

if [[ -z "${MODE}" ]]; then
  echo "ERROR: Specify one of --tier0, --tier1, --tier2, or --tier3" >&2
  exit 2
fi

if [[ "${SPEC_LOCK}" == "true" && "${MODE}" != "--tier0" ]]; then
  echo "ERROR: --spec-lock is ONLY permitted with --tier0 during Stage 1 specification lock." >&2
  exit 2
fi

if [[ -n "${TCK_SCOPE}" && "${MODE}" == "--tier3" ]]; then
  echo "ERROR: --tck-scope is forbidden on --tier3 (final merge requires 100% full-wave Contract TCK wiring)." >&2
  exit 2
fi

TIER_NAME="${MODE#--}"

# Fail-closed per-step accounting wrapper:
# - Never alters the underlying step's pass/fail decision or stdout/stderr.
# - When STEPS_OUT is configured, captures per-step log, elapsed_sec, rc, failure_kind & findings_count.
# - If accounting itself fails, exits non-zero immediately (never masks a gate result).
record_step() {
  local step_name="$1"
  shift
  if [[ -z "${STEPS_OUT}" ]]; then
    "$@"
    return $?
  fi
  STEP_SEQ=$((STEP_SEQ + 1))
  local log_dir="${GATE_LOG_DIR}"
  if [[ -z "${log_dir}" ]]; then
    log_dir="$(dirname "${STEPS_OUT}")/step_logs"
  fi
  mkdir -p "${log_dir}"
  local log_file="${log_dir}/$(printf '%02d' "${STEP_SEQ}")_${TIER_NAME}_${step_name}.log"
  local ts_start ts_end t0 t1 elapsed_sec step_rc
  ts_start="$(date -u +"%Y-%m-%dT%H:%M:%SZ")"
  t0="$(node -e 'process.stdout.write(String(Date.now()))')"
  set +e
  "$@" 2>&1 | tee "${log_file}"
  step_rc="${PIPESTATUS[0]}"
  set -e
  ts_end="$(date -u +"%Y-%m-%dT%H:%M:%SZ")"
  t1="$(node -e 'process.stdout.write(String(Date.now()))')"
  elapsed_sec="$(node -e "process.stdout.write((( ${t1} - ${t0} ) / 1000).toFixed(3))")"

  if ! node "${SCRIPT_DIR}/gate-step-recorder.mjs" \
    --out "${STEPS_OUT}" \
    --tier "${TIER_NAME}" \
    --phase "${GATE_PHASE}" \
    --step "${step_name}" \
    --rc "${step_rc}" \
    --ts-start "${ts_start}" \
    --ts-end "${ts_end}" \
    --elapsed-sec "${elapsed_sec}" \
    --log-path "${log_file}"; then
    echo "ERROR [gate-accounting]: failed to record step '${step_name}' (refusing fail-open PASS)" >&2
    exit 1
  fi
  return "${step_rc}"
}

fail_if_grep_matches() {
  local label="$1"
  shift
  local hits
  set +e
  hits="$(grep "$@" 2>&1)"
  local rc=$?
  set -e
  if [[ ${rc} -gt 1 ]]; then
    echo "FAIL [${label}]: grep error (rc=${rc}, refusing fail-open PASS):" >&2
    echo "${hits}" >&2
    exit 1
  fi
  if [[ ${rc} -eq 0 && -n "${hits}" ]]; then
    echo "FAIL [${label}]: forbidden matches found:" >&2
    echo "${hits}" >&2
    exit 1
  fi
  echo "PASS [${label}]: 0 hits"
}

collect_v4_main_files() {
  local files=()
  shopt -s nullglob
  for d in equipment controlplane workorder lot custody slice readside; do
    if [[ -d "src/main/scala/net/imadz/monarch/persistence/${d}" ]]; then
      while IFS= read -r f; do
        files+=("$f")
      done < <(find "src/main/scala/net/imadz/monarch/persistence/${d}" -name '*.scala' | sort)
    fi
  done
  shopt -u nullglob
  if [[ ${#files[@]} -gt 0 ]]; then
    printf '%s\n' "${files[@]}"
  fi
}

collect_v4_test_dirs() {
  local dirs=()
  for d in equipment controlplane workorder lot custody slice readside e2e; do
    if [[ -d "src/test/scala/net/imadz/monarch/persistence/${d}" ]]; then
      dirs+=("src/test/scala/net/imadz/monarch/persistence/${d}")
    fi
  done
  if [[ ${#dirs[@]} -gt 0 ]]; then
    printf '%s\n' "${dirs[@]}"
  fi
}

check_z3_signature() {
  local smt_file="$1"
  local expected_sig="$2"
  local actual_sig
  actual_sig="$(z3 "${smt_file}" | grep -E "^(sat|unsat)$" | paste -sd, -)"
  if [[ "${actual_sig}" != "${expected_sig}" ]]; then
    echo "FAIL [z3:$(basename "${smt_file}")]: expected=${expected_sig} actual=${actual_sig}" >&2
    exit 1
  fi
  echo "PASS [z3:$(basename "${smt_file}")]: ${actual_sig}"
}

run_z3_invariants() {
  local z3_dir="${REPO_ROOT}/../knowledge_base/monarch/z3_pilot"
  if [[ ! -d "${z3_dir}" ]]; then
    if [[ "${ALLOW_MISSING_KB}" == "true" ]]; then
      echo "SKIP [z3]: ${z3_dir} not present (--allow-missing-kb)"
      return 0
    fi
    echo "FAIL [z3]: ${z3_dir} not found (fail-closed; pass --allow-missing-kb only in isolated CI)" >&2
    exit 1
  fi
  if ! command -v z3 >/dev/null 2>&1; then
    echo "FAIL [z3]: z3 binary not found in PATH while ${z3_dir} exists" >&2
    exit 1
  fi
  echo "=== Tier 0: Z3 Algebraic Invariant Regression (< 0.2s) ==="
  check_z3_signature "${z3_dir}/01-conservation-conwip.smt2" "unsat,unsat,sat"
  check_z3_signature "${z3_dir}/02-conwip-diagram-gap.smt2" "sat"
  check_z3_signature "${z3_dir}/03-fencing.smt2" "unsat,unsat,unsat,sat"
  check_z3_signature "${z3_dir}/04-occupancy-and-hold.smt2" "unsat,unsat,unsat"
}

run_ears_check_spec_all() {
  local slice_dir="${REPO_ROOT}/../knowledge_base/monarch/slice_specs"
  local types_file="${slice_dir}/monarch_types.json"
  local statecharts_file="${slice_dir}/monarch_statecharts.json"
  local truthsrc_bin="${REPO_ROOT}/../metarch-truthsrc/bin/truthsrc.js"
  local sc_args=()
  if [[ -f "${statecharts_file}" ]]; then
    sc_args=(--statecharts "${statecharts_file}")
  fi
  echo "=== Tier 0: Slice EARS Tier-1 SMT Check (check-spec --no-liveness --types monarch_types.json --solver z3) ==="
  node "${truthsrc_bin}" check-spec --in "${slice_dir}" --types "${types_file}" ${sc_args[@]+"${sc_args[@]}"} --no-liveness --solver z3 --format human
}

run_ears_statechart_verify() {
  local slice_dir="${REPO_ROOT}/../knowledge_base/monarch/slice_specs"
  local types_file="${slice_dir}/monarch_types.json"
  local statecharts_file="${slice_dir}/monarch_statecharts.json"
  local truthsrc_bin="${REPO_ROOT}/../metarch-truthsrc/bin/truthsrc.js"
  if [[ ! -f "${statecharts_file}" ]]; then
    echo "SKIP [ears-statechart]: ${statecharts_file} not present"
    return 0
  fi
  echo "=== Tier 0: Formal Z3 P0-P5 Statechart Proof Gate (verify-statechart --solver z3) ==="
  node "${truthsrc_bin}" verify-statechart --in "${slice_dir}" --types "${types_file}" --statecharts "${statecharts_file}" --solver z3 --format human
}

run_ears_coverage_matrix() {
  local slice_dir="${REPO_ROOT}/../knowledge_base/monarch/slice_specs"
  local types_file="${slice_dir}/monarch_types.json"
  local statecharts_file="${slice_dir}/monarch_statecharts.json"
  local truthsrc_bin="${REPO_ROOT}/../metarch-truthsrc/bin/truthsrc.js"
  local sc_args=()
  if [[ -f "${statecharts_file}" ]]; then
    sc_args=(--statecharts "${statecharts_file}")
  fi
  echo "=== Tier 0: Machine-Generated Cartesian Coverage Matrix, Liveness & Crash-No-Bypass Gate ==="
  node "${truthsrc_bin}" coverage-matrix --in "${slice_dir}" --types "${types_file}" ${sc_args[@]+"${sc_args[@]}"} --solver z3 --format human
}

run_ears_strict_reject_waves() {
  local slice_dir="${REPO_ROOT}/../knowledge_base/monarch/slice_specs"
  local types_file="${slice_dir}/monarch_types.json"
  local statecharts_file="${slice_dir}/monarch_statecharts.json"
  local truthsrc_bin="${REPO_ROOT}/../metarch-truthsrc/bin/truthsrc.js"
  local sc_args=()
  if [[ -f "${statecharts_file}" ]]; then
    sc_args=(--statecharts "${statecharts_file}")
  fi
  local strict_wave_dir
  for strict_wave_dir in "${slice_dir}"/wave_2b* "${slice_dir}"/wave_2c*; do
    if [[ -d "${strict_wave_dir}" ]]; then
      local wave_ears_count
      wave_ears_count="$(find "${strict_wave_dir}" -name '*.ears' ! -name '*.zh.ears' | wc -l | tr -d ' ')"
      if [[ "${wave_ears_count}" != "0" ]]; then
        echo "=== Tier 0: Strict Atomic Reject-Branch Check ($(basename "${strict_wave_dir}")) ==="
        node "${truthsrc_bin}" check-spec --in "${strict_wave_dir}" --types "${types_file}" ${sc_args[@]+"${sc_args[@]}"} --strict-reject-branches --no-liveness --solver z3 --format human
      fi
    fi
  done
  # Also enforce --strict-reject-branches on cross-wave EARS files upgraded in Wave 2b4+ (e.g., wave_2a1/equipment_host_material_departed.ears)
  local cross_wave_strict="${slice_dir}/wave_2a1/equipment_host_material_departed.ears"
  if [[ -f "${cross_wave_strict}" ]]; then
    echo "=== Tier 0: Strict Atomic Reject-Branch Check (cross-wave: wave_2a1/equipment_host_material_departed.ears) ==="
    node "${truthsrc_bin}" check-spec --in "${cross_wave_strict}" --types "${types_file}" ${sc_args[@]+"${sc_args[@]}"} --strict-reject-branches --no-liveness --solver z3 --format human
  fi
}

run_ears_traceability_check() {
  local slice_dir="${REPO_ROOT}/../knowledge_base/monarch/slice_specs"
  echo "=== Tier 0: Spec -> EARS -> BDD -> ScalaTest Traceability Check ==="
  local trace_args=()
  if [[ "${SPEC_LOCK}" == "true" ]]; then
    trace_args+=(--spec-lock)
  elif [[ -n "${TCK_SCOPE}" ]]; then
    trace_args+=(--tck-scope "${TCK_SCOPE}")
  fi
  node "${slice_dir}/verify-slice-traceability.mjs" ${trace_args[@]+"${trace_args[@]}"}
}

run_ears_slice_gate() {
  local slice_dir="${REPO_ROOT}/../knowledge_base/monarch/slice_specs"
  local types_file="${slice_dir}/monarch_types.json"
  local truthsrc_bin="${REPO_ROOT}/../metarch-truthsrc/bin/truthsrc.js"
  if [[ ! -d "${slice_dir}" ]]; then
    if [[ "${ALLOW_MISSING_KB}" == "true" ]]; then
      echo "SKIP [ears-slices]: ${slice_dir} not present (--allow-missing-kb)"
      return 0
    fi
    echo "FAIL [ears-slices]: ${slice_dir} not found (fail-closed)" >&2
    exit 1
  fi
  local ears_count
  ears_count="$(find "${slice_dir}" -name '*.ears' ! -name '*.zh.ears' | wc -l | tr -d ' ')"
  if [[ "${ears_count}" == "0" ]]; then
    if [[ "${ALLOW_MISSING_KB}" == "true" ]]; then
      echo "SKIP [ears-slices]: 0 .ears slice files under ${slice_dir} (--allow-missing-kb)"
      return 0
    fi
    echo "FAIL [ears-slices]: 0 .ears slice files under ${slice_dir} (fail-closed)" >&2
    exit 1
  fi
  if [[ ! -f "${truthsrc_bin}" ]]; then
    echo "FAIL [ears-slices]: ${truthsrc_bin} not found while ${ears_count} .ears slice files exist" >&2
    exit 1
  fi
  if [[ ! -f "${types_file}" ]]; then
    echo "FAIL [ears-slices]: Tier-1 symbol table ${types_file} not found while ${ears_count} .ears slice files exist" >&2
    exit 1
  fi
  record_step "ears_check_spec" run_ears_check_spec_all
  record_step "ears_statechart_verify" run_ears_statechart_verify
  record_step "ears_coverage_matrix" run_ears_coverage_matrix
  record_step "ears_strict_reject" run_ears_strict_reject_waves
  record_step "ears_traceability" run_ears_traceability_check
}

run_p0_contract_gate() {
  local p0_doc="${REPO_ROOT}/../knowledge_base/monarch/monarch_v0_4_p0_event_and_projection_contract.md"
  if [[ ! -f "${p0_doc}" ]]; then
    if [[ "${ALLOW_MISSING_KB}" == "true" ]]; then
      echo "SKIP [p0-contract]: ${p0_doc} not present (--allow-missing-kb)"
      return 0
    fi
    echo "FAIL [p0-contract]: ${p0_doc} not found (fail-closed)" >&2
    exit 1
  fi
  echo "=== Tier 0: P0 Contract & Event-Registry Alignment (< 0.2s) ==="
  node scripts/verify-p0-contract.mjs
}

run_wave2b2_binding_gate() {
  local binding_file="${REPO_ROOT}/../knowledge_base/monarch/slice_specs/wave_2b2/wave_2b2.runtime-binding.json"
  if [[ ! -f "${binding_file}" ]]; then
    if [[ "${ALLOW_MISSING_KB}" == "true" ]]; then
      echo "SKIP [wave2b2-binding]: ${binding_file} not present (--allow-missing-kb)"
      return 0
    fi
    echo "FAIL [wave2b2-binding]: ${binding_file} not found (fail-closed)" >&2
    exit 1
  fi
  echo "=== Tier 0: Wave 2b2 Technical Binding & EARS Boundary Parity (< 0.2s) ==="
  local bind_args=()
  if [[ "${SPEC_LOCK}" == "true" || -n "${TCK_SCOPE}" || "${MODE}" != "--tier3" ]]; then
    bind_args+=(--allow-unimplemented-gaps)
  fi
  node scripts/verify-wave2b2-binding.mjs ${bind_args[@]+"${bind_args[@]}"}
}

run_grep_redlines() {
  echo "=== Tier 0: Runtime Static Red-Line & Purity Scans (< 1s) ==="

  fail_if_grep_matches "zero-await-blocking" \
    -rnE "Await\.result|Await\.ready" \
    src/main/scala/

  fail_if_grep_matches "retired-concepts" \
    -rnE "FeederCredit|LotAPlusState" \
    src/main/scala/

  fail_if_grep_matches "equipment-breakpoint-unawareness" \
    -rniE "breakpoint|singlestep" \
    src/main/scala/net/imadz/monarch/persistence/equipment/

  local v4_main_files=()
  while IFS= read -r f; do
    [[ -n "$f" ]] && v4_main_files+=("$f")
  done < <(collect_v4_main_files)

  if [[ ${#v4_main_files[@]} -gt 0 ]]; then
    fail_if_grep_matches "v4-forbidden-business-words" \
      -niE "\b(recipe|wafer|foup|etch|sftp|salary|fundcode|tenant|quota|prebatch|bank|fab)\b" \
      "${v4_main_files[@]}"
    fail_if_grep_matches "v4-no-private-key-leak" \
      -nE "PrivateKey|JcaAsymmetricProof\.generate" \
      "${v4_main_files[@]}"
    fail_if_grep_matches "v4-no-in-memory-state-stores" \
      -nE "class\s+InMemory[A-Za-z0-9_]*|extends\s+.*TestOnly[A-Za-z0-9_]*|with\s+TestOnly[A-Za-z0-9_]*" \
      "${v4_main_files[@]}"
    fail_if_grep_matches "v4-no-conservation-clamp" \
      -nE "math\.max\(\s*0L?\s*,.*(uncertain|inFlight|pendingBreakpoint|activeWip|completed|failed)" \
      "${v4_main_files[@]}"
    fail_if_grep_matches "v4-no-fail-open-map-exists-reject" \
      -nE "if\s*\(\s*state\.(pendingDispatches|inFlightBatches|activeHolds)\.get\([^)]+\)\.exists\(" \
      "${v4_main_files[@]}"
    fail_if_grep_matches "v4-no-unbounded-http-primitives" \
      -nE "Executors\.newCachedThreadPool|Executors\.newFixedThreadPool|getRequestBody\.readAllBytes" \
      "${v4_main_files[@]}"
    fail_if_grep_matches "v4-no-untyped-json-dom" \
      -nE "\b(JsonNode|ObjectNode|ArrayNode|ObjectMapper)\b|Map\[[^,\]]+,\s*(Any|AnyRef|Object)\]" \
      "${v4_main_files[@]}"
    local v4_pure_files=()
    local v4_sealed_files=()
    local pf
    for pf in "${v4_main_files[@]}"; do
      case "${pf}" in
        *State.scala|*Protocol.scala|*Serializer.scala) v4_pure_files+=("${pf}") ;;
      esac
      case "${pf}" in
        *Actor.scala|*Entity.scala|*State.scala|*Folder.scala|*Validator.scala) v4_sealed_files+=("${pf}") ;;
      esac
    done
    if [[ ${#v4_pure_files[@]} -gt 0 ]]; then
      fail_if_grep_matches "v4-no-mutable-state-vars" \
        -nE "\bvar\b" \
        "${v4_pure_files[@]}"
    else
      echo "PASS [v4-no-mutable-state-vars]: 0 hits (0 v0.4 state/protocol/serializer files yet)"
    fi
    if [[ ${#v4_sealed_files[@]} -gt 0 ]]; then
      fail_if_grep_matches "v4-no-sealed-silent-wildcard" \
        -nE "case\s+_\s*=>\s*(Effect\.none|this|state)\s*$" \
        "${v4_sealed_files[@]}"
    else
      echo "PASS [v4-no-sealed-silent-wildcard]: 0 hits (0 v0.4 actor/entity/state/folder/validator files yet)"
    fi
  else
    echo "PASS [v4-forbidden-business-words]: 0 hits (0 v0.4 production files yet)"
    echo "PASS [v4-no-private-key-leak]: 0 hits (0 v0.4 production files yet)"
    echo "PASS [v4-no-in-memory-state-stores]: 0 hits (0 v0.4 production files yet)"
    echo "PASS [v4-no-conservation-clamp]: 0 hits (0 v0.4 production files yet)"
    echo "PASS [v4-no-fail-open-map-exists-reject]: 0 hits (0 v0.4 production files yet)"
    echo "PASS [v4-no-unbounded-http-primitives]: 0 hits (0 v0.4 production files yet)"
    echo "PASS [v4-no-untyped-json-dom]: 0 hits (0 v0.4 production files yet)"
    echo "PASS [v4-no-mutable-state-vars]: 0 hits (0 v0.4 production files yet)"
    echo "PASS [v4-no-sealed-silent-wildcard]: 0 hits (0 v0.4 actor/entity/state files yet)"
  fi

  local v4_test_dirs=()
  while IFS= read -r d; do
    [[ -n "$d" ]] && v4_test_dirs+=("$d")
  done < <(collect_v4_test_dirs)

  if [[ ${#v4_test_dirs[@]} -gt 0 ]]; then
    fail_if_grep_matches "v4-weak-assertions" \
      -rnE "isRight|isLeft|include\(|startWith|\.asInstanceOf|\.fold\(\s*_\s*=>\s*(false|true)\s*,\s*_\s*=>\s*(true|false)\s*\)" \
      "${v4_test_dirs[@]}"
  else
    echo "PASS [v4-weak-assertions]: 0 hits (0 v0.4 test suites yet)"
  fi

  if [[ ! -f ".jvmopts" ]] || ! grep -qE "^-Xmx([4-9]|[1-9][0-9])[Gg]$|^-Xmx([4-9][0-9]{3}|[1-9][0-9]{4})[Mm]$" .jvmopts; then
    echo "FAIL [v4-jvmopts-heap-floor]: .jvmopts must exist with -Xmx >= 4G to prevent Scoverage OOM (R-36)" >&2
    exit 1
  fi
  echo "PASS [v4-jvmopts-heap-floor]: .jvmopts enforces -Xmx >= 4G"
}

run_scala_hygiene() {
  echo "=== Tier 0: Scala Hygiene Gate (21-Point Plain FP + R-21..R-27 + P1 Layer Boundary) ==="
  node scripts/scala-hygiene-gate.mjs --test-root src/test/scala/net/imadz/monarch/persistence
}

run_scala_check_probes() {
  echo "=== Tier 0: Gate Self-Test Negative Probes (G1 Fence-Verifies-Fence) ==="
  node scripts/verify-scala-checks-probes.mjs
}

run_guardrail_ssot_check() {
  echo "=== Tier 0: Guardrail R-NN Single-Source Consistency Check (G4) ==="
  node -e '
    const fs = require("node:fs");
    const path = require("node:path");
    const agents = fs.readFileSync("AGENTS.md", "utf8");
    const maxR = (txt) => Math.max(0, ...Array.from(txt.matchAll(/\bR-(\d+)\b/g), (m) => Number(m[1])));
    const agentsMax = maxR(agents);
    const catalogPath = path.resolve("../.agents/skills/ub-mode-workflow/references/monarch_guardrails_catalog.md");
    if (fs.existsSync(catalogPath)) {
      const catMax = maxR(fs.readFileSync(catalogPath, "utf8"));
      if (catMax !== agentsMax) {
        console.error(`FAIL [guardrail-ssot]: AGENTS.md max=R-${agentsMax} != catalog max=R-${catMax}`);
        process.exit(1);
      }
    }
    const promptDir = ".pipeline/prompts";
    if (fs.existsSync(promptDir)) {
      for (const f of fs.readdirSync(promptDir).filter((n) => n.endsWith(".md"))) {
        const txt = fs.readFileSync(path.join(promptDir, f), "utf8");
        for (const m of txt.matchAll(/\bR-01\.\.R-(\d+)\b/g)) {
          if (Number(m[1]) < agentsMax) {
            console.error(`FAIL [guardrail-ssot]: ${promptDir}/${f} hardcodes stale range ${m[0]} (current max R-${agentsMax}); use AGENTS.md §4 reference instead`);
            process.exit(1);
          }
        }
      }
    }
    console.log(`PASS [guardrail-ssot]: AGENTS.md & catalog aligned at R-01..R-${agentsMax}; 0 stale prompt ranges`);
  '
}

run_journal_protobuf_gate() {
  echo "=== Tier 0: Event Journal Protobuf & Single Event Source of Truth Gate (R-22) ==="
  node scripts/verify-journal-protobuf-gate.mjs
}

run_scala_static_suite() {
  echo "=== Tier 0: Scala Static Check Suite (WartRemover + Scapegoat + Scalafix + Scalafmt) ==="
  sbt -batch "compile; scapegoat; Compile / scalafix --check; scalafmtCheckAll"
}

run_ts_hygiene() {
  if [[ ! -f "monitor-ui/scripts/ts-hygiene-gate.mjs" ]]; then
    echo "SKIP [ts-hygiene]: monitor-ui/scripts/ts-hygiene-gate.mjs not present"
    return 0
  fi
  echo "=== Tier 0: TypeScript Hygiene Gate (R-30: 15 Zero-Tolerance Rules) ==="
  node monitor-ui/scripts/ts-hygiene-gate.mjs --root monitor-ui
}

run_ts_eslint_and_probes() {
  if [[ ! -f "monitor-ui/package.json" ]]; then
    echo "SKIP [ts-lint]: monitor-ui/package.json not present"
    return 0
  fi
  local ts_src_count
  ts_src_count="$(find monitor-ui/src -type f \( -name '*.ts' -o -name '*.tsx' \) 2>/dev/null | wc -l | tr -d ' ')"
  if [[ ! -x "monitor-ui/node_modules/.bin/eslint" ]]; then
    if [[ "${ts_src_count}" != "0" ]]; then
      echo "FAIL [ts-lint]: ${ts_src_count} TS source file(s) exist under monitor-ui/src but monitor-ui/node_modules is not installed (run npm --prefix monitor-ui install)" >&2
      exit 1
    fi
    echo "SKIP [ts-lint]: monitor-ui/node_modules not installed and 0 TS source files yet"
    return 0
  fi
  echo "=== Tier 0: TypeScript Lint Negative Probes (R-30 Fence-Verifies-Fence) ==="
  node monitor-ui/scripts/verify-ts-lint-probes.mjs
  if [[ "${ts_src_count}" != "0" ]]; then
    echo "=== Tier 0: TypeScript Strict Typecheck & ESLint (R-30: ${ts_src_count} file(s)) ==="
    npm --prefix monitor-ui run typecheck
    npm --prefix monitor-ui run lint:eslint
  else
    echo "PASS [ts-lint]: 0 TS source files yet (eslint & tsc armed for first file)"
  fi
}

run_static_ccn_check() {
  echo "=== Tier 0: Fast Static CCN Gate (CCN <= 10 across v0.4 packages, < 1s, R-35) ==="
  node scripts/scala-crap-gate.mjs --ccn-only --max-ccn 10 --allow-empty
}

run_tier0() {
  record_step "grep_redlines" run_grep_redlines
  record_step "journal_protobuf_gate" run_journal_protobuf_gate
  record_step "scala_hygiene" run_scala_hygiene
  if [[ "${SPEC_LOCK}" != "true" ]]; then
    record_step "tier0_static_ccn" run_static_ccn_check
  fi
  record_step "scala_check_probes" run_scala_check_probes
  record_step "ts_hygiene" run_ts_hygiene
  record_step "ts_eslint_and_probes" run_ts_eslint_and_probes
  record_step "guardrail_ssot_check" run_guardrail_ssot_check
  if [[ "${SPEC_LOCK}" != "true" ]]; then
    record_step "scala_static_suite" run_scala_static_suite
  fi
  record_step "z3_invariants" run_z3_invariants
  run_ears_slice_gate
  record_step "p0_contract" run_p0_contract_gate
  record_step "wave2b2_binding" run_wave2b2_binding_gate
}

run_tier1_sbt_test() {
  echo "=== Tier 1: Fast Incremental Compile & Test ==="
  if [[ -n "${TEST_PATTERN}" ]]; then
    sbt -batch "testOnly ${TEST_PATTERN}"
  else
    sbt -batch test
  fi
}

run_ts_test_and_build() {
  if [[ ! -f "monitor-ui/package.json" ]]; then
    return 0
  fi
  local ts_src_count
  ts_src_count="$(find monitor-ui/src -type f \( -name '*.ts' -o -name '*.tsx' \) 2>/dev/null | wc -l | tr -d ' ')"
  if [[ "${ts_src_count}" == "0" ]]; then
    return 0
  fi
  echo "=== Monitor UI Unit Tests & Production Build (Vitest + Vite) ==="
  npm --prefix monitor-ui run test
  npm --prefix monitor-ui run build
}

run_tier1() {
  run_tier0
  record_step "ts_test_and_build" run_ts_test_and_build
  record_step "sbt_test_only" run_tier1_sbt_test
}

collect_v4_test_patterns() {
  local scope_pkgs="$1" # optional space-separated list of v4 subpackages
  local dirs=(equipment controlplane workorder lot custody slice readside e2e)
  if [[ -n "${scope_pkgs}" ]]; then
    read -r -a dirs <<< "${scope_pkgs}"
  fi
  local patterns=()
  for d in "${dirs[@]}"; do
    if [[ -d "src/test/scala/net/imadz/monarch/persistence/${d}" ]]; then
      patterns+=("net.imadz.monarch.persistence.${d}.*Spec")
    fi
  done
  if [[ ${#patterns[@]} -gt 0 ]]; then
    printf '%s ' "${patterns[@]}"
  fi
}

discover_changed_v4_packages() {
  local base_ref="$1"
  local pkgs=()
  local changed_files
  changed_files="$({ git diff --name-only "${base_ref}" 2>/dev/null; git ls-files --others --exclude-standard 2>/dev/null; } | sort -u)"
  for d in equipment controlplane workorder lot custody slice readside e2e; do
    if printf '%s\n' "${changed_files}" | grep -qE "^src/(main|test)/scala/net/imadz/monarch/persistence/${d}/"; then
      pkgs+=("${d}")
    fi
  done
  if [[ ${#pkgs[@]} -gt 0 ]]; then
    printf '%s ' "${pkgs[@]}"
  fi
}

run_coverage_crap_clean_test_and_mima() {
  local scope="$1" # "v4-fast" for --tier2, "full" for --tier3
  local test_cmd="test"
  local crap_targets=""
  if [[ "${scope}" == "v4-fast" ]]; then
    local changed_pkgs=""
    if [[ -n "${CHANGED_SINCE}" ]]; then
      changed_pkgs="$(discover_changed_v4_packages "${CHANGED_SINCE}")"
    fi
    local v4_patterns
    v4_patterns="$(collect_v4_test_patterns "${changed_pkgs}")"
    if [[ -z "${v4_patterns}" ]]; then
      v4_patterns="$(collect_v4_test_patterns "")"
    elif [[ -n "${changed_pkgs}" ]]; then
      local target_dirs=()
      local pkg
      for pkg in ${changed_pkgs}; do
        if [[ -d "src/main/scala/net/imadz/monarch/persistence/${pkg}" ]]; then
          target_dirs+=("src/main/scala/net/imadz/monarch/persistence/${pkg}")
        fi
      done
      if [[ ${#target_dirs[@]} -gt 0 ]]; then
        crap_targets="$(IFS=,; printf '%s' "${target_dirs[*]}")"
      else
        # Test-only v0.4 package change (e.g. e2e/): run all v0.4 suites so whole v0.4 CRAP/Scoverage remains valid
        v4_patterns="$(collect_v4_test_patterns "")"
      fi
    fi
    if [[ -n "${v4_patterns}" ]]; then
      test_cmd="testOnly ${v4_patterns}"
    elif [[ "${ALLOW_EMPTY}" == "true" ]]; then
      # Guardrail-only commit before first v0.4 suite exists: run one fast non-JVM spec to verify toolchain + scoverage + MiMa
      test_cmd="testOnly net.imadz.monarch.persistence.EquipmentManagerSpec"
    else
      echo "FAIL [--tier2]: 0 v0.4 test suites found under src/test/scala/net/imadz/monarch/persistence/{equipment,controlplane,workorder,lot,custody,slice,readside,e2e}. Pass --allow-empty for guardrail-only commits." >&2
      exit 1
    fi
  fi

  echo "=== Coverage Report (Instrumented, scope=${scope}: ${test_cmd}) ==="
  record_step "sbt_coverage_test" sbt -batch "clean; coverage; ${test_cmd}; coverageReport"

  local crap_cmd=(node scripts/scala-crap-gate.mjs --max-ccn 10 --max-crap 15 --min-stmt 90 --min-branch 85 --show-uncovered)
  if [[ -n "${crap_targets}" ]]; then
    crap_cmd+=(--targets "${crap_targets}")
  fi
  if [[ "${ALLOW_EMPTY}" == "true" ]]; then
    crap_cmd+=(--allow-empty)
  fi
  echo "=== CRAP & Scoverage Gate (CCN <= 10, CRAP <= 15, Stmt >= 90%, Branch >= 85%) ==="
  record_step "crap_scoverage_gate" "${crap_cmd[@]}"

  echo "=== Clean Non-Instrumented Build, Test & MiMa (scope=${scope}: ${test_cmd}) ==="
  local cp_tmp
  cp_tmp="$(mktemp -t monarch-test-cp.XXXXXX)"
  record_step "sbt_clean_test_mima" sbt -batch "clean; ${test_cmd}; mimaReportBinaryIssues"
  sbt -batch --error "export Test / fullClasspath" | tail -n 1 > "${cp_tmp}" || true
  if grep -q "scala-library" "${cp_tmp}" 2>/dev/null; then
    CACHED_TEST_CLASSPATH="$(cat "${cp_tmp}")"
  fi
  rm -f "${cp_tmp}"
}

run_mutation_gate() {
  local extra=("$@")
  local cmd=(node scripts/scala-mutation-gate.mjs --min-kill-rate 85 --min-file-kill-rate 75 --min-shell-kill-rate 80 --min-file-mutants 10 --max-compile-errors 0)
  if [[ -n "${CACHED_TEST_CLASSPATH:-}" ]]; then
    cmd+=(--classpath "${CACHED_TEST_CLASSPATH}")
  fi
  if [[ -n "${JOBS}" ]]; then
    cmd+=(--jobs "${JOBS}")
  fi
  if [[ ${#extra[@]} -gt 0 ]]; then
    cmd+=("${extra[@]}")
  fi
  if [[ ${#EXTRA_MUTATION_ARGS[@]} -gt 0 ]]; then
    cmd+=("${EXTRA_MUTATION_ARGS[@]}")
  fi
  echo "=== Mutation Gate: ${cmd[*]} ==="
  record_step "mutation_gate" "${cmd[@]}"
}

run_coverage_matrix_probes_if_needed() {
  local scope="$1" # "diff" for --tier2, "always" for --tier3
  local probe_script="${REPO_ROOT}/scripts/verify-coverage-matrix-probes.mjs"
  if [[ ! -f "${probe_script}" ]]; then
    echo "FAIL [coverage-matrix-probes]: ${probe_script} not found (fail-closed)" >&2
    exit 1
  fi
  if [[ "${scope}" == "diff" ]]; then
    local trigger=false
    if git diff --name-only "${CHANGED_SINCE}" 2>/dev/null | grep -qE '^scripts/verify-coverage-matrix-probes\.mjs$'; then
      trigger=true
    fi
    if [[ "${trigger}" == "false" && -d "${REPO_ROOT}/../knowledge_base/monarch/.git" ]]; then
      if git -C "${REPO_ROOT}/../knowledge_base/monarch" status --porcelain 2>/dev/null | grep -qE '(monarch_types\.json|\.ears)$'; then
        trigger=true
      fi
    fi
    if [[ "${trigger}" == "false" && -d "${REPO_ROOT}/../metarch-truthsrc/.git" ]]; then
      if git -C "${REPO_ROOT}/../metarch-truthsrc" status --porcelain 2>/dev/null | grep -qE 'lib/ears/'; then
        trigger=true
      fi
    fi
    if [[ "${trigger}" == "false" ]]; then
      echo "SKIP [coverage-matrix-probes]: no EARS / monarch_types / lib/ears / probe changes detected in --tier2 diff"
      return 0
    fi
  fi
  echo "=== Coverage Matrix 6-Probe Negative Suite (scope=${scope}) ==="
  record_step "coverage_matrix_probes" node "${probe_script}"
}

case "${MODE}" in
  --tier0)
    run_tier0
    ;;
  --tier1)
    run_tier1
    ;;
  --tier2)
    if [[ -z "${CHANGED_SINCE}" ]]; then
      echo "ERROR: --tier2 requires --changed-since <base-commit> (e.g. HEAD~1 or pre-slice base commit) to prevent silent empty runs." >&2
      exit 2
    fi
    run_tier0
    record_step "ts_test_and_build" run_ts_test_and_build
    run_coverage_matrix_probes_if_needed "diff"
    run_coverage_crap_clean_test_and_mima "v4-fast"
    run_mutation_gate --changed-since "${CHANGED_SINCE}"
    ;;
  --tier3)
    run_tier0
    record_step "ts_test_and_build" run_ts_test_and_build
    run_coverage_matrix_probes_if_needed "always"
    run_coverage_crap_clean_test_and_mima "full"
    run_mutation_gate --full-cross-package
    ;;
esac

echo "GATE PASSED (${MODE})"
