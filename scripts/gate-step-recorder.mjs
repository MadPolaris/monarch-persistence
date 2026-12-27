#!/usr/bin/env node
/**
 * Deterministic Gate Step Accounting Helper (Zero npm deps, Node >= 18)
 *
 * Appends one structured JSONL step record per gate sub-step to MONARCH_GATE_STEPS_FILE.
 * Fail-closed: if writing the record fails, exits non-zero so accounting errors NEVER mask a gate pass.
 *
 * Failure kind classification rules (deterministic, never guesses):
 *   - ok === true -> failure_kind = null
 *   - tool-fault signatures (timeout rc 124/137/143, missing bin rc 126/127, JVM OOM, FIFO/broken pipe,
 *     Python/Node/grep crash, sbt abnormal exit) -> "tool_fault"
 *   - phase === "pre_gate_baseline" (and not tool_fault) -> "baseline"
 *   - deterministic finding signatures (FAIL [...], violation(s), *** FAILED ***, CRAP/MUTATION FAILED,
 *     scalafmt/scalafix/scapegoat/compile [error], MiMa incompatibilities, Z3 mismatch) -> "real"
 *   - otherwise -> "unknown"
 */

import fs from "node:fs";
import path from "node:path";

function parseArgs(argv) {
  const args = {};
  for (let i = 2; i < argv.length; i++) {
    const k = argv[i];
    if (k.startsWith("--") && i + 1 < argv.length) {
      args[k.slice(2)] = argv[++i];
    }
  }
  return args;
}

const TOOL_FAULT_RCS = new Set([124, 126, 127, 137, 143]);
const TOOL_FAULT_PATTERNS = [
  /java\.lang\.OutOfMemoryError/i,
  /NoClassDefFoundError|ClassNotFoundException/i,
  /Broken pipe|EPIPE|\bFIFO\b/i,
  /Traceback \(most recent call last\)/,
  /SyntaxError:|ReferenceError:|TypeError:/,
  /command not found|binary not found|No such file or directory/i,
  /grep error \(rc=/i,
  /Warm worker infra error/i,
  /ERROR \[(?:slice-traceability|gate-accounting)\]:/,
  /FAIL \[HYGIENE_BASELINE_MISSING\]/,
  /timed out after \d+|\[TIMEOUT after \d+s\]/i,
  /\bEACCES\b|\bENOENT\b/,
];

const REAL_FINDING_PATTERNS = [
  /^FAIL\s+\[/m,
  /^FAIL:/m,
  /\b\d+\s+(?:new\s+)?(?:contract alignment |traceability |hygiene |binding )?violation(?: group)?\(s\)/i,
  /\*\*\*\s+.*FAILED\s+\*\*\*/,
  /Tests:\s+succeeded\s+\d+,\s+failed\s+[1-9]\d*/i,
  /^\[FAIL\]/m,
  /^\s*-\s+\[ERROR\]/m,
  /CRAP.*FAIL|MUTATION.*FAIL|GATE FAILED/i,
  /found\s+[1-9]\d*\s+binary incompatibilit/i,
  /^\[error\]/m,
  /files? (?:are |must be )?not formatted/i,
  /(?:TS_)?HYGIENE_[A-Z_]+/,
  /\berror TS\d+:/,
  /\b\d+\s+problems?\s+\(\d+\s+errors?/,
];

function classifyFailure(rc, phase, output) {
  if (rc === 0) return null;
  if (/MUTATION_BASELINE_FAIL|BASELINE_FAIL\t|Baseline test execution FAILED/i.test(output)) {
    return "mutation_baseline_fail";
  }
  if (TOOL_FAULT_RCS.has(rc)) return "tool_fault";
  for (const re of TOOL_FAULT_PATTERNS) {
    if (re.test(output)) return "tool_fault";
  }
  if (phase === "pre_gate_baseline") return "baseline";
  for (const re of REAL_FINDING_PATTERNS) {
    if (re.test(output)) return "real";
  }
  return "unknown";
}

function countFindings(step, rc, failureKind, output) {
  if (rc === 0) return 0;
  if (failureKind === "tool_fault" || failureKind === "unknown") return null;

  // 1. Explicit "<N> ... violation(s)" / "violation group(s)" summary
  const violMatch = output.match(
    /(\d+)\s+(?:new\s+)?(?:hygiene\s+|contract alignment\s+|traceability\s+|binding\s+)?violation(?:\s+group)?\(s\)/i
  );
  if (violMatch) return Number(violMatch[1]);

  // 2. ScalaTest failed test count (sum across suites)
  const testFailMatches = [...output.matchAll(/Tests:\s+succeeded\s+\d+,\s+failed\s+(\d+)/gi)];
  if (testFailMatches.length > 0) {
    const totalFailed = testFailMatches.reduce((acc, m) => acc + Number(m[1]), 0);
    if (totalFailed > 0) return totalFailed;
  }

  // 3. CRAP / Scoverage gate violations
  if (step === "crap_scoverage_gate") {
    let total = 0;
    const methodMatch = output.match(/GATE FAILED:\s*(\d+)\s+method\(s\)\s+exceeded/i);
    if (methodMatch) total += Number(methodMatch[1]);
    if (/GATE FAILED:\s*Wave statement coverage/i.test(output)) total += 1;
    if (/GATE FAILED:\s*Wave branch coverage/i.test(output)) total += 1;
    if (total > 0) return total;
  }

  // 4. Mutation gate survived + compile errors
  if (step === "mutation_gate") {
    const surv = output.match(/Survived\s*[:=]\s*(\d+)/i);
    const cerr = output.match(/Compile\s+errors\s*[:=]\s*(\d+)/i) || output.match(/compileErrors\s*[:=]\s*(\d+)/i);
    if (surv || cerr) {
      return (surv ? Number(surv[1]) : 0) + (cerr ? Number(cerr[1]) : 0);
    }
  }

  // 5. EARS check-spec / strict-reject `- [ERROR]` diagnostic lines or `[FAIL]` lines
  const earsErrors = output.match(/^\s*-\s+\[ERROR\]/gm);
  if (earsErrors && earsErrors.length > 0) return earsErrors.length;
  const earsFails = output.match(/^\[FAIL\]/gm);
  if (earsFails && earsFails.length > 0) return earsFails.length;

  // 6. MiMa binary incompatibilities
  const mimaMatch = output.match(/found\s+(\d+)\s+binary incompatibilit/i);
  if (mimaMatch) return Number(mimaMatch[1]);

  // 7. grep_redlines: count forbidden match lines after "forbidden matches found:"
  if (step === "grep_redlines") {
    const idx = output.indexOf("forbidden matches found:");
    if (idx >= 0) {
      const hitLines = output
        .slice(idx + "forbidden matches found:".length)
        .split(/\r?\n/)
        .map((l) => l.trim())
        .filter((l) => l.length > 0 && !l.startsWith("PASS [") && !l.startsWith("==="));
      if (hitLines.length > 0) return hitLines.length;
    }
  }

  // 8. FAIL [label]: lines (z3 / redlines fallback)
  const failLabels = output.match(/^FAIL\s+\[/gm);
  if (failLabels && failLabels.length > 0) return failLabels.length;

  // 9. sbt / scalac / scalafmt / scalafix / scapegoat counts
  if (
    step === "scala_static_suite" ||
    step === "sbt_test_only" ||
    step === "sbt_clean_test_mima" ||
    step === "sbt_coverage_test"
  ) {
    const fmtMatch = output.match(/(\d+)\s+files?\s+(?:are\s+|must be\s+)?not formatted/i);
    if (fmtMatch) return Number(fmtMatch[1]);
    const scalacErrs = output.match(/\[error\]\s+(\d+)\s+errors?\s+found/i);
    if (scalacErrs) return Number(scalacErrs[1]);
    if (/\[error\]\s+one\s+error\s+found/i.test(output)) return 1;
    const errLines = output
      .split(/\r?\n/)
      .filter(
        (l) =>
          /^\[error\]\s+\S/.test(l) &&
          !/^\[error\]\s+\(.*\)\s+/.test(l) &&
          !/^\[error\]\s+Total time:/.test(l) &&
          !/^\[error\]\s+stack trace is suppressed/i.test(l)
      );
    if (errLines.length > 0) return errLines.length;
  }

  return null;
}

function main() {
  const args = parseArgs(process.argv);
  const outFile = args.out || process.env.MONARCH_GATE_STEPS_FILE;
  if (!outFile) {
    console.error("ERROR [gate-accounting]: --out or MONARCH_GATE_STEPS_FILE is required");
    process.exit(2);
  }
  const step = args.step;
  const tier = args.tier;
  const phase = args.phase || process.env.MONARCH_GATE_PHASE || "gate";
  const rc = Number(args.rc);
  const tsStart = args["ts-start"];
  const tsEnd = args["ts-end"];
  const elapsedSec = Number(args["elapsed-sec"]);
  const logPath = args["log-path"] || null;

  if (!step || !tier || Number.isNaN(rc) || Number.isNaN(elapsedSec)) {
    console.error("ERROR [gate-accounting]: missing required arguments (--step, --tier, --rc, --elapsed-sec)");
    process.exit(2);
  }

  let output = "";
  if (logPath && fs.existsSync(logPath)) {
    output = fs.readFileSync(logPath, "utf8");
  }

  const ok = rc === 0;
  const failureKind = classifyFailure(rc, phase, output);
  const record = {
    ts_start: tsStart || new Date().toISOString(),
    ts_end: tsEnd || new Date().toISOString(),
    elapsed_sec: Number(elapsedSec.toFixed(3)),
    tier,
    step,
    ok,
    rc,
    failure_kind: failureKind,
    findings_count: countFindings(step, rc, failureKind, output),
    log_path: logPath,
  };

  try {
    fs.mkdirSync(path.dirname(outFile), { recursive: true });
    fs.appendFileSync(outFile, JSON.stringify(record) + "\n", "utf8");
  } catch (err) {
    console.error(`ERROR [gate-accounting]: failed to append step record for '${step}' to ${outFile}: ${err.message}`);
    process.exit(1);
  }
}

main();
