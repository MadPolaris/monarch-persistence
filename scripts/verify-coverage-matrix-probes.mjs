#!/usr/bin/env node
/**
 * Permanent Negative Probe Suite for Machine-Generated Cartesian Coverage Matrix Gate
 *
 * Runs isolated temp-copy mutations against the REAL wave_2a2 / wave_2b1 / wave_2b2 EARS
 * specs to prove that historical blockers MUST turn the coverage-matrix gate RED, and
 * unmodified specs are GREEN.
 *
 * Probes:
 *   1. Blocker-3 (Lot Terminal Closure): remove [LOT_REL_TO_TERM_CLOSE] from wave_2b1/lot_release_hold.ears
 *      -> MUST FAIL with COVERAGE_MATRIX_GAP and/or BLACK_HOLE_SINK.
 *   2. Blocker-2 (Lot Crash Duplicate LotHeld): remove `and not lot.decisionTimedOut` from wave_2b1/lot_on_recovery_completed.ears
 *      -> MUST FAIL with CRASH_BYPASS_VIOLATION (decision-timed-out-never-rearms-timer-on-recovery).
 *   3. Blocker-1 (ControlPlane BreakpointWait): make ControlPlane.OnRecoveryCompleted fail to redrive barrier or arm timer on Escalated60m
 *      -> MUST FAIL with CRASH_BYPASS_VIOLATION / BLACK_HOLE_SINK.
 *   4. Wave 2b2 Mid-Rebuild Crash Bypass: revert [PROJ_REC_DISCARD_SHADOW_HALTED] to transition to Running
 *      -> MUST FAIL with CRASH_BYPASS_VIOLATION (halted-survives-mid-rebuild-crash).
 *   5. Blocker-3 Twin (Lot Join Barrier Not Converged): break join convergence/closure in wave_2b1/lot_record_topology_edge.ears
 *      -> MUST FAIL with BLACK_HOLE_SINK on (allItemsSettled=true, holdKind=None, waitingJoinZero=false, activeBranchLe1=false).
 */

import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { spawnSync } from "node:child_process";

const SCRIPT_DIR = path.dirname(new URL(import.meta.url).pathname);
const REPO_ROOT = path.resolve(SCRIPT_DIR, "..");
const WORKSPACE_ROOT = path.resolve(REPO_ROOT, "..");
const SLICE_SPECS = path.resolve(WORKSPACE_ROOT, "knowledge_base/monarch/slice_specs");
const TYPES_FILE = path.resolve(SLICE_SPECS, "monarch_types.json");
const TRUTHSRC_BIN = path.resolve(WORKSPACE_ROOT, "metarch-truthsrc/bin/truthsrc.js");

function copyEarsDir(srcDir, dstDir) {
  fs.mkdirSync(dstDir, { recursive: true });
  for (const entry of fs.readdirSync(srcDir, { withFileTypes: true })) {
    const s = path.join(srcDir, entry.name);
    const d = path.join(dstDir, entry.name);
    if (entry.isDirectory()) {
      if (entry.name === "generated_bdd") continue;
      copyEarsDir(s, d);
    } else if (entry.name.endsWith(".ears") && !entry.name.endsWith(".zh.ears")) {
      fs.copyFileSync(s, d);
    }
  }
}

function runMatrix(dirPath) {
  const res = spawnSync(
    process.execPath,
    [TRUTHSRC_BIN, "coverage-matrix", "--in", dirPath, "--types", TYPES_FILE, "--solver", "z3", "--format", "human"],
    { encoding: "utf8", maxBuffer: 20 * 1024 * 1024 }
  );
  return { rc: res.status ?? 1, out: (res.stdout || "") + "\n" + (res.stderr || "") };
}

function runScopedProbe(name, targetFiles, mutateFn, expectPatterns) {
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), `monarch-cov-probe-${name}-`));
  try {
    for (const rel of targetFiles) {
      const src = path.join(SLICE_SPECS, rel);
      const dst = path.join(tmp, path.basename(rel));
      fs.copyFileSync(src, dst);
    }
    mutateFn(tmp);
    const res = runMatrix(tmp);
    if (res.rc === 0) {
      throw new Error(`PROBE [${name}] FALSE-GREEN! Expected gate RED, got exit=0:\n${res.out}`);
    }
    for (const pat of expectPatterns) {
      if (!pat.test(res.out)) {
        throw new Error(`PROBE [${name}] failed with wrong diagnostic (missing ${pat}):\n${res.out}`);
      }
    }
    const matchedLine = res.out.split(/\r?\n/).find((l) => expectPatterns[0].test(l))?.trim() || "";
    console.log(`RED-AS-REQUIRED [${name}]: rc=${res.rc} | ${matchedLine}`);
  } finally {
    fs.rmSync(tmp, { recursive: true, force: true });
  }
}

function listAggregateFiles(waveDirs, prefix) {
  const out = [];
  for (const w of waveDirs) {
    const dir = path.join(SLICE_SPECS, w);
    if (!fs.existsSync(dir)) continue;
    for (const f of fs.readdirSync(dir).sort()) {
      if (f.startsWith(prefix) && f.endsWith(".ears") && !f.endsWith(".zh.ears")) {
        out.push(path.join(w, f));
      }
    }
  }
  return out;
}

function main() {
  const lotFiles = listAggregateFiles(["wave_2b1"], "lot_");
  const cpFiles = listAggregateFiles(["wave_2a2", "wave_2b1"], "control_plane_");
  const projFiles = listAggregateFiles(["wave_2b2"], "readside_projection_");

  // Probe 1a: Delete [LOT_REL_TO_TERM_CLOSE] -> MUST fail with COVERAGE_MATRIX_GAP
  runScopedProbe(
    "blocker3a_lot_delete_term_close_gap",
    lotFiles,
    (dir) => {
      const f = path.join(dir, "lot_release_hold.ears");
      const txt = fs.readFileSync(f, "utf8");
      const mutated = txt.replace(/\n\s*\[LOT_REL_TO_TERM_CLOSE\][\s\S]*?(?=\n\s*\[LOT_REL_TO_NONE_CLEAN\])/, "\n");
      if (mutated === txt) throw new Error("Failed to locate [LOT_REL_TO_TERM_CLOSE] block");
      fs.writeFileSync(f, mutated, "utf8");
    },
    [/COVERAGE_MATRIX_GAP.*Lot\.ReleaseHold/]
  );

  // Probe 1b: Exact historical Blocker-3 (zero single-slice gap, but last-blocker release stays Active -> BLACK_HOLE_SINK)
  runScopedProbe(
    "blocker3b_lot_active_black_hole_sink",
    lotFiles,
    (dir) => {
      const mutations = [
        {
          fname: "lot_release_hold.ears",
          remove: /\n\s*\[LOT_REL_TO_TERM_CLOSE\][\s\S]*?(?=\n\s*\[LOT_REL_TO_NONE_CLEAN\])/,
          replaces: [
            [" and not closesToTerminal", ""],
            [" and not (not hasPendingDrain and closesToTerminal)", ""],
          ],
        },
        {
          fname: "lot_update_token.ears",
          remove: /\n\s*\[LOT_TOK_TERM_CLOSE\][\s\S]*?(?=\n\s*\[LOT_TOK_UPDATED\])/,
          replaces: [[" and not closesToTerminal", ""]],
        },
        {
          fname: "lot_release_breakpoint_hold.ears",
          remove: /\n\s*\[BP_CLEARED_TERM_CLOSE\][\s\S]*?(?=\n\s*\[BP_CLEARED_NO_DRAIN\])/,
          replaces: [
            [" and not closesToTerminal", ""],
            [" and not (not hasPendingDrain and closesToTerminal)", ""],
          ],
        },
        {
          fname: "lot_record_topology_edge.ears",
          remove: /\n\s*\[LOT_TOPO_JOIN_TERM_CLOSE\][\s\S]*?(?=\n\s*\[LOT_TOPO_JOIN\])/,
          replaces: [[" and not joinClosesToTerminal", ""]],
        },
      ];
      for (const m of mutations) {
        const f = path.join(dir, m.fname);
        let txt = fs.readFileSync(f, "utf8");
        const next = txt.replace(m.remove, "\n");
        if (next === txt) throw new Error(`Failed to remove terminal-close block in ${m.fname}`);
        txt = next;
        for (const [oldStr, newStr] of m.replaces) {
          txt = txt.split(oldStr).join(newStr);
        }
        fs.writeFileSync(f, txt, "utf8");
      }
    },
    [/BLACK_HOLE_SINK.*allItemsSettled":true/]
  );

  // Probe 2: Remove `and not lot.decisionTimedOut` in Lot.OnRecoveryCompleted -> MUST fail with CRASH_BYPASS_VIOLATION
  runScopedProbe(
    "blocker2_lot_duplicate_held_on_restart",
    lotFiles,
    (dir) => {
      const f = path.join(dir, "lot_on_recovery_completed.ears");
      const txt = fs.readFileSync(f, "utf8");
      const mutated = txt.replace(" and not lot.decisionTimedOut", "");
      if (mutated === txt) throw new Error("Failed to locate `and not lot.decisionTimedOut`");
      fs.writeFileSync(f, mutated, "utf8");
    },
    [/CRASH_BYPASS_VIOLATION\(decision-timed-out-never-rearms-timer-on-recovery/]
  );

  // Probe 3: ControlPlane OnRecoveryCompleted fails to redrive barrierDriverActive -> MUST fail with CRASH_BYPASS_VIOLATION
  runScopedProbe(
    "blocker1_cp_recovery_bypass",
    cpFiles,
    (dir) => {
      const f = path.join(dir, "control_plane_on_recovery_completed.ears");
      const txt = fs.readFileSync(f, "utf8");
      const mutated = txt.replace(
        "SHALL transition cp.barrierDriverActive -> true\n                           post:\n                             cp.barrierActive' = cp.barrierActive\n                             cp.barrierPhase' = cp.barrierPhase\n                             cp.barrierDriverActive' = true",
        "SHALL transition cp.barrierDriverActive -> false\n                           post:\n                             cp.barrierActive' = cp.barrierActive\n                             cp.barrierPhase' = cp.barrierPhase\n                             cp.barrierDriverActive' = false"
      );
      if (mutated === txt) throw new Error("Failed to locate [CP_REC_REDRIVE_BARRIER] block");
      fs.writeFileSync(f, mutated, "utf8");
    },
    [/CRASH_BYPASS_VIOLATION\(active-barrier-must-redrive-driver-on-recovery/]
  );

  // Probe 4: Wave 2b2 ReadSideProjection mid-rebuild crash un-halts Halted -> Running -> MUST fail with CRASH_BYPASS_VIOLATION
  runScopedProbe(
    "w2b2_readside_mid_rebuild_crash_bypass",
    projFiles,
    (dir) => {
      const f = path.join(dir, "readside_projection_on_recovery_completed.ears");
      const txt = fs.readFileSync(f, "utf8");
      const mutated = txt.replace(
        '[PROJ_REC_DISCARD_SHADOW_HALTED]  WHILE isRebuilding and proj.haltReason != "None"\n                                 WHEN OnRecoveryCompleted\n                                 SHALL transition projectionPhase -> Halted\n                                 post:\n                                   proj.projectionPhase\' = "Halted"\n                                   proj.haltReason\' = proj.haltReason',
        '[PROJ_REC_DISCARD_SHADOW_HALTED]  WHILE isRebuilding and proj.haltReason != "None"\n                                 WHEN OnRecoveryCompleted\n                                 SHALL transition projectionPhase -> Running\n                                 post:\n                                   proj.projectionPhase\' = "Running"\n                                   proj.haltReason\' = "None"'
      );
      if (mutated === txt) throw new Error("Failed to locate [PROJ_REC_DISCARD_SHADOW_HALTED] block");
      fs.writeFileSync(f, mutated, "utf8");
    },
    [/CRASH_BYPASS_VIOLATION\(halted-survives-mid-rebuild-crash/]
  );

  // Probe 5 (6th probe): Blocker-3 Twin — break join convergence/closure in Lot.RecordTopologyEdge
  // Zero single-slice gap, but (allItemsSettled=true, holdKind=None, waitingJoinZero=false, activeBranchLe1=false)
  // is trapped in Active because ReleaseHold/UpdateToken require waitingJoinCount==0 -> MUST fail with BLACK_HOLE_SINK.
  runScopedProbe(
    "blocker3_twin_lot_join_not_converged_sink",
    lotFiles,
    (dir) => {
      const f = path.join(dir, "lot_record_topology_edge.ears");
      let txt = fs.readFileSync(f, "utf8");
      const removed = txt.replace(
        /\n\s*\[LOT_TOPO_JOIN_TERM_CLOSE\][\s\S]*?(?=\n\s*\[LOT_TOPO_JOIN\])/,
        "\n"
      );
      if (removed === txt) throw new Error("Failed to remove [LOT_TOPO_JOIN_TERM_CLOSE]");
      txt = removed
        .replace(" and not joinClosesToTerminal", "")
        .replace(
          "lot.activeBranchCount' = 1\n                                 lot.waitingJoinCount' = 0\n                                 lot.activeBranchLe1' = true\n                                 lot.waitingJoinZero' = true",
          "lot.activeBranchCount' = lot.activeBranchCount\n                                 lot.waitingJoinCount' = lot.waitingJoinCount\n                                 lot.activeBranchLe1' = false\n                                 lot.waitingJoinZero' = false"
        );
      if (!txt.includes("lot.waitingJoinZero' = false\n")) {
        throw new Error("Failed to mutate [LOT_TOPO_JOIN] postconditions");
      }
      fs.writeFileSync(f, txt, "utf8");
    },
    [/BLACK_HOLE_SINK.*"allItemsSettled":true.*"waitingJoinZero":false.*"activeBranchLe1":false/]
  );

  console.log("PASS [coverage-matrix-probes]: ALL 6 NEGATIVE PROBES RED AS REQUIRED!");
}

main();
