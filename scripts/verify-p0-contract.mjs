#!/usr/bin/env node
/**
 * Deterministic P0 Contract & Event-Registry Verifier for Monarch 0.4.0 (Zero npm dependencies, Node >= 18)
 *
 * Enforces single-source alignment between:
 *   - knowledge_base/monarch/monarch_v0_4_p0_event_and_projection_contract.md
 *   - monarch-persistence/src/main/scala/.../EquipmentHostState.scala (and future v0.4 aggregate event files)
 *   - Sealed Wave 2 execution plan §4.2-§4.4 invariants, lanes, U-3 events, and DTO fields
 *
 * Exit 0 iff all P0 contract invariants pass; exit 1 with exact diagnostics otherwise.
 */

import fs from "node:fs";
import path from "node:path";

const SCRIPT_DIR = path.dirname(new URL(import.meta.url).pathname);
const PERSISTENCE_ROOT = path.resolve(SCRIPT_DIR, "..");
const WORKSPACE_ROOT = path.resolve(PERSISTENCE_ROOT, "..");

const P0_PATH = path.resolve(WORKSPACE_ROOT, "knowledge_base/monarch/monarch_v0_4_p0_event_and_projection_contract.md");
const TYPES_PATH = path.resolve(WORKSPACE_ROOT, "knowledge_base/monarch/slice_specs/monarch_types.json");
const V4_PERSISTENCE_ROOT = path.resolve(PERSISTENCE_ROOT, "src/main/scala/net/imadz/monarch/persistence");
const V4_SUBPACKAGES = ["equipment", "controlplane", "workorder", "lot", "slice"];

// Events explicitly scheduled for Wave 2b1 / Wave 2b3 in P0 §2 (auto-cleared once implemented in *State.scala).
const OPTIONAL_2B1_CP_EVENTS = new Set(["cp.BreakpointWaitEscalated.v1"]);
const OPTIONAL_2B3_EM_EVENTS = new Set([
  "area.AreaMaintenanceDrainStarted.v1",
  "area.AreaMaintenanceResumed.v1",
]);

const AGGREGATE_PREFIX = {
  WorkOrder: "wo",
  Lot: "lot",
  EquipmentManager: "area",
  EquipmentHost: "host",
  ControlPlane: "cp",
};

function discoverImplementedStateFiles() {
  const discovered = [];
  for (const sub of V4_SUBPACKAGES) {
    const dir = path.join(V4_PERSISTENCE_ROOT, sub);
    if (!fs.existsSync(dir)) continue;
    for (const entry of fs.readdirSync(dir, { withFileTypes: true }).sort((a, b) => a.name.localeCompare(b.name))) {
      if (!entry.isFile() || !entry.name.endsWith("State.scala")) continue;
      const aggName = entry.name.slice(0, -"State.scala".length);
      const prefix = AGGREGATE_PREFIX[aggName];
      if (!prefix) continue;
      const isHost = aggName === "EquipmentHost";
      discovered.push({
        aggName,
        label: entry.name,
        scalaPath: path.join(dir, entry.name),
        objectName: `${aggName}Event`,
        traitRegex: isHost ? "Host[A-Za-z0-9_]*Event" : `${aggName}Event`,
        prefix,
        toCanonical: isHost ? canonicalHostEventName : (n) => `${prefix}.${n}.v1`,
        optionalEvents:
          aggName === "ControlPlane"
            ? OPTIONAL_2B1_CP_EVENTS
            : aggName === "EquipmentManager"
              ? OPTIONAL_2B3_EM_EVENTS
              : new Set(),
      });
    }
  }
  return discovered;
}

const CANONICAL_LANES = new Set(["PHYSICAL", "JUDGMENT", "CONTROL"]);

const failures = [];
function fail(code, detail) {
  failures.push(`[${code}] ${detail}`);
}

function readRequired(filePath, label) {
  if (!fs.existsSync(filePath)) {
    fail("MISSING_FILE", `${label} not found at ${filePath}`);
    return null;
  }
  return fs.readFileSync(filePath, "utf8");
}

function splitMarkdownRow(line) {
  const cells = [];
  let cur = "";
  let inCode = false;
  for (let i = 0; i < line.length; i++) {
    const ch = line[i];
    if (ch === "\\" && line[i + 1] === "|") {
      cur += "|";
      i++;
      continue;
    }
    if (ch === "`") {
      inCode = !inCode;
      cur += ch;
      continue;
    }
    if (ch === "|" && !inCode) {
      cells.push(cur.trim());
      cur = "";
      continue;
    }
    cur += ch;
  }
  cells.push(cur.trim());
  // Strip leading and trailing empty cells from outer pipes
  if (cells.length >= 2 && cells[0] === "" && cells[cells.length - 1] === "") {
    return cells.slice(1, -1);
  }
  return cells;
}

function parseP0EventRows(p0Text) {
  const sec2Match = p0Text.match(/##\s+2\.[\s\S]*?(?=\n##\s+3\.)/);
  if (!sec2Match) {
    fail("P0_STRUCTURE", "Cannot locate section '## 2.' in P0 contract document.");
    return [];
  }
  const lines = sec2Match[0].split(/\r?\n/);
  const rows = [];
  for (const line of lines) {
    if (!line.trim().startsWith("|")) continue;
    const cells = splitMarkdownRow(line);
    if (cells.length < 7) continue;
    if (!/^\d+$/.test(cells[0])) continue; // skip header & separator
    rows.push({
      seq: Number(cells[0]),
      aggregate: cells[1].replace(/`/g, ""),
      eventCell: cells[2],
      schemaVersion: cells[3],
      wave: cells[4],
      description: cells.slice(5, -1).join(" | "),
      laneCell: cells[cells.length - 1],
    });
  }
  return rows;
}

function extractEventNames(cell) {
  const matches = cell.match(/[a-z]+\.[A-Za-z0-9_]+\.v\d+/g);
  return matches ? matches : [];
}

function extractLanes(cell) {
  const tokens = cell
    .replace(/`/g, "")
    .split(/[/|,]/)
    .map((s) => s.trim())
    .filter(Boolean);
  return tokens;
}

function extractObjectScalaEvents(scalaText, objectName, traitRegex) {
  const objIdx = scalaText.indexOf(`object ${objectName}`);
  if (objIdx < 0) return [];
  const braceStart = scalaText.indexOf("{", objIdx);
  if (braceStart < 0) return [];
  let depth = 0;
  let objEnd = scalaText.length;
  for (let i = braceStart; i < scalaText.length; i++) {
    if (scalaText[i] === "{") depth++;
    else if (scalaText[i] === "}") {
      depth--;
      if (depth === 0) {
        objEnd = i;
        break;
      }
    }
  }
  const subTraits = new Set();
  const subRe = new RegExp(`sealed\\s+trait\\s+([A-Za-z0-9_]+)\\s+extends\\s+${traitRegex}\\b`, "g");
  let sm;
  while ((sm = subRe.exec(scalaText)) !== null) {
    subTraits.add(sm[1]);
  }
  const effectiveTraitPattern =
    subTraits.size > 0 ? `(?:${traitRegex}|${[...subTraits].join("|")})` : traitRegex;
  const body = scalaText.slice(braceStart, objEnd);
  const events = [];
  const re = new RegExp(
    `final\\s+case\\s+class\\s+([A-Za-z0-9_]+)\\s*\\([^)]*\\)\\s*extends\\s+${effectiveTraitPattern}\\b`,
    "g"
  );
  let m;
  while ((m = re.exec(body)) !== null) {
    events.push(m[1]);
  }
  return events;
}

function canonicalHostEventName(scalaName) {
  const stripped = scalaName.startsWith("Host") ? scalaName.slice(4) : scalaName;
  return `host.${stripped}.v1`;
}

function verifyCodeAggregateAlignment(label, scalaPath, objectName, traitRegex, prefix, toCanonical, registrySet, optionalSet = new Set()) {
  if (!fs.existsSync(scalaPath)) {
    fail("MISSING_FILE", `${label} not found at ${scalaPath}`);
    return { count: 0, total: registrySet.size, optionalMissing: 0 };
  }
  const text = fs.readFileSync(scalaPath, "utf8");
  const scalaEvents = extractObjectScalaEvents(text, objectName, traitRegex);
  if (scalaEvents.length === 0) {
    fail("CODE_SCAN_EMPTY", `No ${objectName} case classes found in ${path.basename(scalaPath)}.`);
    return { count: 0, total: registrySet.size, optionalMissing: 0 };
  }
  const codeSet = new Set(scalaEvents.map(toCanonical));
  for (const ev of codeSet) {
    if (!registrySet.has(ev)) {
      fail("P0_MISSING_CODE_EVENT", `Scala ${objectName} maps to '${ev}', which is NOT registered in P0 §2.`);
    }
  }
  let optionalMissing = 0;
  for (const ev of registrySet) {
    if (!codeSet.has(ev)) {
      if (optionalSet.has(ev)) {
        optionalMissing++;
      } else {
        fail("P0_ORPHAN_CODE_EVENT", `P0 §2 registers '${ev}', which has no matching ${objectName} in ${path.basename(scalaPath)}.`);
      }
    }
  }
  return { count: scalaEvents.length, total: registrySet.size, optionalMissing };
}

function main() {
  const p0Text = readRequired(P0_PATH, "P0 contract document");
  const discoveredAggs = discoverImplementedStateFiles();
  if (!p0Text) {
    reportAndExit();
    return;
  }
  if (discoveredAggs.length === 0) {
    fail("NO_IMPLEMENTED_AGGREGATES", `No *State.scala files discovered under ${V4_PERSISTENCE_ROOT}/{${V4_SUBPACKAGES.join(",")}}.`);
    reportAndExit();
    return;
  }

  const rows = parseP0EventRows(p0Text);
  if (rows.length === 0) {
    fail("P0_EMPTY_REGISTRY", "No versioned event rows parsed from P0 §2.");
  }

  // Rule 1: One versioned event per row, strictly unique
  const seenEvents = new Map();
  const registryByPrefix = new Map();

  for (const row of rows) {
    const names = extractEventNames(row.eventCell);
    if (names.length === 0) {
      fail("P0_ROW_NO_EVENT", `Row #${row.seq} has no versioned event name (<prefix>.<Event>.v<N>): ${row.eventCell}`);
    } else if (names.length > 1) {
      fail(
        "P0_MULTI_EVENT_ROW",
        `Row #${row.seq} packs ${names.length} events into one row (${names.join(", ")}); each versioned event MUST occupy its own row.`
      );
    }
    for (const ev of names) {
      if (seenEvents.has(ev)) {
        fail("P0_DUPLICATE_EVENT", `Duplicate event '${ev}' in rows #${seenEvents.get(ev)} and #${row.seq}.`);
      } else {
        seenEvents.set(ev, row.seq);
      }
      const pfx = ev.split(".")[0];
      if (!registryByPrefix.has(pfx)) registryByPrefix.set(pfx, new Set());
      registryByPrefix.get(pfx).add(ev);
    }

    // Rule 4a: Canonical timeline lane vocabulary in §2
    const lanes = extractLanes(row.laneCell);
    if (lanes.length === 0) {
      fail("P0_MISSING_LANE", `Row #${row.seq} (${names.join(",")}) has empty lane.`);
    }
    for (const lane of lanes) {
      if (!CANONICAL_LANES.has(lane)) {
        fail(
          "P0_NON_CANONICAL_LANE",
          `Row #${row.seq} (${names.join(",")}) uses non-canonical lane '${lane}'; Plan §4.4 canonical 3-lane set is {PHYSICAL, JUDGMENT, CONTROL}.`
        );
      }
    }
  }

  // Rule 2: Auto-discovered 1:1 coverage between every implemented *State.scala and P0 §2 (zero hardcoded whitelist)
  const aggSummaries = [];
  for (const agg of discoveredAggs) {
    const regSet = registryByPrefix.get(agg.prefix) || new Set();
    const res = verifyCodeAggregateAlignment(
      agg.label,
      agg.scalaPath,
      agg.objectName,
      agg.traitRegex,
      agg.prefix,
      agg.toCanonical,
      regSet,
      agg.optionalEvents
    );
    const optNote = res.optionalMissing > 0 ? ` + ${res.optionalMissing} deferred` : "";
    aggSummaries.push(`${agg.aggName}(${res.count}/${res.total - res.optionalMissing}${optNote})`);
  }

  // Rule 2b: 3-way alignment with Tier-1 EARS symbol table (monarch_types.json)
  let typesAlignedCount = 0;
  if (fs.existsSync(TYPES_PATH)) {
    const typesJson = JSON.parse(fs.readFileSync(TYPES_PATH, "utf8"));
    for (const [aggName, aggDef] of Object.entries(typesJson.aggregates ?? {})) {
      if (aggDef && (aggDef.role === "readside" || aggDef.role === "ui")) {
        const forbiddenEvents = aggDef.events ?? [];
        if (forbiddenEvents.length > 0) {
          fail(
            "READSIDE_FORBIDDEN_JOURNAL_EVENT",
            `monarch_types.json (${aggName}, role=${aggDef.role}) MUST NOT emit journal events (found: ${forbiddenEvents.join(", ")}).`
          );
        }
        continue;
      }
      const prefix = AGGREGATE_PREFIX[aggName];
      if (!prefix) {
        fail("TYPES_UNKNOWN_AGGREGATE", `monarch_types.json declares unknown aggregate '${aggName}'.`);
        continue;
      }
      const declaredEvents = new Set((aggDef.events ?? []).map((e) => `${prefix}.${e}.v1`));
      const p0AggEvents = new Set([...seenEvents.keys()].filter((e) => e.startsWith(`${prefix}.`)));
      for (const ev of declaredEvents) {
        if (!p0AggEvents.has(ev)) {
          fail("TYPES_ORPHAN_EVENT", `monarch_types.json (${aggName}) declares '${ev}' which is NOT in P0 §2.`);
        }
      }
      for (const ev of p0AggEvents) {
        if (!declaredEvents.has(ev)) {
          fail("TYPES_MISSING_EVENT", `P0 §2 registers '${ev}' which is missing from monarch_types.json (${aggName}.events).`);
        }
      }
      typesAlignedCount += declaredEvents.size;
    }
  }

  // Rule 3: Wave 2a2 finalized U-3 ControlPlane events present in P0 §2
  const requiredU3Events = ["cp.ExcludedAreaRejoined.v1"];
  for (const reqEv of requiredU3Events) {
    if (!seenEvents.has(reqEv)) {
      fail("P0_MISSING_U3_EVENT", `Finalized U-3 ControlPlane event '${reqEv}' (Plan §4.2) is missing from P0 §2.`);
    }
  }
  if (!seenEvents.has("cp.RotationSuperseded.v1") && !seenEvents.has("cp.RotationBarrierSuperseded.v1")) {
    fail(
      "P0_MISSING_U3_EVENT",
      "Finalized U-3 ControlAdmin emergency upward-jump event ('cp.RotationSuperseded.v1') is missing from P0 §2."
    );
  }

  // Rule 4b: TimelineView DTO lane declaration in §4.3 matches canonical 3-lane set
  const timelineLine = p0Text.split(/\r?\n/).find((l) => l.includes("`TimelineView`") || l.includes("`lane`（"));
  if (timelineLine && (timelineLine.includes("WORKORDER") || timelineLine.includes("EQUIPMENT"))) {
    fail(
      "P0_TIMELINE_DTO_LANE_DRIFT",
      "P0 §4.3 TimelineView lane enum uses WORKORDER/LOT/EQUIPMENT instead of canonical Plan §4.4 {PHYSICAL, JUDGMENT, CONTROL}."
    );
  }

  // Rule 5: Required DTO fields & §5 6-must-fix / I-1..I-10 completeness against Plan §4.2-§4.4
  const sec4Match = p0Text.match(/##\s+4\.[\s\S]*?(?=\n##\s+5\.)/);
  const sec4 = sec4Match ? sec4Match[0] : "";
  const requiredDtoFields = [
    ["correlationId", "ProjectionEnvelope (Plan §4.4 /monitor/timeline filter)"],
    ["feederBlockedBy", "WorkOrderView (Plan §4.3 W2b1-T1)"],
    ["excludedAreas", "ControlPlaneView (Plan §4.2 U-3)"],
    ["maxIssuedExpiresAt", "ControlPlaneView (Plan §4.2 U-3)"],
  ];
  for (const [field, owner] of requiredDtoFields) {
    if (!sec4.includes(field)) {
      fail("P0_MISSING_DTO_FIELD", `Required DTO field '${field}' for ${owner} is missing from P0 §4.`);
    }
  }

  const sec51Match = p0Text.match(/###\s+5\.1[\s\S]*?(?=\n###\s+5\.2)/);
  const sec51 = sec51Match ? sec51Match[0] : "";
  if (!sec51.includes("HistorySummary")) {
    fail("P0_MISSING_MUST_FIX", "P0 §5.1 (6 必改) omits 'HistorySummary 时刻与时间线同源生成' (Plan §4.4 W2b2-T3).");
  }

  const sec52Match = p0Text.match(/###\s+5\.2[\s\S]*$/);
  const sec52 = sec52Match ? sec52Match[0] : "";
  const requiredInvariants = [
    ["拆合守恒", /拆合守恒|活路件数|终态路件数/],
    ["跨工单不改 lotId / PB 行和", /跨工单.*lotId|PB\s*行和/i],
    ["判定点无超时默认成功", /判定点.*默认成功|无超时默认成功/],
    ["激活幂等与终态无复活", /激活幂等|终态无复活|墓碑/],
  ];
  for (const [label, regex] of requiredInvariants) {
    if (!regex.test(sec52)) {
      fail("P0_MISSING_INVARIANT", `P0 §5.2 (I-1..I-10) omits Plan §4.4 required invariant: ${label}.`);
    }
  }

  reportAndExit(rows.length, seenEvents.size, aggSummaries, typesAlignedCount);
}

function reportAndExit(
  rowCount = 0,
  eventCount = 0,
  aggSummaries = [],
  typesAlignedCount = 0
) {
  if (failures.length === 0) {
    console.log(
      `PASS [p0-contract]: ${rowCount} rows, ${eventCount} unique versioned events, ${aggSummaries.join(" + ")} & ${typesAlignedCount} EARS types.json events aligned, canonical lanes & U-3/I-1..I-10/DTOs OK.`
    );
    process.exit(0);
  }
  console.error(`FAIL [p0-contract]: ${failures.length} contract alignment violation(s) found:`);
  for (const f of failures) {
    console.error(`  - ${f}`);
  }
  process.exit(1);
}

main();
