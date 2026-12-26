#!/usr/bin/env node
/**
 * Deterministic Technical Binding Verification Gate for Monarch Wave 2b2 (Zero npm deps, Node >= 18)
 *
 * Verifies alignment between:
 *   - knowledge_base/monarch/slice_specs/wave_2b2/wave_2b2.runtime-binding.json
 *   - knowledge_base/monarch/monarch_v0_4_p0_event_and_projection_contract.md
 *   - monarch-persistence/build.sbt
 *   - monarch-persistence/src/main/scala/net/imadz/monarch/persistence/readside/* (and monitor-ui/*)
 *
 * Usage:
 *   node scripts/verify-wave2b2-binding.mjs                           # strict fail-closed (fails if code targets missing)
 *   node scripts/verify-wave2b2-binding.mjs --allow-unimplemented-gaps # Stage 1 Spec Lock: passes schema/P0/build checks and reports unimplemented code gaps explicitly
 */

import fs from "node:fs";
import path from "node:path";

const SCRIPT_DIR = path.dirname(new URL(import.meta.url).pathname);
const PERSISTENCE_ROOT = path.resolve(SCRIPT_DIR, "..");
const WORKSPACE_ROOT = path.resolve(PERSISTENCE_ROOT, "..");
const BINDING_PATH = path.resolve(
  WORKSPACE_ROOT,
  "knowledge_base/monarch/slice_specs/wave_2b2/wave_2b2.runtime-binding.json"
);
const P0_PATH = path.resolve(
  WORKSPACE_ROOT,
  "knowledge_base/monarch/monarch_v0_4_p0_event_and_projection_contract.md"
);
const BUILD_SBT_PATH = path.resolve(PERSISTENCE_ROOT, "build.sbt");
const READSIDE_SRC_DIR = path.resolve(
  PERSISTENCE_ROOT,
  "src/main/scala/net/imadz/monarch/persistence/readside"
);
const READSIDE_QUERY_EARS_PATH = path.resolve(
  WORKSPACE_ROOT,
  "knowledge_base/monarch/slice_specs/wave_2b2/readside_api_query_endpoint.ears"
);
const MONITOR_UI_DIR = path.resolve(PERSISTENCE_ROOT, "monitor-ui");

const ALLOW_GAPS = process.argv.includes("--allow-unimplemented-gaps");

const FORBIDDEN_WORDS_RE = /\b(recipe|wafer|foup|etch|sftp|salary|fundcode|tenant|quota|prebatch|bank|fab)\b/i;

const REQUIRED_VIEWS = [
  "WorkOrderView",
  "LotView",
  "ControlPlaneView",
  "EquipmentAreaView",
  "TimelineView",
  "InvariantViolationView",
  "SplitMergeEdge",
];

const REQUIRED_ENDPOINTS = [
  "/monitor/health",
  "/monitor/snapshot",
  "/monitor/stream",
  "/monitor/work-orders/{id}",
  "/monitor/lots/{id}",
  "/monitor/lots/{id}/branches",
  "/monitor/areas/{id}",
  "/monitor/control-plane",
  "/monitor/timeline",
  "/monitor/violations",
  "/monitor/equipment/{id}/progress",
];

const failures = [];
const gaps = [];
const passed = [];

function fail(code, detail) {
  failures.push(`[${code}] ${detail}`);
}

function recordGap(code, detail) {
  gaps.push(`[GAP:${code}] ${detail}`);
}

function ok(label) {
  passed.push(label);
}

function readAllScalaFiles(dir) {
  if (!fs.existsSync(dir)) return [];
  const out = [];
  for (const entry of fs.readdirSync(dir, { withFileTypes: true }).sort((a, b) => a.name.localeCompare(b.name))) {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) out.push(...readAllScalaFiles(full));
    else if (entry.isFile() && entry.name.endsWith(".scala")) {
      out.push({ path: full, text: fs.readFileSync(full, "utf8") });
    }
  }
  return out;
}

function checkBindingStructure(binding, rawText) {
  if (binding.schemaVersion !== "monarch.wave2b2-technical-binding/v1") {
    fail("BINDING_SCHEMA_VERSION_INVALID", `Expected schemaVersion 'monarch.wave2b2-technical-binding/v1', got ${JSON.stringify(binding.schemaVersion)}`);
  }
  const requiredSections = [
    "runtimeStack",
    "runtime",
    "process",
    "readside",
    "api",
    "monitorUi",
    "spiSeamBindings",
    "configDefaults",
  ];
  for (const sec of requiredSections) {
    if (!binding[sec]) {
      fail("BINDING_MISSING_SECTION", `Missing required top-level section '${sec}'`);
    }
  }
  if (!["single-node", "clustered"].includes(binding.runtime?.deploymentTopology)) {
    fail("BINDING_INVALID_TOPOLOGY", `Invalid deploymentTopology: ${JSON.stringify(binding.runtime?.deploymentTopology)}`);
  }
  if (binding.process?.mainProcessRelationship?.writesToJournal !== false) {
    fail("BINDING_READSIDE_WRITE_FORBIDDEN", "process.mainProcessRelationship.writesToJournal MUST be false");
  }
  if (binding.process?.mainProcessRelationship?.holdsPrivateKeys !== false) {
    fail("BINDING_READSIDE_PRIVATE_KEY_FORBIDDEN", "process.mainProcessRelationship.holdsPrivateKeys MUST be false");
  }
  if (binding.monitorUi?.defaults?.breakpointAutoRelease !== false) {
    fail("BINDING_BREAKPOINT_AUTO_RELEASE_FORBIDDEN", "monitorUi.defaults.breakpointAutoRelease MUST be false");
  }
  const wordHit = rawText.match(FORBIDDEN_WORDS_RE);
  if (wordHit) {
    fail("BINDING_FORBIDDEN_BUSINESS_WORD", `Forbidden business word '${wordHit[0]}' found in wave_2b2.runtime-binding.json`);
  } else {
    ok("purity(0 forbidden business words)");
  }
}

function checkConfigDefaults(binding) {
  const defaults = binding.configDefaults;
  if (!Array.isArray(defaults) || defaults.length === 0) {
    fail("BINDING_DEFAULTS_EMPTY", "configDefaults must be a non-empty array");
    return;
  }
  const seenKeys = new Set();
  for (const item of defaults) {
    if (!item.configKey || typeof item.configKey !== "string") {
      fail("BINDING_DEFAULT_KEY_MISSING", `configDefaults entry missing configKey: ${JSON.stringify(item)}`);
      continue;
    }
    if (seenKeys.has(item.configKey)) {
      fail("BINDING_DEFAULT_KEY_DUPLICATE", `Duplicate configKey '${item.configKey}' in configDefaults`);
    }
    seenKeys.add(item.configKey);
    if (item.configurable !== true) {
      fail("BINDING_DEFAULT_NOT_CONFIGURABLE", `configKey '${item.configKey}' MUST have configurable: true (zero hardcoded defaults)`);
    }
    if (!item.provenance || typeof item.provenance !== "string" || !item.provenance.trim()) {
      fail("BINDING_DEFAULTS_NO_PROVENANCE", `configKey '${item.configKey}' missing provenance citation`);
    }
  }
  ok(`configDefaults(${defaults.length} keys, 100% configurable & provenance-cited)`);
}

function checkP0AndApiContract(binding) {
  const mvs = binding.readside?.materializedViews ?? [];
  const mvNames = new Set(mvs.map((v) => v.name));
  for (const reqView of REQUIRED_VIEWS) {
    if (!mvNames.has(reqView)) {
      fail("BINDING_P0_VIEW_MISSING", `Required P0 read view '${reqView}' missing from readside.materializedViews`);
    }
  }
  if (fs.existsSync(P0_PATH)) {
    const p0Text = fs.readFileSync(P0_PATH, "utf8");
    for (const reqView of REQUIRED_VIEWS) {
      if (!p0Text.includes(reqView)) {
        fail("BINDING_P0_DOC_DRIFT", `View '${reqView}' not found in P0 contract document ${P0_PATH}`);
      }
    }
  }
  ok(`materializedViews(${mvs.length}/7 P0 views aligned)`);

  const endpoints = binding.api?.endpoints ?? [];
  const epPaths = new Set();
  for (const ep of endpoints) {
    if (ep.method !== "GET") {
      fail("BINDING_API_WRITE_METHOD_FORBIDDEN", `Endpoint '${ep.path}' declares non-GET method '${ep.method}'; readside API MUST be GET-only`);
    }
    epPaths.add(ep.path);
  }
  for (const reqPath of REQUIRED_ENDPOINTS) {
    if (!epPaths.has(reqPath)) {
      fail("BINDING_API_ENDPOINT_MISSING", `Required 10+1 read-only endpoint '${reqPath}' missing from api.endpoints`);
    }
  }
  if (binding.api?.nonGetResponseStatus !== 405) {
    fail("BINDING_API_NON_GET_STATUS", `api.nonGetResponseStatus must be 405, got ${binding.api?.nonGetResponseStatus}`);
  }
  if (binding.api?.authz?.requiredRole !== "MonitorReadOnly") {
    fail("BINDING_API_AUTHZ_ROLE", `api.authz.requiredRole must be 'MonitorReadOnly', got ${binding.api?.authz?.requiredRole}`);
  }
  ok(`apiEndpoints(${endpoints.length}/11 GET-only + MonitorReadOnly)`);
}

function checkBindingToEarsPaginationParity(binding) {
  if (!fs.existsSync(READSIDE_QUERY_EARS_PATH)) {
    fail("BINDING_QUERY_EARS_MISSING", `ReadSideApi query EARS missing at ${READSIDE_QUERY_EARS_PATH}`);
    return;
  }
  const earsText = fs.readFileSync(READSIDE_QUERY_EARS_PATH, "utf8");
  const endpointToRouteKind = {
    health: "Health",
    snapshot: "Snapshot",
    workOrderById: "WorkOrderById",
    lotById: "LotById",
    lotBranches: "LotBranches",
    areaById: "AreaById",
    controlPlane: "ControlPlane",
    timeline: "Timeline",
    violations: "Violations",
  };
  const paginatedRoutes = [];
  const unpaginatedGlobalRoutes = [];
  for (const ep of binding.api?.endpoints ?? []) {
    const params = Array.isArray(ep.queryParams) ? ep.queryParams : [];
    const routeKind = endpointToRouteKind[ep.id];
    if (!routeKind) continue;
    if (params.includes("limit")) {
      paginatedRoutes.push(routeKind);
    } else if (["Health", "ControlPlane"].includes(routeKind)) {
      unpaginatedGlobalRoutes.push(routeKind);
    }
  }
  const pagedEntityMatch = earsText.match(/^\s*isPaginatedEntity\s*=\s*(.+?)\s+as\s+"/m);
  const pagedEntityExpr = pagedEntityMatch ? pagedEntityMatch[1] : "";
  const entityPaginated = paginatedRoutes.filter((r) => ["WorkOrderById", "AreaById", "LotBranches"].includes(r));
  for (const rk of entityPaginated) {
    if (!pagedEntityExpr.includes(`"${rk}"`)) {
      fail(
        "BINDING_EARS_PAGINATION_DRIFT",
        `Binding endpoint routeKind '${rk}' declares queryParams 'limit', but readside_api_query_endpoint.ears isPaginatedEntity omits "${rk}"`
      );
    }
  }
  const pagedGlobalMatch = earsText.match(/^\s*isPaginatedGlobal\s*=\s*(.+?)\s+as\s+"/m);
  const pagedGlobalExpr = pagedGlobalMatch ? pagedGlobalMatch[1] : "";
  const globalPaginated = paginatedRoutes.filter((r) => ["Snapshot", "Violations"].includes(r));
  for (const rk of globalPaginated) {
    if (!pagedGlobalExpr.includes(`"${rk}"`)) {
      fail(
        "BINDING_EARS_PAGINATION_DRIFT",
        `Binding endpoint routeKind '${rk}' declares queryParams 'limit', but readside_api_query_endpoint.ears isPaginatedGlobal omits "${rk}"`
      );
    }
  }
  const unpagedGlobalMatch = earsText.match(/^\s*isUnpaginatedGlobal\s*=\s*(.+?)\s+as\s+"/m);
  const unpagedGlobalExpr = unpagedGlobalMatch ? unpagedGlobalMatch[1] : "";
  for (const rk of unpaginatedGlobalRoutes) {
    if (!unpagedGlobalExpr.includes(`"${rk}"`)) {
      fail(
        "BINDING_EARS_UNPAGINATED_DRIFT",
        `Binding endpoint routeKind '${rk}' has no 'limit' queryParam, but readside_api_query_endpoint.ears isUnpaginatedGlobal omits "${rk}"`
      );
    }
    if (pagedGlobalExpr.includes(`"${rk}"`)) {
      fail(
        "BINDING_EARS_UNPAGINATED_MISCLASSIFIED",
        `Unpaginated binding routeKind '${rk}' must NOT appear in isPaginatedGlobal`
      );
    }
  }
  if (!/pageLimit\s*<=\s*0/.test(earsText)) {
    fail("BINDING_EARS_PAGE_LOWER_GUARD_MISSING", "readside_api_query_endpoint.ears missing lower-bound pagination guard (pageLimit <= 0)");
  }
  if (typeof binding.api?.limits?.maxPageLimit === "number" && !/pageLimit\s*>\s*api\.maxPageLimit/.test(earsText)) {
    fail("BINDING_EARS_PAGE_UPPER_GUARD_MISSING", "binding declares api.limits.maxPageLimit, but readside_api_query_endpoint.ears missing upper-bound guard (pageLimit > api.maxPageLimit)");
  }
  ok(`earsPaginationParity(entity=${entityPaginated.join("/")}, global=${globalPaginated.join("/")}, unpaged=${unpaginatedGlobalRoutes.join("/")}, maxPageLimit)`);
}

function checkBuildSbtAlignment(binding) {
  if (!fs.existsSync(BUILD_SBT_PATH)) {
    fail("BUILD_SBT_MISSING", `build.sbt not found at ${BUILD_SBT_PATH}`);
    return;
  }
  const sbt = fs.readFileSync(BUILD_SBT_PATH, "utf8");
  const stack = binding.runtimeStack ?? {};
  const scalaMatch = sbt.match(/scalaVersion\s*:=\s*"([^"]+)"/);
  if (!scalaMatch || scalaMatch[1] !== stack.scala) {
    fail("BINDING_SCALA_VERSION_MISMATCH", `binding.runtimeStack.scala='${stack.scala}' != build.sbt '${scalaMatch?.[1]}'`);
  }
  const akkaMatch = sbt.match(/val\s+akkaVersion\s*=\s*"([^"]+)"/);
  if (!akkaMatch || akkaMatch[1] !== stack.akka) {
    fail("BINDING_AKKA_VERSION_MISMATCH", `binding.runtimeStack.akka='${stack.akka}' != build.sbt '${akkaMatch?.[1]}'`);
  }
  const pbMatch = sbt.match(/"scalapb-runtime"\s*%\s*"([^"]+)"/);
  if (!pbMatch || pbMatch[1] !== stack.scalaPB) {
    fail("BINDING_SCALAPB_VERSION_MISMATCH", `binding.runtimeStack.scalaPB='${stack.scalaPB}' != build.sbt '${pbMatch?.[1]}'`);
  }
  if (stack.akkaPersistenceJdbc) {
    const jdbcMatch = sbt.match(/val\s+akkaPersistenceJdbcVersion\s*=\s*"([^"]+)"/);
    if (!jdbcMatch || jdbcMatch[1] !== stack.akkaPersistenceJdbc || !sbt.includes('"akka-persistence-jdbc"')) {
      fail("BINDING_AKKA_PERSISTENCE_JDBC_MISMATCH", `binding requires akka-persistence-jdbc ${stack.akkaPersistenceJdbc} in build.sbt`);
    }
  }
  if (stack.akkaProjectionJdbc) {
    const projMatch = sbt.match(/val\s+akkaProjectionVersion\s*=\s*"([^"]+)"/);
    if (!projMatch || projMatch[1] !== stack.akkaProjectionJdbc || !sbt.includes('"akka-projection-jdbc"')) {
      fail("BINDING_AKKA_PROJECTION_JDBC_MISMATCH", `binding requires akka-projection-jdbc ${stack.akkaProjectionJdbc} in build.sbt`);
    }
  }
  if (/sqlite-jdbc/i.test(sbt)) {
    fail("BINDING_RETIRED_SQLITE_DEPENDENCY", "sqlite-jdbc MUST be removed from build.sbt (replaced by Akka Persistence/Projection JDBC over H2/PostgreSQL)");
  }
  ok(`build.sbt(scala=${stack.scala}, akka=${stack.akka}, akkaPersistenceJdbc=${stack.akkaPersistenceJdbc}, akkaProjectionJdbc=${stack.akkaProjectionJdbc}, scalaPB=${stack.scalaPB})`);
}

function checkCodeAssemblyParity(binding) {
  const scalaFiles = readAllScalaFiles(READSIDE_SRC_DIR);
  if (scalaFiles.length === 0) {
    const msg = `readside Scala sources not yet implemented at ${path.relative(PERSISTENCE_ROOT, READSIDE_SRC_DIR)} (scheduled for W2b2-01/W2b2-02)`;
    if (ALLOW_GAPS) {
      recordGap("READSIDE_CODE_UNIMPLEMENTED", msg);
    } else {
      fail("BINDING_READSIDE_CODE_MISSING", msg);
    }
  } else {
    const combined = scalaFiles.map((f) => f.text).join("\n");
    // 1. Akka Projection JDBC + H2/PostgreSQL wiring check (zero retired SQLite code)
    if (/\bsqlite\b/i.test(combined)) {
      fail(
        "BINDING_RETIRED_SQLITE_CODE",
        "Retired SQLite reference detected in readside Scala sources; use Akka Projection JDBC + JdbcReadSideStore (H2/PostgreSQL)"
      );
    }
    const hasAkkaProjectionJdbc = /JdbcProjection\.exactlyOnce/.test(combined) && /EventSourcedProvider\.eventsByTag/.test(combined);
    if ((binding.readside?.store?.dialect === "h2-jdbc" || binding.readside?.store?.dialect === "postgresql") && !hasAkkaProjectionJdbc) {
      fail(
        "BINDING_AKKA_PROJECTION_JDBC_MISSING",
        "binding declares h2-jdbc/postgresql, but no JdbcProjection.exactlyOnce + EventSourcedProvider.eventsByTag found in readside Scala code"
      );
    }
    // 2. SPI source files declared in spiSeamBindings exist
    for (const seam of binding.spiSeamBindings ?? []) {
      const abs = path.resolve(PERSISTENCE_ROOT, seam.sourceFile);
      if (!fs.existsSync(abs)) {
        if (ALLOW_GAPS && seam.sourceFile.endsWith("ReadSideHttpRoutes.scala")) {
          recordGap("SPI_SOURCE_UNIMPLEMENTED", `SPI seam '${seam.id}' target '${seam.sourceFile}' not yet implemented (scheduled for W2b2-02)`);
        } else {
          fail("BINDING_SPI_SOURCE_MISSING", `SPI seam '${seam.id}' declares sourceFile '${seam.sourceFile}' which does not exist`);
        }
      }
    }
    // 3. Static route paths present in readside code when HTTP routes exist
    const httpFile = path.resolve(READSIDE_SRC_DIR, "ReadSideHttpRoutes.scala");
    if (fs.existsSync(httpFile)) {
      const httpText = fs.readFileSync(httpFile, "utf8");
      const staticPrefixes = [
        "/monitor/health",
        "/monitor/snapshot",
        "/monitor/stream",
        "/monitor/work-orders",
        "/monitor/lots",
        "/monitor/areas",
        "/monitor/control-plane",
        "/monitor/timeline",
        "/monitor/violations",
        "/monitor/equipment",
      ];
      for (const pfx of staticPrefixes) {
        if (!httpText.includes(pfx)) {
          fail("BINDING_HTTP_ROUTE_MISSING_IN_CODE", `Declared route prefix '${pfx}' not found in ReadSideHttpRoutes.scala`);
        }
      }
      if (!httpText.includes("text/event-stream")) {
        fail("BINDING_SSE_CONTENT_TYPE_MISSING", "ReadSideHttpRoutes.scala missing 'text/event-stream' SSE content type");
      }
      if (!httpText.includes("snapshot-required")) {
        fail("BINDING_SSE_GAP_EVENT_MISSING", "ReadSideHttpRoutes.scala missing 'snapshot-required' SSE gap event");
      }
      ok("readsideHttpRoutes(10+1 route prefixes + SSE content-type/gap event)");
    } else if (ALLOW_GAPS) {
      recordGap("READSIDE_HTTP_UNIMPLEMENTED", "ReadSideHttpRoutes.scala not yet implemented (scheduled for W2b2-02)");
    } else {
      fail("BINDING_HTTP_ROUTES_MISSING", "ReadSideHttpRoutes.scala not found");
    }
    ok(`readsideScala(${scalaFiles.length} files checked)`);
  }

  // Monitor UI static directory check
  if (!fs.existsSync(path.join(MONITOR_UI_DIR, "package.json"))) {
    const msg = "monitor-ui/package.json not yet implemented (scheduled for W2b2-04)";
    if (ALLOW_GAPS) {
      recordGap("MONITOR_UI_UNIMPLEMENTED", msg);
    } else {
      fail("BINDING_MONITOR_UI_MISSING", msg);
    }
  } else {
    ok("monitorUi(package.json present)");
  }
}

function main() {
  if (!fs.existsSync(BINDING_PATH)) {
    fail("BINDING_FILE_MISSING", `Technical binding not found at ${BINDING_PATH}`);
    reportAndExit();
    return;
  }
  const rawText = fs.readFileSync(BINDING_PATH, "utf8");
  let binding;
  try {
    binding = JSON.parse(rawText);
  } catch (err) {
    fail("BINDING_JSON_INVALID", `Failed to parse ${BINDING_PATH}: ${err.message}`);
    reportAndExit();
    return;
  }

  checkBindingStructure(binding, rawText);
  checkConfigDefaults(binding);
  checkP0AndApiContract(binding);
  checkBindingToEarsPaginationParity(binding);
  checkBuildSbtAlignment(binding);
  checkCodeAssemblyParity(binding);

  reportAndExit();
}

function reportAndExit() {
  if (gaps.length > 0) {
    for (const g of gaps) {
      console.log(g);
    }
  }
  if (failures.length === 0) {
    const gapNote = gaps.length > 0 ? ` (${gaps.length} registered unimplemented gap(s))` : "";
    console.log(`PASS [wave2b2-binding]: ${passed.join(", ")}${gapNote}`);
    process.exit(0);
  }
  console.error(`FAIL [wave2b2-binding]: ${failures.length} violation(s):`);
  for (const f of failures) {
    console.error(`  - ${f}`);
  }
  process.exit(1);
}

main();
