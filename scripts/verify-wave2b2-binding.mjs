#!/usr/bin/env node
/**
 * Deterministic Technical Binding Verification Gate for Monarch Wave 2b2 (Zero npm deps, Node >= 18)
 *
 * Verifies alignment between:
 *   - knowledge_base/monarch/slice_specs/wave_2b2/wave_2b2.runtime-binding.json
 *   - knowledge_base/monarch/monarch_v0_4_p0_event_and_projection_contract.md
 *   - monarch-persistence/build.sbt
 *   - monarch-persistence/src/main/resources/{reference.conf,jdbc-persistence-reference.conf,sql/*}
 *   - monarch-persistence/db/migrations/001..004 (column-by-column parity with official Akka 5.1.0 & 1.2.5 DDL)
 *   - monarch-persistence/src/main/scala/net/imadz/monarch/persistence/readside/* (and monitor-ui/*)
 *
 * Usage:
 *   node scripts/verify-wave2b2-binding.mjs                           # strict fail-closed (fails if any code target missing)
 *   node scripts/verify-wave2b2-binding.mjs --allow-unimplemented-gaps # permits ONLY gaps explicitly registered in binding.registeredUnimplementedGaps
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
const buildSbtFlagIdx = process.argv.indexOf("--build-sbt");
const BUILD_SBT_PATH =
  buildSbtFlagIdx >= 0 && process.argv[buildSbtFlagIdx + 1]
    ? path.resolve(process.argv[buildSbtFlagIdx + 1])
    : path.resolve(PERSISTENCE_ROOT, "build.sbt");
const REFERENCE_CONF_PATH = path.resolve(PERSISTENCE_ROOT, "src/main/resources/reference.conf");
const JDBC_REF_CONF_PATH = path.resolve(PERSISTENCE_ROOT, "src/main/resources/jdbc-persistence-reference.conf");
const MIGRATIONS_DIR = path.resolve(PERSISTENCE_ROOT, "db/migrations");
const SQL_RES_DIR = path.resolve(PERSISTENCE_ROOT, "src/main/resources/sql");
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

// Official akka-persistence-jdbc 5.1.0 PostgreSQL columns (schema/postgres/postgres-create-schema.sql)
const OFFICIAL_AKKA_PERSISTENCE_5_1_0_COLUMNS = {
  event_journal: [
    "ordering BIGSERIAL",
    "persistence_id VARCHAR(255) NOT NULL",
    "sequence_number BIGINT NOT NULL",
    "deleted BOOLEAN DEFAULT FALSE NOT NULL",
    "writer VARCHAR(255) NOT NULL",
    "write_timestamp BIGINT",
    "adapter_manifest VARCHAR(255)",
    "event_ser_id INTEGER NOT NULL",
    "event_ser_manifest VARCHAR(255) NOT NULL",
    "event_payload BYTEA NOT NULL",
    "meta_ser_id INTEGER",
    "meta_ser_manifest VARCHAR(255)",
    "meta_payload BYTEA",
  ],
  event_tag: [
    "event_id BIGINT",
    "tag VARCHAR(256)",
  ],
  snapshot: [
    "persistence_id VARCHAR(255) NOT NULL",
    "sequence_number BIGINT NOT NULL",
    "created BIGINT NOT NULL",
    "snapshot_ser_id INTEGER NOT NULL",
    "snapshot_ser_manifest VARCHAR(255) NOT NULL",
    "snapshot_payload BYTEA NOT NULL",
    "meta_ser_id INTEGER",
    "meta_ser_manifest VARCHAR(255)",
    "meta_payload BYTEA",
  ],
};

// Official akka-projection-jdbc 1.2.5 PostgresDialect columns
const OFFICIAL_AKKA_PROJECTION_1_2_5_COLUMNS = {
  akka_projection_offset_store: [
    "projection_name VARCHAR(255) NOT NULL",
    "projection_key VARCHAR(255) NOT NULL",
    "current_offset VARCHAR(255) NOT NULL",
    "manifest VARCHAR(4) NOT NULL",
    "mergeable BOOLEAN NOT NULL",
    "last_updated BIGINT NOT NULL",
  ],
  akka_projection_management: [
    "projection_name VARCHAR(255) NOT NULL",
    "projection_key VARCHAR(255) NOT NULL",
    "paused BOOLEAN NOT NULL",
    "last_updated BIGINT NOT NULL",
  ],
};

const REQUIRED_READSIDE_TABLES = [
  "monarch_rs_projection_meta",
  "monarch_rs_work_order_view",
  "monarch_rs_lot_view",
  "monarch_rs_control_plane_view",
  "monarch_rs_equipment_area_view",
  "monarch_rs_timeline_view",
  "monarch_rs_invariant_violation_view",
  "monarch_rs_split_merge_edge",
  "monarch_rs_branch_view",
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

function normalizeSql(s) {
  return s.replace(/--[^\n]*/g, "").replace(/\s+/g, " ").trim().toUpperCase();
}

function extractTableBody(sqlText, tableName) {
  const cleaned = sqlText.replace(/--[^\n]*/g, "");
  const re = new RegExp(
    `CREATE\\s+TABLE\\s+(?:IF\\s+NOT\\s+EXISTS\\s+)?(?:[a-zA-Z0-9_]+\\.)?${tableName}\\s*\\(([\\s\\S]*?)\\)\\s*;`,
    "i"
  );
  const m = cleaned.match(re);
  return m ? m[1] : null;
}

function verifyTableColumns(sqlText, sourceLabel, expectedTables) {
  for (const [tableName, columns] of Object.entries(expectedTables)) {
    const body = extractTableBody(sqlText, tableName);
    if (!body) {
      fail("BINDING_DDL_TABLE_MISSING", `${sourceLabel} missing CREATE TABLE definition for '${tableName}'`);
      continue;
    }
    const normBody = normalizeSql(body);
    for (const colDef of columns) {
      const normCol = normalizeSql(colDef);
      if (!normBody.includes(normCol)) {
        fail(
          "BINDING_DDL_COLUMN_DRIFT",
          `${sourceLabel} table '${tableName}' missing exact official column definition '${colDef}'`
        );
      }
    }
  }
}

function checkBindingStructure(binding, rawText) {
  if (binding.schemaVersion !== "monarch.wave2b2-technical-binding/v1") {
    fail("BINDING_SCHEMA_VERSION_INVALID", `Expected schemaVersion 'monarch.wave2b2-technical-binding/v1', got ${JSON.stringify(binding.schemaVersion)}`);
  }
  const requiredSections = [
    "runtimeStack",
    "runtime",
    "journal",
    "referenceCheck",
    "registeredUnimplementedGaps",
    "process",
    "readside",
    "api",
    "monitorUi",
    "spiSeamBindings",
    "configDefaults",
  ];
  for (const sec of requiredSections) {
    if (!binding[sec]) {
      fail("BINDING_MISSING_SECTION", `Missing required top-level section '${sec}' (fail-closed)`);
    }
  }
  if (!["single-node", "clustered"].includes(binding.runtime?.deploymentTopology)) {
    fail("BINDING_INVALID_TOPOLOGY", `Invalid deploymentTopology: ${JSON.stringify(binding.runtime?.deploymentTopology)}`);
  }
  if (binding.runtime?.sqlDialect !== "postgresql") {
    fail("BINDING_PROD_DIALECT_NOT_POSTGRESQL", `runtime.sqlDialect MUST be 'postgresql' in production, got ${JSON.stringify(binding.runtime?.sqlDialect)}`);
  }
  if (binding.readside?.store?.dialect !== "postgresql") {
    fail("BINDING_READSIDE_DIALECT_NOT_POSTGRESQL", `readside.store.dialect MUST be 'postgresql' in production, got ${JSON.stringify(binding.readside?.store?.dialect)}`);
  }
  if (binding.runtimeStack?.readSideStoreDefault !== "postgresql") {
    fail("BINDING_STACK_DEFAULT_NOT_POSTGRESQL", `runtimeStack.readSideStoreDefault MUST be 'postgresql', got ${JSON.stringify(binding.runtimeStack?.readSideStoreDefault)}`);
  }
  if (/:5432\b/.test(rawText)) {
    fail("BINDING_HARDCODED_PG_PORT", "Hardcoded PostgreSQL port ':5432' found in wave_2b2.runtime-binding.json; MUST be env-injected");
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

function checkJournalAndReferenceCheck(binding) {
  const j = binding.journal;
  if (j) {
    if (j.storageEngine !== "postgresql") {
      fail("BINDING_JOURNAL_ENGINE", `journal.storageEngine MUST be 'postgresql', got ${JSON.stringify(j.storageEngine)}`);
    }
    if (j.plugin !== "akka-persistence-jdbc" || j.pluginVersion !== binding.runtimeStack?.akkaPersistenceJdbc) {
      fail("BINDING_JOURNAL_PLUGIN", "journal.plugin must be akka-persistence-jdbc aligned with runtimeStack.akkaPersistenceJdbc");
    }
    if (j.serialization !== "protobuf-only") {
      fail("BINDING_JOURNAL_SERIALIZATION", "journal.serialization MUST be 'protobuf-only' (R-22)");
    }
    if (j.connectionPool?.sharedDbName !== "slick" || !j.connectionPool?.isolatedFromProjectionPool) {
      fail("BINDING_JOURNAL_POOL", "journal.connectionPool must use shared Slick pool isolated from projection pool");
    }
    if (j.ddlPolicy !== "pre-provisioned-migration-scripts-only") {
      fail("BINDING_JOURNAL_DDL_POLICY", "journal.ddlPolicy MUST be 'pre-provisioned-migration-scripts-only'");
    }
    if (!j.backupPolicy?.mechanism || !j.backupPolicy?.runbookPath) {
      fail("BINDING_JOURNAL_BACKUP_MISSING", "journal.backupPolicy must declare mechanism and runbookPath");
    }
    ok(`journal(postgresql, ${j.databaseTopology}, shared-slick-pool)`);
  }

  const rc = binding.referenceCheck;
  if (!rc) {
    fail("BINDING_REFERENCE_CHECK_MISSING", "Mandatory top-level 'referenceCheck' section is missing (fail-closed)");
    return;
  }
  if (!Array.isArray(rc.pluginsInspected) || rc.pluginsInspected.length < 4) {
    fail("BINDING_REFCHECK_PLUGINS", "referenceCheck.pluginsInspected must list inspected Akka/JDBC/driver plugins");
  }
  if (!Array.isArray(rc.supportedDialects) || !rc.supportedDialects.some((d) => /postgresql/i.test(d))) {
    fail("BINDING_REFCHECK_DIALECTS", "referenceCheck.supportedDialects must include postgresql");
  }
  if (!Array.isArray(rc.exactlyOncePreconditions) || rc.exactlyOncePreconditions.length < 3) {
    fail("BINDING_REFCHECK_EXACTLY_ONCE", "referenceCheck.exactlyOncePreconditions must document same-DB/same-TX, pool alignment, and single watermark");
  }
  if (!rc.frameworkOwnershipBoundary || typeof rc.frameworkOwnershipBoundary.handlerResponsibility !== "string" || typeof rc.frameworkOwnershipBoundary.frameworkResponsibility !== "string") {
    fail("BINDING_REFCHECK_FRAMEWORK_OWNERSHIP", "referenceCheck.frameworkOwnershipBoundary must explicitly lock R-24 handlerResponsibility vs frameworkResponsibility");
  }
  const exemplarIds = new Set();
  if (!Array.isArray(rc.goldenExemplars) || rc.goldenExemplars.length === 0) {
    fail("BINDING_REFCHECK_EXEMPLARS_MISSING", "referenceCheck.goldenExemplars must point to existing single-source golden references");
  } else {
    for (const ex of rc.goldenExemplars) {
      if (ex.id) exemplarIds.add(ex.id);
      const target = path.resolve(PERSISTENCE_ROOT, ex.path);
      if (!fs.existsSync(target)) {
        fail("BINDING_EXEMPLAR_PATH_MISSING", `referenceCheck.goldenExemplars '${ex.id}' path does not exist: ${ex.path}`);
      }
    }
  }
  if (!Array.isArray(rc.registeredCompileLibraries) || rc.registeredCompileLibraries.length === 0) {
    fail("BINDING_REGISTERED_LIBS_MISSING", "referenceCheck.registeredCompileLibraries[] is required to fail-closed on unregistered build.sbt dependencies (R-25)");
  }
  if (!Array.isArray(rc.enforcedDecisions) || rc.enforcedDecisions.length < 3) {
    fail("BINDING_REFCHECK_DECISIONS_MISSING", "referenceCheck.enforcedDecisions[] with checkerId pointers is required (fail-closed)");
  } else {
    for (const dec of rc.enforcedDecisions) {
      if (!dec.id || !dec.decision || !Array.isArray(dec.rulesOut) || !dec.checkerId) {
        fail("BINDING_DECISION_MALFORMED", `enforcedDecisions entry missing id/decision/rulesOut/checkerId: ${JSON.stringify(dec)}`);
      }
      if (!Array.isArray(dec.candidatesInspected) || dec.candidatesInspected.length === 0 || !dec.handwrittenScopeCap || !dec.exemplarRef || !exemplarIds.has(dec.exemplarRef)) {
        fail(
          "BINDING_DECISION_MISSING_SELECTION_FIELDS",
          `enforcedDecision '${dec.id}' must declare candidatesInspected[], handwrittenScopeCap, and a valid exemplarRef in goldenExemplars[] (R-25)`
        );
      }
    }
  }
  if (!Array.isArray(rc.handwrittenScope) || rc.handwrittenScope.length < 2) {
    fail("BINDING_REFCHECK_HANDWRITTEN_SCOPE", "referenceCheck.handwrittenScope must bound handwritten code to fold/validator");
  }
  const hasSingleSlotDecision = Array.isArray(rc.architecturalDecisions) &&
    rc.architecturalDecisions.some((d) => d.id === "DEC-SINGLE-SLOT-REBUILD-2026-12-27" && typeof d.rationale === "string" && d.rationale.trim().length > 20);
  if (!hasSingleSlotDecision) {
    fail("BINDING_REFCHECK_SINGLE_SLOT_DECISION", "referenceCheck.architecturalDecisions must register DEC-SINGLE-SLOT-REBUILD-2026-12-27 with rationale");
  }
  if (!rc.h2LocalFastProfile?.compileScopeRationale) {
    fail("BINDING_REFCHECK_H2_RATIONALE", "referenceCheck.h2LocalFastProfile.compileScopeRationale is required");
  }
  ok(`referenceCheck(${rc.pluginsInspected.length} plugins, exactlyOnce preconditions, single-slot rebuild decision)`);
}

function checkReferenceConfAndMigrations(binding) {
  if (!fs.existsSync(REFERENCE_CONF_PATH)) {
    fail("BINDING_REFERENCE_CONF_MISSING", "src/main/resources/reference.conf missing");
  } else {
    const refConf = fs.readFileSync(REFERENCE_CONF_PATH, "utf8");
    if (!/include\s+"jdbc-persistence-reference\.conf"/.test(refConf)) {
      fail("BINDING_JDBC_CONF_NOT_INCLUDED", 'reference.conf MUST directly include "jdbc-persistence-reference.conf"');
    }
  }
  if (!fs.existsSync(JDBC_REF_CONF_PATH)) {
    fail("BINDING_JDBC_CONF_MISSING", "src/main/resources/jdbc-persistence-reference.conf missing");
  } else {
    const jdbcConf = fs.readFileSync(JDBC_REF_CONF_PATH, "utf8");
    if (/:5432\b/.test(jdbcConf) || /password\s*=\s*"[^"$]+"/i.test(jdbcConf)) {
      fail("BINDING_JDBC_CONF_HARDCODED_SECRET_OR_PORT", "jdbc-persistence-reference.conf MUST NOT hardcode ':5432' or literal passwords");
    }
    for (const token of [
      'use-shared-db = "slick"',
      "${?MONARCH_PG_URL}",
      "${?MONARCH_PG_USER}",
      "${?MONARCH_PG_PASSWORD}",
      "blocking-jdbc-dispatcher.thread-pool-executor.fixed-pool-size = ${monarch.readside.jdbc.projectionPoolMaxSize}",
    ]) {
      if (!jdbcConf.includes(token)) {
        fail("BINDING_JDBC_CONF_TOKEN_MISSING", `jdbc-persistence-reference.conf missing required config token: ${token}`);
      }
    }
    ok("jdbcConf(included, env-injected, shared-slick, dispatcher==projectionPool)");
  }

  // Verify pre-provision migration scripts & column-by-column parity with official 5.1.0 & 1.2.5 DDL
  const requiredMigrations = [
    "001_create_schemas.sql",
    "002_akka_persistence_jdbc_5_1_0_pg.sql",
    "003_akka_projection_jdbc_1_2_5_pg.sql",
    "004_monarch_readside_tables_pg.sql",
  ];
  for (const f of requiredMigrations) {
    const abs = path.join(MIGRATIONS_DIR, f);
    if (!fs.existsSync(abs)) {
      fail("BINDING_MIGRATION_MISSING", `Required pre-provision PostgreSQL migration missing: db/migrations/${f}`);
    }
  }
  const mig002 = path.join(MIGRATIONS_DIR, "002_akka_persistence_jdbc_5_1_0_pg.sql");
  if (fs.existsSync(mig002)) {
    const sql002 = fs.readFileSync(mig002, "utf8");
    verifyTableColumns(sql002, "db/migrations/002_akka_persistence_jdbc_5_1_0_pg.sql", OFFICIAL_AKKA_PERSISTENCE_5_1_0_COLUMNS);
    if (!/event_journal_ordering_idx/i.test(sql002) || !/fk_event_journal/i.test(sql002)) {
      fail("BINDING_DDL_INDEX_OR_FK_MISSING", "002_akka_persistence_jdbc_5_1_0_pg.sql missing event_journal_ordering_idx or fk_event_journal");
    }
  }
  const resPg = path.join(SQL_RES_DIR, "akka_persistence_postgres.sql");
  if (fs.existsSync(resPg)) {
    verifyTableColumns(fs.readFileSync(resPg, "utf8"), "src/main/resources/sql/akka_persistence_postgres.sql", OFFICIAL_AKKA_PERSISTENCE_5_1_0_COLUMNS);
  }
  const mig003 = path.join(MIGRATIONS_DIR, "003_akka_projection_jdbc_1_2_5_pg.sql");
  if (fs.existsSync(mig003)) {
    const sql003 = fs.readFileSync(mig003, "utf8");
    verifyTableColumns(sql003, "db/migrations/003_akka_projection_jdbc_1_2_5_pg.sql", OFFICIAL_AKKA_PROJECTION_1_2_5_COLUMNS);
    if (!/projection_name_index/i.test(sql003)) {
      fail("BINDING_DDL_PROJECTION_INDEX_MISSING", "003_akka_projection_jdbc_1_2_5_pg.sql missing projection_name_index");
    }
  }
  const resProj = path.join(SQL_RES_DIR, "akka_projection_offset.sql");
  if (fs.existsSync(resProj)) {
    verifyTableColumns(fs.readFileSync(resProj, "utf8"), "src/main/resources/sql/akka_projection_offset.sql", OFFICIAL_AKKA_PROJECTION_1_2_5_COLUMNS);
  }
  const mig004 = path.join(MIGRATIONS_DIR, "004_monarch_readside_tables_pg.sql");
  if (fs.existsSync(mig004)) {
    const sql004 = fs.readFileSync(mig004, "utf8");
    for (const t of REQUIRED_READSIDE_TABLES) {
      if (!new RegExp(`CREATE\\s+TABLE\\s+IF\\s+NOT\\s+EXISTS\\s+monarch_readside\\.${t}\\b`, "i").test(sql004)) {
        fail("BINDING_READSIDE_MIGRATION_TABLE_MISSING", `004_monarch_readside_tables_pg.sql missing monarch_readside.${t}`);
      }
    }
  }
  ok("migrations(001..004 present, official 5.1.0 & 1.2.5 column-by-column DDL parity verified)");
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
      fail("BINDING_EARS_PAGINATION_DRIFT", `Binding endpoint routeKind '${rk}' declares queryParams 'limit', but readside_api_query_endpoint.ears isPaginatedEntity omits "${rk}"`);
    }
  }
  const pagedGlobalMatch = earsText.match(/^\s*isPaginatedGlobal\s*=\s*(.+?)\s+as\s+"/m);
  const pagedGlobalExpr = pagedGlobalMatch ? pagedGlobalMatch[1] : "";
  const globalPaginated = paginatedRoutes.filter((r) => ["Snapshot", "Violations"].includes(r));
  for (const rk of globalPaginated) {
    if (!pagedGlobalExpr.includes(`"${rk}"`)) {
      fail("BINDING_EARS_PAGINATION_DRIFT", `Binding endpoint routeKind '${rk}' declares queryParams 'limit', but readside_api_query_endpoint.ears isPaginatedGlobal omits "${rk}"`);
    }
  }
  const unpagedGlobalMatch = earsText.match(/^\s*isUnpaginatedGlobal\s*=\s*(.+?)\s+as\s+"/m);
  const unpagedGlobalExpr = unpagedGlobalMatch ? unpagedGlobalMatch[1] : "";
  for (const rk of unpaginatedGlobalRoutes) {
    if (!unpagedGlobalExpr.includes(`"${rk}"`)) {
      fail("BINDING_EARS_UNPAGINATED_DRIFT", `Binding endpoint routeKind '${rk}' has no 'limit' queryParam, but readside_api_query_endpoint.ears isUnpaginatedGlobal omits "${rk}"`);
    }
    if (pagedGlobalExpr.includes(`"${rk}"`)) {
      fail("BINDING_EARS_UNPAGINATED_MISCLASSIFIED", `Unpaginated binding routeKind '${rk}' must NOT appear in isPaginatedGlobal`);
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
  const checkVal = (regex, expected, code, label) => {
    const m = sbt.match(regex);
    if (!m || m[1] !== expected) {
      fail(code, `binding.runtimeStack.${label}='${expected}' != build.sbt '${m?.[1]}'`);
    }
  };
  checkVal(/scalaVersion\s*:=\s*"([^"]+)"/, stack.scala, "BINDING_SCALA_VERSION_MISMATCH", "scala");
  checkVal(/val\s+akkaVersion\s*=\s*"([^"]+)"/, stack.akka, "BINDING_AKKA_VERSION_MISMATCH", "akka");
  checkVal(/"scalapb-runtime"\s*%\s*"([^"]+)"/, stack.scalaPB, "BINDING_SCALAPB_VERSION_MISMATCH", "scalaPB");
  checkVal(/val\s+akkaPersistenceJdbcVersion\s*=\s*"([^"]+)"/, stack.akkaPersistenceJdbc, "BINDING_AKKA_PERSISTENCE_JDBC_MISMATCH", "akkaPersistenceJdbc");
  checkVal(/val\s+akkaProjectionVersion\s*=\s*"([^"]+)"/, stack.akkaProjectionJdbc, "BINDING_AKKA_PROJECTION_JDBC_MISMATCH", "akkaProjectionJdbc");
  checkVal(/val\s+postgresDriverVersion\s*=\s*"([^"]+)"/, stack.postgresqlDriver, "BINDING_PG_DRIVER_VERSION_MISMATCH", "postgresqlDriver");
  checkVal(/val\s+hikariCpVersion\s*=\s*"([^"]+)"/, stack.hikariCp, "BINDING_HIKARI_VERSION_MISMATCH", "hikariCp");
  checkVal(/val\s+h2Version\s*=\s*"([^"]+)"/, stack.h2LocalFastProfile, "BINDING_H2_VERSION_MISMATCH", "h2LocalFastProfile");
  checkVal(/val\s+testcontainersVersion\s*=\s*"([^"]+)"/, stack.testcontainersPostgres, "BINDING_TESTCONTAINERS_VERSION_MISMATCH", "testcontainersPostgres");
  if (stack.playFramework) {
    checkVal(/val\s+playVersion\s*=\s*"([^"]+)"/, stack.playFramework, "BINDING_PLAY_VERSION_MISMATCH", "playFramework");
  }
  if (/sqlite-jdbc/i.test(sbt)) {
    fail("BINDING_RETIRED_SQLITE_DEPENDENCY", "sqlite-jdbc MUST be removed from build.sbt (replaced by Akka Persistence/Projection JDBC over PostgreSQL/H2)");
  }
  // R-25: fail-closed if ANY Compile-scope library in root build.sbt libraryDependencies is unregistered in referenceCheck.registeredCompileLibraries
  const registeredLibs = new Set(binding.referenceCheck?.registeredCompileLibraries ?? []);
  const rootDepsIdx = sbt.lastIndexOf("libraryDependencies ++=");
  if (rootDepsIdx >= 0 && registeredLibs.size > 0) {
    const rootDepsBlock = sbt.slice(rootDepsIdx);
    const depLines = rootDepsBlock.split(/\r?\n/);
    for (const line of depLines) {
      if (/%\s*Test\b/.test(line)) continue;
      const m = line.match(/"[^"]+"\s*%{1,2}\s*"([^"]+)"\s*%/);
      if (m && !registeredLibs.has(m[1])) {
        fail(
          "BINDING_UNREGISTERED_COMPILE_DEPENDENCY",
          `Unregistered Compile dependency '${m[1]}' found in build.sbt! Per R-25, communicate with Barry first and register it in wave_2b2.runtime-binding.json#referenceCheck.registeredCompileLibraries.`
        );
      }
    }
  }
  ok(`build.sbt(scala=${stack.scala}, akka=${stack.akka}, pg=${stack.postgresqlDriver}, hikari=${stack.hikariCp}, testcontainers=${stack.testcontainersPostgres}, ${registeredLibs.size} registered Compile libs)`);
}

function isGapExplicitlyRegistered(binding, artifactRelPath) {
  const registered = Array.isArray(binding.registeredUnimplementedGaps) ? binding.registeredUnimplementedGaps : [];
  return registered.find((g) => g.artifact === artifactRelPath && g.targetSlice && g.reason);
}

function checkCodeAssemblyParity(binding) {
  const scalaFiles = readAllScalaFiles(READSIDE_SRC_DIR);
  if (scalaFiles.length === 0) {
    fail("BINDING_READSIDE_CODE_MISSING", `readside Scala sources missing at ${path.relative(PERSISTENCE_ROOT, READSIDE_SRC_DIR)}`);
    return;
  }

  const combined = scalaFiles.map((f) => f.text).join("\n");
  const stripScalaComments = (src) => src.replace(/\/\*[\s\S]*?\*\//g, "").replace(/\/\/[^\n]*/g, "");
  const combinedCode = stripScalaComments(combined);
  if (/\bsqlite\b/i.test(combinedCode)) {
    fail("BINDING_RETIRED_SQLITE_CODE", "Retired SQLite reference detected in readside Scala sources");
  }
  if (/class\s+ReadSideProjectionRunner\b/.test(combinedCode)) {
    fail("BINDING_DUAL_PRODUCTION_PATH", "Polling ReadSideProjectionRunner MUST NOT exist in src/main/scala (sole production path is MonarchJdbcProjection.exactlyOnce)");
  }
  const projFile = path.resolve(READSIDE_SRC_DIR, "MonarchJdbcProjection.scala");
  if (fs.existsSync(projFile)) {
    const projCode = stripScalaComments(fs.readFileSync(projFile, "utf8"));
    if (/state\.lastGlobalSeq\s*\+\s*1L?/.test(projCode)) {
      fail("BINDING_SYNTHETIC_WATERMARK_FORBIDDEN", "MonarchJdbcProjection.scala MUST NOT fabricate state.lastGlobalSeq + 1; use real Akka Sequence(ordering) offset");
    }
    if (!/HandlerRecoveryStrategy\.fail/.test(projCode)) {
      fail("BINDING_PROJECTION_FAIL_CLOSED_RECOVERY_MISSING", "MonarchJdbcProjection.scala MUST configure HandlerRecoveryStrategy.fail (R-24)");
    }
    if (/\bsession\.(?:commit|rollback|close)\s*\(\s*\)/.test(projCode) || /\.currentEventsByTag\s*\(/.test(projCode)) {
      fail("BINDING_PROJECTION_FRAMEWORK_FIGHT", "MonarchJdbcProjection.scala MUST NOT manually commit/rollback/close session in handler or hand-roll currentEventsByTag replay (R-24)");
    }
  }
  if (/\b(?:INSERT\s+INTO|UPDATE|DELETE\s+FROM)\s+(?:[a-zA-Z0-9_]+\.)?akka_projection_(?:offset_store|management)\b/i.test(combinedCode)) {
    fail("BINDING_MANUAL_OFFSET_DML_FORBIDDEN", "readside/ Scala code MUST NOT execute manual DML on akka_projection_offset_store/management (owned 100% by Akka Projection, R-24)");
  }
  if (/\bReentrantLock\b/.test(combinedCode)) {
    fail("BINDING_READSIDE_JVM_CONCURRENCY_CRUTCH", "readside/ Scala code MUST NOT use JVM ReentrantLock crutches (R-24)");
  }
  if (/\bBlueGreenSlot\b|\bmonarch_rs_active_slot\b/.test(combinedCode)) {
    fail("BINDING_READSIDE_DUAL_SLOT_FORBIDDEN", "readside/ Scala code MUST remain single-slot per Barry 2026-12-27 decision (no BlueGreenSlot / monarch_rs_active_slot)");
  }

  // Positive-presence & negative-absence enforcement for binding.referenceCheck.enforcedDecisions[]
  let enforcedCount = 0;
  let advisoryCount = 0;
  for (const dec of binding.referenceCheck?.enforcedDecisions ?? []) {
    if (dec.checkerId === "advisory") {
      advisoryCount++;
      continue;
    }
    enforcedCount++;
    let targetCode = combinedCode;
    if (dec.targetArtifact) {
      const targetAbs = path.resolve(PERSISTENCE_ROOT, dec.targetArtifact);
      if (!fs.existsSync(targetAbs)) {
        const reg = isGapExplicitlyRegistered(binding, dec.targetArtifact);
        if (ALLOW_GAPS && reg) {
          recordGap(reg.id, `${dec.id} -> ${dec.targetArtifact} [${reg.targetSlice}] (${reg.reason})`);
          continue;
        }
        fail(
          "BINDING_REQUIRED_ARTIFACT_MISSING",
          `enforcedDecision '${dec.id}' requires artifact '${dec.targetArtifact}' (not present and no allowed gap)`
        );
        continue;
      }
      targetCode = stripScalaComments(fs.readFileSync(targetAbs, "utf8"));
    }
    for (const reqSym of dec.requiredSymbols ?? []) {
      if (!targetCode.includes(reqSym)) {
        fail(
          "BINDING_REQUIRED_SYMBOL_MISSING",
          `enforcedDecision '${dec.id}' requires symbol '${reqSym}' in non-comment readside/ src/main/scala code (checker=${dec.checkerId})`
        );
      }
    }
    for (const banSym of dec.bannedSymbols ?? []) {
      if (targetCode.includes(banSym)) {
        fail(
          "BINDING_BANNED_SYMBOL_PRESENT",
          `enforcedDecision '${dec.id}' forbids symbol '${banSym}' in readside/ src/main/scala code (checker=${dec.checkerId})`
        );
      }
    }
  }
  ok(`enforcedDecisions(${enforcedCount} machine-enforced, ${advisoryCount} advisory, ${(binding.referenceCheck?.goldenExemplars ?? []).length} golden exemplars verified)`);
  const hasAkkaProjectionJdbc = /JdbcProjection\.exactlyOnce/.test(combined) && /EventSourcedProvider\.eventsByTag/.test(combined);
  if (!hasAkkaProjectionJdbc) {
    fail("BINDING_AKKA_PROJECTION_JDBC_MISSING", "No JdbcProjection.exactlyOnce + EventSourcedProvider.eventsByTag found in readside Scala code");
  }

  // SPI source files declared in spiSeamBindings
  for (const seam of binding.spiSeamBindings ?? []) {
    const abs = path.resolve(PERSISTENCE_ROOT, seam.sourceFile);
    if (!fs.existsSync(abs)) {
      const reg = isGapExplicitlyRegistered(binding, seam.sourceFile);
      if (ALLOW_GAPS && reg) {
        recordGap(reg.id, `${seam.id} -> ${seam.sourceFile} [${reg.targetSlice}] (${reg.reason})`);
      } else {
        fail("BINDING_SPI_SOURCE_MISSING", `SPI seam '${seam.id}' declares unregistered missing sourceFile '${seam.sourceFile}'`);
      }
    }
  }

  // HTTP routes check
  const httpRel = "src/main/scala/net/imadz/monarch/persistence/readside/ReadSideHttpRoutes.scala";
  const httpFile = path.resolve(PERSISTENCE_ROOT, httpRel);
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
  } else {
    const reg = isGapExplicitlyRegistered(binding, httpRel);
    if (ALLOW_GAPS && reg) {
      recordGap(reg.id, `${httpRel} [${reg.targetSlice}]`);
    } else {
      fail("BINDING_HTTP_ROUTES_MISSING", `${httpRel} not found (and not explicitly permitted)`);
    }
  }
  ok(`readsideScala(${scalaFiles.length} files, single-path exactlyOnce, single Akka Sequence watermark)`);

  // Monitor UI check
  const uiRel = "monitor-ui/package.json";
  if (!fs.existsSync(path.resolve(PERSISTENCE_ROOT, uiRel))) {
    const reg = isGapExplicitlyRegistered(binding, uiRel);
    if (ALLOW_GAPS && reg) {
      recordGap(reg.id, `${uiRel} [${reg.targetSlice}]`);
    } else {
      fail("BINDING_MONITOR_UI_MISSING", `${uiRel} not found (and not explicitly permitted)`);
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
  checkJournalAndReferenceCheck(binding);
  checkReferenceConfAndMigrations(binding);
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
    const gapNote = gaps.length > 0 ? ` (${gaps.length} explicitly registered gap(s))` : "";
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
