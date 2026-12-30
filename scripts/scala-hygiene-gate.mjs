#!/usr/bin/env node
/**
 * Deterministic Fail-Closed Scala Static Hygiene Gate (21-Point Plain FP + R-21 + R-22 Enforcer)
 *
 * Enforces 12 static categories beyond WartRemover / Scapegoat / Scalafix / Scalafmt:
 *   Zero-tolerance rules (NEVER baseline-exempted):
 *     1. HYGIENE_UNTYPED_JSON_OR_ANY               - Jackson DOM (JsonNode/ObjectNode/ArrayNode/ObjectMapper), Map[_, Any|Object], or raw JsValue/JsObject lookups outside *Codec/*JsonCodecs (R-21)
 *     2. HYGIENE_DUPLICATE_PROJECTION_EVENT_MIRROR - Mirror *ProjectionEvent / *ReadSideEvent ADTs in readside/ (R-22)
 *     3. HYGIENE_SQL_STRING_CONCAT                 - SQL/PRAGMA string interpolation (s"DELETE FROM $t", s"PRAGMA ...=$v") (Rule 21 / OWASP)
 *     4. HYGIENE_PRAGMA_HARDCODE                   - Hardcoded PRAGMA journal_mode/synchronous/busy_timeout literals in Scala code (Rule 21)
 *     5. HYGIENE_FABRICATED_MAX_DEFAULT            - Fabricated Long.MaxValue/Int.MaxValue fallbacks or silent identityHandler unknown-event pass-through (Rules 7, 10)
 *     6. HYGIENE_PROJECTION_FRAMEWORK_FIGHT        - Fighting Akka Projection JDBC ownership (R-24): manual DML on akka_projection_offset_store/management, manual session.commit/rollback/close inside JdbcHandler, hand-rolled currentEventsByTag replay in readside/, or JVM ReentrantLock / AtomicReference[BlueGreenSlot] crutches in readside/
 *     7. HYGIENE_DISCARDED_SIDE_EFFECT_RESULT      - Silently discarding Either/store write results via `val _ = store.(save|discard|persist|abort|clear)...` in readside/ (Rule 8)
 *     8. HYGIENE_SILENT_SLOT_FALLBACK              - Silently masking DB/closed/corrupt active_slot errors via `.getOrElse(BlueGreenSlot.` in readside/ (Rule 8 / R-21)
 *     9. HYGIENE_LAYER_BOUNDARY_VIOLATION          - Domain/fold/validator/envelope files in readside/ importing JDBC/SQL/Hikari/Akka Projection APIs or embedding SQL DML (P1 / G2 ArchUnit-lite)
 *    10. HYGIENE_UNSAFE_PRODUCTION_DEFAULT         - Unsafe test defaults (`= JdbcSqlDialect.H2` or `autoCreateTables: Boolean = true`) in readside/ production code (R-23)
 *    11. HYGIENE_META_WATERMARK_AS_CURSOR          - Driving journal stream consumption from `lastGlobalSeq` in readside/ production code (`DEC-META-VS-AKKA-OFFSET-DIVISION`)
 *
 *   Brownfield-ratcheted rules (0 new violations above baseline; 0 tolerance in readside/ & new files):
 *     6. HYGIENE_MAGIC_NUMBER                      - Bare numeric literals (excluding 0, 1, -1) outside val constant declarations (Rule 21)
 *     7. HYGIENE_HARDCODED_STRING                  - Bare UPPER_SNAKE_CASE or dotted.Event.vN literals outside constant pools (Rule 21)
 *     8. HYGIENE_SCATTERED_ERROR_CODE              - Inline string literals inside Left(...) / RejectCode(...) / CoreRejectCodes.harmless|fatal(...) (Rule 21)
 *     9. HYGIENE_FILE_SIZE_LIMIT                   - Scala source file exceeding 600 LOC (Rule 15)
 *    10. HYGIENE_SWALLOWED_ERROR                   - Try(...).toOption, catch { case _ => }, or silent recover wildcards (Rule 8)
 *    11. HYGIENE_DOMAIN_REQUIRE_OR_THROW           - require(...) or throw new ... in domain/application/readside code (Rule 9)
 *    12. HYGIENE_OPTION_GUARD_EXISTS_FORALL        - Fail-open .get(...).exists(...) / .get(...).forall(...) Option guards (Rule 6)
 *
 * Usage:
 *   node scripts/scala-hygiene-gate.mjs --root src/main/scala --baseline .scala-hygiene-baseline.json
 *   node scripts/scala-hygiene-gate.mjs --root src/main/scala --write-baseline .scala-hygiene-baseline.json
 */

import fs from "node:fs";
import path from "node:path";

const ZERO_TOLERANCE_RULES = new Set([
  "HYGIENE_UNTYPED_JSON_OR_ANY",
  "HYGIENE_DUPLICATE_PROJECTION_EVENT_MIRROR",
  "HYGIENE_SQL_STRING_CONCAT",
  "HYGIENE_PRAGMA_HARDCODE",
  "HYGIENE_FABRICATED_MAX_DEFAULT",
  "HYGIENE_PROJECTION_FRAMEWORK_FIGHT",
  "HYGIENE_DISCARDED_SIDE_EFFECT_RESULT",
  "HYGIENE_SILENT_SLOT_FALLBACK",
  "HYGIENE_LAYER_BOUNDARY_VIOLATION",
  "HYGIENE_UNSAFE_PRODUCTION_DEFAULT",
  "HYGIENE_META_WATERMARK_AS_CURSOR",
  "HYGIENE_JDBC_SLOT_META_WITHOUT_FOR_UPDATE",
  "HYGIENE_FOR_UPDATE_TABLE_DELETED",
  "HYGIENE_PLAY_ENVIRONMENT_SIMPLE_IN_PROD",
  "HYGIENE_TIMERS_WITHOUT_POSTSTOP_CANCEL",
  "HYGIENE_SEALED_SILENT_WILDCARD",
  "HYGIENE_CAP_ADDITION_OVERFLOW",
  "HYGIENE_STALE_TIMER_CANCEL_ON_OTHER",
  "HYGIENE_DEAD_SETTINGS_FIELD",
  "HYGIENE_REDUNDANT_FINITE_DURATION_UPPER_BOUND",
  "HYGIENE_DUPLICATE_TIMER_MATH",
  "HYGIENE_WEAK_ASSERTION_CLASS_TAG",
  "HYGIENE_UNUSED_READSIDE_MESSAGE_CONST",
  "HYGIENE_RAW_CUSTODY_CODEC_FORMAT",
  "HYGIENE_POLL_SWALLOWED_STORE_ERROR",
  "HYGIENE_FAIL_OPEN_OPTION_FORALL",
  "HYGIENE_JDBC_OPTION_EMPTY_STRING",
  "HYGIENE_READSIDE_HOT_QUERY_FULL_LOAD_STATE",
  "HYGIENE_UNSAFE_TRAVERSABLE_METHOD",
]);

const RULES = [
  "HYGIENE_MAGIC_NUMBER",
  "HYGIENE_HARDCODED_STRING",
  "HYGIENE_SCATTERED_ERROR_CODE",
  "HYGIENE_UNTYPED_JSON_OR_ANY",
  "HYGIENE_DUPLICATE_PROJECTION_EVENT_MIRROR",
  "HYGIENE_SQL_STRING_CONCAT",
  "HYGIENE_PRAGMA_HARDCODE",
  "HYGIENE_FABRICATED_MAX_DEFAULT",
  "HYGIENE_PROJECTION_FRAMEWORK_FIGHT",
  "HYGIENE_DISCARDED_SIDE_EFFECT_RESULT",
  "HYGIENE_SILENT_SLOT_FALLBACK",
  "HYGIENE_LAYER_BOUNDARY_VIOLATION",
  "HYGIENE_UNSAFE_PRODUCTION_DEFAULT",
  "HYGIENE_META_WATERMARK_AS_CURSOR",
  "HYGIENE_JDBC_SLOT_META_WITHOUT_FOR_UPDATE",
  "HYGIENE_FOR_UPDATE_TABLE_DELETED",
  "HYGIENE_PLAY_ENVIRONMENT_SIMPLE_IN_PROD",
  "HYGIENE_TIMERS_WITHOUT_POSTSTOP_CANCEL",
  "HYGIENE_SEALED_SILENT_WILDCARD",
  "HYGIENE_CAP_ADDITION_OVERFLOW",
  "HYGIENE_STALE_TIMER_CANCEL_ON_OTHER",
  "HYGIENE_DEAD_SETTINGS_FIELD",
  "HYGIENE_REDUNDANT_FINITE_DURATION_UPPER_BOUND",
  "HYGIENE_DUPLICATE_TIMER_MATH",
  "HYGIENE_WEAK_ASSERTION_CLASS_TAG",
  "HYGIENE_UNUSED_READSIDE_MESSAGE_CONST",
  "HYGIENE_RAW_CUSTODY_CODEC_FORMAT",
  "HYGIENE_POLL_SWALLOWED_STORE_ERROR",
  "HYGIENE_FAIL_OPEN_OPTION_FORALL",
  "HYGIENE_JDBC_OPTION_EMPTY_STRING",
  "HYGIENE_READSIDE_HOT_QUERY_FULL_LOAD_STATE",
  "HYGIENE_UNSAFE_TRAVERSABLE_METHOD",
  "HYGIENE_FILE_SIZE_LIMIT",
  "HYGIENE_TEST_FILE_LOC_CAP",
  "HYGIENE_SWALLOWED_ERROR",
  "HYGIENE_DOMAIN_REQUIRE_OR_THROW",
  "HYGIENE_OPTION_GUARD_EXISTS_FORALL",
];

const MAX_FILE_LOC = 600;
const DEFAULT_MAX_TEST_LOC = 1500;

function parseArgs(argv) {
  const args = {
    root: "src/main/scala",
    testRoot: null,
    maxTestLoc: DEFAULT_MAX_TEST_LOC,
    baseline: ".scala-hygiene-baseline.json",
    writeBaseline: null,
  };
  for (let i = 2; i < argv.length; i++) {
    if (argv[i] === "--root" && argv[i + 1]) args.root = argv[++i];
    else if (argv[i] === "--test-root" && argv[i + 1]) args.testRoot = argv[++i];
    else if (argv[i] === "--max-test-loc" && argv[i + 1]) args.maxTestLoc = Number(argv[++i]) || DEFAULT_MAX_TEST_LOC;
    else if (argv[i] === "--baseline" && argv[i + 1]) args.baseline = argv[++i];
    else if (argv[i] === "--write-baseline" && argv[i + 1]) args.writeBaseline = argv[++i];
  }
  return args;
}

function walkScalaFiles(dir, out = []) {
  if (!fs.existsSync(dir)) return out;
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) {
      if (entry.name === "target" || entry.name === "src_managed") continue;
      walkScalaFiles(full, out);
    } else if (entry.isFile() && entry.name.endsWith(".scala")) {
      out.push(full);
    }
  }
  return out.sort();
}

function stripCommentsAndTrackStrings(line, inBlockComment) {
  let i = 0;
  let code = "";
  const strings = [];
  let block = inBlockComment;
  while (i < line.length) {
    if (block) {
      const end = line.indexOf("*/", i);
      if (end < 0) {
        return { codeWithoutStrings: code, strings, inBlockComment: true };
      }
      i = end + 2;
      block = false;
      continue;
    }
    if (line[i] === "/" && line[i + 1] === "*") {
      block = true;
      i += 2;
      continue;
    }
    if (line[i] === "/" && line[i + 1] === "/") {
      break;
    }
    if (line[i] === '"') {
      if (line.slice(i, i + 3) === '"""') {
        const end = line.indexOf('"""', i + 3);
        const val = end < 0 ? line.slice(i + 3) : line.slice(i + 3, end);
        strings.push({ value: val, col: i + 1 });
        code += '""';
        i = end < 0 ? line.length : end + 3;
        continue;
      }
      let j = i + 1;
      let val = "";
      while (j < line.length && line[j] !== '"') {
        if (line[j] === "\\" && j + 1 < line.length) {
          val += line.slice(j, j + 2);
          j += 2;
        } else {
          val += line[j];
          j++;
        }
      }
      strings.push({ value: val, col: i + 1 });
      code += '""';
      i = j + 1;
      continue;
    }
    code += line[i];
    i++;
  }
  return { codeWithoutStrings: code, strings, inBlockComment: block };
}

const CONSTANT_DEF_RE = /^\s*(?:(?:private|protected)(?:\[[^\]]+\])?\s+)?(?:override\s+)?(?:final\s+|lazy\s+)*val\s+[A-Za-z0-9_]+\s*(?::[^=]+)?=\s*/;
const CONST_FILE_RE = /(RejectCodes|ErrorCodes|Constants|Protocol|Vocabulary|EventNames|Messages)\.scala$/;
const JSON_CODEC_FILE_RE = /(Codec|Codecs|JsonFormat|JsonFormats)\.scala$/;
const SERIALIZER_FILE_RE = /Serializer\.scala$/;
const MAGIC_NUM_RE = /(?<![A-Za-z0-9_$.])(-?\d+(?:\.\d+)?[LlFfDd]?)(?![A-Za-z0-9_])/g;
const ALLOWED_NUMS = new Set(["0", "1", "-1", "0L", "1L", "-1L", "0l", "1l", "-1l", "0.0", "1.0", "0.0d", "1.0d", "0.0f", "1.0f"]);
const HARDCODED_ID_STR_RE = /^(?:[A-Z][A-Z0-9]*(?:_[A-Z0-9]+)+|[a-z]+\.[A-Z][A-Za-z0-9]+\.v\d+)$/;
const SCATTERED_ERR_RE = /\b(?:CoreRejectCodes\.(?:harmless|fatal)|RejectCode|Rejected)\s*\([^)]*["'`]|\bLeft\s*\(\s*["'`]/;
const UNTYPED_JACKSON_RE = /\b(?:com\.fasterxml\.jackson\.databind\.(?:JsonNode|ObjectNode|ArrayNode|ObjectMapper|node\.(?:ObjectNode|ArrayNode))|JsonNode|ObjectNode|ArrayNode|ObjectMapper)\b/;
const UNTYPED_MAP_ANY_RE = /\bMap\s*\[\s*[^,\]]+\s*,\s*(?:Any|AnyRef|Object)\s*\]/;
const RAW_JS_LOOKUP_RE = /\b(?:JsObject|JsValue)\b|\s\\\s*"/;
const MIRROR_PROJECTION_EVENT_RE = /\b(?:sealed\s+trait|trait|class)\s+[A-Za-z0-9_]*(?:ProjectionEvent|ReadSideEvent)\b/;
const SQL_CONCAT_RE = /\bs"(?:[^"\\]|\\.)*\b(?:SELECT|INSERT\s+INTO|UPDATE|DELETE\s+FROM|DROP\s+TABLE|ALTER\s+TABLE|PRAGMA)\b[^"]*\$|\b(?:SELECT|INSERT\s+INTO|UPDATE|DELETE\s+FROM|PRAGMA)\b[^"]*"\s*\+/i;
const PRAGMA_HARDCODE_RE = /\bPRAGMA\s+(?:journal_mode|synchronous|busy_timeout|foreign_keys|cache_size|temp_store)\s*=/i;
const FABRICATED_MAX_DEFAULT_RE = /\.getOrElse\s*\(\s*(?:Long|Int)\.MaxValue\s*\)|\bidentityHandler\b/;
const SWALLOWED_ERROR_RE = /\bTry\s*\([^)]*\)\.toOption\b|\bcatch\s*\{\s*case\s+_\s*=>|\.recover\s*\{\s*case\s+_\s*=>/;
const DOMAIN_REQUIRE_THROW_RE = /\brequire\s*\(|\bthrow\s+new\b/;
const OPTION_GUARD_RE = /\.get\s*\([^)]*\)\s*\.\s*(?:exists|forall)\s*\(/;
const OFFSET_STORE_DML_RE = /\b(?:INSERT\s+INTO|UPDATE|DELETE\s+FROM)\s+(?:[a-zA-Z0-9_]+\.)?akka_projection_(?:offset_store|management)\b/i;
const HANDLER_SESSION_TX_RE = /\bsession\.(?:commit|rollback|close)\s*\(\s*\)/;
const HAND_ROLLED_REPLAY_RE = /\.currentEventsByTag\s*\(/;
const READSIDE_JVM_CONCURRENCY_CRUTCH_RE = /\bReentrantLock\b/;
const DISCARDED_SIDE_EFFECT_RE = /\bval\s+_\s*=\s*[A-Za-z0-9_.]+\.(?:save|discard|persist|abort|clear|commit|write)[A-Za-z0-9_]*\s*\(/;
const SILENT_META_FALLBACK_RE = /\.getOrElse\s*\(\s*ProjectionLifecycle\.Running\s*\)|\bBlueGreenSlot\b/;
const READSIDE_DOMAIN_FILE_RE = /(?:Folder|Validator|Helper|ReadSideFold|ReadSideViews|InvariantValidator|InvariantCheckRules|ProjectionEnvelope|JournalEnvelopeAdapter|JournalEventPayload)\.scala$/;
const INFRA_IMPORT_RE = /^import\s+(?:java\.sql\.|javax\.sql\.|com\.zaxxer\.hikari\.|akka\.projection\.|akka\.persistence\.jdbc\.)/;
const EMBEDDED_SQL_DML_RE = /\b(?:SELECT\s+.+\s+FROM|INSERT\s+INTO|UPDATE\s+[a-zA-Z0-9_.]+\s+SET|DELETE\s+FROM)\b/i;
const UNSAFE_PROD_DEFAULT_RE = /\bjdbcDialect\s*:\s*JdbcSqlDialect\s*=\s*JdbcSqlDialect\.H2\b|\bautoCreateTables\s*:\s*Boolean\s*=\s*true\b/;
const META_WATERMARK_CURSOR_RE = /\b(?:pollAfter|eventsByTag|currentEventsByTag)\s*\([^)]*[A-Za-z0-9_]+\.lastGlobalSeq\b/;
const READSIDE_STORE_SCHEMA_FILE_RE = /(?:Store|Schema)\.scala$/;
const META_WRITE_SQL_RE = /\b(?:UPDATE\s+(?:[a-zA-Z0-9_]+\.)?monarch_rs_projection_meta|INSERT\s+INTO\s+(?:[a-zA-Z0-9_]+\.)?monarch_rs_projection_meta)\b/i;
const FOR_UPDATE_SERIALIZATION_RE = /\bFOR\s+UPDATE\b|\bloadMetaRowForUpdate\b|\bloadFoldStateForUpdate\b/;
const STRICT_NEW_WAVE_RE = /\/(?:readside|custody)\//;
const SEALED_SILENT_WILDCARD_RE = /\bcase\s+_\s*=>\s*(?:Effect\.none|this|state|ledger|false|\(\))\s*(?:[;}]\s*)*$/;
const CAP_ADDITION_OVERFLOW_RE =
  /\b(?:occupied|reserved|used|current|activeWip|inFlight)[A-Za-z0-9_]*\s*\+\s*[A-Za-z0-9_.]*(?:Items|Amount|Slots|Count|Bytes|Reserved|Occupied|Delta)\b[^\n;{}]*(?:<=|>=|<|>)|\b(?:itemCount|amountMinor|delta[A-Za-z0-9_]*)\s*\+\s*(?:occupied|reserved|used|current|activeWip|inFlight)[A-Za-z0-9_]*\b[^\n;{}]*(?:<=|>=|<|>)/;
const STALE_TIMER_WILDCARD_CANCEL_RE = /\bcase\s+_\s*=>[\s\S]{0,160}?\btimers\.cancel\s*\(/g;
const REDUNDANT_FINITE_DURATION_UPPER_RE =
  /\b[A-Za-z0-9_]+\.toMillis\s*<=\s*(?:MaxFiniteDurationMillis|Long\.MaxValue\s*\/\s*1_?000_?000L?)\b|\b(?:ms|millis)\s*<=\s*(?:MaxFiniteDurationMillis|Long\.MaxValue\s*\/\s*1_?000_?000L?)\b/;
const DUPLICATE_TIMER_MATH_RE =
  /\bdef\s+(?:safeDeadlineMillis|safeRemainingDelayMillis|safeDelayMillis)\s*\(/;
const WEAK_ASSERTION_CLASS_TAG_RE =
  /\.getClass\.getSimpleName\b|\.getClass\.getName\b|\.productPrefix\b|\.isInstanceOf\s*\[/;
const RAW_CUSTODY_CODEC_FORMAT_RE =
  /\bimplicit\s+val\s+[A-Za-z0-9_]+\s*:\s*O?Format\s*\[\s*(?:CustodyPartitionRow|CustodyEntryRow|CustodyPoolView|DeliveryTransferView|CustodyReBatchView|SpatialConservationSummary)\s*\]\s*=\s*Json\.format\s*\[/;
const POLL_SWALLOWED_STORE_ERR_RE = /\.fold\s*\(\s*_\s*=>\s*false\s*,/;

function scanFile(filePath, repoRoot) {
  const rel = path.relative(repoRoot, filePath).replace(/\\/g, "/");
  const fullText = fs.readFileSync(filePath, "utf8");
  const lines = fullText.split(/\r?\n/);
  const findings = [];
  let inBlock = false;
  const isConstPoolFile = CONST_FILE_RE.test(rel);
  const isJsonCodecFile = JSON_CODEC_FILE_RE.test(rel);
  const isSerializerFile = SERIALIZER_FILE_RE.test(rel);
  const isReadSideFile = rel.includes("/readside/");
  const isStrictNewWaveFile = STRICT_NEW_WAVE_RE.test(`/${rel}`);
  const isReadSideDomainFile = isReadSideFile && READSIDE_DOMAIN_FILE_RE.test(rel);

  // R-34 (ZERO TOLERANCE in strict v0.4 waves): Behaviors.withTimers MUST wire PostStop => timers.cancelAll()
  if (
    isStrictNewWaveFile &&
    /\bBehaviors\.withTimers\b/.test(fullText) &&
    (!/\bPostStop\b/.test(fullText) || !/\btimers\.cancelAll\s*\(\s*\)/.test(fullText))
  ) {
    findings.push({
      file: rel,
      line: 1,
      rule: "HYGIENE_TIMERS_WITHOUT_POSTSTOP_CANCEL",
      excerpt: "uses Behaviors.withTimers without wiring PostStop => timers.cancelAll() (R-34)",
    });
  }

  // R-34 (ZERO TOLERANCE in strict v0.4 waves): stale timer tick handler MUST NOT cancel shared TimerKey inside wildcard `case _`
  if (isStrictNewWaveFile && /\b(?:TimerTick|handle[A-Za-z0-9_]*Tick)\b/.test(fullText)) {
    STALE_TIMER_WILDCARD_CANCEL_RE.lastIndex = 0;
    let tm;
    while ((tm = STALE_TIMER_WILDCARD_CANCEL_RE.exec(fullText)) !== null) {
      const lineNo = fullText.slice(0, tm.index).split(/\r?\n/).length;
      findings.push({
        file: rel,
        line: lineNo,
        rule: "HYGIENE_STALE_TIMER_CANCEL_ON_OTHER",
        excerpt: `${tm[0].replace(/\s+/g, " ").slice(0, 100)} (explicitly match Some(_) => Effect.none vs None => timers.cancel per R-34)`,
      });
    }
  }

  // R-27 (ZERO TOLERANCE): readside Store/Schema files mutating monarch_rs_projection_meta MUST serialize via FOR UPDATE
  if (
    isReadSideFile &&
    READSIDE_STORE_SCHEMA_FILE_RE.test(rel) &&
    META_WRITE_SQL_RE.test(fullText) &&
    !FOR_UPDATE_SERIALIZATION_RE.test(fullText)
  ) {
    findings.push({
      file: rel,
      line: 1,
      rule: "HYGIENE_JDBC_SLOT_META_WITHOUT_FOR_UPDATE",
      excerpt: "mutates monarch_rs_projection_meta without FOR UPDATE serialization",
    });
  }

  // Rule 15: Single file LOC <= 600
  if (lines.length > MAX_FILE_LOC) {
    findings.push({
      file: rel,
      line: lines.length,
      rule: "HYGIENE_FILE_SIZE_LIMIT",
      excerpt: `file has ${lines.length} LOC (limit ${MAX_FILE_LOC})`,
    });
  }

  for (let idx = 0; idx < lines.length; idx++) {
    const raw = lines[idx];
    const lineNo = idx + 1;
    const { codeWithoutStrings, strings, inBlockComment } = stripCommentsAndTrackStrings(raw, inBlock);
    inBlock = inBlockComment;
    const trimmed = codeWithoutStrings.trim();
    if (!trimmed || trimmed.startsWith("package ") || trimmed.startsWith("@")) {
      continue;
    }

    // R-21: ban Jackson DOM, Map[_, Any], and raw JsValue/JsObject lookups outside codec boundaries
    if (UNTYPED_JACKSON_RE.test(trimmed) || UNTYPED_MAP_ANY_RE.test(trimmed)) {
      findings.push({
        file: rel,
        line: lineNo,
        rule: "HYGIENE_UNTYPED_JSON_OR_ANY",
        excerpt: raw.trim().slice(0, 120),
      });
    } else if (!isJsonCodecFile && !trimmed.startsWith("import ") && RAW_JS_LOOKUP_RE.test(raw)) {
      findings.push({
        file: rel,
        line: lineNo,
        rule: "HYGIENE_UNTYPED_JSON_OR_ANY",
        excerpt: raw.trim().slice(0, 120),
      });
    }

    if (trimmed.startsWith("import ")) {
      // P1 / G2 (ZERO TOLERANCE): pure domain/fold/validator/envelope files MUST NOT import JDBC/Hikari/Akka Projection APIs
      if (isReadSideDomainFile && INFRA_IMPORT_RE.test(trimmed)) {
        findings.push({
          file: rel,
          line: lineNo,
          rule: "HYGIENE_LAYER_BOUNDARY_VIOLATION",
          excerpt: raw.trim().slice(0, 120),
        });
      }
      continue;
    }

    // P1 / G2 (ZERO TOLERANCE): pure domain/fold/validator/envelope files MUST NOT embed SQL DML statements
    if (isReadSideDomainFile && strings.some((s) => EMBEDDED_SQL_DML_RE.test(s.value))) {
      findings.push({
        file: rel,
        line: lineNo,
        rule: "HYGIENE_LAYER_BOUNDARY_VIOLATION",
        excerpt: raw.trim().slice(0, 120),
      });
    }

    // R-23 (ZERO TOLERANCE): fail-closed production defaults in readside/ (no H2 or autoCreateTables=true defaults)
    if (isReadSideFile && UNSAFE_PROD_DEFAULT_RE.test(trimmed)) {
      findings.push({
        file: rel,
        line: lineNo,
        rule: "HYGIENE_UNSAFE_PRODUCTION_DEFAULT",
        excerpt: raw.trim().slice(0, 120),
      });
    }

    // G7 / DEC-META-VS-AKKA-OFFSET-DIVISION (ZERO TOLERANCE): never drive journal consumption from meta.lastGlobalSeq
    if (isReadSideFile && META_WATERMARK_CURSOR_RE.test(trimmed)) {
      findings.push({
        file: rel,
        line: lineNo,
        rule: "HYGIENE_META_WATERMARK_AS_CURSOR",
        excerpt: raw.trim().slice(0, 120),
      });
    }

    // R-28 (ZERO TOLERANCE): never DELETE FROM a FOR UPDATE lock-anchor table (PG READ COMMITTED EPQ breaks ctid chain)
    if (strings.some((s) => /\bDELETE\s+FROM\s+monarch_rs_projection_meta\b/i.test(s.value))) {
      findings.push({
        file: rel,
        line: lineNo,
        rule: "HYGIENE_FOR_UPDATE_TABLE_DELETED",
        excerpt: raw.trim().slice(0, 120),
      });
    }

    // R-29 (ZERO TOLERANCE): never call Play Environment.simple( in production code (parent ClassLoader trap)
    if (/\bEnvironment\.simple\s*\(/.test(trimmed)) {
      findings.push({
        file: rel,
        line: lineNo,
        rule: "HYGIENE_PLAY_ENVIRONMENT_SIMPLE_IN_PROD",
        excerpt: raw.trim().slice(0, 120),
      });
    }

    // R-19 / R-34 (ZERO TOLERANCE in strict v0.4 waves): ban silent domain/ADT `case _ => Effect.none|this|state|ledger|false|true|()`
    if (
      isStrictNewWaveFile &&
      !isSerializerFile &&
      !isJsonCodecFile &&
      !/\/\/\s*hygiene:primitive-wildcard\b/.test(raw) &&
      SEALED_SILENT_WILDCARD_RE.test(trimmed)
    ) {
      findings.push({
        file: rel,
        line: lineNo,
        rule: "HYGIENE_SEALED_SILENT_WILDCARD",
        excerpt: raw.trim().slice(0, 120),
      });
    }

    // R-34 (ZERO TOLERANCE in strict v0.4 waves): ban unchecked 64-bit Long addition overflow in capacity/amount comparisons
    if (isStrictNewWaveFile && CAP_ADDITION_OVERFLOW_RE.test(trimmed)) {
      findings.push({
        file: rel,
        line: lineNo,
        rule: "HYGIENE_CAP_ADDITION_OVERFLOW",
        excerpt: `${raw.trim().slice(0, 100)} (use subtraction delta <= max - used per R-34)`,
      });
    }

    // R-35 (ZERO TOLERANCE in strict v0.4 waves): ban tautological upper-bound checks on FiniteDuration (equivalent-mutant trap)
    if (
      isStrictNewWaveFile &&
      /\bFiniteDuration\b/.test(fullText) &&
      REDUNDANT_FINITE_DURATION_UPPER_RE.test(trimmed)
    ) {
      findings.push({
        file: rel,
        line: lineNo,
        rule: "HYGIENE_REDUNDANT_FINITE_DURATION_UPPER_BOUND",
        excerpt: `${raw.trim().slice(0, 100)} (FiniteDuration already guarantees |toNanos| <= Long.MaxValue; check >= 1L only per R-35)`,
      });
    }

    // R-36 (ZERO TOLERANCE in strict v0.4 waves): single-source timer math lives ONLY in CustodyTimerMath.scala
    if (
      isStrictNewWaveFile &&
      !rel.endsWith("CustodyTimerMath.scala") &&
      DUPLICATE_TIMER_MATH_RE.test(trimmed)
    ) {
      findings.push({
        file: rel,
        line: lineNo,
        rule: "HYGIENE_DUPLICATE_TIMER_MATH",
        excerpt: `${raw.trim().slice(0, 100)} (reuse CustodyTimerMath single source per R-36)`,
      });
    }

    // R-38 (ZERO TOLERANCE): persisted Wave 2b4 custody/spatial JSON codecs MUST NOT use bare unvalidated Json.format[...]
    if (isReadSideFile && isJsonCodecFile && RAW_CUSTODY_CODEC_FORMAT_RE.test(trimmed)) {
      findings.push({
        file: rel,
        line: lineNo,
        rule: "HYGIENE_RAW_CUSTODY_CODEC_FORMAT",
        excerpt: `${raw.trim().slice(0, 100)} (wrap with fail-closed validation filter per R-34/R-38)`,
      });
    }

    // R-22: ban mirror *ProjectionEvent / *ReadSideEvent ADTs in readside/
    if (isReadSideFile && MIRROR_PROJECTION_EVENT_RE.test(trimmed)) {
      findings.push({
        file: rel,
        line: lineNo,
        rule: "HYGIENE_DUPLICATE_PROJECTION_EVENT_MIRROR",
        excerpt: raw.trim().slice(0, 120),
      });
    }

    // Rule 21 / OWASP: SQL / PRAGMA string interpolation
    if (SQL_CONCAT_RE.test(raw)) {
      findings.push({
        file: rel,
        line: lineNo,
        rule: "HYGIENE_SQL_STRING_CONCAT",
        excerpt: raw.trim().slice(0, 120),
      });
    }

    // Rule 21: hardcoded SQLite PRAGMA literals
    if (strings.some((s) => PRAGMA_HARDCODE_RE.test(s.value))) {
      findings.push({
        file: rel,
        line: lineNo,
        rule: "HYGIENE_PRAGMA_HARDCODE",
        excerpt: raw.trim().slice(0, 120),
      });
    }

    // Rules 7 & 10: fabricated Long.MaxValue / Int.MaxValue defaults & silent identityHandler pass-through
    if (FABRICATED_MAX_DEFAULT_RE.test(trimmed)) {
      findings.push({
        file: rel,
        line: lineNo,
        rule: "HYGIENE_FABRICATED_MAX_DEFAULT",
        excerpt: raw.trim().slice(0, 120),
      });
    }

    // Rule 8: swallowed errors
    if (SWALLOWED_ERROR_RE.test(trimmed)) {
      findings.push({
        file: rel,
        line: lineNo,
        rule: "HYGIENE_SWALLOWED_ERROR",
        excerpt: raw.trim().slice(0, 120),
      });
    }

    // Rule 9: require(...) / throw new in domain/application/readside (serializers exempt for Akka Serializer contract)
    if (!isSerializerFile && DOMAIN_REQUIRE_THROW_RE.test(trimmed)) {
      findings.push({
        file: rel,
        line: lineNo,
        rule: "HYGIENE_DOMAIN_REQUIRE_OR_THROW",
        excerpt: raw.trim().slice(0, 120),
      });
    }

    // Rule 6: fail-open Option.exists/forall guards on Map.get
    if (OPTION_GUARD_RE.test(trimmed)) {
      findings.push({
        file: rel,
        line: lineNo,
        rule: "HYGIENE_OPTION_GUARD_EXISTS_FORALL",
        excerpt: raw.trim().slice(0, 120),
      });
    }

    // R-24 (ZERO TOLERANCE): never fight Akka Projection JDBC framework ownership
    if (
      strings.some((s) => OFFSET_STORE_DML_RE.test(s.value)) ||
      (isReadSideFile &&
        (HANDLER_SESSION_TX_RE.test(trimmed) ||
          HAND_ROLLED_REPLAY_RE.test(trimmed) ||
          READSIDE_JVM_CONCURRENCY_CRUTCH_RE.test(trimmed)))
    ) {
      findings.push({
        file: rel,
        line: lineNo,
        rule: "HYGIENE_PROJECTION_FRAMEWORK_FIGHT",
        excerpt: raw.trim().slice(0, 120),
      });
    }

    // Rule 8 (ZERO TOLERANCE in readside/): never discard Either/store persistence results or mask metadata errors
    if (isReadSideFile && DISCARDED_SIDE_EFFECT_RE.test(trimmed)) {
      findings.push({
        file: rel,
        line: lineNo,
        rule: "HYGIENE_DISCARDED_SIDE_EFFECT_RESULT",
        excerpt: raw.trim().slice(0, 120),
      });
    }
    if (isReadSideFile && SILENT_META_FALLBACK_RE.test(trimmed)) {
      findings.push({
        file: rel,
        line: lineNo,
        rule: "HYGIENE_SILENT_SLOT_FALLBACK",
        excerpt: raw.trim().slice(0, 120),
      });
    }

    // R-39 (ZERO TOLERANCE): fail-open Option.forall on identity/expiry fields in validators/helpers/checks
    if (
      /(?:Validator|Helper|Checks)\.scala$/.test(rel) &&
      /\.(?:workOrderId|lotId|processBatchId|areaId|equipmentId|reservationExpiresAtMillis|expiresAtMillis)\s*\.forall\s*\(/.test(
        codeWithoutStrings
      )
    ) {
      findings.push({
        file: rel,
        line: lineNo,
        rule: "HYGIENE_FAIL_OPEN_OPTION_FORALL",
        excerpt: `${raw.trim().slice(0, 100)} (use .contains(...) or explicit Option match instead of fail-open .forall per R-39)`,
      });
    }

    // R-39 (ZERO TOLERANCE): JDBC schema writing Option.getOrElse("") instead of SQL NULL (SqlParam.OptStr / setNull)
    if (
      /Jdbc[A-Za-z0-9_]*Schema\.scala$/.test(rel) &&
      /\bsetString\s*\([^)]*\.getOrElse\s*\(\s*""\s*\)/.test(raw)
    ) {
      findings.push({
        file: rel,
        line: lineNo,
        rule: "HYGIENE_JDBC_OPTION_EMPTY_STRING",
        excerpt: `${raw.trim().slice(0, 100)} (bind nullable Option columns with SQL NULL / SqlParam.OptStr per R-39)`,
      });
    }

    // R-39 (ZERO TOLERANCE): hot ReadSideQueryHandler calling full-timeline store.loadState()
    if (
      /ReadSideQueryHandler\.scala$/.test(rel) &&
      /\bstore\.loadState\s*\(\s*\)/.test(codeWithoutStrings)
    ) {
      findings.push({
        file: rel,
        line: lineNo,
        rule: "HYGIENE_READSIDE_HOT_QUERY_FULL_LOAD_STATE",
        excerpt: `${raw.trim().slice(0, 100)} (use targeted store query / loadStateWithoutTimeline on hot read paths per R-39)`,
      });
    }

    // R-41 (ZERO TOLERANCE): unsafe traversable methods (.head/.tail/.init/.last/.min/.max) in custody/ & readside/
    // Catches Scapegoat UnsafeTraversableMethods in < 1s Tier-0 instead of waiting for sbt compilation.
    if (
      /(?:^|\/)(?:custody|readside)\//.test(rel) &&
      !trimmed.startsWith("|") &&
      /(?<!\bmath)\.(?:head|tail|init|last|min|max)\b(?!\s*=|-)/.test(codeWithoutStrings)
    ) {
      findings.push({
        file: rel,
        line: lineNo,
        rule: "HYGIENE_UNSAFE_TRAVERSABLE_METHOD",
        excerpt: `${raw.trim().slice(0, 100)} (use .headOption/.lastOption/.minOption/.maxOption instead of unsafe traversable methods per R-41)`,
      });
    }

    const isConstantVal = CONSTANT_DEF_RE.test(trimmed);

    // Rule 21: inline string literal in Left(...) / CoreRejectCodes.harmless("...") / RejectCode(..., "...")
    if (SCATTERED_ERR_RE.test(raw) && strings.some((s) => s.value.trim().length > 0)) {
      const hasOnlyRejectCodeRef = /RejectCodes\.[A-Za-z0-9_]+/.test(raw) && !/"[A-Z][A-Z0-9_]{2,}"/.test(raw);
      if (!hasOnlyRejectCodeRef && !isConstPoolFile) {
        findings.push({
          file: rel,
          line: lineNo,
          rule: "HYGIENE_SCATTERED_ERROR_CODE",
          excerpt: raw.trim().slice(0, 120),
        });
      }
    }

    // Rule 21: bare UPPER_SNAKE_CASE or dotted.Event.vN literals outside constant pools & val defs
    if (!isConstPoolFile && !isConstantVal) {
      for (const s of strings) {
        if (HARDCODED_ID_STR_RE.test(s.value.trim())) {
          findings.push({
            file: rel,
            line: lineNo,
            rule: "HYGIENE_HARDCODED_STRING",
            excerpt: `"${s.value}" :: ${raw.trim().slice(0, 100)}`,
          });
          break;
        }
      }
    }

    // Rule 21: bare numeric literals (except 0, 1, -1) outside val constant declarations & default case-class params
    if (!isConstantVal && !/^\s*[a-zA-Z0-9_]+\s*:\s*(?:Int|Long|Double|Float|FiniteDuration)\s*=/.test(trimmed)) {
      let m;
      MAGIC_NUM_RE.lastIndex = 0;
      while ((m = MAGIC_NUM_RE.exec(codeWithoutStrings)) !== null) {
        const tok = m[1];
        if (ALLOWED_NUMS.has(tok)) continue;
        if (m.index > 0 && codeWithoutStrings[m.index - 1] === "_") continue;
        findings.push({
          file: rel,
          line: lineNo,
          rule: "HYGIENE_MAGIC_NUMBER",
          excerpt: `${tok} :: ${raw.trim().slice(0, 100)}`,
        });
        break;
      }
    }
  }
  return findings;
}

function groupCounts(findings) {
  const counts = {};
  for (const f of findings) {
    if (!counts[f.file]) counts[f.file] = {};
    counts[f.file][f.rule] = (counts[f.file][f.rule] || 0) + 1;
  }
  return counts;
}

function main() {
  const args = parseArgs(process.argv);
  const repoRoot = process.cwd();
  const rootDir = path.resolve(repoRoot, args.root);
  const files = walkScalaFiles(rootDir);
  const allFindings = [];
  const forUpdateTables = new Set();
  const deleteLocations = [];
  const fileTexts = new Map();
  for (const f of files) {
    const rel = path.relative(repoRoot, f).replace(/\\/g, "/");
    const src = fs.readFileSync(f, "utf8");
    fileTexts.set(rel, src);
    allFindings.push(...scanFile(f, repoRoot));
    for (const m of src.matchAll(/\bSELECT\b[\s\S]{0,400}?\bFROM\s+([a-z_][a-z0-9_]*)\b[\s\S]{0,200}?\bFOR\s+UPDATE\b/gi)) {
      forUpdateTables.add(m[1].toLowerCase());
    }
    const lines = src.split(/\r?\n/);
    lines.forEach((ln, idx) => {
      for (const m of ln.matchAll(/\bDELETE\s+FROM\s+([a-z_][a-z0-9_]*)\b/gi)) {
        deleteLocations.push({ file: rel, line: idx + 1, table: m[1].toLowerCase(), excerpt: ln.trim().slice(0, 120) });
      }
    });
  }
  // R-34 / C-05 (ZERO TOLERANCE in custody/ strict waves): every field on `*Settings` case class MUST have >= 1 runtime reader
  for (const [rel, src] of fileTexts.entries()) {
    if (!/\/custody\//.test(`/${rel}`)) continue;
    const settingsRe = /\bfinal\s+case\s+class\s+([A-Za-z0-9_]+Settings)\s*\(([\s\S]*?)\)/g;
    let sm;
    while ((sm = settingsRe.exec(src)) !== null) {
      const clsName = sm[1];
      const paramsBlock = sm[2];
      const baseLine = src.slice(0, sm.index).split(/\r?\n/).length;
      for (const pm of paramsBlock.matchAll(/^\s*([a-z][A-Za-z0-9_]*)\s*:/gm)) {
        const fieldName = pm[1];
        const fieldUseRe = new RegExp(`\\.${fieldName}\\b`);
        let usedOutsideValidation = false;
        for (const [otherRel, otherSrc] of fileTexts.entries()) {
          if (otherRel !== rel && fieldUseRe.test(otherSrc)) {
            usedOutsideValidation = true;
            break;
          }
          if (otherRel === rel) {
            // Strip companion object / validate block inside the same file only if clsName object wraps it; check usage outside Settings class
            const withoutSettingsBlock = otherSrc.slice(0, sm.index) + otherSrc.slice(sm.index + sm[0].length);
            const nonValidateUses = withoutSettingsBlock
              .split(/\r?\n/)
              .filter((ln) => fieldUseRe.test(ln) && !/\bvalidate\b/.test(ln) && !/^\s*\/\//.test(ln));
            if (nonValidateUses.length > 0 && !new RegExp(`object\\s+${clsName}\\b`).test(otherSrc.slice(sm.index))) {
              usedOutsideValidation = true;
              break;
            }
          }
        }
        if (!usedOutsideValidation) {
          allFindings.push({
            file: rel,
            line: baseLine,
            rule: "HYGIENE_DEAD_SETTINGS_FIELD",
            excerpt: `${clsName}.${fieldName} has 0 runtime readers outside Settings declaration (C-05 / R-34)`,
          });
        }
      }
    }
  }
  // R-38 (ZERO TOLERANCE): every `val` constant in ReadSideMessages.scala MUST have >= 1 reference outside ReadSideMessages.scala
  for (const [rel, src] of fileTexts.entries()) {
    if (!rel.endsWith("/ReadSideMessages.scala") && rel !== "ReadSideMessages.scala") continue;
    const otherMainText = Array.from(fileTexts.entries())
      .filter(([otherRel]) => otherRel !== rel)
      .map(([, otherSrc]) => otherSrc)
      .join("\n");
    const lines = src.split(/\r?\n/);
    lines.forEach((ln, idx) => {
      for (const vm of ln.matchAll(/(?:^|[{;]\s*)val\s+([A-Za-z0-9_]+)\s*:/g)) {
        const constName = vm[1];
        if (!new RegExp(`\\b${constName}\\b`).test(otherMainText)) {
          allFindings.push({
            file: rel,
            line: idx + 1,
            rule: "HYGIENE_UNUSED_READSIDE_MESSAGE_CONST",
            excerpt: `ReadSideMessages.${constName} has 0 production references (remove or wire per R-32/R-38)`,
          });
        }
      }
    });
  }
  for (const dl of deleteLocations) {
    if (forUpdateTables.has(dl.table) && dl.table !== "monarch_rs_projection_meta") {
      allFindings.push({
        file: dl.file,
        line: dl.line,
        rule: "HYGIENE_FOR_UPDATE_TABLE_DELETED",
        excerpt: `${dl.excerpt} (table '${dl.table}' is locked with FOR UPDATE — mutate via in-place UPDATE per R-28)`,
      });
    }
  }
  let testFilesScanned = 0;
  if (args.testRoot) {
    const testFiles = walkScalaFiles(path.resolve(repoRoot, args.testRoot)).filter(
      (f) => f.endsWith("Spec.scala") && !f.endsWith("EarsContractSpec.scala")
    );
    testFilesScanned = testFiles.length;
    for (const tf of testFiles) {
      const rel = path.relative(repoRoot, tf).replace(/\\/g, "/");
      const rawText = fs.readFileSync(tf, "utf8");
      const tLines = rawText.split(/\r?\n/);
      const loc = tLines.length;
      if (loc > args.maxTestLoc) {
        allFindings.push({
          file: rel,
          line: loc,
          rule: "HYGIENE_TEST_FILE_LOC_CAP",
          excerpt: `handwritten spec has ${loc} LOC (limit ${args.maxTestLoc}; split by aggregate/concern per R-27)`,
        });
      }
      // R-36 (ZERO TOLERANCE): ban class-tag/reflection weak assertions in v0.4 handwritten *Spec.scala
      // (exempting TCK driver adapters that convert PersistenceTestKit Seq[Any] to event class names)
      const isV4TestFile = /\/(?:equipment|controlplane|workorder|lot|custody|slice|readside|e2e)\//.test(`/${rel}`);
      if (isV4TestFile && !rel.endsWith("ContractTckDriversSpec.scala")) {
        let inTestBlock = false;
        for (let idx = 0; idx < tLines.length; idx++) {
          const { codeWithoutStrings, inBlockComment } = stripCommentsAndTrackStrings(tLines[idx], inTestBlock);
          inTestBlock = inBlockComment;
          if (WEAK_ASSERTION_CLASS_TAG_RE.test(codeWithoutStrings)) {
            allFindings.push({
              file: rel,
              line: idx + 1,
              rule: "HYGIENE_WEAK_ASSERTION_CLASS_TAG",
              excerpt: `${tLines[idx].trim().slice(0, 100)} (assert exact ADT case class/fields instead of class-tag reflection per R-36)`,
            });
          }
          const isGrandfatheredPollSpec =
            rel.endsWith("/Wave2b2ReadSideProbesSpec.scala") ||
            rel.endsWith("/LotEntityAxiomPropertySpec.scala") ||
            rel.endsWith("/MonarchJdbcProjectionSpec.scala") ||
            rel.endsWith("/PostgresJdbcProjectionSpec.scala") ||
            rel.endsWith("/ReadSideAreaMaintenanceProjectionSpec.scala");
          if (!isGrandfatheredPollSpec && POLL_SWALLOWED_STORE_ERR_RE.test(codeWithoutStrings)) {
            allFindings.push({
              file: rel,
              line: idx + 1,
              rule: "HYGIENE_POLL_SWALLOWED_STORE_ERROR",
              excerpt: `${tLines[idx].trim().slice(0, 100)} (fail fast on Left store/codec errors inside pollUntil per R-38/R-39)`,
            });
          }
        }
      }
    }
  }
  const counts = groupCounts(allFindings);

  const totals = Object.fromEntries(RULES.map((r) => [r, 0]));
  for (const f of allFindings) totals[f.rule] = (totals[f.rule] || 0) + 1;

  if (args.writeBaseline) {
    // Strip zero-tolerance rules and any readside/ files from baseline so they can NEVER be grandfathered
    const filteredCounts = {};
    for (const [file, ruleMap] of Object.entries(counts)) {
      if (file.includes("/readside/")) continue;
      for (const [rule, cnt] of Object.entries(ruleMap)) {
        if (ZERO_TOLERANCE_RULES.has(rule)) continue;
        if (!filteredCounts[file]) filteredCounts[file] = {};
        filteredCounts[file][rule] = cnt;
      }
    }
    const out = {
      schema: "scala-hygiene-baseline/v2",
      root: args.root,
      totals,
      files: filteredCounts,
    };
    fs.writeFileSync(path.resolve(repoRoot, args.writeBaseline), JSON.stringify(out, null, 2) + "\n", "utf8");
    console.log(
      `BASELINE WRITTEN [${args.writeBaseline}]: scanned ${files.length} files | ` +
        RULES.map((r) => `${r}=${totals[r]}`).join(" ")
    );
    process.exit(0);
  }

  const baselinePath = path.resolve(repoRoot, args.baseline);
  if (!fs.existsSync(baselinePath)) {
    console.error(`FAIL [HYGIENE_BASELINE_MISSING]: ${args.baseline} not found. Run --write-baseline first.`);
    process.exit(2);
  }
  const baseline = JSON.parse(fs.readFileSync(baselinePath, "utf8"));
  const baseFiles = baseline.files || {};

  const regressions = [];
  for (const [file, ruleMap] of Object.entries(counts)) {
    for (const [rule, cnt] of Object.entries(ruleMap)) {
      const isReadSideProd = file.includes("/readside/") && rule !== "HYGIENE_TEST_FILE_LOC_CAP";
      const allowed = ZERO_TOLERANCE_RULES.has(rule) || isReadSideProd
        ? 0
        : (baseFiles[file] && baseFiles[file][rule]) || 0;
      if (cnt > allowed) {
        const fileRuleFindings = allFindings.filter((f) => f.file === file && f.rule === rule);
        regressions.push({ file, rule, cnt, allowed, findings: fileRuleFindings });
      }
    }
  }

  if (regressions.length > 0) {
    console.error(`FAIL [scala-hygiene-gate]: ${regressions.length} violation group(s) exceed allowed baseline:`);
    for (const r of regressions) {
      console.error(`  - [${r.rule}] ${r.file}: found=${r.cnt} > allowed=${r.allowed}`);
      for (const f of r.findings) {
        console.error(`      ${f.file}:${f.line}: [${f.rule}] ${f.excerpt}`);
      }
    }
    process.exit(1);
  }

  console.log(
    `PASS [scala-hygiene-gate]: scanned ${files.length} main files` +
      (testFilesScanned > 0 ? ` + ${testFilesScanned} handwritten specs` : "") +
      ` (0 regressions; totals: ` +
      RULES.map((r) => `${r}=${totals[r]}`).join(", ") +
      ")"
  );
}

main();
