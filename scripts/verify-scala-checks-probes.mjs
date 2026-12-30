#!/usr/bin/env node
/**
 * Negative Probe Verification Suite for ALL Scala Static Checkers (21-Point Plain FP + R-21 + R-22)
 *
 * Proves every single checker class actually fails RED-AS-REQUIRED on intentional negative fixtures
 * (and passes cleanly on a positive control fixture). Never leaves temporary probe files in the repo.
 *
 * Usage:
 *   node scripts/verify-scala-checks-probes.mjs
 */

import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { spawnSync } from "node:child_process";

const repoRoot = process.cwd();
const hygieneScript = path.resolve(repoRoot, "scripts/scala-hygiene-gate.mjs");
const protobufScript = path.resolve(repoRoot, "scripts/verify-journal-protobuf-gate.mjs");
const bindingScript = path.resolve(repoRoot, "scripts/verify-wave2b2-binding.mjs");

function mkTmp(prefix) {
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix));
}

function writeRel(base, rel, content) {
  const full = path.join(base, rel);
  fs.mkdirSync(path.dirname(full), { recursive: true });
  fs.writeFileSync(full, content, "utf8");
}

function runHygieneProbe(name, relPath, content, expectedRule) {
  const dir = mkTmp("monarch-probe-hygiene-");
  try {
    writeRel(dir, ".baseline.json", JSON.stringify({ schema: "scala-hygiene-baseline/v2", files: {} }));
    writeRel(dir, relPath, content);
    const res = spawnSync(
      process.execPath,
      [hygieneScript, "--root", path.join(dir, "src"), "--baseline", path.join(dir, ".baseline.json")],
      { cwd: dir, encoding: "utf8" }
    );
    const out = `${res.stdout}\n${res.stderr}`;
    if (expectedRule === null) {
      if (res.status !== 0) {
        return { name, ok: false, detail: `expected PASS, got rc=${res.status}: ${out.trim()}` };
      }
      return { name, ok: true, detail: "PASS-CONTROL (green as required)" };
    }
    if (res.status === 0 || !out.includes(expectedRule)) {
      return {
        name,
        ok: false,
        detail: `expected RED with ${expectedRule}, got rc=${res.status}: ${out.trim().slice(0, 200)}`,
      };
    }
    return { name, ok: true, detail: `RED-AS-REQUIRED (${expectedRule})` };
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

function runProtobufProbe(name, setupFn, expectedErrorTag) {
  const dir = mkTmp("monarch-probe-proto-");
  try {
    setupFn(dir);
    const res = spawnSync(
      process.execPath,
      [protobufScript, "--src", path.join(dir, "src/main/scala"), "--resources", path.join(dir, "src/main/resources")],
      { cwd: dir, encoding: "utf8" }
    );
    const out = `${res.stdout}\n${res.stderr}`;
    if (expectedErrorTag === null) {
      if (res.status !== 0) {
        return { name, ok: false, detail: `expected PASS, got rc=${res.status}: ${out.trim()}` };
      }
      return { name, ok: true, detail: "PASS-CONTROL (green as required)" };
    }
    if (res.status === 0 || !out.includes(expectedErrorTag)) {
      return {
        name,
        ok: false,
        detail: `expected RED with ${expectedErrorTag}, got rc=${res.status}: ${out.trim().slice(0, 200)}`,
      };
    }
    return { name, ok: true, detail: `RED-AS-REQUIRED (${expectedErrorTag})` };
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

const results = [];

// 0. Positive control for hygiene gate
results.push(
  runHygieneProbe(
    "hygiene-positive-control",
    "src/readside/CleanSample.scala",
    `package demo\nobject CleanSample {\n  private val MaxLimit: Int = 50\n  def check(x: Int): Either[Int, Int] = if (x >= 0 && x <= MaxLimit) Right(x) else Left(-1)\n}\n`,
    null
  )
);

// 1. R-21: Jackson DOM & Map[String, Any] & raw JsObject in business logic
results.push(
  runHygieneProbe(
    "probe-R21-jackson-dom",
    "src/readside/BadJackson.scala",
    `package demo\nimport com.fasterxml.jackson.databind.ObjectMapper\nobject BadJackson { val m = new ObjectMapper() }\n`,
    "HYGIENE_UNTYPED_JSON_OR_ANY"
  )
);
results.push(
  runHygieneProbe(
    "probe-R21-map-any",
    "src/readside/BadMapAny.scala",
    `package demo\nobject BadMapAny { def f(x: Map[String, Any]): Int = x.size }\n`,
    "HYGIENE_UNTYPED_JSON_OR_ANY"
  )
);
results.push(
  runHygieneProbe(
    "probe-R21-raw-jsobject-outside-codec",
    "src/readside/BadRawJs.scala",
    `package demo\nobject BadRawJs { def f(js: JsObject): String = (js \\ "k").toString }\n`,
    "HYGIENE_UNTYPED_JSON_OR_ANY"
  )
);

// 2. R-22: Mirror *ProjectionEvent / *ReadSideEvent anti-pattern in readside/
results.push(
  runHygieneProbe(
    "probe-R22-mirror-projection-event",
    "src/readside/BadMirrorEvent.scala",
    `package demo\nsealed trait WorkOrderProjectionEvent\n`,
    "HYGIENE_DUPLICATE_PROJECTION_EVENT_MIRROR"
  )
);

// 3. Rule 21 / OWASP: SQL string interpolation & hardcoded PRAGMA
results.push(
  runHygieneProbe(
    "probe-R21-sql-concat",
    "src/readside/BadSql.scala",
    `package demo\nobject BadSql { def clear(table: String): String = s"DELETE FROM $table" }\n`,
    "HYGIENE_SQL_STRING_CONCAT"
  )
);
results.push(
  runHygieneProbe(
    "probe-R21-pragma-hardcode",
    "src/readside/BadPragma.scala",
    `package demo\nobject BadPragma { val q = "PRAGMA journal_mode=WAL" }\n`,
    "HYGIENE_PRAGMA_HARDCODE"
  )
);

// 4. Rules 7 & 10: Fabricated Long.MaxValue default & silent identityHandler pass-through
results.push(
  runHygieneProbe(
    "probe-Rule7-fabricated-max-default",
    "src/readside/BadDefault.scala",
    `package demo\nobject BadDefault { def f(o: Option[Long]): Long = o.getOrElse(Long.MaxValue) }\n`,
    "HYGIENE_FABRICATED_MAX_DEFAULT"
  )
);
results.push(
  runHygieneProbe(
    "probe-Rule10-identity-handler-silent-pass",
    "src/readside/BadUnknown.scala",
    `package demo\nobject BadUnknown { val h = handlers.getOrElse(k, identityHandler) }\n`,
    "HYGIENE_FABRICATED_MAX_DEFAULT"
  )
);

// 5. Rule 15: File size > 600 LOC
results.push(
  runHygieneProbe(
    "probe-Rule15-file-size-over-600",
    "src/readside/TooBig.scala",
    "package demo\nobject TooBig {\n" + Array.from({ length: 605 }, (_, i) => `  val v${i}: Int = 1`).join("\n") + "\n}\n",
    "HYGIENE_FILE_SIZE_LIMIT"
  )
);

// 6. Rule 8: Swallowed error
results.push(
  runHygieneProbe(
    "probe-Rule8-swallowed-error",
    "src/readside/BadTry.scala",
    `package demo\nimport scala.util.Try\nobject BadTry { def f(s: String): Option[Int] = Try(s.toInt).toOption }\n`,
    "HYGIENE_SWALLOWED_ERROR"
  )
);

// 7. Rule 9: Domain require/throw
results.push(
  runHygieneProbe(
    "probe-Rule9-domain-require-throw",
    "src/readside/BadRequire.scala",
    `package demo\nobject BadRequire { def f(n: Int): Int = { require(n > 0); n } }\n`,
    "HYGIENE_DOMAIN_REQUIRE_OR_THROW"
  )
);

// 8. Rule 6: Fail-open Option.exists/forall guard
results.push(
  runHygieneProbe(
    "probe-Rule6-option-exists-guard",
    "src/readside/BadGuard.scala",
    `package demo\nobject BadGuard { def ok(m: Map[String, Int], k: String): Boolean = m.get(k).exists(_ > 0) }\n`,
    "HYGIENE_OPTION_GUARD_EXISTS_FORALL"
  )
);

// 9. Rule 21: Scattered error code, hardcoded string, magic number
results.push(
  runHygieneProbe(
    "probe-Rule21-scattered-error-code",
    "src/readside/BadErr.scala",
    `package demo\nobject BadErr { def f(): Either[String, Int] = Left("BAD_CODE") }\n`,
    "HYGIENE_SCATTERED_ERROR_CODE"
  )
);
results.push(
  runHygieneProbe(
    "probe-Rule21-magic-number",
    "src/readside/BadNum.scala",
    `package demo\nobject BadNum { def f(x: Int): Int = x * 42 }\n`,
    "HYGIENE_MAGIC_NUMBER"
  )
);

// 10. R-22 Protobuf Journal Gate probes (positive control + 4 negative probes)
results.push(
  runProtobufProbe(
    "probe-R22-protobuf-positive-control",
    (dir) => {
      writeRel(
        dir,
        "src/main/resources/reference.conf",
        `akka.actor.allow-java-serialization = off\nakka.actor.serializers { demo-proto = "demo.DemoSerializer" }\nakka.actor.serialization-bindings { "demo.DemoEvent" = demo-proto }\n`
      );
      writeRel(
        dir,
        "src/main/scala/demo/DemoState.scala",
        `package demo\nsealed trait DemoEvent\nobject DemoEvent { final case class Created(id: String) extends DemoEvent }\n`
      );
      writeRel(
        dir,
        "src/main/scala/demo/DemoSerializer.scala",
        `package demo\nclass DemoSerializer extends SerializerWithStringManifest { def f(b: Array[Byte]) = proto.DemoPO.parseFrom(b) }\n`
      );
      writeRel(
        dir,
        "src/main/scala/demo/DemoEntity.scala",
        `package demo\nobject DemoEntity { def apply() = EventSourcedBehavior[String, DemoEvent, String](null, "", null, null) }\n`
      );
    },
    null
  )
);
results.push(
  runProtobufProbe(
    "probe-R22-jackson-journal-binding-rejected",
    (dir) => {
      writeRel(
        dir,
        "src/main/resources/reference.conf",
        `akka.actor.serialization-bindings { "demo.DemoEvent" = jackson-json }\n`
      );
    },
    "R-22:NON_PROTOBUF_BINDING"
  )
);
results.push(
  runProtobufProbe(
    "probe-R22-unbound-eventsourced-event-rejected",
    (dir) => {
      writeRel(dir, "src/main/resources/reference.conf", `akka.actor.allow-java-serialization = off\n`);
      writeRel(
        dir,
        "src/main/scala/demo/UnboundEntity.scala",
        `package demo\nsealed trait UnboundEvent\nobject UnboundEntity { def apply() = EventSourcedBehavior[String, UnboundEvent, String](null, "", null, null) }\n`
      );
    },
    "R-22:UNBOUND_JOURNAL_EVENT"
  )
);
results.push(
  runProtobufProbe(
    "probe-R22-duplicate-write-event-case-class-in-readside",
    (dir) => {
      writeRel(dir, "src/main/resources/reference.conf", `akka.actor.allow-java-serialization = off\n`);
      writeRel(
        dir,
        "src/main/scala/demo/OrderState.scala",
        `package demo\nsealed trait OrderEvent\nobject OrderEvent { final case class OrderCreated(id: String) extends OrderEvent }\n`
      );
      writeRel(
        dir,
        "src/main/scala/demo/readside/OrderMirror.scala",
        `package demo.readside\nobject OrderMirror { final case class OrderCreated(id: String) }\n`
      );
    },
    "R-22:DUPLICATE_WRITE_EVENT_CASE_CLASS"
  )
);
results.push(
  runProtobufProbe(
    "probe-R22-java-serialization-enabled-rejected",
    (dir) => {
      writeRel(dir, "src/main/resources/reference.conf", `akka.actor.allow-java-serialization = on\n`);
    },
    "R-22:JAVA_SERIALIZATION_ENABLED"
  )
);

// 11. R-24 Akka Projection Framework Ownership & Rule 8 silent-drop probes
results.push(
  runHygieneProbe(
    "probe-R24-manual-offset-store-dml-rejected",
    "src/readside/BadOffsetDml.scala",
    `package demo\nobject BadOffsetDml { val sql = "DELETE FROM akka_projection_offset_store WHERE projection_key = ?" }\n`,
    "HYGIENE_PROJECTION_FRAMEWORK_FIGHT"
  )
);
results.push(
  runHygieneProbe(
    "probe-R24-handler-manual-commit-rejected",
    "src/readside/BadHandlerCommit.scala",
    `package demo\nobject BadHandlerCommit { def p(session: { def commit(): Unit }): Unit = session.commit() }\n`,
    "HYGIENE_PROJECTION_FRAMEWORK_FIGHT"
  )
);
results.push(
  runHygieneProbe(
    "probe-R24-jvm-reentrant-lock-crutch-rejected",
    "src/readside/BadLock.scala",
    `package demo\nobject BadLock { val lk = new ReentrantLock() }\n`,
    "HYGIENE_PROJECTION_FRAMEWORK_FIGHT"
  )
);
results.push(
  runHygieneProbe(
    "probe-Rule8-discarded-store-save-result-rejected",
    "src/readside/BadDiscard.scala",
    `package demo\nobject BadDiscard { def f(store: { def saveState(x: Int): Int }): Unit = { val _ = store.saveState(1) } }\n`,
    "HYGIENE_DISCARDED_SIDE_EFFECT_RESULT"
  )
);
results.push(
  runHygieneProbe(
    "probe-Rule8-silent-meta-or-dual-slot-fallback-rejected",
    "src/readside/BadMetaFallback.scala",
    `package demo\nobject BadMetaFallback { def f(opt: Option[Int]): Any = opt.getOrElse(ProjectionLifecycle.Running) }\n`,
    "HYGIENE_SILENT_SLOT_FALLBACK"
  )
);

// 12. P1 / G2 Layer Boundary (ArchUnit-lite) positive control + negative probes
results.push(
  runHygieneProbe(
    "probe-P1-infra-jdbc-import-allowed",
    "src/readside/JdbcReadSideStore.scala",
    `package demo\nimport java.sql.Connection\nobject JdbcReadSideStore { def ok(c: Connection): Boolean = c != null }\n`,
    null
  )
);
results.push(
  runHygieneProbe(
    "probe-P1-domain-folder-jdbc-import-rejected",
    "src/readside/LotReadSideFolder.scala",
    `package demo\nimport java.sql.Connection\nobject LotReadSideFolder { def bad(c: Connection): Unit = () }\n`,
    "HYGIENE_LAYER_BOUNDARY_VIOLATION"
  )
);
results.push(
  runHygieneProbe(
    "probe-P1-domain-validator-sql-dml-rejected",
    "src/readside/LotReadSideValidator.scala",
    `package demo\nobject LotReadSideValidator { val q = "SELECT payload_json FROM monarch_rs_lot_view" }\n`,
    "HYGIENE_LAYER_BOUNDARY_VIOLATION"
  )
);

// 13. R-23 Production-Safe Defaults & G7 Meta Watermark Cursor Ban probes
results.push(
  runHygieneProbe(
    "probe-R23-h2-default-dialect-rejected",
    "src/readside/BadSettings.scala",
    `package demo\nobject BadSettings { def create(jdbcDialect: JdbcSqlDialect = JdbcSqlDialect.H2): Int = 0 }\n`,
    "HYGIENE_UNSAFE_PRODUCTION_DEFAULT"
  )
);
results.push(
  runHygieneProbe(
    "probe-R23-autocreatetables-true-default-rejected",
    "src/readside/BadStoreOpen.scala",
    `package demo\nobject BadStoreOpen { def open(autoCreateTables: Boolean = true): Int = 0 }\n`,
    "HYGIENE_UNSAFE_PRODUCTION_DEFAULT"
  )
);
results.push(
  runHygieneProbe(
    "probe-G7-meta-lastGlobalSeq-as-cursor-rejected",
    "src/readside/BadCursor.scala",
    `package demo\nobject BadCursor { def run(src: { def pollAfter(s: Long, l: Int): Unit }, state: { def lastGlobalSeq: Long }): Unit = src.pollAfter(state.lastGlobalSeq, 1) }\n`,
    "HYGIENE_META_WATERMARK_AS_CURSOR"
  )
);

// 14. R-27 Projection Metadata FOR UPDATE, R-28 Lock-Anchor DELETE Ban, R-29 Play Environment.simple Ban & Test LOC Cap probes
results.push(
  runHygieneProbe(
    "probe-R27-meta-write-without-for-update-rejected",
    "src/readside/BadMetaStore.scala",
    `package demo\nobject BadMetaStore { val sql = "UPDATE monarch_rs_projection_meta SET projection_phase = ? WHERE singleton_id = ?" }\n`,
    "HYGIENE_JDBC_SLOT_META_WITHOUT_FOR_UPDATE"
  )
);
results.push(
  runHygieneProbe(
    "probe-R28-for-update-table-deleted-rejected",
    "src/readside/BadMetaDelete.scala",
    `package demo\nobject BadMetaDelete { val sql = "DELETE FROM monarch_rs_projection_meta" }\n`,
    "HYGIENE_FOR_UPDATE_TABLE_DELETED"
  )
);
results.push(
  runHygieneProbe(
    "probe-R29-play-environment-simple-rejected",
    "src/readside/BadPlayServer.scala",
    `package demo\nobject BadPlayServer { def mk(): Any = Environment.simple(path = new java.io.File(".")) }\n`,
    "HYGIENE_PLAY_ENVIRONMENT_SIMPLE_IN_PROD"
  )
);
{
  const dir = mkTmp("monarch-probe-r27-testloc-");
  try {
    writeRel(dir, ".baseline.json", JSON.stringify({ schema: "scala-hygiene-baseline/v2", files: {} }));
    writeRel(dir, "src/CleanMain.scala", `package demo\nobject CleanMain\n`);
    writeRel(dir, "test/HugeNewSpec.scala", `package demo\nclass HugeNewSpec {\n${"  val x = 0\n".repeat(1505)}}\n`);
    const res = spawnSync(
      process.execPath,
      [
        hygieneScript,
        "--root",
        path.join(dir, "src"),
        "--test-root",
        path.join(dir, "test"),
        "--baseline",
        path.join(dir, ".baseline.json"),
      ],
      { cwd: dir, encoding: "utf8" }
    );
    const out = `${res.stdout}\n${res.stderr}`;
    const ok = res.status !== 0 && out.includes("HYGIENE_TEST_FILE_LOC_CAP");
    results.push({
      name: "probe-R27-test-file-over-1500-loc-rejected",
      ok,
      detail: ok
        ? "RED-AS-REQUIRED (HYGIENE_TEST_FILE_LOC_CAP)"
        : `expected RED with HYGIENE_TEST_FILE_LOC_CAP, got rc=${res.status}: ${out.trim().slice(0, 200)}`,
    });
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

// 15. R-25 Unregistered build.sbt Compile dependency negative probe (when KB binding exists)
if (fs.existsSync(bindingScript) && fs.existsSync(path.resolve(repoRoot, "../knowledge_base/monarch/slice_specs/wave_2b2/wave_2b2.runtime-binding.json"))) {
  const dir = mkTmp("monarch-probe-r25-");
  try {
    const origBuild = fs.readFileSync(path.resolve(repoRoot, "build.sbt"), "utf8");
    const badBuild = `${origBuild}\nlibraryDependencies += "io.circe" %% "circe-core" % "0.14.6"\n`;
    const badBuildPath = path.join(dir, "build.sbt");
    fs.writeFileSync(badBuildPath, badBuild, "utf8");
    const res = spawnSync(
      process.execPath,
      [bindingScript, "--allow-unimplemented-gaps", "--build-sbt", badBuildPath],
      { cwd: repoRoot, encoding: "utf8" }
    );
    const out = `${res.stdout}\n${res.stderr}`;
    const ok = res.status !== 0 && out.includes("BINDING_UNREGISTERED_COMPILE_DEPENDENCY");
    results.push({
      name: "probe-R25-unregistered-compile-dep-rejected",
      ok,
      detail: ok
        ? "RED-AS-REQUIRED (BINDING_UNREGISTERED_COMPILE_DEPENDENCY)"
        : `expected RED with BINDING_UNREGISTERED_COMPILE_DEPENDENCY, got rc=${res.status}: ${out.trim().slice(0, 200)}`,
    });
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

// 16. R-34 Wave 2b4 Zero-Tolerance Hygiene Probes (PostStop, sealed wildcard, Long overflow, stale timer ABA, dead Settings)
results.push(
  runHygieneProbe(
    "probe-R34-timers-without-poststop-cancel-rejected",
    "src/custody/BadTimerActor.scala",
    `package demo\nobject BadTimerActor { def apply() = Behaviors.withTimers[Int] { timers => Behaviors.empty } }\n`,
    "HYGIENE_TIMERS_WITHOUT_POSTSTOP_CANCEL"
  )
);
results.push(
  runHygieneProbe(
    "probe-R34-timers-with-poststop-cancel-allowed",
    "src/custody/GoodTimerActor.scala",
    `package demo\nobject GoodTimerActor { def apply() = Behaviors.withTimers[Int] { timers => val _ = (PostStop, timers.cancelAll()); Behaviors.empty } }\n`,
    null
  )
);
results.push(
  runHygieneProbe(
    "probe-R34-sealed-silent-wildcard-ledger-rejected",
    "src/custody/BadWildcardLedger.scala",
    `package demo\nobject BadWildcardLedger { def f(x: Any, ledger: Int): Int = x match { case 1 => ledger; case _ => ledger } }\n`,
    "HYGIENE_SEALED_SILENT_WILDCARD"
  )
);
results.push(
  runHygieneProbe(
    "probe-R34-cap-addition-overflow-rejected",
    "src/custody/BadCapOverflow.scala",
    `package demo\nobject BadCapOverflow { def ok(occupiedItems: Long, reservedItems: Long, maxItems: Long): Boolean = occupiedItems + reservedItems >= maxItems }\n`,
    "HYGIENE_CAP_ADDITION_OVERFLOW"
  )
);
results.push(
  runHygieneProbe(
    "probe-R34-cap-subtraction-safe-allowed",
    "src/custody/GoodCapSafe.scala",
    `package demo\nobject GoodCapSafe { def ok(occupiedItems: Long, reservedItems: Long, maxItems: Long): Boolean = occupiedItems >= maxItems - reservedItems }\n`,
    null
  )
);
results.push(
  runHygieneProbe(
    "probe-R34-stale-timer-wildcard-cancel-rejected",
    "src/custody/BadStaleTimer.scala",
    `package demo\nobject BadStaleTimer { def handleLeaseTick(opt: Option[Int], timers: { def cancel(k: Int): Unit }): Unit = opt match { case Some(1) => (); case _ => timers.cancel(1) } }\n`,
    "HYGIENE_STALE_TIMER_CANCEL_ON_OTHER"
  )
);
results.push(
  runHygieneProbe(
    "probe-R34-dead-settings-field-rejected",
    "src/custody/BadDeadSettings.scala",
    `package demo\nfinal case class DemoSettings(unusedLeaseTtl: Long)\n`,
    "HYGIENE_DEAD_SETTINGS_FIELD"
  )
);
results.push(
  runHygieneProbe(
    "probe-R35-redundant-finite-duration-upper-bound-rejected",
    "src/custody/BadDurationSettings.scala",
    `package demo\nimport scala.concurrent.duration.FiniteDuration\nobject BadDurationSettings { def check(d: FiniteDuration): Boolean = d.toMillis >= 1L && d.toMillis <= MaxFiniteDurationMillis }\n`,
    "HYGIENE_REDUNDANT_FINITE_DURATION_UPPER_BOUND"
  )
);
results.push(
  runHygieneProbe(
    "probe-R35-finite-duration-positive-only-allowed",
    "src/custody/GoodDurationSettings.scala",
    `package demo\nimport scala.concurrent.duration.FiniteDuration\nobject GoodDurationSettings { def check(d: FiniteDuration): Boolean = d.toMillis >= 1L }\n`,
    null
  )
);
results.push(
  runHygieneProbe(
    "probe-R36-duplicate-timer-math-rejected",
    "src/custody/BadDupTimer.scala",
    `package demo\nobject BadDupTimer { private[custody] def safeDeadlineMillis(a: Long, b: Long): Long = a + b }\n`,
    "HYGIENE_DUPLICATE_TIMER_MATH"
  )
);
results.push(
  runHygieneProbe(
    "probe-R36-single-source-custody-timer-math-allowed",
    "src/custody/CustodyTimerMath.scala",
    `package demo\nobject CustodyTimerMath { def safeDeadlineMillis(a: Long, b: Long): Long = a + b }\n`,
    null
  )
);

// R-36 test-file class-tag weak assertion probe (negative + positive control)
{
  const runTestWeakProbe = (name, relTestPath, content, expectedRule) => {
    const dir = mkTmp("monarch-probe-test-weak-");
    try {
      writeRel(dir, ".baseline.json", JSON.stringify({ schema: "scala-hygiene-baseline/v2", files: {} }));
      writeRel(dir, "src/custody/Empty.scala", "package demo\nobject Empty\n");
      writeRel(dir, relTestPath, content);
      const res = spawnSync(
        process.execPath,
        [
          hygieneScript,
          "--root",
          path.join(dir, "src"),
          "--test-root",
          path.join(dir, "test"),
          "--baseline",
          path.join(dir, ".baseline.json"),
        ],
        { cwd: dir, encoding: "utf8" }
      );
      const out = `${res.stdout}\n${res.stderr}`;
      if (expectedRule === null) {
        return res.status === 0
          ? { name, ok: true, detail: "PASS-CONTROL (green as required)" }
          : { name, ok: false, detail: `expected PASS, got rc=${res.status}: ${out.trim()}` };
      }
      return res.status !== 0 && out.includes(expectedRule)
        ? { name, ok: true, detail: `RED-AS-REQUIRED (${expectedRule})` }
        : { name, ok: false, detail: `expected RED with ${expectedRule}, got rc=${res.status}: ${out.trim().slice(0, 200)}` };
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  };
  results.push(
    runTestWeakProbe(
      "probe-R36-weak-assertion-class-tag-rejected",
      "test/custody/BadClassTagSpec.scala",
      `package demo\nclass BadClassTagSpec { def t(x: Any): Boolean = x.getClass.getSimpleName == "Done" }\n`,
      "HYGIENE_WEAK_ASSERTION_CLASS_TAG"
    )
  );
  results.push(
    runTestWeakProbe(
      "probe-R36-tck-driver-adapter-class-tag-allowed",
      "test/custody/GoodContractTckDriversSpec.scala",
      `package demo\nclass GoodContractTckDriversSpec { def evName(x: Any): String = x.getClass.getSimpleName }\n`,
      null
    )
  );
  results.push(
    runTestWeakProbe(
      "probe-R38-poll-swallowed-store-error-rejected",
      "test/readside/ReadSideSpatialPollSpec.scala",
      `package demo\nclass ReadSideSpatialPollSpec { def ok(e: Either[String, Boolean]): Boolean = e.fold(_ => false, identity) }\n`,
      "HYGIENE_POLL_SWALLOWED_STORE_ERROR"
    )
  );
}
results.push(
  runHygieneProbe(
    "probe-R38-raw-custody-codec-format-rejected",
    "src/readside/ReadSideJsonCodecs.scala",
    `package demo\nobject ReadSideJsonCodecs { implicit val custodyPartitionRowFormat: OFormat[CustodyPartitionRow] = Json.format[CustodyPartitionRow] }\n`,
    "HYGIENE_RAW_CUSTODY_CODEC_FORMAT"
  )
);
results.push(
  runHygieneProbe(
    "probe-R38-unused-readside-message-const-rejected",
    "src/readside/ReadSideMessages.scala",
    `package demo\nobject ReadSideMessages { val MsgUnusedDeadConst: String = "dead" }\n`,
    "HYGIENE_UNUSED_READSIDE_MESSAGE_CONST"
  )
);
results.push(
  runHygieneProbe(
    "probe-R39-fail-open-option-forall-rejected",
    "src/readside/DemoSpatialHelper.scala",
    `package demo\nobject DemoSpatialHelper { def ok(wo: Option[String], exp: String): Boolean = wo.forall(_ == exp); def bad(m: { def workOrderId: Option[String] }, exp: String): Boolean = m.workOrderId.forall(_ == exp) }\n`,
    "HYGIENE_FAIL_OPEN_OPTION_FORALL"
  )
);
results.push(
  runHygieneProbe(
    "probe-R39-jdbc-option-empty-string-rejected",
    "src/readside/JdbcCustodyReadSideSchema.scala",
    `package demo\nobject JdbcCustodyReadSideSchema { def bind(ps: { def setString(i: Int, v: String): Unit }, area: Option[String]): Unit = ps.setString(1, area.getOrElse("")) }\n`,
    "HYGIENE_JDBC_OPTION_EMPTY_STRING"
  )
);
results.push(
  runHygieneProbe(
    "probe-R39-hot-query-full-load-state-rejected",
    "src/readside/ReadSideQueryHandler.scala",
    `package demo\nobject ReadSideQueryHandler { def snap(store: { def loadState(): Int }): Int = store.loadState() }\n`,
    "HYGIENE_READSIDE_HOT_QUERY_FULL_LOAD_STATE"
  )
);
results.push(
  runHygieneProbe(
    "probe-R41-unsafe-traversable-method-rejected",
    "src/custody/BadPlanner.scala",
    `package demo\nobject BadPlanner { def first(xs: Vector[Int]): Int = xs.head }\n`,
    "HYGIENE_UNSAFE_TRAVERSABLE_METHOD"
  )
);
results.push(
  runHygieneProbe(
    "probe-R41-math-max-allowed",
    "src/custody/GoodPlanner.scala",
    `package demo\nobject GoodPlanner { def clamp(a: Long, b: Long): Long = math.max(a, b) }\n`,
    null
  )
);

const failed = results.filter((r) => !r.ok);
for (const r of results) {
  console.log(`${r.ok ? "PASS" : "FAIL"} [${r.name}]: ${r.detail}`);
}
if (failed.length > 0) {
  console.error(`\nFAILED: ${failed.length}/${results.length} probes did not behave as expected.`);
  process.exit(1);
}
const positiveCount = results.filter((r) => r.detail.startsWith("PASS-CONTROL")).length;
console.log(`\nALL ${results.length}/${results.length} SCALA CHECK PROBES PASSED (${positiveCount} positive controls + ${results.length - positiveCount} negative probes RED-AS-REQUIRED).`);
