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

const failed = results.filter((r) => !r.ok);
for (const r of results) {
  console.log(`${r.ok ? "PASS" : "FAIL"} [${r.name}]: ${r.detail}`);
}
if (failed.length > 0) {
  console.error(`\nFAILED: ${failed.length}/${results.length} probes did not behave as expected.`);
  process.exit(1);
}
console.log(`\nALL ${results.length}/${results.length} SCALA CHECK PROBES PASSED (2 positive controls + ${results.length - 2} negative probes RED-AS-REQUIRED).`);
