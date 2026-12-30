#!/usr/bin/env node
/**
 * Negative Probe Self-Test Suite for TypeScript Lint & Hygiene Gates (R-30 / G1 Fence-Verifies-Fence)
 *
 * Proves EVERY ESLint rule (strictTypeChecked + layer overrides + immutability + React/RxJS)
 * AND EVERY ts-hygiene-gate.mjs rule (15 zero-tolerance categories) actually fails RED-AS-REQUIRED
 * on intentional negative fixtures and passes cleanly on positive control fixtures.
 *
 * All temporary probe files live exclusively under os.tmpdir() and are removed in finally.
 *
 * Usage:
 *   node scripts/verify-ts-lint-probes.mjs
 */

import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { spawnSync } from "node:child_process";

const monitorUiDir = path.resolve(import.meta.dirname, "..");
const hygieneScript = path.join(monitorUiDir, "scripts", "ts-hygiene-gate.mjs");
const eslintBin = path.join(monitorUiDir, "node_modules", ".bin", "eslint");

function mkTmp(prefix) {
  return fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), prefix)));
}

function writeRel(base, rel, content) {
  const full = path.join(base, rel);
  fs.mkdirSync(path.dirname(full), { recursive: true });
  fs.writeFileSync(full, content, "utf8");
}

function runHygieneProbe(name, relPath, content, expectedRule) {
  const dir = mkTmp("monarch-ts-hygiene-probe-");
  try {
    writeRel(dir, relPath, content);
    const res = spawnSync(process.execPath, [hygieneScript, "--root", dir], {
      cwd: monitorUiDir,
      encoding: "utf8",
    });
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
        detail: `expected RED with ${expectedRule}, got rc=${res.status}: ${out.trim().slice(0, 220)}`,
      };
    }
    return { name, ok: true, detail: `RED-AS-REQUIRED (${expectedRule})` };
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

/**
 * Runs ESLint once across an isolated temp sandbox containing all ESLint probes (1 positive control + N negative probes),
 * symlinking monitor-ui/node_modules and copying tsconfig.json + eslint.config.js so zero files are created in repo.
 */
function runEslintProbeBatch(probes) {
  const dir = mkTmp("monarch-ts-eslint-probes-");
  try {
    fs.symlinkSync(path.join(monitorUiDir, "node_modules"), path.join(dir, "node_modules"), "dir");
    fs.copyFileSync(path.join(monitorUiDir, "tsconfig.json"), path.join(dir, "tsconfig.json"));
    fs.copyFileSync(path.join(monitorUiDir, "eslint.config.js"), path.join(dir, "eslint.config.js"));
    fs.writeFileSync(path.join(dir, "package.json"), JSON.stringify({ type: "module" }), "utf8");

    for (const p of probes) {
      writeRel(dir, p.relPath, p.content);
    }

    const res = spawnSync(eslintBin, ["--format", "json", "src"], {
      cwd: dir,
      encoding: "utf8",
    });

    if (!res.stdout.trim().startsWith("[")) {
      return probes.map((p) => ({
        name: p.name,
        ok: false,
        detail: `ESLint execution error rc=${res.status}: ${res.stderr.slice(0, 300)}`,
      }));
    }

    const report = JSON.parse(res.stdout);
    const byRel = new Map();
    for (const fileResult of report) {
      const rel = path.relative(dir, fileResult.filePath).replace(/\\/g, "/");
      byRel.set(rel, fileResult.messages);
    }

    return probes.map((p) => {
      const msgs = byRel.get(p.relPath) ?? [];
      if (p.expectedRule === null) {
        if (msgs.length > 0) {
          return {
            name: p.name,
            ok: false,
            detail: `expected 0 ESLint errors, got: ${msgs.map((m) => `${m.ruleId}:${m.message}`).join(" | ")}`,
          };
        }
        return { name: p.name, ok: true, detail: "PASS-CONTROL (green as required)" };
      }
      const matched = msgs.some(
        (m) =>
          m.ruleId === p.expectedRule &&
          (p.expectedMessageSubstr === undefined || m.message.includes(p.expectedMessageSubstr))
      );
      if (!matched) {
        return {
          name: p.name,
          ok: false,
          detail: `expected RED (${p.expectedRule}), got: ${
            msgs.map((m) => `${m.ruleId}:${m.message}`).join(" | ") || "(0 errors)"
          }`,
        };
      }
      return { name: p.name, ok: true, detail: `RED-AS-REQUIRED (${p.expectedRule})` };
    });
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

const results = [];

// ============================================================================
// PART A: ts-hygiene-gate.mjs probes (1 positive control + 15 zero-tolerance rules)
// ============================================================================
results.push(
  runHygieneProbe(
    "hygiene-positive-control",
    "src/state/cleanSample.ts",
    `const MAX_LIMIT = 50;\nexport function check(x: number): boolean {\n  return x >= 0 && x <= MAX_LIMIT;\n}\n`,
    null
  )
);
results.push(
  runHygieneProbe(
    "hygiene-01-forbidden-business-word",
    "src/components/BadLabel.tsx",
    `export const label = "wafer lot status";\n`,
    "TS_HYGIENE_FORBIDDEN_BUSINESS_WORD"
  )
);
results.push(
  runHygieneProbe(
    "hygiene-02-raw-json-parse-outside-codec",
    "src/streams/badStream.ts",
    `export function parse(raw: string): unknown { return JSON.parse(raw); }\n`,
    "TS_HYGIENE_RAW_JSON_PARSE_OUTSIDE_CODEC"
  )
);
results.push(
  runHygieneProbe(
    "hygiene-03-fabricated-max-default",
    "src/state/badDefault.ts",
    `export function cap(n: number | undefined): number { return n ?? Number.MAX_SAFE_INTEGER; }\n`,
    "TS_HYGIENE_FABRICATED_MAX_DEFAULT"
  )
);
results.push(
  runHygieneProbe(
    "hygiene-04-swallowed-error",
    "src/streams/badCatch.ts",
    `export function load(p: Promise<number>): Promise<number | null> { return p.catch(() => null); }\n`,
    "TS_HYGIENE_SWALLOWED_ERROR"
  )
);
results.push(
  runHygieneProbe(
    "hygiene-05-silent-default-wildcard",
    "src/state/badSwitch.ts",
    `export function fold(state: number, kind: string): number { switch (kind) { default: return state; } }\n`,
    "TS_HYGIENE_SILENT_DEFAULT_WILDCARD"
  )
);
results.push(
  runHygieneProbe(
    "hygiene-06-conservation-clamp",
    "src/state/badClamp.ts",
    `export function calc(inFlight: number, done: number): number { return Math.max(0, inFlight - done); }\n`,
    "TS_HYGIENE_CONSERVATION_CLAMP"
  )
);
results.push(
  runHygieneProbe(
    "hygiene-07-scattered-error-code",
    "src/state/badErr.ts",
    `export const err = { ok: false, rejectCode: "INLINE_BAD_CODE" };\n`,
    "TS_HYGIENE_SCATTERED_ERROR_CODE"
  )
);
results.push(
  runHygieneProbe(
    "hygiene-08-hardcoded-string",
    "src/state/badStr.ts",
    `export function isBad(s: string): boolean { return s === "PROJECTION_HALTED"; }\n`,
    "TS_HYGIENE_HARDCODED_STRING"
  )
);
results.push(
  runHygieneProbe(
    "hygiene-09-magic-number",
    "src/state/badMagic.ts",
    `export function scale(n: number): number { return n * 42; }\n`,
    "TS_HYGIENE_MAGIC_NUMBER"
  )
);
results.push(
  runHygieneProbe(
    "hygiene-10-unsafe-dom-or-secret",
    "src/components/BadHtml.tsx",
    `export const props = { dangerouslySetInnerHTML: { __html: "x" } };\n`,
    "TS_HYGIENE_UNSAFE_DOM_OR_SECRET"
  )
);
results.push(
  runHygieneProbe(
    "hygiene-11-file-size-over-600",
    "src/state/tooBig.ts",
    Array.from({ length: 605 }, (_, i) => `export const v${i} = 1;`).join("\n") + "\n",
    "TS_HYGIENE_FILE_SIZE_LIMIT"
  )
);
results.push(
  runHygieneProbe(
    "hygiene-12-rxjs-bypass-in-component",
    "src/components/BadFetch.tsx",
    `export function load(): void { void fetch("/monitor/health"); }\n`,
    "TS_HYGIENE_RXJS_BYPASS_IN_COMPONENT"
  )
);
results.push(
  runHygieneProbe(
    "hygiene-13-layer-boundary-violation",
    "src/state/badImport.ts",
    `import { Observable } from "rxjs";\nexport type X = Observable<number>;\n`,
    "TS_HYGIENE_LAYER_BOUNDARY_VIOLATION"
  )
);
results.push(
  runHygieneProbe(
    "hygiene-14-test-file-loc-cap",
    "src/state/tooBig.test.ts",
    Array.from({ length: 1505 }, (_, i) => `export const t${i} = 1;`).join("\n") + "\n",
    "TS_HYGIENE_TEST_FILE_LOC_CAP"
  )
);
results.push(
  runHygieneProbe(
    "hygiene-15-weak-assertion",
    "src/state/weak.test.ts",
    `export function run(x: unknown): void { expect(x).toBeTruthy(); }\n`,
    "TS_HYGIENE_WEAK_ASSERTION"
  )
);
results.push(
  runHygieneProbe(
    "hygiene-16-backtick-scattered-error-code",
    "src/state/badBacktickErr.ts",
    "export const err = { rejectCode: `INLINE_BACKTICK_CODE` };\n",
    "TS_HYGIENE_SCATTERED_ERROR_CODE"
  )
);
results.push(
  runHygieneProbe(
    "hygiene-17-multiline-swallowed-error",
    "src/streams/badMultiCatch.ts",
    "export function load(p: Promise<number>): Promise<number | null> {\n  return p.catch(\n    () => null\n  );\n}\n",
    "TS_HYGIENE_SWALLOWED_ERROR"
  )
);
results.push(
  runHygieneProbe(
    "hygiene-18-app-tsx-rxjs-bypass",
    "src/App.tsx",
    `export function App(): null { void fetch("/monitor/health"); return null; }\n`,
    "TS_HYGIENE_RXJS_BYPASS_IN_COMPONENT"
  )
);
results.push(
  runHygieneProbe(
    "hygiene-19-nested-subdir-layer-import",
    "src/state/nested/badDeepImport.ts",
    `import { x } from "../../streams/monitorStore";\nexport const y = x;\n`,
    "TS_HYGIENE_LAYER_BOUNDARY_VIOLATION"
  )
);

// ============================================================================
// PART B: ESLint + typescript-eslint strictTypeChecked probes (1 control + 16 rules)
// ============================================================================
const eslintProbes = [
  {
    name: "eslint-positive-control",
    relPath: "src/state/cleanReducer.ts",
    content: [
      `export type Mode = "ReadOnly" | "Control";`,
      `export function nextLabel(mode: Mode): string {`,
      `  switch (mode) {`,
      `    case "ReadOnly":`,
      `      return "READ_ONLY";`,
      `    case "Control":`,
      `      return "CONTROL";`,
      `  }`,
      `}`,
      ``,
    ].join("\n"),
    expectedRule: null,
  },
  {
    name: "eslint-01-no-explicit-any",
    relPath: "src/state/badAny.ts",
    content: `export function id(x: any): number { return 1; }\n`,
    expectedRule: "@typescript-eslint/no-explicit-any",
  },
  {
    name: "eslint-02-no-type-assertion-as",
    relPath: "src/state/badAs.ts",
    content: `export function cast(x: unknown): string { return x as string; }\n`,
    expectedRule: "@typescript-eslint/consistent-type-assertions",
  },
  {
    name: "eslint-03-no-non-null-assertion",
    relPath: "src/state/badBang.ts",
    content: `export function unwrap(x: string | undefined): string { return x!; }\n`,
    expectedRule: "@typescript-eslint/no-non-null-assertion",
  },
  {
    name: "eslint-04-no-ts-ignore",
    relPath: "src/state/badIgnore.ts",
    content: `// @ts-ignore\nexport const v: number = 1;\n`,
    expectedRule: "@typescript-eslint/ban-ts-comment",
  },
  {
    name: "eslint-05-switch-exhaustiveness-even-with-default",
    relPath: "src/state/badExhaustive.ts",
    content: [
      `export type Phase = "Running" | "Halted" | "Rebuilding";`,
      `export function label(p: Phase): number {`,
      `  switch (p) {`,
      `    case "Running":`,
      `      return 1;`,
      `    default:`,
      `      return 0;`,
      `  }`,
      `}`,
      ``,
    ].join("\n"),
    expectedRule: "@typescript-eslint/switch-exhaustiveness-check",
  },
  {
    name: "eslint-06-strict-boolean-expressions",
    relPath: "src/state/badBool.ts",
    content: `export function hasName(name: string | undefined): boolean { if (name) { return true; } return false; }\n`,
    expectedRule: "@typescript-eslint/strict-boolean-expressions",
  },
  {
    name: "eslint-07-no-floating-promises",
    relPath: "src/streams/badPromise.ts",
    content: `export function fire(): void { Promise.resolve(1); }\n`,
    expectedRule: "@typescript-eslint/no-floating-promises",
  },
  {
    name: "eslint-08-no-throw-in-pure-state",
    relPath: "src/state/badThrow.ts",
    content: `export function fail(): never { throw new Error("boom"); }\n`,
    expectedRule: "no-restricted-syntax",
    expectedMessageSubstr: "must never throw",
  },
  {
    name: "eslint-09-no-let-mutation-in-pure-state",
    relPath: "src/state/badLet.ts",
    content: `export function count(): number { let n = 0; return n; }\n`,
    expectedRule: "no-restricted-syntax",
    expectedMessageSubstr: "100% immutable",
  },
  {
    name: "eslint-10-no-array-push-in-pure-state",
    relPath: "src/state/badPush.ts",
    content: `export function add(xs: number[]): number[] { xs.push(1); return xs; }\n`,
    expectedRule: "no-restricted-syntax",
    expectedMessageSubstr: "mutating Array methods",
  },
  {
    name: "eslint-11-no-date-now-in-pure-state",
    relPath: "src/state/badClock.ts",
    content: `export function now(): number { return Date.now(); }\n`,
    expectedRule: "no-restricted-properties",
    expectedMessageSubstr: "Date.now()",
  },
  {
    name: "eslint-12-no-while-loop",
    relPath: "src/streams/badWhile.ts",
    content: `export function spin(flag: boolean): number { while (flag) { return 1; } return 0; }\n`,
    expectedRule: "no-restricted-syntax",
    expectedMessageSubstr: "while loops",
  },
  {
    name: "eslint-13-complexity-over-10",
    relPath: "src/streams/badComplex.ts",
    content: [
      `export function tooComplex(n: number): number {`,
      `  if (n === 1) return 1;`,
      `  if (n === 2) return 2;`,
      `  if (n === 3) return 3;`,
      `  if (n === 4) return 4;`,
      `  if (n === 5) return 5;`,
      `  if (n === 6) return 6;`,
      `  if (n === 7) return 7;`,
      `  if (n === 8) return 8;`,
      `  if (n === 9) return 9;`,
      `  if (n === 10) return 10;`,
      `  return 0;`,
      `}`,
      ``,
    ].join("\n"),
    expectedRule: "complexity",
  },
  {
    name: "eslint-14-no-console",
    relPath: "src/streams/badConsole.ts",
    content: `export function log(msg: string): void { console.log(msg); }\n`,
    expectedRule: "no-console",
  },
  {
    name: "eslint-15-no-record-unknown-outside-protocol",
    relPath: "src/streams/badRecord.ts",
    content: `export function size(m: Record<string, unknown>): number { return Object.keys(m).length; }\n`,
    expectedRule: "no-restricted-syntax",
    expectedMessageSubstr: "Record<_, any|unknown>",
  },
  {
    name: "eslint-16-component-no-raw-subscribe",
    relPath: "src/components/BadSub.tsx",
    content: `import { of } from "rxjs";\nexport function BadSub(): null { of(1).subscribe(() => {}); return null; }\n`,
    expectedRule: "no-restricted-syntax",
    expectedMessageSubstr: "raw .subscribe()",
  },
  {
    name: "eslint-17-no-empty-catch",
    relPath: "src/streams/badEmptyCatch.ts",
    content: `export function safe(fn: () => number): number { try { return fn(); } catch (_e) {} return 0; }\n`,
    expectedRule: "no-empty",
  },
  {
    name: "eslint-18-no-param-reassign",
    relPath: "src/streams/badParam.ts",
    content: `export function mutate(obj: { count: number }): number { obj.count = 2; return obj.count; }\n`,
    expectedRule: "no-param-reassign",
  },
  {
    name: "eslint-19-explicit-function-return-type",
    relPath: "src/streams/badReturn.ts",
    content: `export function inferMe(x: number) { return x + 1; }\n`,
    expectedRule: "@typescript-eslint/explicit-function-return-type",
  },
  {
    name: "eslint-20-layer-boundary-state-no-react",
    relPath: "src/state/badReactImport.ts",
    content: `import { useState } from "react";\nexport const ref = useState;\n`,
    expectedRule: "no-restricted-imports",
  },
  {
    name: "eslint-21-component-no-raw-fetch",
    relPath: "src/components/BadComponentFetch.tsx",
    content: `export function load(): Promise<Response> { return fetch("/monitor/health"); }\n`,
    expectedRule: "no-restricted-globals",
    expectedMessageSubstr: "fetch",
  },
  {
    name: "eslint-22-protocol-no-throw",
    relPath: "src/protocol/badProtoThrow.ts",
    content: `export function decodeFail(): never { throw new Error("bad"); }\n`,
    expectedRule: "no-restricted-syntax",
    expectedMessageSubstr: "safeParse",
  },
  {
    name: "eslint-23-app-tsx-no-raw-fetch",
    relPath: "src/App.tsx",
    content: `export function App(): Promise<Response> { return fetch("/monitor/health"); }\n`,
    expectedRule: "no-restricted-globals",
    expectedMessageSubstr: "fetch",
  },
];

results.push(...runEslintProbeBatch(eslintProbes));

// R-30 & R-33 TS Hygiene Probes (RxJS tap+takeUntil cancellation trap & loose SHA-256 fingerprint schema)
results.push(
  runHygieneProbe(
    "hygiene-R30-rxjs-tap-next-with-takeUntil-rejected",
    "src/streams/badSse.ts",
    `import { Subject, of } from "rxjs";\nimport { tap, takeUntil } from "rxjs/operators";\nconst stop$ = new Subject<void>();\nexport const s$ = of(1).pipe(takeUntil(stop$), tap(() => { stop$.next(); }));\n`,
    "TS_HYGIENE_RXJS_TAP_CANCEL_SUBJECT"
  )
);
results.push(
  runHygieneProbe(
    "hygiene-R33-loose-fingerprint-zod-schema-rejected",
    "src/protocol/badAck.ts",
    `import { z } from "zod";\nexport const BadAck = z.object({ tokenFingerprintSha256: z.string().min(1) }).strict();\n`,
    "TS_HYGIENE_LOOSE_FINGERPRINT_SCHEMA"
  )
);
results.push(
  runHygieneProbe(
    "hygiene-R33-strict-64hex-fingerprint-zod-schema-allowed",
    "src/protocol/goodAck.ts",
    `import { z } from "zod";\nconst SHA256_HEX_REGEX = /^[0-9a-f]{64}$/;\nexport const GoodAck = z.object({ tokenFingerprintSha256: z.string().regex(SHA256_HEX_REGEX) }).strict();\n`,
    null
  )
);
results.push(
  runHygieneProbe(
    "hygiene-R40-wire-schema-silent-default-rejected",
    "src/protocol/badWireSchemas.ts",
    `import { z } from "zod";\nexport const BadSnap = z.object({ i11Status: z.string().default("PASS") }).strict();\n`,
    "TS_HYGIENE_WIRE_SCHEMA_SILENT_DEFAULT"
  )
);

let failed = 0;
for (const r of results) {
  const icon = r.ok ? "PASS" : "FAIL";
  console.log(`${icon} [${r.name}]: ${r.detail}`);
  if (!r.ok) failed++;
}

if (failed > 0) {
  console.error(`FAIL [verify-ts-lint-probes]: ${failed}/${results.length} probe(s) failed`);
  process.exit(1);
}
console.log(`PASS [verify-ts-lint-probes]: ${results.length}/${results.length} TypeScript lint & hygiene probes verified`);
