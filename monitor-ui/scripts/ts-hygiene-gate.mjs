#!/usr/bin/env node
/**
 * Deterministic Fail-Closed TypeScript Static Hygiene Gate (R-30)
 *
 * Exact TypeScript counterpart to `scripts/scala-hygiene-gate.mjs` + Tier-0 redlines.
 * Enforces 15 ZERO-TOLERANCE static categories across `monitor-ui/` (no baseline grandfathering):
 *
 *   Production files (`src/` non-test + `index.html`):
 *     1. TS_HYGIENE_FORBIDDEN_BUSINESS_WORD      - 13 forbidden business words (MES|recipe|wafer|foup|etch|sftp|salary|fundcode|tenant|quota|prebatch|bank|fab)
 *     2. TS_HYGIENE_RAW_JSON_PARSE_OUTSIDE_CODEC - JSON.parse() or .json() outside src/protocol/ (Rule 1 / R-21)
 *     3. TS_HYGIENE_FABRICATED_MAX_DEFAULT       - Number.MAX_SAFE_INTEGER / Number.MAX_VALUE / Infinity fallbacks or identityHandler (Rules 7 & 10)
 *     4. TS_HYGIENE_SWALLOWED_ERROR              - Empty catch, single/multi-line .catch(() => null/undefined/{}/void 0), silent catchError(() => EMPTY), or `const _ = ...` (Rule 8)
 *     5. TS_HYGIENE_SILENT_DEFAULT_WILDCARD      - `default: return state` silent wildcard in src/state/ (Rule 3 / R-19)
 *     6. TS_HYGIENE_CONSERVATION_CLAMP           - Math.max(0, ...) clamping conservation counters/deltas (Rule 16 / R-17)
 *     7. TS_HYGIENE_SCATTERED_ERROR_CODE         - Inline string/template literals in rejectCode / errorCode fields outside constant pools (Rule 21)
 *     8. TS_HYGIENE_HARDCODED_STRING             - Bare UPPER_SNAKE_CASE or dotted.Event.vN literals (including backticks) outside const pools / protocol schemas (Rule 21)
 *     9. TS_HYGIENE_MAGIC_NUMBER                 - Bare numeric literals (excluding 0, 1, -1) in logic files outside named const declarations (Rule 21)
 *    10. TS_HYGIENE_UNSAFE_DOM_OR_SECRET         - dangerouslySetInnerHTML, .innerHTML, document.write, PrivateKey, BEGIN PRIVATE KEY (P1 Security)
 *    11. TS_HYGIENE_FILE_SIZE_LIMIT              - Production source file exceeding 600 LOC (Rule 15)
 *    12. TS_HYGIENE_RXJS_BYPASS_IN_COMPONENT     - Direct fetch(), new EventSource(), or .subscribe() inside src/components/ or src/App.tsx (R-24)
 *    13. TS_HYGIENE_LAYER_BOUNDARY_VIOLATION     - Forbidden cross-layer imports at any nesting depth in src/state/ or src/protocol/ (G2 ArchUnit-lite)
 *
 *   Test files (`src/.../*.test.{ts,tsx}` & `e2e/.../*.spec.ts`):
 *    14. TS_HYGIENE_TEST_FILE_LOC_CAP            - Handwritten test file exceeding 1,500 LOC (R-27)
 *    15. TS_HYGIENE_WEAK_ASSERTION               - Weak assertions (.toBeTruthy/.toBeFalsy/.toBeDefined/.not.toBeNull/.not.toBeUndefined/.not.toThrow/.toContain/.toMatch) or `as any`/`@ts-ignore` (Rule 19)
 *
 * Usage:
 *   node scripts/ts-hygiene-gate.mjs [--root <monitor-ui-dir>]
 */

import fs from "node:fs";
import path from "node:path";

const MAX_PROD_LOC = 600;
const MAX_TEST_LOC = 1500;

const FORBIDDEN_BUSINESS_WORDS_RE =
  /\b(MES|recipe|wafer|foup|etch|sftp|salary|fundcode|tenant|quota|prebatch|bank|fab)\b/i;

const RAW_JSON_PARSE_RE = /\bJSON\.parse\s*\(|\.\s*json\s*\(\s*\)/;
const FABRICATED_MAX_DEFAULT_RE =
  /(?:\?\?|\|\|)\s*(?:Number\.MAX_SAFE_INTEGER|Number\.MAX_VALUE|Infinity)\b|\bidentityHandler\b/;
const SWALLOWED_ERROR_LINE_RE =
  /\bcatch\s*(?:\([^)]*\))?\s*\{\s*\}|\.\s*catch\s*\(\s*(?:\([^)]*\)|[A-Za-z0-9_]*)\s*=>\s*(?:undefined|null|void\s+0|\{\s*\})\s*\)|\bcatchError\s*\(\s*(?:\([^)]*\)|[A-Za-z0-9_]*)\s*=>\s*EMPTY\s*\)|\bconst\s+_\s*=\s*[A-Za-z0-9_.]+\s*\(/;
const SWALLOWED_ERROR_MULTILINE_RE =
  /\bcatch\s*(?:\([^)]*\))?\s*\{\s*\}|\.\s*catch\s*\(\s*(?:\([^)]*\)|[A-Za-z0-9_]*)\s*=>\s*(?:undefined|null|void\s+0|\{\s*\})\s*\)|\bcatchError\s*\(\s*(?:\([^)]*\)|[A-Za-z0-9_]*)\s*=>\s*EMPTY\s*\)/gs;
const SILENT_DEFAULT_WILDCARD_RE = /\bdefault\s*:\s*(?:\{\s*)?return\s+state\b/;
const CONSERVATION_CLAMP_RE =
  /\bMath\.max\s*\(\s*0\s*,[^)]*(?:uncertain|inFlight|pendingBreakpoint|activeWip|completed|failed|delta|conservation)/i;
const SCATTERED_ERROR_CODE_RE =
  /\b(?:rejectCode|errorCode|haltReason)\s*:\s*["'`][A-Z][A-Z0-9_]{2,}["'`]/;
const HARDCODED_ID_STR_RE =
  /^(?:[A-Z][A-Z0-9]*(?:_[A-Z0-9]+)+|[a-z]+\.[A-Z][A-Za-z0-9]+\.v\d+)$/;
const MAGIC_NUM_RE = /(?<![A-Za-z0-9_$.#-])(-?\d+(?:\.\d+)?)(?![A-Za-z0-9_])/g;
const ALLOWED_NUMS = new Set(["0", "1", "-1", "0.0", "1.0"]);
const UNSAFE_DOM_OR_SECRET_RE =
  /\bdangerouslySetInnerHTML\b|\.\s*innerHTML\b|\bdocument\.write\s*\(|\bPrivateKey\b|BEGIN\s+PRIVATE\s+KEY/;
const RXJS_BYPASS_RE =
  /\bfetch\s*\(|\bnew\s+EventSource\s*\(|\.\s*subscribe\s*\(/;
const LOOSE_FINGERPRINT_SCHEMA_RE =
  /\b[A-Za-z0-9_]*FingerprintSha256\s*:\s*z\.string\(\)\.(?:min|nonempty)\s*\(/;
const RXJS_TAP_NEXT_RE = /\btap\s*\([\s\S]{0,260}?\.next\s*\(/g;
const RXJS_TAKE_UNTIL_RE = /\btakeUntil\s*\(/;

const STATE_FORBIDDEN_IMPORT_RE =
  /\bfrom\s+["'](?:react|react-dom|rxjs(?:\/[^"']*)?|lucide-react|(?:\.\.\/)+(?:streams|components)\/[^"']*)["']/;
const PROTOCOL_FORBIDDEN_IMPORT_RE =
  /\bfrom\s+["'](?:react|react-dom|rxjs(?:\/[^"']*)?|lucide-react|(?:\.\.\/)+(?:state|streams|components)\/[^"']*)["']/;

const WEAK_ASSERTION_RE =
  /\.\s*(?:toBeTruthy|toBeFalsy|toBeDefined|toContain|toMatch)\s*\(|\.\s*not\s*\.\s*(?:toBeNull|toBeUndefined|toThrow)\s*\(|\bas\s+any\b|@ts-ignore|@ts-expect-error|@ts-nocheck/;

const CONST_POOL_FILE_RE = /(?:Constants|RejectCodes|ErrorCodes|Tokens|Vocabulary)\.ts$/i;
const CONST_DEF_RE =
  /^\s*(?:export\s+)?const\s+[A-Za-z0-9_]+\s*(?::[^=]+)?=\s*/;
const READONLY_ENUM_OR_TYPE_RE =
  /^\s*(?:export\s+)?(?:type|interface|readonly\s+)/;

function parseArgs(argv) {
  const args = { root: process.cwd() };
  for (let i = 2; i < argv.length; i++) {
    if (argv[i] === "--root" && argv[i + 1]) {
      args.root = path.resolve(argv[++i]);
    }
  }
  return args;
}

function walkFiles(dir, predicate, out = []) {
  if (!fs.existsSync(dir)) return out;
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) {
      if (entry.name === "node_modules" || entry.name === "dist" || entry.name === "playwright-report") {
        continue;
      }
      walkFiles(full, predicate, out);
    } else if (entry.isFile() && predicate(full)) {
      out.push(full);
    }
  }
  return out.sort();
}

/**
 * Strips line/block comments while tracking single-quoted, double-quoted, and backtick
 * template literals (including multi-line backticks) so URLs like `http://...` inside
 * template strings never trigger false `//` comment stripping and literal contents are scanned.
 */
function stripCommentsAndTrackStrings(line, state) {
  let i = 0;
  let code = "";
  const strings = [];
  let inBlock = state.inBlockComment;
  let inTemplate = state.inTemplateLiteral;

  while (i < line.length) {
    if (inBlock) {
      const end = line.indexOf("*/", i);
      if (end < 0) {
        return {
          codeWithoutStrings: code,
          strings,
          state: { inBlockComment: true, inTemplateLiteral: inTemplate },
        };
      }
      i = end + 2;
      inBlock = false;
      continue;
    }

    if (inTemplate) {
      let val = "";
      while (i < line.length) {
        if (line[i] === "\\" && i + 1 < line.length) {
          val += line.slice(i, i + 2);
          i += 2;
        } else if (line[i] === "`") {
          inTemplate = false;
          i++;
          break;
        } else {
          val += line[i];
          i++;
        }
      }
      strings.push({ value: val, col: 1 });
      code += '""';
      continue;
    }

    if (line[i] === "/" && line[i + 1] === "*") {
      inBlock = true;
      i += 2;
      continue;
    }
    if (line[i] === "/" && line[i + 1] === "/") {
      break;
    }
    if (line[i] === '"' || line[i] === "'") {
      const quote = line[i];
      let j = i + 1;
      let val = "";
      while (j < line.length && line[j] !== quote) {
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
    if (line[i] === "`") {
      let j = i + 1;
      let val = "";
      let closed = false;
      while (j < line.length) {
        if (line[j] === "\\" && j + 1 < line.length) {
          val += line.slice(j, j + 2);
          j += 2;
        } else if (line[j] === "`") {
          closed = true;
          j++;
          break;
        } else {
          val += line[j];
          j++;
        }
      }
      strings.push({ value: val, col: i + 1 });
      code += '""';
      if (!closed) {
        inTemplate = true;
      }
      i = j;
      continue;
    }
    code += line[i];
    i++;
  }
  return {
    codeWithoutStrings: code,
    strings,
    state: { inBlockComment: inBlock, inTemplateLiteral: inTemplate },
  };
}

function isTestFile(rel) {
  return (
    /\.test\.tsx?$/.test(rel) ||
    /\.spec\.tsx?$/.test(rel) ||
    rel.startsWith("src/test/") ||
    rel.startsWith("e2e/")
  );
}

function lineNumberAtOffset(text, offset) {
  let line = 1;
  for (let i = 0; i < offset && i < text.length; i++) {
    if (text[i] === "\n") line++;
  }
  return line;
}

function scanProductionFile(filePath, rootDir) {
  const rel = path.relative(rootDir, filePath).replace(/\\/g, "/");
  const fullText = fs.readFileSync(filePath, "utf8");
  const lines = fullText.split(/\r?\n/);
  const findings = [];

  // 1. Business word purity (applies to src/ non-test + index.html, including comments & visible text)
  lines.forEach((raw, idx) => {
    const m = FORBIDDEN_BUSINESS_WORDS_RE.exec(raw);
    if (m) {
      findings.push({
        file: rel,
        line: idx + 1,
        rule: "TS_HYGIENE_FORBIDDEN_BUSINESS_WORD",
        excerpt: `word="${m[0]}" :: ${raw.trim().slice(0, 100)}`,
      });
    }
  });

  if (rel === "index.html") {
    // 17. R-30: ban synchronous Subject.next() inside RxJS tap() when piped with takeUntil() (swallows terminal frame)
  if (rel.startsWith("src/streams/") && RXJS_TAKE_UNTIL_RE.test(strippedFull)) {
    RXJS_TAP_NEXT_RE.lastIndex = 0;
    let tapMatch;
    while ((tapMatch = RXJS_TAP_NEXT_RE.exec(strippedFull)) !== null) {
      findings.push({
        file: rel,
        line: lineNumberAtOffset(strippedFull, tapMatch.index),
        rule: "TS_HYGIENE_RXJS_TAP_CANCEL_SUBJECT",
        excerpt: tapMatch[0].replace(/\s+/g, " ").slice(0, 120),
      });
    }
  }

  return findings;
  }

  // 11. Single production file LOC <= 600
  if (lines.length > MAX_PROD_LOC) {
    findings.push({
      file: rel,
      line: lines.length,
      rule: "TS_HYGIENE_FILE_SIZE_LIMIT",
      excerpt: `file has ${lines.length} LOC (limit ${MAX_PROD_LOC})`,
    });
  }

  const isProtocolFile = rel.startsWith("src/protocol/");
  const isStateFile = rel.startsWith("src/state/");
  const isComponentFile = rel.startsWith("src/components/") || rel === "src/App.tsx";
  const isConstPoolFile = CONST_POOL_FILE_RE.test(rel);
  const isLogicTsFile =
    rel.endsWith(".ts") && !isConstPoolFile && (isStateFile || rel.startsWith("src/streams/") || isProtocolFile);

  let lexState = { inBlockComment: false, inTemplateLiteral: false };
  const strippedLines = [];
  const swallowedLines = new Set();

  for (let idx = 0; idx < lines.length; idx++) {
    const raw = lines[idx];
    const lineNo = idx + 1;
    const parsed = stripCommentsAndTrackStrings(raw, lexState);
    lexState = parsed.state;
    const { codeWithoutStrings, strings } = parsed;
    strippedLines.push(codeWithoutStrings);
    const trimmed = codeWithoutStrings.trim();
    if (!trimmed) continue;

    // 13. Layer boundary imports (any nesting depth)
    if (isStateFile && STATE_FORBIDDEN_IMPORT_RE.test(raw)) {
      findings.push({
        file: rel,
        line: lineNo,
        rule: "TS_HYGIENE_LAYER_BOUNDARY_VIOLATION",
        excerpt: raw.trim().slice(0, 120),
      });
    }
    if (isProtocolFile && PROTOCOL_FORBIDDEN_IMPORT_RE.test(raw)) {
      findings.push({
        file: rel,
        line: lineNo,
        rule: "TS_HYGIENE_LAYER_BOUNDARY_VIOLATION",
        excerpt: raw.trim().slice(0, 120),
      });
    }

    if (trimmed.startsWith("import ")) continue;

    // 2. Raw JSON.parse() / .json() strictly inside src/protocol/ only
    if (!isProtocolFile && RAW_JSON_PARSE_RE.test(trimmed)) {
      findings.push({
        file: rel,
        line: lineNo,
        rule: "TS_HYGIENE_RAW_JSON_PARSE_OUTSIDE_CODEC",
        excerpt: raw.trim().slice(0, 120),
      });
    }

    // 3. Fabricated max/infinity defaults & silent identityHandler
    if (FABRICATED_MAX_DEFAULT_RE.test(trimmed)) {
      findings.push({
        file: rel,
        line: lineNo,
        rule: "TS_HYGIENE_FABRICATED_MAX_DEFAULT",
        excerpt: raw.trim().slice(0, 120),
      });
    }

    // 4. Swallowed error / discarded result (single-line)
    if (SWALLOWED_ERROR_LINE_RE.test(trimmed)) {
      swallowedLines.add(lineNo);
      findings.push({
        file: rel,
        line: lineNo,
        rule: "TS_HYGIENE_SWALLOWED_ERROR",
        excerpt: raw.trim().slice(0, 120),
      });
    }

    // 5. Silent default wildcard in state reducers
    if (isStateFile && SILENT_DEFAULT_WILDCARD_RE.test(trimmed)) {
      findings.push({
        file: rel,
        line: lineNo,
        rule: "TS_HYGIENE_SILENT_DEFAULT_WILDCARD",
        excerpt: raw.trim().slice(0, 120),
      });
    }

    // 6. Conservation clamping via Math.max(0, ...)
    if (CONSERVATION_CLAMP_RE.test(trimmed)) {
      findings.push({
        file: rel,
        line: lineNo,
        rule: "TS_HYGIENE_CONSERVATION_CLAMP",
        excerpt: raw.trim().slice(0, 120),
      });
    }

    // 10. Unsafe DOM XSS / PrivateKey leak
    if (UNSAFE_DOM_OR_SECRET_RE.test(raw)) {
      findings.push({
        file: rel,
        line: lineNo,
        rule: "TS_HYGIENE_UNSAFE_DOM_OR_SECRET",
        excerpt: raw.trim().slice(0, 120),
      });
    }

    // 12. RxJS sovereignty bypass inside React components & App.tsx
    if (isComponentFile && RXJS_BYPASS_RE.test(trimmed)) {
      findings.push({
        file: rel,
        line: lineNo,
        rule: "TS_HYGIENE_RXJS_BYPASS_IN_COMPONENT",
        excerpt: raw.trim().slice(0, 120),
      });
    }

    // 16. R-33: cryptographic SHA-256 fingerprint fields in Zod schemas MUST enforce 64-hex regex (never z.string().min(1))
    if (LOOSE_FINGERPRINT_SCHEMA_RE.test(trimmed)) {
      findings.push({
        file: rel,
        line: lineNo,
        rule: "TS_HYGIENE_LOOSE_FINGERPRINT_SCHEMA",
        excerpt: raw.trim().slice(0, 120),
      });
    }

    // 7. Scattered inline error codes (single/double/backtick quotes) outside constant pools & protocol schemas
    if (!isConstPoolFile && !isProtocolFile && SCATTERED_ERROR_CODE_RE.test(raw)) {
      findings.push({
        file: rel,
        line: lineNo,
        rule: "TS_HYGIENE_SCATTERED_ERROR_CODE",
        excerpt: raw.trim().slice(0, 120),
      });
    }

    const isConstDef = CONST_DEF_RE.test(trimmed) || READONLY_ENUM_OR_TYPE_RE.test(trimmed);

    // 8. Bare UPPER_SNAKE_CASE or dotted.Event.vN strings outside const pools / protocol / const defs
    if (!isConstPoolFile && !isProtocolFile && !isConstDef) {
      for (const s of strings) {
        const val = s.value.trim();
        if (HARDCODED_ID_STR_RE.test(val)) {
          findings.push({
            file: rel,
            line: lineNo,
            rule: "TS_HYGIENE_HARDCODED_STRING",
            excerpt: `"${val}" :: ${raw.trim().slice(0, 100)}`,
          });
          break;
        }
      }
    }

    // 9. Magic numbers in logic files outside named const declarations
    if (isLogicTsFile && !isConstDef && !trimmed.startsWith("export type ") && !trimmed.startsWith("type ")) {
      let m;
      MAGIC_NUM_RE.lastIndex = 0;
      while ((m = MAGIC_NUM_RE.exec(codeWithoutStrings)) !== null) {
        const tok = m[1];
        if (ALLOWED_NUMS.has(tok)) continue;
        findings.push({
          file: rel,
          line: lineNo,
          rule: "TS_HYGIENE_MAGIC_NUMBER",
          excerpt: `${tok} :: ${raw.trim().slice(0, 100)}`,
        });
        break;
      }
    }
  }

  // 4b. Multi-line swallowed error scan over comment-stripped text
  const strippedFull = strippedLines.join("\n");
  SWALLOWED_ERROR_MULTILINE_RE.lastIndex = 0;
  let mlMatch;
  while ((mlMatch = SWALLOWED_ERROR_MULTILINE_RE.exec(strippedFull)) !== null) {
    const lineNo = lineNumberAtOffset(strippedFull, mlMatch.index);
    if (!swallowedLines.has(lineNo)) {
      swallowedLines.add(lineNo);
      findings.push({
        file: rel,
        line: lineNo,
        rule: "TS_HYGIENE_SWALLOWED_ERROR",
        excerpt: mlMatch[0].replace(/\s+/g, " ").slice(0, 120),
      });
    }
  }

  // 17. R-30: ban synchronous Subject.next() inside RxJS tap() when piped with takeUntil() (swallows terminal frame)
  if (rel.startsWith("src/streams/") && RXJS_TAKE_UNTIL_RE.test(strippedFull)) {
    RXJS_TAP_NEXT_RE.lastIndex = 0;
    let tapMatch;
    while ((tapMatch = RXJS_TAP_NEXT_RE.exec(strippedFull)) !== null) {
      findings.push({
        file: rel,
        line: lineNumberAtOffset(strippedFull, tapMatch.index),
        rule: "TS_HYGIENE_RXJS_TAP_CANCEL_SUBJECT",
        excerpt: tapMatch[0].replace(/\s+/g, " ").slice(0, 120),
      });
    }
  }

  // 18. R-40: ban silent .default(...) on wire protocol Zod schemas (prevents fabricating PASS/0 on missing backend fields)
  if (rel.startsWith("src/protocol/") && /Schemas\.ts$/.test(rel)) {
    const defaultRe = /\.default\s*\(/g;
    let defMatch;
    while ((defMatch = defaultRe.exec(strippedFull)) !== null) {
      findings.push({
        file: rel,
        line: lineNumberAtOffset(strippedFull, defMatch.index),
        rule: "TS_HYGIENE_WIRE_SCHEMA_SILENT_DEFAULT",
        excerpt: `silent .default(...) in wire protocol schema (fail closed on missing required fields per R-40)`,
      });
    }
  }

  return findings;
}

function scanTestFile(filePath, rootDir) {
  const rel = path.relative(rootDir, filePath).replace(/\\/g, "/");
  const fullText = fs.readFileSync(filePath, "utf8");
  const lines = fullText.split(/\r?\n/);
  const findings = [];

  // 14. Test file LOC <= 1500
  if (lines.length > MAX_TEST_LOC) {
    findings.push({
      file: rel,
      line: lines.length,
      rule: "TS_HYGIENE_TEST_FILE_LOC_CAP",
      excerpt: `test file has ${lines.length} LOC (limit ${MAX_TEST_LOC})`,
    });
  }

  // 15. Zero weak assertions in tests
  let lexState = { inBlockComment: false, inTemplateLiteral: false };
  for (let idx = 0; idx < lines.length; idx++) {
    const raw = lines[idx];
    const lineNo = idx + 1;
    const parsed = stripCommentsAndTrackStrings(raw, lexState);
    lexState = parsed.state;
    if (WEAK_ASSERTION_RE.test(parsed.codeWithoutStrings) || /@ts-(?:ignore|expect-error|nocheck)/.test(raw)) {
      findings.push({
        file: rel,
        line: lineNo,
        rule: "TS_HYGIENE_WEAK_ASSERTION",
        excerpt: raw.trim().slice(0, 120),
      });
    }
  }
  return findings;
}

function main() {
  const { root } = parseArgs(process.argv);
  const srcFiles = walkFiles(path.join(root, "src"), (f) => /\.tsx?$/.test(f));
  const e2eFiles = walkFiles(path.join(root, "e2e"), (f) => /\.tsx?$/.test(f));
  const indexHtml = path.join(root, "index.html");

  const prodFiles = [];
  const testFiles = [...e2eFiles];
  for (const f of srcFiles) {
    const rel = path.relative(root, f).replace(/\\/g, "/");
    if (isTestFile(rel)) testFiles.push(f);
    else prodFiles.push(f);
  }
  if (fs.existsSync(indexHtml)) prodFiles.push(indexHtml);

  const findings = [];
  for (const f of prodFiles) findings.push(...scanProductionFile(f, root));
  for (const f of testFiles) findings.push(...scanTestFile(f, root));

  if (findings.length > 0) {
    console.error(`FAIL [ts-hygiene-gate]: ${findings.length} violation(s) found:`);
    for (const f of findings) {
      console.error(`  ${f.file}:${f.line}: [${f.rule}] ${f.excerpt}`);
    }
    process.exit(1);
  }

  console.log(
    `PASS [ts-hygiene-gate]: 0 violations across ${prodFiles.length} production file(s) & ${testFiles.length} test file(s) (18 zero-tolerance rules)`
  );
}

main();
