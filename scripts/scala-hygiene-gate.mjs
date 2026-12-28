#!/usr/bin/env node
/**
 * Deterministic Fail-Closed Scala Static Hygiene Gate (Brownfield Baseline Enforcer)
 *
 * Enforces 3 categories beyond WartRemover / Scapegoat / Scalafix / Scalafmt:
 *   1. HYGIENE_MAGIC_NUMBER        - Bare numeric literals (excluding 0, 1, -1) outside val constant declarations
 *   2. HYGIENE_HARDCODED_STRING    - Bare status/event/error-code string literals outside centralized *Codes/*Constants val definitions
 *   3. HYGIENE_SCATTERED_ERROR_CODE - Inline string literals inside Left(...) / RejectCode(...) / CoreRejectCodes.harmless|fatal(...)
 *
 * Usage:
 *   node scripts/scala-hygiene-gate.mjs --root src/main/scala --baseline .scala-hygiene-baseline.json
 *   node scripts/scala-hygiene-gate.mjs --root src/main/scala --write-baseline .scala-hygiene-baseline.json
 */

import fs from "node:fs";
import path from "node:path";

const RULES = [
  "HYGIENE_MAGIC_NUMBER",
  "HYGIENE_HARDCODED_STRING",
  "HYGIENE_SCATTERED_ERROR_CODE",
];

function parseArgs(argv) {
  const args = { root: "src/main/scala", baseline: ".scala-hygiene-baseline.json", writeBaseline: null };
  for (let i = 2; i < argv.length; i++) {
    if (argv[i] === "--root" && argv[i + 1]) args.root = argv[++i];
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
  // Returns { codeWithoutStrings, strings: [{value, col}], inBlockComment }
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
      // Triple-quoted string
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
const CONST_FILE_RE = /(RejectCodes|ErrorCodes|Constants|Protocol|Vocabulary|EventNames)\.scala$/;
const MAGIC_NUM_RE = /(?<![A-Za-z0-9_$.])(-?\d+(?:\.\d+)?[LlFfDd]?)(?![A-Za-z0-9_])/g;
const ALLOWED_NUMS = new Set(["0", "1", "-1", "0L", "1L", "-1L", "0l", "1l", "-1l", "0.0", "1.0", "0.0d", "1.0d", "0.0f", "1.0f"]);
const HARDCODED_ID_STR_RE = /^(?:[A-Z][A-Z0-9]*(?:_[A-Z0-9]+)+|[a-z]+\.[A-Z][A-Za-z0-9]+\.v\d+)$/;
const SCATTERED_ERR_RE = /\b(?:CoreRejectCodes\.(?:harmless|fatal)|RejectCode|Rejected)\s*\([^)]*["'`]|\bLeft\s*\(\s*["'`]/;

function scanFile(filePath, repoRoot) {
  const rel = path.relative(repoRoot, filePath).replace(/\\/g, "/");
  const lines = fs.readFileSync(filePath, "utf8").split(/\r?\n/);
  const findings = [];
  let inBlock = false;
  const isConstPoolFile = CONST_FILE_RE.test(rel);

  for (let idx = 0; idx < lines.length; idx++) {
    const raw = lines[idx];
    const lineNo = idx + 1;
    const { codeWithoutStrings, strings, inBlockComment } = stripCommentsAndTrackStrings(raw, inBlock);
    inBlock = inBlockComment;
    const trimmed = codeWithoutStrings.trim();
    if (!trimmed || trimmed.startsWith("package ") || trimmed.startsWith("import ") || trimmed.startsWith("@")) {
      continue;
    }

    const isConstantVal = CONSTANT_DEF_RE.test(trimmed);

    // 1. HYGIENE_SCATTERED_ERROR_CODE: inline string literal in Left(...) / CoreRejectCodes.harmless("...") / RejectCode(..., "...")
    if (SCATTERED_ERR_RE.test(raw) && strings.some((s) => s.value.trim().length > 0)) {
      // Allow interpolated references to RejectCodes constants like s"${ControlPlaneRejectCodes.X}:..."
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

    // 2. HYGIENE_HARDCODED_STRING: bare UPPER_SNAKE_CASE or dotted.Event.v1 literals outside constant pools & val defs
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

    // 3. HYGIENE_MAGIC_NUMBER: bare numeric literals (except 0, 1, -1) outside val constant declarations & default case-class params
    if (!isConstantVal && !/^\s*[a-zA-Z0-9_]+\s*:\s*(?:Int|Long|Double|Float|FiniteDuration)\s*=/.test(trimmed)) {
      let m;
      MAGIC_NUM_RE.lastIndex = 0;
      while ((m = MAGIC_NUM_RE.exec(codeWithoutStrings)) !== null) {
        const tok = m[1];
        if (ALLOWED_NUMS.has(tok)) continue;
        // Skip tuple accessors ._2 ._3 etc.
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
  for (const f of files) {
    allFindings.push(...scanFile(f, repoRoot));
  }
  const counts = groupCounts(allFindings);

  const totals = Object.fromEntries(RULES.map((r) => [r, 0]));
  for (const f of allFindings) totals[f.rule] = (totals[f.rule] || 0) + 1;

  if (args.writeBaseline) {
    const out = {
      schema: "scala-hygiene-baseline/v1",
      root: args.root,
      totals,
      files: counts,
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
      const allowed = (baseFiles[file] && baseFiles[file][rule]) || 0;
      if (cnt > allowed) {
        const fileRuleFindings = allFindings.filter((f) => f.file === file && f.rule === rule);
        regressions.push({ file, rule, cnt, allowed, findings: fileRuleFindings });
      }
    }
  }

  if (regressions.length > 0) {
    console.error(`FAIL [scala-hygiene-gate]: ${regressions.length} new hygiene violation group(s) exceed brownfield baseline:`);
    for (const r of regressions) {
      console.error(`  - [${r.rule}] ${r.file}: found=${r.cnt} > baseline=${r.allowed}`);
      for (const f of r.findings) {
        console.error(`      ${f.file}:${f.line}: [${f.rule}] ${f.excerpt}`);
      }
    }
    process.exit(1);
  }

  console.log(
    `PASS [scala-hygiene-gate]: scanned ${files.length} files (0 new violations above baseline; brownfield totals: ` +
      RULES.map((r) => `${r}=${totals[r]}`).join(", ") +
      ")"
  );
}

main();
