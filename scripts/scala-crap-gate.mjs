#!/usr/bin/env node
/**
 * Deterministic Scala CRAP & Scoverage Gate for monarch-persistence (Zero npm dependencies, Node >= 18)
 *
 * Computes per-file and per-method:
 *   - Statement coverage % and Branch coverage % from scoverage.xml
 *   - Exact McCabe Cyclomatic Complexity CCN(m) from Scala sources
 *   - Uncle Bob CRAP(m) = CCN(m)^2 * (1 - cov(m))^3 + CCN(m)
 *
 * Enforces runtime thresholds on v0.4 target files (default: CCN <= 10, CRAP <= 15, Stmt >= 90%, Branch >= 85%)
 * and simultaneously prints a whole-repo coverage summary.
 */

import fs from "node:fs";
import path from "node:path";

const V4_EXACT_DIRS = [
  "src/main/scala/net/imadz/monarch/persistence/equipment",
  "src/main/scala/net/imadz/monarch/persistence/controlplane",
  "src/main/scala/net/imadz/monarch/persistence/workorder",
  "src/main/scala/net/imadz/monarch/persistence/lot",
  "src/main/scala/net/imadz/monarch/persistence/custody",
  "src/main/scala/net/imadz/monarch/persistence/slice",
  "src/main/scala/net/imadz/monarch/persistence/readside",
];

function discoverV4Targets(cwd) {
  const results = [];
  for (const relDir of V4_EXACT_DIRS) {
    const absDir = path.resolve(cwd, relDir);
    if (!fs.existsSync(absDir)) continue;
    const walk = (d) => {
      const entries = fs.readdirSync(d, { withFileTypes: true });
      entries.sort((a, b) => a.name.localeCompare(b.name));
      for (const e of entries) {
        const full = path.join(d, e.name);
        if (e.isDirectory()) walk(full);
        else if (e.isFile() && e.name.endsWith(".scala")) results.push(path.resolve(full));
      }
    };
    walk(absDir);
  }
  return results;
}

function collectScalaFiles(roots) {
  const results = [];
  function walk(dir) {
    if (!fs.existsSync(dir)) return;
    const entries = fs.readdirSync(dir, { withFileTypes: true });
    entries.sort((a, b) => a.name.localeCompare(b.name));
    for (const entry of entries) {
      const full = path.join(dir, entry.name);
      if (entry.isDirectory()) walk(full);
      else if (entry.isFile() && entry.name.endsWith(".scala")) results.push(path.resolve(full));
    }
  }
  for (const r of roots) {
    const abs = path.resolve(r);
    if (fs.existsSync(abs) && fs.statSync(abs).isFile()) results.push(abs);
    else walk(abs);
  }
  return results;
}

function parseArgs(argv) {
  const opts = {
    scoverage: "target/scala-2.13/scoverage-report/scoverage.xml",
    targets: null,
    repoRoot: "src/main/scala",
    maxCcn: 10,
    maxCrap: 15,
    minStmt: 90,
    minBranch: 85,
    top: 15,
    showUncovered: false,
    allowEmpty: false,
    ccnOnly: false,
    json: false,
  };

  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === "--scoverage" && argv[i + 1]) opts.scoverage = argv[++i];
    else if (arg === "--targets" && argv[i + 1]) opts.targets = argv[++i].split(",").map((s) => s.trim()).filter(Boolean);
    else if (arg === "--repo-root" && argv[i + 1]) opts.repoRoot = argv[++i];
    else if (arg === "--max-ccn" && argv[i + 1]) opts.maxCcn = Number(argv[++i]);
    else if (arg === "--max-crap" && argv[i + 1]) opts.maxCrap = Number(argv[++i]);
    else if (arg === "--min-stmt" && argv[i + 1]) opts.minStmt = Number(argv[++i]);
    else if (arg === "--min-branch" && argv[i + 1]) opts.minBranch = Number(argv[++i]);
    else if (arg === "--top" && argv[i + 1]) opts.top = Number(argv[++i]);
    else if (arg === "--show-uncovered") opts.showUncovered = true;
    else if (arg === "--allow-empty") opts.allowEmpty = true;
    else if (arg === "--ccn-only") opts.ccnOnly = true;
    else if (arg === "--json") opts.json = true;
    else if (arg === "--help" || arg === "-h") {
      console.log(
        "Usage: node scripts/scala-crap-gate.mjs [--scoverage <xml>] [--targets <f1,f2>] [--max-ccn 10] [--max-crap 15] [--min-stmt 90] [--min-branch 85] [--top 15] [--show-uncovered] [--allow-empty] [--json]"
      );
      process.exit(0);
    } else {
      console.error(`Unknown argument: ${arg}`);
      process.exit(2);
    }
  }
  return opts;
}

function decodeXmlEntities(str) {
  return str
    .replaceAll("&lt;", "<")
    .replaceAll("&gt;", ">")
    .replaceAll("&quot;", '"')
    .replaceAll("&apos;", "'")
    .replaceAll("&amp;", "&");
}

function parseScoverageXml(xmlPath) {
  if (!fs.existsSync(xmlPath)) {
    throw new Error(`Scoverage XML report not found: ${xmlPath}`);
  }
  const xml = fs.readFileSync(xmlPath, "utf8");
  const bySource = new Map();

  for (const match of xml.matchAll(/<statement\b([\s\S]*?)>/g)) {
    const attrs = {};
    for (const am of match[1].matchAll(/([\w-]+)="([^"]*)"/g)) {
      attrs[am[1]] = decodeXmlEntities(am[2]);
    }
    if (attrs.ignored === "true") continue;

    const source = path.resolve(attrs.source || "");
    const stmt = {
      source,
      fullClassName: attrs["full-class-name"] || "",
      className: attrs.class || "",
      method: attrs.method || "",
      start: Number(attrs.start),
      end: Number(attrs.end),
      line: Number(attrs.line),
      branch: attrs.branch === "true",
      invocationCount: Number(attrs["invocation-count"] || "0"),
    };
    if (!bySource.has(source)) bySource.set(source, []);
    bySource.get(source).push(stmt);
  }
  return bySource;
}

function stripScalaCommentsAndStrings(src) {
  const out = new Array(src.length);
  let i = 0;
  const n = src.length;
  const blank = (idx) => {
    out[idx] = src[idx] === "\n" ? "\n" : " ";
  };

  while (i < n) {
    const ch = src[i];
    const next = i + 1 < n ? src[i + 1] : "";

    if (ch === "/" && next === "/") {
      while (i < n && src[i] !== "\n") blank(i++);
      continue;
    }
    if (ch === "/" && next === "*") {
      let depth = 1;
      blank(i++);
      blank(i++);
      while (i < n && depth > 0) {
        if (src[i] === "/" && i + 1 < n && src[i + 1] === "*") {
          depth++;
          blank(i++);
          blank(i++);
        } else if (src[i] === "*" && i + 1 < n && src[i + 1] === "/") {
          depth--;
          blank(i++);
          blank(i++);
        } else {
          blank(i++);
        }
      }
      continue;
    }
    if (ch === '"' && next === '"' && i + 2 < n && src[i + 2] === '"') {
      blank(i++);
      blank(i++);
      blank(i++);
      while (i < n) {
        if (src[i] === '"' && i + 2 < n && src[i + 1] === '"' && src[i + 2] === '"') {
          while (i < n && src[i] === '"') blank(i++);
          break;
        }
        blank(i++);
      }
      continue;
    }
    if (ch === '"') {
      blank(i++);
      while (i < n && src[i] !== "\n") {
        if (src[i] === "\\" && i + 1 < n) {
          blank(i++);
          blank(i++);
        } else if (src[i] === '"') {
          blank(i++);
          break;
        } else {
          blank(i++);
        }
      }
      continue;
    }
    if (ch === "'") {
      if (i + 2 < n && src[i + 1] !== "\\" && src[i + 2] === "'") {
        blank(i++);
        blank(i++);
        blank(i++);
        continue;
      }
      if (i + 3 < n && src[i + 1] === "\\" && src[i + 3] === "'") {
        blank(i++);
        blank(i++);
        blank(i++);
        blank(i++);
        continue;
      }
      if (i + 7 < n && src[i + 1] === "\\" && src[i + 2] === "u" && src[i + 7] === "'") {
        for (let k = 0; k < 8; k++) blank(i++);
        continue;
      }
    }
    out[i] = ch;
    i++;
  }
  return out.join("");
}

function buildLineStarts(src) {
  const starts = [0];
  for (let i = 0; i < src.length; i++) {
    if (src[i] === "\n") starts.push(i + 1);
  }
  return starts;
}

function offsetToLine(lineStarts, offset) {
  let lo = 0;
  let hi = lineStarts.length - 1;
  while (lo <= hi) {
    const mid = (lo + hi) >> 1;
    if (lineStarts[mid] <= offset) lo = mid + 1;
    else hi = mid - 1;
  }
  return hi + 1;
}

function skipBalanced(src, pos, openCh, closeCh) {
  if (src[pos] !== openCh) return pos;
  let depth = 0;
  let i = pos;
  while (i < src.length) {
    if (src[i] === openCh) depth++;
    else if (src[i] === closeCh) {
      depth--;
      if (depth === 0) return i + 1;
    }
    i++;
  }
  return i;
}

function skipWhitespace(src, pos) {
  let i = pos;
  while (i < src.length && /\s/.test(src[i])) i++;
  return i;
}

const MEMBER_START_RE =
  /^(?:override|private|protected|final|sealed|abstract|implicit|lazy|def|val|var|type|class|object|trait|case\s+class|case\s+object|import|@)\b/;

function extractScalaMethods(stripped, rawSrc) {
  const lineStarts = buildLineStarts(rawSrc);
  const methods = [];
  const ownerStack = [];
  let braceDepth = 0;
  let i = 0;
  const n = stripped.length;

  const isIdentChar = (ch) => ch !== undefined && /[A-Za-z0-9_$]/.test(ch);
  const matchKeywordAt = (idx, kw) => {
    if (!stripped.startsWith(kw, idx)) return false;
    const before = idx > 0 ? stripped[idx - 1] : " ";
    const after = idx + kw.length < n ? stripped[idx + kw.length] : " ";
    return !isIdentChar(before) && !isIdentChar(after);
  };
  const currentOwner = () => (ownerStack.length === 0 ? "<top>" : ownerStack.map((o) => o.name).join("."));
  let pendingOwner = null;

  while (i < n) {
    const ch = stripped[i];
    if (ch === "{") {
      braceDepth++;
      if (pendingOwner !== null) {
        ownerStack.push({ name: pendingOwner, depth: braceDepth });
        pendingOwner = null;
      }
      i++;
      continue;
    }
    if (ch === "}") {
      while (ownerStack.length > 0 && ownerStack[ownerStack.length - 1].depth === braceDepth) {
        ownerStack.pop();
      }
      braceDepth = Math.max(0, braceDepth - 1);
      i++;
      continue;
    }

    for (const kw of ["class", "object", "trait"]) {
      if (matchKeywordAt(i, kw)) {
        const afterKw = skipWhitespace(stripped, i + kw.length);
        const nameMatch = stripped.slice(afterKw).match(/^([A-Za-z_][A-Za-z0-9_]*)/);
        if (nameMatch) {
          let scan = afterKw + nameMatch[1].length;
          let pDepth = 0;
          let bDepth = 0;
          let foundBrace = false;
          while (scan < n) {
            const c = stripped[scan];
            if (c === "(") pDepth++;
            else if (c === ")") pDepth = Math.max(0, pDepth - 1);
            else if (c === "[") bDepth++;
            else if (c === "]") bDepth = Math.max(0, bDepth - 1);
            else if (pDepth === 0 && bDepth === 0) {
              if (c === "{") {
                foundBrace = true;
                break;
              }
              if (c === "\n") {
                const rest = stripped.slice(scan + 1).trimStart();
                if (rest.length === 0 || rest.startsWith("}") || MEMBER_START_RE.test(rest)) break;
              }
            }
            scan++;
          }
          if (foundBrace) pendingOwner = nameMatch[1];
        }
        i += kw.length;
        continue;
      }
    }

    if (matchKeywordAt(i, "def")) {
      const defStart = i;
      let cursor = skipWhitespace(stripped, i + 3);
      const nameMatch = stripped.slice(cursor).match(/^([A-Za-z_][A-Za-z0-9_]*|[!#%&*+\-/:<=>?@\\^|~]+)/);
      if (!nameMatch) {
        i += 3;
        continue;
      }
      const methodName = nameMatch[1];
      cursor += methodName.length;
      while (cursor < n) {
        cursor = skipWhitespace(stripped, cursor);
        if (stripped[cursor] === "[") cursor = skipBalanced(stripped, cursor, "[", "]");
        else if (stripped[cursor] === "(") cursor = skipBalanced(stripped, cursor, "(", ")");
        else break;
      }
      let eqPos = -1;
      let pDepth = 0;
      let bDepth = 0;
      let cDepth = 0;
      let scan = cursor;
      while (scan < n) {
        const c = stripped[scan];
        if (c === "(") pDepth++;
        else if (c === ")") pDepth = Math.max(0, pDepth - 1);
        else if (c === "[") bDepth++;
        else if (c === "]") bDepth = Math.max(0, bDepth - 1);
        else if (c === "{") cDepth++;
        else if (c === "}") {
          if (cDepth === 0 && pDepth === 0 && bDepth === 0) break;
          cDepth = Math.max(0, cDepth - 1);
        } else if (pDepth === 0 && bDepth === 0 && cDepth === 0) {
          if (c === "=" && stripped[scan + 1] !== ">" && stripped[scan + 1] !== "=") {
            eqPos = scan;
            break;
          }
          if (c === "\n") {
            const nextLineRest = stripped.slice(scan + 1).trimStart();
            if (nextLineRest.length === 0 || nextLineRest.startsWith("}") || MEMBER_START_RE.test(nextLineRest)) break;
          }
        }
        scan++;
      }
      if (eqPos === -1) {
        i = scan;
        continue;
      }
      const bodyStart = skipWhitespace(stripped, eqPos + 1);
      let bodyEnd;
      if (stripped[bodyStart] === "{") {
        bodyEnd = skipBalanced(stripped, bodyStart, "{", "}");
      } else {
        let ep = bodyStart;
        let dCurly = 0;
        let dParen = 0;
        let dBracket = 0;
        while (ep < n) {
          const c = stripped[ep];
          if (c === "{") dCurly++;
          else if (c === "}") {
            if (dCurly === 0 && dParen === 0 && dBracket === 0) break;
            dCurly = Math.max(0, dCurly - 1);
          } else if (c === "(") dParen++;
          else if (c === ")") dParen = Math.max(0, dParen - 1);
          else if (c === "[") dBracket++;
          else if (c === "]") dBracket = Math.max(0, dBracket - 1);
          else if (c === "\n" && dCurly === 0 && dParen === 0 && dBracket === 0) {
            let la = ep + 1;
            while (la < n && (stripped[la] === " " || stripped[la] === "\t" || stripped[la] === "\r" || stripped[la] === "\n")) la++;
            if (la >= n || stripped[la] === "}") break;
            if (MEMBER_START_RE.test(stripped.slice(la))) break;
          }
          ep++;
        }
        bodyEnd = ep;
      }
      while (bodyEnd > bodyStart && /\s/.test(rawSrc[bodyEnd - 1])) bodyEnd--;
      const startLine = offsetToLine(lineStarts, defStart);
      const endLine = offsetToLine(lineStarts, Math.max(defStart, bodyEnd - 1));
      const owner = currentOwner();
      methods.push({
        owner,
        name: methodName,
        qualifiedName: `${owner}.${methodName}`,
        startOffset: defStart,
        bodyStartOffset: bodyStart,
        endOffset: bodyEnd,
        startLine,
        endLine,
        bodyText: stripped.slice(bodyStart, bodyEnd),
      });
      i = bodyEnd;
      continue;
    }
    i++;
  }

  const counts = new Map();
  for (const m of methods) counts.set(m.qualifiedName, (counts.get(m.qualifiedName) || 0) + 1);
  for (const m of methods) {
    m.displayName = counts.get(m.qualifiedName) > 1 ? `${m.qualifiedName}@L${m.startLine}` : m.qualifiedName;
  }
  return methods;
}

function computeCcn(strippedBody) {
  let ccn = 1;
  const count = (re) => (strippedBody.match(re) || []).length;
  ccn += count(/\bif\b/g);
  ccn += count(/\bcase\b(?!\s+(?:class|object)\b)/g);
  ccn += count(/\bwhile\b/g);
  ccn += count(/\bcatch\b/g);
  ccn += count(/&&/g);
  ccn += count(/\|\|/g);
  return ccn;
}

function computeCrap(ccn, covRatio) {
  const uncov = 1 - covRatio;
  return ccn * ccn * uncov * uncov * uncov + ccn;
}

function pct(num, den) {
  return den === 0 ? 100.0 : (100.0 * num) / den;
}

function padRight(s, w) {
  const str = String(s);
  return str.length >= w ? str : str + " ".repeat(w - str.length);
}

function padLeft(s, w) {
  const str = String(s);
  return str.length >= w ? str : " ".repeat(w - str.length) + str;
}

function summarizeWholeRepo(cwd, repoRoot, stmtsBySource) {
  const files = collectScalaFiles([path.resolve(cwd, repoRoot)]);
  let stmts = 0;
  let invStmts = 0;
  let branches = 0;
  let invBranches = 0;
  for (const f of files) {
    const fsList = stmtsBySource.get(f) || [];
    stmts += fsList.length;
    invStmts += fsList.filter((s) => s.invocationCount > 0).length;
    const br = fsList.filter((s) => s.branch);
    branches += br.length;
    invBranches += br.filter((s) => s.invocationCount > 0).length;
  }
  return {
    files: files.length,
    stmts,
    invStmts,
    stmtPct: pct(invStmts, stmts),
    branches,
    invBranches,
    branchPct: pct(invBranches, branches),
  };
}

function main() {
  const opts = parseArgs(process.argv.slice(2));
  const cwd = process.cwd();
  const scalaFiles = opts.targets ? collectScalaFiles(opts.targets) : discoverV4Targets(cwd);

  if (opts.ccnOnly) {
    if (scalaFiles.length === 0) {
      if (opts.allowEmpty) {
        console.log("PASS [scala-ccn-only]: 0 target files (--allow-empty)");
        process.exit(0);
      }
      console.error("FAIL [scala-ccn-only]: 0 target files matched.");
      process.exit(1);
    }
    const ccnReports = [];
    for (const file of scalaFiles) {
      const relPath = path.relative(cwd, file);
      const rawSrc = fs.readFileSync(file, "utf8");
      const stripped = stripScalaCommentsAndStrings(rawSrc);
      const methods = extractScalaMethods(stripped, rawSrc);
      for (const m of methods) {
        const ccn = computeCcn(m.bodyText);
        ccnReports.push({ file: relPath, method: m.displayName, startLine: m.startLine, endLine: m.endLine, ccn });
      }
    }
    const violations = ccnReports.filter((m) => m.ccn > opts.maxCcn);
    const maxCcn = ccnReports.reduce((acc, m) => Math.max(acc, m.ccn), 0);
    if (violations.length > 0) {
      console.error(`FAIL [scala-ccn-only]: ${violations.length} method(s) exceed CCN <= ${opts.maxCcn}:`);
      for (const v of violations) {
        console.error(`  - ${v.file}:${v.startLine}-${v.endLine} ${v.method} CCN=${v.ccn} (limit <= ${opts.maxCcn})`);
      }
      process.exit(1);
    }
    console.log(
      `PASS [scala-ccn-only]: ${ccnReports.length} method(s) across ${scalaFiles.length} file(s) satisfy CCN <= ${opts.maxCcn} (max CCN=${maxCcn}).`
    );
    process.exit(0);
  }

  const scoveragePath = path.resolve(cwd, opts.scoverage);
  const stmtsBySource = parseScoverageXml(scoveragePath);
  const repoSummary = summarizeWholeRepo(cwd, opts.repoRoot, stmtsBySource);

  if (scalaFiles.length === 0) {
    console.log("=== Scala CRAP & Scoverage Gate (monarch-persistence) ===");
    console.log(
      `Whole-Repo Summary (${repoSummary.files} files): Stmt=${repoSummary.stmtPct.toFixed(2)}% (${repoSummary.invStmts}/${repoSummary.stmts}) | Branch=${repoSummary.branchPct.toFixed(2)}% (${repoSummary.invBranches}/${repoSummary.branches})`
    );
    if (opts.allowEmpty) {
      console.log("Wave v0.4 Scope: 0 target files (--allow-empty enabled; PASS)");
      process.exit(0);
    }
    console.error("FAIL: 0 v0.4 production Scala files matched for CRAP/Scoverage gate. Pass --allow-empty for guardrail-only commits.");
    process.exit(1);
  }

  let totalStmts = 0;
  let totalInvStmts = 0;
  let totalBranches = 0;
  let totalInvBranches = 0;
  const fileReports = [];
  const allMethodReports = [];

  for (const file of scalaFiles) {
    const relPath = path.relative(cwd, file);
    const rawSrc = fs.readFileSync(file, "utf8");
    const stripped = stripScalaCommentsAndStrings(rawSrc);
    const methods = extractScalaMethods(stripped, rawSrc);
    const fileStmts = stmtsBySource.get(file) || [];

    const fTotalStmts = fileStmts.length;
    const fInvStmts = fileStmts.filter((s) => s.invocationCount > 0).length;
    const fBranches = fileStmts.filter((s) => s.branch);
    const fTotalBranches = fBranches.length;
    const fInvBranches = fBranches.filter((s) => s.invocationCount > 0).length;

    totalStmts += fTotalStmts;
    totalInvStmts += fInvStmts;
    totalBranches += fTotalBranches;
    totalInvBranches += fInvBranches;

    let fileMaxCcn = 0;
    let fileMaxCrap = 0;

    for (const m of methods) {
      const ccn = computeCcn(m.bodyText);
      const mStmts = fileStmts.filter(
        (s) =>
          (s.start >= m.startOffset && s.end <= m.endOffset) ||
          (s.line >= m.startLine &&
            s.line <= m.endLine &&
            (s.method === m.name || s.method.includes("$anonfun")))
      );
      const seen = new Set();
      const uniqueStmts = [];
      for (const s of mStmts) {
        const key = `${s.start}:${s.end}:${s.branch}`;
        if (!seen.has(key)) {
          seen.add(key);
          uniqueStmts.push(s);
        }
      }
      const mTotalStmts = uniqueStmts.length;
      const mInvStmts = uniqueStmts.filter((s) => s.invocationCount > 0).length;
      const mBranches = uniqueStmts.filter((s) => s.branch);
      const mTotalBranches = mBranches.length;
      const mInvBranches = mBranches.filter((s) => s.invocationCount > 0).length;
      const covRatio = mTotalStmts === 0 ? 1.0 : mInvStmts / mTotalStmts;
      const crap = computeCrap(ccn, covRatio);
      if (ccn > fileMaxCcn) fileMaxCcn = ccn;
      if (crap > fileMaxCrap) fileMaxCrap = crap;

      allMethodReports.push({
        file: relPath,
        method: m.displayName,
        startLine: m.startLine,
        endLine: m.endLine,
        ccn,
        stmts: mTotalStmts,
        invStmts: mInvStmts,
        stmtPct: pct(mInvStmts, mTotalStmts),
        branches: mTotalBranches,
        invBranches: mInvBranches,
        branchPct: pct(mInvBranches, mTotalBranches),
        crap,
      });
    }

    const uncoveredStmts = fileStmts.filter((s) => s.invocationCount === 0);
    fileReports.push({
      file: relPath,
      methods: methods.length,
      stmts: fTotalStmts,
      invStmts: fInvStmts,
      stmtPct: pct(fInvStmts, fTotalStmts),
      branches: fTotalBranches,
      invBranches: fInvBranches,
      branchPct: pct(fInvBranches, fTotalBranches),
      maxCcn: fileMaxCcn,
      maxCrap: fileMaxCrap,
      uncoveredDetails: uncoveredStmts.map((s) => ({
        line: s.line,
        method: s.method,
        className: s.className,
        branch: s.branch,
      })),
    });
  }

  const overallStmtPct = pct(totalInvStmts, totalStmts);
  const overallBranchPct = pct(totalInvBranches, totalBranches);
  const sortedByCrap = [...allMethodReports].sort(
    (a, b) => b.crap - a.crap || b.ccn - a.ccn || a.method.localeCompare(b.method)
  );
  const maxCcnOverall = allMethodReports.reduce((acc, m) => Math.max(acc, m.ccn), 0);
  const maxCrapOverall = allMethodReports.reduce((acc, m) => Math.max(acc, m.crap), 0);

  const methodViolations = allMethodReports.filter((m) => m.ccn > opts.maxCcn || m.crap > opts.maxCrap);
  const stmtFailed = overallStmtPct < opts.minStmt;
  const branchFailed = overallBranchPct < opts.minBranch;
  const failed = methodViolations.length > 0 || stmtFailed || branchFailed;

  if (opts.json) {
    console.log(
      JSON.stringify(
        {
          wholeRepo: repoSummary,
          waveSummary: {
            files: fileReports.length,
            methods: allMethodReports.length,
            stmts: totalStmts,
            invStmts: totalInvStmts,
            stmtPct: Number(overallStmtPct.toFixed(2)),
            branches: totalBranches,
            invBranches: totalInvBranches,
            branchPct: Number(overallBranchPct.toFixed(2)),
            maxCcn: maxCcnOverall,
            maxCrap: Number(maxCrapOverall.toFixed(2)),
            thresholds: {
              maxCcn: opts.maxCcn,
              maxCrap: opts.maxCrap,
              minStmt: opts.minStmt,
              minBranch: opts.minBranch,
            },
            violations: methodViolations.length,
          },
          files: fileReports,
          topMethods: sortedByCrap.slice(0, opts.top),
        },
        null,
        2
      )
    );
    process.exit(failed ? 1 : 0);
  }

  console.log("=== Scala CRAP & Scoverage Gate (monarch-persistence) ===");
  console.log(
    `Whole-Repo Summary (${repoSummary.files} files): Stmt=${repoSummary.stmtPct.toFixed(2)}% (${repoSummary.invStmts}/${repoSummary.stmts}) | Branch=${repoSummary.branchPct.toFixed(2)}% (${repoSummary.invBranches}/${repoSummary.branches})`
  );
  console.log(`Wave v0.4 Files : ${fileReports.length} | Concrete methods: ${allMethodReports.length}`);
  console.log(
    `Wave Stmt Cov   : ${overallStmtPct.toFixed(2)}% (${totalInvStmts}/${totalStmts}) (limit >= ${opts.minStmt}%)`
  );
  console.log(
    `Wave Branch Cov : ${overallBranchPct.toFixed(2)}% (${totalInvBranches}/${totalBranches}) (limit >= ${opts.minBranch}%)`
  );
  console.log(
    `Max CCN / CRAP  : CCN=${maxCcnOverall} (limit <= ${opts.maxCcn}) | CRAP=${maxCrapOverall.toFixed(2)} (limit <= ${opts.maxCrap})`
  );
  console.log("");

  console.log("--- Per-File Coverage & Complexity (Wave v0.4 Scope) ---");
  console.log(
    `${padRight("File", 56)} ${padLeft("Meth", 4)} ${padLeft("Stmt%", 7)} ${padLeft("Stmts", 9)} ${padLeft("Br%", 7)} ${padLeft("Br", 7)} ${padLeft("MaxCCN", 6)} ${padLeft("MaxCRAP", 7)}`
  );
  console.log("-".repeat(109));
  for (const f of fileReports) {
    const shortFile = f.file.replace(/^src\/main\/scala\/net\/imadz\/monarch\/persistence\//, "");
    console.log(
      `${padRight(shortFile, 56)} ${padLeft(f.methods, 4)} ${padLeft(f.stmtPct.toFixed(2) + "%", 7)} ${padLeft(`${f.invStmts}/${f.stmts}`, 9)} ${padLeft(f.branchPct.toFixed(2) + "%", 7)} ${padLeft(`${f.invBranches}/${f.branches}`, 7)} ${padLeft(f.maxCcn, 6)} ${padLeft(f.maxCrap.toFixed(2), 7)}`
    );
  }
  console.log("");

  console.log(`--- Top ${Math.min(opts.top, sortedByCrap.length)} Methods by CRAP & CCN ---`);
  console.log(
    `${padRight("Method", 48)} ${padLeft("Lines", 9)} ${padLeft("CCN", 4)} ${padLeft("StmtCov", 8)} ${padLeft("Stmts", 7)} ${padLeft("BrCov", 8)} ${padLeft("CRAP", 7)}  Status`
  );
  console.log("-".repeat(109));
  for (const m of sortedByCrap.slice(0, opts.top)) {
    const status = m.ccn > opts.maxCcn || m.crap > opts.maxCrap ? "FAIL" : "OK";
    console.log(
      `${padRight(m.method, 48)} ${padLeft(`${m.startLine}-${m.endLine}`, 9)} ${padLeft(m.ccn, 4)} ${padLeft(m.stmtPct.toFixed(1) + "%", 8)} ${padLeft(`${m.invStmts}/${m.stmts}`, 7)} ${padLeft(m.branchPct.toFixed(1) + "%", 8)} ${padLeft(m.crap.toFixed(2), 7)}  ${status}`
    );
  }

  if (opts.showUncovered) {
    console.log("");
    console.log("--- Uncovered Statements per File ---");
    for (const f of fileReports) {
      if (f.uncoveredDetails.length === 0) continue;
      const shortFile = f.file.replace(/^src\/main\/scala\/net\/imadz\/monarch\/persistence\//, "");
      console.log(`* ${shortFile} (${f.uncoveredDetails.length} uncovered statements):`);
      const byKey = new Map();
      for (const d of f.uncoveredDetails) {
        const k = `L${d.line} ${d.className}.${d.method}${d.branch ? " [branch]" : ""}`;
        byKey.set(k, (byKey.get(k) || 0) + 1);
      }
      for (const [k, cnt] of byKey) console.log(`    ${k} (x${cnt})`);
    }
  }

  console.log("");
  if (failed) {
    if (methodViolations.length > 0) {
      console.error(`GATE FAILED: ${methodViolations.length} method(s) exceeded limits (CCN > ${opts.maxCcn} or CRAP > ${opts.maxCrap}).`);
    }
    if (stmtFailed) {
      console.error(`GATE FAILED: Wave statement coverage ${overallStmtPct.toFixed(2)}% < ${opts.minStmt}%.`);
    }
    if (branchFailed) {
      console.error(`GATE FAILED: Wave branch coverage ${overallBranchPct.toFixed(2)}% < ${opts.minBranch}%.`);
    }
    process.exit(1);
  } else {
    console.log(
      `GATE PASSED: All ${allMethodReports.length} methods satisfy CCN <= ${opts.maxCcn}, CRAP <= ${opts.maxCrap}, Stmt >= ${opts.minStmt}%, Branch >= ${opts.minBranch}%.`
    );
    process.exit(0);
  }
}

main();
