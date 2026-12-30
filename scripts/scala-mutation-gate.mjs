#!/usr/bin/env node
/**
 * Deterministic Scala Mutation Testing Gate for monarch-persistence (Zero npm dependencies, Node >= 18)
 *
 * Compiles each mutant into an isolated temporary overlay classes directory using
 * Scala 2.13.14 (`scala.tools.nsc.Main` via Coursier jars or verified 2.13 `scalac`)
 * and executes ScalaTest directly in a warm JVM pool (with Akka context classloader
 * isolation and continuous `proc.stderr` draining to prevent pipe saturation).
 * NEVER modifies `src/main` or `target` files.
 */

import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { execFileSync, spawn, spawnSync } from "node:child_process";

const V4_SUBPACKAGES = ["equipment", "controlplane", "workorder", "lot", "custody", "slice", "readside"];

function discoverProductionTargets(cwd) {
  const results = [];
  for (const sub of V4_SUBPACKAGES) {
    const relRoot = `src/main/scala/net/imadz/monarch/persistence/${sub}`;
    const absRoot = path.resolve(cwd, relRoot);
    if (!fs.existsSync(absRoot)) continue;
    const entries = fs.readdirSync(absRoot, { withFileTypes: true });
    entries.sort((a, b) => a.name.localeCompare(b.name));
    for (const entry of entries) {
      if (entry.isFile() && entry.name.endsWith(".scala")) {
        results.push(path.posix.join(relRoot, entry.name));
      }
    }
  }
  return results;
}

function discoverSuitesForSubpackage(cwd, sub, skippedDockerSuites = null) {
  const suites = [];
  const testDir = path.resolve(cwd, `src/test/scala/net/imadz/monarch/persistence/${sub}`);
  if (!fs.existsSync(testDir)) return suites;
  const entries = fs.readdirSync(testDir, { withFileTypes: true });
  entries.sort((a, b) => a.name.localeCompare(b.name));
  for (const entry of entries) {
    if (entry.isFile() && entry.name.endsWith("Spec.scala")) {
      const content = fs.readFileSync(path.join(testDir, entry.name), "utf8");
      const isDockerSuite = /\bimport\s+org\.testcontainers\./.test(content);
      for (const m of content.matchAll(/^(?:final\s+)?class\s+([A-Za-z0-9_]+Spec)\b/gm)) {
        const fqcn = `net.imadz.monarch.persistence.${sub}.${m[1]}`;
        if (isDockerSuite) {
          if (skippedDockerSuites) skippedDockerSuites.push(fqcn);
        } else {
          suites.push(fqcn);
        }
      }
    }
  }
  return suites;
}

function discoverV4Suites(cwd, skippedDockerSuites = null) {
  const suites = [];
  for (const sub of V4_SUBPACKAGES) {
    suites.push(...discoverSuitesForSubpackage(cwd, sub, skippedDockerSuites));
  }
  return suites;
}

function splitCamelTokens(name) {
  return name
    .replace(/([a-z0-9])([A-Z])/g, "$1 $2")
    .replace(/([A-Z]+)([A-Z][a-z])/g, "$1 $2")
    .toLowerCase()
    .split(/[^a-z0-9]+/)
    .filter((t) => t.length >= 2 && t !== "spec" && t !== "scala" && t !== "read" && t !== "side");
}

function isHeavySuiteForTarget(simpleSuiteName, targetBaseNoExt) {
  if (simpleSuiteName.includes("ContractDriver") || simpleSuiteName.includes("ContractTck") || simpleSuiteName.includes("EarsContract")) {
    return true;
  }
  if (simpleSuiteName.includes("E2E")) {
    return true;
  }
  const targetLower = targetBaseNoExt.toLowerCase();
  if (
    (simpleSuiteName.includes("HttpRoutes") || simpleSuiteName.includes("Server") || simpleSuiteName.includes("Bootstrap")) &&
    !(targetLower.includes("http") || targetLower.includes("route") || targetLower.includes("server") || targetLower.includes("bootstrap"))
  ) {
    return true;
  }
  if (
    simpleSuiteName.includes("ApiHardening") &&
    !(targetLower.includes("api") || targetLower.includes("http") || targetLower.includes("server") || targetLower.includes("sse") || targetLower.includes("query"))
  ) {
    return true;
  }
  if (simpleSuiteName.includes("JdbcProjection") && !(targetLower.includes("projection") || targetLower.includes("jdbc"))) {
    return true;
  }
  if (simpleSuiteName === "ReadSideProjectionSpec") {
    return true;
  }
  return false;
}

/**
 * Dynamically resolve lossless ordered short-circuit suites for any production file:
 *  - Stage 1 (primary): fast unit / serializer specs in the same subpackage, ranked by stem & token affinity.
 *  - Stage 2 (secondary): heavier integration/E2E/contract suites in the same subpackage (plus cross-pkg when enabled).
 * Every surviving mutant STILL executes 100% of primary + secondary; short-circuiting only stops after the first
 * failing suite (mathematically identical kill/survive semantics, 10x-20x faster on large subpackages).
 */
function resolveSuitesForMutantFile(relFile, availableSuites, fullCrossPackage) {
  const posixPath = relFile.replace(/\\/g, "/");
  const pkgMatch = posixPath.match(/net\/imadz\/monarch\/persistence\/([^/]+)\/([^/]+)\.scala$/);
  if (!pkgMatch) {
    return { primary: availableSuites, secondary: [] };
  }
  const sub = pkgMatch[1];
  const baseNoExt = pkgMatch[2];
  const pkgPrefix = `net.imadz.monarch.persistence.${sub}.`;
  const samePkgSuites = availableSuites.filter((s) => s.startsWith(pkgPrefix));
  const otherPkgSuites = fullCrossPackage ? availableSuites.filter((s) => !s.startsWith(pkgPrefix)) : [];

  // Derive aggregate stem (e.g. WorkOrderEntity -> WorkOrder, EquipmentHostState -> EquipmentHost)
  const stem = baseNoExt.replace(/(Entity|Actor|State|Protocol|Serializer|Routes|HttpRoutes|Settings)$/, "");
  const isSerializer = baseNoExt.endsWith("Serializer");
  const targetTokens = new Set(splitCamelTokens(baseNoExt));

  const scoreSuite = (fqcn) => {
    const simple = fqcn.slice(pkgPrefix.length);
    let score = 0;
    if (isSerializer && simple === `${baseNoExt}Spec`) score += 100;
    if (stem && simple.startsWith(stem)) score += 50;
    const suiteTokens = splitCamelTokens(simple);
    for (const tok of suiteTokens) {
      if (targetTokens.has(tok)) score += 10;
    }
    return score;
  };

  const fastPrimary = [];
  const heavySecondary = [];
  for (const s of samePkgSuites) {
    const simple = s.slice(pkgPrefix.length);
    if (isHeavySuiteForTarget(simple, baseNoExt)) {
      heavySecondary.push(s);
    } else {
      fastPrimary.push(s);
    }
  }

  fastPrimary.sort((a, b) => scoreSuite(b) - scoreSuite(a) || a.localeCompare(b));
  heavySecondary.sort((a, b) => scoreSuite(b) - scoreSuite(a) || a.localeCompare(b));

  if (fastPrimary.length === 0) {
    return {
      primary: heavySecondary.length > 0 ? heavySecondary : availableSuites,
      secondary: otherPkgSuites,
    };
  }
  return {
    primary: fastPrimary,
    secondary: [...heavySecondary, ...otherPkgSuites],
  };
}

function prioritizeSuitesWithKillerHistory(routed, killerCountsForFile) {
  const combined = [...routed.primary, ...routed.secondary];
  if (!killerCountsForFile || killerCountsForFile.size === 0) {
    return routed;
  }
  const seen = new Set();
  const topKillers = Array.from(killerCountsForFile.entries())
    .sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]))
    .map(([suite]) => suite)
    .filter((suite) => combined.includes(suite));
  const promotedPrimary = [];
  for (const s of topKillers) {
    if (!seen.has(s)) {
      seen.add(s);
      promotedPrimary.push(s);
    }
  }
  for (const s of routed.primary) {
    if (!seen.has(s)) {
      seen.add(s);
      promotedPrimary.push(s);
    }
  }
  const remainingSecondary = [];
  for (const s of routed.secondary) {
    if (!seen.has(s)) {
      seen.add(s);
      remainingSecondary.push(s);
    }
  }
  return { primary: promotedPrimary, secondary: remainingSecondary };
}

function resolveGitBinary() {
  const cltGit = "/Library/Developer/CommandLineTools/usr/bin/git";
  if (fs.existsSync(cltGit)) return cltGit;
  return "git";
}

function isTagOnlyWiringDiff(cwd, gitBin, gitRef, relFile) {
  const diffRes = spawnSync(gitBin, ["diff", "-U0", gitRef, "--", relFile], {
    cwd,
    encoding: "utf8",
    stdio: ["ignore", "pipe", "pipe"],
  });
  if (diffRes.status !== 0 || !diffRes.stdout) return false;
  const changedLines = diffRes.stdout
    .split(/\r?\n/)
    .filter((ln) => (ln.startsWith("+") || ln.startsWith("-")) && !ln.startsWith("+++") && !ln.startsWith("---"))
    .map((ln) => ln.slice(1).trim())
    .filter((ln) => ln.length > 0 && !ln.startsWith("//") && !ln.startsWith("*") && !ln.startsWith("/*"));
  if (changedLines.length === 0) return false;
  return changedLines.every((ln) =>
    /^(?:import\s+net\.imadz\.monarch\.persistence\.readside\.MonarchProjectionTags\b|\.withTagger\s*\(|MonarchProjectionTags\.|\)\s*$|\}\s*$)/.test(
      ln
    )
  );
}

function discoverChangedTargetsSince(cwd, gitRef) {
  const gitBin = resolveGitBinary();
  const allProd = new Set(discoverProductionTargets(cwd));
  const changed = new Set();
  const diffRes = spawnSync(gitBin, ["diff", "--name-only", gitRef], {
    cwd,
    encoding: "utf8",
    stdio: ["ignore", "pipe", "pipe"],
  });
  if (diffRes.status !== 0) {
    throw new Error(`git diff --name-only ${gitRef} failed: ${diffRes.stderr || diffRes.stdout}`);
  }
  for (const line of (diffRes.stdout || "").split(/\r?\n/)) {
    const f = line.trim();
    if (!allProd.has(f)) continue;
    if (isTagOnlyWiringDiff(cwd, gitBin, gitRef, f)) {
      console.log(`[mutation-scope] Skipping tag-only cross-aggregate wiring file: ${f}`);
      continue;
    }
    changed.add(f);
  }
  const untrackedRes = spawnSync(gitBin, ["ls-files", "--others", "--exclude-standard"], {
    cwd,
    encoding: "utf8",
    stdio: ["ignore", "pipe", "pipe"],
  });
  if (untrackedRes.status === 0) {
    for (const line of (untrackedRes.stdout || "").split(/\r?\n/)) {
      const f = line.trim();
      if (allProd.has(f)) changed.add(f);
    }
  }
  return Array.from(changed).sort();
}

function parseArgs(argv) {
  const cwd = process.cwd();
  const opts = {
    targets: discoverProductionTargets(cwd),
    explicitTargets: false,
    changedSince: null,
    suites: discoverV4Suites(cwd),
    classpath: null,
    scalac: null,
    jobs: Math.min(6, Math.max(2, Math.floor(os.cpus().length / 2))),
    coldJvm: false,
    fullCrossPackage: false,
    allowEmpty: false,
    minKillRate: 85,
    minFileKillRate: 75,
    minShellKillRate: 80,
    minFileMutants: 10,
    maxCompileErrors: 0,
    json: false,
    verbose: false,
  };

  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === "--targets" && argv[i + 1]) {
      opts.targets = argv[++i].split(",").map((s) => s.trim()).filter(Boolean);
      opts.explicitTargets = true;
    } else if (arg === "--changed-since" && argv[i + 1]) opts.changedSince = argv[++i].trim();
    else if (arg === "--suites" && argv[i + 1]) opts.suites = argv[++i].split(",").map((s) => s.trim()).filter(Boolean);
    else if (arg === "--classpath" && argv[i + 1]) opts.classpath = argv[++i];
    else if (arg === "--scalac" && argv[i + 1]) opts.scalac = argv[++i];
    else if (arg === "--jobs" && argv[i + 1]) opts.jobs = Math.max(1, Number(argv[++i]) || 1);
    else if (arg === "--cold-jvm") opts.coldJvm = true;
    else if (arg === "--full-cross-package") opts.fullCrossPackage = true;
    else if (arg === "--allow-empty") opts.allowEmpty = true;
    else if (arg === "--min-kill-rate" && argv[i + 1]) opts.minKillRate = Number(argv[++i]);
    else if (arg === "--min-file-kill-rate" && argv[i + 1]) opts.minFileKillRate = Number(argv[++i]);
    else if (arg === "--min-shell-kill-rate" && argv[i + 1]) opts.minShellKillRate = Number(argv[++i]);
    else if (arg === "--min-file-mutants" && argv[i + 1]) opts.minFileMutants = Number(argv[++i]);
    else if (arg === "--max-compile-errors" && argv[i + 1]) opts.maxCompileErrors = Number(argv[++i]);
    else if (arg === "--json") opts.json = true;
    else if (arg === "--verbose") opts.verbose = true;
    else if (arg === "--help" || arg === "-h") {
      console.log(
        "Usage: node scripts/scala-mutation-gate.mjs [--targets f1,f2] [--changed-since gitRef] [--allow-empty] [--suites s1,s2] [--classpath cp] [--scalac path] [--jobs N] [--cold-jvm] [--min-kill-rate pct] [--min-file-kill-rate pct] [--min-shell-kill-rate pct] [--min-file-mutants N] [--max-compile-errors N] [--json] [--verbose]"
      );
      process.exit(0);
    } else {
      console.error(`Unknown argument: ${arg}`);
      process.exit(2);
    }
  }
  if (opts.changedSince && !opts.explicitTargets) {
    opts.targets = discoverChangedTargetsSince(cwd, opts.changedSince);
  }
  return opts;
}

function findJarsInDir(dir, predicate, results = []) {
  if (!fs.existsSync(dir)) return results;
  let entries;
  try {
    entries = fs.readdirSync(dir, { withFileTypes: true });
  } catch {
    return results;
  }
  for (const entry of entries) {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) findJarsInDir(full, predicate, results);
    else if (entry.name.endsWith(".jar") && predicate(entry.name, full)) results.push(full);
  }
  return results;
}

function resolveScala213Compiler(explicitPath) {
  function isScala213Binary(cand) {
    const res = spawnSync(cand, ["-version"], { encoding: "utf8", stdio: ["ignore", "pipe", "pipe"] });
    const combined = `${res.stdout || ""}${res.stderr || ""}`;
    return res.status === 0 && /Scala compiler version 2\.13\./.test(combined);
  }

  const explicitCandidates = [explicitPath, process.env.SCALAC_BIN].filter(Boolean);
  for (const cand of explicitCandidates) {
    if (isScala213Binary(cand)) return { cmd: cand, prefixArgs: [], label: cand };
    throw new Error(`Explicit scalac '${cand}' is not Scala 2.13.x.`);
  }

  const cacheRoots = [
    path.join(os.homedir(), "Library/Caches/Coursier/v1"),
    path.join(os.homedir(), ".cache/coursier/v1"),
  ].filter((p) => fs.existsSync(p));
  const compilerPatterns = [
    /scala-compiler-2\.13\.14\.jar$/,
    /scala-library-2\.13\.14\.jar$/,
    /scala-reflect-2\.13\.14\.jar$/,
    /jna-[0-9.]+\.jar$/,
    /jline-[0-9.]+\.jar$/,
  ];
  const foundByBase = new Map();
  for (const root of cacheRoots) {
    const jars = findJarsInDir(root, (name) => compilerPatterns.some((re) => re.test(name)));
    for (const jar of jars) {
      const base = path.basename(jar);
      if (!foundByBase.has(base)) foundByBase.set(base, jar);
    }
  }
  const hasCompiler = Array.from(foundByBase.keys()).some((k) => k.startsWith("scala-compiler-2.13.14"));
  const hasLib = Array.from(foundByBase.keys()).some((k) => k.startsWith("scala-library-2.13.14"));
  const hasReflect = Array.from(foundByBase.keys()).some((k) => k.startsWith("scala-reflect-2.13.14"));
  if (hasCompiler && hasLib && hasReflect) {
    const compilerCp = Array.from(foundByBase.values()).sort().join(path.delimiter);
    return {
      cmd: "java",
      prefixArgs: ["-cp", compilerCp, "scala.tools.nsc.Main"],
      label: "java:scala-compiler-2.13.14",
    };
  }
  throw new Error("Unable to locate Scala 2.13.14 compiler in Coursier cache. Pass --scalac <path>.");
}

function resolveTestClasspath(explicitCp, cwd) {
  if (explicitCp) return explicitCp;
  const out = execFileSync("sbt", ["-batch", "--error", "export Test / fullClasspath"], {
    cwd,
    encoding: "utf8",
    stdio: ["ignore", "pipe", "pipe"],
  });
  const lines = out.split(/\r?\n/).map((l) => l.trim()).filter(Boolean);
  const cpLine = lines[lines.length - 1];
  if (!cpLine || !cpLine.includes("scala-library")) {
    throw new Error(`Failed to extract classpath from sbt output: ${out}`);
  }
  return cpLine;
}

function buildLineIndex(src) {
  const starts = [0];
  for (let i = 0; i < src.length; i++) {
    if (src[i] === "\n") starts.push(i + 1);
  }
  return {
    lineOf(offset) {
      let lo = 0;
      let hi = starts.length - 1;
      while (lo <= hi) {
        const mid = (lo + hi) >> 1;
        if (starts[mid] <= offset) lo = mid + 1;
        else hi = mid - 1;
      }
      return hi + 1;
    },
    lineText(lineNum) {
      const s = starts[lineNum - 1] ?? 0;
      const e = lineNum < starts.length ? starts[lineNum] - 1 : src.length;
      return src.slice(s, e).replace(/\r$/, "");
    },
  };
}

function computeCodeMask(src) {
  const n = src.length;
  const mask = new Uint8Array(n);
  mask.fill(1);
  let i = 0;
  let blockCommentDepth = 0;
  while (i < n) {
    if (blockCommentDepth > 0) {
      if (src[i] === "/" && src[i + 1] === "*") {
        mask[i] = mask[i + 1] = 0;
        blockCommentDepth++;
        i += 2;
      } else if (src[i] === "*" && src[i + 1] === "/") {
        mask[i] = mask[i + 1] = 0;
        blockCommentDepth--;
        i += 2;
      } else {
        mask[i] = 0;
        i++;
      }
      continue;
    }
    if (src[i] === "/" && src[i + 1] === "/") {
      while (i < n && src[i] !== "\n") {
        mask[i] = 0;
        i++;
      }
      continue;
    }
    if (src[i] === "/" && src[i + 1] === "*") {
      mask[i] = mask[i + 1] = 0;
      blockCommentDepth = 1;
      i += 2;
      continue;
    }
    if (src[i] === '"' && src[i + 1] === '"' && src[i + 2] === '"') {
      mask[i] = mask[i + 1] = mask[i + 2] = 0;
      i += 3;
      while (i < n) {
        if (src[i] === '"' && src[i + 1] === '"' && src[i + 2] === '"') {
          mask[i] = mask[i + 1] = mask[i + 2] = 0;
          i += 3;
          break;
        }
        mask[i] = 0;
        i++;
      }
      continue;
    }
    if (src[i] === '"') {
      mask[i] = 0;
      i++;
      while (i < n) {
        if (src[i] === "\\" && i + 1 < n) {
          mask[i] = mask[i + 1] = 0;
          i += 2;
          continue;
        }
        if (src[i] === '"') {
          mask[i] = 0;
          i++;
          break;
        }
        mask[i] = 0;
        i++;
      }
      continue;
    }
    if (src[i] === "'") {
      if (src[i + 1] === "\\" && i + 3 < n && src[i + 3] === "'") {
        mask[i] = mask[i + 1] = mask[i + 2] = mask[i + 3] = 0;
        i += 4;
        continue;
      } else if (i + 2 < n && src[i + 2] === "'") {
        mask[i] = mask[i + 1] = mask[i + 2] = 0;
        i += 3;
        continue;
      }
    }
    i++;
  }
  const lines = src.split("\n");
  let offset = 0;
  for (const line of lines) {
    const trimmed = line.trimStart();
    if (trimmed.startsWith("package ") || trimmed.startsWith("import ")) {
      for (let k = offset; k < offset + line.length; k++) mask[k] = 0;
    }
    offset += line.length + 1;
  }
  return mask;
}

function isIdentChar(ch) {
  return ch !== undefined && /[A-Za-z0-9_$]/.test(ch);
}

function generateMutants(relFile, src) {
  const mask = computeCodeMask(src);
  const lineIdx = buildLineIndex(src);
  const mutants = [];
  const seen = new Set();

  function addMutant(category, start, end, replacement, description) {
    for (let k = start; k < end; k++) {
      if (!mask[k]) return;
    }
    const key = `${start}:${end}:${replacement}`;
    if (seen.has(key)) return;
    seen.add(key);
    const original = src.slice(start, end);
    const line = lineIdx.lineOf(start);
    mutants.push({
      id: `${path.basename(relFile, ".scala")}#${mutants.length + 1}`,
      file: relFile,
      line,
      category,
      original,
      replacement,
      description,
      lineText: lineIdx.lineText(line).trim(),
      start,
      end,
    });
  }

  const n = src.length;
  for (let i = 0; i < n; i++) {
    if (!mask[i]) continue;
    const ch = src[i];
    const next = src[i + 1];
    const prev = src[i - 1];

    if (ch === "<" && next === "=") {
      addMutant("RELATIONAL_BOUNDARY", i, i + 2, "<", "<= -> <");
      i++;
      continue;
    }
    if (ch === ">" && next === "=") {
      addMutant("RELATIONAL_BOUNDARY", i, i + 2, ">", ">= -> >");
      i++;
      continue;
    }
    if (ch === "=" && next === "=" && prev !== "=" && src[i + 2] !== "=") {
      addMutant("RELATIONAL_EQ", i, i + 2, "!=", "== -> !=");
      i++;
      continue;
    }
    if (ch === "!" && next === "=" && src[i + 2] !== "=") {
      addMutant("RELATIONAL_EQ", i, i + 2, "==", "!= -> ==");
      i++;
      continue;
    }
    if (ch === "<" && next !== "=" && next !== ":" && next !== "-" && next !== "<" && next !== ">" && prev !== "<") {
      addMutant("RELATIONAL_BOUNDARY", i, i + 1, "<=", "< -> <=");
      continue;
    }
    if (ch === ">" && next !== "=" && next !== ":" && next !== ">" && prev !== "=" && prev !== "-" && prev !== ">" && prev !== "<") {
      addMutant("RELATIONAL_BOUNDARY", i, i + 1, ">=", "> -> >=");
      continue;
    }
    if (ch === "&" && next === "&") {
      addMutant("BOOLEAN_CONNECTOR", i, i + 2, "||", "&& -> ||");
      i++;
      continue;
    }
    if (ch === "|" && next === "|") {
      addMutant("BOOLEAN_CONNECTOR", i, i + 2, "&&", "|| -> &&");
      i++;
      continue;
    }
    if (ch === "!" && next !== "=") {
      const isUnaryNegation =
        next !== undefined &&
        !/\s/.test(next) &&
        !isIdentChar(prev) &&
        prev !== ")" &&
        prev !== "]";
      if (isUnaryNegation) {
        addMutant("BOOLEAN_NEGATION", i, i + 1, "", "remove unary !");
        const tail = src.slice(i + 1, Math.min(n, i + 80));
        const beforeMatch = tail.match(/^([A-Za-z_][A-Za-z0-9_.]*)\.isBefore\(/);
        if (beforeMatch) {
          addMutant("TEMPORAL_BOUNDARY", i, i + 1 + beforeMatch[0].length, `${beforeMatch[1]}.isAfter(`, `!isBefore -> isAfter`);
        }
        const afterMatch = tail.match(/^([A-Za-z_][A-Za-z0-9_.]*)\.isAfter\(/);
        if (afterMatch) {
          addMutant("TEMPORAL_BOUNDARY", i, i + 1 + afterMatch[0].length, `${afterMatch[1]}.isBefore(`, `!isAfter -> isBefore`);
        }
      }
      continue;
    }
    if (ch === "+" && prev === " " && next === " ") {
      const trimmedLine = lineIdx.lineText(lineIdx.lineOf(i)).trim();
      if (!trimmedLine.startsWith('s"') && !trimmedLine.startsWith('"')) {
        addMutant("ARITHMETIC", i, i + 1, "-", "+ -> -");
      }
      continue;
    }
    if (ch === "-" && prev === " " && next === " ") {
      addMutant("ARITHMETIC", i, i + 1, "+", "- -> +");
      continue;
    }
    if (ch === ".") {
      const rest = src.slice(i);
      const guardRules = [
        [".isEmpty", ".nonEmpty", "COLLECTION_GUARD", ".isEmpty -> .nonEmpty", true],
        [".nonEmpty", ".isEmpty", "COLLECTION_GUARD", ".nonEmpty -> .isEmpty", true],
        [".isDefined", ".isEmpty", "OPTION_GUARD", ".isDefined -> .isEmpty", true],
        [".exists(", ".forall(", "COLLECTION_GUARD", ".exists( -> .forall(", false],
        [".forall(", ".exists(", "COLLECTION_GUARD", ".forall( -> .exists(", false],
        [".filterNot(", ".filter(", "COLLECTION_GUARD", ".filterNot( -> .filter(", false],
        [".filter(", ".filterNot(", "COLLECTION_GUARD", ".filter( -> .filterNot(", false],
      ];
      for (const [pat, rep, cat, desc, requireWordBoundary] of guardRules) {
        if (rest.startsWith(pat)) {
          const endPos = i + pat.length;
          if (!requireWordBoundary || !isIdentChar(src[endPos])) {
            addMutant(cat, i, endPos, rep, desc);
            break;
          }
        }
      }
      if (rest.startsWith(".removed(")) {
        let depth = 0;
        let k = i + ".removed".length;
        while (k < n) {
          if (mask[k]) {
            if (src[k] === "(") depth++;
            else if (src[k] === ")") {
              depth--;
              if (depth === 0) {
                addMutant("MAP_REMOVAL", i, k + 1, "", "drop .removed(...)");
                break;
              }
            }
          }
          k++;
        }
      }
      continue;
    }
    if (!isIdentChar(prev) && prev !== ".") {
      if (src.startsWith("true", i) && !isIdentChar(src[i + 4])) {
        addMutant("BOOLEAN_LITERAL", i, i + 4, "false", "true -> false");
        i += 3;
        continue;
      }
      if (src.startsWith("false", i) && !isIdentChar(src[i + 5])) {
        addMutant("BOOLEAN_LITERAL", i, i + 5, "true", "false -> true");
        i += 4;
        continue;
      }
    }
  }
  return mutants;
}

function runCommandAsync(cmd, args, cwd) {
  return new Promise((resolve) => {
    const child = spawn(cmd, args, { cwd, stdio: ["ignore", "pipe", "pipe"] });
    let stdout = "";
    let stderr = "";
    child.stdout.on("data", (d) => (stdout += d.toString()));
    child.stderr.on("data", (d) => (stderr += d.toString()));
    child.on("close", (code) => resolve({ code: code ?? 1, stdout, stderr }));
    child.on("error", (err) => resolve({ code: 1, stdout, stderr: String(err) }));
  });
}

async function runWithConcurrency(items, limit, worker) {
  const results = new Array(items.length);
  let nextIndex = 0;
  async function loop() {
    while (true) {
      const idx = nextIndex++;
      if (idx >= items.length) return;
      results[idx] = await worker(items[idx], idx);
    }
  }
  const workers = Array.from({ length: Math.min(limit, items.length) }, () => loop());
  await Promise.all(workers);
  return results;
}

const WARM_WORKER_JAVA_SOURCE = `
import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.lang.reflect.Method;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

public final class MutationWorker {

  private static String escapeRunpath(List<String> paths) {
    StringBuilder sb = new StringBuilder();
    for (int i = 0; i < paths.size(); i++) {
      if (i > 0) sb.append(' ');
      sb.append(paths.get(i).replace(" ", "\\\\ "));
    }
    return sb.toString();
  }

  private static String runSuites(
      ClassLoader depsLoader,
      Method runMethod,
      List<String> runpathDirs,
      String primaryCsv,
      String secondaryCsv
  ) throws Exception {
    List<String> orderedSuites = new ArrayList<String>();
    if (primaryCsv != null && !primaryCsv.isEmpty()) {
      for (String s : primaryCsv.split(",")) {
        String trimmed = s.trim();
        if (!trimmed.isEmpty()) orderedSuites.add(trimmed);
      }
    }
    if (secondaryCsv != null && !secondaryCsv.isEmpty()) {
      for (String s : secondaryCsv.split(",")) {
        String trimmed = s.trim();
        if (!trimmed.isEmpty()) orderedSuites.add(trimmed);
      }
    }
    if (orderedSuites.isEmpty()) {
      return null;
    }
    String escapedRunpath = escapeRunpath(runpathDirs);
    URL[] evalUrls = new URL[runpathDirs.size()];
    for (int i = 0; i < runpathDirs.size(); i++) {
      evalUrls[i] = new File(runpathDirs.get(i)).toURI().toURL();
    }
    ClassLoader prevTccl = Thread.currentThread().getContextClassLoader();
    try (URLClassLoader evalLoader = new URLClassLoader(evalUrls, depsLoader)) {
      Thread.currentThread().setContextClassLoader(evalLoader);
      for (String suite : orderedSuites) {
        String[] args = new String[] { "-R", escapedRunpath, "-oNCXEHLO", "-s", suite };
        Object res = runMethod.invoke(null, (Object) args);
        if (!Boolean.TRUE.equals(res)) {
          return suite;
        }
      }
      return null;
    } finally {
      Thread.currentThread().setContextClassLoader(prevTccl);
    }
  }

  private static String sanitizeDetail(String raw) {
    if (raw == null || raw.isEmpty()) return "";
    String[] lines = raw.split("\\\\r?\\\\n");
    List<String> priority = new ArrayList<String>();
    List<String> nonEmpty = new ArrayList<String>();
    for (String line : lines) {
      String trimmed = line.trim();
      if (trimmed.isEmpty()) continue;
      String clean = trimmed.replace('\\t', ' ');
      nonEmpty.add(clean);
      if (clean.contains("FAILED") || clean.contains("ABORTED") || clean.contains("Exception") || clean.contains("Error") || clean.contains("***")) {
        priority.add(clean);
      }
    }
    List<String> chosen = !priority.isEmpty() ? priority : nonEmpty;
    int start = Math.max(0, chosen.size() - 12);
    StringBuilder sb = new StringBuilder();
    for (int i = start; i < chosen.size(); i++) {
      if (i > start) sb.append(" | ");
      sb.append(chosen.get(i));
    }
    return sb.toString();
  }

  public static void main(String[] args) throws Exception {
    if (args.length < 2) {
      System.err.println("Usage: MutationWorker <compileClasspath> <testClasspath>");
      System.exit(2);
    }
    final String compileClasspath = args[0];
    final String testClasspath = args[1];

    final PrintStream protoOut = System.out;
    final List<URL> jarUrls = new ArrayList<URL>();
    final List<String> baseDirs = new ArrayList<String>();
    File mainRes = new File("src/main/resources");
    if (mainRes.isDirectory()) jarUrls.add(mainRes.toURI().toURL());
    File testRes = new File("src/test/resources");
    if (testRes.isDirectory()) jarUrls.add(testRes.toURI().toURL());
    for (String entry : testClasspath.split(java.util.regex.Pattern.quote(File.pathSeparator))) {
      if (entry.isEmpty()) continue;
      File f = new File(entry);
      if (entry.endsWith(".jar") && f.isFile()) {
        jarUrls.add(f.toURI().toURL());
      } else {
        baseDirs.add(f.getAbsolutePath());
      }
    }

    final URLClassLoader depsLoader = new URLClassLoader(
        jarUrls.toArray(new URL[0]),
        ClassLoader.getPlatformClassLoader()
    );
    final Class<?> runnerClass = depsLoader.loadClass("org.scalatest.tools.Runner");
    final Method runMethod = runnerClass.getMethod("run", String[].class);

    final BufferedReader in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
    String line;
    while ((line = in.readLine()) != null) {
      if (line.equals("QUIT")) {
        break;
      }
      String[] parts = line.split("\\t", -1);
      if (parts.length == 2 && parts[0].equals("BASELINE")) {
        ByteArrayOutputStream cap = new ByteArrayOutputStream();
        PrintStream capPs = new PrintStream(cap, true, StandardCharsets.UTF_8);
        System.setOut(capPs);
        System.setErr(capPs);
        try {
          String failedSuite = runSuites(depsLoader, runMethod, baseDirs, parts[1], "");
          capPs.flush();
          protoOut.println(
              failedSuite == null
                  ? "BASELINE_OK"
                  : ("BASELINE_FAIL\\t" + failedSuite + ": " + sanitizeDetail(cap.toString(StandardCharsets.UTF_8)))
          );
          protoOut.flush();
        } catch (Throwable t) {
          protoOut.println("BASELINE_FAIL\\t" + sanitizeDetail(t.toString()));
          protoOut.flush();
        }
        continue;
      }
      if (parts.length < 5 || !parts[0].equals("EVAL")) {
        protoOut.println("INFRA_ERROR\\tinvalid protocol command");
        protoOut.flush();
        continue;
      }
      final String mutatedFile = parts[1];
      final String outDir = parts[2];
      final String primaryCsv = parts[3];
      final String secondaryCsv = parts[4];

      ByteArrayOutputStream cap = new ByteArrayOutputStream();
      PrintStream capPs = new PrintStream(cap, true, StandardCharsets.UTF_8);
      System.setOut(capPs);
      System.setErr(capPs);
      try {
        scala.tools.nsc.MainClass driver = new scala.tools.nsc.MainClass();
        boolean compileOk = driver.process(new String[]{
            "-release:11", "-cp", compileClasspath, "-d", outDir, mutatedFile
        });
        boolean hasErrors = !compileOk || (driver.reporter() != null && driver.reporter().hasErrors());
        capPs.flush();
        if (hasErrors) {
          protoOut.println("COMPILE_ERROR\\t" + sanitizeDetail(cap.toString(StandardCharsets.UTF_8)));
          protoOut.flush();
          continue;
        }
        List<String> runpath = new ArrayList<String>(1 + baseDirs.size());
        runpath.add(new File(outDir).getAbsolutePath());
        runpath.addAll(baseDirs);

        String killedBySuite = runSuites(depsLoader, runMethod, runpath, primaryCsv, secondaryCsv);
        protoOut.println(killedBySuite != null ? ("KILLED\\t" + killedBySuite) : "SURVIVED\\t");
        protoOut.flush();
      } catch (Throwable t) {
        protoOut.println("INFRA_ERROR\\t" + sanitizeDetail(t.toString()));
        protoOut.flush();
      }
    }
    depsLoader.close();
  }
}
`;

function compileWarmWorker(tmpRoot, compilerCp, cwd) {
  const workerDir = path.join(tmpRoot, "warm-worker");
  const srcFile = path.join(workerDir, "MutationWorker.java");
  const outDir = path.join(workerDir, "classes");
  fs.mkdirSync(outDir, { recursive: true });
  fs.writeFileSync(srcFile, WARM_WORKER_JAVA_SOURCE, "utf8");
  const res = spawnSync("javac", ["-cp", compilerCp, "-d", outDir, srcFile], {
    cwd,
    encoding: "utf8",
    stdio: ["ignore", "pipe", "pipe"],
  });
  if (res.status !== 0) {
    throw new Error(`Failed to compile warm JVM worker: ${res.stderr || res.stdout}`);
  }
  return outDir;
}

class WarmJvmWorker {
  constructor(workerClassesDir, compilerCp, compileClasspath, testClasspath, cwd) {
    this.proc = spawn(
      "java",
      [
        "-Xmx1536m",
        "-cp",
        `${workerClassesDir}${path.delimiter}${compilerCp}`,
        "MutationWorker",
        compileClasspath,
        testClasspath,
      ],
      { cwd, stdio: ["pipe", "pipe", "pipe"] }
    );
    this.buffer = "";
    this.stderrTail = "";
    this.pendingResolve = null;
    this.pendingReject = null;
    this.pendingTimer = null;
    this.closed = false;

    // Continuously drain stderr to prevent OS pipe buffer saturation on noisy Akka/Logback workers.
    this.proc.stderr.on("data", (chunk) => {
      this.stderrTail = (this.stderrTail + chunk.toString("utf8")).slice(-2048);
    });

    this.proc.stdout.on("data", (chunk) => {
      this.buffer += chunk.toString("utf8");
      const nl = this.buffer.indexOf("\n");
      if (nl !== -1 && this.pendingResolve) {
        const line = this.buffer.slice(0, nl).replace(/\r$/, "");
        this.buffer = this.buffer.slice(nl + 1);
        const resolve = this.pendingResolve;
        this.pendingResolve = null;
        this.pendingReject = null;
        if (this.pendingTimer) {
          clearTimeout(this.pendingTimer);
          this.pendingTimer = null;
        }
        resolve(line);
      }
    });

    this.proc.on("exit", (code) => {
      this.closed = true;
      if (this.pendingTimer) {
        clearTimeout(this.pendingTimer);
        this.pendingTimer = null;
      }
      if (this.pendingReject) {
        const reject = this.pendingReject;
        this.pendingResolve = null;
        this.pendingReject = null;
        const tailNote = this.stderrTail.trim() ? ` (stderr: ${this.stderrTail.trim()})` : "";
        reject(new Error(`Warm worker JVM exited unexpectedly with code ${code}${tailNote}`));
      }
    });
  }

  request(line, timeoutMs = 0) {
    return new Promise((resolve, reject) => {
      if (this.closed) {
        reject(new Error("Warm worker JVM is closed"));
        return;
      }
      this.pendingResolve = resolve;
      this.pendingReject = reject;
      if (timeoutMs > 0) {
        this.pendingTimer = setTimeout(() => {
          const rj = this.pendingReject;
          this.pendingResolve = null;
          this.pendingReject = null;
          this.pendingTimer = null;
          this.killHard();
          if (rj) rj(new Error("MUTANT_TIMEOUT"));
        }, timeoutMs);
      }
      this.proc.stdin.write(`${line}\n`, "utf8");
    });
  }

  killHard() {
    this.closed = true;
    try {
      this.proc.kill("SIGKILL");
    } catch {
      // ignore
    }
  }

  close() {
    if (!this.closed) {
      this.closed = true;
      try {
        this.proc.stdin.write("QUIT\n", "utf8");
        this.proc.stdin.end();
      } catch {
        // ignore
      }
      try {
        this.proc.kill("SIGTERM");
      } catch {
        // ignore
      }
    }
  }
}

async function main() {
  const opts = parseArgs(process.argv.slice(2));
  const cwd = process.cwd();

  if (opts.targets.length === 0) {
    if (opts.allowEmpty) {
      console.log("Monarch Persistence Mutation Gate: 0 target files (--allow-empty enabled; PASS)");
      return;
    }
    const reason = opts.changedSince
      ? `--changed-since ${opts.changedSince} matched 0 v0.4 production files`
      : "0 v0.4 production files discovered";
    console.error(
      `FAIL: ${reason}. Pass the pre-slice base commit or pass --allow-empty explicitly for guardrail/test-only commits.`
    );
    process.exit(1);
  }

  if (opts.suites.length === 0) {
    console.error("FAIL: No v0.4 test suites discovered to execute mutation gate.");
    process.exit(1);
  }

  const compiler = resolveScala213Compiler(opts.scalac);
  const testClasspath = resolveTestClasspath(opts.classpath, cwd);
  const cpEntries = testClasspath.split(path.delimiter);
  const compileClasspath = cpEntries.filter((p) => !p.endsWith("test-classes")).join(path.delimiter);
  const suiteArgs = opts.suites.flatMap((s) => ["-s", s]);

  const allMutants = [];
  const sourceByFile = new Map();
  for (const relFile of opts.targets) {
    const absFile = path.resolve(cwd, relFile);
    if (!fs.existsSync(absFile)) throw new Error(`Target file not found: ${relFile}`);
    const src = fs.readFileSync(absFile, "utf8");
    sourceByFile.set(relFile, src);
    allMutants.push(...generateMutants(relFile, src));
  }

  const canUseWarmJvm =
    !opts.coldJvm &&
    compiler.cmd === "java" &&
    compiler.prefixArgs.length >= 2 &&
    compiler.prefixArgs[0] === "-cp";
  const engineLabel = canUseWarmJvm ? "warm-jvm-pool" : "cold-jvm";

  if (!opts.json) {
    const scopeNote = opts.changedSince ? `, changedSince=${opts.changedSince}` : "";
    console.log(
      `Monarch Persistence Mutation Gate: ${allMutants.length} candidate mutants across ${opts.targets.length} files (compiler=${compiler.label}, engine=${engineLabel}, jobs=${opts.jobs}, maxCompileErrors=${opts.maxCompileErrors}${scopeNote})`
    );
  }

  if (allMutants.length === 0) {
    console.log("\n=== Mutation Summary ===");
    console.log(`  Compiler:       ${compiler.label} (${engineLabel})`);
    console.log("  Candidates:     0 (no mutable operators in target scope)");
    console.log("  Kill rate:      N/A (PASS)");
    return;
  }

  const tmpRoot = fs.mkdtempSync(path.join(os.tmpdir(), "monarch-pers-mutation-"));
  const warmWorkers = [];
  const cleanup = () => {
    for (const w of warmWorkers) w.close();
    try {
      fs.rmSync(tmpRoot, { recursive: true, force: true });
    } catch {
      // ignore
    }
  };
  process.on("SIGINT", () => {
    cleanup();
    process.exit(130);
  });
  process.on("SIGTERM", () => {
    cleanup();
    process.exit(143);
  });

  const startedAt = Date.now();
  let completedCount = 0;

  try {
    let results;
    if (canUseWarmJvm) {
      const compilerCp = compiler.prefixArgs[1];
      const workerClassesDir = compileWarmWorker(tmpRoot, compilerCp, cwd);
      const poolSize = Math.min(opts.jobs, allMutants.length);
      for (let i = 0; i < poolSize; i++) {
        warmWorkers.push(new WarmJvmWorker(workerClassesDir, compilerCp, compileClasspath, testClasspath, cwd));
      }

      const relevantSuites = new Set();
      for (const relFile of opts.targets) {
        const routed = resolveSuitesForMutantFile(relFile, opts.suites, opts.fullCrossPackage);
        for (const s of routed.primary) relevantSuites.add(s);
        for (const s of routed.secondary) relevantSuites.add(s);
      }
      const baselineSuites = relevantSuites.size > 0 ? Array.from(relevantSuites) : opts.suites;
      const baselineResp = await warmWorkers[0].request(`BASELINE\t${baselineSuites.join(",")}`);
      if (!baselineResp.startsWith("BASELINE_OK")) {
        console.error(`FAIL [MUTATION_BASELINE_FAIL]: Baseline test execution FAILED in warm JVM worker: ${baselineResp}`);
        process.exit(1);
      }

      const MAX_EVALS_PER_WORKER = 60;
      const MUTANT_TIMEOUT_MS = 90_000;
      const spawnFreshWorker = () =>
        new WarmJvmWorker(workerClassesDir, compilerCp, compileClasspath, testClasspath, cwd);

      const baseRoutedByFile = new Map();
      const killerCountsByFile = new Map();
      for (const relFile of opts.targets) {
        baseRoutedByFile.set(relFile, resolveSuitesForMutantFile(relFile, opts.suites, opts.fullCrossPackage));
        killerCountsByFile.set(relFile, new Map());
      }

      results = new Array(allMutants.length);
      let cursor = 0;
      await Promise.all(
        warmWorkers.map(async (_initialWorker, slotIdx) => {
          let evalsOnJvm = 0;
          while (true) {
            const idx = cursor++;
            if (idx >= allMutants.length) break;
            if (evalsOnJvm >= MAX_EVALS_PER_WORKER || warmWorkers[slotIdx].closed) {
              warmWorkers[slotIdx].close();
              warmWorkers[slotIdx] = spawnFreshWorker();
              evalsOnJvm = 0;
            }
            const mutant = allMutants[idx];
            const workDir = path.join(tmpRoot, `m-${idx}`);
            const srcDir = path.join(workDir, "src");
            const outDir = path.join(workDir, "classes");
            fs.mkdirSync(srcDir, { recursive: true });
            fs.mkdirSync(outDir, { recursive: true });

            const origSrc = sourceByFile.get(mutant.file);
            const mutatedSrc = origSrc.slice(0, mutant.start) + mutant.replacement + origSrc.slice(mutant.end);
            const mutatedFile = path.join(srcDir, path.basename(mutant.file));
            fs.writeFileSync(mutatedFile, mutatedSrc, "utf8");

            const baseRouted =
              baseRoutedByFile.get(mutant.file) ||
              resolveSuitesForMutantFile(mutant.file, opts.suites, opts.fullCrossPackage);
            const routed = prioritizeSuitesWithKillerHistory(baseRouted, killerCountsByFile.get(mutant.file));
            const pCsv = routed.primary.join(",");
            const sCsv = routed.secondary.join(",");

            let resp;
            try {
              resp = await warmWorkers[slotIdx].request(
                `EVAL\t${mutatedFile}\t${outDir}\t${pCsv}\t${sCsv}`,
                MUTANT_TIMEOUT_MS
              );
            } catch (workerErr) {
              warmWorkers[slotIdx].killHard();
              warmWorkers[slotIdx] = spawnFreshWorker();
              evalsOnJvm = 0;
              if (workerErr && workerErr.message === "MUTANT_TIMEOUT") {
                resp = "KILLED\ttimeout (>90s infinite-loop/hang mutant)";
              } else {
                resp = await warmWorkers[slotIdx].request(
                  `EVAL\t${mutatedFile}\t${outDir}\t${pCsv}\t${sCsv}`,
                  MUTANT_TIMEOUT_MS
                );
              }
            }
            let tabIdx = resp.indexOf("\t");
            let statusRaw = tabIdx === -1 ? resp : resp.slice(0, tabIdx);
            let detail = tabIdx === -1 ? "" : resp.slice(tabIdx + 1);
            if (statusRaw === "INFRA_ERROR") {
              warmWorkers[slotIdx].close();
              warmWorkers[slotIdx] = spawnFreshWorker();
              evalsOnJvm = 0;
              try {
                resp = await warmWorkers[slotIdx].request(
                  `EVAL\t${mutatedFile}\t${outDir}\t${pCsv}\t${sCsv}`,
                  MUTANT_TIMEOUT_MS
                );
              } catch (retryErr) {
                warmWorkers[slotIdx].killHard();
                warmWorkers[slotIdx] = spawnFreshWorker();
                evalsOnJvm = 0;
                if (retryErr && retryErr.message === "MUTANT_TIMEOUT") {
                  resp = "KILLED\ttimeout (>90s infinite-loop/hang mutant)";
                } else {
                  throw retryErr;
                }
              }
              tabIdx = resp.indexOf("\t");
              statusRaw = tabIdx === -1 ? resp : resp.slice(0, tabIdx);
              detail = tabIdx === -1 ? "" : resp.slice(tabIdx + 1);
            }
            if (statusRaw === "INFRA_ERROR") throw new Error(`Warm worker infra error on ${mutant.id}: ${detail}`);
            evalsOnJvm++;

            if (statusRaw === "KILLED" && detail && detail.startsWith("net.imadz.")) {
              const fileKillers = killerCountsByFile.get(mutant.file);
              if (fileKillers) {
                fileKillers.set(detail, (fileKillers.get(detail) || 0) + 1);
              }
            }

            fs.rmSync(workDir, { recursive: true, force: true });
            completedCount++;
            if (opts.verbose && !opts.json) {
              console.log(
                `[${completedCount}/${allMutants.length}] ${statusRaw.padEnd(13)} ${mutant.id} (${mutant.file}:${mutant.line}) ${mutant.description}`
              );
            } else if (!opts.json && completedCount % 50 === 0) {
              const elapsedSec = ((Date.now() - startedAt) / 1000).toFixed(1);
              console.log(`  ... progress: ${completedCount}/${allMutants.length} mutants evaluated (${elapsedSec}s)`);
            }
            results[idx] = { ...mutant, status: statusRaw, detail };
          }
        })
      );
    } else {
      const baseline = await runCommandAsync(
        "java",
        ["-cp", testClasspath, "org.scalatest.tools.Runner", "-oNCXEHLO", ...suiteArgs],
        cwd
      );
      if (baseline.code !== 0) {
        console.error("Baseline test execution FAILED!");
        console.error(baseline.stdout);
        console.error(baseline.stderr);
        process.exit(1);
      }
      results = await runWithConcurrency(allMutants, opts.jobs, async (mutant, idx) => {
        const workDir = path.join(tmpRoot, `m-${idx}`);
        const srcDir = path.join(workDir, "src");
        const outDir = path.join(workDir, "classes");
        fs.mkdirSync(srcDir, { recursive: true });
        fs.mkdirSync(outDir, { recursive: true });

        const origSrc = sourceByFile.get(mutant.file);
        const mutatedSrc = origSrc.slice(0, mutant.start) + mutant.replacement + origSrc.slice(mutant.end);
        const mutatedFile = path.join(srcDir, path.basename(mutant.file));
        fs.writeFileSync(mutatedFile, mutatedSrc, "utf8");

        const comp = await runCommandAsync(
          compiler.cmd,
          [...compiler.prefixArgs, "-release:11", "-cp", compileClasspath, "-d", outDir, mutatedFile],
          cwd
        );
        let status;
        let detail = "";
        if (comp.code !== 0) {
          status = "COMPILE_ERROR";
          detail = (comp.stderr || comp.stdout).split(/\r?\n/).slice(0, 3).join(" | ");
        } else {
          const runCp = `${outDir}${path.delimiter}${testClasspath}`;
          const testRes = await runCommandAsync(
            "java",
            ["-cp", runCp, "org.scalatest.tools.Runner", "-oNCXEHLO", ...suiteArgs],
            cwd
          );
          status = testRes.code !== 0 ? "KILLED" : "SURVIVED";
        }
        fs.rmSync(workDir, { recursive: true, force: true });
        completedCount++;
        return { ...mutant, status, detail };
      });
    }

    const elapsedSec = ((Date.now() - startedAt) / 1000).toFixed(1);
    const byFile = new Map();
    for (const f of opts.targets) {
      byFile.set(f, { file: f, totalCandidates: 0, valid: 0, killed: 0, survived: 0, compileError: 0 });
    }
    let valid = 0;
    let killed = 0;
    let survived = 0;
    let compileError = 0;
    const survivors = [];
    for (const r of results) {
      const stats = byFile.get(r.file);
      stats.totalCandidates++;
      if (r.status === "COMPILE_ERROR") {
        compileError++;
        stats.compileError++;
      } else {
        valid++;
        stats.valid++;
        if (r.status === "KILLED") {
          killed++;
          stats.killed++;
        } else {
          survived++;
          stats.survived++;
          survivors.push(r);
        }
      }
    }
    const killRate = allMutants.length === 0 ? 100 : valid > 0 ? (killed / valid) * 100 : 0;

    console.log("\n=== Per-File Mutation Breakdown (All Target Files) ===");
    const fileFloorViolations = [];
    for (const s of byFile.values()) {
      const fileRate = s.valid > 0 ? (s.killed / s.valid) * 100 : 100;
      const pctStr =
        s.totalCandidates === 0 ? "   N/A" : s.valid > 0 ? `${fileRate.toFixed(2)}%`.padStart(7) : "  0.00%";
      const isShell = /\bEventSourcedBehavior\s*\[/.test(sourceByFile.get(s.file) || "");
      const floor = isShell ? opts.minShellKillRate : opts.minFileKillRate;
      const floorApplies = floor > 0 && s.valid >= opts.minFileMutants;
      const floorFailed = floorApplies && fileRate < floor;
      if (floorFailed) {
        fileFloorViolations.push({
          file: s.file,
          kind: isShell ? "EventSourcedBehavior shell" : "production file",
          killed: s.killed,
          valid: s.valid,
          rate: fileRate,
          floor,
        });
      }
      const floorTag = floorApplies
        ? ` [floor >=${floor}%${isShell ? " shell" : ""}: ${floorFailed ? "FAIL" : "OK"}]`
        : "";
      console.log(
        `  ${path.basename(s.file).padEnd(30)} cand=${String(s.totalCandidates).padStart(3)} valid=${String(s.valid).padStart(3)} compErr=${String(s.compileError).padStart(2)} killed=${String(s.killed).padStart(3)} survived=${String(s.survived).padStart(2)} (${pctStr})${floorTag}`
      );
    }
    const isHighRiskNonEquivalent = (s) =>
      (/\bnowMs\s*<\s*deadline\b/.test(s.lineText || "") && /<\s*->\s*<=/.test(s.description || "")) ||
      /\bcompareAndSet\s*\(\s*false\s*,\s*true\s*\)/.test(s.lineText || "");
    const highRiskSurvivors = survivors.filter(isHighRiskNonEquivalent);

    console.log("\n=== Mutation Summary ===");
    console.log(`  Compiler:       ${compiler.label} (${engineLabel})`);
    console.log(`  Candidates:     ${allMutants.length}`);
    console.log(`  Valid mutants:  ${valid}`);
    console.log(`  Compile errors: ${compileError} (limit: ${opts.maxCompileErrors})`);
    console.log(`  Killed:         ${killed}`);
    console.log(`  Survived:       ${survived}`);
    console.log(`  High-risk surv: ${highRiskSurvivors.length}`);
    console.log(`  Kill rate:      ${killed} / ${valid} = ${killRate.toFixed(2)}%`);
    console.log(`  File floors:    shell>=${opts.minShellKillRate}% / file>=${opts.minFileKillRate}% (when valid>=${opts.minFileMutants}, violations=${fileFloorViolations.length})`);
    console.log(`  Elapsed:        ${elapsedSec}s`);

    const compErrors = results.filter((r) => r.status === "COMPILE_ERROR");
    if (compErrors.length > 0) {
      console.log("\n=== Compile Errors (NOT silently ignored) ===");
      for (const ce of compErrors) {
        console.log(`  [COMPILE_ERROR] ${ce.id} ${ce.file}:${ce.line} [${ce.category}] ${ce.description}\n                  ${ce.detail}`);
      }
    }
    if (survivors.length > 0) {
      console.log("\n=== Surviving Mutants ===");
      for (const s of survivors) {
        const riskTag = isHighRiskNonEquivalent(s) ? " [HIGH_RISK_NON_EQUIVALENT]" : "";
        console.log(`  [SURVIVED]${riskTag} ${s.id} ${s.file}:${s.line} [${s.category}] ${s.description}\n             ${s.lineText}`);
      }
    }

    if (allMutants.length > 0 && valid === 0) {
      console.error(`FAIL: 0 valid mutants out of ${allMutants.length} candidates`);
      process.exit(1);
    }
    if (compileError > opts.maxCompileErrors) {
      console.error(`FAIL: ${compileError} mutant compile errors exceed --max-compile-errors ${opts.maxCompileErrors}`);
      process.exit(1);
    }
    if (opts.minKillRate !== null && killRate < opts.minKillRate) {
      console.error(`FAIL: Mutation kill rate ${killRate.toFixed(2)}% < required threshold ${opts.minKillRate}%`);
      process.exit(1);
    }
    if (fileFloorViolations.length > 0) {
      for (const v of fileFloorViolations) {
        console.error(
          `FAIL [MUTATION_FILE_FLOOR_FAIL]: ${v.file} (${v.kind}) kill rate ${v.rate.toFixed(2)}% (${v.killed}/${v.valid}) < required per-file floor ${v.floor}% (R-35)`
        );
      }
      process.exit(1);
    }
  } finally {
    cleanup();
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
