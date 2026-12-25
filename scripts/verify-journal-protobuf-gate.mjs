#!/usr/bin/env node
/**
 * Deterministic Fail-Closed Gate for R-22:
 *   1. Event Journal MUST use Protobuf (SerializerWithStringManifest + scalapb .proto messages);
 *      ZERO Jackson / Java / JSON serialization bindings on persisted events or states.
 *   2. Every EventSourcedBehavior[Cmd, Event, State] persisted Event MUST have an explicit Protobuf binding.
 *   3. ReadSide / Projection layers MUST consume the canonical persisted write-side Event ADTs directly
 *      (single event source of truth): ZERO mirror *ProjectionEvent / *ReadSideEvent ADTs and ZERO
 *      duplicated persisted event case classes under readside/.
 *
 * Usage:
 *   node scripts/verify-journal-protobuf-gate.mjs
 *   node scripts/verify-journal-protobuf-gate.mjs --src src/main/scala --resources src/main/resources
 */

import fs from "node:fs";
import path from "node:path";

function parseArgs(argv) {
  const args = { src: "src/main/scala", resources: "src/main/resources" };
  for (let i = 2; i < argv.length; i++) {
    if (argv[i] === "--src" && argv[i + 1]) args.src = argv[++i];
    else if (argv[i] === "--resources" && argv[i + 1]) args.resources = argv[++i];
  }
  return args;
}

function walkFiles(dir, ext, out = []) {
  if (!fs.existsSync(dir)) return out;
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) {
      if (entry.name === "target" || entry.name === "src_managed") continue;
      walkFiles(full, ext, out);
    } else if (entry.isFile() && entry.name.endsWith(ext)) {
      out.push(full);
    }
  }
  return out.sort();
}

function stripComments(text) {
  return text
    .replace(/\/\*[\s\S]*?\*\//g, "")
    .split(/\r?\n/)
    .map((l) => l.replace(/\/\/.*$/, "").replace(/#.*$/, ""))
    .join("\n");
}

function extractHoconBlock(text, keyRegex) {
  const entries = [];
  let match;
  while ((match = keyRegex.exec(text)) !== null) {
    let idx = match.index + match[0].length;
    let depth = 1;
    let start = idx;
    while (idx < text.length && depth > 0) {
      if (text[idx] === "{") depth++;
      else if (text[idx] === "}") depth--;
      idx++;
    }
    const body = text.slice(start, idx - 1);
    for (const rawLine of body.split(/\r?\n/)) {
      const line = rawLine.trim();
      if (!line || line.startsWith("#") || line.startsWith("//")) continue;
      const kv = /^"?([^"=\s]+)"?\s*=\s*"?([^"\s#]+)"?/.exec(line);
      if (kv) entries.push({ key: kv[1], value: kv[2] });
    }
  }
  return entries;
}

function main() {
  const args = parseArgs(process.argv);
  const repoRoot = process.cwd();
  const srcDir = path.resolve(repoRoot, args.src);
  const resDir = path.resolve(repoRoot, args.resources);

  const errors = [];

  // 1. Scan HOCON resource files for Akka serializers & serialization-bindings
  const confFiles = walkFiles(resDir, ".conf");
  const serializers = new Map(); // alias -> fqcn
  const bindings = []; // { file, className, alias }

  for (const cf of confFiles) {
    const rel = path.relative(repoRoot, cf).replace(/\\/g, "/");
    const raw = fs.readFileSync(cf, "utf8");
    const cleaned = stripComments(raw);

    if (/allow-java-serialization\s*=\s*on\b/i.test(cleaned)) {
      errors.push(`[R-22:JAVA_SERIALIZATION_ENABLED] ${rel}: akka.actor.allow-java-serialization must never be 'on'`);
    }

    for (const kv of extractHoconBlock(cleaned, /\bserializers\s*\{/g)) {
      serializers.set(kv.key, kv.value);
    }
    for (const kv of extractHoconBlock(cleaned, /\bserialization-bindings\s*\{/g)) {
      bindings.push({ file: rel, className: kv.key, alias: kv.value });
    }
  }

  const FORBIDDEN_ALIASES = new Set(["java", "jackson-json", "jackson-cbor", "play-json", "json"]);
  const scalaFiles = walkFiles(srcDir, ".scala");
  const classToFile = new Map();
  const fileContents = new Map();

  for (const sf of scalaFiles) {
    const text = fs.readFileSync(sf, "utf8");
    fileContents.set(sf, text);
    const pkgMatch = /^\s*package\s+([A-Za-z0-9_.]+)/m.exec(text);
    const pkg = pkgMatch ? pkgMatch[1] : "";
    const declRe = /\b(?:final\s+|sealed\s+|abstract\s+)?(?:class|trait|object)\s+([A-Za-z0-9_]+)/g;
    let dm;
    while ((dm = declRe.exec(text)) !== null) {
      const fqcn = pkg ? `${pkg}.${dm[1]}` : dm[1];
      if (!classToFile.has(fqcn)) classToFile.set(fqcn, sf);
    }
  }

  // Verify every serialization binding is Protobuf-backed
  const boundClasses = new Set();
  for (const b of bindings) {
    boundClasses.add(b.className);
    if (FORBIDDEN_ALIASES.has(b.alias.toLowerCase()) || /jackson|json|java/i.test(b.alias)) {
      errors.push(
        `[R-22:NON_PROTOBUF_BINDING] ${b.file}: '${b.className}' bound to forbidden serializer '${b.alias}' (Event Journal MUST use Protobuf)`
      );
      continue;
    }
    const fqcn = serializers.get(b.alias);
    if (!fqcn) {
      errors.push(`[R-22:UNKNOWN_SERIALIZER_ALIAS] ${b.file}: '${b.className}' bound to undeclared serializer '${b.alias}'`);
      continue;
    }
    if (/jackson|JavaSerializer/i.test(fqcn)) {
      errors.push(`[R-22:NON_PROTOBUF_SERIALIZER] ${b.file}: serializer '${b.alias}' -> '${fqcn}' is not Protobuf`);
      continue;
    }
    const serFile = classToFile.get(fqcn);
    if (!serFile) {
      errors.push(`[R-22:SERIALIZER_SOURCE_MISSING] ${b.file}: serializer class '${fqcn}' not found under ${args.src}`);
      continue;
    }
    const serCode = fileContents.get(serFile);
    if (!/\bSerializerWithStringManifest\b/.test(serCode)) {
      errors.push(
        `[R-22:SERIALIZER_NOT_STRING_MANIFEST] ${path.relative(repoRoot, serFile)}: '${fqcn}' must extend SerializerWithStringManifest`
      );
    }
    const usesProto =
      /\.proto\b|\bscalapb\b|\.toByteArray\b|\.parseFrom\b|ProtoConverters/.test(serCode);
    if (!usesProto) {
      errors.push(
        `[R-22:SERIALIZER_NOT_PROTOBUF] ${path.relative(repoRoot, serFile)}: '${fqcn}' does not delegate to Protobuf/scalapb messages`
      );
    }
  }

  // 2. Verify every EventSourcedBehavior[Cmd, Event, State] persisted Event is bound in serialization-bindings
  for (const sf of scalaFiles) {
    const rel = path.relative(repoRoot, sf).replace(/\\/g, "/");
    const code = fileContents.get(sf);
    const pkgMatch = /^\s*package\s+([A-Za-z0-9_.]+)/m.exec(code);
    const pkg = pkgMatch ? pkgMatch[1] : "";
    const esbRe = /EventSourcedBehavior(?:\.[A-Za-z0-9_]+)?\s*\[\s*([^,\]]+)\s*,\s*([^,\]]+)\s*,\s*([^\]]+)\s*\]/g;
    let m;
    while ((m = esbRe.exec(code)) !== null) {
      const rawEvt = m[2].trim();
      if (/^[A-Z]$/.test(rawEvt) || rawEvt === "_") continue; // generic type param
      const candidates = rawEvt.includes(".")
        ? [rawEvt, rawEvt.replace(/\.([A-Za-z0-9_]+)$/, "$$$1")]
        : [`${pkg}.${rawEvt}`, `${pkg}.${rawEvt.replace(/\./g, "$")}`];
      // Also check nested inside enclosing object (e.g. PersistentMonarch$Event)
      const objMatch = /\bobject\s+([A-Za-z0-9_]+)/.exec(code);
      if (objMatch && !rawEvt.includes(".")) {
        candidates.push(`${pkg}.${objMatch[1]}$${rawEvt}`);
      }
      const isBound = candidates.some((c) => boundClasses.has(c));
      if (!isBound) {
        errors.push(
          `[R-22:UNBOUND_JOURNAL_EVENT] ${rel}: EventSourcedBehavior persisted event '${rawEvt}' has no Protobuf binding in akka.actor.serialization-bindings`
        );
      }
    }
  }

  // 3. Single Event Source of Truth: collect write-side persisted Event case class names & ban mirror ADTs in readside/
  const writeSideEventNames = new Map(); // caseClassName -> file
  for (const sf of scalaFiles) {
    const rel = path.relative(repoRoot, sf).replace(/\\/g, "/");
    if (rel.includes("/readside/")) continue;
    const code = fileContents.get(sf);
    const caseClassRe =
      /\bfinal\s+case\s+class\s+([A-Za-z0-9_]+)\s*\([\s\S]*?\)\s*extends\s+[A-Za-z0-9_.]*Event\b/g;
    let m;
    while ((m = caseClassRe.exec(code)) !== null) {
      writeSideEventNames.set(m[1], rel);
    }
  }

  for (const sf of scalaFiles) {
    const rel = path.relative(repoRoot, sf).replace(/\\/g, "/");
    if (!rel.includes("/readside/")) continue;
    const lines = fileContents.get(sf).split(/\r?\n/);
    for (let i = 0; i < lines.length; i++) {
      const line = lines[i];
      if (/^\s*\/\//.test(line) || /^\s*\*/.test(line)) continue;
      if (/\b(?:sealed\s+trait|trait|class)\s+[A-Za-z0-9_]*(?:ProjectionEvent|ReadSideEvent)\b/.test(line)) {
        errors.push(
          `[R-22:DUPLICATE_PROJECTION_EVENT_MIRROR] ${rel}:${i + 1}: readside MUST NOT define mirror *ProjectionEvent/*ReadSideEvent ADT; consume write-side Protobuf Event ADTs directly`
        );
      }
      const dupMatch = /\bfinal\s+case\s+class\s+([A-Za-z0-9_]+)\s*\(/.exec(line);
      if (dupMatch && writeSideEventNames.has(dupMatch[1])) {
        errors.push(
          `[R-22:DUPLICATE_WRITE_EVENT_CASE_CLASS] ${rel}:${i + 1}: '${dupMatch[1]}' duplicates write-side journal event in ${writeSideEventNames.get(dupMatch[1])}; reuse canonical write-side Event ADT directly`
        );
      }
    }
  }

  if (errors.length > 0) {
    console.error(`FAIL [verify-journal-protobuf-gate]: ${errors.length} R-22 violation(s):`);
    for (const e of errors) console.error(`  - ${e}`);
    process.exit(1);
  }

  console.log(
    `PASS [verify-journal-protobuf-gate]: ${bindings.length} Protobuf serialization bindings verified across ${confFiles.length} conf files; 0 non-Protobuf journal bindings; ${writeSideEventNames.size} canonical write-side events with 0 readside mirror duplicates.`
  );
}

main();
