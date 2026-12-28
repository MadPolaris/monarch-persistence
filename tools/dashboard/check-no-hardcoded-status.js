// Deterministic guard: dashboard status/wave/slice must derive from /api slices
// statuses (done/blocked/pending/in_progress), never from hard-coded literals.
// Scans logic only: <script> blocks of dashboard-live.html + all of server.js.
// Stitch gold-template sample markup outside <script> is counted and reported
// as WARN (it is replaced at runtime), but any literal in logic FAILS.
// Usage: node check-no-hardcoded-status.js [dir]   exit 1 on violation.
const fs = require('fs'), path = require('path');
const PATTERNS = [
  { re: /wave_\d/, why: 'hard-coded wave literal' },
  { re: /\bW\d[a-z]\d(?:-\d+)?\b/, why: 'hard-coded slice/wave id literal' },
  { re: /lastEvent:\s*ts\s*\d/, why: 'static fake lastEvent sample' },
];
function scan(name, text, lineOffset, out) {
  text.split('\n').forEach((line, i) => {
    for (const { re, why } of PATTERNS)
      if (re.test(line)) out.push(`${name}:${lineOffset + i + 1}: ${why}: ${line.trim().slice(0, 160)}`);
    // 全部完成 is allowed only in the generic allDone-derived branch.
    if (line.includes('全部完成') && !line.includes('allDone'))
      out.push(`${name}:${lineOffset + i + 1}: 全部完成 outside generic allDone logic: ${line.trim().slice(0, 160)}`);
  });
}
function check(dir) {
  const violations = [];
  const html = fs.readFileSync(path.join(dir, 'dashboard-live.html'), 'utf8');
  let m; const scriptRe = /<script>([\s\S]*?)<\/script>/g;
  while ((m = scriptRe.exec(html))) {
    const offset = html.slice(0, m.index).split('\n').length - 1;
    scan('dashboard-live.html<script>', m[1], offset, violations);
  }
  scan('server.js', fs.readFileSync(path.join(dir, 'server.js'), 'utf8'), 0, violations);
  return violations;
}
function templateSampleCount(dir) {
  const html = fs.readFileSync(path.join(dir, 'dashboard-live.html'), 'utf8')
    .replace(/<script>[\s\S]*?<\/script>/g, '');
  return (html.match(/wave_\d|\bW\d[a-z]\d(?:-\d+)?\b/g) || []).length;
}
if (require.main === module) {
  const dir = process.argv[2] || __dirname;
  const v = check(dir);
  console.log(`WARN template sample literals outside <script> (Stitch gold template, replaced at runtime): ${templateSampleCount(dir)}`);
  if (v.length) { console.error('HARDCODE GUARD FAIL\n' + v.join('\n')); process.exit(1); }
  console.log('hardcode guard: ok (logic derives wave/slice/status from slices)');
}
module.exports = { check, templateSampleCount };
