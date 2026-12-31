#!/usr/bin/env node
// Writes missing lessons with the Codex CLI, one lesson per run, several at once.
// node tools/codex-write.js <track> [track...] [--jobs 4]
// A lesson counts only when tools/check.js passes, whatever Codex reports.
const fs = require('fs'), path = require('path'), { spawn } = require('child_process');
const { check, plan, root } = require('./check.js');
const args = process.argv.slice(2), at = args.indexOf('--jobs'), jobs = at < 0 ? 4 : +args.splice(at, 2)[1];
const logs = path.join(root, '.codex'); fs.mkdirSync(logs, { recursive: true });
const errors = (t, l) => { const f = path.join(root, 'content', t.id, `${l.slug}.md`); return fs.existsSync(f) ? check(t, l, fs.readFileSync(f, 'utf8')) : ['not written']; };
const queue = plan.filter((t) => args.includes(t.id)).flatMap((t) => t.lessons.map((l) => ({ t, l, tries: 0 }))).filter(({ t, l }) => errors(t, l).length);

function prompt({ t, l }) {
  const file = `content/${t.id}/${l.slug}.md`, e = errors(t, l);
  const kind = t.id !== '14-projects-interview' ? '' : /project/.test(l.slug)
    ? 'This is a real build: give complete runnable code split into steps. If it can run with the Python standard library, run it in a temporary folder and paste the real output. If it needs Spark, Kafka or a cloud account, label outputs "Example output".'
    : 'Include at least 12 worked questions with model answers, from easy to hard, and say what an interviewer listens for.';
  return `Read AUTHORING.md and tools/plan.js. Write exactly one lesson, in full, now: ${file} (track "${t.title}", title "${l.title}", level ${l.level}). ${e[0] === 'not written' ? 'The file does not exist yet.' : `The file exists but the checker reports: ${e.join('; ')}. Repair it.`}
You are an experienced data engineer teaching a beginner to professional level. Check names, limits, syntax and retired or renamed services against current official documentation with web search. ${kind}
Write only that file. Do not run git or edit anything in tools/ or site/. Other people are writing other files at the same time. The task is finished only when \`node tools/check.js ${t.id}\` prints OK for ${l.slug}; other lessons in that list are not yours. Do not stop to report progress before that. Finish with one line naming anything you could not verify.`;
}
function run(job) {
  return new Promise((done) => {
    const name = `${job.t.id}__${job.l.slug}`, out = fs.openSync(path.join(logs, `${name}.log`), 'a');
    const p = spawn('codex', ['exec', '-s', 'workspace-write', '-c', 'web_search="live"', '-c', 'model_reasoning_effort="high"', '-o', path.join(logs, `${name}.txt`), '-'], { cwd: root, stdio: ['pipe', out, out] });
    const timer = setTimeout(() => p.kill(), 25 * 60e3);
    p.on('error', (e) => { clearTimeout(timer); fs.closeSync(out); done(e.message); });
    p.on('close', (c) => { clearTimeout(timer); fs.closeSync(out); done(c ? `exit ${c}` : ''); });
    p.stdin.end(prompt(job));
  });
}
async function worker() {
  for (let job; (job = queue.shift());) {
    const err = await run(job), e = errors(job.t, job.l), id = `${job.t.id}/${job.l.slug}`;
    if (!e.length) console.log(`OK    ${id}`);
    else if (++job.tries < 3) { console.log(`RETRY ${id}: ${err || e.join('; ')}`); queue.push(job); }
    else { console.log(`FAIL  ${id}: ${err || e.join('; ')}`); process.exitCode = 1; }
  }
}
console.log(`${queue.length} lessons to write, ${jobs} at a time`);
Promise.all(Array.from({ length: jobs }, worker));
