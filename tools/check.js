#!/usr/bin/env node
// Checks lessons against AUTHORING.md. node tools/check.js [track]   Also exports parse() for the build.
const fs = require('fs'), path = require('path');
const plan = require('./plan.js');
const root = path.join(__dirname, '..');
const SIMS = ['joins', 'window', 'scd2', 'shuffle', 'kafka', 'dag', 'partitions'];

function parse(src) {
  src = src.replace(/^\ufeff/, '').replace(/\r\n/g, '\n');
  const m = src.match(/^---\n([\s\S]*?)\n---\n/);
  const meta = {};
  if (m) for (const l of m[1].split('\n')) { const i = l.indexOf(':'); if (i > 0) meta[l.slice(0, i).trim()] = l.slice(i + 1).trim().replace(/^"(.*)"$/, '$1'); }
  const body = m ? src.slice(m[0].length) : src;
  const blocks = [];
  const prose = body.replace(/^(`{3,})([\w-]*)[^\n]*\n([\s\S]*?)^\1[ \t]*$/gm, (_, f, lang, text) => { blocks.push({ lang, text }); return `\n@@${blocks.length - 1}@@\n`; });
  return { meta, body, blocks, prose, hasMeta: !!m };
}

function check(track, lesson, src) {
  const e = [], { meta, blocks, prose, hasMeta } = parse(src);
  const str = (x) => typeof x === 'string' && x.trim().length > 0;
  if (!hasMeta) return ['no front matter'];
  if (meta.title !== lesson.title) e.push(`title should be "${lesson.title}"`);
  if (meta.level !== lesson.level) e.push(`level should be ${lesson.level}`);
  if (!(+meta.minutes >= 5 && +meta.minutes <= 240)) e.push('minutes missing');
  if (!str(meta.summary)) e.push('summary missing');
  const heads = [...prose.matchAll(/^## (.+)$/gm)].map((x) => x[1].trim());
  let at = -1;
  for (const h of ['The problem', 'In production', 'Common mistakes', 'Practice', 'Check yourself', 'Sources']) { const i = heads.indexOf(h); if (i < 0) e.push(`missing "## ${h}"`); else if (i < at) e.push(`"## ${h}" is out of order`); else at = i; }
  if (/^# /m.test(prose)) e.push('no single # headings');
  if (/^\s*```/m.test(prose)) e.push('unclosed or indented code fence');
  if (/\ufffd|\u00e2\u20ac/.test(src)) e.push('broken characters: save the file as UTF-8');
  const plain = prose.replace(/`[^`\n]*`/g, '');
  if (/<\/?[a-z][a-z0-9]*(\s[^>\n]*)?>/.test(plain)) e.push(`raw HTML: ${plain.match(/<\/?[a-z][a-z0-9]*(\s[^>\n]*)?>/)[0]}`);
  if (/!\[/.test(plain)) e.push('images are not supported');
  if (/\p{Extended_Pictographic}/u.test(prose.replace(/[©®™↔]/g, ''))) e.push('no emoji');
  const words = prose.replace(/@@\d+@@/g, '').split(/\s+/).length;
  if (words < 750 || words > 2000) e.push(`${words} words of prose, wanted 800 to 1600`);
  const n = {}, src2 = prose.split(/^## Sources$/m)[1] || '';
  if ((src2.match(/\]\(https:\/\//g) || []).length < 2) e.push('Sources needs at least 2 https links');
  for (const [, l] of prose.matchAll(/\]\(#\/([^)]+)\)/g)) { const [a, b] = l.split('/'); const k = plan.find((x) => x.id === a); if (!k || (b && !k.lessons.some((y) => y.slug === b))) e.push(`broken lesson link #/${l}`); }
  for (const { lang, text } of blocks) {
    n[lang] = (n[lang] || 0) + 1;
    if (!['flow', 'steps', 'quiz', 'cards', 'exercise', 'sim'].includes(lang)) continue;
    let d;
    try { d = JSON.parse(text); } catch (x) { e.push(`${lang}: invalid JSON (${x.message.slice(0, 90)})`); continue; }
    const bad = (m) => e.push(`${lang}: ${m}`);
    if (lang === 'flow') {
      if (!str(d.title) || !Array.isArray(d.nodes) || d.nodes.length < 2 || !Array.isArray(d.edges)) { bad('needs title, nodes, edges'); continue; }
      const ids = new Set(), cells = new Set();
      for (const x of d.nodes) {
        if (!str(x.id) || !str(x.label) || !str(x.detail)) bad(`node ${x.id} needs id, label, detail`);
        if (!(x.col >= 0 && x.col < 6 && x.row >= 0 && x.row < 4 && Number.isInteger(x.col) && Number.isInteger(x.row))) bad(`node ${x.id} has a bad col/row`);
        if (ids.has(x.id)) bad(`repeated id ${x.id}`); if (cells.has(`${x.col},${x.row}`)) bad(`two nodes at ${x.col},${x.row}`);
        if (str(x.label) && x.label.length > 26) bad(`label too long: ${x.label}`);
        ids.add(x.id); cells.add(`${x.col},${x.row}`);
      }
      for (const g of d.edges) if (!Array.isArray(g) || !ids.has(g[0]) || !ids.has(g[1])) bad(`edge ${JSON.stringify(g)} points to nothing`);
    }
    if (lang === 'steps' && (!str(d.title) || !Array.isArray(d.steps) || d.steps.length < 2 || d.steps.some((x) => !str(x.title) || !str(x.text)))) bad('needs title and 2+ steps with title and text');
    if (lang === 'quiz') {
      if (!Array.isArray(d) || d.length < 4 || d.length > 12) { bad('needs 4 to 8 questions'); continue; }
      d.forEach((x, i) => { if (!str(x.q) || !Array.isArray(x.options) || x.options.length < 2 || !x.options.every(str) || !(Number.isInteger(x.answer) && x.answer >= 0 && x.answer < x.options.length) || !str(x.why)) bad(`question ${i + 1} is incomplete`); });
      if (d.length > 3 && new Set(d.map((x) => x.answer)).size === 1) bad('the right answer is always in the same position');
    }
    if (lang === 'cards' && (!Array.isArray(d) || d.length < 5 || d.some((x) => !str(x.q) || !str(x.a)))) bad('needs 5+ cards with q and a');
    if (lang === 'exercise' && (!str(d.task) || !str(d.hint) || !str(d.solution))) bad('needs task, hint, solution');
    if (lang === 'sim' && !SIMS.includes(d.name)) bad(`unknown simulator ${d.name}`);
  }
  if (!n.flow && !n.steps) e.push('needs a flow or steps block');
  for (const b of ['quiz', 'cards', 'exercise']) if (!n[b]) e.push(`needs a ${b} block`);
  return e;
}
module.exports = { parse, check, plan, root };

if (require.main === module) {
  const only = process.argv[2];
  let bad = 0, seen = 0;
  for (const t of plan) {
    if (only && t.id !== only) continue;
    const dir = path.join(root, 'content', t.id);
    const extra = fs.existsSync(dir) ? fs.readdirSync(dir).filter((f) => !t.lessons.some((l) => `${l.slug}.md` === f)) : [];
    if (extra.length) { bad++; console.log(`${t.id}: files not in the plan: ${extra.join(', ')}`); }
    for (const l of t.lessons) {
      const f = path.join(dir, `${l.slug}.md`);
      const e = fs.existsSync(f) ? check(t, l, fs.readFileSync(f, 'utf8')) : ['not written'];
      seen++;
      if (e.length) bad++;
      console.log(`${e.length ? 'FIX' : 'OK '} ${t.id}/${l.slug}${e.length ? `: ${e.join('; ')}` : ''}`);
    }
  }
  if (!seen) { console.log(`unknown track ${only}`); bad++; }
  process.exitCode = bad ? 1 : 0;
}
