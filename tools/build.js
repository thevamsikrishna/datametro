#!/usr/bin/env node
// Turns content/*.md into site/data/*.js. No packages. Lessons that fail the checker are left out unless --all.
const fs = require('fs'), path = require('path');
const { parse, check, plan, root } = require('./check.js');
const esc = (s) => String(s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');

function inline(s) {
  const keep = [];
  const hold = (h) => `\u0001${keep.push(h) - 1}\u0002`;
  s = s.replace(/(`+)(.+?)\1/g, (_, f, c) => hold(`<code>${esc(c.trim())}</code>`)).replace(/\\([\\`*_{}[\]()#+\-.!|<>~])/g, (_, c) => hold(esc(c)));
  s = esc(s).replace(/\[([^\]]+)\]\(([^)\s]+)\)/g, (_, t, u) => {
    if (!/^(https?:\/\/|#\/)/.test(u)) return t;
    return hold(`<a href="${u}"${u[0] === '#' ? '' : ' target="_blank" rel="noopener"'}>`) + t + hold('</a>');
  }).replace(/\*\*(.+?)\*\*/g, '<strong>$1</strong>').replace(/(^|[\s(])\*([^*\s][^*]*?)\*(?=[\s).,;:!?]|$)/g, '$1<em>$2</em>');
  for (let i = 0; i < 3; i++) s = s.replace(/\u0001(\d+)\u0002/g, (_, n) => keep[n]);
  return s;
}

const KW = {
  sql: 'select from where join left right full inner outer cross on using group by order having limit offset as and or not in is null like between case when then else end union all distinct with recursive insert into values update set delete create table view index primary key foreign references unique default check drop alter add column merge matched over partition rows range preceding following current row unbounded exists cast begin commit rollback desc asc explain replace temporary if grant revoke to qualify copy external location stored partitioned',
  python: 'def class return if elif else for while in not and or is None True False import from as with try except finally raise yield lambda pass break continue global nonlocal assert async await del self match',
  bash: 'if then else fi for in do done while case esac function export echo cd ls cat grep sudo exit return set local aws az gcloud bq docker git kubectl terraform dbt',
  js: 'const let var function return if else for while import from export class new await async true false null',
  java: 'public private static void class new return if else for while int long String boolean final import package true false null extends implements val def object trait case match override',
  yaml: 'true false null', json: 'true false null', hcl: 'resource variable provider module output data terraform true false null for_each count',
};
const ALIAS = { py: 'python', pyspark: 'python', sh: 'bash', shell: 'bash', console: 'bash', powershell: 'bash', yml: 'yaml', tf: 'hcl', terraform: 'hcl', scala: 'java', hiveql: 'sql', hql: 'sql', tsql: 'sql', plsql: 'sql', kql: 'sql', javascript: 'js', jsonc: 'json' };
function paint(code, lang) {
  lang = ALIAS[(lang || '').toLowerCase()] || (lang || '').toLowerCase();
  if (!KW[lang]) return esc(code);
  const words = new Set(KW[lang].split(' '));
  const cm = lang === 'sql' ? '--[^\\n]*|/\\*[\\s\\S]*?\\*/' : ['js', 'java'].includes(lang) ? '//[^\\n]*|/\\*[\\s\\S]*?\\*/' : lang === 'json' ? '(?!)' : '(?<![\\w$&])#[^\\n]*';
  const re = new RegExp(`(${cm})|("""[\\s\\S]*?"""|'''[\\s\\S]*?'''|"(?:\\\\.|[^"\\\\\\n])*"|'(?:\\\\.|[^'\\\\\\n])*')|\\b(\\d+(?:\\.\\d+)?)\\b|([A-Za-z_][\\w]*)`, 'g');
  let out = '', at = 0, m;
  while ((m = re.exec(code))) {
    out += esc(code.slice(at, m.index)); at = re.lastIndex;
    const cls = m[1] ? 'c' : m[2] ? 's' : m[3] ? 'n' : words.has(lang === 'sql' ? m[4].toLowerCase() : m[4]) ? 'k' : '';
    out += cls ? `<i class="${cls}">${esc(m[0])}</i>` : esc(m[0]);
  }
  return out + esc(code.slice(at));
}

const slug = (s) => s.toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-|-$/g, '');
const BLOCKS = ['flow', 'steps', 'quiz', 'cards', 'exercise', 'sim'];
const RICH = ['detail', 'text', 'why', 'q', 'a', 'task', 'hint'];
function fix(o) {
  if (Array.isArray(o)) return o.map(fix);
  if (!o || typeof o !== 'object') return o;
  return Object.fromEntries(Object.entries(o).map(([k, v]) => {
    if (typeof v === 'string' && RICH.includes(k)) return [k, v.split(/\n+/).map(inline).join('<br>')];
    if (typeof v === 'string' && (k === 'code' || k === 'solution')) return [k, paint(v, o.lang || (k === 'code' ? 'python' : ''))];
    if (k === 'options') return [k, v.map(inline)];
    return [k, fix(v)];
  }));
}
const LI = /^(\s*)([-*]|\d+\.)\s+(.*)$/;
function render(src) {
  const { prose, blocks } = parse(src), lines = prose.split('\n'), out = [], data = [], toc = [];
  const cells = (l) => l.trim().replace(/^\||\|$/g, '').split(/(?<!\\)\|(?=(?:[^`]*`[^`]*`)*[^`]*$)/).map((c) => inline(c.trim()));
  let i = 0;
  const list = (indent) => {
    const first = lines[i].match(LI), ord = /\d/.test(first[2]), start = parseInt(first[2], 10);
    let h = ord ? `<ol${start > 1 ? ` start="${start}"` : ''}>` : '<ul>';
    while (i < lines.length) {
      const m = lines[i].match(LI);
      if (!m) {
        const n = !lines[i].trim() && (lines[i + 1] || '').match(LI);
        if (n && /\d/.test(n[2]) === ord) { i++; continue; }
        break;
      }
      if (m[1].length < indent) break;
      let text = m[3]; i++;
      while (i < lines.length && /^\s+\S/.test(lines[i]) && !LI.test(lines[i])) text += ` ${lines[i++].trim()}`;
      const sub = i < lines.length ? lines[i].match(LI) : null;
      h += `<li>${inline(text)}${sub && sub[1].length > m[1].length ? list(sub[1].length) : ''}</li>`;
    }
    return h + (ord ? '</ol>' : '</ul>');
  };
  while (i < lines.length) {
    const l = lines[i], b = l.match(/^@@(\d+)@@$/);
    if (!l.trim()) { i++; continue; }
    if (b) {
      const { lang, text } = blocks[b[1]], body = text.replace(/\n$/, '');
      if (BLOCKS.includes(lang)) out.push(`<div data-w="${lang}" data-i="${data.push(fix(JSON.parse(text))) - 1}"></div>`);
      else if (lang === 'output') out.push(`<details class="out"><summary>Predict the output, then reveal it</summary><pre>${esc(body)}</pre></details>`);
      else out.push(`<figure class="code"><figcaption>${esc(lang || 'text')}<button data-copy>Copy</button></figcaption><pre>${paint(body, lang)}</pre></figure>`);
      i++; continue;
    }
    const h = l.match(/^(#{2,4})\s+(.*)$/);
    if (h) {
      const id = slug(h[2]), n = h[1].length;
      if (n === 2) toc.push([id, h[2].replace(/[`*]/g, '')]);
      out.push(`<h${n} id="${id}">${inline(h[2])}</h${n}>`); i++; continue;
    }
    if (LI.test(l)) { out.push(list(l.match(/^\s*/)[0].length)); continue; }
    if (/^\s*\|/.test(l) && /^\s*\|?[\s:|-]+$/.test(lines[i + 1] || '')) {
      const hd = cells(l); let r = ''; i += 2;
      while (i < lines.length && /^\s*\|/.test(lines[i])) r += `<tr>${cells(lines[i++]).map((c) => `<td>${c}</td>`).join('')}</tr>`;
      out.push(`<div class="scroll"><table><thead><tr>${hd.map((c) => `<th>${c}</th>`).join('')}</tr></thead><tbody>${r}</tbody></table></div>`); continue;
    }
    if (/^>/.test(l)) {
      let t = ''; while (i < lines.length && /^>/.test(lines[i])) t += `${lines[i++].replace(/^>\s?/, '')} `;
      const k = (t.match(/^\*\*(Tip|Warning|Interview):?\*\*/) || [])[1];
      out.push(`<aside class="note ${k ? k.toLowerCase() : ''}">${inline(t.trim())}</aside>`); continue;
    }
    let p = l; i++;
    while (i < lines.length && lines[i].trim() && !/^(@@\d+@@|#{2,4}\s|>|\s*\||\s*([-*]|\d+\.)\s)/.test(lines[i])) p += ` ${lines[i++].trim()}`;
    out.push(`<p>${inline(p)}</p>`);
  }
  return { html: out.join('\n'), data, toc };
}

if (require.main === module) {
  const all = process.argv.includes('--all'), dir = path.join(root, 'site', 'data');
  const COMMON = ['The problem', 'In production', 'Common mistakes', 'Practice', 'Check yourself', 'Sources'];
  fs.mkdirSync(dir, { recursive: true });
  let n = 0, skipped = 0;
  const index = plan.map((t) => {
    const full = {};
    const lessons = t.lessons.map((l) => {
      const f = path.join(root, 'content', t.id, `${l.slug}.md`);
      if (!fs.existsSync(f)) return { ...l };
      const src = fs.readFileSync(f, 'utf8');
      if (check(t, l, src).length && !all) { skipped++; return { ...l }; }
      const { meta } = parse(src), r = render(src);
      full[l.slug] = r; n++;
      return { ...l, ready: 1, minutes: +meta.minutes, summary: meta.summary, find: r.toc.map((x) => x[1]).filter((x) => !COMMON.includes(x)).join(' | ') };
    });
    fs.writeFileSync(path.join(dir, `${t.id}.js`), `DEA.add(${JSON.stringify(t.id)},${JSON.stringify(full)});\n`);
    return { id: t.id, title: t.title, about: t.about, lessons };
  });
  fs.writeFileSync(path.join(dir, 'index.js'), `DEA.index=${JSON.stringify(index)};\n`);
  console.log(`Built ${n} lessons${skipped ? `, left out ${skipped} that do not pass the checker` : ''}.`);
}
module.exports = { render, inline, paint };
