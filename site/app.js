(() => {
const $ = (s, r = document) => r.querySelector(s), $$ = (s, r = document) => [...r.querySelectorAll(s)], main = $('#main'), IX = DEA.index;
const esc = (s) => String(s).replace(/[&<>"]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
const store = {
  get(k, d) { try { return JSON.parse(localStorage.getItem('dea-' + k)) ?? d; } catch { return d; } },
  set(k, v) { try { localStorage.setItem('dea-' + k, JSON.stringify(v)); } catch { /* private window */ } },
};
const COL = ['#5f6b2d', '#0b6fc2', '#c98a00', '#7a4cc2', '#d9480f', '#0b8a8f', '#b0307a', '#e08700', '#1f6fd1', '#2b8a3e', '#7b5e4b', '#c92a2a', '#50607a', '#0a7d53'];
const CLOUD = { aws: '08-aws', azure: '09-azure', gcp: '10-gcp', onprem: '11-on-prem' };
const DAY = 864e5;
let done = store.get('done', {}), deck = store.get('deck', {}), route = store.get('path', 'all');
const color = (id) => COL[IX.findIndex((t) => t.id === id)] || COL[0];
const all = () => IX.flatMap((t) => t.lessons.map((l) => ({ ...l, t, key: `${t.id}/${l.slug}` })));
const onRoute = (t) => route === 'all' || !Object.values(CLOUD).includes(t.id) || CLOUD[route] === t.id;
const load = (id) => DEA.tracks[id] ? Promise.resolve() : new Promise((ok, no) => {
  const s = document.createElement('script'); s.src = `site/data/${id}.js`; s.onload = ok; s.onerror = () => no(new Error(`site/data/${id}.js is missing`)); document.head.append(s);
});
const dueList = () => Object.entries(deck).filter(([, c]) => c.due <= Date.now());
const badge = () => { $('#due').textContent = dueList().length || ''; };

function home() {
  const mine = all().filter((l) => onRoute(l.t)), ready = mine.filter((l) => l.ready), n = mine.filter((l) => done[l.key]).length;
  const next = ready.find((l) => !done[l.key]), hours = Math.round(ready.filter((l) => !done[l.key]).reduce((s, l) => s + l.minutes, 0) / 60);
  const stop = (t, l) => { const k = `${t.id}/${l.slug}`; return `<a class="stop ${done[k] ? 'done' : ''} ${l.ready ? '' : 'soon'}" href="#/${k}" aria-label="${esc(l.title)}${done[k] ? ', finished' : ''}"><i></i><span>${esc(l.title)}</span></a>`; };
  main.innerHTML = `<section class="hero"><div><h1>Learn data engineering, one stop at a time</h1><p>Each line is a subject and each stop is a lesson with diagrams, practice and a quiz. Start at Foundations and ride through to system design and interviews.</p>${next ? `<a class="btn" href="#/${next.key}">${n ? 'Continue' : 'Start'}: ${esc(next.title)}</a>` : ''}</div>
  <div class="stat"><b>${n} of ${mine.length}</b><span>lessons finished</span><div class="bar"><i style="width:${mine.length ? n / mine.length * 100 : 0}%"></i></div><span>About ${hours} hours of reading and practice left on this route</span></div></section>
  <fieldset class="paths"><legend>Choose your route</legend>${[['all', 'Everything'], ['aws', 'AWS'], ['azure', 'Azure'], ['gcp', 'Google Cloud'], ['onprem', 'On-premises']].map(([k, v]) => `<button data-p="${k}" aria-pressed="${route === k}">${v}</button>`).join('')}</fieldset>
  <section class="map" aria-label="Course map">${IX.map((t) => `<div class="row ${onRoute(t) ? '' : 'off'}" style="--line:${color(t.id)}"><a href="#/${t.id}">${esc(t.title)}</a><div class="line">${t.lessons.map((l) => stop(t, l)).join('')}</div><small>${t.lessons.filter((l) => done[`${t.id}/${l.slug}`]).length}/${t.lessons.length}</small></div>`).join('')}</section>`;
  $$('[data-p]').forEach((b) => b.onclick = () => { route = b.dataset.p; store.set('path', route); home(); $(`[data-p=${route}]`).focus(); });
}

function track(t) {
  main.style.setProperty('--line', color(t.id));
  main.innerHTML = `<p class="crumb"><a href="#/">Map</a></p><h1>${esc(t.title)}</h1><p class="lead">${esc(t.about)}</p><ol class="stops">${t.lessons.map((l) => `<li><a class="${done[`${t.id}/${l.slug}`] ? 'done' : ''}" href="#/${t.id}/${l.slug}"><i></i><div><b>${esc(l.title)}</b><span>${esc(l.summary || 'Not written yet')}</span></div><em>${l.level}${l.minutes ? `, ${l.minutes} min` : ''}</em></a></li>`).join('')}</ol>`;
}

async function lesson(t, l) {
  const key = `${t.id}/${l.slug}`, flat = all().filter((x) => onRoute(x.t) || x.t.id === t.id), at = flat.findIndex((x) => x.key === key), prev = flat[at - 1], next = flat[at + 1], here = location.hash;
  try { await load(t.id); } catch (e) { main.innerHTML = `<h1>This lesson could not load</h1><p>${esc(e.message)}. Run <code>node tools/build.js</code> in the project folder, then reload.</p>`; return; }
  if (location.hash !== here) return;
  main.style.setProperty('--line', color(t.id));
  const d = DEA.tracks[t.id][l.slug], crumb = `<p class="crumb"><i></i><a href="#/">Map</a> / <a href="#/${t.id}">${esc(t.title)}</a></p>`;
  if (!d) { main.innerHTML = `${crumb}<h1>${esc(l.title)}</h1><p>This lesson is not written yet.</p>`; return; }
  const label = () => done[key] ? 'Finished. Mark as unread' : 'Mark as finished';
  main.innerHTML = `<div class="lesson"><nav class="side" aria-label="On this page"><b>On this page</b>${d.toc.map(([i, n]) => `<a href="#${i}" data-to="${i}">${esc(n)}</a>`).join('')}</nav><article>${crumb}<h1>${esc(l.title)}</h1><p class="lead">${esc(l.summary)}</p><p class="meta">${l.level[0].toUpperCase() + l.level.slice(1)}, about ${l.minutes} minutes</p>${d.html}
  <div class="end">${prev ? `<a href="#/${prev.key}">Previous: ${esc(prev.title)}</a>` : '<span></span>'}<button class="btn ${done[key] ? 'alt' : ''}" id="fin">${label()}</button>${next ? `<a href="#/${next.key}">Next: ${esc(next.title)}</a>` : ''}</div></article></div>`;
  $$('[data-w]').forEach((el) => { el.className = `w w-${el.dataset.w}`; W[el.dataset.w](el, d.data[el.dataset.i], key); });
  $$('[data-copy]').forEach((b) => b.onclick = async () => {
    try { await navigator.clipboard.writeText($('pre', b.closest('figure')).textContent); b.textContent = 'Copied'; } catch { b.textContent = 'Select and copy'; }
    setTimeout(() => b.textContent = 'Copy', 1600);
  });
  $$('[data-to]').forEach((a) => a.onclick = (e) => { e.preventDefault(); document.getElementById(a.dataset.to).scrollIntoView(); });
  $('#fin').onclick = () => {
    if (done[key]) delete done[key];
    else {
      done[key] = Date.now();
      for (const x of d.data) if (Array.isArray(x) && x[0]?.a !== undefined) for (const c of x) deck[c.q] ??= { a: c.a, box: 0, due: Date.now() + DAY, from: key };
      store.set('deck', deck);
    }
    store.set('done', done); badge(); $('#fin').textContent = label(); $('#fin').classList.toggle('alt', !!done[key]);
  };
  const seen = new IntersectionObserver((es) => es.forEach((e) => { if (e.isIntersecting) $$('.side a').forEach((a) => a.classList.toggle('on', a.dataset.to === e.target.id)); }), { rootMargin: '-80px 0px -70% 0px' });
  $$('article h2').forEach((h) => seen.observe(h));
}

function review() {
  const list = dueList(), total = Object.keys(deck).length;
  if (!list.length) {
    main.innerHTML = `<h1>Nothing to review now</h1><p class="lead">${total ? `You have ${total} cards. The next one is due ${new Date(Math.min(...Object.values(deck).map((c) => c.due))).toLocaleDateString()}.` : 'Finish a lesson and its flash cards appear here the next day. Quiz questions you miss come here too.'}</p><a class="btn" href="#/">Back to the map</a>`;
    return;
  }
  const [q, c] = list[0]; let open = false;
  main.innerHTML = `<div style="max-width:680px;margin:auto"><h1>Review</h1><p class="lead">${list.length} due today</p><button class="card" style="min-height:240px"></button><div class="ctl" style="justify-content:center;visibility:hidden"><button class="btn alt" data-g="0">Again tomorrow</button><button class="btn" data-g="1">I knew it</button></div><p class="meta" style="text-align:center;margin-top:20px">From <a href="#/${c.from}">${esc(all().find((l) => l.key === c.from)?.title || 'a lesson')}</a></p></div>`;
  const card = $('.card'), draw = () => { card.innerHTML = open ? `<span><small>Answer</small>${c.a}</span>` : `<span><small>Question. Answer in your head, then click</small>${q}</span>`; };
  draw(); card.onclick = () => { open = true; draw(); $('.ctl').style.visibility = 'visible'; };
  $$('[data-g]').forEach((b) => b.onclick = () => {
    const box = +b.dataset.g ? Math.min(5, c.box + 1) : 0;
    deck[q] = { ...c, box, due: Date.now() + [1, 3, 7, 16, 35, 90][box] * DAY }; store.set('deck', deck); badge(); review(); $('.card')?.focus();
  });
}

const W = {
  flow(el, d) {
    const CW = 162, CH = 104, BW = 126, BH = 54, w = (Math.max(...d.nodes.map((n) => n.col)) + 1) * CW, h = (Math.max(...d.nodes.map((n) => n.row)) + 1) * CH + 34, id = 'm' + Math.random().toString(36).slice(2, 8);
    const P = Object.fromEntries(d.nodes.map((n) => [n.id, { x: n.col * CW + CW / 2, y: n.row * CH + CH / 2 + 17, n }]));
    const edge = ([a, b, t]) => {
      const A = P[a], B = P[b], dc = B.n.col - A.n.col, dr = B.n.row - A.n.row, r = { a, b, t };
      const over = dr === 0 && Math.abs(dc) > 1 && d.nodes.some((n) => n.row === A.n.row && n.col > Math.min(A.n.col, B.n.col) && n.col < Math.max(A.n.col, B.n.col));
      if (dc === 0 && Math.abs(dr) > 1) { const o = A.x + BW / 2 + 22; return { ...r, p: `M${A.x + BW / 2} ${A.y}C${o} ${A.y} ${o} ${B.y} ${B.x + BW / 2 + 5} ${B.y}`, x: o - 10, y: (A.y + B.y) / 2 + 4 }; }
      if (dc === 0) { const s = Math.sign(dr); return { ...r, p: `M${A.x} ${A.y + s * BH / 2}L${B.x} ${B.y - s * (BH / 2 + 5)}`, x: A.x, y: (A.y + B.y) / 2 + 4 }; }
      if (over || (dr === 0 && dc < 0)) { const u = dc > 0 ? -1 : 1, o = A.y + u * (BH / 2 + 26); return { ...r, p: `M${A.x} ${A.y + u * BH / 2}C${A.x} ${o + u * 8} ${B.x} ${o + u * 8} ${B.x} ${B.y + u * (BH / 2 + 5)}`, x: (A.x + B.x) / 2, y: o + 3 }; }
      const s = Math.sign(dc), x1 = A.x + s * BW / 2, x2 = B.x - s * (BW / 2 + 5), m = (x1 + x2) / 2;
      return { ...r, p: `M${x1} ${A.y}C${m} ${A.y} ${m} ${B.y} ${x2} ${B.y}`, x: m, y: (A.y + B.y) / 2 - (dr === 0 ? 34 : -4) };
    };
    const wrap = (s) => { const o = ['']; for (const q of s.split(' ')) { const j = `${o.at(-1)} ${q}`.trim(); if (j.length > 16 && o.at(-1)) o.push(q); else o[o.length - 1] = j; } return o; };
    const lines = d.edges.map(edge);
    const node = (n) => { const { x, y } = P[n.id], t = wrap(n.label); return `<g class="n" tabindex="0" role="button" data-n="${esc(n.id)}" aria-label="${esc(n.label)}"><rect x="${x - BW / 2}" y="${y - BH / 2}" width="${BW}" height="${BH}" rx="8"/>${t.map((s, i) => `<text x="${x}" y="${y + 4.5 + (i - (t.length - 1) / 2) * 16}">${esc(s)}</text>`).join('')}</g>`; };
    el.innerHTML = `<h4>${esc(d.title)}</h4><p class="tip">Click a box to see what it does.</p><div class="flow"><svg viewBox="0 0 ${w} ${h}" width="${w}" height="${h}" role="group" aria-label="${esc(d.title)}"><defs><marker id="${id}" viewBox="0 0 8 8" refX="6" refY="4" markerWidth="9" markerHeight="9" markerUnits="userSpaceOnUse" orient="auto"><path d="M0 0L8 4L0 8z" style="fill:var(--dim);stroke:none"/></marker></defs>${lines.map((l) => `<path d="${l.p}" data-a="${esc(l.a)}" data-b="${esc(l.b)}" marker-end="url(#${id})"/>`).join('')}${d.nodes.map(node).join('')}${lines.map((l) => l.t ? `<text class="lb" x="${l.x}" y="${l.y}">${esc(l.t)}</text>` : '').join('')}</svg></div><div class="say" aria-live="polite"></div>`;
    const pick = (k) => {
      $$('.n', el).forEach((g) => g.classList.toggle('on', g.dataset.n === k));
      $$('path[data-a]', el).forEach((p) => p.classList.toggle('hot', p.dataset.a === k || p.dataset.b === k));
      $('.say', el).innerHTML = `<b>${esc(P[k].n.label)}</b>${P[k].n.detail}`;
    };
    $$('.n', el).forEach((g) => { g.onclick = () => pick(g.dataset.n); g.onkeydown = (e) => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); pick(g.dataset.n); } }; });
    pick(d.nodes[0].id);
  },
  steps(el, d) {
    let i = 0;
    el.innerHTML = `<h4>${esc(d.title)}</h4><div class="dots">${d.steps.map(() => '<i></i>').join('')}</div><div aria-live="polite" class="body" style="min-height:92px"></div><div class="ctl"><button data-b>Back</button><button class="main" data-f>Next step</button></div>`;
    const draw = () => {
      const s = d.steps[i]; $$('.dots i', el).forEach((x, k) => x.classList.toggle('on', k <= i));
      $('.body', el).innerHTML = `<b>${i + 1}. ${esc(s.title)}</b><p style="margin:4px 0 10px">${s.text}</p>${s.code ? `<div class="code"><pre>${s.code}</pre></div>` : ''}`;
      $('[data-b]', el).disabled = !i; $('[data-f]', el).textContent = i === d.steps.length - 1 ? 'Start again' : 'Next step';
    };
    $('[data-b]', el).onclick = () => { i--; draw(); }; $('[data-f]', el).onclick = () => { i = (i + 1) % d.steps.length; draw(); }; draw();
  },
  quiz(el, d, key) {
    let ok = 0, n = 0;
    el.innerHTML = `<h4>Quiz</h4>${d.map((q, i) => `<div class="q" data-q="${i}"><p>${i + 1}. ${q.q}</p>${q.options.map((o, k) => `<button data-k="${k}">${o}</button>`).join('')}<div class="why" aria-live="polite"></div></div>`).join('')}<div class="ctl"><b class="sum" aria-live="polite"></b><button data-r hidden>Try again</button></div>`;
    $$('.q', el).forEach((box) => {
      const q = d[box.dataset.q];
      $$('button', box).forEach((b) => b.onclick = () => {
        const right = +b.dataset.k === q.answer; n++;
        if (right) ok++;
        else { b.classList.add('wrong'); deck[q.q] = { a: `${q.options[q.answer]}<br><small>${q.why}</small>`, box: 0, due: Date.now() + DAY, from: key }; store.set('deck', deck); }
        $$('button', box).forEach((x) => { x.disabled = true; if (+x.dataset.k === q.answer) x.classList.add('right'); });
        $('.why', box).innerHTML = `<b>${right ? 'Right.' : 'Not quite.'}</b> ${q.why}`;
        if (n === d.length) { $('.sum', el).textContent = `${ok} of ${d.length} right`; $('[data-r]', el).hidden = false; }
      });
    });
    $('[data-r]', el).onclick = () => { W.quiz(el, d, key); el.scrollIntoView(); };
  },
  cards(el, d) {
    let i = 0, open = false;
    el.innerHTML = '<h4>Flash cards</h4><button class="card"></button><div class="ctl"><button data-b>Previous</button><button data-f>Next card</button><span class="tip"></span></div>';
    const draw = () => { $('.card', el).innerHTML = `<span><small>${open ? 'Answer' : 'Question. Click to turn'}</small>${open ? d[i].a : d[i].q}</span>`; $('.tip', el).textContent = `${i + 1} of ${d.length}`; };
    const move = (k) => () => { i = (i + d.length + k) % d.length; open = false; draw(); };
    $('.card', el).onclick = () => { open = !open; draw(); }; $('[data-b]', el).onclick = move(-1); $('[data-f]', el).onclick = move(1); draw();
  },
  exercise(el, d) {
    el.innerHTML = `<h4>Exercise</h4><p>${d.task}</p><div class="ctl"><button data-h>Show a hint</button><button data-s>Show the solution</button></div><div class="x"></div><div class="y"></div>`;
    const tog = (b, box, on, off, html) => { b.onclick = () => { const show = !box.innerHTML; box.innerHTML = show ? html : ''; b.textContent = show ? off : on; }; };
    tog($('[data-h]', el), $('.x', el), 'Show a hint', 'Hide the hint', `<div class="note" style="margin:14px 0 0">${d.hint}</div>`);
    tog($('[data-s]', el), $('.y', el), 'Show the solution', 'Hide the solution', d.lang && d.lang !== 'text' ? `<div class="code" style="margin:14px 0 0"><pre>${d.solution}</pre></div>` : `<div class="note" style="margin:14px 0 0;white-space:pre-wrap">${d.solution}</div>`);
  },
  sim(el, d) { SIMS[d.name](el); },
};

function go() {
  const [a, b] = decodeURIComponent(location.hash.replace(/^#\/?/, '')).split('/'), t = IX.find((x) => x.id === a), l = t && t.lessons.find((x) => x.slug === b);
  document.title = `${l ? l.title : t ? t.title : a === 'review' ? 'Review' : 'Map'} - DataMetro`; main.style.removeProperty('--line');
  if (l) lesson(t, l); else if (t) track(t); else if (a === 'review') review(); else home();
  scrollTo({ top: 0, behavior: 'instant' }); badge();
}
const dlg = $('#search'), inp = $('input', dlg);
inp.oninput = () => {
  const w = inp.value.toLowerCase().split(/\s+/).filter(Boolean);
  const hits = !w.length ? [] : all().map((l) => {
    const T = l.title.toLowerCase(), S = `${T} ${l.t.title} ${l.summary || ''} ${l.find || ''}`.toLowerCase();
    return w.every((x) => S.includes(x)) ? [w.filter((x) => T.includes(x)).length, l] : null;
  }).filter(Boolean).sort((x, y) => y[0] - x[0]).slice(0, 14);
  $('ul', dlg).innerHTML = hits.map(([, l]) => `<li><a href="#/${l.key}">${esc(l.title)}<small>${esc(l.t.title)}${l.summary ? `. ${esc(l.summary)}` : ''}</small></a></li>`).join('') || (w.length ? '<li><small style="padding:10px">No lesson matches. Try one word, such as "partition".</small></li>' : '');
};
inp.onkeydown = (e) => { if (e.key === 'Enter') { e.preventDefault(); $('ul a', dlg)?.click(); } };
$('#find').onclick = () => { dlg.showModal(); inp.select(); };
dlg.onclick = (e) => { if (e.target === dlg || e.target.closest('a')) dlg.close(); };
addEventListener('keydown', (e) => { if (e.key === '/' && !dlg.open && !/INPUT|TEXTAREA|SELECT/.test(e.target.tagName)) { e.preventDefault(); $('#find').click(); } });
$('#theme').onclick = () => {
  const r = document.documentElement, dark = r.dataset.theme ? r.dataset.theme === 'dark' : matchMedia('(prefers-color-scheme:dark)').matches;
  r.dataset.theme = dark ? 'light' : 'dark'; try { localStorage.setItem('dea-theme', r.dataset.theme); } catch { /* private window */ }
};
addEventListener('hashchange', go); go();
})();
