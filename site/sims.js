// Small simulators used inside lessons. Each one draws itself into `el`.
const SIMS = (() => {
  const $ = (s, r) => r.querySelector(s), $$ = (s, r) => [...r.querySelectorAll(s)];
  const HUE = ['#0b6fc2', '#c2410c', '#2b8a3e', '#7a4cc2'];
  const table = (cols, rows) => `<div class="scroll" style="margin:0"><table class="t"><tr>${cols.map((c) => `<th>${c}</th>`).join('')}</tr>${rows.map((r) => `<tr class="${r.cls || ''}">${(r.v || r).map((c) => `<td>${c === null ? 'NULL' : c}</td>`).join('')}</tr>`).join('')}</table></div>`;
  const chip = (t, c) => `<span class="chip" style="background:${c}">${t}</span>`;
  const tabs = (attr, keys, on) => `<div class="ctl" style="margin:0 0 14px">${keys.map((x) => `<button data-${attr}="${x}" class="${x === on ? 'main' : ''}">${x}</button>`).join('')}</div>`;
  return {
    joins(el) {
      const C = [[1, 'Asha'], [2, 'Ben'], [3, 'Chen']], O = [[101, 1, 250], [102, 1, 90], [103, 2, 40], [104, 9, 75]];
      const why = {
        INNER: 'Only rows with a match on both sides. Chen has no order, and order 104 has no known customer, so both disappear.',
        LEFT: 'Every customer stays. Chen has no order, so the order columns are NULL.',
        RIGHT: 'Every order stays. Order 104 points to customer 9, who does not exist, so the name is NULL.',
        FULL: 'Everything stays. Missing sides are NULL. Useful for comparing two systems.',
      };
      const draw = (k) => {
        const r = [];
        for (const c of C) { const m = O.filter((o) => o[1] === c[0]); m.forEach((o) => r.push([c[1], o[0], o[2]])); if (!m.length && (k === 'LEFT' || k === 'FULL')) r.push([c[1], null, null]); }
        if (k === 'RIGHT' || k === 'FULL') O.filter((o) => !C.some((c) => c[0] === o[1])).forEach((o) => r.push([null, o[0], o[2]]));
        el.innerHTML = `<h4>Try each join</h4><p class="tip">customers JOIN orders ON customers.id = orders.customer_id</p>${tabs('k', Object.keys(why), k)}<div class="duo"><div><b>customers</b>${table(['id', 'name'], C)}</div><div><b>orders</b>${table(['id', 'customer_id', 'amount'], O)}</div><div><b>result: ${r.length} rows</b>${table(['name', 'order', 'amount'], r)}</div></div><div class="say">${why[k]}</div>`;
        $$('[data-k]', el).forEach((b) => b.onclick = () => { draw(b.dataset.k); $(`[data-k=${b.dataset.k}]`, el).focus(); });
      };
      draw('INNER');
    },
    window(el) {
      const R = [['Asha', 1, 100], ['Asha', 2, 50], ['Asha', 3, 50], ['Ben', 1, 70], ['Ben', 2, 30], ['Ben', 3, 90]], sum = (p) => p.reduce((s, x) => s + x[2], 0);
      const F = {
        'running sum': ['SUM(amount) OVER (PARTITION BY name ORDER BY day)', (p, i) => sum(p.slice(0, i + 1)), (n, i) => n <= i],
        'previous day': ['LAG(amount) OVER (PARTITION BY name ORDER BY day)', (p, i) => i ? p[i - 1][2] : null, (n, i) => n === i - 1],
        'row number': ['ROW_NUMBER() OVER (PARTITION BY name ORDER BY day)', (p, i) => i + 1, (n, i) => n <= i],
        'share of total': ['ROUND(100.0 * amount / SUM(amount) OVER (PARTITION BY name))', (p, i) => Math.round(100 * p[i][2] / sum(p)), () => true],
      };
      let f = 'running sum', at = 2;
      const draw = () => {
        const [sql, fn, uses] = F[f], me = R[at], part = R.filter((r) => r[0] === me[0]), mi = part.indexOf(me), ans = fn(part, mi) ?? 'NULL';
        const rows = R.map((r) => { const p = R.filter((x) => x[0] === r[0]), i = p.indexOf(r), v = fn(p, i); return { v: [...r, r === me ? `<b>${v ?? 'NULL'}</b>` : v], cls: r[0] === me[0] && uses(i, mi) ? 'hit' : '' }; });
        el.innerHTML = `<h4>See which rows the window uses</h4><p class="tip">Choose a function, then click a row. Highlighted rows feed its result.</p>${tabs('f', Object.keys(F), f)}<p><code>${sql}</code></p>${table(['name', 'day', 'amount', 'result'], rows)}<div class="say">For ${me[0]} on day ${me[1]} the result is <strong>${ans}</strong>. Rows of the other person are never used: PARTITION BY starts again for each name.</div>`;
        $$('[data-f]', el).forEach((b) => b.onclick = () => { f = b.dataset.f; draw(); });
        $$('tr', el).slice(1).forEach((t, i) => { t.style.cursor = 'pointer'; t.tabIndex = 0; t.onclick = () => { at = i; draw(); }; t.onkeydown = (e) => { if (e.key === 'Enter') t.onclick(); }; });
      };
      draw();
    },
    scd2(el) {
      const moves = [['Pune', '2025-03-01', '2025-02-28'], ['Chennai', '2025-05-01', '2025-04-30'], ['Mumbai', '2025-07-01', '2025-06-30'], ['Delhi', '2025-09-01', '2025-08-31']];
      const T1 = 'Type 1: overwrite', T2 = 'Type 2: keep history'; let type = T2, n, rows;
      const reset = () => { n = 0; rows = [['1', 'C7', 'Hyderabad', '2025-01-01', '9999-12-31', 'Y']]; };
      const draw = () => {
        const two = type === T2;
        el.innerHTML = `<h4>Move a customer and watch the dimension</h4><p class="tip">Customer C7 moves to a new city. Compare what each type remembers.</p>${tabs('t', [T1, T2], type)}${table(two ? ['key', 'customer', 'city', 'valid_from', 'valid_to', 'current'] : ['key', 'customer', 'city'], rows.map((r) => ({ v: two ? r : r.slice(0, 3), cls: r[5] === 'Y' ? 'hit' : '' })))}<div class="ctl"><button class="main" data-m ${n >= moves.length ? 'disabled' : ''}>Customer moves city</button><button data-r>Reset</button></div><div class="say">${two ? 'The old row is closed and a new row opens with a new key. Old sales keep pointing to the old key, so past reports stay true.' : 'One row, always the latest city. Last year\'s sales now appear under the new city: history is lost.'}</div>`;
        $$('[data-t]', el).forEach((b) => b.onclick = () => { type = b.dataset.t; reset(); draw(); });
        $('[data-r]', el).onclick = () => { reset(); draw(); };
        $('[data-m]', el).onclick = () => {
          const [city, from, until] = moves[n++];
          if (!two) rows[0][2] = city; else { const last = rows.at(-1); last[4] = until; last[5] = 'N'; rows.push([String(n + 1), 'C7', city, from, '9999-12-31', 'Y']); }
          draw();
        };
      };
      reset(); draw();
    },
    shuffle(el) {
      let ran = false, skew = false, salt = false; const K = 'ABCD';
      const draw = () => {
        const keys = skew ? 'AAAABAACAAADAAAA' : 'ABCDBCADCDABDABC', before = [0, 1, 2, 3].map((p) => [...keys].slice(p * 4, p * 4 + 4)), after = [[], [], [], []]; let g = 0;
        before.flat().forEach((k) => after[salt && k === 'A' ? g++ % 4 : K.indexOf(k)].push(k));
        const show = ran ? after : before, max = Math.max(...show.map((x) => x.length));
        const say = !ran ? 'Rows with the same key are spread over partitions. No task can finish a group alone.'
          : `The stage ends when its slowest task ends. The biggest partition has ${max} of 16 rows. ${salt ? 'A was split over all partitions by adding a suffix, so a second small aggregation must join the pieces.' : skew ? 'One task does most of the work while the others wait: this is skew.' : 'The work is even.'}`;
        el.innerHTML = `<h4>Watch a shuffle</h4><p class="tip">groupBy(key): every row with the same key must reach the same partition.</p><div class="duo">${show.map((p, i) => `<div class="box"><b>${ran ? 'After' : 'Before'}: partition ${i}</b>${p.map((k) => chip(k, HUE[K.indexOf(k)])).join('') || 'empty'}<div style="margin-top:6px">${p.length} rows</div></div>`).join('')}</div><div class="ctl"><button class="main" data-s>${ran ? 'Back to before' : 'Run groupBy'}</button><label><input type="checkbox" data-k ${skew ? 'checked' : ''}> Skewed data (most rows are A)</label><label><input type="checkbox" data-l ${salt ? 'checked' : ''}> Salt key A</label></div><div class="say">${say}</div>`;
        $('[data-s]', el).onclick = () => { ran = !ran; draw(); };
        $('[data-k]', el).onchange = (e) => { skew = e.target.checked; draw(); };
        $('[data-l]', el).onchange = (e) => { salt = e.target.checked; draw(); };
      };
      draw();
    },
    kafka(el) {
      const K = ['asha', 'ben', 'chen', 'dev'], P = { asha: 0, ben: 1, chen: 2, dev: 0 }; let logs, off, cons, n, note;
      const reset = () => { logs = [[], [], []]; off = [0, 0, 0]; cons = 2; n = 0; note = 'Send messages. The key decides the partition, so one customer\'s events stay in order.'; };
      const draw = () => {
        el.innerHTML = `<h4>Topic "orders" with 3 partitions</h4><p class="tip">Pale messages have been read by the group.</p><div class="duo">${logs.map((l, p) => `<div class="box"><b>Partition ${p}</b>${l.map((m, i) => i < off[p] ? `<span class="chip pale">${i}:${m}</span>` : chip(`${i}:${m}`, HUE[K.indexOf(m)])).join('') || 'empty'}<div style="margin-top:6px">next offset ${off[p]}, lag ${l.length - off[p]}<br>read by consumer ${p % Math.min(cons, 3) + 1}</div></div>`).join('')}</div><div class="ctl"><button class="main" data-s>Send 4 messages</button><button data-p>Consumers read once</button><button data-m ${cons < 2 ? 'disabled' : ''}>Remove a consumer</button><button data-a ${cons > 4 ? 'disabled' : ''}>Add a consumer</button><button data-r>Reset</button></div><div class="say"><b>${cons} consumer${cons > 1 ? 's' : ''} in the group${cons > 3 ? `, ${cons - 3} idle` : ''}</b>${note}</div>`;
        const on = (k, fn) => { $(`[data-${k}]`, el).onclick = () => { fn(); draw(); }; };
        on('s', () => { for (let i = 0; i < 4; i++) { const k = K[n++ % 4]; logs[P[k]].push(k); } note = 'asha and dev both land in partition 0, so it fills faster than the others.'; });
        on('p', () => {
          const c = Math.min(cons, 3); let r = 0;
          for (let k = 0; k < c; k++) for (let p = k; p < 3; p += c) if (off[p] < logs[p].length) { off[p]++; r++; break; }
          note = r ? `${r} message${r > 1 ? 's' : ''} read, one for each busy consumer. More consumers empty the lag faster, up to one per partition.` : 'Nothing left to read. The messages stay in the log until retention removes them.';
        });
        on('a', () => { cons++; note = cons > 3 ? 'A partition has only one reader per group, so the extra consumer waits as a spare.' : 'Rebalance: partitions are shared out again.'; });
        on('m', () => { cons--; note = 'Rebalance: the remaining consumers continue from the saved offsets.'; });
        on('r', reset);
      };
      reset(); draw();
    },
    dag(el) {
      const T = { extract: [], clean: ['extract'], check: ['clean'], load: ['check'], alert: ['check'], report: ['load'] }, N = Object.keys(T);
      const C = { waiting: 'var(--rule)', success: 'var(--go)', failed: 'var(--no)', 'upstream failed': '#b7791f' }; let s, bad = true, note;
      const reset = () => { s = Object.fromEntries(N.map((k) => [k, 'waiting'])); note = 'Press "Next tick". The scheduler starts every task whose upstream tasks succeeded.'; };
      const draw = () => {
        el.innerHTML = `<h4>Run a pipeline</h4><p class="tip">extract, clean, check, then load and alert side by side, then report.</p><div class="duo">${N.map((k) => `<div class="box" style="border-color:${C[s[k]]};border-width:3px"><b>${k}</b>${s[k]}<br><small>${T[k].length ? `after ${T[k].join(', ')}` : 'starts first'}</small></div>`).join('')}</div><div class="ctl"><button class="main" data-t>Next tick</button><button data-c ${Object.values(s).includes('failed') ? '' : 'disabled'}>Fix and clear the failed task</button><button data-r>Reset</button><label><input type="checkbox" data-f ${bad ? 'checked' : ''}> Make "check" fail</label></div><div class="say">${note}</div>`;
        $('[data-t]', el).onclick = () => {
          const run = N.filter((k) => s[k] === 'waiting' && T[k].every((u) => s[u] === 'success')), dead = N.filter((k) => s[k] === 'waiting' && T[k].some((u) => /failed/.test(s[u])));
          run.forEach((k) => { s[k] = bad && k === 'check' ? 'failed' : 'success'; }); dead.forEach((k) => { s[k] = 'upstream failed'; });
          note = run.length ? `Ran: ${run.join(' and ')}.${run.includes('check') && bad ? ' The check failed, so bad data never reaches load.' : ''}` : dead.length ? `${dead.join(' and ')} cannot run because something before them failed.` : 'Nothing left to run.';
          draw();
        };
        $('[data-c]', el).onclick = () => { bad = false; N.forEach((k) => { if (/failed/.test(s[k])) s[k] = 'waiting'; }); note = 'Only the failed task and those after it run again. extract and clean are not repeated.'; draw(); };
        $('[data-r]', el).onclick = () => { reset(); draw(); };
        $('[data-f]', el).onchange = (e) => { bad = e.target.checked; };
      };
      reset(); draw();
    },
    partitions(el) {
      const D = [1, 2, 3, 4, 5, 6]; let by = true, day = 3;
      const draw = () => {
        el.innerHTML = `<h4>How much does the query read?</h4><p class="tip"><code>SELECT SUM(amount) FROM sales WHERE day = ${day}</code></p><div class="duo">${D.map((d) => { const hit = !by || d === day; return `<div class="box" style="${hit ? 'border-color:var(--ink);border-width:3px' : 'opacity:.45'}"><b>${by ? `day=${d}/` : `file ${d}`}</b>${by ? `only day ${d}` : 'days 1 to 6 mixed'}<br>100 GB<br>${hit ? 'read' : 'skipped'}</div>`; }).join('')}</div><div class="ctl"><label><input type="checkbox" data-b ${by ? 'checked' : ''}> Partition the table by day</label><label>Day <select data-d>${D.map((d) => `<option ${d === day ? 'selected' : ''}>${d}</option>`).join('')}</select></label></div><div class="say"><b>Reads ${by ? 100 : 600} GB of 600 GB</b>${by ? 'The folder name tells the engine which files can match, so the rest are never opened. It only helps when the filter uses the partition column.' : 'Any file may hold the day you want, so all of them are opened.'}</div>`;
        $('[data-b]', el).onchange = (e) => { by = e.target.checked; draw(); };
        $('[data-d]', el).onchange = (e) => { day = +e.target.value; draw(); };
      };
      draw();
    },
  };
})();
