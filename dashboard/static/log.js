'use strict';
// The shared log page: one slot's Paxos messages, replayed step by step, and the three servers'
// copies of the log side by side. Everything comes from the servers' trace (`--trace-every`):
// every slot's records, and the Paxos messages of one slot in sixteen.

const $ = id => document.getElementById(id);
const COLOR = { 1: '#38d6ff', 2: '#a78bfa', 3: '#fbbf24' };
const X = { 1: 150, 2: 450, 3: 750 };
const ORDER = ['Prepare', 'Promise', 'Reject', 'Accept', 'Accepted', 'Chosen'];
const KIND = { Started: 'Started', Taken: 'Taken', Noop: 'Noop', ExpireLeases: 'ExpireLeases', MarkIneligible: 'MarkIneligible', MarkEligible: 'MarkEligible',
  FaultInject: 'FaultInject', SetConfig: 'SetConfig', Gc: 'Gc', OfferResource: 'OfferResource', Assign: 'Assign', Reassign: 'Reassign', Complete: 'Complete', CompleteClaimed: 'CompleteClaimed' };
const fmt = n => n == null ? '–' : Number(n).toLocaleString('en-US');
const kindsText = k => Object.entries(k || {}).map(([n, v]) => `${KIND[n] || n}${v > 1 ? ' ×' + v : ''}`).join(' · ') || '(empty)';
const esc = s => String(s).replace(/[&<>"]/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));

const S = { after: 0, data: null, copies: [new Map(), new Map(), new Map()], paxos: new Map(), shown: null, follow: true, replayAt: 0, lastRows: '' };

function ingest(events) {
  for (const e of events) {
    const name = typeof e.kind === 'string' ? e.kind : Object.keys(e.kind)[0], b = typeof e.kind === 'string' ? {} : e.kind[name];
    if (name === 'LogSlot') {
      const m = S.copies[e.node - 1], old = m.get(b.position) || {};
      for (const [k, v] of b.kinds || []) old[k] = (old[k] || 0) + v;
      m.set(b.position, old);
      if (m.size > 4000) m.delete(m.keys().next().value);
    } else if (name === 'Paxos') {
      let s = S.paxos.get(b.slot);
      if (!s) {
        s = []; S.paxos.set(b.slot, s);
        // Forget the oldest recorded slot, but never the one on screen.
        if (S.paxos.size > 600) { const old = [...S.paxos.keys()].filter(k => k !== S.shown).sort((x, y) => x - y)[0]; S.paxos.delete(old); }
      }
      s.push({ node: e.node, lt: e.lt, ...b });
    }
  }
}

// Pair each message's sending and its arrival: (from, to, phase, ballot).
function messages(slot) {
  const ev = S.paxos.get(slot) || [], out = new Map();
  for (const e of ev) {
    const from = e.out ? e.node : e.peer, to = e.out ? e.peer : e.node;
    const key = `${from}>${to}|${e.phase}|${e.round}.${e.by}`;
    const m = out.get(key) || { from, to, phase: e.phase, round: e.round, by: e.by, value: null };
    if (e.out) m.sent = e.lt; else m.got = e.lt;
    if (e.value) m.value = Object.fromEntries(e.value);
    out.set(key, m);
  }
  return [...out.values()].sort((a, b) => (a.sent ?? a.got) - (b.sent ?? b.got) || ORDER.indexOf(a.phase) - ORDER.indexOf(b.phase));
}
const complete = slot => { const ms = messages(slot); return ms.some(m => m.phase === 'Accept') && ms.some(m => m.phase === 'Chosen' || m.phase === 'Accepted'); };
const sampled = () => [...S.paxos.keys()].filter(complete).sort((a, b) => a - b);

function pick(delta) {
  const list = sampled();
  if (!list.length) return;
  // Following: move to the newest slot only once the current one has been shown in full.
  if (delta == null) {
    const newest = list[list.length - 1];
    if (newest !== S.shown && (S.shown == null || !complete(S.shown) || performance.now() - S.replayAt > 11000)) { S.shown = newest; S.replayAt = performance.now(); }
    return;
  }
  const i = Math.max(0, Math.min(list.length - 1, (S.shown == null ? list.length - 1 : list.indexOf(S.shown)) + delta));
  S.shown = list[i]; S.follow = false; $('b-follow').classList.remove('on'); S.replayAt = performance.now();
}

// ---------- the sequence diagram ----------
function drawSeq() {
  const svg = $('seq');
  const ms = S.shown == null ? [] : messages(S.shown);
  const steps = [];
  for (const m of ms) {
    // Messages of one phase and ballot go out together: one row of the diagram.
    const last = steps[steps.length - 1];
    if (last && last.phase === m.phase && last.round === m.round && last.by === m.by) last.ms.push(m); else steps.push({ phase: m.phase, round: m.round, by: m.by, ms: [m] });
  }
  const elapsed = (performance.now() - S.replayAt) / 1000, per = 1.3, shown = Math.min(steps.length, Math.floor(elapsed / per) + 1);
  const rowH = Math.min(62, 380 / Math.max(steps.length, 1));
  let h = `<defs>${[1, 2, 3].map(n => `<marker id="a${n}" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto"><path d="M0,0 L10,5 L0,10 z" fill="${COLOR[n]}"/></marker>`).join('')}</defs>`;
  for (const n of [1, 2, 3]) {
    h += `<rect x="${X[n] - 50}" y="6" width="100" height="34" rx="10" fill="${COLOR[n]}22" stroke="${COLOR[n]}"/><text x="${X[n]}" y="28" text-anchor="middle" fill="${COLOR[n]}" font-size="15" font-weight="700">S${n}</text>`;
    h += `<line x1="${X[n]}" y1="40" x2="${X[n]}" y2="462" stroke="${COLOR[n]}55" stroke-dasharray="4 6"/>`;
  }
  steps.slice(0, shown).forEach((st, i) => {
    const y = 66 + i * rowH, grow = i === shown - 1 ? Math.min(1, (elapsed - i * per) / (per * .7)) : 1;
    const label = `${st.phase}  ballot ${st.round}.${st.by}`;
    h += `<text x="12" y="${y + 4}" fill="#8b98b8" font-size="11">${i + 1}</text>`;
    st.ms.forEach((m, j) => {
      const x1 = X[m.from], x2 = X[m.to], yy = y + j * 7, xe = x1 + (x2 - x1) * grow;
      const lost = m.got == null, col = lost ? '#ff5d73' : COLOR[m.from];
      h += `<line x1="${x1}" y1="${yy}" x2="${xe}" y2="${yy}" stroke="${col}" stroke-width="2.4" ${lost ? 'stroke-dasharray="6 5"' : ''} marker-end="url(#a${m.from})"/>`;
      if (lost && grow === 1) h += `<text x="${x2}" y="${yy + 4}" text-anchor="middle" fill="#ff5d73" font-size="13">✗</text>`;
    });
    const mid = (Math.min(...st.ms.map(m => Math.min(X[m.from], X[m.to]))) + Math.max(...st.ms.map(m => Math.max(X[m.from], X[m.to])))) / 2;
    h += `<text x="${mid}" y="${y - 7}" text-anchor="middle" fill="#e8eefc" font-size="12.5">${label}${st.ms.some(m => m.got == null) ? '  (not all arrived)' : ''}</text>`;
  });
  svg.innerHTML = h;
  const cur = steps[shown - 1]?.phase;
  document.querySelectorAll('.phase').forEach(p => p.classList.toggle('on', p.dataset.p === cur || (cur === 'Reject' && p.dataset.p === 'Promise')));
  const val = ms.find(m => m.phase === 'Accept' && m.value)?.value || ms.find(m => m.value)?.value;
  const proposer = ms.find(m => m.phase === 'Prepare')?.from ?? ms.find(m => m.phase === 'Accept')?.from;
  const ballots = new Set(ms.map(m => `${m.round}.${m.by}`));
  $('value').innerHTML = S.shown == null ? 'value of the slot: –' :
    `slot <b>${S.shown}</b> · proposed by <b style="color:${COLOR[proposer] || '#fff'}">S${proposer ?? '?'}</b> · value: <b>${esc(kindsText(val))}</b>${ballots.size > 1 ? ` · <span style="color:#fbbf24">${ballots.size} ballots: two servers proposed this slot at once, and the higher ballot won</span>` : ''}`;
  $('slot-sub').textContent = S.shown == null ? 'Waiting for a slot. One slot in sixteen is recorded; send a request or start a load to make new slots.'
    : `Slot ${S.shown}: ${steps.length} rows of messages. Each arrow is a real message, from the trace of the sender and the receiver.`;
}

// ---------- the three copies ----------
function drawCopies() {
  const d = S.data; if (!d) return;
  const applied = d.nodes.map(n => n?.applied ?? 0), common = Math.min(...applied), top = Math.max(...applied);
  const max = Math.max(top, 1);
  $('bars').innerHTML = [1, 2, 3].map(n => `<div class="bar"><b style="color:${COLOR[n]}">S${n}</b><div class="t"><i style="width:${100 * applied[n - 1] / max}%;background:${COLOR[n]}"></i><u style="width:${100 * common / max}%"></u></div><span>applied ${fmt(applied[n - 1])}</span></div>`).join('')
    + `<div class="muted" style="font-size:13px">The green part: slots 1 to <b style="color:#34e3a0">${fmt(common)}</b> are applied on all three servers. Beyond it, a server is a fraction of a second ahead.</div>`;
  const known = new Set(); for (const m of S.copies) for (const k of m.keys()) known.add(k);
  const slots = [...known].filter(s => s <= top).sort((a, b) => b - a).slice(0, 14);
  const html = slots.map(s => {
    const cells = [0, 1, 2].map(i => S.copies[i].get(s));
    const texts = cells.map((c, i) => c ? kindsText(c) : s <= applied[i] ? null : undefined);
    const have = texts.filter(t => typeof t === 'string');
    const same = have.length === 3 && have.every(t => t === have[0]);
    const cls = same ? 'same' : have.length === 3 ? 'diff' : '';
    const mark = same ? '<span style="color:#34e3a0">✓ same</span>' : have.length === 3 ? '<span style="color:#ff5d73">✗ differ</span>' : '<span class="muted">…</span>';
    return `<tr class="${cls} ${s === S.shown ? 'hot' : ''}"><td>${s}</td>${texts.map(t => t === undefined ? '<td class="wait">not yet</td>' : t === null ? '<td class="wait">applied before this page opened</td>' : `<td>${esc(t)}</td>`).join('')}<td>${mark}</td></tr>`;
  }).join('');
  if (html !== S.lastRows) { $('rows').innerHTML = html || '<tr><td colspan="5" class="muted">No slots yet: send a request or start a load.</td></tr>'; S.lastRows = html; }
  $('kpis').innerHTML = [1, 2, 3].map(n => { const x = d.nodes[n - 1]; return `<div class="kpi"><b style="color:${COLOR[n]}">${x ? (x.silent ? 'silent' : fmt(x.chosen_upto)) : '–'}</b><small>S${n}: every slot up to here is chosen</small></div>`; }).join('')
    + `<div class="kpi"><b>${fmt(d.nodes.reduce((a, x) => a + (x?.proposals || 0), 0))}</b><small>Paxos rounds started</small></div>`
    + `<div class="kpi"><b>${fmt(d.nodes.reduce((a, x) => a + (x?.slots_lost || 0), 0))}</b><small>lost to another proposer, retried</small></div>`;
  const c = d.check;
  if (c) { const el = $('check'); el.className = 'check ' + (c.status === 'identical' ? 'ok' : c.status === 'checking' ? '' : 'bad');
    el.textContent = c.status === 'checking' ? 'comparing…' : c.status === 'identical' ? `✓ identical: ${c.compared} servers at applied ${c.at?.join(', ')} hold the same state (hash ${c.hashes?.filter(Boolean)[0]})` : `${c.status}${c.error ? ': ' + c.error : ''}`; }
}

// ---------- polling ----------
function notice(t) { const n = $('notice'); n.textContent = t; n.hidden = false; clearTimeout(notice.t); notice.t = setTimeout(() => n.hidden = true, 5000); }
async function post(path, body = {}) {
  const r = await fetch(path, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) });
  const d = await r.json(); if (!r.ok || d.error) throw new Error(d.error || r.statusText); return d;
}
async function poll() {
  try {
    const d = await (await fetch(`/api/live?after=${S.after}`)).json();
    S.after = d.next; S.data = d; ingest(d.events || []);
    $('b-fire').hidden = !(d.tags && d.tags.length);
    if (S.follow) pick(null);
    drawCopies();
  } catch { notice('This page cannot reach its live server'); }
  setTimeout(poll, 600);
}
$('b-prev').onclick = () => pick(-1);
$('b-next').onclick = () => pick(1);
$('b-follow').onclick = () => { S.follow = !S.follow; $('b-follow').classList.toggle('on', S.follow); if (S.follow) pick(null); };
$('b-replay').onclick = () => { S.replayAt = performance.now(); };
$('b-check').onclick = () => post('/api/live/check').catch(e => notice(e.message));
$('b-fire').onclick = () => post('/api/live/fire', { category: 'LabIncident', severity: 4 }).then(r => notice(`Request ${r.request} answered by S${r.replied_by}; its records reach the log in a moment`)).catch(e => notice(e.message));
// ---------- the real records ----------
const R = { mode: 'records', node: 1 };
const pre = t => `<pre style="margin:6px 0 0;white-space:pre-wrap;word-break:break-all;background:rgba(0,0,0,.35);border-radius:12px;padding:10px 12px;max-height:420px;overflow:auto">${esc(t)}</pre>`;
async function readOne(node) {
  const r = await fetch(`/api/live/${R.mode === 'records' ? 'records' : 'file'}?node=${node}&n=${R.mode === 'records' ? +$('r-slot').value || 0 : 12}`);
  const d = await r.json(); if (!r.ok || d.error) throw new Error(d.error || r.statusText); return d;
}
async function readRecords() {
  const out = $('r-out'); out.innerHTML = '<span class="muted">reading…</span>';
  try {
    const nodes = R.node ? [R.node] : [1, 2, 3];
    const all = await Promise.all(nodes.map(readOne));
    if (R.mode === 'records') {
      const by = all.map(d => d.LogEntries);
      if (!R.node) {
        // The same slots from the three servers, side by side, compared text for text.
        const slots = [...new Set(by.flatMap(b => b.entries.map(e => e.slot)))].sort((a, b) => a - b);
        out.innerHTML = slots.map(s => {
          const cells = by.map(b => b.entries.find(e => e.slot === s));
          const same = cells.every(c => c && c.debug === cells[0].debug);
          return `<div style="margin:14px 0 4px"><b>slot ${s}</b> · ${same ? '<span style="color:#34e3a0">✓ identical on S1, S2 and S3</span>' : '<span class="muted">not held by all three in memory</span>'}</div>
            <div style="display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:10px">${cells.map((c, i) => `<div><b style="color:${COLOR[i + 1]}">S${i + 1}</b>${c ? pre(c.debug) : '<div class="muted">not in memory</div>'}</div>`).join('')}</div>`;
        }).join('') || '<span class="muted">no slots</span>';
      } else {
        const b = by[0];
        out.innerHTML = `<div class="muted">S${R.node}: chosen up to slot ${fmt(b.chosen_upto)}, applied ${fmt(b.applied)}. Each slot's value is a Vec&lt;Command&gt;:</div>`
          + b.entries.map(e => `<div style="margin:12px 0 0"><b>slot ${e.slot}</b> · ${e.commands} command${e.commands === 1 ? '' : 's'}</div>${pre(e.debug)}`).join('');
      }
    } else {
      out.innerHTML = all.map((d, i) => { const f = d.LogFile, n = nodes[i];
        return `<div style="margin:12px 0 4px"><b style="color:${COLOR[n]}">S${n}</b> <span class="muted">${esc(f.path)} · ${fmt(f.bytes)} bytes · ${fmt(f.records)} records. Each record on disk: [length u32][checksum u32][bincode Record]. The newest:</span></div>`
          + f.tail.slice().reverse().map(r => `<div style="margin:10px 0 0"><b>${r.kind}</b>${r.slot != null ? ` · slot ${r.slot}` : ''} <span class="muted">at byte ${fmt(r.offset)} · length ${r.len} · checksum ${r.checksum.toString(16).padStart(8, '0')}</span></div>
            <div style="color:#b7f5dc;word-break:break-all">${r.head_hex}${r.len + 8 > 72 ? ' …' : ''}</div>${pre(r.debug)}`).join(''); }).join('');
    }
  } catch (err) { out.innerHTML = `<span style="color:#ff5d73">${esc(err.message)}</span>`; }
}
$('r-mem').onclick = () => { R.mode = 'records'; $('r-mem').classList.add('on'); $('r-file').classList.remove('on'); readRecords(); };
$('r-file').onclick = () => { R.mode = 'file'; $('r-file').classList.add('on'); $('r-mem').classList.remove('on'); readRecords(); };
document.querySelectorAll('[data-n]').forEach(b => b.onclick = () => { R.node = +b.dataset.n; document.querySelectorAll('[data-n]').forEach(x => x.classList.toggle('on', x === b)); readRecords(); });
$('r-load').onclick = readRecords;
(function frame() { drawSeq(); setTimeout(() => requestAnimationFrame(frame), 50); })();
poll();
