'use strict';
// RescueMesh wall: six screens in a row, one per machine. Every screen reads the same trace from the
// three servers and draws it DELAY ms behind real time, on its own clock, so the screens stay in step
// without their clocks agreeing. Each screen draws only its own 1600 x 900 slice of one long scene.

const W = 1600, H = 900, DELAY = 3000, POLL_MS = 500, FPS = 30;
const COLOR = { S1: '#38d6ff', S2: '#a78bfa', S3: '#fbbf24', PC4: '#34e3a0', PC5: '#34e3a0', PC6: '#34e3a0', bad: '#ff5d73' };
const CATEGORY_INDEX = { BlockedRoad: 0, PowerOutage: 1, LabIncident: 2, Flooding: 3, NetworkOutage: 4, Medical: 5, Technical: 6 };
const CATEGORIES = ['LabIncident', 'Flooding', 'PowerOutage', 'BlockedRoad', 'NetworkOutage', 'Medical', 'Technical'];
// Step lengths of one request in slow motion, in ms. Loads are drawn faster (FAST).
const STEP = { send: 2600, bid: 2200, decide: 1300, claim: 2400, plan: 2000, take: 2400, log: 2600 }, FAST = 0.3;
const SCENARIOS = [
  ['one', 'One request, step by step', 'Every internal step of one request'],
  ['busy', 'One server is busy', 'Its bid rises; the others win the work'],
  ['outage', 'A server fails for 20 s', 'No failed request; it catches up after'],
  ['agreed', 'The servers choose the victim', 'Agreed failure, no coordinator'],
  ['chaos', 'Lost and duplicated messages', '10% dropped, 10% doubled'],
  ['ramp', 'From 16 to 512 users', 'When answers pass the 1 s wait'],
];
const $ = (s, el = document) => el.querySelector(s);
const $$ = (s, el = document) => [...el.querySelectorAll(s)];
const esc = s => String(s).replace(/[&<>"]/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
const fmt = n => n == null ? '–' : Number(n).toLocaleString('en-US');
// Bids and their six measurements are fixed-point millionths: 1,000,000 means 1.0.
const unit = m => m == null ? '–' : (m / 1e6).toFixed(3);
const BUCKET = 50000; // bids are compared in steps of 0.05; within one step a per-request random number decides
// The winner rule, as the servers compute it: the lowest (cost / bucket, nonce, server number).
const names = rows => { const l = rows.map(r => 'S' + r.n); return l.length > 1 ? l.slice(0, -1).join(', ') + ' and ' + l[l.length - 1] : l[0]; };
function explain(dec) {
  if (!dec) return null;
  const b = dec.body, width = b.bucket || BUCKET, nonce = Object.fromEntries(b.nonces || []);
  const rows = b.bids.filter(([n]) => n !== b.exclude).map(([n, cost]) => ({ n, cost, bucket: Math.floor(cost / width), nonce: nonce[n] || null }));
  if (!rows.length) return null;
  const low = Math.min(...rows.map(r => r.bucket)), tied = rows.filter(r => r.bucket === low);
  const minNonce = tied.every(r => r.nonce) ? tied.map(r => r.nonce).sort()[0] : null;
  let reason = tied.length === 1 ? 'bucket' : tied.filter(r => r.nonce === minNonce).length === 1 ? 'nonce' : 'number';
  // Recompute the winner the same way; if it ever differs from the servers' choice, say so.
  const expected = [...rows].sort((x, y) => x.bucket - y.bucket || (x.nonce < y.nonce ? -1 : x.nonce > y.nonce ? 1 : 0) || x.n - y.n)[0].n;
  if (b.winner != null && expected !== b.winner) reason = 'mismatch';
  const range = k => `${(k * width / 1e6).toFixed(2)}–${((k + 1) * width / 1e6).toFixed(2)}`;
  return { rows, low, tied, reason, winner: b.winner, width, range, excluded: b.exclude };
}

const params = new URLSearchParams(location.search);
const S = {
  wall: null, view: null, me: null, skew: null, after: 0, data: null,
  requests: new Map(), order: [], ledger: [[], [], []], stories: [], started: new Set(), decided: new Set(),
  arrived: new Set(), loadSel: 64, system: [],
};

// ---------- time ----------
const live = () => Date.now() + (S.skew ?? 0);     // this computer's live.py clock
const play = () => live() - DELAY;                  // the moment being drawn

// ---------- bytes: the same encoding the middleware uses (bincode 1.3, fixed-width little-endian) ----------
function le(value, bytes) {
  let v = BigInt(value); const out = [];
  for (let i = 0; i < bytes; i++) { out.push(Number(v & 0xffn)); v >>= 8n; }
  return out;
}
function requestBytes(id, inc) {
  const [hex, seq] = id.split(':');
  // JSON numbers lose the low bits of a 64-bit ID; the reporter is the client itself whenever they agree that far.
  const client = BigInt('0x' + hex), reporter = Math.abs(Number(client) - inc.reporter) < 4096 ? client : BigInt(Math.round(inc.reporter));
  const payload = [...le(1, 4), ...le(0, 4), ...le(client, 8), ...le(seq, 8), ...le(0, 4), ...le(reporter, 8),
    ...le(CATEGORY_INDEX[inc.category] ?? 0, 4), ...le(inc.zone, 2), ...le(inc.severity, 1), ...le(inc.created_ms, 8), ...le(inc.ttl_ms, 8)];
  const len = payload.length;
  return [len >>> 24 & 255, len >>> 16 & 255, len >>> 8 & 255, len & 255, ...payload].map(b => b.toString(16).padStart(2, '0'));
}

// ---------- reading the trace ----------
function kindOf(k) { return typeof k === 'string' ? [k, {}] : [Object.keys(k)[0], Object.values(k)[0]]; }
function tagOf(id) { try { return Number(BigInt('0x' + id.split(':')[0]) >> 56n); } catch { return 0; } }
function isFired(id) { try { return (BigInt('0x' + id.split(':')[0]) & 0xffffffffffffffn) === 7n; } catch { return false; } }
function short(id) { const [hex, seq] = id.split(':'); return `${isFired(id) ? '7' : (BigInt('0x' + hex) & 0xffffn).toString(16)}:${seq}`; }

function ingest(events) {
  for (const e of events) {
    const [name, body] = kindOf(e.kind);
    if (name === 'LogSlot') {
      // A slot can be reported in parts (the server reports what it has so far); add them up.
      const l = S.ledger[e.node - 1], old = l.find(x => x.position === body.position);
      const kinds = Object.fromEntries(body.kinds || []);
      if (old) for (const [k, v] of Object.entries(kinds)) old.kinds[k] = (old.kinds[k] || 0) + v;
      else {
        // Keep enough slots to cover the 3 s the screen is behind, even at thousands of slots a second.
        l.push({ lt: e.lt, position: body.position, kinds }); l.sort((a, b) => a.position - b.position);
        while (l.length > 20000 || (l.length && l[0].lt < e.lt - 15000)) l.shift();
      }
      continue;
    }
    if (e.request === '0:0') {
      // Events about the servers, not one request: suspicions and servers heard again.
      if (name === 'Suspect' || name === 'Heard') { S.system.push({ lt: e.lt, node: e.node, name, ...body }); if (S.system.length > 200) S.system.shift(); }
      continue;
    }
    let r = S.requests.get(e.request);
    if (!r) {
      r = { id: e.request, tag: tagOf(e.request), fired: isFired(e.request), ev: [], t0: e.lt };
      S.requests.set(e.request, r); S.order.push(e.request);
      if (S.order.length > 4000) S.requests.delete(S.order.shift());
    }
    r.ev.push({ lt: e.lt, node: e.node, name, body });
    r.t0 = Math.min(r.t0, e.lt);
  }
}

// ---------- a request's story: what flies where, and when, derived only from the trace ----------
function facts(r) {
  const f = { shed: {}, reqIn: {}, retries: 0, bidOut: {}, bidIn: [], decided: {}, claims: [], planSent: null, take: {}, notTaken: [], proposed: null, applied: {}, startedAt: {}, incident: null };
  const evs = [...r.ev].sort((a, b) => a.lt - b.lt);
  // A request can be bid again (attempt 2, 3 ...) when its winner stops answering. Show the attempt
  // whose plan the client took, and remember who won the earlier ones.
  const taken = evs.find(e => e.name === 'TakeIn')?.body.attempt;
  const attempts = [...new Set(evs.filter(e => e.body && e.body.attempt != null && e.name !== 'TakeIn' && e.name !== 'NotTakenIn').map(e => e.body.attempt))].sort((a, b) => a - b);
  const final = taken ?? attempts[attempts.length - 1] ?? 1;
  f.attempt = final;
  f.history = attempts.filter(a => a < final).map(a => ({ attempt: a, winner: evs.find(e => e.name === 'Decided' && e.body.attempt === a)?.body.winner }));
  for (const e of evs) {
    const b = e.body;
    if (b && b.attempt != null && b.attempt !== final && !['TakeIn', 'NotTakenIn'].includes(e.name)) continue;
    if (e.name === 'Shed') f.shed[e.node] = e;
    else if (e.name === 'RequestIn') { if (b.retry) f.retries++; else if (!f.reqIn[e.node]) f.reqIn[e.node] = e; f.incident ??= b.incident; }
    else if (e.name === 'BidOut') f.bidOut[e.node] ??= e;
    else if (e.name === 'BidIn') f.bidIn.push(e);
    else if (e.name === 'Decided' && !b.late) f.decided[e.node] ??= e;
    else if (e.name === 'ClaimAnswer') f.claims.push(e);
    else if (e.name === 'PlanSent') f.planSent ??= e;
    else if (e.name === 'TakeIn') f.take[e.node] ??= e;
    else if (e.name === 'NotTakenIn') f.notTaken.push(e);
    else if (e.name === 'LogProposed') { if (b.what === 'Taken') f.proposed ??= e; }
    else if (e.name === 'LogApplied') { if (b.what === 'Taken') f.applied[e.node] ??= e; else if (b.what === 'Started') f.startedAt[e.node] ??= e; }
  }
  const winner = f.planSent ? f.planSent.node : Object.values(f.decided).map(d => d.body.winner).find(w => w);
  return { ...f, winner };
}

function build(r, base, slow) {
  const f = facts(r), k = slow ? 1 : FAST, client = `PC${r.tag || 4}`, flights = [], marks = [], says = [];
  const win = f.winner ? `S${f.winner}` : null;
  let c = base;
  const at = (name, ms) => { marks.push({ name, t: c }); const s = c; c += ms * k; return s; };
  const fly = (o) => flights.push({ ...o, id: r.id });
  const hex = f.incident ? requestBytes(r.id, f.incident) : null;

  let s = at('send', STEP.send);
  const order = [1, 2, 3].sort((a, b) => (f.reqIn[a]?.lt ?? 9e15) - (f.reqIn[b]?.lt ?? 9e15));
  order.forEach((n, i) => fly({ from: client, to: `S${n}`, bus: 'bottom', t0: s, t1: s + (STEP.send - 220 + i * 110) * k, kind: 'Request',
    label: `Request ${short(r.id)}`, bytes: hex ? hex.slice(0, 14).join(' ') + ' …' : 'Request', size: hex ? `${hex.length} B` : '', color: COLOR[client], lost: !f.reqIn[n],
    why: f.shed[n] ? 'dropped: catching up' : null }));
  says.push([s, 'Marshalling', `${client} encodes request ${short(r.id)} into ${hex ? hex.length : 63} bytes (bincode) and sends one copy to each of S1, S2 and S3`]);

  if (Object.keys(f.bidOut).length) {
    s = at('bid', STEP.bid);
    for (const [n, e] of Object.entries(f.bidOut))
      for (const m of [1, 2, 3].filter(m => m !== +n))
        fly({ from: `S${n}`, to: `S${m}`, bus: 'top', t0: s, t1: s + STEP.bid * .85 * k, kind: 'Bid', label: `Bid · cost ${e.body.cost}`, bytes: `Bid ${e.body.cost}`,
          size: '', color: COLOR[`S${n}`], lost: !f.bidIn.some(b => b.node === m && b.body.from === +n) });
    says.push([s, 'Bidding', 'Each server measures its own load (six numbers), turns them into one cost, and sends that bid to the other two']);
    s = at('decide', STEP.decide);
    const bids = Object.values(f.decided)[0]?.body.bids || Object.entries(f.bidOut).map(([n, e]) => [+n, e.body.cost]);
    const low = Math.min(...bids.map(b => b[1])), wc = bids.find(b => `S${b[0]}` === win)?.[1];
    const tie = wc != null && Math.floor(wc / BUCKET) === Math.floor(low / BUCKET) && bids.filter(b => Math.floor(b[1] / BUCKET) === Math.floor(low / BUCKET)).length > 1;
    const ex = explain(Object.values(f.decided)[0]);
    const bucketsText = ex ? ex.rows.map(r => `S${r.n} ${unit(r.cost)} (bucket ${ex.range(r.bucket)})`).join(', ') : bids.map(b => `S${b[0]} ${unit(b[1])}`).join(', ');
    const before = f.history.length ? `Attempt ${f.history.map(h => `${h.attempt} went to ${h.winner ? 'S' + h.winner : 'nobody'}`).join(', ')}, which stopped answering, so it was bid again without it. ` : '';
    says.push([s, 'Decision', before + (!win ? 'The servers compare the bids' : !ex ? `Every server holds the same bids: ${bucketsText}` :
      ex.reason === 'bucket' ? `${bucketsText}. ${win} is alone in the lowest bucket, so ${win} plans at once` :
      ex.reason === 'nonce' ? `${bucketsText}. ${names(ex.tied)} share the lowest bucket, so the nonce decides: ${win} has the lowest nonce (${ex.tied.find(r => 'S' + r.n === win)?.nonce.slice(0, 8)}…)` :
      `${bucketsText}. Same bucket and same nonce: the lower server number, ${win}, wins`)]);
  }
  const claim = f.claims.find(e => e.node === f.winner) || f.claims[0];
  if (claim && win) {
    const owner = `PC${Math.floor(claim.body.owner / 2 ** 56)}`, home = COLOR[owner] ? owner : client;
    s = at('claim', STEP.claim);
    fly({ from: win, to: home, bus: 'bottom', t0: s, t1: s + STEP.claim * .5 * k, kind: 'Claim', label: `Claim item ${claim.body.item}`, bytes: 'Claim', size: '', color: COLOR[win] });
    fly({ from: home, to: win, bus: 'bottom', t0: s + STEP.claim * .5 * k, t1: s + STEP.claim * k, kind: claim.body.granted ? 'Granted' : 'Refused',
      label: claim.body.granted ? 'Granted (lease)' : `Refused${claim.body.reason ? ': ' + claim.body.reason : ''}`, bytes: claim.body.granted ? 'Granted' : 'Refused', size: '', color: claim.body.granted ? COLOR.PC4 : COLOR.bad });
    says.push([s, 'Claim', `${win} asks the resource's owner on ${home} for item ${claim.body.item}: ${claim.body.granted ? 'granted, for a short lease' : 'refused, so it plans again'}`]);
  }
  if (f.planSent) {
    s = at('plan', STEP.plan);
    fly({ from: win, to: client, bus: 'bottom', t0: s, t1: s + STEP.plan * .9 * k, kind: 'Plan', label: `Plan for ${short(r.id)}`, bytes: 'Response · Plan', size: '', color: COLOR[win] });
    says.push([s, 'Reply', `${win} sends its plan straight to ${client}. The middleware takes the first plan that arrives`]);
  }
  if (Object.keys(f.take).length) {
    s = at('take', STEP.take);
    for (const n of [1, 2, 3]) {
      fly({ from: client, to: `S${n}`, bus: 'bottom', t0: s, t1: s + STEP.take * .55 * k, kind: 'Take', label: `Take ${win || ''}`, bytes: 'Take', size: '', color: COLOR[client], lost: !f.take[n] });
      if (f.take[n]) fly({ from: `S${n}`, to: client, bus: 'bottom', t0: s + STEP.take * .58 * k, t1: s + STEP.take * k, kind: 'TakeAck', label: 'TakeAck', bytes: 'TakeAck', size: '', color: COLOR[`S${n}`] });
    }
    for (const e of f.notTaken)
      fly({ from: client, to: `S${e.node}`, bus: 'bottom', t0: s + STEP.take * .3 * k, t1: s + STEP.take * .9 * k, kind: 'NotTaken', label: `NotTaken: S${e.body.worker}'s plan was taken`, bytes: 'NotTaken', size: '', color: COLOR.bad });
    says.push([s, 'Take', f.notTaken.length ? `A second plan arrived too: the middleware keeps the first and answers the other server with NotTaken` : 'The middleware tells all three servers which plan it took; each answers TakeAck. A later plan would get NotTaken']);
  }
  const pos = Object.values(f.applied)[0]?.body.position;
  if (f.proposed || pos != null) {
    const from = f.proposed ? `S${f.proposed.node}` : win;
    s = at('log', STEP.log);
    for (const n of [1, 2, 3].filter(n => `S${n}` !== from))
      fly({ from, to: `S${n}`, bus: 'top', t0: s, t1: s + STEP.log * .7 * k, kind: 'Accept', label: `Log slot ${pos ?? ''}`, bytes: 'Paxos accept', size: '', color: COLOR[from], lost: !f.applied[n] });
    const st = Object.values(f.startedAt)[0]?.body.position;
    says.push([s, 'Shared log', `${from} records "Taken ${short(r.id)}" in the background${st != null ? ` (it recorded "Started" at slot ${st} when planning began)` : ''}. Every server applies it at the same slot${pos != null ? ' ' + pos : ''}`]);
  }
  return { id: r.id, r, f, slow, client, win, base, end: c + 600, flights, marks, says, hex };
}

// Which requests are drawn. Only the trace decides, so every screen chooses the same ones.
function hash(s) { let h = 2166136261; for (const ch of s) h = Math.imul(h ^ ch.charCodeAt(0), 16777619); return h >>> 0; }
function choose() {
  const p = play();
  S.stories = S.stories.filter(st => st.end > p);
  for (const r of S.requests.values()) {
    if (r.fired && !S.started.has(r.id) && p >= r.t0 && p - r.t0 < 20000) {
      S.started.add(r.id);
      S.stories.push(build(r, r.t0, true));
    }
  }
  // One request of the load every two seconds, the same one on every screen.
  const bucket = Math.floor((p - 400) / 2000) - 1;
  if (bucket > 0 && !S.decided.has(bucket)) {
    S.decided.add(bucket);
    if (!S.stories.some(st => st.slow) && S.stories.length < 3) {
      const lo = bucket * 2000, hi = lo + 2000;
      let best = null;
      // A request that had to be bid again (its winner failed) is drawn first: it shows the failover.
      const score = r => (r.ev.some(e => e.name === 'BidOut' && e.body.attempt > 1) ? 0 : 2 ** 32) + hash(r.id);
      for (const r of S.requests.values())
        if (!r.fired && r.t0 >= lo && r.t0 < hi && r.ev.some(e => e.name === 'PlanSent') && (!best || score(r) < score(best))) best = r;
      if (best) S.stories.push(build(best, hi + 400, false));
    }
  }
}

// ---------- geometry ----------
const slot = name => S.wall.indexOf(name);
const port = (name, bus) => ({ x: slot(name) * W + 800, y: bus === 'top' ? 61 : 837, by: bus === 'top' ? 27 : 873 });
function pathPoint(fl, u) {
  const a = port(fl.from, fl.bus), b = port(fl.to, fl.bus);
  const pts = [[a.x, a.y], [a.x, a.by], [b.x, b.by], [b.x, b.y]];
  const seg = []; let total = 0;
  for (let i = 1; i < pts.length; i++) { const d = Math.abs(pts[i][0] - pts[i - 1][0]) + Math.abs(pts[i][1] - pts[i - 1][1]); seg.push(d); total += d; }
  let want = u * total;
  for (let i = 0; i < seg.length; i++) {
    if (want <= seg[i] || i === seg.length - 1) { const q = seg[i] ? want / seg[i] : 0; return [pts[i][0] + (pts[i + 1][0] - pts[i][0]) * q, pts[i][1] + (pts[i + 1][1] - pts[i][1]) * q]; }
    want -= seg[i];
  }
}

// ---------- drawing the flights ----------
const fx = $('#fx'), ctx = fx.getContext('2d');
let view = { s: 1, ox: 0, oy: 0, v0: 0 };
function layout() {
  // One screen: its own panel. All six on one computer: a 3 x 2 grid in wall order.
  const iw = innerWidth, ih = innerHeight, one = S.view.length === 1, cols = one ? 1 : 3, rows = one ? 1 : 2;
  const s = Math.min(iw / (cols * W), ih / (rows * H));
  view = { s, cols, ox: (iw - cols * W * s) / 2, oy: (ih - rows * H * s) / 2, v0: one ? slot(S.view[0]) : 0, one };
  const wall = $('#wall');
  wall.style.display = 'grid'; wall.style.gridTemplateColumns = `repeat(${cols}, ${W}px)`;
  wall.style.transform = `translate(${view.ox}px, ${view.oy}px) scale(${s})`;
  const dpr = devicePixelRatio || 1;
  fx.width = iw * dpr; fx.height = ih * dpr; ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
}
// A point of the long scene (screen index * W + x, y) on this display.
function map(gx, gy) {
  if (view.one) return [(gx - view.v0 * W) * view.s + view.ox, gy * view.s + view.oy];
  const i = Math.max(0, Math.min(5, Math.floor(gx / W))), lx = gx - i * W;
  return [((i % view.cols) * W + lx) * view.s + view.ox, (Math.floor(i / view.cols) * H + gy) * view.s + view.oy];
}
function rrect(x, y, w, h, r) { ctx.beginPath(); ctx.roundRect(x, y, w, h, r); }

function drawFlight(fl, p) {
  const span = fl.t1 - fl.t0, u = (p - fl.t0) / span;
  if (u < 0 || u > 1.15) return;
  const s = view.s, card = u < .2, enc = u >= .12 && u < .26, arrive = u > .84;
  const travel = Math.min(1, Math.max(0, (u - .22) / .62));
  let [gx, gy] = pathPoint(fl, travel);
  if (view.one && (gx < view.v0 * W - 300 || gx > (view.v0 + 1) * W + 300)) return;
  const [x, y] = map(gx, gy), dir = fl.bus === 'top' ? 1 : -1;
  ctx.save();
  ctx.globalAlpha = u > 1 ? Math.max(0, 1 - (u - 1) / .15) : 1;
  // the trail along the cable
  if (!card && !arrive) {
    const [tgx, tgy] = pathPoint(fl, Math.max(0, travel - .05)), [tx, ty] = map(tgx, tgy);
    if (Math.floor(tgx / W) === Math.floor(gx / W)) {
      const g = ctx.createLinearGradient(tx, ty, x, y); g.addColorStop(0, 'transparent'); g.addColorStop(1, fl.color);
      ctx.strokeStyle = g; ctx.lineWidth = 4 * s; ctx.beginPath(); ctx.moveTo(tx, ty); ctx.lineTo(x, y); ctx.stroke();
    }
  }
  const fs = 15 * s;
  ctx.font = `600 ${fs}px ui-monospace, Menlo, monospace`;
  if (card || arrive) {
    // a readable message card above or below the socket
    const text = arrive && fl.lost ? (fl.why || 'not delivered') : fl.label, sub = card ? (enc ? 'bincode.encode →' : 'object') : (fl.lost ? (fl.why ? 'the other servers have it' : '') : 'decode ← bincode');
    const w = Math.max(ctx.measureText(text).width, ctx.measureText(sub).width) + 30 * s, h = 52 * s;
    const cy = y + dir * 70 * s - h / 2;
    rrect(x - w / 2, cy, w, h, 12 * s);
    ctx.fillStyle = fl.lost && arrive ? 'rgba(255,93,115,.18)' : 'rgba(10,16,32,.92)'; ctx.fill();
    ctx.strokeStyle = fl.lost && arrive ? COLOR.bad : fl.color; ctx.lineWidth = 2 * s; ctx.stroke();
    ctx.fillStyle = fl.lost && arrive ? COLOR.bad : '#e8eefc'; ctx.textAlign = 'center'; ctx.fillText(text, x, cy + 22 * s);
    ctx.fillStyle = '#8b98b8'; ctx.font = `${12 * s}px ui-monospace, Menlo, monospace`; ctx.fillText(sub, x, cy + 40 * s);
    if (arrive && fl.lost) { ctx.strokeStyle = COLOR.bad; ctx.lineWidth = 4 * s; ctx.beginPath(); ctx.moveTo(x - 12 * s, y - 12 * s); ctx.lineTo(x + 12 * s, y + 12 * s); ctx.moveTo(x + 12 * s, y - 12 * s); ctx.lineTo(x - 12 * s, y + 12 * s); ctx.stroke(); }
  }
  if (!card && !arrive) {
    // the bytes on the wire
    const text = fl.bytes + (fl.size ? `  ·  ${fl.size}` : '');
    const w = ctx.measureText(text).width + 26 * s, h = 30 * s;
    ctx.shadowColor = fl.color; ctx.shadowBlur = 18 * s;
    rrect(x - w / 2, y - h / 2, w, h, h / 2); ctx.fillStyle = 'rgba(6,10,20,.95)'; ctx.fill();
    ctx.shadowBlur = 0; ctx.strokeStyle = fl.color; ctx.lineWidth = 2 * s; ctx.stroke();
    ctx.fillStyle = fl.color; ctx.textAlign = 'center'; ctx.textBaseline = 'middle'; ctx.fillText(text, x, y + 1 * s);
  }
  ctx.restore();
  if (u > .84 && !S.arrived.has(fl)) { S.arrived.add(fl); if (!fl.lost) flash(fl.to, fl.bus); }
}
function flash(name, bus) {
  const el = $(`.panel[data-name="${name}"] .port.${bus}`);
  if (!el) return;
  el.classList.remove('flash'); void el.offsetWidth; el.classList.add('flash');
}
function drawCables() {
  // Faint traffic on the cables, as dense as the plans per second.
  const rate = S.data?.rate || 0;
  if (!rate) return;
  const n = Math.min(24, Math.ceil(rate / 40)), t = live() / 1000, len = S.wall.length * W;
  ctx.fillStyle = 'rgba(120,170,255,.55)';
  for (let i = 0; i < n; i++) {
    const gx = ((i / n + t * .08 * (i % 2 ? 1 : -1)) % 1 + 1) % 1 * len;
    const gy = i % 3 === 0 ? 27 : 873;
    const [x, y] = map(gx, gy); ctx.beginPath(); ctx.arc(x, y, 2.5 * view.s, 0, 7); ctx.fill();
  }
}
function frame() {
  if (!S.wall) return;
  ctx.clearRect(0, 0, innerWidth, innerHeight);
  const p = play();
  drawCables();
  for (const st of S.stories) for (const fl of st.flights) drawFlight(fl, p);
}

// ---------- panels ----------
function clientPanel(name) {
  return `<section class="panel pc" data-name="${name}">
    <div class="bus top"><small>SERVER MESH · TCP</small></div><div class="bus bottom"><small>CLIENT ↔ SERVER RPC · TCP</small></div>
    <div class="port bottom">TCP ×3<i></i></div>
    <header class="head"><div><div class="role">Client machine</div><h1>${name}</h1></div><div class="host" data-f="host"></div>
      <div class="chips"><span class="chip" data-f="clock">clock</span></div></header>
    <div class="caption" data-f="caption"><b data-f="step"></b><span data-f="say"></span></div>
    <div class="grid">
      <div class="card">
        <h3>Send</h3>
        <div class="row"><select data-f="cat">${CATEGORIES.map(c => `<option>${c}</option>`).join('')}</select>
          <select data-f="sev">${[1, 2, 3, 4, 5].map(n => `<option ${n === 4 ? 'selected' : ''}>${n}</option>`).join('')}</select></div>
        <div class="row"><button class="primary" data-act="fire">Send one request</button></div>
        <h3 style="margin-top:18px">Load from this machine</h3>
        <div class="row" data-f="users">${[16, 64, 128, 512].map(n => `<button data-users="${n}" class="${n === 64 ? 'sel' : ''}">${n}</button>`).join('')}<span class="muted">users</span></div>
        <div class="row">for <select data-f="secs">${[15, 30, 60, 120].map(n => `<option value="${n}" ${n === 30 ? 'selected' : ''}>${n} s</option>`).join('')}</select>
          <button data-act="load">Start</button></div>
        <div class="timer"><svg viewBox="0 0 40 40"><circle class="ring-bg" cx="20" cy="20" r="17" stroke-width="4"/><circle class="ring-fg" data-f="tring" cx="20" cy="20" r="17" stroke-width="4" stroke-dasharray="106.8" stroke-dashoffset="106.8"/></svg>
          <div><div class="big" data-f="tbig">idle</div><small data-f="tsmall">no load running</small></div></div>
        <div class="results" data-f="results"></div>
      </div>
      <div class="card" data-f="mw">
        <h3>Client middleware <em data-f="mwid">waiting for a request</em></h3>
        <ol class="steps" data-f="steps">
          <li>Request ID fixed before the first send</li><li>Encoded once with bincode</li><li>Same bytes sent to S1, S2, S3</li>
          <li>1 s timer: resend if no answer</li><li>First plan wins</li><li>Take → every server; TakeAck back</li></ol>
        <div class="wait"><svg viewBox="0 0 40 40"><circle class="ring-bg" cx="20" cy="20" r="16" stroke-width="5"/><circle class="ring-fg" data-f="wring" cx="20" cy="20" r="16" stroke-width="5" stroke-dasharray="100.5" stroke-dashoffset="100.5"/></svg>
          <div data-f="wait" class="muted">The ring is the 1 s wait. It fills with the real time to the first plan.</div></div>
        <div class="bytes" data-f="bytes"><span class="k">bytes on the wire appear here</span></div>
      </div>
      <div class="card">
        <h3>Test cases</h3>
        <div class="scen">${SCENARIOS.map(([k, t, d]) => `<button data-scen="${k}">${t}<small>${d}</small></button>`).join('')}</div>
        <ol class="steps scen-steps" data-f="scsteps"></ol>
        <div class="results" data-f="scnote"></div>
      </div>
    </div>
  </section>`;
}
function serverPanel(name) {
  const n = +name[1];
  return `<section class="panel server s${n}" data-name="${name}">
    <div class="bus top"><small>SERVER MESH · TCP</small></div><div class="bus bottom"><small>CLIENT ↔ SERVER RPC · TCP</small></div>
    <div class="port top">peer :70${n}0<i></i></div><div class="port bottom">clients<i></i></div>
    <header class="head"><div><div class="role">Cloud server</div><h1>${name}</h1></div><div class="host" data-f="host"></div>
      <div class="chips"><span class="chip" data-f="state">–</span><span class="chip" data-f="clock">clock</span></div></header>
    <div class="ctl"><button data-ctl="silence">Silence 10 s</button><button data-ctl="kill" class="danger">Kill process</button><button data-ctl="restart">Restart</button></div>
    <div class="caption" data-f="caption"><b data-f="step"></b><span data-f="say"></span></div>
    <div class="grid">
      <div class="card" data-f="inbox">
        <h3>Planner queue <em>limit 16</em></h3>
        <div class="big-num" data-f="queue">–</div><div class="queue"><i data-f="qbar"></i></div>
        <p class="muted" style="margin:-6px 0 10px;font-size:13px">Plans this server has won and is computing or about to compute. 16 is the limit the bid's queue measurement counts against.</p>
        <div class="stat" data-f="stats"></div>
      </div>
      <div class="card" data-f="bidcard">
        <h3>Bidding <em data-f="bidfor">live cost</em></h3>
        <div data-f="meters"></div>
        <p class="muted" style="margin:6px 0 0;font-size:12.5px">0 = idle or fast, 1 = at its limit. Weights in the cost: service 50%, queue 25%, CPU 10%, net delay, disk sync and lost pings 5% each.</p>
        <div class="bids" data-f="bids"></div>
      </div>
      <div class="card" data-f="logcard" style="grid-row: span 2">
        <h3>Shared log <em data-f="logpos">–</em><a href="/log" target="_blank" class="loglink">How it works ↗</a></h3>
        <p class="muted" style="margin:-4px 0 10px;font-size:13px">One row per slot. All three servers apply the same slots in the same order; a slot can hold several records.</p>
        <div class="ledger" data-f="ledger"></div>
      </div>
      <div class="card" data-f="plancard" style="grid-column: span 2">
        <h3>Planner and claim</h3>
        <div class="planner"><div class="gear" data-f="gear"></div><div data-f="plantext" class="muted">no plan yet</div></div>
        <div class="claim" data-f="claim"></div>
      </div>
    </div>
    <div class="silent-veil"><div data-f="veil">SILENT<small>this server ignores all traffic</small></div></div>
  </section>`;
}
// The six measurements in the code's order (W_QUEUE ... W_RELIABILITY), each 0 to 1 against its limit.
const LABELS = ['queue', 'CPU', 'net delay', 'service', 'disk sync', 'lost pings'];
// What each log record means, in a few words.
const KIND = { Started: 'Started (planning began)', Taken: 'Taken (client chose a plan)', Noop: 'Noop (empty, keeps order)', ExpireLeases: 'ExpireLeases',
  MarkIneligible: 'MarkIneligible (server suspected)', MarkEligible: 'MarkEligible (server back)', FaultInject: 'FaultInject (agreed failure)', SetConfig: 'SetConfig',
  Gc: 'Gc (clean-up)', OfferResource: 'OfferResource', Assign: 'Assign', Reassign: 'Reassign', Complete: 'Complete', CompleteClaimed: 'CompleteClaimed' };
const STEPS_TEXT = ['Request ID fixed before the first send', 'Encoded once with bincode', 'Same bytes sent to S1, S2, S3', '1 s timer: resend if no answer', 'First plan wins', 'Take → every server; TakeAck back'];
function build_wall() {
  const wall = $('#wall');
  wall.innerHTML = S.view.map(n => n.startsWith('S') ? serverPanel(n) : clientPanel(n)).join('');
  if (!S.me) {
    const pick = document.createElement('nav'); pick.className = 'picker';
    pick.innerHTML = `<a href="/" class="${S.view.length > 1 ? 'on' : ''}">All six</a>` + S.wall.map(n => `<a href="/?as=${n}" class="${S.view.length === 1 && S.view[0] === n ? 'on' : ''}">${n}</a>`).join('');
    document.body.append(pick);
  }
  wall.addEventListener('click', onClick);
  layout();
}
const field = (panel, f) => panel.querySelector(`[data-f="${f}"]`);

async function post(path, body) {
  const res = await fetch(path, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) });
  const data = await res.json();
  if (!res.ok || data.error) throw new Error(data.error || res.statusText);
  return data;
}
function notice(text, bad) {
  const el = $('#notice'); el.textContent = text; el.className = 'notice' + (bad ? ' bad' : ''); el.hidden = false;
  clearTimeout(notice.t); notice.t = setTimeout(() => { el.hidden = true; }, 5000);
}
async function onClick(ev) {
  const b = ev.target.closest('button'); if (!b) return;
  const panel = b.closest('.panel'), name = panel?.dataset.name, tag = name?.startsWith('PC') ? +name.slice(2) : 0;
  try {
    if (b.dataset.ctl) {
      const n = +name[1];
      await post('/api/live/control', { action: b.dataset.ctl, node: n, ms: 10000 });
      notice({ silence: `S${n} ignores all traffic for 10 s`, kill: `S${n}'s process was killed. Watch the other two servers suspect it and bid again`, restart: `S${n} is starting again: it reads its log from disk, then catches up` }[b.dataset.ctl]);
      return;
    }
    if (b.dataset.users) { S.loadSel = +b.dataset.users; $$('[data-users]', panel).forEach(x => x.classList.toggle('sel', x === b)); return; }
    if (b.dataset.act === 'fire') {
      b.disabled = true;
      notice(`Sending one request from ${name}… it is drawn ${DELAY / 1000} s later, step by step`);
      await post('/api/live/fire', { category: field(panel, 'cat').value, severity: +field(panel, 'sev').value, tag });
    } else if (b.dataset.act === 'load') {
      await post('/api/live/load', { users: S.loadSel, seconds: +field(panel, 'secs').value });
      notice(`${S.loadSel} users for ${field(panel, 'secs').value} s started`);
    } else if (b.dataset.scen) {
      await post('/api/live/scenario', { name: b.dataset.scen });
      notice(`Test case started: ${b.textContent.trim().split('\n')[0]}`);
    }
  } catch (err) { notice(err.message, true); } finally { b.disabled = false; }
}

// ---------- updating the panels ----------
function current(name) {
  // The story this panel explains now: a slow one first, else the newest.
  const p = play();
  const on = S.stories.filter(st => st.base <= p && p < st.end);
  return on.find(st => st.slow) || on[on.length - 1] || null;
}
function phase(st, p) { let ph = null; for (const m of st.marks) if (p >= m.t) ph = m.name; return ph; }
const ORDER = ['send', 'bid', 'decide', 'claim', 'plan', 'take', 'log'];
const reached = (st, p, name) => { const m = st.marks.find(x => x.name === name); return m && p >= m.t; };

// What the servers are doing about a failure, from their own trace (suspicions) and status.
function failover(p) {
  const nodes = S.data?.nodes || [];
  const down = [1, 2, 3].filter(n => !nodes[n - 1]), silent = [1, 2, 3].filter(n => nodes[n - 1]?.silent), back = [1, 2, 3].filter(n => nodes[n - 1] && !nodes[n - 1].ready && !nodes[n - 1].silent);
  const recent = S.system.filter(x => x.lt <= p && p - x.lt < 20000);
  const sus = recent.filter(x => x.name === 'Suspect'), heard = recent.filter(x => x.name === 'Heard');
  const parts = [];
  if (down.length) parts.push(`${down.map(n => 'S' + n).join(', ')} is down: no process answers. Requests still reach the other servers`);
  if (silent.length) parts.push(`${silent.map(n => 'S' + n).join(', ')} is silent`);
  for (const x of sus.slice(-2)) parts.push(`S${x.node} suspects S${x.peer} after ${fmt(x.quiet_ms)} ms of silence${x.rebid ? ` and bids again, without it, for ${x.rebid} unfinished request${x.rebid === 1 ? '' : 's'} S${x.peer} had won` : ''}`);
  if (back.length) parts.push(`${back.map(n => 'S' + n).join(', ')} is back, reading its log and catching up from the others before it takes work (applied ${fmt(nodes[back[0] - 1].applied)}, the others ${fmt(Math.max(...nodes.filter(Boolean).map(x => x.chosen_upto)))})`);
  for (const x of heard.slice(-1)) parts.push(`S${x.node} hears from S${x.peer} again after ${(x.after_ms / 1000).toFixed(1)} s`);
  return parts.length ? parts.join(' · ') : null;
}
function updateCaption(panel, st, p) {
  const cap = field(panel, 'caption');
  if (!st || !st.slow) {
    const text = failover(p);
    cap.classList.toggle('on', !!text); cap.classList.toggle('fail', !!text);
    if (text) { field(panel, 'step').textContent = 'FAILOVER'; field(panel, 'say').textContent = text; }
    return;
  }
  cap.classList.remove('fail');
  const said = st.says.filter(x => p >= x[0]);
  const last = said[said.length - 1];
  cap.classList.toggle('on', !!last);
  if (last) { field(panel, 'step').textContent = `STEP ${said.length} · ${last[1].toUpperCase()}`; field(panel, 'say').textContent = last[2]; }
}

function updateServer(panel, n, p) {
  const s = S.data?.nodes?.[n - 1], st = current(), f = st?.f;
  const down = S.data && !s, catching = s && !s.ready && !s.silent;
  panel.classList.toggle('silent', !!s?.silent || down);
  panel.classList.toggle('catching', !!catching);
  field(panel, 'veil').innerHTML = down ? `DOWN<small>no answer from S${n}: its process is stopped</small>` : 'SILENT<small>this server ignores all traffic</small>';
  const local = S.data?.local || [], killed = S.data?.killed || [];
  panel.querySelector('[data-ctl="kill"]').disabled = !local.includes(n);
  panel.querySelector('[data-ctl="restart"]').disabled = !killed.includes(n);
  panel.querySelector('[data-ctl="silence"]').disabled = down;
  const chip = field(panel, 'state');
  chip.textContent = !s ? 'no answer' : s.silent ? 'silent' : s.ready ? 'ready' : 'catching up';
  chip.className = 'chip ' + (!s || s.silent ? 'bad' : s.ready ? 'ok' : 'warn');
  const off = S.data?.offsets?.[n - 1], rtt = S.data?.rtts?.[n - 1];
  field(panel, 'clock').textContent = rtt == null ? 'clock –' : `clock ${off >= 0 ? '+' : ''}${off} ms · rtt ${rtt} ms`;
  if (s) {
    field(panel, 'queue').textContent = fmt(s.queue_len);
    field(panel, 'qbar').style.width = Math.min(100, (s.queue_len || 0) / 16 * 100) + '%';
    const share = S.data.shares?.[n - 1] ?? 0;
    const c = s.claims || {};
    field(panel, 'stats').innerHTML = `<span>plans computed per second</span><b>${fmt(share)}</b><span>plans computed, in total</span><b>${fmt(s.jobs_done)}</b>
      <span>Take messages received</span><b>${fmt(s.takes)}</b><span>log slots applied</span><b>${fmt(s.applied)}</b><span>servers it suspects</span><b>${(s.suspected || []).map(x => 'S' + x).join(' ') || 'none'}</b>
      <span>Reconciling: items (incidents)</span><b class="${s.reconciling_open ? 'reconciling' : ''}">${s.reconciling_open ? '\u26a0 ' : ''}${fmt(s.reconciling_open || 0)} (${fmt(s.reconciling_incidents || 0)})</b>`;
  }
  // bidding: the story's own bid if one is on screen, else the live cost
  const bid = f?.bidOut[n], showStory = st && bid && reached(st, p, 'bid');
  const comps = showStory ? bid.body.components : s?.components || [0, 0, 0, 0, 0, 0];
  field(panel, 'bidfor').textContent = showStory ? `request ${short(st.id)}` : 'live cost';
  field(panel, 'meters').innerHTML = LABELS.map((l, i) => `<div class="meter"><span>${l}</span><div class="bar"><i style="width:${Math.min(100, comps[i] / 1e4)}%"></i></div><b>${unit(comps[i])}</b></div>`).join('');
  const dec = f && (f.decided[n] || Object.values(f.decided)[0]);
  const bids = showStory && dec && reached(st, p, 'decide') ? dec.body.bids : showStory ? Object.entries(f.bidOut).map(([k, e]) => [+k, e.body.cost]) : (S.data?.nodes || []).map((x, i) => x ? [i + 1, x.cost] : null).filter(Boolean);
  const winner = showStory && reached(st, p, 'decide') ? st.f.winner : null;
  const ex = winner ? explain(dec) : null;
  field(panel, 'bids').innerHTML = [1, 2, 3].map(k => {
    const b = bids.find(x => x[0] === k), r = ex?.rows.find(x => x.n === k), inLow = r && r.bucket === ex.low;
    const extra = !ex ? '<small>cost, 0 to 1</small>' : !r ? '<small>not counted</small>'
      : `<small>bucket ${ex.range(r.bucket)}</small>${inLow && ex.tied.length > 1 ? `<small class="nonce">nonce ${r.nonce ? r.nonce.slice(0, 8) + '…' : '?'}</small>` : ''}`;
    return `<div class="bid s${k} ${winner === k ? 'win' : ''} ${inLow ? 'low' : ''}"><small>S${k}</small><b>${b ? unit(b[1]) : '–'}</b>${extra}</div>`;
  }).join('') + (ex ? `<div class="rule">${ex.reason === 'bucket' ? `S${ex.winner} is alone in the lowest bucket (${ex.range(ex.low)}).`
    : ex.reason === 'nonce' ? `${names(ex.tied)} share the lowest bucket (${ex.range(ex.low)}). The lowest nonce wins: S${ex.winner}.`
    : ex.reason === 'mismatch' ? `The page's own check gives a different winner from S${ex.winner}: the recorded bids are not the whole picture.`
    : `Same bucket and same nonce: the lower server number wins, S${ex.winner}.`} Rule: lowest bucket, then lowest nonce, then lowest server number.</div>` : '');
  field(panel, 'bidcard').classList.toggle('hot', !!showStory && ['bid', 'decide'].includes(phase(st, p)));
  // planner and claim
  const planning = st && st.f.winner === n && (phase(st, p) === 'claim' || phase(st, p) === 'plan' && !reached(st, p, 'take'));
  const busy = (S.data?.shares?.[n - 1] || 0) > 0;
  field(panel, 'gear').classList.toggle('spin', !!planning || busy);
  const cc = s?.claims || {};
  field(panel, 'plantext').textContent = !st ? (busy ? `computing ${fmt(S.data.shares[n - 1])} plans per second now` : 'waiting: no request is being planned here') : st.f.winner === n ? (reached(st, p, 'plan') ? `plan for ${short(st.id)} sent to ${st.client}` : reached(st, p, 'claim') ? `planning ${short(st.id)}` : reached(st, p, 'decide') ? `won the bid for ${short(st.id)}` : 'bidding') : st.f.winner && reached(st, p, 'decide') ? `S${st.f.winner} won ${short(st.id)}; this server stays out` : 'bidding';
  const claim = st && st.f.claims.find(e => e.node === n);
  const cl = field(panel, 'claim');
  if (claim && reached(st, p, 'claim')) { cl.className = 'claim ' + (claim.body.granted ? 'ok' : 'bad'); cl.textContent = `claim item ${claim.body.item} → ${claim.body.granted ? 'GRANTED, lease running at the owner' : 'REFUSED ' + (claim.body.reason || '')}`; }
  else { cl.className = 'claim'; cl.textContent = s ? `claims so far: ${fmt(cc.rounds)} rounds · ${fmt((cc.refused_held || 0) + (cc.refused_superseded || 0) + (cc.refused_unknown || 0) + (cc.refused_stale || 0) + (cc.refused_contest || 0))} refused by an owner · ${fmt(cc.replans)} plans made again` : ''; }
  field(panel, 'plancard').classList.toggle('hot', !!planning);
  // the shared log: slots this server applied, drawn when the animation reaches them
  const rows = S.ledger[n - 1].filter(x => x.lt <= p).slice(-9).reverse();
  const mine = st && st.f.applied[n] && reached(st, p, 'log') && p > st.marks.find(m => m.name === 'log').t + STEP.log * (st.slow ? .7 : .21) ? st.f.applied[n].body.position : null;
  field(panel, 'logpos').textContent = s ? `applied ${fmt(s.applied)}` : '–';
  const html = rows.map(x => `<div class="${x.position === mine ? 'mine' : ''}"><b>slot ${x.position}</b><span>${Object.entries(x.kinds).map(([k, v]) => `${KIND[k] || k}${v > 1 ? ' ×' + v : ''}`).join(' · ')}${x.position === mine ? ` · this request` : ''}</span></div>`).join('');
  const led = field(panel, 'ledger');
  if (led.dataset.h !== html) { led.innerHTML = html || '<span class="muted">no slots yet</span>'; led.dataset.h = html; }
  field(panel, 'logcard').classList.toggle('hot', !!mine);
  updateCaption(panel, st, p);
}

function updateClient(panel, name, p) {
  const tag = +name.slice(2), d = S.data;
  field(panel, 'host').textContent = S.me === name ? `${d.machine?.host || ''} · ${d.machine?.system || ''}` : '';
  field(panel, 'clock').textContent = `client ID top byte ${tag}`;
  // load timer
  const loads = (d.loads || []).filter(l => l.machine === name && l.users > 1);
  const run = loads.filter(l => l.status === 'running').pop(), last = loads.filter(l => l.status === 'done').pop();
  const ring = field(panel, 'tring');
  if (run) {
    const left = Math.max(0, Math.ceil(run.ends - d.now / 1000));
    field(panel, 'tbig').textContent = left ? `${left} s left` : 'finishing…';
    field(panel, 'tsmall').textContent = `${run.users} users on ${name}`;
    ring.style.strokeDashoffset = 106.8 * (left / (run.seconds + 1));
  } else {
    field(panel, 'tbig').textContent = last ? 'done' : 'idle';
    field(panel, 'tsmall').textContent = last ? `${last.users} users, ${last.seconds} s` : 'no load running';
    ring.style.strokeDashoffset = last ? 0 : 106.8;
  }
  field(panel, 'results').innerHTML = last ? `answered <b>${fmt(last.completed)}</b> · failed <b>${fmt(last.failed)}</b> · resent <b>${fmt(last.retried)}</b><br>throughput <b>${fmt(last.throughput)}/s</b> · p50 <b>${last.p50} ms</b> · p99 <b>${last.p99} ms</b>` : `plans per second, whole cloud: <b>${fmt(d.rate)}</b>`;
  // the middleware, for this machine's request on screen
  const st = S.stories.filter(x => x.client === name && x.base <= p && p < x.end).sort((a, b) => b.slow - a.slow)[0];
  const lis = $$('li', field(panel, 'steps'));
  const fire = st && (d.fires || []).find(x => x.request === st.id);
  if (st) {
    const on = [true, true, reached(st, p, 'send'), reached(st, p, 'send'), reached(st, p, 'plan'), reached(st, p, 'take')];
    lis.forEach((li, i) => li.classList.toggle('on', on[i]));
    field(panel, 'mwid').textContent = `request ${short(st.id)}${st.f.retries ? ` · resent ×${st.f.retries}` : ''}`;
    lis[0].innerHTML = `Request ID fixed: <code>${short(st.id)}</code>`;
    lis[1].innerHTML = `Encoded once: <code>${st.hex ? st.hex.length + ' bytes' : 'bincode'}</code>`;
    const realWait = fire?.latency_ms ?? (st.f.planSent && Object.values(st.f.reqIn).length ? st.f.planSent.lt - Math.min(...Object.values(st.f.reqIn).map(e => e.lt)) : null);
    const winAt = st.marks.find(m => m.name === 'plan')?.t, sendAt = st.marks[0].t;
    const grow = winAt ? Math.min(1, Math.max(0, (p - sendAt) / (winAt - sendAt))) : 0;
    field(panel, 'wring').style.strokeDashoffset = 100.5 * (1 - grow * Math.min(1, (realWait ?? 0) / 1000));
    field(panel, 'wait').innerHTML = reached(st, p, 'plan') ? `First plan from <b>${st.win}</b> after <b>${realWait != null ? realWait.toFixed(1) : '?'} ms</b> of the 1000 ms wait${st.f.retries ? `, after ${st.f.retries} resend(s)` : ' — no resend needed'}` : 'Waiting for the first plan…';
    const takeAcks = [1, 2, 3].map(n => `S${n} ${st.f.take[n] ? '✓' : '✗'}`).join('  ');
    lis[5].innerHTML = `Take → every server: <code>${reached(st, p, 'take') ? takeAcks : '…'}</code>`;
    field(panel, 'bytes').innerHTML = st.hex ? `<span class="k">frame (length ${st.hex.length - 4} + 4 bytes), sent ${3}×:</span><br>${st.hex.join(' ')}${fire?.frame_hex ? `<br><span class="k">${fire.frame_hex === st.hex.join(' ') ? '✓ the same bytes the middleware sent' : 'differs from the middleware'}</span>` : ''}` : '<span class="k">bytes on the wire appear here</span>';
  } else {
    lis.forEach((li, i) => { li.classList.remove('on'); li.textContent = STEPS_TEXT[i]; });
    field(panel, 'mwid').textContent = 'waiting for a request';
    field(panel, 'wait').textContent = 'The ring is the 1 s wait. It fills with the real time to the first plan.';
    field(panel, 'wring').style.strokeDashoffset = 100.5;
    field(panel, 'bytes').innerHTML = '<span class="k">bytes on the wire appear here</span>';
  }
  field(panel, 'mw').classList.toggle('hot', !!st);
  // test cases
  const sc = d.scenario;
  const mine = sc && (S.me === name || (!S.me && name === S.wall.find(n => n.startsWith('PC'))));
  $$('[data-scen]', panel).forEach(b => b.classList.toggle('run', !!(mine && sc.state === 'running' && b.dataset.scen === sc.name)));
  field(panel, 'scsteps').innerHTML = mine ? sc.steps.map((x, i) => `<li class="${i <= sc.step ? 'on' : ''}">${esc(x.text)}</li>`).join('') : '';
  field(panel, 'scnote').innerHTML = mine ? `${sc.state === 'running' ? 'running…' : sc.state}${sc.note ? ' · ' + esc(sc.note) : ''}` : '';
  updateCaption(panel, st && st.slow ? st : current(), p);
}

function updatePanels() {
  if (!S.data) return;
  const p = play();
  for (const panel of $$('.panel')) {
    const name = panel.dataset.name;
    if (name.startsWith('S')) updateServer(panel, +name[1], p); else updateClient(panel, name, p);
  }
}

// ---------- polling ----------
async function poll() {
  try {
    const asked = Date.now();
    const res = await fetch(`/api/live?after=${S.after}`);
    const d = await res.json();
    // The live server's clock minus ours, at the middle of the round trip; slow replies are not trusted.
    const back = Date.now(), rtt = back - asked, skew = d.now - (asked + back) / 2;
    S.bestRtt = Math.min((S.bestRtt ?? rtt) * 1.02 + 1, rtt);
    if (S.skew == null || rtt <= S.bestRtt * 1.5 + 15) S.skew = S.skew == null ? skew : S.skew * .7 + skew * .3;
    if (!S.wall) {
      S.wall = d.wall; S.me = d.machine?.name || null;
      const as = params.get('as');
      S.view = as && S.wall.includes(as) ? [as] : S.me ? [S.me] : S.wall;
      build_wall();
    }
    S.after = d.next; S.data = d;
    ingest(d.events || []);
    if (d.error) notice('The servers do not answer: ' + d.error, true);
    else if (d.enabled === false) notice('The servers run without --trace-every, so nothing can be drawn', true);
  } catch { notice('This page cannot reach its live server', true); }
  setTimeout(poll, POLL_MS);
}
let lastPanels = 0;
function loop() {
  const now = performance.now();
  if (S.wall) {
    choose();
    frame();
    if (now - lastPanels > 200) { lastPanels = now; updatePanels(); }
  }
  setTimeout(() => requestAnimationFrame(loop), 1000 / FPS);
}
addEventListener('resize', () => { if (S.wall) layout(); });
poll();
loop();
