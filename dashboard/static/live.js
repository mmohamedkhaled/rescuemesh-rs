// The live view. Every number on this page comes from the servers (see live.py). Only some requests are
// drawn, and slowly, so that they can be followed and clicked; the counters always show the real totals.
'use strict';

const $ = id => document.getElementById(id);
const COLORS = { 1: '#4cc9f0', 2: '#ffb703', 3: '#f472b6' };
const MEASURES = ['Queue', 'CPU', 'Delay', 'Service', 'I/O', 'Reliability'];
const CATEGORY = { LabIncident: 'Lab fire', Flooding: 'Flood', PowerOutage: 'Power outage', BlockedRoad: 'Blocked road', NetworkOutage: 'Network outage', Medical: 'Medical', Technical: 'Technical' };
const PCS = ['PC4', 'PC5', 'PC6'];
const TABS = ['Overview', 'S1', 'S2', 'S3', ...PCS];
const MAX_REQUESTS = 1200, MAX_STORIES = 7, STORY_EVERY_MS = 800, KEEP_SLOTS = 3000, FPS = 30, CHIP_EVERY_MS = 1500;

const state = {
  after: 0, requests: new Map(), order: [], slots: { 1: new Map(), 2: new Map(), 3: new Map() }, status: [null, null, null],
  rate: 0, total: 0, shares: [0, 0, 0], traced: 0, laneCount: [0, 0, 0], open: null, frozen: false, tab: 'Overview',
  data: null, machine: null, tabChosen: false, cpu: {},
};

function esc(s) { return String(s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c])); }
function fmt(n) { return n == null ? '–' : Number(n).toLocaleString('en-US'); }
function short(id) { const [c, s] = id.split(':'); return (c.length > 7 ? '…' + c.slice(-5) : c) + ':' + s; }
function hash(s) { let h = 0; for (const c of s) h = (h * 31 + c.charCodeAt(0)) >>> 0; return h; }
// The top byte of a client ID names its machine (rm-load --client-tag). Without one, the lane is only a guess.
function tagOf(id) { const c = id.split(':')[0]; return c.length === 15 ? parseInt(c[0], 16) : c.length === 16 ? parseInt(c.slice(0, 2), 16) : 0; }
function laneOf(id) { const t = tagOf(id); return t >= 4 && t <= 6 ? t - 4 : hash(id.split(':')[0]) % 3; }

// ---------------------------------------------------------------------------
// Stage cards and tabs
// ---------------------------------------------------------------------------

function buildTabs() {
  $('tabs').innerHTML = TABS.map(t => `<button class="tab ${t[0] === 'S' ? 's' + t[1] : ''}" id="tab-${t}" role="tab" aria-selected="false">${t}</button>`).join('');
  TABS.forEach(t => $('tab-' + t).addEventListener('click', () => { state.tabChosen = true; showTab(t); }));
}

function showTab(tab) {
  state.tab = tab;
  TABS.forEach(t => $('tab-' + t).setAttribute('aria-selected', t === tab));
  const over = tab === 'Overview';
  $('stage').hidden = !over; $('page').hidden = over;
  if (over) { requestAnimationFrame(measure); } else { pageAt = 0; pageHeld = false; drawPage(); }
}

function buildStage() {
  $('clients').innerHTML = PCS.map((name, i) => `
    <button class="node pc" id="pc${i}" aria-label="${name}: open">
      <h3>${name}</h3><small>client machine</small>
      <div class="n" id="pc${i}-n">0</div><div class="sub">requests traced</div>
    </button>`).join('');
  $('servers').innerHTML = [1, 2, 3].map(n => `
    <div class="node srv s${n}" id="s${n}" role="button" tabindex="0" aria-label="Server S${n}: open">
      <div class="row"><h3>S${n}</h3><span class="badge" id="s${n}-badge">…</span>
        <span class="acts"><button data-act="silence" data-n="${n}" title="Ignore all traffic for 8 s">Silence</button><button data-act="slow" data-n="${n}" title="Add 60 ms to every plan for 15 s">Slow</button></span></div>
      <div class="metrics">
        <div><b id="s${n}-queue">–</b>queue</div><div><b id="s${n}-cost">–</b>bid cost</div>
        <div><b id="s${n}-share">–</b>share now</div><div><b id="s${n}-jobs">–</b>planned</div>
      </div>
      <div class="costbar" id="s${n}-bar" aria-hidden="true"></div>
      <div class="tape-label"><span>shared log</span><span id="s${n}-pos">–</span></div>
      <div class="tape" id="s${n}-tape" aria-hidden="true"></div>
    </div>`).join('');
  [0, 1, 2].forEach(i => $('pc' + i).addEventListener('click', () => { state.tabChosen = true; showTab(PCS[i]); }));
  [1, 2, 3].forEach(n => {
    const el = $('s' + n), open = () => { state.tabChosen = true; showTab('S' + n); };
    el.addEventListener('click', e => { if (!e.target.closest('button')) open(); });
    el.addEventListener('keydown', e => { if (e.key === 'Enter' && e.target === el) open(); });
  });
}

document.addEventListener('click', e => {
  const b = e.target.closest('[data-act]');
  if (!b) return;
  const body = b.dataset.act === 'silence' ? { action: 'silence', node: +b.dataset.n, ms: 8000 } : { action: 'slow', node: +b.dataset.n, ms: 15000 };
  post('/api/live/control', body);
});

function centre(el) { const r = el.getBoundingClientRect(); return { x: r.left + r.width / 2, y: r.top + r.height / 2 }; }

function drawServers() {
  const shares = state.shares, sum = shares.reduce((a, b) => a + b, 0);
  state.status.forEach((s, i) => {
    const n = i + 1, el = $('s' + n), badge = $(`s${n}-badge`);
    $('tab-S' + n).classList.toggle('down', !s || !!s.silent);
    if (!s) { badge.textContent = 'no answer'; badge.className = 'badge silent'; el.classList.add('silent'); return; }
    if (stage.hidden) return;
    badge.textContent = s.silent ? 'SILENT' : s.ready ? 'ready' : 'catching up';
    badge.className = 'badge' + (s.silent ? ' silent' : s.ready ? '' : ' sync');
    el.classList.toggle('silent', !!s.silent);
    $(`s${n}-queue`).textContent = fmt(s.queue_len);
    $(`s${n}-cost`).textContent = (s.cost / 1e6).toFixed(3);
    $(`s${n}-share`).textContent = sum ? Math.round(100 * shares[i] / sum) + '%' : '–';
    $(`s${n}-jobs`).textContent = fmt(s.jobs_done);
    $(`s${n}-pos`).textContent = `slot ${fmt(s.applied)}` + (s.max_slot_seen > s.applied ? ` · ${fmt(s.max_slot_seen - s.applied)} behind` : '');
    const total = (s.components || []).reduce((a, b) => a + b, 0) || 1;
    const shades = ['#7dd3fc', '#60a5fa', '#a78bfa', '#fbbf24', '#34d399', '#f472b6'];
    $(`s${n}-bar`).innerHTML = (s.components || []).map((c, j) => `<i style="width:${100 * c / total}%;background:${shades[j]}"></i>`).join('');
    const slots = [...state.slots[n].entries()].slice(-30);
    const box = $(`s${n}-tape`), last = slots.length ? slots[slots.length - 1][0] : '';
    if (box.dataset.last !== String(last)) {
      box.dataset.last = last;
      box.innerHTML = slots.map(([, c]) => `<i class="${c.taken ? 'Taken' : 'Started'}"></i>`).join('');
    }
  });
}

// ---------------------------------------------------------------------------
// Taking in events
// ---------------------------------------------------------------------------

function ingest(events) {
  for (const e of events) {
    const k = Object.keys(e.kind)[0], v = e.kind[k];
    if (k === 'LogSlot') {
      const slots = state.slots[e.node];
      let c = slots.get(v.position);
      if (!c) { c = { count: 0, started: 0, taken: 0, other: 0 }; slots.set(v.position, c); if (slots.size > KEEP_SLOTS) slots.delete(slots.keys().next().value); }
      c.started += v.started; c.taken += v.taken; c.other += v.other; c.count += v.started + v.taken + v.other;
      continue;
    }
    let r = state.requests.get(e.request);
    if (!r) {
      if (k === 'LogApplied' || k === 'LogProposed') continue;
      r = { id: e.request, events: [], lane: laneOf(e.request), first: e.t, seen: performance.now(), played: false };
      state.requests.set(e.request, r);
      state.order.push(e.request);
      state.traced++;
      state.laneCount[r.lane]++;
      if (state.order.length > MAX_REQUESTS) state.requests.delete(state.order.shift());
    }
    r.events.push({ ...e, k, v });
    r.first = Math.min(r.first, e.t);
  }
}

function summary(r) {
  if (r.sum && r.sumN === r.events.length) return r.sum;
  const out = { attempts: new Map(), retries: 0, takes: new Map(), log: new Map(), claims: [], worker: null, attempt: null, plans: [], incident: null, notTaken: [] };
  const att = a => { if (!out.attempts.has(a)) out.attempts.set(a, { bids: new Map(), decided: new Map() }); return out.attempts.get(a); };
  for (const { k, v, node, t } of [...r.events].sort((a, b) => a.t - b.t)) {
    if (k === 'RequestIn') { if (v.retry) out.retries++; out.incident = v.incident; out.t0 = out.t0 ?? t; }
    if (k === 'BidOut') att(v.attempt).bids.set(node, { cost: v.cost, components: v.components, t });
    if (k === 'BidIn') { const a = att(v.attempt); if (!a.bids.has(v.from)) a.bids.set(v.from, { cost: v.cost, t }); }
    if (k === 'Decided') { att(v.attempt).decided.set(node, { winner: v.winner, t, late: v.late }); out.tDecided = out.tDecided ?? t; }
    if (k === 'PlanStart') out.tStart = out.tStart ?? t;
    if (k === 'ClaimAnswer') { out.claims.push({ ...v, node, t }); out.tClaim = out.tClaim ?? t; }
    if (k === 'PlanSent') { out.plans.push({ node, plan: v.plan, attempt: v.attempt, t }); out.tPlan = out.tPlan ?? t; }
    if (k === 'TakeIn') { if (!out.takes.has(node)) out.takes.set(node, t); out.worker = v.worker; out.attempt = v.attempt; out.tTake = out.tTake ?? t; }
    if (k === 'NotTakenIn') out.notTaken.push({ node, t });
    if (k === 'LogApplied') {
      // One slot of the log holds a batch of records, and may hold two of this request's.
      if (!out.log.has(v.position)) out.log.set(v.position, { position: v.position, records: [], at: {} });
      const slot = out.log.get(v.position);
      if (!slot.records.some(x => x.what === v.what && x.origin === v.origin)) slot.records.push({ what: v.what, origin: v.origin });
      if (slot.at[node] == null) slot.at[node] = t;
      if (v.what === 'Taken') out.tLog = out.tLog ?? t;
    }
  }
  if (out.worker == null && out.plans.length) out.worker = out.plans[0].node;
  out.t0 = out.t0 ?? r.first;
  r.sum = out; r.sumN = r.events.length;
  return out;
}

function chip(id) {
  const r = state.requests.get(id), s = summary(r);
  const total = s.tTake != null ? s.tTake - s.t0 : null;
  return `<button class="chip ${s.worker ? 'w' + s.worker : ''}" data-req="${esc(id)}" title="Open request ${esc(id)}">${esc(short(id))}${s.worker ? ` <b>S${s.worker}</b>` : ''}${total != null ? ` ${Math.max(total, 0)} ms` : ''}</button>`;
}

// One new chip at a time, at a pace a hand can follow. The mouse on the row holds it still.
let chipAt = 0, ribbonHeld = false;
$('ribbon').addEventListener('pointerenter', () => { ribbonHeld = true; });
$('ribbon').addEventListener('pointerleave', () => { ribbonHeld = false; });

function drawRibbon() {
  const now = performance.now();
  if (ribbonHeld || now - chipAt < CHIP_EVERY_MS) return;
  for (let i = state.order.length - 1; i >= Math.max(0, state.order.length - 200); i--) {
    const id = state.order[i], r = state.requests.get(id);
    if (!r || r.chipped || summary(r).tTake == null) continue;
    r.chipped = true; chipAt = now;
    const t = document.createElement('template');
    t.innerHTML = chip(id);
    const box = $('ribbon');
    box.prepend(t.content.firstChild);
    while (box.children.length > 24) box.lastChild.remove();
    return;
  }
}

// ---------------------------------------------------------------------------
// Dots. Drawn on the overview only, at a calm 30 frames a second, and not at all behind a card.
// ---------------------------------------------------------------------------

const canvas = $('flow'), ctx = canvas.getContext('2d'), lanesCanvas = $('lanes'), stage = $('stage');
let dots = [], clock = 0, lastFrame = performance.now(), crowdDebt = 0, hover = null, catchable = null, pointer = null, slow = 1, stories = 0, storyAt = 0, shown = 0;
let points = { pc: [], srv: {} }, sizeKey = '';
const reduced = matchMedia('(prefers-reduced-motion: reduce)').matches;

function anchor(el, side, s) {
  const r = el.getBoundingClientRect();
  return { x: (side === 'right' ? r.right : r.left) - s.left, y: r.top + r.height / 2 - s.top };
}

// Reading a position from the page is costly, so it is done when the layout changes, not for every dot.
function measure() {
  if (stage.hidden) return;
  const s = stage.getBoundingClientRect(), ratio = Math.min(devicePixelRatio || 1, 1.5), key = `${s.width}x${s.height}@${ratio}`;
  const resized = key !== sizeKey;
  if (resized) {
    sizeKey = key;
    for (const c of [canvas, lanesCanvas]) {
      c.width = s.width * ratio; c.height = s.height * ratio;
      c.getContext('2d').setTransform(ratio, 0, 0, ratio, 0, 0);
    }
  }
  points = { pc: [0, 1, 2].map(i => anchor($('pc' + i), 'right', s)), srv: {} };
  [1, 2, 3].forEach(n => { points.srv[n] = anchor($('s' + n), 'left', s); });
  if (resized) drawLanes();
}
addEventListener('resize', measure);

let lanesKey = '';
function drawLanes() {
  if (!points.pc.length) return;
  const c = lanesCanvas.getContext('2d');
  c.clearRect(0, 0, lanesCanvas.width, lanesCanvas.height);
  c.lineWidth = 1; c.strokeStyle = '#1c2835';
  for (let lane = 0; lane < 3; lane++) for (let n = 1; n <= 3; n++) {
    const a = points.pc[lane], b = points.srv[n];
    c.setLineDash(state.status[n - 1]?.silent ? [4, 7] : []);
    c.beginPath(); c.moveTo(a.x, a.y);
    c.bezierCurveTo(a.x + (b.x - a.x) * .4, a.y, a.x + (b.x - a.x) * .6, b.y, b.x, b.y);
    c.stroke();
  }
}

const sprites = {};
function sprite(color) {
  if (sprites[color]) return sprites[color];
  const c = document.createElement('canvas'); c.width = c.height = 48;
  const g = c.getContext('2d'), grad = g.createRadialGradient(24, 24, 1, 24, 24, 24);
  grad.addColorStop(0, color); grad.addColorStop(.28, color); grad.addColorStop(.42, color + '55'); grad.addColorStop(1, color + '00');
  g.fillStyle = grad; g.fillRect(0, 0, 48, 48);
  return (sprites[color] = c);
}

function addDot(d) { dots.push({ start: clock + (d.delay || 0), dur: 1400, r: 3, color: '#ffffff', bend: 0, ...d }); }

function position(d, u) {
  const a = d.from(), b = d.to();
  const mx = (a.x + b.x) / 2 + (d.bendX || 0), my = (a.y + b.y) / 2 + d.bend, v = 1 - u;
  return { x: v * v * a.x + 2 * v * u * mx + u * u * b.x, y: v * v * a.y + 2 * v * u * my + u * u * b.y };
}

// One request's whole trip, in the order the protocol works, using who really won. Slow on purpose.
function playStory(r) {
  const s = summary(r);
  r.played = true;
  stories++; shown++; storyAt = performance.now();
  const lane = r.lane, pc = () => points.pc[lane], srv = n => () => points.srv[n];
  const servers = [1, 2, 3].filter(n => state.status[n - 1] && !state.status[n - 1].silent);
  let t = 0;
  [1, 2, 3].forEach((n, i) => addDot({ req: r.id, from: pc, to: srv(n), dur: 1700, delay: i * 50, r: 6, bend: (i - 1) * 26, onEnd: i === 1 ? () => flash(s) : null }));
  t += 1750;
  servers.forEach(a => servers.forEach(b => {
    if (a !== b) addDot({ req: r.id, from: srv(a), to: srv(b), dur: 800, delay: t, r: 3.5, color: COLORS[a], bendX: -44 });
  }));
  t += 850;
  if (s.worker) {
    addDot({ req: r.id, from: srv(s.worker), to: pc, dur: 1700, delay: t, r: 7, color: COLORS[s.worker], bend: -14 });
    t += 1750;
    [1, 2, 3].forEach((n, i) => addDot({ req: r.id, from: pc, to: srv(n), dur: 1100, delay: t + i * 40, r: 3.5, color: COLORS[s.worker], bend: (i - 1) * 18 }));
    t += 1150;
  }
  addDot({ from: pc, to: pc, dur: 1, delay: t, r: 0, onEnd: () => { stories--; } });
}

const wins = {};
function flash(s) {
  if (!s.worker) return;
  const el = $('s' + s.worker);
  el.classList.add('win');
  clearTimeout(wins[s.worker]);
  wins[s.worker] = setTimeout(() => el.classList.remove('win'), 1100);
}

function crowd(dt) {
  if (state.rate <= 0) return;
  crowdDebt += Math.min(state.rate, 16) * dt / 1000;
  const sum = state.shares.reduce((a, b) => a + b, 0);
  while (crowdDebt >= 1) {
    crowdDebt--;
    let pick = Math.random() * (sum || 3), n = 1;
    for (let i = 0; i < 3; i++) { pick -= sum ? state.shares[i] : 1; if (pick <= 0) { n = i + 1; break; } }
    const lane = Math.floor(Math.random() * 3);
    addDot({ from: () => points.pc[lane], to: () => points.srv[n], dur: 1100 + Math.random() * 500, r: 1.5, color: '#55677a', bend: (Math.random() - .5) * 90, crowd: true });
  }
}

function frame(now) {
  requestAnimationFrame(frame);
  if (state.frozen || state.open || stage.hidden || document.hidden || !points.pc.length) { lastFrame = now; return; }
  if (now - lastFrame < 1000 / FPS - 1) return;
  const dt = Math.min(now - lastFrame, 100);
  lastFrame = now;
  // Near a dot you can click, everything slows, so that it is easy to catch.
  slow += ((hover ? .08 : 1) - slow) * .2;
  clock += reduced ? dt : dt * slow;
  crowd(dt * slow);
  ctx.clearRect(0, 0, canvas.width, canvas.height);
  hover = null;
  let best = 80 * 80;
  const alive = [];
  for (const d of dots) {
    const u = (clock - d.start) / d.dur;
    if (u >= 1) { if (d.onEnd) d.onEnd(); continue; }
    alive.push(d);
    if (u < 0 || d.r === 0) continue;
    const p = position(d, u * u * (3 - 2 * u));
    if (d.crowd) { ctx.fillStyle = d.color; ctx.fillRect(p.x - 1, p.y - 1, 2, 2); continue; }
    const size = d.r * 5;
    ctx.drawImage(sprite(d.color), p.x - size / 2, p.y - size / 2, size, size);
    if (d.req && pointer) {
      const dist = (pointer.x - p.x) ** 2 + (pointer.y - p.y) ** 2;
      if (dist < best) { best = dist; hover = { req: d.req, x: p.x, y: p.y }; }
    }
  }
  dots = alive;
  catchable = hover && (pointer.x - hover.x) ** 2 + (pointer.y - hover.y) ** 2 < 40 * 40 ? hover : null;
  if (hover) {
    ctx.strokeStyle = '#fff'; ctx.lineWidth = 1.5;
    ctx.beginPath(); ctx.arc(hover.x, hover.y, 15, 0, 7); ctx.stroke();
    ctx.font = '12px ui-monospace, Menlo, monospace'; ctx.fillStyle = '#fff';
    ctx.fillText(short(hover.req), hover.x + 19, hover.y - 11);
  }
  stage.classList.toggle('hot', !!catchable);
}

stage.addEventListener('pointermove', e => { const r = stage.getBoundingClientRect(); pointer = { x: e.clientX - r.left, y: e.clientY - r.top }; });
stage.addEventListener('pointerleave', () => { pointer = null; hover = null; catchable = null; });
stage.addEventListener('click', e => {
  if (!catchable) return;
  const r = stage.getBoundingClientRect();
  e.stopPropagation();
  openCard({ kind: 'request', id: catchable.req }, { x: catchable.x + r.left, y: catchable.y + r.top });
}, true);

// ---------------------------------------------------------------------------
// A machine's own page
// ---------------------------------------------------------------------------

let pageAt = 0, pageHeld = false;
$('page').addEventListener('pointerover', e => { pageHeld = !!e.target.closest('.list, button'); });
$('page').addEventListener('pointerleave', () => { pageHeld = false; });

function drawPage() {
  if (state.tab === 'Overview' || state.frozen || state.open || pageHeld) return;
  const now = performance.now();
  if (now - pageAt < 1500) return;
  pageAt = now;
  const page = $('page'), top = page.scrollTop;
  page.innerHTML = state.tab[0] === 'S' ? serverPage(+state.tab[1]) : pcPage(PCS.indexOf(state.tab));
  page.scrollTop = top;
}

function specs(name) {
  const m = state.machine;
  if (m && m.name === name) return `<dl class="facts"><dt>Computer</dt><dd>${esc(m.host)}</dd><dt>System</dt><dd>${esc(m.system)}</dd><dt>Threads</dt><dd>${fmt(m.cores)}</dd><dt>Memory</dt><dd>${m.memory_gb ?? '–'} GB</dd></dl>`;
  return `<p class="why">Hardware details show on ${name}'s own screen. Each machine can only report itself.</p>`;
}

function serverPage(n) {
  const s = state.status[n - 1], c = COLORS[n], name = 'S' + n;
  const head = `<div class="page-head"><h2 style="color:${c}">${name}</h2>${s ? `<span class="badge ${s.silent ? 'silent' : s.ready ? '' : 'sync'}">${s.silent ? 'SILENT' : s.ready ? 'ready' : 'catching up'}</span>` : '<span class="badge silent">no answer</span>'}
    <span class="acts"><button data-act="silence" data-n="${n}">Silence 8 s</button><button data-act="slow" data-n="${n}">Slow 15 s</button></span></div>
    <p class="intro">One of three equal servers. It gets every request, bids for it, plans it if it wins, and keeps its own copy of the shared log. No server is in charge.</p>`;
  if (!s) return head;
  const mine = state.order.filter(id => summary(state.requests.get(id)).worker === n).slice(-40).reverse();
  const sum = state.shares.reduce((a, b) => a + b, 0);
  const slots = [...state.slots[n].entries()].slice(-28).reverse();
  const cpu = state.cpu[n];
  return head + `<div class="panels">
    <div class="panel s${n}"><h4>How busy it says it is</h4><p class="why">These six numbers become its bid. Lower cost wins work.</p>
      <div class="bid s${n}" style="border:0;padding:0;background:none"><div class="cost">${(s.cost / 1e6).toFixed(4)}</div>${MEASURES.map((m, i) => { const v = s.components[i] / 1e4; return `<div class="barline"><span>${m}</span><div class="mini"><i style="--w:${Math.min(v, 100)}%"></i></div><em>${v.toFixed(0)}%</em></div>`; }).join('')}</div></div>
    <div class="panel s${n}"><h4>This server's numbers</h4><dl class="facts">
      <dt>Work share now</dt><dd>${sum ? Math.round(100 * state.shares[n - 1] / sum) + '%' : '–'}</dd>
      <dt>Waiting to plan</dt><dd>${fmt(s.queue_len)}</dd><dt>Plans made</dt><dd>${fmt(s.jobs_done)}</dd><dt>Take messages</dt><dd>${fmt(s.takes)}</dd>
      <dt>Log</dt><dd>slot ${fmt(s.applied)} (seen ${fmt(s.max_slot_seen)})</dd>
      <dt>Log proposals</dt><dd>${fmt(s.proposals)}, ${fmt(s.slots_lost)} lost a slot and retried</dd>
      <dt>Re-bids after suspecting a server</dt><dd>${fmt(s.rebids_after_suspicion)} (${fmt(s.wrong_suspicions)} wrong)</dd>
      <dt>Recoveries</dt><dd>${fmt(s.recoveries)}${s.recoveries ? `, last ${fmt(s.last_recovery_ms)} ms` : ''}</dd>
      <dt>CPU</dt><dd>${!s.cpu_centis ? 'not reported on this system' : cpu != null ? Math.round(cpu) + '% of one thread' : '–'}</dd><dt>Memory</dt><dd>${s.rss_kb ? fmt(Math.round(s.rss_kb / 1024)) + ' MB' : 'not reported on this system'}</dd></dl></div>
    <div class="panel"><h4>The machine</h4>${specs(name)}</div>
    <div class="panel wide"><h4>Requests it planned</h4><p class="why">Newest first. Move the mouse here and this stops moving, so you can click one.</p><div class="list">${mine.map(chip).join('') || '<span class="note">None traced yet.</span>'}</div></div>
    <div class="panel wide s${n}"><h4>Its copy of the shared log</h4><p class="why">Newest slot first. One slot holds a batch of records, written together.</p>
      <div class="cells">${slots.map(([p, h]) => `<div class="cell" style="--n:0;animation:none"><u>slot ${p}</u>${h.count} record${h.count > 1 ? 's' : ''}${h.started ? `<br>${h.started} started` : ''}${h.taken ? `<br>${h.taken} taken` : ''}</div>`).join('') || '<span class="note">Empty so far.</span>'}</div></div>
  </div>`;
}

function pcPage(lane) {
  const name = PCS[lane], tag = lane + 4;
  const ids = state.order.filter(id => state.requests.get(id).lane === lane);
  const done = ids.map(id => summary(state.requests.get(id))).filter(s => s.tTake != null);
  const times = done.map(s => Math.max(s.tTake - s.t0, 0)).sort((a, b) => a - b);
  const q = p => times.length ? times[Math.min(times.length - 1, Math.floor(p * times.length))] : null;
  const by = [1, 2, 3].map(n => done.filter(s => s.worker === n).length), total = by.reduce((a, b) => a + b, 0);
  const loads = (state.data?.loads || []).filter(l => l.machine === name).reverse();
  const untagged = ids.some(id => tagOf(id) !== tag);
  return `<div class="page-head"><h2>${name}</h2><span class="tag">client machine</span></div>
    <p class="intro">A client machine runs many simulated users. Each request goes to all three servers, and the first plan to come back is used. These users do not know which server did the work.</p>
    <div class="panels">
    <div class="panel"><h4>Its traced requests</h4><div class="big">${fmt(state.laneCount[lane])}</div>
      <p class="why">A sample of its requests, to keep the system light. The numbers below are from the newest ${fmt(done.length)}.</p>
      <dl class="facts"><dt>Typical answer time</dt><dd>${q(.5) != null ? q(.5) + ' ms' : '–'}</dd><dt>95% are faster than</dt><dd>${q(.95) != null ? q(.95) + ' ms' : '–'}</dd></dl></div>
    <div class="panel"><h4>Who answered it</h4><p class="why">Which server planned its traced requests.</p>
      <div class="shares">${[1, 2, 3].map(n => `<i style="width:${total ? 100 * by[n - 1] / total : 0}%;background:${COLORS[n]}"></i>`).join('')}</div>
      <dl class="facts">${[1, 2, 3].map(n => `<dt>S${n}</dt><dd>${fmt(by[n - 1])}${total ? ` (${Math.round(100 * by[n - 1] / total)}%)` : ''}</dd>`).join('')}</dl></div>
    <div class="panel"><h4>The machine</h4>${specs(name)}
      ${loads.length ? `<h4 style="margin-top:12px">Loads started here</h4><dl class="facts">${loads.slice(0, 4).map(l => `<dt>${l.users} users, ${l.seconds} s</dt><dd>${l.status === 'done' ? `${fmt(l.completed)} done, ${fmt(l.failed)} failed, ${fmt(l.throughput)} / s` : esc(l.status)}</dd>`).join('')}</dl>` : ''}</div>
    <div class="panel wide"><h4>Its newest requests</h4><p class="why">Move the mouse here and this stops moving, so you can click one.</p><div class="list">${ids.slice(-40).reverse().filter(id => summary(state.requests.get(id)).tTake != null).map(chip).join('') || '<span class="note">None yet. Start a load or send a request.</span>'}</div>
      ${untagged ? `<p class="note">Some of these requests carry no machine tag, so this list is partly a guess by user ID.</p>` : ''}</div>
  </div>`;
}

// ---------------------------------------------------------------------------
// The card: a dot grows into a square
// ---------------------------------------------------------------------------

const card = $('card'), scrim = $('scrim');
let origin = null, lastCard = '';

function openCard(what, from) {
  state.open = what;
  origin = from;
  renderCard(true);
  card.hidden = false; scrim.hidden = false;
  card.classList.remove('moving');
  const dx = from.x - innerWidth / 2, dy = from.y - innerHeight / 2;
  card.style.opacity = '.4'; card.style.borderRadius = '50%';
  card.style.transform = `translate(calc(-50% + ${dx}px), calc(-50% + ${dy}px)) scale(.012)`;
  card.getBoundingClientRect();
  requestAnimationFrame(() => {
    card.classList.add('moving');
    card.style.opacity = '1'; card.style.borderRadius = '16px';
    card.style.transform = 'translate(-50%, -50%) scale(1)';
    scrim.classList.add('on');
  });
  $('card-close').focus({ preventScroll: true });
}

function closeCard() {
  if (!state.open) return;
  state.open = null;
  const from = origin || { x: innerWidth / 2, y: innerHeight / 2 };
  card.style.opacity = '0'; card.style.borderRadius = '50%';
  card.style.transform = `translate(calc(-50% + ${from.x - innerWidth / 2}px), calc(-50% + ${from.y - innerHeight / 2}px)) scale(.012)`;
  scrim.classList.remove('on');
  setTimeout(() => { if (!state.open) { card.hidden = true; scrim.hidden = true; } }, 460);
}
$('card-close').addEventListener('click', closeCard);
scrim.addEventListener('click', closeCard);

function renderCard(fresh) {
  if (!state.open) return;
  const r = state.requests.get(state.open.id);
  if (!r) return;
  const key = r.id + ':' + r.events.length;
  if (key === lastCard && !fresh) return;
  lastCard = key;
  const body = $('card-body'), top = body.scrollTop;
  body.classList.toggle('still', !fresh);
  body.innerHTML = requestCard(r);
  body.scrollTop = fresh ? 0 : top;
}

function journey(s, c) {
  const rel = t => t == null ? null : '+' + Math.max(t - s.t0, 0) + ' ms';
  const steps = [['Sent to all 3', rel(s.t0)], ['Bids in', rel(s.tDecided)], ['Worker starts', rel(s.tStart)], ['Resources claimed', s.claims.length ? rel(s.tClaim) : null],
    ['Plan sent', rel(s.tPlan)], ['Client took it', rel(s.tTake)], ['In shared log', s.tLog != null ? rel(s.tLog) : null]];
  return `<div class="journey" style="--c:${c}">${steps.map(([name, at]) => `<div class="step ${at ? 'done' : ''}"><b>${name}</b><span>${at || '…'}</span></div>`).join('')}</div>`;
}

function bidCards(a) {
  const winner = [...a.decided.values()].map(d => d.winner).find(w => w != null);
  const costs = [...a.bids.values()].map(b => b.cost), low = costs.length ? Math.min(...costs) : null;
  return `<div class="bids">${[1, 2, 3].map(n => {
    const b = a.bids.get(n), won = winner === n;
    if (!b) return `<div class="bid s${n}"><h5>S${n}</h5><div class="none">No bid: this server was silent, too busy, or left out of this attempt.</div></div>`;
    const lines = b.components ? MEASURES.map((m, i) => { const v = b.components[i] / 1e4; return `<div class="barline"><span>${m}</span><div class="mini"><i style="--w:${Math.min(v, 100)}%"></i></div><em>${v.toFixed(0)}%</em></div>`; }).join('') : '';
    return `<div class="bid s${n} ${won ? 'won' : ''}"><h5>S${n}${won ? '<span class="crown">WINS</span>' : ''}</h5><div class="cost">${(b.cost / 1e6).toFixed(4)}</div>${lines}${b.cost === low && !won ? '<div class="note">Lowest number, but close enough to count as a tie, and the tie rule picked another server.</div>' : ''}</div>`;
  }).join('')}</div>`;
}

function logRows(r, s) {
  const mine = [...s.log.values()].sort((a, b) => a.position - b.position);
  if (!mine.length) return '<p class="say">Nothing has reached the log yet. The client already has its plan: in this design the log only records what happened, in the background, and nobody waits for it.</p>';
  // This request's slots and the slot on each side of them, with a mark where slots are skipped.
  const own = mine.slice(-8).map(m => m.position);
  const list = [...new Set([...own, own[0] - 1, own[own.length - 1] + 1])].filter(p => p >= 0).sort((a, b) => a - b);
  return [1, 2, 3].map(n => {
    const slots = state.slots[n], oldest = slots.size ? slots.keys().next().value : Infinity, applied = state.status[n - 1]?.applied ?? 0;
    const cells = [];
    list.forEach((p, i) => {
      if (i && p !== list[i - 1] + 1) cells.push(`<div class="cell skip" style="--n:${i}">⋯</div>`);
      const m = mine.find(x => x.position === p), held = slots.get(p);
      if (m && m.at[n] != null) {
        const others = held ? Math.max(held.count - m.records.length, 0) : 0;
        cells.push(`<div class="cell mine" style="--n:${i}"><u>slot ${p}</u>${m.records.map(x => `${esc(x.what)} by S${x.origin}`).join('<br>')}${others ? `<br>+${others} other${others > 1 ? 's' : ''}` : ''}</div>`);
      } else if (m) cells.push(`<div class="cell gap" style="--n:${i}"><u>slot ${p}</u>not here yet</div>`);
      else if (held) cells.push(`<div class="cell" style="--n:${i}"><u>slot ${p}</u>${held.count} record${held.count > 1 ? 's' : ''}</div>`);
      else if (p > applied) cells.push(`<div class="cell gap empty" style="--n:${i}"><u>slot ${p}</u>empty</div>`);
      else cells.push(`<div class="cell gap" style="--n:${i}"><u>slot ${p}</u>${p < oldest ? 'older' : 'not counted'}</div>`);
    });
    const last = mine[mine.length - 1].at[n];
    return `<div class="logrow s${n}"><b>S${n}</b><div class="cells">${cells.join('')}</div><em>${last != null ? '+' + Math.max(last - s.t0, 0) + ' ms' : 'waiting'}</em></div>`;
  }).join('');
}

function requestCard(r) {
  const s = summary(r), worker = s.worker, c = worker ? COLORS[worker] : '#ffffff', inc = s.incident;
  const tags = inc ? [CATEGORY[inc.category] || inc.category, 'zone ' + inc.zone, 'severity ' + inc.severity + ' of 5'] : [];
  const tag = tagOf(r.id);
  if (tag >= 4 && tag <= 6) tags.unshift('from PC' + tag);
  const attempts = [...s.attempts.keys()].sort((a, b) => a - b), taken = s.tTake != null;
  const planEntry = s.plans.find(p => p.node === worker && p.attempt === s.attempt) || s.plans[s.plans.length - 1], plan = planEntry && planEntry.plan;
  const decisions = att => [...s.attempts.get(att).decided.entries()].sort((a, b) => a[0] - b[0]).map(([n, d]) => `S${n} chose ${d.winner ? 'S' + d.winner : 'nobody'}${d.late ? ' (after a late bid)' : ''}`).join(' · ');
  return `
    <div class="head"><h2 id="card-title">${esc(short(r.id))}</h2><div class="tags">
      ${tags.map(t => `<span class="tag">${esc(t)}</span>`).join('')}
      ${taken ? `<span class="tag ok">answered in ${Math.max(s.tTake - s.t0, 0)} ms</span>` : '<span class="tag">in progress</span>'}
      ${s.retries ? `<span class="tag warn">client re-sent it ${Math.ceil(s.retries / 3) || 1}×</span>` : ''}
      ${attempts.length > 1 ? `<span class="tag warn">${attempts.length} bidding attempts</span>` : ''}
    </div></div>
    <section class="block" style="--i:0"><h4>The journey</h4>${journey(s, c)}</section>
    <section class="block" style="--i:1"><h4>The bidding</h4>
      <p class="say">Each server turns six measurements into one cost. The lowest cost wins and starts planning at once. Costs that are very close count as a tie, and the tie is broken at random.</p>
      ${attempts.length ? attempts.map(a => `${attempts.length > 1 ? `<p class="note">Attempt ${a}</p>` : ''}${bidCards(s.attempts.get(a))}<div class="note">${decisions(a)}</div>`).join('') : '<p class="note">No bids were recorded for this request.</p>'}
    </section>
    <section class="block" style="--i:2"><h4>The answer</h4><div class="two">
      <div>${plan ? `<dl class="facts">
        <dt>Planned by</dt><dd style="color:${c}">S${planEntry.node}, attempt ${planEntry.attempt}</dd>
        <dt>Priority</dt><dd>${fmt(plan.priority)}</dd>
        <dt>Route</dt><dd><span class="route">${plan.route.length ? plan.route.map(z => `<i>${z}</i>`).join('→') : '–'}</span></dd>
        <dt>Resources</dt><dd>${plan.items.length ? plan.items.map(i => `${esc(i.kind)} (zone ${i.zone}, travel ${fmt(i.eta)})`).join('<br>') : 'none assigned'}</dd>
        <dt>Actions</dt><dd>${plan.actions.map(esc).join(', ') || '–'}</dd>
        ${plan.unmet.length ? `<dt>Not found</dt><dd>${plan.unmet.map(esc).join(', ')}</dd>` : ''}
        <dt>Scenarios run</dt><dd>${fmt(plan.rounds)}</dd>
        ${s.claims.length ? `<dt>Claims</dt><dd>${s.claims.map(k => `S${k.node}'s claim ${k.granted ? 'granted' : 'refused (' + esc(k.reason) + ')'}`).join('<br>')}</dd>` : ''}
      </dl>` : '<p class="note">The planning server has not sent a plan yet.</p>'}</div>
      <div><p class="say">The client takes the first plan to arrive, then tells every server with <b>Take</b>.</p>
        <div class="acks">${[1, 2, 3].map(n => { const t = s.takes.get(n); return `<div class="ack ${t != null ? 'yes' : 'no'}"><b>S${n}</b>${t != null ? 'got Take, +' + Math.max(t - s.t0, 0) + ' ms' : 'no Take yet'}</div>`; }).join('')}</div>
        ${s.notTaken.length ? `<p class="note">A second plan was refused with NotTaken on ${s.notTaken.map(x => 'S' + x.node).join(', ')}.</p>` : ''}
      </div></div></section>
    <section class="block" style="--i:3"><h4>How it is written in the shared log</h4>
      <p class="say">All three servers keep the same log, slot by slot. One slot can hold a batch of records. Bright boxes are this request's slots, as each server reports them.</p>
      ${s.tLog != null && s.tTake != null && s.tLog - s.tTake > 1000 ? `<p class="note">The log recorded this ${((s.tLog - s.tTake) / 1000).toFixed(1)} s after the client had its answer. Nobody waits for it: it only keeps the record, in the background.</p>` : ''}
      ${s.log.size > 2 ? `<p class="note">This request is in ${s.log.size} slots. A record is tried again if its proposal loses a slot, and other servers also write it if it is late, so copies can appear.</p>` : ''}
      ${logRows(r, s)}</section>
    <section class="block" style="--i:4"><details class="raw"><summary>Every recorded step (${r.events.length})</summary>
        <table class="events"><thead><tr><th>Time</th><th>Server</th><th>Step</th></tr></thead><tbody>
        ${[...r.events].sort((a, b) => a.t - b.t).map(e => `<tr><td>+${Math.max(e.t - s.t0, 0)} ms</td><td>S${e.node}</td><td>${esc(words(e))}</td></tr>`).join('')}
        </tbody></table></details>
      <p class="truth">Everything here was reported by the servers for this exact request. Times come from each server's own clock, so small differences between servers may be clock offset.</p></section>`;
}

function words(e) {
  const v = e.v;
  switch (e.k) {
    case 'RequestIn': return v.retry ? 'request arrived again (a resend)' : 'request arrived';
    case 'BidOut': return `sent its bid, cost ${(v.cost / 1e6).toFixed(4)} (attempt ${v.attempt})`;
    case 'BidIn': return `got S${v.from}'s bid, cost ${(v.cost / 1e6).toFixed(4)}`;
    case 'Decided': return `decided: ${v.winner ? 'S' + v.winner : 'nobody'}${v.late ? ', after a late bid' : ''}`;
    case 'PlanStart': return 'started planning';
    case 'ClaimAnswer': return v.granted ? 'a resource owner granted its claim' : `a resource owner refused its claim: ${v.reason}`;
    case 'PlanSent': return 'sent its plan to the client';
    case 'TakeIn': return `got Take: the client took S${v.worker}'s plan`;
    case 'NotTakenIn': return `got NotTaken: the client took S${v.worker}'s plan instead`;
    case 'LogProposed': return `asked the log to record ${v.what}`;
    case 'LogApplied': return `log slot ${v.position}: ${v.what}, written by S${v.origin}`;
    default: return e.k;
  }
}

document.addEventListener('click', e => {
  const b = e.target.closest('[data-req]');
  if (!b || !state.requests.has(b.dataset.req)) return;
  const from = centre(b);
  if (state.open) { state.open = { kind: 'request', id: b.dataset.req }; origin = from; renderCard(true); }
  else openCard({ kind: 'request', id: b.dataset.req }, from);
});

// ---------------------------------------------------------------------------
// Controls and talking to the server
// ---------------------------------------------------------------------------

let toastTimer;
function toast(text) { const t = $('toast'); t.textContent = text; t.hidden = false; clearTimeout(toastTimer); toastTimer = setTimeout(() => { t.hidden = true; }, 5000); }

async function post(path, body) {
  try {
    const res = await fetch(path, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body || {}) });
    const data = await res.json();
    if (!res.ok) { toast(data.error || 'That did not work.'); return null; }
    return data;
  } catch (err) { toast('The live server does not answer.'); return null; }
}

let pendingOpen = null;
$('b-fire').addEventListener('click', async () => {
  const b = $('b-fire');
  b.disabled = true;
  const data = await post('/api/live/fire', { category: $('c-cat').value, severity: 4 });
  b.disabled = false;
  if (data) pendingOpen = { id: data.request, at: performance.now() };
});
$('b-load').addEventListener('click', () => {
  const [users, think] = $('c-pace').value.split(',').map(Number);
  post('/api/live/load', { users, think_ms: think, seconds: +$('c-secs').value });
});
$('b-check').addEventListener('click', () => { checkShown = null; post('/api/live/check'); });

function setFrozen(on) {
  state.frozen = on;
  const b = $('b-freeze');
  b.textContent = on ? 'Unfreeze' : 'Freeze screen';
  b.setAttribute('aria-pressed', on);
}
$('b-freeze').addEventListener('click', () => setFrozen(!state.frozen));
addEventListener('keydown', e => {
  if (e.key === 'Escape') closeCard();
  if (e.code === 'Space' && !e.target.closest('button, select, input, summary')) { e.preventDefault(); setFrozen(!state.frozen); }
});

let checkShown = null, checkAt = 0, topAt = 0;
function drawTop() {
  const data = state.data, now = performance.now();
  // Counters change once a second: fast enough to be live, slow enough to be read.
  if (now - topAt >= 1000 && !state.frozen) {
    topAt = now;
    $('k-rate').textContent = fmt(Math.round(state.rate));
    $('k-total').textContent = fmt(state.total);
    [0, 1, 2].forEach(i => { $(`pc${i}-n`).textContent = fmt(state.laneCount[i]); });
    const done = (data.loads || []).filter(l => l.status === 'done').pop();
    $('k-failed').textContent = done ? fmt(done.failed) : '–';
    $('k-load-box').title = done ? `${fmt(done.completed)} completed, p50 ${done.p50} ms, p95 ${done.p95} ms, p99 ${done.p99} ms, ${fmt(done.retried)} needed a resend` : 'Shown when a load finishes';
    $('crowd-note').textContent = `${fmt(shown)} drawn so far, of ${fmt(state.total)} real requests`;
  }
  const chk = data.check, el = $('k-check');
  if (chk) {
    // A result says what was true then; while requests keep flowing, it soon says nothing.
    if (chk.status !== checkShown) { checkShown = chk.status; checkAt = now; }
    if (chk.status !== 'checking' && now - checkAt >= 10000) { el.textContent = 'Check'; el.className = ''; }
    else { el.textContent = chk.status === 'checking' ? '…' : chk.status === 'identical' ? '✓ identical' : chk.status; el.className = chk.status === 'identical' ? 'identical' : chk.status === 'DIFFERENT' ? 'different' : ''; }
  }
  const running = (data.loads || []).filter(l => l.status === 'running'), status = $('status');
  status.className = 'status';
  if (data.error) { status.textContent = 'Cannot reach the servers: ' + data.error; status.className = 'status bad'; }
  else if (data.enabled === false) { status.textContent = 'The servers run without a trace, so bids and logs cannot be shown. Start them with --trace-every 16.'; status.className = 'status banner'; }
  else status.textContent = state.frozen ? 'Screen frozen. The system keeps running.' : running.length ? `Load running: ${running.reduce((a, l) => a + l.users, 0)} users` : '';
}

function applyMachine(m) {
  if (state.machine || !m) return;
  state.machine = m;
  $('this-machine').textContent = m.name ? `this is ${m.name}` : 'one computer, all six';
  if (m.name) {
    $('tab-' + m.name).classList.add('me');
    // A server machine sends nothing itself.
    if (m.name[0] === 'S') { $('g-fire').hidden = true; $('g-load').hidden = true; }
    if (!state.tabChosen) showTab(m.name);
  }
}

const lastCpu = {};
function measureCpu(now) {
  state.status.forEach((s, i) => {
    if (!s) return;
    const n = i + 1, old = lastCpu[n];
    if (!old) lastCpu[n] = { t: now, c: s.cpu_centis };
    else if (now - old.t >= 2000) { state.cpu[n] = Math.max(0, s.cpu_centis - old.c) / ((now - old.t) / 1000); lastCpu[n] = { t: now, c: s.cpu_centis }; }
  });
}

async function poll() {
  try {
    const res = await fetch('/api/live?after=' + state.after);
    const data = await res.json();
    state.data = data; state.after = data.next;
    state.status = data.nodes; state.rate = data.rate; state.total = data.total; state.shares = data.shares;
    applyMachine(data.machine);
    ingest(data.events);
    const now = performance.now();
    measureCpu(now);
    const key = state.status.map(s => s?.silent ? 1 : 0).join();
    if (key !== lanesKey && !stage.hidden) { lanesKey = key; drawLanes(); }
    // Only some requests are drawn, one after another, however many are running.
    if (!state.frozen && !state.open && !stage.hidden && !document.hidden && stories < MAX_STORIES && now - storyAt >= STORY_EVERY_MS && points.pc.length) {
      const asked = pendingOpen && state.requests.get(pendingOpen.id);
      const pick = asked && summary(asked).worker ? asked : state.order.slice(-30).reverse().map(id => state.requests.get(id)).find(r => r && !r.played && summary(r).worker);
      if (pick && !pick.played) playStory(pick);
    }
    drawTop();
    if (!state.frozen) { drawServers(); drawRibbon(); drawPage(); renderCard(false); }
    if (pendingOpen && state.requests.has(pendingOpen.id)) {
      const r = state.requests.get(pendingOpen.id);
      if (summary(r).worker) {
        const id = pendingOpen.id; pendingOpen = null;
        const from = stage.hidden ? { x: innerWidth / 2, y: innerHeight / 2 } : centre($('pc' + r.lane));
        setTimeout(() => { if (!state.open) openCard({ kind: 'request', id }, from); }, stage.hidden ? 200 : 6000);
      }
    } else if (pendingOpen && performance.now() - pendingOpen.at > 8000) pendingOpen = null;
  } catch (err) {
    $('status').textContent = 'The live server does not answer.'; $('status').className = 'status bad';
  }
  setTimeout(poll, 700);
}

buildTabs();
buildStage();
showTab('Overview');
measure();
setInterval(measure, 4000);
requestAnimationFrame(frame);
poll();
