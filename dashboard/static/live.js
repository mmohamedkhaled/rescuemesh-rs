// The live view. Every number on this page comes from the servers (see live.py). Dots are slowed
// down so that eyes can follow them; each card shows the real times in milliseconds.
'use strict';

const $ = id => document.getElementById(id);
const COLORS = { 1: '#4cc9f0', 2: '#ffb703', 3: '#f472b6' };
const MEASURES = ['Queue', 'CPU', 'Delay', 'Service', 'I/O', 'Reliability'];
const CATEGORY = { LabIncident: 'Lab fire', Flooding: 'Flood', PowerOutage: 'Power outage', BlockedRoad: 'Blocked road', NetworkOutage: 'Network outage', Medical: 'Medical', Technical: 'Technical' };
const PCS = ['PC 4', 'PC 5', 'PC 6'];
const MAX_REQUESTS = 1500, MAX_STORIES = 22, TAPE = 8000;

const state = {
  after: 0, requests: new Map(), order: [], tapes: { 1: [], 2: [], 3: [] }, status: [null, null, null],
  rate: 0, total: 0, shares: [0, 0, 0], traced: 0, laneCount: [0, 0, 0], open: null, paused: false, wins: {},
};

function esc(s) { return String(s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c])); }
function hash(s) { let h = 0; for (const c of s) h = (h * 31 + c.charCodeAt(0)) >>> 0; return h; }
function laneOf(id) { return hash(id.split(':')[0]) % 3; }
function fmt(n) { return n == null ? '–' : Number(n).toLocaleString('en-US'); }
function short(id) { const [c, s] = id.split(':'); return (c.length > 7 ? '…' + c.slice(-5) : c) + ':' + s; }
function ms(n) { return n < 10 ? n.toFixed(1) + ' ms' : Math.round(n).toLocaleString('en-US') + ' ms'; }

// ---------------------------------------------------------------------------
// Cards on the stage
// ---------------------------------------------------------------------------

function buildStage() {
  $('clients').innerHTML = PCS.map((name, i) => `
    <button class="node pc" id="pc${i}" aria-label="${name}: requests from here">
      <h3>${name}</h3><small>client machine</small>
      <div class="n" id="pc${i}-n">0</div><div class="sub">traced requests</div>
    </button>`).join('');
  $('servers').innerHTML = [1, 2, 3].map(n => `
    <div class="node srv s${n}" id="s${n}" role="button" tabindex="0" aria-label="Server S${n}: details">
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
  [0, 1, 2].forEach(i => $('pc' + i).addEventListener('click', e => openCard({ kind: 'pc', lane: i }, centre(e.currentTarget))));
  [1, 2, 3].forEach(n => {
    const el = $('s' + n);
    const open = () => openCard({ kind: 'server', node: n }, centre(el));
    el.addEventListener('click', e => { if (!e.target.closest('button')) open(); });
    el.addEventListener('keydown', e => { if (e.key === 'Enter' && e.target === el) open(); });
  });
  document.querySelectorAll('[data-act]').forEach(b => b.addEventListener('click', () => {
    const body = b.dataset.act === 'silence' ? { action: 'silence', node: +b.dataset.n, ms: 8000 } : { action: 'slow', node: +b.dataset.n, ms: 15000 };
    post('/api/live/control', body);
  }));
}

function centre(el) { const r = el.getBoundingClientRect(); return { x: r.left + r.width / 2, y: r.top + r.height / 2 }; }

function drawServers() {
  const shares = state.shares, sum = shares.reduce((a, b) => a + b, 0);
  state.status.forEach((s, i) => {
    const n = i + 1, el = $('s' + n), badge = $(`s${n}-badge`);
    if (!s) { badge.textContent = 'no answer'; badge.className = 'badge silent'; el.classList.add('silent'); return; }
    const label = s.silent ? 'SILENT' : s.ready ? 'ready' : 'catching up';
    badge.textContent = label;
    badge.className = 'badge' + (s.silent ? ' silent' : s.ready ? '' : ' sync');
    el.classList.toggle('silent', !!s.silent);
    $(`s${n}-queue`).textContent = fmt(s.queue_len);
    $(`s${n}-cost`).textContent = (s.cost / 1e6).toFixed(3);
    $(`s${n}-share`).textContent = sum ? Math.round(100 * shares[i] / sum) + '%' : '–';
    $(`s${n}-jobs`).textContent = fmt(s.jobs_done);
    $(`s${n}-pos`).textContent = `slot ${fmt(s.applied)}` + (s.max_slot_seen > s.applied ? ` · ${fmt(s.max_slot_seen - s.applied)} behind` : '');
    const total = (s.components || []).reduce((a, b) => a + b, 0) || 1;
    const shades = ['#7dd3fc', '#60a5fa', '#a78bfa', '#fbbf24', '#34d399', '#f472b6'];
    $(`s${n}-bar`).innerHTML = (s.components || []).map((c, j) => `<i style="width:${100 * c / Math.max(total, 1)}%;background:${shades[j]}"></i>`).join('');
    const tape = state.tapes[n].slice(-34);
    const box = $(`s${n}-tape`);
    if (box.dataset.last !== String(tape.length && tape[tape.length - 1].position)) {
      box.dataset.last = tape.length ? tape[tape.length - 1].position : '';
      box.innerHTML = tape.map(c => `<i class="${c.what === 'Taken' ? 'Taken' : 'Started'}"></i>`).join('');
    }
  });
}

// ---------------------------------------------------------------------------
// Taking in events
// ---------------------------------------------------------------------------

function kindOf(e) { const k = Object.keys(e.kind)[0]; return [k, e.kind[k]]; }

function ingest(events) {
  for (const e of events) {
    const [k, v] = kindOf(e);
    if (k === 'LogApplied') {
      const tape = state.tapes[e.node];
      tape.push({ position: v.position, origin: v.origin, what: v.what, request: e.request, t: e.t });
      if (tape.length > TAPE) tape.shift();
    }
    let r = state.requests.get(e.request);
    if (!r) {
      if (k === 'LogApplied' || k === 'LogProposed') {
        if (!r) continue; // a log entry of a request that is not traced: the tape has it
      }
      r = { id: e.request, events: [], lane: laneOf(e.request), first: e.t, seen: performance.now(), played: false };
      state.requests.set(e.request, r);
      state.order.push(e.request);
      state.traced++;
      state.laneCount[r.lane]++;
      if (state.order.length > MAX_REQUESTS) state.requests.delete(state.order.shift());
    }
    r.events.push({ ...e, k, v });
    r.first = Math.min(r.first, e.t);
    r.changed = true;
  }
}

function summary(r) {
  const out = { attempts: new Map(), retries: 0, takes: new Map(), log: new Map(), claims: [], worker: null, attempt: null, plans: [], incident: null, notTaken: [] };
  const sorted = [...r.events].sort((a, b) => a.t - b.t);
  const att = a => { if (!out.attempts.has(a)) out.attempts.set(a, { bids: new Map(), decided: new Map(), parts: new Map() }); return out.attempts.get(a); };
  for (const e of sorted) {
    const { k, v, node, t } = e;
    if (k === 'RequestIn') { if (v.retry) out.retries++; out.incident = v.incident; out.t0 = out.t0 ?? t; }
    if (k === 'BidOut') { const a = att(v.attempt); a.bids.set(node, { cost: v.cost, components: v.components, t }); }
    if (k === 'BidIn') { const a = att(v.attempt); if (!a.bids.has(v.from)) a.bids.set(v.from, { cost: v.cost, t }); }
    if (k === 'Decided') { att(v.attempt).decided.set(node, { winner: v.winner, t, late: v.late }); out.tDecided = out.tDecided ?? t; }
    if (k === 'PlanStart') { out.tStart = out.tStart ?? t; }
    if (k === 'ClaimAnswer') { out.claims.push({ ...v, node, t }); out.tClaim = out.tClaim ?? t; }
    if (k === 'PlanSent') { out.plans.push({ node, plan: v.plan, attempt: v.attempt, t }); out.tPlan = out.tPlan ?? t; }
    if (k === 'TakeIn') { if (!out.takes.has(node)) out.takes.set(node, t); out.worker = v.worker; out.attempt = v.attempt; out.tTake = out.tTake ?? t; }
    if (k === 'NotTakenIn') { out.notTaken.push({ node, t }); }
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
  return out;
}

function chip(id) {
  const r = state.requests.get(id), s = summary(r);
  const total = s.tTake != null ? s.tTake - s.t0 : null;
  return `<button class="chip ${s.worker ? 'w' + s.worker : ''}" data-req="${esc(id)}" title="Open request ${esc(id)}">${esc(short(id))}${s.worker ? ` <b>S${s.worker}</b>` : ''}${total != null ? ` ${Math.max(total, 0)} ms` : ''}</button>`;
}

let ribbonAt = 0;
function drawRibbon() {
  // Finished requests only, and not on every poll: a row that never stops moving cannot be clicked.
  if (performance.now() - ribbonAt < 1300) return;
  ribbonAt = performance.now();
  const newest = state.order.slice(-80).filter(id => { const r = state.requests.get(id); return r && summary(r).tTake != null; }).slice(-14).reverse();
  const box = $('ribbon');
  const known = new Map([...box.children].map(c => [c.dataset.req, c]));
  const frag = document.createDocumentFragment();
  for (const id of newest) {
    const r = state.requests.get(id);
    if (!r) continue;
    let el = known.get(id);
    if (!el || r.changedChip) {
      const t = document.createElement('template');
      t.innerHTML = chip(id);
      const fresh = t.content.firstChild;
      if (el) fresh.style.animation = 'none';
      el = fresh;
      r.changedChip = false;
    }
    frag.appendChild(el);
  }
  box.replaceChildren(frag);
}

// ---------------------------------------------------------------------------
// Dots
// ---------------------------------------------------------------------------

const canvas = $('flow'), ctx = canvas.getContext('2d'), stage = $('stage');
let catchable = null, dots = [], clock = 0, lastFrame = performance.now(), crowdDebt = 0, hover = null, pointer = null, slow = 1, stories = 0;
const reduced = matchMedia('(prefers-reduced-motion: reduce)').matches;

function size() {
  const ratio = devicePixelRatio || 1, r = stage.getBoundingClientRect();
  canvas.width = r.width * ratio; canvas.height = r.height * ratio;
  ctx.setTransform(ratio, 0, 0, ratio, 0, 0);
}
addEventListener('resize', size);

function anchor(el, side) {
  const s = stage.getBoundingClientRect(), r = el.getBoundingClientRect();
  const x = side === 'right' ? r.right - s.left : r.left - s.left;
  return { x, y: r.top + r.height / 2 - s.top };
}
const pcPoint = lane => anchor($('pc' + lane), 'right');
const srvPoint = n => anchor($('s' + n), 'left');

function addDot(d) { dots.push({ start: clock + (d.delay || 0), dur: 900, r: 3, color: '#fff', bend: 0, ...d }); }

function position(d, u) {
  const a = d.from(), b = d.to();
  const mx = (a.x + b.x) / 2 + (d.bendX || 0), my = (a.y + b.y) / 2 + d.bend;
  const v = 1 - u;
  return { x: v * v * a.x + 2 * v * u * mx + u * u * b.x, y: v * v * a.y + 2 * v * u * my + u * u * b.y };
}

// One request's whole trip, in the order the protocol works, using who really won.
function playStory(r) {
  if (r.played) return;
  const s = summary(r);
  r.played = true;
  if (stories >= MAX_STORIES || state.paused) return;
  stories++;
  const lane = r.lane, pc = () => pcPoint(lane);
  // Requests arrive here in batches, one poll at a time. Spreading them out shows the steady stream they were.
  const start = Math.random() * 400;
  const servers = [1, 2, 3].filter(n => state.status[n - 1] && !state.status[n - 1].silent);
  let t = start;
  [1, 2, 3].forEach((n, i) => addDot({ req: r.id, from: pc, to: () => srvPoint(n), dur: 1000, delay: start + i * 35, r: 4.5, color: '#fff', bend: (i - 1) * 26, onEnd: i === 1 ? () => flash(r, s) : null }));
  t += 1050;
  servers.forEach(a => servers.forEach(b => {
    if (a !== b) addDot({ req: r.id, from: () => srvPoint(a), to: () => srvPoint(b), dur: 560, delay: t, r: 2.2, color: COLORS[a], bendX: -44 });
  }));
  t += 620;
  const worker = s.worker;
  if (worker) {
    addDot({ req: r.id, from: () => srvPoint(worker), to: pc, dur: 1050, delay: t, r: 5, color: COLORS[worker], bend: -14 });
    t += 1080;
    [1, 2, 3].forEach((n, i) => addDot({ req: r.id, from: pc, to: () => srvPoint(n), dur: 760, delay: t + i * 25, r: 2.4, color: COLORS[worker], bend: (i - 1) * 18 }));
    t += 800;
    [1, 2, 3].forEach((n, i) => addDot({ from: () => srvPoint(n), to: pc, dur: 620, delay: t + i * 25, r: 1.6, color: '#7f93a7', bend: (i - 1) * -18 }));
  }
  addDot({ from: pc, to: pc, dur: 1, delay: t + 700, r: 0, onEnd: () => { stories--; } });
}

function flash(r, s) {
  if (!s.worker) return;
  const el = $('s' + s.worker);
  el.classList.add('win');
  clearTimeout(state.wins[s.worker]);
  state.wins[s.worker] = setTimeout(() => el.classList.remove('win'), 1100);
}

function crowd(dt) {
  if (state.paused || state.rate <= 0) return;
  // Real rate, capped at what eyes can read. The caption says how many requests one dot stands for.
  const wanted = Math.min(state.rate, 45);
  crowdDebt += wanted * dt / 1000;
  const sum = state.shares.reduce((a, b) => a + b, 0);
  while (crowdDebt >= 1) {
    crowdDebt--;
    let pick = Math.random() * (sum || 3), n = 1;
    for (let i = 0; i < 3; i++) { pick -= sum ? state.shares[i] : 1; if (pick <= 0) { n = i + 1; break; } }
    const lane = Math.floor(Math.random() * 3), bend = (Math.random() - .5) * 90, dur = 800 + Math.random() * 500;
    addDot({ from: () => pcPoint(lane), to: () => srvPoint(n), dur, r: 1.5, color: '#55677a', bend, crowd: true });
  }
}

// The links themselves: each client machine connects to all three servers.
function lanes() {
  ctx.lineWidth = 1; ctx.strokeStyle = '#1c2835';
  for (let lane = 0; lane < 3; lane++) for (let n = 1; n <= 3; n++) {
    const a = pcPoint(lane), b = srvPoint(n), silent = state.status[n - 1]?.silent;
    ctx.setLineDash(silent ? [4, 7] : []);
    ctx.beginPath(); ctx.moveTo(a.x, a.y);
    ctx.bezierCurveTo(a.x + (b.x - a.x) * .4, a.y, a.x + (b.x - a.x) * .6, b.y, b.x, b.y);
    ctx.stroke();
  }
  ctx.setLineDash([]);
}

function frame(now) {
  const dt = Math.min(now - lastFrame, 100);
  lastFrame = now;
  const r = stage.getBoundingClientRect();
  ctx.clearRect(0, 0, r.width, r.height);
  // Near a dot you can click, everything slows, so that it is easy to catch.
  const want = hover ? .12 : 1;
  slow += (want - slow) * .14;
  if (!state.paused && !reduced) clock += dt * slow;
  else if (!state.paused) clock += dt;
  crowd(dt);
  lanes();
  hover = null;
  let best = 70 * 70;
  const alive = [];
  for (const d of dots) {
    const u = (clock - d.start) / d.dur;
    if (u >= 1) { if (d.onEnd) d.onEnd(); continue; }
    alive.push(d);
    if (u < 0 || d.r === 0) continue;
    const ease = u * u * (3 - 2 * u), p = position(d, ease);
    if (d.req) {
      const q = position(d, Math.max(0, ease - .07));
      ctx.strokeStyle = d.color; ctx.globalAlpha = .35; ctx.lineWidth = d.r * .9; ctx.lineCap = 'round';
      ctx.beginPath(); ctx.moveTo(q.x, q.y); ctx.lineTo(p.x, p.y); ctx.stroke(); ctx.globalAlpha = 1;
      if (pointer) {
        const dist = (pointer.x - p.x) ** 2 + (pointer.y - p.y) ** 2;
        if (dist < best) { best = dist; hover = { req: d.req, x: p.x, y: p.y }; }
      }
    }
    ctx.globalAlpha = d.crowd ? .7 : 1;
    ctx.fillStyle = d.color;
    if (!d.crowd) { ctx.shadowColor = d.color; ctx.shadowBlur = 12; }
    ctx.beginPath(); ctx.arc(p.x, p.y, d.r, 0, 7); ctx.fill();
    ctx.shadowBlur = 0; ctx.globalAlpha = 1;
  }
  dots = alive;
  if (hover) {
    ctx.strokeStyle = '#fff'; ctx.lineWidth = 1.5;
    ctx.beginPath(); ctx.arc(hover.x, hover.y, 13, 0, 7); ctx.stroke();
    ctx.font = '12px ui-monospace, Menlo, monospace'; ctx.fillStyle = '#fff';
    ctx.fillText(short(hover.req), hover.x + 15, hover.y - 10);
  }
  catchable = hover && pointer && (pointer.x - hover.x) ** 2 + (pointer.y - hover.y) ** 2 < 34 * 34 ? hover : null;
  stage.classList.toggle('hot', !!catchable);
  requestAnimationFrame(frame);
}

stage.addEventListener('pointermove', e => { const r = stage.getBoundingClientRect(); pointer = { x: e.clientX - r.left, y: e.clientY - r.top }; });
stage.addEventListener('pointerleave', () => { pointer = null; });
stage.addEventListener('click', e => {
  if (!catchable) return;
  const r = stage.getBoundingClientRect();
  e.stopPropagation();
  openCard({ kind: 'request', id: catchable.req }, { x: catchable.x + r.left, y: catchable.y + r.top });
}, true);

// ---------------------------------------------------------------------------
// The card: a dot grows into a square
// ---------------------------------------------------------------------------

const card = $('card'), scrim = $('scrim');
let origin = null, lastHtmlKey = '';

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
addEventListener('keydown', e => { if (e.key === 'Escape') closeCard(); });

function renderCard(fresh) {
  if (!state.open) return;
  const body = $('card-body'), what = state.open;
  let html = '', key = '';
  if (what.kind === 'request') {
    const r = state.requests.get(what.id);
    if (!r) return;
    key = 'r' + what.id + ':' + r.events.length + ':' + nearbyKey(r);
    if (key === lastHtmlKey && !fresh) return;
    html = requestCard(r);
  } else if (what.kind === 'server') {
    key = 's' + what.node + JSON.stringify(state.status[what.node - 1]) + state.tapes[what.node].length;
    if (key === lastHtmlKey && !fresh) return;
    html = serverCard(what.node);
  } else {
    key = 'p' + what.lane + state.traced;
    if (key === lastHtmlKey && !fresh) return;
    html = pcCard(what.lane);
  }
  lastHtmlKey = key;
  const top = body.scrollTop;
  body.classList.toggle('still', !fresh);
  body.innerHTML = html;
  if (!fresh) body.scrollTop = top; else body.scrollTop = 0;
}

function nearbyKey(r) { return state.tapes[1].length + state.tapes[2].length + state.tapes[3].length > 0 && r.events.some(e => e.k === 'LogApplied') ? 'log' : ''; }

function journey(s, c) {
  const rel = t => t == null ? null : '+' + Math.max(t - s.t0, 0) + ' ms';
  const logged = s.log.size > 0 && s.tLog != null;
  const steps = [
    ['Sent to all 3', rel(s.t0)], ['Bids in', rel(s.tDecided)], ['Worker starts', rel(s.tStart)],
    ['Resources claimed', s.claims.length ? rel(s.tClaim) : null], ['Plan sent', rel(s.tPlan)], ['Client took it', rel(s.tTake)], ['In shared log', logged ? rel(s.tLog) : null],
  ];
  return `<div class="journey" style="--c:${c}">${steps.map(([name, at]) => `<div class="step ${at ? 'done' : ''}"><b>${name}</b><span>${at || '…'}</span></div>`).join('')}</div>`;
}

function bidCards(s, attempt, a) {
  const winner = [...a.decided.values()].map(d => d.winner).find(w => w != null);
  const costs = [...a.bids.values()].map(b => b.cost);
  const low = costs.length ? Math.min(...costs) : null;
  return `<div class="bids">${[1, 2, 3].map(n => {
    const b = a.bids.get(n), won = winner === n;
    if (!b) return `<div class="bid s${n}"><h5>S${n}</h5><div class="none">No bid: this server was silent, too busy, or left out of this attempt.</div></div>`;
    const lines = b.components ? MEASURES.map((m, i) => { const v = b.components[i] / 1e4; return `<div class="barline"><span>${m}</span><div class="mini"><i style="--w:${Math.min(v, 100)}%"></i></div><em>${v.toFixed(0)}%</em></div>`; }).join('') : '';
    return `<div class="bid s${n} ${won ? 'won' : ''}"><h5>S${n}${won ? '<span class="crown">WINS</span>' : ''}</h5><div class="cost">${(b.cost / 1e6).toFixed(4)}</div>${lines}${b.cost === low && !won ? '<div class="note">Lowest number, but close enough to count as a tie, and the tie rule picked another server.</div>' : ''}</div>`;
  }).join('')}</div>`;
}

function slotsOf(n) {
  const slots = new Map();
  for (const c of state.tapes[n]) {
    if (!slots.has(c.position)) slots.set(c.position, []);
    slots.get(c.position).push(c);
  }
  return slots;
}

function logRows(r, s) {
  const mine = [...s.log.values()].sort((a, b) => a.position - b.position);
  if (!mine.length) return '<p class="say">Nothing has reached the log yet. The client already has its plan: in this design the log only records what happened, in the background, and nobody waits for it.</p>';
  // This request's slots and the slot on each side of them, with a mark where slots are skipped.
  const shown = mine.slice(-8).map(m => m.position);
  const wanted = new Set([...shown, shown[0] - 1, shown[shown.length - 1] + 1]);
  const list = [...wanted].filter(p => p >= 0).sort((a, b) => a - b);
  return [1, 2, 3].map(n => {
    const slots = slotsOf(n), oldest = state.tapes[n].length ? state.tapes[n][0].position : Infinity;
    const applied = state.status[n - 1]?.applied ?? 0;
    const cells = [];
    list.forEach((p, i) => {
      if (i && p !== list[i - 1] + 1) cells.push(`<div class="cell skip" style="--n:${i}">⋯</div>`);
      const m = mine.find(x => x.position === p), held = slots.get(p) || [];
      if (m && m.at[n] != null) {
        const others = Math.max(held.length - held.filter(c => c.request === r.id).length, 0);
        cells.push(`<div class="cell mine" style="--n:${i}"><u>slot ${p}</u>${m.records.map(x => `${esc(x.what)} by S${x.origin}`).join('<br>')}${others ? `<br>+${others} other${others > 1 ? 's' : ''}` : ''}</div>`);
      } else if (m) {
        cells.push(`<div class="cell gap" style="--n:${i}"><u>slot ${p}</u>not here yet</div>`);
      } else if (held.length) {
        const open = held.find(c => state.requests.has(c.request));
        const tag = open ? `button data-req="${esc(open.request)}" title="Open ${esc(open.request)}"` : 'div';
        cells.push(`<${tag} class="cell" style="--n:${i}"><u>slot ${p}</u>${held.length} record${held.length > 1 ? 's' : ''}</${open ? 'button' : 'div'}>`);
      } else if (p > applied) {
        cells.push(`<div class="cell gap empty" style="--n:${i}"><u>slot ${p}</u>empty</div>`);
      } else {
        cells.push(`<div class="cell gap" style="--n:${i}"><u>slot ${p}</u>${p < oldest ? 'older' : 'no request'}</div>`);
      }
    });
    const last = mine[mine.length - 1].at[n];
    return `<div class="logrow s${n}"><b>S${n}</b><div class="cells">${cells.join('')}</div><em>${last != null ? '+' + Math.max(last - s.t0, 0) + ' ms' : 'waiting'}</em></div>`;
  }).join('');
}

function requestCard(r) {
  const s = summary(r);
  const worker = s.worker, c = worker ? COLORS[worker] : '#fff';
  const inc = s.incident;
  const tags = [];
  if (inc) tags.push(CATEGORY[inc.category] || inc.category, 'zone ' + inc.zone, 'severity ' + inc.severity + ' of 5');
  const attempts = [...s.attempts.keys()].sort((a, b) => a - b);
  const taken = s.tTake != null;
  const planEntry = s.plans.find(p => p.node === worker && p.attempt === s.attempt) || s.plans[s.plans.length - 1];
  const plan = planEntry && planEntry.plan;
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
      ${attempts.length ? attempts.map(a => `${attempts.length > 1 ? `<p class="note">Attempt ${a}</p>` : ''}${bidCards(s, a, s.attempts.get(a))}<div class="note">${decisions(a)}</div>`).join('') : '<p class="note">No bids were recorded for this request.</p>'}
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
      </div></div>
    </section>

    <section class="block" style="--i:3"><h4>How it is written in the shared log</h4>
      <p class="say">All three servers keep the same log, slot by slot. One slot can hold a batch of records. Bright boxes are this request's slots, as each server reports them.</p>
      ${s.tLog != null && s.tTake != null && s.tLog - s.tTake > 1000 ? `<p class="note">The log recorded this ${((s.tLog - s.tTake) / 1000).toFixed(1)} s after the client had its answer. Nobody waits for it: it only keeps the record, in the background.</p>` : ''}
      ${s.log.size > 2 ? `<p class="note">This request is in ${s.log.size} slots. A record is tried again if its proposal loses a slot, and other servers also write it if it is late, so copies can appear.</p>` : ''}
      ${logRows(r, s)}
    </section>

    <section class="block" style="--i:4">
      <details class="raw"><summary>Every recorded step (${r.events.length})</summary>
        <table class="events"><thead><tr><th>Time</th><th>Server</th><th>Step</th></tr></thead><tbody>
        ${[...r.events].sort((a, b) => a.t - b.t).map(e => `<tr><td>+${Math.max(e.t - s.t0, 0)} ms</td><td>S${e.node}</td><td>${esc(words(e))}</td></tr>`).join('')}
        </tbody></table></details>
      <p class="truth">Everything here was reported by the servers for this exact request. Times come from each server's own clock, so small differences between servers may be clock offset.</p>
    </section>`;
}

function words(e) {
  const v = e.v;
  switch (e.k) {
    case 'RequestIn': return v.retry ? 'request arrived again (a resend)' : 'request arrived';
    case 'BidOut': return `sent its bid, cost ${(v.cost / 1e6).toFixed(4)} (attempt ${v.attempt})`;
    case 'BidIn': return `got S${v.from}'s bid, cost ${(v.cost / 1e6).toFixed(4)}`;
    case 'Decided': return `decided: ${v.winner ? 'S' + v.winner : 'nobody'}${v.late ? ', after a late bid' : ''}`;
    case 'PlanStart': return 'started planning';
    case 'ClaimAnswer': return v.granted ? `resource ${short(v.owner.toString(16) + ':' + v.item)} granted` : `resource refused: ${v.reason}`;
    case 'PlanSent': return 'sent its plan to the client';
    case 'TakeIn': return `got Take: the client took S${v.worker}'s plan`;
    case 'NotTakenIn': return `got NotTaken: the client took S${v.worker}'s plan instead`;
    case 'LogProposed': return `asked the log to record ${v.what}`;
    case 'LogApplied': return `log position ${v.position}: ${v.what}, written by S${v.origin}`;
    default: return e.k;
  }
}

function serverCard(n) {
  const s = state.status[n - 1], c = COLORS[n];
  if (!s) return `<div class="head"><h2 id="card-title" style="color:${c}">S${n}</h2></div><p class="note">This server does not answer.</p>`;
  const slots = [...slotsOf(n).entries()].sort((a, b) => b[0] - a[0]).slice(0, 42);
  const recent = state.order.filter(id => { const r = state.requests.get(id); return r && summary(r).worker === n; }).slice(-16).reverse();
  return `
    <div class="head"><h2 id="card-title" style="color:${c}">S${n}</h2><div class="tags"><span class="tag ${s.silent ? 'warn' : 'ok'}">${s.silent ? 'silent' : s.ready ? 'ready' : 'catching up'}</span></div></div>
    <section class="block" style="--i:0"><h4>How busy it is now</h4>
      <div class="bid s${n}"><div class="cost">${(s.cost / 1e6).toFixed(4)}</div>${MEASURES.map((m, i) => { const v = s.components[i] / 1e4; return `<div class="barline"><span>${m}</span><div class="mini"><i style="--w:${Math.min(v, 100)}%"></i></div><em>${v.toFixed(0)}%</em></div>`; }).join('')}</div>
    </section>
    <section class="block" style="--i:1"><h4>Counters</h4><dl class="facts">
      <dt>Queue</dt><dd>${fmt(s.queue_len)}</dd><dt>Plans made</dt><dd>${fmt(s.jobs_done)}</dd><dt>Take messages</dt><dd>${fmt(s.takes)}</dd>
      <dt>Log position</dt><dd>${fmt(s.applied)} applied, ${fmt(s.max_slot_seen)} seen</dd><dt>Log proposals</dt><dd>${fmt(s.proposals)} (${fmt(s.slots_lost)} lost a slot and retried)</dd>
      <dt>Re-bids after a suspicion</dt><dd>${fmt(s.rebids_after_suspicion)} (${fmt(s.wrong_suspicions)} wrong)</dd><dt>Late bids</dt><dd>${fmt(s.late_bids)}</dd>
      <dt>Recoveries</dt><dd>${fmt(s.recoveries)}${s.recoveries ? `, last took ${fmt(s.last_recovery_ms)} ms` : ''}</dd></dl>
    </section>
    <section class="block" style="--i:2"><h4>Requests it planned</h4><div class="list" id="srv-list">${recent.map(chip).join('') || '<span class="note">None traced yet.</span>'}</div></section>
    <section class="block" style="--i:3"><h4>Newest slots in its log</h4>
      <p class="say">One slot holds a batch of records, proposed together.</p>
      <div class="cells" style="flex-wrap:wrap;justify-content:flex-start;--c:${c}">${slots.map(([p, held], i) => { const started = held.filter(x => x.what === 'Started').length, took = held.filter(x => x.what === 'Taken').length; return `<div class="cell" style="--n:${Math.min(i, 30)}"><u>slot ${p}</u>${held.length} record${held.length > 1 ? 's' : ''}<br>${started ? started + ' St ' : ''}${took ? took + ' Tk' : ''}</div>`; }).join('') || '<span class="note">Empty so far.</span>'}</div>
    </section>`;
}

function pcCard(lane) {
  const ids = state.order.filter(id => state.requests.get(id)?.lane === lane).slice(-48).reverse();
  return `
    <div class="head"><h2 id="card-title">${PCS[lane]}</h2></div>
    <section class="block" style="--i:0"><h4>Traced requests on this lane</h4>
      <div class="big">${fmt(state.laneCount[lane])}</div>
      <p class="note">Requests are placed on a lane by their user ID. The servers do not report which machine a request came from.</p></section>
    <section class="block" style="--i:1"><h4>Newest</h4><div class="list">${ids.map(chip).join('') || '<span class="note">None yet.</span>'}</div></section>`;
}

document.addEventListener('click', e => {
  const b = e.target.closest('[data-req]');
  if (!b) return;
  const id = b.dataset.req;
  if (!state.requests.has(id)) return;
  const from = centre(b);
  if (state.open) { state.open = { kind: 'request', id }; origin = from; renderCard(true); }
  else openCard({ kind: 'request', id }, from);
});

// ---------------------------------------------------------------------------
// Talking to the server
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
$('b-load').addEventListener('click', () => post('/api/live/load', { users: +$('c-users').value, seconds: +$('c-secs').value }));
$('b-check').addEventListener('click', () => { checkShown = null; post('/api/live/check'); });
$('b-pause').addEventListener('click', e => {
  state.paused = !state.paused;
  e.currentTarget.textContent = state.paused ? 'Resume drawing' : 'Pause drawing';
  e.currentTarget.setAttribute('aria-pressed', state.paused);
});

let checkShown = null, checkAt = 0;
function drawTop(data) {
  $('k-rate').textContent = fmt(Math.round(state.rate));
  $('k-total').textContent = fmt(state.total);
  $('k-traced').textContent = fmt(state.traced);
  [0, 1, 2].forEach(i => { $(`pc${i}-n`).textContent = fmt(state.laneCount[i]); });
  const done = (data.loads || []).filter(l => l.status === 'done').pop();
  const running = (data.loads || []).filter(l => l.status === 'running');
  $('k-failed').textContent = done ? fmt(done.failed) : '–';
  $('k-load-box').title = done ? `${fmt(done.completed)} completed, p50 ${done.p50} ms, p95 ${done.p95} ms, p99 ${done.p99} ms, ${fmt(done.retried)} needed a resend` : 'Shown when a load finishes';
  const chk = data.check, el = $('k-check');
  if (chk) {
    // A result says what was true then; while requests keep flowing, it soon says nothing.
    if (chk.status !== checkShown) { checkShown = chk.status; checkAt = performance.now(); }
    const fresh = chk.status === 'checking' || performance.now() - checkAt < 10000;
    if (!fresh) { el.textContent = 'Check'; el.className = ''; return afterCheck(data, running); }
    el.textContent = chk.status === 'checking' ? '…' : chk.status === 'identical' ? '✓ identical' : chk.status;
    el.className = chk.status === 'identical' ? 'identical' : chk.status === 'DIFFERENT' ? 'different' : '';
  }
  afterCheck(data, running);
}

function afterCheck(data, running) {
  const status = $('status');
  status.className = 'status';
  if (data.error) { status.textContent = 'Cannot reach the servers: ' + data.error; status.className = 'status bad'; }
  else if (data.enabled === false) { status.textContent = 'The servers run without a trace, so counters work but bids and logs cannot be shown. Start them with --trace-every 4.'; status.className = 'status banner'; }
  else status.textContent = running.length ? `Load running: ${running.map(l => l.users + ' users').join(', ')}` : 'Watching the servers';
  $('crowd-note').textContent = state.rate > 45 ? `one dim dot ≈ ${Math.round(state.rate / 45)} requests` : '';
}

async function poll() {
  try {
    const res = await fetch('/api/live?after=' + state.after);
    const data = await res.json();
    state.after = data.next;
    state.status = data.nodes;
    state.rate = data.rate; state.total = data.total; state.shares = data.shares;
    const before = new Set(state.order.slice(-40));
    ingest(data.events);
    const now = performance.now();
    for (const id of state.order.slice(-60)) {
      const r = state.requests.get(id);
      if (!r) continue;
      if (r.changed) { r.changedChip = true; r.changed = false; }
      // Wait a moment for the rest of its events, so that the dots follow who really won.
      if (!r.played && (summary(r).worker || now - r.seen > 1200)) playStory(r);
    }
    drawServers(); drawTop(data); drawRibbon(); renderCard(false);
    if (pendingOpen && state.requests.has(pendingOpen.id)) {
      const r = state.requests.get(pendingOpen.id);
      if (summary(r).worker) { const id = pendingOpen.id; pendingOpen = null; const c = pcPoint(r.lane), s = stage.getBoundingClientRect(); if (!state.open) setTimeout(() => { if (!state.open) openCard({ kind: 'request', id }, { x: c.x + s.left, y: c.y + s.top }); }, 3600); }
    } else if (pendingOpen && performance.now() - pendingOpen.at > 8000) pendingOpen = null;
  } catch (err) {
    $('status').textContent = 'The live server does not answer.'; $('status').className = 'status bad';
  }
  setTimeout(poll, 400);
}

buildStage();
size();
requestAnimationFrame(frame);
poll();
