'use strict';
// Worked examples use the production integer rules. Inputs are illustrative, never telemetry.
const FlowMath = (() => {
  const clamp = (n, lo, hi) => Math.max(lo, Math.min(hi, Number(n) || 0));
  const norm = (value, limit) => limit <= 0 ? 0 : Math.floor(clamp(value / limit, 0, 1) * 1000000);
  function bid(values, weights = [250,100,50,500,50,50]) {
    const components = [norm(values.queue + values.promised, values.maxQueue), norm(values.cpu/100,1), norm(values.rtt,20), norm(values.service,200), norm(values.io,20), norm(1-values.reliability/100,1)];
    const terms = components.map((c,i)=>c*weights[i]);
    return {components, terms, weights, cost:Math.floor(terms.reduce((a,b)=>a+b,0)/Math.max(1,weights.reduce((a,b)=>a+b,0)))};
  }
  const winner = (bids, bucket) => [...bids].sort((a,b)=>Math.floor(a.cost/Math.max(1,bucket))-Math.floor(b.cost/Math.max(1,bucket)) || a.nonce-b.nonce || a.node-b.node)[0];
  const mix64 = value => {
    let x=BigInt.asUintN(64,BigInt(value)+0x9e3779b97f4a7c15n);
    x=BigInt.asUintN(64,(x^(x>>30n))*0xbf58476d1ce4e5b9n);
    x=BigInt.asUintN(64,(x^(x>>27n))*0x94d049bb133111ebn);
    return x^(x>>31n);
  };
  function randomSelection(candidates,client=42,seq=8,attempt=1){
    if(!candidates.length)return null;
    const h=mix64(BigInt(client)^mix64(seq)^BigInt.asUintN(64,BigInt(attempt)<<48n));
    const index=Number(h%BigInt(candidates.length));
    return {hash:h.toString(),hex:'0x'+h.toString(16).padStart(16,'0'),index,node:candidates[index]};
  }
  const priority = (severity, age, congestion) => Math.min(severity,5)*10000 + Math.min(Math.max(0,Math.floor(age)),600)*10 + Math.min(congestion,50)*200 + 600;
  const retry = n => Math.min(1000*2**Math.min(20,n),4000);
  const frame = bytes => ({total:bytes+4, header:[24,16,8,0].map(shift=>(bytes>>>shift)&255)});
  const edge = (base, hazard) => base*100*(1+Math.min(hazard,3));
  const resourceCost = (distance, quantity) => distance*16+Math.floor(4000/Math.max(quantity,1));
  return {norm,bid,winner,mix64,randomSelection,priority,retry,frame,edge,resourceCost,clamp};
})();
if (typeof module !== 'undefined') module.exports = FlowMath;

const FlowWorkbench = typeof document === 'undefined' ? null : (() => {
  const esc = value => String(value ?? '').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
  const descriptions = {
    app:['Shape the incident',['Read incident','Set requirements','Calculate priority','Submit operation']],
    middleware:['Inside the middleware',['Fix request ID','Schedule retry','Choose one reply','Acknowledge plan']],
    transport:['Inside a TCP frame',['Encode payload','Prefix length','Read fragments','Deliver event']],
    loop:['Inside the IPC service',['Receive events','Own mutable state','Queue worker job','Receive result']],
    bidding:['Inside worker selection',['Measure six signals','Normalize & weight','Compare bid tuples','Select a worker']],
    log:['Inside agreement',['Propose a command','Persist at replicas','Count distinct votes','Apply the result']],
    planner:['Inside the planner',['Build travel graph','Relax shortest paths','Match resources','Assemble the plan']],
    resources:['Inside a resource claim',['Read directory row','Ask the owner','Check lease & holder','Grant or refuse']],
    wal:['Inside durable storage',['Append a record','Wait for fsync','Recover a prefix','Catch up a peer']]
  };
  const defaults = {
    app:{severity:2,age:12,congestion:3}, middleware:{retry:0,elapsed:0}, transport:{bytes:300,chunk:64,missingTail:0},
    loop:{queued:6,workers:2,service:60}, bidding:{queue:4,promised:1,maxQueue:16,cpu:30,rtt:4,service:60,io:2,reliability:98,bucket:50000,requestSeq:8,requestAttempt:1},
    log:{reachable:3,durable:2}, planner:{hazard:1,quantity:2}, resources:{lease:30000,elapsed:4500,margin:500,held:0,readVersion:12,actualVersion:12,attempt:1,currentAttempt:1}, wal:{applied:120,base:180,seen:240,durable:1}
  };
  let component='middleware', method='direct', scenario='normal', phase=0, timer=null, collapsed=false, context='', studioPolicy='metric', values=structuredClone(defaults);
  const el = sel => document.querySelector(sel);
  const fmt = n => Number(n).toLocaleString('en-US',{maximumFractionDigits:3});
  const input = (key,label,min,max,unit='',step=1) => `<label class="flow-input"><span>${label}<small>${unit}</small></span><input data-flow-value="${key}" type="number" min="${min}" max="${max}" step="${step}" value="${values[component][key]}" /></label>`;
  const equation = (label,formula,result) => `<div class="flow-equation"><span>${label}</span><code>${formula}</code><strong>${result}</strong></div>`;
  const row = (cells,head=false) => `<tr>${cells.map(x=>`<${head?'th':'td'}>${x}</${head?'th':'td'}>`).join('')}</tr>`;
  const table = (heads, rows) => `<div class="flow-table-scroll"><table class="flow-calc-table">${row(heads,true)}${rows.map(r=>row(r)).join('')}</table></div>`;
  const chip = (title,detail,kind='') => `<div class="flow-machine ${kind}"><span class="flow-machine-light"></span><b>${title}</b><small>${detail}</small></div>`;
  function shell(){return `<section id="flow-workbench" class="flow-workbench" aria-labelledby="flow-lab-title"><div class="flow-lab-head"><div><span class="section-label">OPEN THE COMPONENT</span><h2 id="flow-lab-title"></h2><p id="flow-lab-caption"></p></div><button class="button ghost small" data-lab="collapse" aria-expanded="true" aria-controls="flow-lab-body">Collapse ↑</button></div><div id="flow-lab-body"><div class="flow-lab-top"><div id="flow-lab-phases" class="flow-lab-phases" aria-label="Calculation stages"></div><div class="flow-lab-transport"><button class="button secondary small" data-lab="previous" aria-label="Previous calculation">←</button><button class="button primary small" data-lab="play">Animate inside</button><button class="button secondary small" data-lab="next" aria-label="Next calculation">→</button><button class="button ghost small" data-lab="replay">↻ Replay</button></div></div><div class="flow-lab-grid"><aside class="flow-lab-inputs"><span class="section-label">CHANGE THE INPUTS</span><p>Illustrative values. Edit a number to recalculate.</p><div id="flow-lab-inputs"></div><button class="text-link" data-lab="defaults">Reset inputs</button></aside><div class="flow-lab-content"><div id="flow-lab-visual" class="flow-lab-visual"></div><div id="flow-lab-calculation" aria-live="polite" aria-atomic="true"></div></div></div><div class="flow-lab-footer"><span>WORKED EXAMPLE · <b id="flow-lab-method"></b></span><span id="flow-lab-source"></span></div></div></section>`;}
  function model() {
    const v=values[component], direct=method==='direct', fail=scenario==='quorum';
    let controls='', panels=[], machines=[], source='', note='', graphic='';
    if(component==='app') {
      controls=input('severity','Severity',1,5)+input('age','Age',0,1000,'seconds')+input('congestion','Open incidents in zone',0,100);
      const needs=['Pump','Technician',...(v.severity>=3?['Vehicle']:[]),...(v.severity>=5?['Security']:[])];
      panels=[equation('Incident','Flooding · zone 7 · severity '+v.severity,'Request (client=42, seq=8)'),table(['Rule','Required kinds'],[['Flooding','Pump + Technician'],['Severity ≥ 3','+ Vehicle'],['Severity ≥ 5','+ Security']]),equation('Priority (Flooding category weight = 6)',`${v.severity} × 10,000 + min(${v.age},600) × 10 + min(${v.congestion},50) × 200 + 6 × 100`,fmt(FlowMath.priority(v.severity,v.age,v.congestion))),equation('Typed operation','ClientOp::SubmitIncident(IncidentSpec)',needs.join(' + '))];
      machines=[chip('Incident','Flooding · zone 7'),chip('Requirements',needs.length+' slots'),chip('Priority',fmt(FlowMath.priority(v.severity,v.age,v.congestion))),chip('Client API','stable RequestId')];source='src/planner.rs · requirements / priority';
      note='Severity dominates the score. Age and local congestion add bounded urgency.';
    } else if(component==='bidding') {
      controls=input('queue','Queued / running jobs',0,100)+input('promised','Just-won jobs',0,100)+input('maxQueue','Queue limit',1,100)+input('cpu','CPU EWMA',0,100,'%')+input('rtt','Mean peer RTT',0,200,'ms')+input('service','Service EWMA',0,1000,'ms')+input('io','Fsync EWMA',0,200,'ms')+input('reliability','Answered pings EWMA',0,100,'%')+input('bucket','Bucket width',1,1000000,'millionths')+input('requestSeq','Worked request sequence',0,65535)+input('requestAttempt','Worked request attempt',1,65535);
      const b=FlowMath.bid(v), bids=[{node:1,cost:225000,nonce:9},{node:2,cost:b.cost,nonce:3},{node:3,cost:420000,nonce:1}], best=FlowMath.winner(bids,v.bucket);
      panels=[table(['Signal','Sample / limit','Weight'],[['Queue',`${v.queue}+${v.promised} / ${v.maxQueue}`,250],['CPU',`${v.cpu}% / 100%`,100],['RTT',`${v.rtt} / 20 ms`,50],['Service',`${v.service} / 200 ms`,500],['Fsync',`${v.io} / 20 ms`,50],['Loss',`1 − ${v.reliability}%`,50]]),table(['Component','Normalized (10⁶)','Weighted contribution'],b.components.map((c,i)=>[['Queue','CPU','RTT','Service','Fsync','Loss'][i],fmt(c),fmt(b.terms[i]/1000)])),table(['Peer','Cost','(bucket, nonce, ID)'],bids.map(x=>[`Node ${x.node}`,fmt(x.cost),`(${Math.floor(x.cost/v.bucket)}, ${x.nonce}, ${x.node})${x.node===best.node?' ← winner':''}`])),equation('Integer weighted mean','floor(Σ(weight × normalized) / Σweights)',`${fmt(b.cost)} / 1,000,000 → Node ${best.node} wins`)];
      machines=[chip('Raw signals','6 measurements'),chip('Cost',fmt(b.cost)),chip('Bid tuple',`(${Math.floor(b.cost/v.bucket)}, 3, 2)`),chip('Winner','Node '+best.node,'success')];source='src/loadmon.rs · components; src/select.rs · cost_micros / winner_metric';
      graphic=`<div class="flow-bid-bars" aria-label="Calculated metric bid costs">${bids.map(x=>`<div><b>Node ${x.node}</b><span><i style="--bid-width:${x.cost/10000}%;background:${x.node===best.node?'#248875':'#ed7955'}"></i></span><code>${fmt(x.cost)}</code></div>`).join('')}</div>`;
      note='All signals clamp to [0,1]. EWMA α=0.2 smooths measurements. Lowest bucket wins; then lowest nonce, then lowest node ID. These are sample metric bids; random and static policies use separate rules.';
    } else if(component==='middleware') {
      controls=input('retry','Retry exponent',0,8)+input('elapsed','Elapsed before this wait',0,60000,'ms');
      const wait=FlowMath.retry(v.retry), budget=Math.max(0,60000-v.elapsed), actual=Math.min(wait,budget);
      panels=[equation('Identity','RequestId { client: 42, seq: 8 }','Same ID on every link and retry'),equation('Exponential timeout',`min(1000 × 2^${v.retry}, 4000) = ${wait} ms; remaining deadline = ${budget} ms`,budget===0?'Deadline expired':`Next wait ≤ ${actual} ms`),table(['Arrival','Action'],[['Plan A · worker 2','Select A; send Take before returning'],['Duplicate of A','Count duplicate; keep A'],['Competing plan B','Send NotTaken naming A']]),equation('Application completion','oneshot result resolves once',direct?'Take retried per peer until Ack / deadline':'First accepted replicated result returned')];
      machines=[chip('Request','42:8'),chip('Retry timer',actual+' ms'),chip('Reply filter','A selected · B refused'),chip('Application','one result','success')];source='src/client.rs · request / on_response / resend_takes';
      note='Default timeout 1 s, maximum 4 s, overall deadline 60 s. Take acknowledgement and competing-plan handling apply to the direct path.';
    } else if(component==='transport') {
      controls=input('bytes','Encoded payload size',0,1048576,'bytes')+input('chunk','Illustrative read chunk',1,4096,'bytes')+input('missingTail','Withheld tail bytes',0,1048580,'bytes');
      const frame=FlowMath.frame(v.bytes),chunks=Math.ceil(frame.total/v.chunk);
      panels=[equation('Serialization','bincode::serialize(Frame)',`${fmt(v.bytes)} payload bytes`),equation('Wire prefix',frame.header.map(n=>n.toString(16).padStart(2,'0')).join(' '),`4-byte big-endian u32 + payload = ${fmt(frame.total)} bytes`),equation('Arbitrary TCP boundaries',`ceil(${frame.total} / ${v.chunk})`,`${chunks} illustrative chunks · read_exact reconstructs the frame`),equation('Decode only a complete frame','TCP bytes → Frame::Peer / Client / Admin → Event','Truncated or oversized frames return an error')];
      machines=[chip('Bincode',v.bytes+' bytes'),chip('Length header',frame.header.map(n=>n.toString(16).padStart(2,'0')).join(' ')),chip('TCP chunks',chunks+' reads'),chip('Event','decoded frame','success')];source='src/net.rs · read_frame / write_frame / connection';
      note='TCP is a byte stream: a read is not a message. The read-chunk size here is illustrative. Production caps frames at 512 MiB and avoids trusting large announced lengths up front.';
    } else if(component==='loop') {
      controls=input('queued','Jobs already queued / running',0,100)+input('workers','Planner threads',1,32)+input('service','Illustrative job duration',1,1000,'ms');
      const waves=Math.ceil((v.queued+1)/v.workers),rate=v.workers*1000/v.service;
      panels=[table(['Boundary','Mechanism'],[['Socket → loop','Tokio mpsc<Event>'],['Dashboard → bridge','stdin/stdout JSON (separate process)'],['Loop → planner','std::sync::mpsc<Job>']]),equation('State ownership','One event loop owns bids, requests and protocol state','No worker mutates the replicated state directly'),equation('Simple equal-duration capacity estimate',`${v.workers} × 1000 / ${v.service}; ceil((${v.queued}+1)/${v.workers}) × ${v.service}`,`${fmt(rate)} jobs/s · ${waves*v.service} ms to finish this job`),equation('Return path','Planner result → Event → conditional completion','Loop keeps serving network and disk events')];
      machines=[chip('Network tasks','socket readers'),chip('Node loop','single state owner'),chip('Worker pool',v.workers+' OS threads'),chip('Result channel','event back to loop','success')];source='src/node.rs · Event / worker pool / node loop';
      note='The capacity estimate assumes equal job times and ignores protocol, disk, and scheduling overhead. It is not a measured throughput prediction. Keep-alive and disk events get priority over new client work.';
    } else if(component==='log') {
      controls=input('reachable','Reachable replicas',1,3)+input('durable','Distinct durable acknowledgements',0,3);
      const acks=Math.min(v.reachable,v.durable),ok=acks>=2,protocol=method==='raft'?'Raft':'Paxos';
      const order=scenario==='quorum'?[3,1,2]:[1,2,3],reachable=new Set(order.slice(0,v.reachable)),durable=new Set(order.slice(0,acks));
      panels=[equation('Fixed three-peer membership','floor(N / 2) + 1; N = 3','Majority = 2'),table(['Replica','Reachable','Durable response'],[1,2,3].map(i=>['Node '+i,reachable.has(i)?'yes':'no',durable.has(i)?'yes':'not counted'])),equation('Quorum boundary',`${acks} distinct durable responses ≥ 2`,ok?(protocol==='Raft'?'May commit a current-term entry':'May choose this accepted value'):'Wait · insufficient quorum'),equation(direct?'Direct mode availability':'Conditional application',direct?'Plan / claims / Take bypass this background log':'AssignIfUnassigned → work → CompleteIfCurrent',direct?'Client may complete while recording waits':'Apply only an ordered, valid command')];
      machines=[chip('Proposer',protocol),chip('Replicas',v.reachable+' reachable'),chip('Durable quorum',acks+' / 2',ok?'success':'blocked'),chip(direct?'Background record':'State machine',ok?'ordered prefix':'waiting',ok?'success':'blocked')];source=method==='raft'?'src/raft/mod.rs · votes / current-term commit':'src/paxos/mod.rs · Prepare / Promise / Accept / Accepted';
      graphic=`<div class="flow-quorum-viz" aria-label="Distinct durable replica responses">${[1,2,3].map(i=>`<div class="${durable.has(i)?'acked':!reachable.has(i)?'unreachable':'waiting'}"><span>${durable.has(i)?'✓':!reachable.has(i)?'×':'…'}</span><b>Node ${i}</b><small>${durable.has(i)?'durable response':!reachable.has(i)?'unreachable':'awaiting fsync'}</small></div>`).join('')}<strong class="${ok?'success':'blocked'}">${acks} / 2 ${ok?'majority reached':'waiting for majority'}</strong></div>`;
      note=method==='raft'?'Raft additionally checks term, log matching, and current-term commit rules. Counting two arbitrary replies is insufficient.':'Paxos also checks slot, ballot, distinct acceptors and the adopted value. A count alone does not establish safety.';
    } else if(component==='planner') {
      controls=input('hazard','Hazard count on short route',0,5)+input('quantity','Pump A quantity',1,20);
      // A small worked graph, not the generated 256-zone campus. Same nominal edge and matching rules.
      const ab=FlowMath.edge(5,v.hazard),bd=FlowMath.edge(6,v.hazard),ac=FlowMath.edge(9,0),cd=FlowMath.edge(8,0),short=ab+bd,alt=ac+cd,dist=Math.min(short,alt),cost=FlowMath.resourceCost(dist,v.quantity),bCost=FlowMath.resourceCost(1900,1),pick=cost<=bCost?'A':'B';
      panels=[`<div class="flow-route"><svg viewBox="0 0 480 160" role="img" aria-label="Worked route graph from incident S through B or C to pump A"><path class="${short<=alt?'route-best':''}" d="M40 80L230 25L440 80"/><path class="${alt<short?'route-best':''}" d="M40 80L230 140L440 80"/><text x="100" y="37">${fmt(ab)}</text><text x="330" y="37">${fmt(bd)}</text><text x="100" y="139">900</text><text x="330" y="139">800</text>${[[40,80,'S'],[230,25,'B'],[230,140,'C'],[440,80,'A']].map(([x,y,t])=>`<circle cx="${x}" cy="${y}" r="17"/><text class="route-node" x="${x}" y="${y+4}">${t}</text>`).join('')}</svg></div>`,equation('Nominal Dijkstra relaxation',`edge = base × 100 × (1 + min(hazards,3)); d(A) = min(${short},${alt})`,`${dist} via ${short<=alt?'S → B → A':'S → C → A'}`),table(['Compatible Pump','Matching cost = distance × 16 + 4000 / quantity'],[['A',`${dist} × 16 + floor(4000 / ${v.quantity}) = ${cost}`],['B',`1900 × 16 + 4000 = ${bCost}`],['Dummy (unmet)','1,000,000,000']]),equation('One-slot matching in this small graph',`min(${cost}, ${bCost}, 1,000,000,000)`,`Choose Pump ${pick}; preserve its resource version`)];
      machines=[chip('Graph','4-zone worked example'),chip('Shortest path',fmt(dist)),chip('Matching',`Pump ${pick}`),chip('Plan','resource + route','success')];source='src/planner.rs · dijkstra / hungarian / plan_until';
      note='Production uses 256 zones, up to 12 candidates per kind, multiple required slots, and effort.max(1) perturbed scenarios. Hungarian matching runs per scenario; final slots prefer most votes, then lower total ETA and resource ID. This graph isolates one nominal route and one slot.';
    } else if(component==='resources'&&!direct) {
      controls=input('readVersion','Version in the plan',1,100)+input('actualVersion','Current resource version',1,100)+input('attempt','Completion attempt',1,10)+input('currentAttempt','Current request attempt',1,10)+input('held','Resource already leased',0,1,'0 = no · 1 = yes')+input('lease','New lease lifetime',1000,120000,'ms');
      const stale=v.attempt!==v.currentAttempt,conflict=v.readVersion!==v.actualVersion||v.held,ok=!stale&&!conflict;
      panels=[equation('Plan snapshot',`resource 77 · version ${v.readVersion} · attempt ${v.attempt}`,'The plan is only a proposal'),equation('Attempt fence',`${v.attempt} == ${v.currentAttempt}`,stale?'Stale → keep the current attempt':'Current attempt → check every resource'),equation('Resource fence',`version ${v.readVersion} == ${v.actualVersion} AND lease.is_none()`,conflict?'Conflict → replan; allocate nothing':'All preconditions pass'),equation('Atomic conditional completion','Chosen / committed CompleteIfCurrent → state-machine apply',ok?`Accept; version ${v.actualVersion+1}; lease until command timestamp + ${v.lease} ms`:stale?'Reject stale work':'Reject conflicting plan')];
      machines=[chip('Plan','version '+v.readVersion),chip('Attempt',stale?'stale':'current',stale?'blocked':'success'),chip('Resource check',conflict?'conflict':'available',conflict?'blocked':'success'),chip('Completion',ok?'accepted':'replan',ok?'success':'blocked')];source='src/sm.rs · complete / ExpireLeases';
      note='Cloud mode stores resource state in the replicated machine. Completion checks all plan items before changing any resource. Accepted items gain a lease and a new version. A repeated completion returns the recorded outcome; expiry commands are fenced by version.';
    } else if(component==='resources') {
      controls=input('lease','Owner grant lifetime',1000,120000,'ms')+input('elapsed','Time elapsed on owner clock',0,150000,'ms')+input('margin','Worker safety margin',0,15000,'ms')+input('held','Already held by another request',0,1,'0 = no · 1 = yes');
      const left=Math.max(0,v.lease-v.elapsed),usable=left>v.margin;
      panels=[table(['Directory row','Value'],[['Owner / item','owner 77 · item 3'],['Row version','12'],['Claim identity','request 42:8 · attempt 2 · plan 1 · claimer node 2']]),equation('Authority check','Owner checks current holder and attempt; directory availability is a hint',v.held?'Refuse(Held); release other partial grants':'Grant; mark unavailable and increment row version'),equation('Remaining lease',`max(0, ${v.lease} − ${v.elapsed}) > ${v.margin} ms margin`,v.held?'No lease granted':`${left} ms left · ${usable?'usable':'release / replan'}`),equation('Fencing an old release','Release must name the same request, attempt, claimer and a current-enough plan','An old plan cannot release a newer holder’s lease')];
      machines=[chip('Directory','versioned location hint'),chip('Owner',v.held?'already held':'free item'),chip('Lease',v.held?'refused':left+' ms',v.held||!usable?'blocked':'success'),chip('Worker',v.held||!usable?'release / replan':'usable plan',v.held||!usable?'blocked':'success')];source='src/directory/claim.rs · ClaimTable / ClaimRound';
      note='Lease expiry is decided on the owner’s clock. Local pause, transit delay, owner restart, and remaining-time margins matter. Cloud mode instead checks replicated resource versions and leases when completion is applied.';
    } else {
      controls=input('applied','Returning peer applied index',0,10000)+input('seen','Highest slot seen by that peer',0,10000)+input('base','Healthy snapshot base index',0,10000)+input('durable','Disk sync complete',0,1,'0 = no · 1 = yes');
      const snapshot=v.applied<v.base,forced=v.base>Math.max(v.applied,v.seen);
      panels=[equation('Write path','append protocol record → sync ticket → disk worker','Durability-dependent replies remain pending'),equation('Disk completion',`sync complete = ${v.durable}`,v.durable?'Release acknowledgements for this ticket':'Wait · memory / page cache is not a durable promise'),equation('Catch-up boundary',`peer applied ${v.applied}; healthy base ${v.base}; peer max seen ${v.seen}`,snapshot?'Applied prefix is behind compaction → snapshot path':'Request retained log / slot batches'),equation('Forced-snapshot test fence',`${v.base} > max(${v.applied}, ${v.seen})`,forced?'Healthy compaction crossed the fenced frontier':'Not yet proven: the peer may recover from retained slots')];
      machines=[chip('Append','WAL record'),chip('Fsync',v.durable?'complete':'pending',v.durable?'success':'blocked'),chip('Replay','consistent prefix'),chip('Catch-up',snapshot?'snapshot':'retained batches','success')];source='src/paxos/storage.rs; src/raft/storage.rs; tools/physical_snapshot_probe.py';
      note='The physical forced-snapshot test first fences the peer, records its highest seen slot, then waits for healthy compaction to cross it. Actual snapshot_installed events and equal final fingerprints are still required. A SIGKILL does not simulate a power cut.';
    }
    return {controls,panels,machines,source,note,graphic};
  }
  function render(animate=false) {
    if(!el('#flow-workbench'))return;
    const m=model(),labels=component==='resources'&&method!=='direct'?['Inside conditional resource allocation',['Read plan snapshot','Fence the attempt','Check every version','Apply atomically']]:descriptions[component];
    el('#flow-lab-title').textContent=labels[0];
    const situations={normal:'Normal request · flooding in zone 7',imbalance:'Slow worker · queue and service costs rise',failure:'Failed peer · retry the same request ID',recovery:'Recovery · distinguish applied from highest seen',quorum:'Lost majority · one replica cannot advance the log',duplicate:'Delayed reply · repeat delivery, one application result',conflict:'Competing plans · check the current resource authority'};
    el('#flow-lab-caption').textContent=situations[scenario];
    el('#flow-lab-body').hidden=collapsed;
    const toggle=el('[data-lab=collapse]');toggle.textContent=collapsed?'Expand stage ↓':'Collapse ↑';toggle.setAttribute('aria-expanded',String(!collapsed));
    el('#flow-lab-phases').innerHTML=labels[1].map((label,i)=>`<button data-lab-phase="${i}" ${phase===i?'aria-current="step"':''} class="${i<=phase?'revealed':''}"><span>${i+1}</span>${label}</button>`).join('');
    el('#flow-lab-inputs').innerHTML=m.controls;
    el('#flow-lab-visual').innerHTML=m.machines.map((machine,i)=>`<div data-machine-index="${i}" class="flow-machine-stage ${i<=phase?'revealed':''} ${i===phase?'active':''}">${machine}</div>${i<3?`<span data-link-index="${i}" class="flow-packet-track ${i<phase?'revealed':''}"><i></i><i></i><i></i></span>`:''}`).join('');
    el('#flow-lab-calculation').innerHTML=`${m.graphic}<div class="flow-calculation-head"><span class="section-label">${phase+1} / 4 · ${esc(labels[1][phase])}</span><span class="flow-sample-badge">Illustrative inputs</span></div><div class="flow-calculation-panel" data-phase="${phase}">${m.panels[phase]}</div><p class="flow-calculation-note">${esc(m.note)}</p>`;
    el('#flow-lab-method').textContent=method==='raft'?'Historical Raft build':method==='direct'?'Direct bidding + directory':'Paxos cloud';
    el('#flow-lab-source').textContent=m.source;
    el('[data-lab=play]').textContent=timer?'Pause animation':'Animate inside';
    el('[data-lab=previous]').disabled=phase===0;el('[data-lab=next]').disabled=phase===3;
    if(animate&&!matchMedia('(prefers-reduced-motion: reduce)').matches){el('.flow-calculation-panel').animate([{opacity:0,transform:'translateY(18px) scale(.98)'},{opacity:1,transform:'translateY(0) scale(1)'}],{duration:420,easing:'cubic-bezier(.16,1,.3,1)'});}
  }
  function stop(){if(timer)clearInterval(timer);timer=null;}
  function set(id,newMethod,newScenario,{auto=false}={}) {
    if(!descriptions[id])return;
    const nextContext=newMethod+':'+newScenario;
    if(context!==nextContext){
      values=structuredClone(defaults);
      if(newScenario==='quorum')values.log={reachable:1,durable:1};
      if(newScenario==='failure')values.log={reachable:2,durable:2};
      if(newScenario==='conflict'){values.resources.held=1;values.resources.actualVersion=13;}
      if(['failure','duplicate'].includes(newScenario))Object.assign(values.middleware,{retry:1,elapsed:1000});
      if(newScenario==='imbalance'){Object.assign(values.bidding,{queue:18,service:200,cpu:90});Object.assign(values.loop,{queued:18,service:200});}
    }
    const changed=component!==id||context!==nextContext;
    if(changed){stop();component=id;phase=0;collapsed=false;}
    method=newMethod;scenario=newScenario;context=nextContext;
    render(true);
    if(changed&&!matchMedia('(prefers-reduced-motion: reduce)').matches)el('#flow-lab-body')?.animate([{clipPath:'inset(0 0 100% 0)',opacity:.3,transform:'translateY(-16px)'},{clipPath:'inset(0 0 0 0)',opacity:1,transform:'translateY(0)'}],{duration:620,easing:'cubic-bezier(.16,1,.3,1)'});
    if(auto)play();
  }
  function play(){stop();if(phase===3)phase=0;timer=setInterval(()=>{if(!el('#flow-workbench')){stop();return;}phase++;if(phase===3)stop();render(true);},1450);render();}
  document.addEventListener('click',event=>{
    const tab=event.target.closest('[data-lab-phase]');
    if(tab){stop();phase=Number(tab.dataset.labPhase);render(true);return;}
    const button=event.target.closest('[data-lab]');if(!button)return;
    const action=button.dataset.lab;
    if(action==='play'){if(timer){stop();render();}else play();return;}
    stop();
    if(action==='collapse')collapsed=!collapsed;
    if(action==='next')phase=Math.min(3,phase+1);
    if(action==='previous')phase=Math.max(0,phase-1);
    if(action==='replay'){phase=0;collapsed=false;play();return;}
    if(action==='defaults')values[component]={...defaults[component]};
    render(true);
  });
  document.addEventListener('change',event=>{
    const input=event.target.closest('[data-flow-value]');if(!input)return;
    const raw=Number(input.value);
    if(!Number.isFinite(raw)){input.value=values[component][input.dataset.flowValue];return;}
    values[component][input.dataset.flowValue]=Math.round(FlowMath.clamp(raw,Number(input.min),Number(input.max)));
    const key=input.dataset.flowValue;stop();render(true);el(`[data-flow-value="${key}"]`)?.focus();if(typeof FlowStudio!=='undefined')FlowStudio.rebuild();
  });
  function snapshot(){return {component,method,scenario,phase,studioPolicy,values:structuredClone(values)};}
  function edit(key,value){if(Object.hasOwn(values[component],key)&&Number.isFinite(value)){values[component][key]=value;if(component==='bidding'&&key==='requestAttempt')values.resources.attempt=value;if(component==='resources'&&key==='attempt')values.bidding.requestAttempt=value;stop();render();}}
  function resetValues(id=component){if(defaults[id])values[id]={...defaults[id]};render();}
  function restore(incoming){
    if(!incoming||typeof incoming!=='object')return;
    const original=component;
    for(const id of Object.keys(defaults)){
      if(!incoming[id]||typeof incoming[id]!=='object')continue;
      component=id;const holder=document.createElement('div');holder.innerHTML=model().controls;
      for(const input of holder.querySelectorAll('[data-flow-value]')){
        const key=input.dataset.flowValue,value=incoming[id][key];
        if(typeof value==='number'&&Number.isFinite(value))values[id][key]=Math.round(FlowMath.clamp(value,Number(input.min),Number(input.max)));
      }
    }
    component=original;stop();render();
  }
  function setStudioPolicy(value){studioPolicy=['metric','random','static'].includes(value)?value:'metric';}
  return {shell,set,stop,render,model,snapshot,edit,resetValues,restore,setStudioPolicy};
})();
