'use strict';
// An explanatory model, sourced from the Rust modules below. Live state is rendered separately.
const FlowExplorer = (() => {
  const escape = value => String(value ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
  const components = {
    app: ['Application', 'Incident / response plan', 'The application submits an incident with a category, zone and severity to the Incident Processing and Coordination service. It receives one selected response plan through the client API.', 'src/bin/rm-load.rs'],
    middleware: ['Client middleware', 'Stable ID · retry · dedup', 'One Client shares TCP links across concurrent users. A request keeps its ID across exponential-backoff retries. The first reply resolves a oneshot channel. In direct mode it sends Take to all servers and answers later competing plans with NotTaken.', 'src/client.rs'],
    transport: ['TCP transport', 'Framing · reconnect · loss', 'Bincode messages have a u32 length prefix. Per-peer writer tasks encode and transmit frames. Unreachable peer traffic is dropped; the protocol or client must retry it. A silence gate drops client and peer traffic while keeping the admin channel observable.', 'src/net.rs'],
    loop: ['IPC service / node loop', 'Incident processing & coordination', 'The Incident Processing and Coordination service connects selection, planning and replicated state. Socket tasks deliver events through Tokio channels to one node loop. The loop owns protocol and request state. Keep-alive and disk-completion events get priority over new client work. These are in-process task and thread channels; separate-process dashboard IPC uses stdin/stdout pipes.', 'src/node.rs'],
    bidding: ['Worker selection', 'Metric · random · static ID', 'Metric bidding combines normalized queue, CPU, peer delay, service time, log I/O and reliability. The bucketed cost, nonce and node ID break ties. Random and highest-ID selection are alternative worker policies. They are separate from the agreement protocol.', 'src/select.rs; src/node/direct.rs'],
    log: ['Agreement / shared log', 'Paxos slots or Raft entries', 'Cloud mode orders conditional assignments and completions through the log. The current engine uses leaderless per-slot Paxos. The older Raft engine elects a coordinator. In direct directory mode Started and Taken are background records: planning and client acceptance do not wait for them.', 'src/paxos/mod.rs; src/raft/mod.rs; src/node.rs'],
    planner: ['Planner worker pool', 'OS threads · job / result channels', 'The event loop sends jobs through std::sync::mpsc to planner threads. A worker gets a state snapshot, computes routes and resource matching, and sends its result back as a Tokio event. Conditional completion checks reject stale attempts or changed resource versions in cloud mode.', 'src/node.rs; src/planner.rs'],
    resources: ['Resource owners / directory', 'Presence · grants · leases', 'In directory mode clients multicast versioned rows and heartbeats. Each owner grants its own resources over a TCP claim listener. Claims are released or expire on the owner’s clock. The directory is replicated independently of the shared log. Cloud mode instead stores resource offers and leases in replicated state.', 'src/directory/mod.rs; src/directory/claim.rs; src/directory/net.rs'],
    wal: ['Durable storage', 'WAL · fsync · snapshots', 'Log storage persists protocol promises, votes or accepted entries before durability-dependent replies are released. Snapshot installation and paced log catch-up restore a lagging peer. Disabling fsync removes the power-loss durability guarantee.', 'src/paxos/storage.rs; src/raft/storage.rs']
  };
  const methods = {
    direct: ['Direct bidding + directory', 'direct-bidding · --resources directory', 'The cheapest known bidder plans immediately. Resource owners grant claims; the client chooses one plan. The shared log records outcomes in the background.'],
    paxos: ['Shared-log cloud (Paxos)', 'direct-bidding · --resources cloud', 'Assignments and completions wait for chosen Paxos slots. Any peer can propose; a majority of two acceptors makes a slot chosen.'],
    raft: ['Raft cloud', 'main · separate historical build', 'The coordinator orders conditional commands. A majority commits entries. Worker bidding still chooses who computes the plan.']
  };
  const scenarios = {
    normal: ['Normal request', 'A synthetic flooding incident in zone 7 needs a response plan.'],
    imbalance: ['Slow worker', 'Node 3 develops a queue while other nodes have spare capacity.'],
    failure: ['Server failure', 'A worker goes silent with an incident still open.'],
    recovery: ['Recovery & snapshot', 'Node 2 returns after missing many log entries and directory updates.'],
    quorum: ['Loss of a majority', 'Nodes 1 and 2 are unreachable; node 3 is alone.'],
    duplicate: ['Retry & competing replies', 'A reply is delayed and the middleware resends the same request.'],
    conflict: ['Resource conflict', 'Two plans need the same available resource.']
  };
  const step = (from, to, title, detail, message, invariant) => ({from, to, title, detail, message, invariant});
  function sequence(method, scenario) {
    const direct = method === 'direct', raft = method === 'raft';
    const ordered = raft ? 'Raft majority commits' : 'Paxos majority chooses';
    const base = [
      step('app','middleware','Submit an incident','The application calls Client::request. Middleware fixes the request ID before the first transmission.','RequestId { client, seq }','Every retry keeps the same operation and ID.'),
      step('middleware','transport','Multicast to all three peers','One framed copy goes over each client-to-peer TCP link. No application code chooses a server.','Frame::Client(Request)','A missing link does not prevent sends on the other links.'),
      step('transport','loop','Enter the IPC service','The socket reader decodes the frame and sends an event to the node’s Tokio mpsc queue. The node loop owns mutable coordination state.','TCP reader → Event → node loop','Network I/O and planner threads exchange messages with the state owner.'),
      step('loop','bidding','Choose a worker','Eligible peers exchange bids; metric selection compares the bucketed cost, nonce and node ID. Random and static policies use their own winner rule.','Bid(request, attempt, round, cost)','Worker selection and log agreement have different jobs.')
    ];
    const work = direct ? [
      step('bidding','planner','Start planning immediately','The peer that believes it has the cheapest bid queues a job without waiting for an assignment in the log. A cheaper late bid can cancel an unsent plan.','std::sync::mpsc<Job> → planner thread','Different views can cause duplicate computation; the client still takes one plan.'),
      step('planner','resources','Claim resources from their owners','The plan uses a directory snapshot. ClaimRound contacts owner listeners; a failed round releases what it obtained and can replan.','Claim → Grant / Refuse','Owners decide exclusivity and lease lifetime.'),
      step('resources','loop','Return a usable plan','The worker receives grants and hands its result back to the node through an event. Insufficient remaining lease time causes release and replanning.','ClaimResult / planner result → Event','A worker can use only resources its owners granted.'),
      step('loop','middleware','The client takes the first plan','The plan goes directly to the middleware. Take is sent to all peers and retried until acknowledged or the request deadline. A competing plan gets NotTaken.','Plan → Take → TakeAck','One selected plan is returned to the application.'),
      step('loop','log','Record outcomes in the background','Started and Taken may be recorded for later recovery. --record off disables these records for a measurement variant. Client acceptance does not wait for a chosen slot.','Started / Taken (background)','Background log progress is separate from direct request progress.'),
      step('middleware','app','Return the chosen response','The middleware resolves the request with the chosen worker, attempt and plan. Later replies cannot replace it.','Reply { result, latency, retries }','The application sees one result.')
    ] : [
      step('bidding','log','Order the assignment',`${ordered} an AssignIfUnassigned command. Every state machine rechecks the worker evidence before applying it.`, 'AssignIfUnassigned + bid evidence','Only the first valid conditional assignment takes effect.'),
      step('log','wal','Persist before acknowledging',raft ? 'Votes and entries must reach durable storage before the corresponding acknowledgements can count toward commitment.' : 'Promises and accepted values must reach durable storage before protocol replies can count toward choosing a slot.','WAL write → fsync → disk-completion event','An acknowledgement must not outrun its required durable write.'),
      step('loop','planner','Run the assigned job','The event loop queues the job to OS planner threads. A fresh replicated-state snapshot supplies resources and their versions.','Job channel → planner → result event','Planning does not block the network event loop.'),
      step('planner','log','Check the completion',`${ordered} CompleteIfCurrent. The state machine accepts only the current attempt and unchanged, available resource versions.`,'CompleteIfCurrent(request, attempt, plan)','Stale work and conflicting resource claims cannot overwrite accepted state.'),
      step('loop','middleware','Reply from the replicas','Peers with a waiting client connection send the accepted plan. Middleware returns the first answer and drops duplicate replies.','NodeReply → oneshot result','Replicas use the accepted result for the same retained request ID.'),
      step('middleware','app','Return the response plan','The application receives the result without handling a server selection or retry itself.','Reply { result, latency, retries }','Transparency comes from the middleware and conditional state machine together.')
    ];
    if (scenario === 'normal') return [...base, ...work];
    if (scenario === 'imbalance') return [...base.slice(0,3),
      step('loop','bidding','Node 3 becomes expensive','Slow service or real CPU pressure raises the metric components. New bid samples reflect the change; decisions are made per request.','Queue / CPU / service-time cost increases','A metric policy reacts to its measurements, with sampling delay.'),
      step('bidding','planner','Other workers receive more work','Under metric selection, cheaper peers win more bids. A static highest-ID policy continues preferring node 3; random selection does not use its measured load.','Metric vs random vs static','Compare worker shares, throughput and latency under the same workload.'),
      ...work.slice(-2)];
    if (scenario === 'failure') return [...base,
      step('transport','loop','The worker becomes silent','Its peer and client traffic is dropped. Other nodes still run; outstanding requests remain known to clients and surviving peers.','No acknowledgement / no reply','A timeout is a suspicion; it is not proof that a peer has crashed.'),
      ...(raft ? [step('loop','log','If the coordinator failed, elect another','Randomized election timeouts, pre-vote and a majority elect a new coordinator. A minority cannot become a committing coordinator.','PreVote → Vote → leader heartbeat','Worker failure and coordinator failure may affect the same physical peer.')] : []),
      step('loop','bidding','Offer the request again',direct ? 'Each peer acts on its own suspicion and re-bids open requests while leaving out the suspected server.' : 'The failed worker is made ineligible through the log. Its open requests are offered again with a newer attempt.','New attempt / rebid','A delayed old result must not create a second accepted outcome.'),
      ...work];
    if (scenario === 'recovery') return [
      step('transport','loop','Node 2 reconnects','A returning peer is observed as syncing. It must recover log state before it can participate as a ready worker.','Peer reconnect / catch-up request','Readiness and reachability are different states.'),
      step('log','wal','Restore missing history','A nearby peer receives missing entries or slots. If the gap is behind compaction, a snapshot transfers the replicated state; catch-up is paced.','Log batches / snapshot installation','The returning peer must apply a consistent prefix before rejoining work.'),
      ...(direct ? [step('resources','loop','Restore the directory copy','The returning server restores a peer’s live directory table and receives client heartbeats. This repair is independent of log catch-up.','Directory restore + heartbeat updates','Log convergence alone does not prove directory convergence.')] : []),
      step('loop','bidding','Become eligible again',direct ? 'The recovered server advertises readiness and other peers include it in their local working-candidate sets.' : 'Once caught up, the shared eligibility state lets the recovered worker receive assignments again.','syncing → ready → eligible','Measure catch-up separately from the silence duration.'),
      step('loop','log','Check all three replicas','After load settles, compare fingerprints at the same applied index. In direct mode also compare taken-plan outcomes and the directory copies.','rm-ctl check; rm-ctl dir check','A two-peer comparison must not be reported as three-peer convergence.')];
    if (scenario === 'quorum') return [
      step('transport','loop','Two peers become unreachable','Node 3 is the only reachable peer. Keep observing its log index while the other two are silent.','1 of 3 peers reachable','A majority is two of the three fixed peers.'),
      step('loop','log','The log cannot make progress',`${raft ? 'Raft cannot commit new entries' : 'Paxos cannot choose new slots'} with only one participant. Any pending command must wait.`,'No majority acknowledgement','The chosen / committed log index must stop advancing.'),
      ...(direct ? [step('bidding','planner','Direct requests have a different boundary','A ready remaining worker may still plan and claim resources from reachable owners. First-plan selection is client-side, so it does not require a log majority.','Direct plan + owner claims','Direct request availability does not imply durable background recording.')] : [step('log','middleware','The client keeps retrying','Cloud-mode requests wait for log progress. Retries keep their IDs; requests exceeding their deadline may fail.','Backoff retry / eventual deadline','Do not promise availability while the required majority is absent.')]),
      step('transport','log','Restore the majority','After peers return, the agreement protocol catches them up and resumes log progress. Check the final replicas and all raw request outcomes.','Reconnect → catch-up → progress','A temporary stall must recover without divergent committed history.')];
    if (scenario === 'duplicate') return [...base.slice(0,3),
      step('middleware','transport','Resend the same request','No response arrived by the client timer. Backoff starts at 1 second and grows to a maximum of 4 seconds, within the request deadline.','Same RequestId, repeated ClientOp','A retry must not silently become a new operation.'),
      step('loop','middleware','Return or confirm the existing outcome',direct ? 'A server that knows the taken plan returns it. The client repeats Take when an acknowledgement was lost and answers competing plans with NotTaken.' : 'While retained, the recorded result is returned instead of applying the operation again. Replicated conditional commands are idempotent.','Stored reply / TakeAck / NotTaken','Deduplication has a retention horizon; it is not an unlimited lifetime guarantee.'),
      step('middleware','app','Resolve the application call once','The middleware matches the ID, keeps the chosen result, and counts later copies or rejects competing plans.','oneshot sender / duplicate counters','Repeated delivery must not become repeated application completion.')];
    return [...base,
      step('planner',direct ? 'resources' : 'log','Two plans request the same item',direct ? 'Two workers contact the same owner for a resource. The owner grants one compatible claim and refuses a competing claim.' : 'Two plans were computed from a snapshot with the same free resource. Their completions are ordered through the log.',direct ? 'Claim / Grant / Refuse' : 'Competing CompleteIfCurrent commands','Exclusivity is checked at the authority that grants the resource.'),
      step(direct ? 'resources' : 'log','planner','The losing plan replans',direct ? 'The losing round releases partial grants and retries with a fresh view, excluding refused resources where appropriate.' : 'The first accepted completion changes the resource version and lease. A later conflicting completion fails its precondition and triggers replanning.','Release / version conflict / replan','Duplicate computation is possible; conflicting accepted resource ownership is not.'),
      step('loop','middleware','Deliver the usable outcome','A response may have unmet needs if supply is exhausted. The result and resource counters must be inspected separately from transport success.','Response plan + unmet needs','A successful request does not necessarily mean every requested resource was supplied.')];
  }
  let method='direct', scenario='normal', position=0, selected='app', timer=null, pace=6500;
  const el = selector => document.querySelector(selector);
  const currentSteps = () => sequence(method, scenario);
  const options = (items, value) => Object.entries(items).map(([id, item])=>`<option value="${id}" ${id===value?'selected':''}>${escape(item[0])}</option>`).join('');
  function page() {
    return `<div id="flow-explorer"><section class="card"><div class="card-body flow-intro"><div><span class="section-label">INSIDE THE REQUEST</span><h2>Watch a request become a decision.</h2><p>Enter a component, direct the example, and scrub through each calculation. Explore the same mechanism under failures and competing work.</p></div><span class="badge blue">INTERACTIVE WORKED EXAMPLES</span></div><div class="flow-selectors"><div class="field"><label for="flow-method">Request path</label><select id="flow-method">${options(methods,method)}</select></div><div class="field"><label for="flow-scenario">Example</label><select id="flow-scenario">${options(scenarios,scenario)}</select></div></div><p id="flow-method-note" class="flow-note"></p></section>${FlowStudio.shell()}<details class="flow-reference"><summary>Calculation reference · exact formulas, limits and source modules</summary>${FlowWorkbench.shell()}</details><details class="flow-reference flow-path-reference"><summary>End-to-end request path · system map and protocol steps</summary><section class="card spaced flow-stage"><div class="flow-playback"><button class="button secondary small" data-flow="previous" aria-label="Previous step">← Back</button><button class="button primary small" data-flow="play">Play steps</button><button class="button secondary small" data-flow="next">Next →</button><button class="button ghost small" data-flow="reset">Reset</button><label class="flow-speed">Pace <select id="flow-speed" aria-label="Walkthrough pace"><option value="10000" ${pace===10000?'selected':''}>Slow</option><option value="6500" ${pace===6500?'selected':''}>Normal</option><option value="4500" ${pace===4500?'selected':''}>Fast</option></select></label><span id="flow-count" class="mono"></span></div><div id="flow-active" aria-live="polite" aria-atomic="true"></div></section><div class="flow-layout spaced"><section class="card"><div class="card-head"><div><h2>System map</h2><p>Click a component to expand its internals above. The moving packet follows the current message.</p></div><button class="button ghost small" data-flow="export">↓ SVG</button></div><div id="flow-diagram"></div><p class="flow-mobile-hint">Swipe the diagram horizontally to see every component.</p><div class="card-body" id="flow-component"></div></section><section class="card"><div class="card-head"><div><h2 id="flow-example-title"></h2><p id="flow-example-description"></p></div></div><ol id="flow-steps" class="flow-steps"></ol></section></div></details><section class="card spaced"><div class="card-body"><div class="section-label">BOUNDARIES THAT MATTER</div><h2 class="flow-subtitle">Network messages and IPC</h2><p class="flow-copy">TCP frames cross processes and machines. Tokio mpsc, oneshot replies, and planner job channels exchange messages between tasks and OS threads inside a process. The Python dashboard starts rm-dashboard-bridge as a separate process, sends JSON on stdin, and reads JSON on stdout. The bridge then uses the existing client and admin TCP protocols.</p><div class="flow-bridge" aria-label="Dashboard process IPC"><b>Browser</b><span>HTTP JSON →</span><b>Python dashboard</b><span>stdin / stdout →</span><b>rm-dashboard-bridge</b><span>Framed TCP →</span><b>Cloud peers</b></div><div class="flow-boundaries"><span>Application ↔ middleware: Rust API</span><span>Task ↔ event loop ↔ worker: in-process channels</span><span>Client ↔ peer ↔ owner: framed TCP</span><span>Storage: WAL + durability acknowledgement</span></div></div></section><section class="card spaced"><div class="card-head"><div><h2>Live local engine evidence</h2><p>Polled from /api/state. The worked examples use illustrative inputs. They do not change or inject failures into the live engine.</p></div><div class="flow-evidence-links"><a class="text-link" href="/physical-audit/">Six-PC report ↗</a><a class="text-link" href="/physical-audit/resilience/">Directional faults ↗</a><a class="text-link" href="/physical-audit/performance/">Performance & recovery ↗</a><button class="text-link" data-view="overview">Open controls ↗</button></div></div><div class="card-body" id="flow-live"></div></section></div>`;
  }
  function diagram() {
    const current=currentSteps()[position];
    const coords={app:[130,60],middleware:[450,60],transport:[770,60],loop:[130,200],bidding:[450,200],log:[770,200],planner:[130,340],resources:[450,340],wal:[770,340]};
    const [ax,ay]=coords[current.from], [bx,by]=coords[current.to];
    const dx=bx-ax,dy=by-ay, length=Math.hypot(dx,dy), offset=dy===0?123:52;
    const start=[ax+dx/length*offset,ay+dy/length*offset], end=[bx-dx/length*offset,by-dy/length*offset];
    return `<svg id="flow-svg" xmlns="http://www.w3.org/2000/svg" viewBox="0 0 900 405" role="img" aria-labelledby="flow-svg-title"><title id="flow-svg-title">${escape(current.title)}: ${escape(components[current.from][0])} to ${escape(components[current.to][0])}</title><defs><marker id="flow-arrow" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path d="M0 0L10 5L0 10Z" fill="#e96643"/></marker></defs><rect x="4" y="5" width="890" height="107" rx="12" fill="#edf3fa"/><text x="16" y="22" fill="#52667c" font-family="Segoe UI,Arial,sans-serif" font-size="10">CLIENT &amp; NETWORK</text><rect x="4" y="130" width="890" height="270" rx="12" fill="#f4f6f8"/><text x="16" y="148" fill="#52667c" font-family="Segoe UI,Arial,sans-serif" font-size="10">IPC SERVICE COMPONENTS + EXTERNAL RESOURCE OWNERS</text><path d="M250 60H330 M570 60H650 M770 108V150 M130 110V150 M250 200H330 M570 200H650 M130 250V290 M250 340H330 M770 250V290" stroke="#c5d0dc" stroke-dasharray="5 5" fill="none"/><path d="M${start[0]} ${start[1]} L${end[0]} ${end[1]}" stroke="#e96643" stroke-width="3" marker-end="url(#flow-arrow)"/><circle r="6" fill="#e96643" class="flow-map-packet"><animateMotion dur="1.8s" repeatCount="indefinite" path="M${start[0]} ${start[1]} L${end[0]} ${end[1]}"/></circle>${Object.entries(coords).map(([id,[x,y]])=>{const active=id===current.from||id===current.to, c=components[id];return `<g class="${id===current.to?'flow-map-target':''}" role="button" tabindex="0" data-flow-component="${id}" aria-label="Inspect ${escape(c[0])}" style="cursor:pointer"><rect x="${x-116}" y="${y-30}" width="232" height="69" rx="9" fill="${active?'#fff0ea':'#fff'}" stroke="${selected===id?'#447fc0':active?'#e96643':'#dce3eb'}" stroke-width="${selected===id?2.5:1.4}"/><text x="${x}" y="${y-5}" text-anchor="middle" fill="#192b3f" font-size="14" font-weight="600" font-family="Segoe UI,Arial,sans-serif">${escape(c[0])}</text><text x="${x}" y="${y+17}" text-anchor="middle" fill="#52667c" font-size="11" font-family="Segoe UI,Arial,sans-serif">${escape(c[1])}</text></g>`;}).join('')}</svg>`;
  }
  function draw({follow=false, animate=false}={}) {
    if(!el('#flow-explorer'))return;
    const steps=currentSteps(), current=steps[position];
    if(follow)selected=current.to;
    el('#flow-method-note').textContent=methods[method][2]+' Walkthrough build: '+methods[method][1]+'.';
    el('#flow-diagram').innerHTML=diagram();
    el('#flow-count').textContent=`${position+1} / ${steps.length}`;
    el('#flow-active').innerHTML=`<div class="section-label">STEP ${String(position+1).padStart(2,'0')} · ${escape(components[current.from][0])} → ${escape(components[current.to][0])}</div><h3>${escape(current.title)}</h3><p>${escape(current.detail)}</p><code>${escape(current.message)}</code><div class="flow-invariant"><strong>What must hold</strong><span>${escape(current.invariant)}</span></div>`;
    el('#flow-example-title').textContent=scenarios[scenario][0];
    el('#flow-example-description').textContent=scenarios[scenario][1];
    el('#flow-steps').innerHTML=steps.map((s,i)=>`<li><button data-flow-step="${i}" ${i===position?'aria-current="step"':''}><span>${String(i+1).padStart(2,'0')}</span>${escape(s.title)}</button></li>`).join('');
    el('[data-flow="previous"]').disabled=position===0;
    el('[data-flow="next"]').disabled=position===steps.length-1;
    el('[data-flow="play"]').textContent=timer?'Pause':'Play steps';
    FlowWorkbench.set(selected,method,scenario,{auto:animate&&!matchMedia('(prefers-reduced-motion: reduce)').matches});
    FlowStudio.set(selected,method,scenario);
    const c=components[selected];
    el('#flow-component').innerHTML=`<div class="section-label">COMPONENT INSPECTOR</div><h2 class="flow-subtitle">${escape(c[0])}</h2><p class="flow-copy">${escape(c[2])}</p><div class="flow-source">Source: <code>${escape(c[3])}</code></div>`;
  }
  function leave(){if(timer)clearInterval(timer);timer=null;FlowWorkbench.stop();FlowStudio.leave();}
  function mount(){draw();FlowStudio.mount();}
  function update(state) {
    const target=el('#flow-live');if(!target)return;
    const nodes=(state.nodes||[]).filter(Boolean);
    target.innerHTML=nodes.length?`<p class="flow-note">Observed engine: ${escape(nodes[0].resource_source||'cloud')} resources · ${nodes[0].chosen_upto!==undefined?'Paxos shared log':'Raft'} · ${nodes.length}/3 peers reachable. This panel describes the local dashboard cluster.</p><div class="flow-live-nodes">${nodes.map(n=>`<div><strong>Node ${escape(n.id)}</strong><span>${n.silent?'Silent':n.ready?'Ready':'Syncing'}</span><span>Applied: ${escape(n.applied)}</span><span>${n.chosen_upto!==undefined?'Chosen':'Commit'}: ${escape(n.chosen_upto??n.commit)}</span><span>Queue: ${escape(n.queue_len)}</span></div>`).join('')}</div>`:'<p class="flow-copy">The local cluster is stopped. The walkthrough works without a running engine. Start a cluster in Overview to inspect actual peer state here.</p>';
  }
  document.addEventListener('change', event=>{
    if(event.target.id==='flow-speed'){pace=Number(event.target.value);leave();draw();return;}
    if(!['flow-method','flow-scenario'].includes(event.target.id))return;
    leave();method=el('#flow-method').value;scenario=el('#flow-scenario').value;position=0;draw({follow:true,animate:true});
  });
  document.addEventListener('click', event=>{
    const component=event.target.closest('[data-flow-component]');
    if(component){leave();selected=component.dataset.flowComponent;draw({animate:true});el('#flow-studio').scrollIntoView({behavior:matchMedia('(prefers-reduced-motion: reduce)').matches?'instant':'smooth',block:'start'});return;}
    const jump=event.target.closest('[data-flow-step]');
    if(jump){leave();position=Number(jump.dataset.flowStep);draw({follow:true,animate:true});return;}
    const button=event.target.closest('[data-flow]');if(!button)return;
    const action=button.dataset.flow;
    if(action==='export'){
      const svg=el('#flow-svg').cloneNode(true);svg.querySelectorAll('[tabindex]').forEach(n=>{n.removeAttribute('tabindex');n.removeAttribute('role');});
      const url=URL.createObjectURL(new Blob([new XMLSerializer().serializeToString(svg)],{type:'image/svg+xml'}));
      const anchor=document.createElement('a');anchor.href=url;anchor.download=`rescuemesh-${method}-${scenario}-step-${position+1}.svg`;anchor.click();setTimeout(()=>URL.revokeObjectURL(url),1000);return;
    }
    if(action==='play'){
      if(timer)leave();else{if(position===currentSteps().length-1)position=0;timer=setInterval(()=>{if(!el('#flow-explorer')){leave();return;}position++;if(position>=currentSteps().length-1){position=currentSteps().length-1;leave();}draw({follow:true,animate:true});},pace);}
    }else{leave();if(action==='reset')position=0;else position=Math.max(0,Math.min(currentSteps().length-1,position+(action==='next'?1:-1)));}
    draw({follow:true,animate:action!=='play'||Boolean(timer)});
  });
  document.addEventListener('keydown',event=>{const component=event.target.closest('[data-flow-component]');if(component&&['Enter',' '].includes(event.key)){event.preventDefault();leave();selected=component.dataset.flowComponent;draw({animate:true});el(`[data-flow-component="${selected}"]`)?.focus();}});
  document.addEventListener('visibilitychange',()=>{if(document.hidden){leave();if(el('#flow-explorer'))draw();}});
  function inspect(id){if(!components[id])return;if(timer)clearInterval(timer);timer=null;selected=id;draw();}
  function configure(newMethod,newScenario,id){
    if(!methods[newMethod]||!scenarios[newScenario]||!components[id])return;
    if(timer)clearInterval(timer);timer=null;method=newMethod;scenario=newScenario;position=0;selected=id;
    el('#flow-method').value=method;el('#flow-scenario').value=scenario;draw();
  }
  return {page,mount,update,leave,sequence,inspect,configure};
})();
