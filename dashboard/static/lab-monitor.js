/* Measured telemetry only. Flow Studio's worked examples remain separate. */
'use strict';
window.LabMonitor = (() => {
  const e = v => String(v ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
  const n = (v, d=0) => v === null || v === undefined || !Number.isFinite(Number(v)) ? '—' : Number(v).toLocaleString(undefined,{maximumFractionDigits:d});
  const q = s => document.querySelector(s);
  let timer, generation=0, data={}, local={}, source='physical', paused=false, selected='', cursor=0, playing=false, playTimer, filter='';
  let requestKeys=[], mounted=false, pinned=[], locked=false;
  const fetching=new Set();
  const stages=[['middleware','Middleware','Application call, multicast and retries'],['tcp','TCP transport','Frame observations; buffered is not delivered'],['ipc','IPC & queues','Channels between the socket, state owner and planner'],['planner','Planner','Actual execution and computed outcome'],['agreement','Agreement','Applied log entries; not a per-request fsync receipt']];
  async function call(path, body) {
    const response=await fetch(path, body === undefined ? {} : {method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});
    const value=await response.json(); if(!response.ok)throw new Error(value.error||'Request failed'); return value;
  }
  function error(message) { const box=q('#lm-error'); if(box){box.hidden=!message;box.textContent=message||'';} }
  function page() {
    return `<div class="lm" id="lab-monitor">
      <section class="lm-intro"><div><span class="lm-kicker">OBSERVABILITY / MEASURED EVIDENCE</span><h2>Watch the work. Follow a request.</h2><p>Physical campaign files and correlated native events, with their source and limits attached.</p></div><span class="lm-source-badge" id="lm-mode">Disconnected</span></section>
      <div class="lm-source-tabs" role="group" aria-label="Telemetry source"><button class="button secondary" data-lm="physical" aria-pressed="true">Six physical PCs</button><button class="button ghost" data-lm="local" aria-pressed="false">Local cluster traces</button><span>Flow Studio illustrations stay in <button class="lm-link" data-view="flow">How it works ↗</button></span></div>
      <section class="lm-connection" id="lm-remote-controls"><div><label for="lm-campaign">Campaign on lab controller</label><select id="lm-campaign"><option value="">Discover campaigns first</option></select></div><div><label for="lm-trial">Trial</label><select id="lm-trial"><option value="">Follow current / latest</option></select></div><button class="button secondary" data-lm="discover">Discover</button><button class="button primary" data-lm="connect">Connect</button><button class="button ghost" data-lm="disconnect">Disconnect</button></section>
      <section class="lm-connection" id="lm-local-controls" hidden><div><label for="lm-sample">Native trace sampling (next local cluster start)</label><select id="lm-sample"><option value="0">Off</option><option value="1">0.1% · stress tests</option><option value="10">1%</option><option value="100">10%</option><option value="1000">100% · small demonstrations</option></select></div><button class="button secondary" data-lm="sampling">Apply sampling</button><p>Stop the local cluster to change sampling, then start it here. Submit work in Simulated clients.</p><button class="button primary" data-action="start">Start local cluster</button><button class="button ghost" data-action="stop">Stop local cluster</button></section>
      <div class="lm-notice" id="lm-error" role="status" hidden></div>
      <section class="lm-context"><div><strong id="lm-campaign-title">No campaign selected</strong><p id="lm-context-detail">Connect to read existing files over SSH. This page does not start or stop physical tests.</p></div><div class="lm-view-controls"><span id="lm-updated">Waiting for evidence</span><button class="button ghost" data-lm="pause">Pause view</button><button class="button secondary" data-lm="export">Export snapshot ↓</button></div></section>
      <div id="lm-physical-panels"><div class="lm-cards" id="lm-cards"></div><section class="lm-grid"><article class="lm-panel"><div class="lm-panel-head"><div><span class="lm-kicker">OBSERVED ARRIVALS</span><h3>Generated and settled requests</h3></div><span class="lm-key"><i></i>Generated <i></i>Settled</span></div><div id="lm-chart" class="lm-chart"></div><p class="lm-caption">Rates use each generator’s own observed interval. Settled includes successful replies and timeouts. Gaps remain gaps.</p></article><article class="lm-panel"><span class="lm-kicker">SOURCE COVERAGE</span><h3>Three independent generators</h3><div id="lm-generators"></div></article></section>
      <section class="lm-panel"><div class="lm-panel-head"><div><span class="lm-kicker">SERVICE / STORAGE / CAPACITY</span><h3>Cloud peers and physical hosts</h3></div><span id="lm-nodes-age"></span></div><div class="lm-table-wrap" id="lm-nodes"></div><div class="lm-hosts" id="lm-hosts"></div><p class="lm-caption" id="lm-health-note"></p></section></div>
      <section class="lm-panel lm-trace-panel"><div class="lm-panel-head"><div><span class="lm-kicker">CORRELATED REQUEST OBSERVATIONS</span><h3>Inside the actual request path</h3></div><span id="lm-trace-count"></span></div><p class="lm-caption" id="lm-trace-scope">Enable native tracing to capture sampled request events. Historical binaries have no trace events.</p><div class="lm-trace-layout"><aside class="lm-request-list"><label for="lm-filter">Find a request ID</label><input id="lm-filter" placeholder="client:sequence" maxlength="41"><div id="lm-requests"></div></aside><div class="lm-request-detail"><div id="lm-trace-empty" class="lm-empty">No request events observed.<small>Telemetry can be available even when request tracing is off. Nothing is inferred from the animations.</small></div><div id="lm-trace-content" hidden><div class="lm-trace-heading"><div><span class="lm-kicker">REQUEST</span><h4 id="lm-request-id"></h4></div><button class="button secondary" data-lm="play">Play observations</button></div><div class="lm-stage-rail" id="lm-stages"></div><div class="lm-playback"><button class="button ghost" data-lm="previous" aria-label="Previous observed event">←</button><input type="range" id="lm-seek" aria-label="Observed event" min="0" max="0" value="0"><button class="button ghost" data-lm="next" aria-label="Next observed event">→</button><span id="lm-event-position"></span></div><div id="lm-event-card" class="lm-event-card" aria-live="polite"></div><details class="lm-event-log"><summary>All captured events for this request</summary><div id="lm-event-log"></div></details></div></div></div><div class="lm-trace-quality" id="lm-trace-quality"></div></section>
      <p class="lm-caption lm-boundary">Request events are observations, not a claim of complete distributed tracing. No per-request packet delivery or fsync receipt is inferred. Cross-PC wall-clock order is approximate. Latency percentiles and recovery verdicts remain in the campaign reports.</p>
    </div>`;
  }
  function age(seconds) { return seconds === null || seconds === undefined ? 'unknown' : seconds < 60 ? `${n(seconds,1)}s` : `${n(seconds/60,1)} min`; }
  function since(ts) { return ts ? Math.max(0, Date.now()/1000-ts) : null; }
  function options(selector, values, initial, chosen) {
    const el=q(selector); if(!el||document.activeElement===el)return;
    const key=JSON.stringify(values); if(el.dataset.values===key)return;
    const old=el.value; el.innerHTML=`<option value="">${e(initial)}</option>`+values.map(v=>`<option value="${e(v.value)}">${e(v.label)}</option>`).join('');
    el.value=values.some(v=>v.value===old)?old:(chosen||''); el.dataset.values=key;
  }
  function chart(points) {
    const valid=points.filter(p=>p.elapsed_ms!==null&&p.elapsed_ms!==undefined);
    if(valid.length<2)return '<div class="lm-empty">Waiting for two measured intervals.<small>Recorded campaigns show their retained final samples; reconnecting does not create new traffic.</small></div>';
    const lo=Math.min(...valid.map(p=>p.elapsed_ms)),hi=Math.max(...valid.map(p=>p.elapsed_ms)),top=Math.max(1,...valid.flatMap(p=>[p.generated_rps||0,p.settled_rps||0]));
    const x=t=>48+(t-lo)/(hi-lo||1)*652, y=v=>174-v/top*146;
    const path=key=>{let pen=false;return valid.map(p=>{if(p[key]===null||p[key]===undefined||p.mode==='stale'){pen=false;return '';}const cmd=pen?'L':'M';pen=true;return `${cmd}${x(p.elapsed_ms).toFixed(1)},${y(p[key]).toFixed(1)}`;}).join(' ');};
    return `<svg viewBox="0 0 730 210" role="img" aria-label="Observed generated and settled requests per second"><g class="lm-gridlines">${[0,.5,1].map(v=>`<path d="M48 ${y(v*top)}H700"/><text x="4" y="${y(v*top)+4}">${e(n(v*top))}</text>`).join('')}</g><path class="lm-line generated" d="${path('generated_rps')}"/><path class="lm-line settled" d="${path('settled_rps')}"/><text x="48" y="202">${n(lo/1000,1)}s</text><text x="655" y="202">${n(hi/1000,1)}s</text></svg>`;
  }
  function render() {
    if(!mounted||!q('#lab-monitor'))return;
    q('#lm-remote-controls').hidden=source!=='physical';q('#lm-local-controls').hidden=source!=='local';q('#lm-physical-panels').hidden=source!=='physical';
    for(const button of document.querySelectorAll('[data-lm="physical"],[data-lm="local"]')) {const active=button.dataset.lm===source;button.setAttribute('aria-pressed',String(active));button.className='button '+(active?'secondary':'ghost');}
    const disconnected=data.connection!=='connected', lag=since(data.collected_unix_s), stale=disconnected||lag===null||lag>10;
    const mode=source==='local'?(local.running?'Local observations':'Local recorded events'):data.connection==='disconnected'?'Disconnected':data.connection==='connecting'?'Connecting':stale?'Connection stale / unavailable':data.campaign?(data.mode==='recorded'?'Recorded':data.mode==='live'?'Live · measured':data.mode==='stale'?'Samples stale':'Waiting for samples'):'Choose a campaign';
    q('#lm-mode').textContent=paused?'View paused':mode;q('#lm-mode').dataset.live=String(!paused&&mode==='Live · measured');
    if(source==='physical'){
      options('#lm-campaign',(data.campaigns||[]).map(c=>({value:c.name,label:`${c.name} · ${c.status}`})),'Select a campaign',data.campaign);
      options('#lm-trial',(data.trials||[]).map(t=>({value:t,label:t})),'Follow current / latest','');
      q('#lm-campaign-title').textContent=data.campaign||'No campaign selected';
      const s=data.status||{};q('#lm-context-detail').textContent=data.campaign?`${s.status||'unknown'} · ${s.phase||'unknown phase'} · ${n(s.completed)} trials completed${data.trial?' · '+data.trial:''}${data.stage?' · '+data.stage.name+' stage ('+n(data.stage.rate_rps)+' target RPS)':''}`:'Discover and choose a campaign. Collection is read-only; no service control requests are sent.';
      q('#lm-updated').textContent=data.collected_unix_s?`Last SSH collection ${age(lag)} ago`:'Waiting for evidence';
      error(data.error||((data.warnings||[]).join(' · ')));
      const a=data.aggregate||{}, unavailable=stale||data.mode==='waiting';
      const cards=[['Actual generated',a.generated_rps,'requests / second · '+n(a.dispatched)+' total started'],['Settled',a.settled_rps,'per second · '+n(a.finished)+' total incl. timeouts'],['In flight',a.active,'across all three generators'],['Timeouts',a.timed_out,'cumulative observed'],['Generator misses',a.generator_dropped,'cumulative unsent arrivals']];
      q('#lm-cards').innerHTML=cards.map(([title,value,caption])=>`<article class="lm-card"><span>${e(title)}</span><strong>${unavailable?'—':n(value,1)}</strong><small>${e(caption)}</small></article>`).join('');
      q('#lm-chart').innerHTML=chart(data.history||[]);
      q('#lm-generators').innerHTML=(data.clients||[]).map(c=>`<div class="lm-generator"><span class="lm-dot ${c.fresh&&!stale?'fresh':''}"></span><div><strong>Client ${e(c.id)} · ${e(c.host)}</strong><small>${e(data.mode==='recorded'?'Recorded':c.fresh&&!stale?'Observed':'Stale / unavailable')} · sample ${age(c.age_s===null?null:c.age_s+(lag||0))} old${c.error?' · '+e(c.error):''}${c.sample?'<br>'+n(c.sample.dispatched)+' started · '+n(c.sample.finished)+' settled · '+n(c.sample.active)+' in flight · '+n(c.sample.native_pending)+' native pending':''}</small></div><b>${n(c.sample?.generated_rps,1)}<small>RPS</small></b></div>`).join('')||'<p class="lm-empty">No generator samples yet.</p>';
      q('#lm-nodes-age').textContent=`${data.nodes_fresh&&!stale?'Measured':'Recorded / stale / missing'} · ${age(data.nodes_age_s===null?null:data.nodes_age_s+(lag||0))} old`;
      const nodes=data.nodes||[null,null,null];
      q('#lm-nodes').innerHTML=`<table><thead><tr><th>Peer</th><th>Observed state</th><th>Planner queue</th><th>Applied</th><th>Log backlog</th><th>Rejected / shed</th><th>RSS</th></tr></thead><tbody>${nodes.map((v,i)=>`<tr><td>Node ${e(v?.id||i+1)}</td><td><span class="lm-state">${v?(v.silent?'Silent':v.ready?'Ready':'Syncing'):'No sample'}</span></td><td>${n(v?.queue_len)}</td><td>${n(v?.applied)}</td><td>${n(v?.log_backlog)}</td><td>${n(v?.rejected)} / ${n(v?.shed)}</td><td>${v?.rss_kb!==undefined?n(v.rss_kb/1024,1)+' MiB':'—'}</td></tr>`).join('')}</tbody></table>`;
      q('#lm-hosts').innerHTML=(data.host_health?.hosts||[]).map(h=>`<article><span class="lm-dot ${h.reachable?'fresh':''}"></span><strong>${e(h.host)}</strong><small>${h.reachable?'Reachable at sample':'Unreachable at sample'}<br>RAM ${h.available_kb!==undefined?n(h.available_kb/1048576,1)+' GiB':'—'} · disk ${h.disk_free_bytes!==undefined?n(h.disk_free_bytes/1073741824,1)+' GiB':'—'}</small></article>`).join('');
      q('#lm-health-note').textContent=`Host guard sample age: ${age(data.health_age_s===null?null:data.health_age_s+(lag||0))}. Reachability describes that sample, not the present moment. `+(data.metric_scope||'');
    }else{
      q('#lm-campaign-title').textContent=local.session?'Local session '+local.session:'Local cluster has no session';
      q('#lm-context-detail').textContent=`Tracing ${local.sample_permille? n(local.sample_permille/10,1)+'% sampled':'off'}. Enable tracing before starting the local peers; then submit a real incident from Simulated clients.`;
      q('#lm-updated').textContent='Local trace files · refresh every 2 seconds';
      if(document.activeElement!==q('#lm-sample'))q('#lm-sample').value=String(local.sample_permille||0);
      q('#lm-local-controls [data-action="start"]').disabled=!!local.running;
      q('#lm-local-controls [data-action="stop"]').disabled=!local.running;
      q('[data-lm="sampling"]').disabled=!!local.running;
    }
    renderTraces();
  }
  function traceData(){return (source==='local'?local.traces:data.traces)||{};}
  function selectedEvents(){const values=(traceData().events||[]).filter(v=>v.request===selected),merged=new Map();for(const v of [...(locked?pinned:[]),...values])merged.set(v.source+'|'+v.clock+'|'+v.seq,v);const ordered=[...merged.values()].sort((a,b)=>a.clock===b.clock&&a.source===b.source?a.mono_ns-b.mono_ns||a.seq-b.seq:a.wall_us-b.wall_us);if(locked)pinned=ordered.slice(-256);return ordered.slice(-256);}
  function renderTraces(){
    const t=traceData(),events=t.events||[]; const groups=new Map();
    for(const v of events){if(!groups.has(v.request))groups.set(v.request,[]);groups.get(v.request).push(v);}
    if(locked&&selected){const kept=selectedEvents();if(kept.length)groups.set(selected,kept);}
    requestKeys=[...groups.keys()].reverse().filter(key=>key.includes(filter)).slice(0,30);
    if(!groups.has(selected)){selected=requestKeys[0]||'';cursor=0;}
    q('#lm-trace-count').textContent=`${n(groups.size)} retained requests · ${n(events.length)} events`;
    q('#lm-trace-scope').textContent=t.scope||'No native trace events available. Older campaign binaries cannot supply retrospective request traces.';
    q('#lm-requests').innerHTML=requestKeys.map(key=>`<button class="lm-request ${selected===key?'selected':''}" data-lm-request="${e(key)}"><span>${e(key)}</span><small>${n(groups.get(key).length)} observed events${groups.get(key).some(v=>v.stage==='middleware.complete')?' · replied':''}</small></button>`).join('')||'<p class="lm-empty">No matching request IDs.</p>';
    const writers=t.writers||[],sum=key=>writers.reduce((a,w)=>a+(Number(w[key])||0),0);
    q('#lm-trace-quality').innerHTML=`<span>${n(writers.length)} writer statuses retained</span><span>${n(sum('dropped'))} queue drops</span><span>${n(sum('write_errors'))} write errors</span><span>${n(sum('retention_evictions'))} segments evicted</span><span>${n(t.cache_evictions||0)} cache evictions</span><span>${writers.length?'Sampling: '+[...new Set(writers.map(w=>w.exact_request?'exact ID':n(w.sample_permille/10,1)+'%'))].join(', '):'Instrumentation not observed'}</span><span>Bounded tails · 2 recent processes per source · crash buffers may be lost</span>`;
    renderEvent();
  }
  function renderEvent(){
    const events=selectedEvents(); q('#lm-trace-empty').hidden=events.length>0;q('#lm-trace-content').hidden=!events.length;if(!events.length)return;
    cursor=Math.min(Math.max(0,cursor),events.length-1);const v=events[cursor];
    q('#lm-request-id').textContent=selected;
    q('#lm-seek').max=String(events.length-1);q('#lm-seek').value=String(cursor);q('#lm-event-position').textContent=`${cursor+1} / ${events.length}`;
    const current=stages.find(s=>v.stage.startsWith(s[0]+'.'))?.[0];
    q('#lm-stages').innerHTML=stages.map(([key,title,caption])=>{const count=events.filter(v=>v.stage.startsWith(key+'.')).length;return `<button class="lm-stage ${current===key?'active':''}" data-lm-stage="${key}" ${count?'':'disabled'}><span>${e(title)}</span><strong>${count?count+' events':'Unobserved'}</strong><small>${e(caption)}</small></button>`;}).join('');
    const clock=events.filter(x=>x.clock===v.clock&&x.source===v.source).sort((a,b)=>a.mono_ns-b.mono_ns||a.seq-b.seq),first=clock[0],previous=clock.filter(x=>x.mono_ns<v.mono_ns||(x.mono_ns===v.mono_ns&&x.seq<v.seq)).at(-1);
    const details=Object.entries(v.details||{}).map(([k,val])=>`<div><dt>${e(k.replaceAll('_',' '))}</dt><dd>${e(typeof val==='object'?JSON.stringify(val):val)}</dd></div>`).join('');
    const terms=['severity_term','age_term','congestion_term','category_term'];
    const calculation=v.stage==='planner.priority'&&terms.every(k=>Number.isFinite(v.details?.[k]))?`<div class="lm-calculation"><span class="lm-kicker">RECORDED PRIORITY CALCULATION</span><div>${terms.map(k=>`<span><b>${n(v.details[k])}</b><small>${e(k.replace('_term',''))}</small></span>`).join('<i>+</i>')}<i>=</i><span class="lm-total"><b>${n(v.details.priority)}</b><small>priority</small></span></div></div>`:'';
    const card=q('#lm-event-card');card.innerHTML=`<span class="lm-kicker">OBSERVED EVENT · ${e(v.source)}</span><h4>${e(v.stage.replaceAll('.',' / ').replaceAll('_',' '))}</h4><div class="lm-event-times"><div><strong>+${n((v.mono_ns-first.mono_ns)/1e6,3)} ms</strong><span>since first captured event in this process</span></div><div><strong>${previous?n((v.mono_ns-previous.mono_ns)/1e6,3)+' ms':'—'}</strong><span>since previous captured event in this process</span></div></div>${calculation}<dl>${details||'<div><dt>Details</dt><dd>No additional fields</dd></div>'}</dl><p class="lm-caption">${e(v.host)} · ${e(v.process)} · process clock ${e(v.clock)} · event #${e(v.seq)}<br>Wall time ${e(new Date(v.wall_us/1000).toISOString())} (approximate across PCs). Values are recorded observations.</p>`;
    q('#lm-event-log').innerHTML=events.map((ev,i)=>`<button data-lm-event="${i}" class="${i===cursor?'selected':''}"><span>${i+1}. ${e(ev.stage)}</span><small>${e(ev.source)} · ${e(ev.clock)} #${e(ev.seq)}</small></button>`).join('');
    q('[data-lm="play"]').textContent=playing?'Pause observations':'Play observations';
  }
  async function poll(token){
    if(!mounted||token!==generation||fetching.has(token))return;
    fetching.add(token);
    try {const values=await Promise.all([call('/api/lab/state'),call('/api/traces/local')]);if(!mounted||token!==generation)return;if(!paused){[data,local]=values;render();}}
    catch(err){if(!paused)error('Dashboard collection unavailable: '+err.message);}
    finally{fetching.delete(token);}
    if(mounted&&token===generation)timer=setTimeout(()=>poll(token),2000);
  }
  function stopPlay(){clearInterval(playTimer);playing=false;}
  function mount(){
    mounted=true;paused=false;playing=false;generation++;const token=generation;
    q('#lab-monitor').addEventListener('click',async ev=>{
      const request=ev.target.closest('[data-lm-request]'),event=ev.target.closest('[data-lm-event]'),stage=ev.target.closest('[data-lm-stage]');
      if(request){selected=request.dataset.lmRequest;cursor=0;pinned=[];locked=true;stopPlay();renderTraces();return;}
      if(event){cursor=Number(event.dataset.lmEvent);stopPlay();renderEvent();return;}
      if(stage){locked=true;cursor=selectedEvents().findIndex(v=>v.stage.startsWith(stage.dataset.lmStage+'.'));stopPlay();renderEvent();return;}
      const button=ev.target.closest('[data-lm]');if(!button)return;const action=button.dataset.lm;
      try{
        if(action==='physical'||action==='local'){source=action;stopPlay();selected='';pinned=[];locked=false;error('');render();return;}
        if(action==='pause'){paused=!paused;button.textContent=paused?'Resume view':'Pause view';stopPlay();if(!paused){clearTimeout(timer);poll(generation);}render();return;}
        if(action==='export'){const blob=new Blob([JSON.stringify({exported_unix_s:Date.now()/1000,source,view_paused:paused,selected_request:selected,selected_events:selectedEvents(),data:source==='physical'?data:local},null,2)],{type:'application/json'}),url=URL.createObjectURL(blob),a=document.createElement('a');a.href=url;a.download='rescuemesh-observations.json';a.click();setTimeout(()=>URL.revokeObjectURL(url),1000);return;}
        if(action==='previous'||action==='next'){stopPlay();cursor+=action==='next'?1:-1;renderEvent();return;}
        if(action==='play'){if(playing){stopPlay();renderEvent();return;}locked=true;playing=true;if(cursor===selectedEvents().length-1)cursor=0;renderEvent();playTimer=setInterval(()=>{if(cursor>=selectedEvents().length-1){stopPlay();renderEvent();return;}cursor++;renderEvent();},1400);return;}
        button.disabled=true;error('');
        if(action==='sampling'){await call('/api/traces/config',{sample_permille:Number(q('#lm-sample').value)});}
        if(action==='discover'){await call('/api/lab/connect',{});}
        if(action==='connect'){if(!q('#lm-campaign').value)throw new Error('Discover and select a campaign first.');await call('/api/lab/connect',{campaign:q('#lm-campaign').value,trial:q('#lm-trial').value});}
        if(action==='disconnect'){await call('/api/lab/disconnect',{});}
        paused=false;q('[data-lm="pause"]').textContent='Pause view';clearTimeout(timer);await poll(generation);
      }catch(err){error(err.message);}finally{button.disabled=false;}
    });
    q('#lm-filter').addEventListener('input',ev=>{filter=ev.target.value;if(!selected.includes(filter)){selected='';pinned=[];locked=false;}renderTraces();});
    q('#lm-seek').addEventListener('input',ev=>{cursor=Number(ev.target.value);stopPlay();renderEvent();});
    q('#lm-campaign').addEventListener('change',()=>{q('#lm-trial').innerHTML='<option value="">Follow current / latest</option>';delete q('#lm-trial').dataset.values;});
    render();poll(token);
  }
  function leave(){mounted=false;generation++;clearTimeout(timer);stopPlay();}
  return {page,mount,leave};
})();
