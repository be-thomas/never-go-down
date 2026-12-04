import http from 'node:http';
import { WebSocketServer } from 'ws';
import type { NgdEvent } from '@ngd/shared';
import { describeEvent, interesting, type DemoView } from './demo-state.ts';

export interface DashboardHooks {
  view: () => DemoView;
  recent: () => NgdEvent[];
  subscribe: (fn: (e: NgdEvent) => void) => () => void;
  action: (name: string, nodeId?: string, workloadId?: string) => Promise<void>;
}

/** Local web visualizer: live cluster state over WebSocket + chaos buttons. Binds to localhost only. */
export async function startDashboard(port: number, hooks: DashboardHooks): Promise<http.Server> {
  const server = http.createServer(async (req, res) => {
    const url = new URL(req.url ?? '/', 'http://local');
    if (req.method === 'POST' && url.pathname.startsWith('/chaos/')) {
      const action = url.pathname.slice('/chaos/'.length);
      try {
        await hooks.action(action, url.searchParams.get('node') ?? undefined, url.searchParams.get('workload') ?? undefined);
        res.writeHead(200, { 'content-type': 'application/json' }).end('{"ok":true}');
      } catch (err) {
        res.writeHead(400, { 'content-type': 'application/json' }).end(JSON.stringify({ error: (err as Error).message }));
      }
      return;
    }
    if (url.pathname === '/' || url.pathname === '/index.html') {
      res.writeHead(200, { 'content-type': 'text/html; charset=utf-8' }).end(PAGE);
      return;
    }
    res.writeHead(404).end();
  });
  const wss = new WebSocketServer({ server, path: '/ws' });
  wss.on('connection', (ws) => {
    const send = (m: unknown) => ws.readyState === ws.OPEN && ws.send(JSON.stringify(m));
    for (const e of hooks.recent().filter(interesting).slice(-60)) send({ type: 'event', text: describeEvent(e), level: e.level, ts: e.ts });
    const off = hooks.subscribe((e) => interesting(e) && send({ type: 'event', text: describeEvent(e), level: e.level, ts: e.ts }));
    const t = setInterval(() => send({ type: 'view', view: hooks.view() }), 250);
    ws.on('close', () => {
      off();
      clearInterval(t);
    });
  });
  await new Promise<void>((r) => server.listen(port, '127.0.0.1', r));
  return server;
}

const PAGE = /* html */ `<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Never Go Down</title>
<style>
:root{--bg:#f6f7f9;--panel:#fff;--ink:#1b1f24;--muted:#69717d;--line:#e2e5ea;--ok:#1f9d55;--warn:#c27c0e;--bad:#cf3a3a;--accent:#3a63d8;--chip:#eef1f5}
@media (prefers-color-scheme:dark){:root{--bg:#0f1216;--panel:#171b21;--ink:#e6e9ee;--muted:#8a93a0;--line:#262c35;--ok:#3ccf7e;--warn:#e9a93a;--bad:#ff6b6b;--accent:#7c9bff;--chip:#20262e}}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--ink);font:14px/1.45 ui-sans-serif,system-ui,-apple-system,Segoe UI,sans-serif}
header{padding:16px;border-bottom:1px solid var(--line);display:flex;gap:12px;align-items:center;flex-wrap:wrap}
h1{font-size:18px;margin:0}.sub{color:var(--muted);font-size:12px}
main{display:grid;gap:16px;padding:16px;grid-template-columns:minmax(0,1fr) minmax(0,420px)}
@media (max-width:900px){main{grid-template-columns:minmax(0,1fr)}}
.panel{background:var(--panel);border:1px solid var(--line);border-radius:10px;padding:14px;min-width:0}
h2{font-size:13px;text-transform:uppercase;letter-spacing:.06em;color:var(--muted);margin:0 0 10px}
.nodes{display:grid;grid-template-columns:repeat(auto-fill,minmax(190px,1fr));gap:10px}
.node{border:1px solid var(--line);border-radius:8px;padding:10px;cursor:pointer}.node.sel{outline:2px solid var(--accent)}
.node .id{font-weight:600}.node .meta{color:var(--muted);font-size:12px}
.st{display:inline-block;font-size:11px;padding:1px 7px;border-radius:99px;background:var(--chip);margin:2px 4px 2px 0}
.ALIVE{color:var(--ok)}.DEGRADED{color:var(--warn)}.DEAD,.crashed{color:var(--bad)}
.r-ACTIVE{background:var(--ok);color:#fff}.r-PASSIVE_STANDBY{background:var(--chip)}.r-PROMOTING,.r-DRAINING{background:var(--warn);color:#fff}
.btns{display:flex;flex-wrap:wrap;gap:8px;margin-top:12px}
button{font:inherit;border:1px solid var(--line);background:var(--chip);color:var(--ink);padding:6px 10px;border-radius:7px;cursor:pointer}
button:hover{border-color:var(--accent)}button.danger{color:var(--bad)}
table{width:100%;border-collapse:collapse;font-size:13px}td,th{padding:5px 6px;border-bottom:1px solid var(--line);text-align:left;white-space:nowrap}
th{color:var(--muted);font-weight:500}.tablewrap{overflow-x:auto}
.log{height:520px;overflow:auto;font:12px/1.5 ui-monospace,SFMono-Regular,Menlo,monospace}
.log div{padding:2px 0;border-bottom:1px dashed var(--line)}.log .warn{color:var(--warn)}.log .error{color:var(--bad)}
.good{color:var(--ok)}.badv{color:var(--bad)}
</style></head><body>
<header><div><h1>Never Go Down</h1><div class="sub" id="hdr">connecting…</div></div></header>
<main>
<section style="display:grid;gap:16px;min-width:0">
 <div class="panel"><h2>Hosts — click to select</h2><div class="nodes" id="nodes"></div>
  <div class="btns">
   <button class="danger" data-a="hammer">Hammer smash</button><button data-a="graceful">Graceful shutdown</button>
   <button data-a="throttle">Toggle gray-failure throttle</button><button data-a="partition">Toggle router partition</button>
   <button data-a="revive">Revive host</button><button data-a="restart-router">Restart router</button>
  </div></div>
 <div class="panel"><h2>Workloads — click to select</h2><div class="tablewrap"><table id="wl"></table></div>
  <div class="btns"><button data-a="pause">Pause</button><button data-a="resume">Resume on selected host</button><button data-a="move">Move to selected host</button>
   <button data-a="slider-up">N +1</button><button data-a="slider-down">N −1</button><span class="sub" id="wlsel"></span></div>
  <div class="sub" id="snap"></div></div>
</section>
<section class="panel"><h2>Fencing &amp; failover log</h2><div class="log" id="log"></div></section>
</main>
<script>
let view=null, sel=null, wsel=null;
const $=id=>document.getElementById(id), esc=s=>String(s).replace(/[&<>]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;'}[c]));
function render(){ if(!view) return;
 const t=view.timings;
 $('hdr').textContent=\`router gen \${view.routerGeneration}: \${view.routerUp?(view.routerReady?'UP':'RECONCILING'):'DOWN (data plane keeps running)'} · heartbeat \${t.heartbeatMs}ms · dead after \${t.timeoutMs}ms · strict output holding: checkpoint on egress (+\${t.coalesceMs}ms), idle every \${t.idleSyncMs}ms · gateway forwarded \${view.gateway.forwarded}, dropped \${view.gateway.dropped}\`;
 sel = sel ?? view.nodes[0]?.id; wsel = wsel ?? view.workloads[0]?.id;
 $('nodes').innerHTML=view.nodes.map(n=>\`<div class="node \${n.id===sel?'sel':''}" data-n="\${n.id}"><div class="id">\${n.id}</div>
  <div class="meta">\${n.provider} · \${n.region} · \${n.processes} process\${n.processes===1?'':'es'}</div>
  <div><span class="st \${n.crashed?'crashed':n.status}">\${n.crashed?'CRASHED':n.status}</span>\${n.throttled?'<span class="st DEGRADED">throttled</span>':''}\${n.partitioned?'<span class="st DEAD">partitioned</span>':''}\${n.latencyMs!=null?\`<span class="st">\${n.latencyMs}ms</span>\`:''}</div>
  <div>\${Object.entries(n.replicas).map(([w,r])=>\`<span class="st r-\${r.state}" title="epoch \${r.epoch} · counter \${r.counter??'–'} · held \${r.held}">\${w} \${r.state==='PASSIVE_STANDBY'?'STANDBY':r.state}</span>\`).join('')}</div></div>\`).join('');
 document.querySelectorAll('.node').forEach(el=>el.onclick=()=>{sel=el.dataset.n;render()});
 $('wl').innerHTML='<tr><th>workload</th><th>state</th><th>N</th><th>epoch</th><th>ACTIVE</th><th>gateway fence</th><th>processes</th><th>held pkts</th><th>DB rows</th><th>dupes</th><th>gaps</th><th>TCP conns</th><th>split-brain</th><th>standbys (sync age)</th></tr>'+
  view.workloads.map(w=>\`<tr style="cursor:pointer;\${w.id===wsel?'font-weight:600':''}" data-w="\${w.id}"><td>\${w.id}<div class="sub">\${w.vip}</div></td><td><span class="st \${w.phase==='RUNNING'?'ALIVE':'DEGRADED'}">\${w.phase}</span></td><td>\${w.redundancy}</td><td>\${w.epoch}</td><td>\${w.activeNodeId??(w.phase==='PAUSED'?'–':'<span class=badv>none</span>')}</td>
  <td>\${w.fence?(w.fence.activeNodeId===null?'LOCKED':w.fence.activeNodeId)+'@'+w.fence.epoch:'–'}</td><td>\${w.processes}</td><td>\${w.held}</td><td>\${w.db.rows}</td><td class="\${w.db.duplicates?'badv':'good'}">\${w.db.duplicates}</td><td class="\${w.db.gaps?'badv':'good'}">\${w.db.gaps}</td><td class="\${w.db.connections>1?'badv':'good'}">\${w.db.connections}</td>
  <td class="\${w.db.epochRegressions||w.db.multiWriterEpochs?'badv':'good'}">\${w.db.epochRegressions+w.db.multiWriterEpochs?'YES':'none'}</td>
  <td>\${w.replicas.filter(r=>r.state!=='ACTIVE').map(r=>r.nodeId+(r.syncAgeMs!=null?' ('+r.syncAgeMs+'ms)':' (no image)')).join(', ')}</td></tr>\`).join('');
 document.querySelectorAll('#wl tr[data-w]').forEach(el=>el.onclick=()=>{wsel=el.dataset.w;render()});
 $('wlsel').textContent='selected workload: '+(wsel??'')+' · selected host: '+(sel??'');
 const sw=view.workloads.find(w=>w.id===wsel);
 $('snap').textContent=sw&&sw.phase==='PAUSED'&&sw.snapshot?\`⏸ \${sw.id} is paused: \${sw.processes} processes (0 CPU / 0 RAM) · snapshot \${(sw.snapshot.bytes/1024).toFixed(1)}KB sha256:\${sw.snapshot.sha256}… from \${sw.snapshot.fromNodeId??'?'} · \${Math.round(sw.snapshot.ageMs/1000)}s ago\`:'';
}
function log(m){const d=document.createElement('div');d.className=m.level;d.textContent=new Date(m.ts).toLocaleTimeString()+'  '+m.text;$('log').prepend(d);while($('log').childNodes.length>400)$('log').lastChild.remove()}
document.querySelectorAll('button[data-a]').forEach(b=>b.onclick=async()=>{const r=await fetch('/chaos/'+b.dataset.a+'?node='+encodeURIComponent(sel??'')+'&workload='+encodeURIComponent(wsel??''),{method:'POST'});if(!r.ok){const e=await r.json().catch(()=>({}));log({level:'warn',ts:Date.now(),text:'⚠ '+b.dataset.a+': '+(e.error??r.status)})}});
(function connect(){const ws=new WebSocket((location.protocol==='https:'?'wss://':'ws://')+location.host+'/ws');
 ws.onmessage=m=>{const d=JSON.parse(m.data);if(d.type==='view'){view=d.view;render()}else log(d)};ws.onclose=()=>setTimeout(connect,1000)})();
</script></body></html>`;
