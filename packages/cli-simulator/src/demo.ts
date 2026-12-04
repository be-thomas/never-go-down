import readline from 'node:readline';
import { EventLog, realClock, type NgdEvent } from '@ngd/shared';
import { SimCluster } from './cluster.ts';
import { startDashboard } from './dashboard.ts';
import { demoView, describeEvent, interesting, type DemoTimings, type DemoView } from './demo-state.ts';

export interface DemoOptions {
  port: number;
  realtime: boolean;
  script: boolean;
  json: boolean;
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

export async function runDemo(opts: DemoOptions): Promise<void> {
  // Demo timings are compressed so failovers are watchable; --realtime uses production defaults.
  const timings: DemoTimings = opts.realtime
    ? { heartbeatMs: 3000, timeoutMs: 10_000, idleSyncMs: 750, coalesceMs: 5 }
    : { heartbeatMs: 1000, timeoutMs: 3500, idleSyncMs: 750, coalesceMs: 5 };
  const events = new EventLog(realClock, 5000);
  const c = new SimCluster({
    clock: realClock,
    events,
    routerConfig: { heartbeatIntervalMs: timings.heartbeatMs, heartbeatTimeoutMs: timings.timeoutMs, watchdogIntervalMs: 250, grayQuarantineMs: 60_000 },
    agentConfig: { heartbeatIntervalMs: timings.heartbeatMs, idleSyncIntervalMs: timings.idleSyncMs, egressCoalesceMs: timings.coalesceMs },
  });
  await c.start();
  c.router.deploy({ name: 'alert-engine', redundancy: 3, maxDelayMs: 500 });
  c.router.deploy({ name: 'trading-bot', redundancy: 2, maxDelayMs: 500 });

  let routerRestarting = false;
  const action = async (name: string, nodeId?: string, workloadId?: string) => {
    const n = nodeId ? c.nodes.get(nodeId) : undefined;
    if (nodeId && !n) throw new Error(`unknown host ${nodeId}`);
    if (['pause', 'resume', 'move', 'slider-up', 'slider-down'].includes(name) && !workloadId) throw new Error('select a workload first');
    if (name === 'move' && !n) throw new Error('select a destination host first');
    switch (name) {
      case 'hammer':
        if (n) c.hammer(n.spec.id);
        break;
      case 'graceful':
        if (n) await c.graceful(n.spec.id);
        break;
      case 'throttle':
        if (n) c.throttle(n.spec.id, n.checkpoint.throttle > 1 ? 1 : 120);
        break;
      case 'partition':
        if (n) c.net.isPartitioned(n.spec.id, 'router') ? c.heal(n.spec.id, 'router') : c.partitionFromRouter(n.spec.id);
        break;
      case 'revive':
        if (n) await c.revive(n.spec.id);
        break;
      case 'restart-router':
        if (routerRestarting) return;
        routerRestarting = true;
        c.killRouter();
        setTimeout(() => void c.startRouter().finally(() => (routerRestarting = false)), 4000);
        break;
      case 'pause':
        if (workloadId) await c.pause(workloadId);
        break;
      case 'resume':
        if (workloadId) await c.resume(workloadId, n?.spec.id);
        break;
      case 'move':
        if (workloadId && n) await c.move(workloadId, n.spec.id);
        break;
      case 'slider-up':
      case 'slider-down': {
        const w = workloadId ? c.router.workloads.get(workloadId) : undefined;
        if (!w || c.net.isDown('router')) return;
        c.router.update(w.spec.id, { redundancy: Math.max(1, Math.min(5, w.spec.redundancy + (name === 'slider-up' ? 1 : -1))) });
        break;
      }
      default:
        throw new Error(`unknown action ${name}`);
    }
  };
  const view = (): DemoView => demoView(c, timings);
  // Failed actions (e.g. "pause while failing over") are shown in the event log, never crash the demo.
  const safeAction = async (name: string, nodeId?: string, workloadId?: string) => {
    try {
      await action(name, nodeId, workloadId);
    } catch (err) {
      events.emit('warn', 'demo', 'demo.action_failed', { action: name, nodeId: nodeId ?? null, workloadId: workloadId ?? null, error: (err as Error).message });
      throw err;
    }
  };

  if (opts.script) return runScript(c, events, view, action, opts.json);

  const server = await startDashboard(opts.port, {
    view,
    recent: () => events.recent(),
    subscribe: (fn) => events.subscribe(fn),
    action: safeAction,
  });
  const dashUrl = `http://127.0.0.1:${opts.port}`;

  if (!process.stdin.isTTY) {
    console.log(`dashboard: ${dashUrl} (no TTY: streaming events; Ctrl+C to exit)`);
    events.subscribe((e) => interesting(e) && console.log(describeEvent(e)));
    await new Promise(() => {});
  }
  await runTui(c, events, view, (n, node, w) => safeAction(n, node, w).catch(() => {}), dashUrl);
  server.close();
  c.stop();
}

async function runScript(
  c: SimCluster,
  events: EventLog,
  view: () => DemoView,
  action: (n: string, node?: string, w?: string) => Promise<void>,
  json: boolean,
) {
  const t0 = Date.now();
  events.subscribe((e) => {
    if (json) console.log(JSON.stringify(e));
    else if (interesting(e)) console.log(`${((e.ts - t0) / 1000).toFixed(2).padStart(6)}s  ${describeEvent(e)}`);
  });
  const active = (w: string) => c.activeNodes(w)[0]!;
  const step = async (label: string, fn: () => Promise<void> | void, waitMs: number) => {
    if (!json) console.log(`\n── ${label} ──`);
    await fn();
    await sleep(waitMs);
  };
  await sleep(2000);
  await step('Graceful shutdown of the alert-engine ACTIVE (0ms state gap)', () => action('graceful', active('alert-engine')), 2000);
  await step('Hammer smash the trading-bot ACTIVE (power loss)', () => action('hammer', active('trading-bot')), 6000);
  await step('Gray failure: throttle the alert-engine ACTIVE', () => action('throttle', active('alert-engine')), 7000);
  let pausedOn = '';
  await step('Pause trading-bot: network-lock, dump with live TCP sockets to object storage, release all compute', async () => {
    pausedOn = active('trading-bot');
    await action('pause', undefined, 'trading-bot');
  }, 3000);
  await step('Resume trading-bot on a DIFFERENT host: same TCP connection, no RST, no reconnect', async () => {
    const other = c.router.snapshot().nodes.find((n) => n.id !== pausedOn && n.status === 'ALIVE')!.id;
    await action('resume', other, 'trading-bot');
  }, 3000);
  await step('Live-migrate alert-engine to another host (pre-copy + 0-gap handoff)', async () => {
    const cur = active('alert-engine');
    const dest = c.router.snapshot().nodes.find((n) => n.id !== cur && n.status === 'ALIVE')!.id;
    await action('move', dest, 'alert-engine');
  }, 3000);
  await step('Partition a host from the router, then restart the router', async () => {
    const victim = active('trading-bot');
    await action('partition', victim);
    await sleep(5000);
    await action('restart-router');
    await sleep(5000);
    await action('partition', victim);
  }, 4000);
  const v = view();
  if (!json) {
    console.log('\n── Result ──');
    for (const w of v.workloads)
      console.log(
        `${w.id.padEnd(14)} N=${w.redundancy} epoch=${w.epoch} ACTIVE=${w.activeNodeId} rows=${w.db.rows} duplicates=${w.db.duplicates} gaps=${w.db.gaps} ` +
          `tcp-connections=${w.db.connections} split-brain=${w.db.epochRegressions + w.db.multiWriterEpochs ? 'YES' : 'none'}`,
      );
  }
  c.assertInvariants();
  c.stop();
}

const color = (code: number) => (s: string) => (process.stdout.isTTY ? `\x1b[${code}m${s}\x1b[0m` : s);
const green = color(32), red = color(31), yellow = color(33), dim = color(2), bold = color(1), cyan = color(36);

async function runTui(c: SimCluster, events: EventLog, view: () => DemoView, action: (n: string, node?: string, w?: string) => Promise<void>, dashUrl: string) {
  let selNode = 0;
  let selW = 0;
  const log: Array<{ e: NgdEvent }> = [];
  events.subscribe((e) => {
    if (!interesting(e)) return;
    log.push({ e });
    if (log.length > 200) log.shift();
  });
  readline.emitKeypressEvents(process.stdin);
  process.stdin.setRawMode(true);
  process.stdout.write('\x1b[?1049h\x1b[?25l'); // alt screen, hide cursor
  const cleanup = () => process.stdout.write('\x1b[?25h\x1b[?1049l');
  process.on('exit', cleanup);

  const draw = () => {
    const v = view();
    const W = process.stdout.columns || 100;
    const H = process.stdout.rows || 40;
    const lines: string[] = [];
    const t = v.timings;
    lines.push(bold(' NEVER GO DOWN ') + dim(` · chaos simulator · dashboard ${dashUrl}`));
    lines.push(
      ` router gen ${v.routerGeneration}: ${v.routerUp ? (v.routerReady ? green('UP') : yellow('RECONCILING')) : red('DOWN — data plane keeps running')}` +
        dim(`  · heartbeat ${t.heartbeatMs}ms · dead after ${t.timeoutMs}ms · checkpoint on egress (+${t.coalesceMs}ms), idle ${t.idleSyncMs}ms · gateway fwd ${v.gateway.forwarded} drop ${v.gateway.dropped}`),
    );
    lines.push('');
    lines.push(bold(' HOSTS'));
    v.nodes.forEach((n, i) => {
      const st = n.crashed ? red('CRASHED ') : n.status === 'ALIVE' ? green('ALIVE   ') : n.status === 'DEGRADED' ? yellow('DEGRADED') : red(n.status.padEnd(8));
      const flags = [n.throttled ? yellow('throttled') : '', n.partitioned ? red('partitioned') : ''].filter(Boolean).join(' ');
      const reps = Object.entries(n.replicas)
        .map(([w, r]) => (r.state === 'ACTIVE' ? green(`${w}:ACTIVE@${r.epoch}`) : r.state === 'PASSIVE_STANDBY' ? dim(`${w}:standby`) : yellow(`${w}:${r.state}`)))
        .join(' ');
      lines.push(`${i === selNode ? cyan(' ▶') : '  '} ${String(i + 1)} ${n.id.padEnd(9)} ${dim((n.provider + '/' + n.region).padEnd(13))} ${st} ${dim(String(n.latencyMs ?? '-').padStart(5) + 'ms')} ${dim(n.processes + ' proc')} ${reps} ${flags}`);
    });
    lines.push('');
    lines.push(bold(' WORKLOADS') + dim('   (writes seen by the external DB through the gateway)'));
    v.workloads.forEach((w, i) => {
      const sb = w.db.epochRegressions + w.db.multiWriterEpochs;
      const phase = w.phase === 'RUNNING' ? green('RUNNING') : w.phase === 'PAUSED' ? cyan('PAUSED ') : yellow(w.phase);
      const fence = w.fence ? (w.fence.activeNodeId === null ? 'LOCKED' : w.fence.activeNodeId) + '@' + w.fence.epoch : '-';
      lines.push(
        `${i === selW ? cyan(' ▶') : '  '} ${w.id.padEnd(13)} ${phase} N=${w.redundancy} epoch=${String(w.epoch).padEnd(3)} ACTIVE=${(w.activeNodeId ?? (w.phase === 'PAUSED' ? '-' : red('none'))).padEnd(9)} fence=${fence}  rows=${w.db.rows} dup=${w.db.duplicates ? red(String(w.db.duplicates)) : green('0')} gaps=${w.db.gaps ? red(String(w.db.gaps)) : green('0')} tcp-conns=${w.db.connections <= 1 ? green(String(w.db.connections)) : yellow(String(w.db.connections))} split-brain=${sb ? red('YES') : green('none')}`,
      );
      if (w.phase === 'PAUSED' && w.snapshot)
        lines.push(cyan(`      ⏸ 0 CPU / 0 RAM: ${w.processes} processes · snapshot ${(w.snapshot.bytes / 1024).toFixed(1)}KB sha256:${w.snapshot.sha256}… from ${w.snapshot.fromNodeId ?? '?'} ${(w.snapshot.ageMs / 1000).toFixed(0)}s ago`));
      else
        lines.push(dim(`      held=${w.held} · standbys: ${w.replicas.filter((r) => r.state !== 'ACTIVE').map((r) => `${r.nodeId}(${r.syncAgeMs !== null ? r.syncAgeMs + 'ms' : 'no image'})`).join(' ') || '-'}`));
    });
    lines.push('');
    lines.push(bold(' KEYS ') + dim('↑↓/1-5 host · h hammer · g graceful · t throttle · p partition · v revive · r restart router · w workload · +/- slider N'));
    lines.push(bold('      ') + dim('z pause workload · x resume workload on host · m move workload to host · q quit'));
    lines.push('');
    lines.push(bold(' EVENTS'));
    const room = Math.max(3, H - lines.length - 1);
    for (const { e } of log.slice(-room)) {
      const ts = new Date(e.ts).toISOString().slice(11, 23);
      const txt = describeEvent(e);
      const line = ` ${dim(ts)} ${e.level === 'warn' ? yellow(txt) : e.level === 'error' ? red(txt) : txt}`;
      lines.push(line.length > W + 20 ? line.slice(0, W + 20) : line);
    }
    process.stdout.write('\x1b[H\x1b[2J' + lines.join('\n'));
  };
  const timer = setInterval(draw, 250);
  draw();

  await new Promise<void>((resolve) => {
    process.stdin.on('keypress', (str: string | undefined, key: { name?: string; ctrl?: boolean }) => {
      const v = view();
      const node = v.nodes[selNode]?.id;
      const wl = v.workloads[selW]?.id;
      if (key.ctrl && key.name === 'c') return resolve();
      switch (key.name ?? str) {
        case 'q':
          return resolve();
        case 'up':
          selNode = (selNode + v.nodes.length - 1) % v.nodes.length;
          break;
        case 'down':
          selNode = (selNode + 1) % v.nodes.length;
          break;
        case 'w':
          selW = (selW + 1) % Math.max(1, v.workloads.length);
          break;
        case 'h':
          void action('hammer', node);
          break;
        case 'g':
          void action('graceful', node);
          break;
        case 't':
          void action('throttle', node);
          break;
        case 'p':
          void action('partition', node);
          break;
        case 'v':
          void action('revive', node);
          break;
        case 'r':
          void action('restart-router');
          break;
        case 'z':
          void action('pause', undefined, wl);
          break;
        case 'x':
          void action('resume', node, wl);
          break;
        case 'm':
          void action('move', node, wl);
          break;
        default:
          if (str === '+' || str === '=') void action('slider-up', undefined, wl);
          else if (str === '-') void action('slider-down', undefined, wl);
          else if (str && /^[1-9]$/.test(str) && Number(str) <= v.nodes.length) selNode = Number(str) - 1;
      }
      draw();
    });
  });
  clearInterval(timer);
  process.stdin.setRawMode(false);
  cleanup();
}
