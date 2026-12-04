import assert from 'node:assert/strict';
import { test } from 'node:test';
import { Gateway, MockFirewallDriver } from '@ngd/gateway';
import { EventLog, FakeClock, RpcError, type GatewayClient } from '@ngd/shared';
import { FanoutGatewayClient } from '@ngd/router';

function cluster(ids: string[]) {
  const clock = new FakeClock();
  const events = new EventLog(clock);
  const gws = new Map(ids.map((id) => [id, new Gateway(clock, events, new MockFirewallDriver())]));
  const down = new Set<string>();
  const clients = new Map<string, GatewayClient>(
    ids.map((id) => {
      const g = gws.get(id)!;
      const guard = <T>(fn: () => Promise<T> | T): Promise<T> => (down.has(id) ? Promise.reject(new RpcError(503, 'UNREACHABLE', `${id} down`)) : Promise.resolve(fn()));
      return [id, { fence: (r) => guard(() => g.fence(r)), state: (w) => guard(() => g.state(w)), list: () => guard(() => g.list()) }];
    }),
  );
  return { gws, down, clients };
}

const req = (epoch: number, activeNodeId: string | null) => ({ workloadId: 'w', vip: '10.99.0.2', epoch, activeNodeId, reason: 't' });

test('fan-out: every live gateway must confirm; dead nodes are skipped; the admitted node is always required', async () => {
  const { gws, down, clients } = cluster(['n1', 'n2', 'n3']);
  let live = ['n1', 'n2', 'n3'];
  const f = new FanoutGatewayClient(clients, () => live);
  await f.fence(req(1, 'n1'));
  for (const g of gws.values()) assert.equal(g.state('w')?.epoch, 1, 'SET_EPOCH reached every gateway');

  down.add('n3'); // n3's gateway unreachable while the router still thinks n3 is alive
  await assert.rejects(f.fence(req(2, 'n2')), /FENCE_UNCONFIRMED|not confirmed/);
  live = ['n1', 'n2']; // router declared n3 dead
  assert.equal((await f.fence(req(3, 'n2'))).activeNodeId, 'n2');

  // The admitted node's gateway is required even if the router thinks that node is dead.
  live = ['n1'];
  down.add('n2');
  await assert.rejects(f.fence(req(4, 'n2')), /n2/);
});

test('fan-out: a newer fence anywhere wins (CONFLICT); state/list report the highest epoch', async () => {
  const { gws, down, clients } = cluster(['n1', 'n2']);
  const f = new FanoutGatewayClient(clients);
  await f.fence(req(5, 'n1'));
  await gws.get('n2')!.fence(req(7, 'n2'));
  await assert.rejects(f.fence(req(6, 'n1')), (e: unknown) => e instanceof RpcError && e.code === 'CONFLICT');
  assert.equal((await f.state('w'))?.epoch, 7);
  assert.equal((await f.list()).find((x) => x.workloadId === 'w')?.epoch, 7);
  down.add('n2');
  assert.equal((await f.state('w'))?.epoch, 6, 'reachable gateways still answer (n1 applied 6 before n2 reported the conflict; the router never promotes on it)');
  down.add('n1');
  await assert.rejects(f.state('w'));
});

test('router config: an explicit undefined (unset CLI flag) keeps the default', async () => {
  const { Router, RouterStore } = await import('@ngd/router');
  const clock = new FakeClock();
  const r = new Router({ clock, events: new EventLog(clock), store: new RouterStore(':memory:'), agents: {} as never, gateway: {} as never, config: { heartbeatTimeoutMs: undefined } });
  assert.equal(r.cfg.heartbeatTimeoutMs, 10_000);
});

test('fan-out: a hung gateway on a dead node never stalls the fence (or the audit)', async () => {
  const { clients } = cluster(['n1', 'n2', 'n3']);
  const hang = new Promise<never>(() => {});
  const n1 = clients.get('n1')!;
  clients.set('n1', { fence: () => hang, state: () => hang, list: () => hang });
  const f = new FanoutGatewayClient(clients, () => ['n2', 'n3']);
  const t0 = Date.now();
  assert.equal((await f.fence(req(1, 'n2'))).epoch, 1);
  assert.equal((await f.list()).length, 1);
  assert.equal((await f.state('w'))?.epoch, 1);
  assert.ok(Date.now() - t0 < 1000, `took ${Date.now() - t0}ms`);
  clients.set('n1', n1);
});
