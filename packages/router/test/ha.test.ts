// Router HA glue: leadership changes around the Router's start, term-scoped writes, snapshot
// install atomicity, NOT_LEADER answers and the upgrade from a single (pre-Raft) router.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import type { Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import { callJson, EventLog, FakeClock, RpcError, type WorkloadRecord } from '@ngd/shared';
import { NotLeaderError, RaftNode } from '../src/raft.ts';
import { ReplicatedRouterStore, SqliteRaftStorage } from '../src/replicated-store.ts';
import { RouterHa } from '../src/ha.ts';
import { routerRoutes } from '../src/http.ts';
import type { Router } from '../src/router.ts';
import { RouterStore, type RouterStateDump, type RouterStateStore } from '../src/store.ts';

const settle = async (clock: FakeClock) => {
  for (let i = 0; i < 5; i++) await clock.advance(1);
};

interface FakeRouter { store: RouterStateStore; started: boolean; stopped: boolean; release: () => void }

function singleRouterHa(clock: FakeClock, made: FakeRouter[]) {
  return new RouterHa({
    id: 'router-1',
    peers: new Map(),
    local: new RouterStore(),
    clock,
    events: new EventLog(clock),
    makeRouter: (store) => {
      let release!: () => void;
      const gate = new Promise<void>((r) => (release = r));
      const f: FakeRouter = { store, started: false, stopped: false, release };
      made.push(f);
      return {
        start: async () => {
          await gate;
          f.started = true;
        },
        stop: () => (f.stopped = true),
        liveNodeIds: () => [],
      } as unknown as Router;
    },
  });
}

test('router HA: leadership lost and regained while the Router starts: a new Router still starts', async () => {
  const clock = new FakeClock(0);
  const made: FakeRouter[] = [];
  const ha = singleRouterHa(clock, made);
  ha.start();
  await settle(clock);
  assert.equal(made.length, 1, 'the leader starts a Router');

  // Deposed by a higher term, then elected again, all while the first Router is still starting.
  ha.raft.handleAppend({ term: ha.raft.term + 1, leaderId: 'router-x', prevLogIndex: 0, prevLogTerm: 0, entries: [], leaderCommit: 0 });
  assert.equal(ha.router, null);
  ha.raft.campaign();
  await settle(clock);
  assert.ok(ha.raft.isLeader() && ha.raft.ready);

  made[0]!.release();
  await settle(clock);
  assert.equal(made[0]!.stopped, true, 'the Router of the lost term is stopped');
  assert.equal(made.length, 2, 'a Router is started for the new term');
  made[1]!.release();
  await settle(clock);
  assert.equal(ha.router !== null && made[1]!.started, true);
  assert.equal(ha.canServe(), true, 'the leader serves again');
  ha.stop();
});

test('router HA: a Router from an earlier term can no longer write', async () => {
  const clock = new FakeClock(0);
  const made: FakeRouter[] = [];
  const ha = singleRouterHa(clock, made);
  ha.start();
  await settle(clock);
  made[0]!.release();
  await settle(clock);
  const w = { spec: { id: 'w1' } } as unknown as WorkloadRecord;
  made[0]!.store.saveWorkload(w); // its own term: allowed

  ha.raft.handleAppend({ term: ha.raft.term + 1, leaderId: 'router-x', prevLogIndex: 0, prevLogTerm: 0, entries: [], leaderCommit: 0 });
  ha.raft.campaign();
  await settle(clock);
  assert.ok(ha.raft.isLeader(), 'leader again, in a later term');
  // An operation of the old Router that outlived its stop() must not reach the new term's log.
  assert.throws(() => made[0]!.store.saveWorkload(w), NotLeaderError);
  assert.throws(() => made[0]!.store.setMeta('vipIndex', '9'), NotLeaderError);
  await assert.rejects(ha.store.barrierFor(1), NotLeaderError);
  ha.stop();
});

test('raft snapshot install is atomic with the router state (a failure leaves neither)', () => {
  const local = new RouterStore();
  const storage = new SqliteRaftStorage(local);
  const sm = new ReplicatedRouterStore(local);
  const clock = new FakeClock(0);
  const node = new RaftNode({ id: 'r2', peers: ['r1'], transport: {} as never, storage, stateMachine: sm, clock });
  sm.attach(node);
  const data: RouterStateDump = { nodes: [], workloads: [], replicas: [], epochs: [], meta: [['vipIndex', '7']] };
  const req = { term: 1, leaderId: 'r1', lastIndex: 5, lastTerm: 1, data };

  const compact = storage.compact.bind(storage);
  storage.compact = () => {
    throw new Error('crash between restoring the state and compacting the log');
  };
  assert.throws(() => node.handleSnapshot(req), /crash between/);
  assert.equal(local.getMeta('vipIndex'), null, 'the restored state was rolled back with the failed log compaction');
  assert.equal(sm.appliedIndex(), 0);

  storage.compact = compact;
  node.handleSnapshot(req);
  assert.equal(local.getMeta('vipIndex'), '7');
  assert.equal(sm.appliedIndex(), 5);
  assert.deepEqual(storage.snapshotMeta(), { index: 5, term: 1 });
  node.stop();
});

test('router API: a router that stopped leading answers 503 NOT_LEADER (callers try the next router)', async () => {
  const server: Server = await routerRoutes(() => {
    throw new NotLeaderError('router-2');
  }).listen(0);
  try {
    const base = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
    await assert.rejects(callJson(base, 'GET', '/workloads'), (err: unknown) => err instanceof RpcError && err.status === 503 && err.code === 'NOT_LEADER');
  } finally {
    server.close();
  }
});

test('router HA: a database from a router without Raft is refused, unless adopted', () => {
  const peers = new Map([
    ['router-1', 'http://127.0.0.1:1'],
    ['router-2', 'http://127.0.0.1:2'],
    ['router-3', 'http://127.0.0.1:3'],
  ]);
  const clock = new FakeClock(0);
  const preHa = () => {
    const s = new RouterStore();
    s.saveWorkload({ spec: { id: 'w1' } } as unknown as WorkloadRecord);
    return s;
  };
  const opts = (local: RouterStore, adoptDb = false) => ({ id: 'router-1', peers, local, clock, events: new EventLog(clock), adoptDb, makeRouter: () => ({}) as Router });

  assert.throws(() => new RouterHa(opts(preHa())), /--adopt-db/);

  const local = preHa();
  const ha = new RouterHa(opts(local, true));
  assert.deepEqual(new SqliteRaftStorage(local).snapshotMeta(), { index: 1, term: 0 }, 'the pre-HA state is the snapshot at index 1, term 0');
  assert.equal(ha.store.appliedIndex(), 1);
  assert.equal(local.loadWorkloads().length, 1, 'and is kept');
  // Restarting with the same flags (install.sh re-runs) does not seed again.
  assert.doesNotThrow(() => new RouterHa(opts(local, true)));

  // A fresh router, and a single router, need nothing.
  assert.doesNotThrow(() => new RouterHa(opts(new RouterStore())));
  assert.doesNotThrow(() => new RouterHa({ ...opts(preHa()), peers: new Map() }));
});
