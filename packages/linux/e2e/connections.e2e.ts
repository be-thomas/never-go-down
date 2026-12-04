// Phase 3/4 connection × chaos matrix against the full privileged cluster.
//
// Every connection type an application can hold is open at the same time, each over ONE TCP
// socket with no reconnect logic (any break, replay or loss makes it exit — and the edge's
// counters show it):
//
//   out-tcp    workload -> internet (edge TCP peer)
//   out-pg     workload -> internet Postgres (unmodified `pg` INSERT loop, checked in SQL)
//   in-tcp     internet (edge client) -> workload server (srv-a, a VIP)
//   loop       two processes inside ONE workload over 127.0.0.1 (CRIU moves both ends)
//   int-same   workload -> workload, both ACTIVE on the same node   (-> srv-a)
//   int-cross  workload -> workload on another node                 (-> srv-b)
//   int-rev    workload on a healthy node -> workload on the faulted node (-> srv-a)
//   disk       workload journaling to a file in its working directory (fsync) before each send:
//              memory and disk must come back from the same instant after every fault
//
// Before each fault, live `move`s line the actives up: srv-a, out-tcp, out-pg, loop, int-same,
// int-cross on the victim V; srv-b and int-rev on O; the third node T holds standbys only. Then
// one fault is injected and every lane must keep going on its ORIGINAL connection with zero
// duplicate and zero lost messages. Results (longest stall per lane) go to test-results/.
//
//   scripts/e2e.sh                     # all e2e suites
//   NGD_E2E_ONLY=sigkill,freeze scripts/e2e.sh
import assert from "node:assert/strict";
import { mkdirSync, writeFileSync } from "node:fs";
import { after, before, test } from "node:test";
import {
  activeOn,
  allLive,
  api,
  container,
  docker,
  EDGE_IP,
  edgeStats,
  log,
  powerOff,
  protectedBy,
  psql,
  ROUTER_IPS,
  ROUTER_SVCS,
  routerLeader,
  sh,
  sleep,
  StallMeter,
  waitFor,
  workloads,
  workloadServerStats,
  type ConnStats,
} from "./harness.ts";

const RUN = `cm${Date.now().toString(36)}`;
const id = (s: string) => `${RUN}-${s}`;
const LANE = "/ngd/packages/linux/itest/lane.mjs";
const SRV = "/ngd/packages/linux/itest/remote-server.ts";
const PG = "/ngd/packages/linux/itest/pg-writer.mjs";
const EDGE = `${EDGE_IP}:7000`;
const V = "node-1";
const O = "node-2";
const T = "node-3";
const ONLY = process.env.NGD_E2E_ONLY?.split(",").filter(Boolean) ?? null;

const W = {
  srvA: id("srv-a"),
  srvB: id("srv-b"),
  out: id("out-tcp"),
  pg: id("out-pg"),
  loop: id("loop"),
  intSame: id("int-same"),
  intCross: id("int-cross"),
  intRev: id("int-rev"),
  disk: id("disk"),
};
const ON_V = [W.srvA, W.out, W.pg, W.loop, W.intSame, W.intCross, W.disk];
const ON_O = [W.srvB, W.intRev];
const ALL = [...ON_V, ...ON_O];
/** Names under which lanes report to the edge's counting server. */
const LANES = {
  "out-tcp": W.out,
  "in-tcp": id("in-tcp"),
  loop: W.loop,
  "int-same": W.intSame,
  "int-cross": W.intCross,
  "int-rev": W.intRev,
  disk: W.disk,
};
const LANE_NAMES = Object.values(LANES);
const vips: Record<string, string> = {};
const results: Array<Record<string, unknown>> = [];

// ───────────────────────────── helpers ─────────────────────────────

async function deploy(wid: string, command: string[], redundancy = 2) {
  await api("POST", "/workloads", { id: wid, name: wid, command, redundancy });
}

function pg() {
  const [r, b, m, d] = psql(
    `SELECT count(*), count(DISTINCT backend), coalesce(max(seq),0), count(DISTINCT seq) FROM events WHERE writer='${W.pg}'`,
  )
    .split("|")
    .map(Number) as [number, number, number, number];
  return { rows: r, backends: b, maxSeq: m, distinctSeq: d };
}
const pgGapMs = (sinceSeq: number) =>
  Number(
    psql(
      `SELECT coalesce(max(extract(epoch FROM at - prev) * 1000), 0)::int FROM (SELECT at, lag(at) OVER (ORDER BY seq) prev FROM events WHERE writer='${W.pg}' AND seq > ${sinceSeq}) t`,
    ),
  );

/** Our workload processes on a node (the `[x]` keeps pgrep from matching its own shell). */
function processesOn(node: string): string {
  return sh(node, `pgrep -af '[${RUN[0]}]${RUN.slice(1)}-' || true`);
}

async function waitActive(
  ids: string[],
  pred: (node: string) => boolean,
  what: string,
  timeoutMs = 120_000,
) {
  return waitFor(
    what,
    async () => {
      const m = await workloads(ids);
      return ids.every((i) => activeOn(m.get(i), pred)) ? m : false;
    },
    timeoutMs,
    500,
  );
}

async function waitProtected(ids: string[], timeoutMs = 180_000) {
  await waitFor(
    "every workload protected by an in-sync standby",
    async () => {
      const m = await workloads(ids);
      return ids.every(
        (i) => activeOn(m.get(i), () => true) && protectedBy(m.get(i)),
      )
        ? true
        : false;
    },
    timeoutMs,
    500,
  );
}

/** Every lane (and the Postgres writer) advanced by at least `n` messages beyond `since`. */
async function waitProgress(
  since: Record<string, ConnStats>,
  pgSince: number,
  n = 15,
  timeoutMs = 180_000,
  lanes = LANE_NAMES,
  withPg = true,
) {
  await waitFor(
    `${n} more messages on every connection`,
    async () => {
      const s = await edgeStats();
      const behind = lanes.filter(
        (l) => (s[l]?.lastSeq ?? 0) < (since[l]?.lastSeq ?? 0) + n,
      );
      if (withPg && pg().maxSeq < pgSince + n) behind.push("out-pg");
      return behind.length === 0 ? true : false;
    },
    timeoutMs,
    500,
  );
}

/** The core assertion of the matrix: still the ORIGINAL connection, exactly-once, both ends. */
async function assertIntact(label: string, lanes = LANE_NAMES, withPg = true) {
  const s = await edgeStats();
  for (const l of lanes) {
    const c = s[l];
    assert.ok(c, `${label}: ${l} reported`);
    assert.equal(
      c.connections,
      1,
      `${label}: ${l} still on its original connection`,
    );
    assert.equal(c.closes, 0, `${label}: ${l} never closed`);
    assert.equal(c.resets, 0, `${label}: ${l} never reset`);
    assert.equal(c.dupes, 0, `${label}: ${l} zero duplicates`);
    assert.equal(c.gaps, 0, `${label}: ${l} zero losses`);
  }
  if (lanes.includes(W.disk)) {
    // The journal on the node running it now: exactly 1..n, and it covers every acked message.
    const w = (await workloads([W.disk])).get(W.disk);
    assert.ok(w?.activeNodeId, `${label}: disk lane running`);
    const [n, bad] = sh(
      w.activeNodeId,
      `awk 'NR!=$1{bad++} END{print NR, bad+0}' /var/lib/ngd/wk/${W.disk}/cwd/journal`,
    )
      .split(" ")
      .map(Number) as [number, number];
    assert.equal(bad, 0, `${label}: disk journal is exactly 1..${n}`);
    assert.ok(
      n >= s[W.disk]!.lastSeq,
      `${label}: disk journal (${n}) covers every acked message (${s[W.disk]!.lastSeq})`,
    );
  }
  if (withPg) {
    const r = pg();
    assert.equal(r.backends, 1, `${label}: out-pg on ONE Postgres connection`);
    assert.equal(r.rows, r.distinctSeq, `${label}: out-pg zero duplicate rows`);
    assert.equal(r.maxSeq, r.rows, `${label}: out-pg zero missing rows`);
  }
  // The server ends (ngd workloads) agree: one connection per client, nothing replayed or lost.
  const server: Array<[string, string[]]> = [
    [W.srvA, [LANES["in-tcp"], LANES["int-same"], LANES["int-rev"]]],
    [W.srvB, [LANES["int-cross"]]],
  ];
  for (const [srv, clients] of server) {
    const st = workloadServerStats(vips[srv]!);
    for (const cl of clients.filter((x) => lanes.includes(x))) {
      assert.equal(
        st[cl]?.connections,
        1,
        `${label}: ${srv} saw ONE connection from ${cl}`,
      );
      assert.equal(
        st[cl]?.dupes,
        0,
        `${label}: ${srv} got no replayed message from ${cl}`,
      );
      assert.equal(
        st[cl]?.gaps,
        0,
        `${label}: ${srv} lost no message from ${cl}`,
      );
    }
  }
}

/** Line the actives up (live moves), then wait until every workload is protected again. */
async function align() {
  await allLive();
  await waitProtected(ALL);
  const m = await workloads(ALL);
  const moves = [
    ...ON_V.map((w) => [w, V] as const),
    ...ON_O.map((w) => [w, O] as const),
  ].filter(([w, n]) => m.get(w)?.activeNodeId !== n);
  for (const [w, n] of moves)
    await api("POST", `/workloads/${w}/move`, { to: n });
  await waitActive(ON_V, (n) => n === V, `actives on ${V}`);
  await waitActive(ON_O, (n) => n === O, `actives on ${O}`);
  await waitProtected(ALL);
}

const nft = (node: string, rules: string[]) =>
  docker(
    "exec",
    container(node),
    "sh",
    "-c",
    `nft -f - <<'EOF'\ntable inet ngd_chaos\ndelete table inet ngd_chaos\ntable inet ngd_chaos {\n${rules.join("\n")}\n}\nEOF`,
  );
const healNft = (node: string) =>
  sh(node, "nft delete table inet ngd_chaos 2>/dev/null || true");

/** Undo every fault a scenario may have left behind, so one failure never cascades. */
function restoreCluster() {
  for (const svc of [...ROUTER_SVCS, "node-1", "node-2", "node-3"]) {
    const st = docker("inspect", "-f", "{{.State.Status}}", container(svc));
    if (st === "paused") docker("unpause", container(svc));
    else if (st !== "running") docker("start", container(svc));
  }
  for (const n of ["node-1", "node-2", "node-3"]) {
    try {
      healNft(n);
      sh(n, "tc qdisc del dev eth0 root 2>/dev/null || true");
    } catch {
      /* still booting */
    }
  }
}

/**
 * `resume` like an operator: until the router has declared a just-killed node DEAD, its gateway
 * still has to confirm the fence, so the router refuses (503, fail-safe). Retry until it succeeds.
 */
async function resume(wid: string, on?: string) {
  await waitFor(
    `resume ${wid}`,
    async () => {
      const w = (await workloads([wid])).get(wid);
      if (w?.phase === "RUNNING") return true;
      await api("POST", `/workloads/${wid}/resume`, on ? { on } : {});
      return true;
    },
    120_000,
    2000,
  );
}

interface Scenario {
  key: string;
  title: string;
  /** Inject the fault (and heal it). Lanes must have recovered by the time `check` runs. */
  run: (ctx: {
    s0: Record<string, ConnStats>;
    pg0: number;
  }) => Promise<Record<string, unknown> | void>;
  lanes?: string[];
  withPg?: boolean;
  skipAlign?: boolean;
}

async function scenario(sc: Scenario) {
  if (!sc.skipAlign) await align();
  const before = await workloads(ALL);
  const s0 = await edgeStats();
  const pg0 = pg().maxSeq;
  const lanes = sc.lanes ?? LANE_NAMES;
  const meter = new StallMeter(lanes);
  meter.start();
  const t0 = Date.now();
  let extra: Record<string, unknown> | void = undefined;
  try {
    extra = await sc.run({ s0, pg0 });
    await waitProgress(
      await edgeStats(),
      pg().maxSeq,
      10,
      180_000,
      lanes,
      sc.withPg !== false,
    );
  } finally {
    restoreCluster();
    // A scenario that failed half way may leave lanes PAUSED: resume them so the next one starts clean.
    const left = await workloads(ALL).catch(() => new Map<string, { phase?: string }>());
    for (const [w, v] of left) if ((v as { phase?: string }).phase === "PAUSED") await resume(w).catch((e) => log("matrix.cleanup_failed", { workloadId: w, error: String(e) }));
    const stalls = meter.stop();
    const afterW = await workloads(ALL).catch(() => new Map());
    const moved = ALL.filter(
      (w) => before.get(w)?.activeNodeId !== afterW.get(w)?.activeNodeId,
    ).length;
    const r = {
      scenario: sc.key,
      title: sc.title,
      ms: Date.now() - t0,
      stallMs: stalls,
      pgStallMs: sc.withPg === false ? null : pgGapMs(pg0),
      failedOver: moved,
      ...(extra ?? {}),
    };
    results.push(r);
    log("matrix.result", r);
  }
  await assertIntact(sc.key, lanes, sc.withPg !== false);
}

// ───────────────────────────── setup ─────────────────────────────

before(async () => {
  await allLive();
  for (const n of ["node-1", "node-2", "node-3"]) healNft(n);
  await deploy(W.srvA, ["node", SRV, "--tag", W.srvA]);
  await deploy(W.srvB, ["node", SRV, "--tag", W.srvB]);
  const servers = await waitActive(
    [W.srvA, W.srvB],
    () => true,
    "servers running",
  );
  vips[W.srvA] = servers.get(W.srvA)!.vip;
  vips[W.srvB] = servers.get(W.srvB)!.vip;
  // Servers must be listening before clients dial (clients never retry).
  await waitFor(
    "servers listening",
    () =>
      workloadServerStats(vips[W.srvA]!) && workloadServerStats(vips[W.srvB]!)
        ? true
        : false,
    60_000,
    1000,
  );
  await deploy(W.out, ["node", LANE, "--name", W.out, "--target", EDGE]);
  await deploy(W.pg, ["node", PG, "--name", W.pg]);
  await deploy(W.loop, [
    "node",
    LANE,
    "--name",
    W.loop,
    "--spawn-server",
    "7300",
    "--report",
    EDGE,
  ]);
  await deploy(W.intSame, [
    "node",
    LANE,
    "--name",
    W.intSame,
    "--target",
    `${vips[W.srvA]}:7000`,
    "--report",
    EDGE,
  ]);
  await deploy(W.intCross, [
    "node",
    LANE,
    "--name",
    W.intCross,
    "--target",
    `${vips[W.srvB]}:7000`,
    "--report",
    EDGE,
  ]);
  await deploy(W.disk, [
    "node",
    LANE,
    "--name",
    W.disk,
    "--target",
    EDGE,
    "--disk",
    "journal",
  ]);
  await deploy(W.intRev, [
    "node",
    LANE,
    "--name",
    W.intRev,
    "--target",
    `${vips[W.srvA]}:7000`,
    "--report",
    EDGE,
  ]);
  // The internet client of in-tcp lives on the edge (not managed by ngd: it never fails over).
  docker(
    "exec",
    "-d",
    container("edge"),
    "node",
    LANE,
    "--name",
    LANES["in-tcp"],
    "--target",
    `${vips[W.srvA]}:7000`,
    "--report",
    "127.0.0.1:7000",
  );
  await waitProgress({}, 0, 20, 240_000);
  log("matrix.deployed", { run: RUN, vips, workloads: ALL.length });
});

after(() => {
  docker(
    "exec",
    container("edge"),
    "sh",
    "-c",
    `pkill -f '[${RUN[0]}]${RUN.slice(1)}-in-tcp' || true`,
  );
  mkdirSync("test-results", { recursive: true });
  writeFileSync(
    `test-results/chaos-matrix-${RUN}.json`,
    JSON.stringify(
      { run: RUN, at: new Date().toISOString(), results },
      null,
      2,
    ),
  );
});

// ───────────────────────────── the matrix ─────────────────────────────

const SCENARIOS: Scenario[] = [
  {
    key: "baseline",
    title: "No fault (steady state, after live alignment moves)",
    run: async () => {
      await sleep(5000);
    },
  },
  {
    key: "router-restart",
    title: "Whole control plane restart (every router killed and restarted at once)",
    run: async () => {
      docker("restart", "-t", "0", ...ROUTER_SVCS.map(container));
      await allLive();
      await sleep(5000);
    },
  },
  {
    key: "router-leader-kill",
    title: "SIGKILL of the leader router (the others elect a new one)",
    run: async () => {
      const lead = await waitFor("a leader router", async () => (await routerLeader()) ?? false, 30_000, 500);
      docker("kill", "-s", "KILL", container(lead));
      await waitFor("a new leader router", async () => {
        const l = await routerLeader();
        return l && l !== lead ? l : false;
      }, 30_000, 250);
      await sleep(8000); // longer than a node heartbeat timeout: nothing may fail over
      docker("start", container(lead));
      await allLive();
    },
  },
  {
    key: "router-leader-and-active-kill",
    title: "SIGKILL of the leader router AND the ACTIVE node at the same moment",
    run: async () => {
      const lead = await waitFor("a leader router", async () => (await routerLeader()) ?? false, 30_000, 500);
      docker("kill", "-s", "KILL", container(lead));
      powerOff(V);
      await waitActive(ON_V, (n) => n !== V, `failover by the newly elected router`);
      docker("start", container(lead));
      docker("start", container(V));
    },
  },
  {
    key: "standby-node-kill",
    title: "SIGKILL of a node that only holds standbys",
    run: async () => {
      powerOff(T);
      await sleep(8000);
      docker("start", container(T));
      await allLive();
    },
  },
  {
    key: "live-move",
    title: "Live move of every lane (operator `move`)",
    run: async () => {
      for (const w of ON_V)
        await api("POST", `/workloads/${w}/move`, { to: O });
      await waitActive(ON_V, (n) => n === O, `actives on ${O}`);
    },
  },
  {
    key: "pause-resume-elsewhere",
    title: "Pause every lane (servers and clients) 10s, resume on another node",
    run: async () => {
      await Promise.all(ON_V.map((w) => api("POST", `/workloads/${w}/pause`)));
      await waitFor(
        "all PAUSED",
        async () =>
          [...(await workloads(ON_V)).values()].every(
            (w) => w.phase === "PAUSED",
          ),
        120_000,
        500,
      );
      const left = processesOn(V);
      assert.equal(left, "", `no paused process left on ${V}`);
      await sleep(10_000);
      await Promise.all(ON_V.map((w) => resume(w, T)));
      await waitActive(ON_V, (n) => n === T, `resumed on ${T}`);
    },
  },
  {
    key: "pause-node-dies-resume",
    title: "Pause, the node that held them dies while paused, resume anywhere",
    run: async () => {
      await Promise.all(ON_V.map((w) => api("POST", `/workloads/${w}/pause`)));
      await waitFor(
        "all PAUSED",
        async () =>
          [...(await workloads(ON_V)).values()].every(
            (w) => w.phase === "PAUSED",
          ),
        120_000,
        500,
      );
      powerOff(V);
      await sleep(3000);
      await Promise.all(ON_V.map((w) => resume(w)));
      await waitActive(ON_V, (n) => n !== V, "resumed on a live node");
      docker("start", container(V));
    },
  },
  {
    key: "app-crash",
    title:
      "Application crash: SIGKILL of every workload process on the ACTIVE node (host stays up)",
    run: async () => {
      sh(V, `pkill -KILL -f '[${RUN[0]}]${RUN.slice(1)}-' || true`);
      await waitActive(
        ON_V,
        (n) => n !== V,
        `failover away from ${V} after the crash`,
      );
    },
  },
  {
    key: "sigkill",
    title:
      "SIGKILL of the ACTIVE node (power loss: agent, gateway, conntrackd, workloads)",
    run: async () => {
      powerOff(V);
      await waitActive(ON_V, (n) => n !== V, `failover away from ${V}`);
      docker("start", container(V));
    },
  },
  {
    key: "graceful",
    title: "Graceful node shutdown (SIGTERM: drain + handoff)",
    run: async () => {
      docker("stop", "-t", "120", container(V));
      await waitActive(ON_V, (n) => n !== V, `handoff away from ${V}`);
      docker("start", container(V));
    },
  },
  {
    key: "freeze",
    title:
      "Frozen ACTIVE node (docker pause) failed over, then thawed as a zombie",
    run: async () => {
      docker("pause", container(V));
      await waitActive(ON_V, (n) => n !== V, `failover away from frozen ${V}`);
      await sleep(3000);
      docker("unpause", container(V));
      await sleep(10_000);
      assert.equal(
        processesOn(V),
        "",
        "the thawed zombie killed its own copies",
      );
    },
  },
  {
    key: "partition-router",
    title:
      "ACTIVE node cut off from the router only (still reaches peers and the internet)",
    run: async () => {
      nft(V, [
        "  chain o { type filter hook output priority -10; policy accept; ip daddr { " +
          ROUTER_IPS.join(", ") +
          " } drop; }",
        "  chain i { type filter hook input priority -10; policy accept; ip saddr { " +
          ROUTER_IPS.join(", ") +
          " } drop; }",
      ]);
      try {
        await waitActive(
          ON_V,
          (n) => n !== V,
          `failover away from partitioned ${V}`,
        );
        await sleep(5000);
      } finally {
        healNft(V);
      }
      await waitFor(
        "the zombie self-fences after the heal",
        () => (processesOn(V) === "" ? true : false),
        60_000,
        1000,
      );
    },
  },
  {
    key: "isolate",
    title:
      "ACTIVE node fully isolated (all underlay traffic dropped), then healed",
    run: async () => {
      nft(V, [
        '  chain o { type filter hook output priority -10; policy accept; oifname "eth0" drop; }',
        '  chain i { type filter hook input priority -10; policy accept; iifname "eth0" drop; }',
        '  chain f { type filter hook forward priority -10; policy accept; oifname "eth0" drop; iifname "eth0" drop; }',
      ]);
      try {
        await waitActive(
          ON_V,
          (n) => n !== V,
          `failover away from isolated ${V}`,
        );
        await sleep(5000);
      } finally {
        healNft(V);
      }
      await waitFor(
        "the zombie self-fences after the heal",
        () => (processesOn(V) === "" ? true : false),
        60_000,
        1000,
      );
    },
  },
  {
    key: "lossy-network",
    title:
      "Lossy, slow underlay on the ACTIVE node (netem 40±10ms, 3% loss) for 25s",
    run: async () => {
      sh(V, "tc qdisc replace dev eth0 root netem delay 40ms 10ms loss 3%");
      try {
        await sleep(25_000);
      } finally {
        sh(V, "tc qdisc del dev eth0 root 2>/dev/null || true");
      }
    },
  },
  {
    key: "router-down-node-kill",
    title:
      "Every router down AND the ACTIVE node killed; the routers come back and fail over",
    run: async () => {
      docker("kill", "-s", "KILL", ...ROUTER_SVCS.map(container));
      powerOff(V);
      await sleep(5000);
      docker("start", ...ROUTER_SVCS.map(container));
      await waitActive(
        ON_V,
        (n) => n !== V,
        `failover after the router returns`,
      );
      docker("start", container(V));
    },
  },
];

for (const sc of SCENARIOS) {
  test(
    `${sc.key}: ${sc.title}`,
    { skip: ONLY !== null && !ONLY.includes(sc.key) },
    () => scenario(sc),
  );
}

test(
  "n3-double-fault: an N=3 workload survives losing its ACTIVE and one standby at once",
  { skip: ONLY !== null && !ONLY.includes("n3-double-fault") },
  async () => {
    const tri = id("tri");
    await allLive();
    await deploy(tri, ["node", LANE, "--name", tri, "--target", EDGE], 3);
    await waitFor(
      "tri protected by 2 standbys",
      async () => {
        const w = (await workloads([tri])).get(tri);
        return activeOn(w, () => true) && protectedBy(w, 2) ? w : false;
      },
      240_000,
      500,
    );
    await api("POST", `/workloads/${tri}/move`, { to: V });
    await waitFor(
      "tri on V with 2 standbys",
      async () => {
        const w = (await workloads([tri])).get(tri);
        return activeOn(w, (n) => n === V) && protectedBy(w, 2) ? w : false;
      },
      240_000,
      500,
    );
    const s0 = await edgeStats();
    const meter = new StallMeter([tri]);
    meter.start();
    const t0 = Date.now();
    powerOff(V, O);
    try {
      await waitFor(
        "tri on the last node",
        async () => activeOn((await workloads([tri])).get(tri), (n) => n === T),
        180_000,
        500,
      );
      // Strict holding: with no standby left anywhere, output stays held (never released
      // unprotected) until a replacement standby exists. Bring one node back for that.
      const promotedAfterMs = Date.now() - t0;
      docker("start", container(O));
      await waitProgress(s0, 0, 15, 240_000, [tri], false);
      const stalls = meter.stop();
      const s = (await edgeStats())[tri]!;
      // The N=2 lanes lost both replicas when V and O died together: they cold-start (state lost).
      const m = await workloads(ALL);
      const r = {
        scenario: "n3-double-fault",
        title: "N=3: ACTIVE + one standby killed at once; one node restarted",
        ms: Date.now() - t0,
        promotedAfterMs,
        stallMs: stalls,
        n2Lanes: Object.fromEntries(
          ALL.map((w) => [w, m.get(w)?.activeNodeId ?? null]),
        ),
      };
      results.push(r);
      log("matrix.result", r);
      assert.equal(s.connections, 1, "tri kept its original connection");
      assert.equal(s.dupes, 0);
      assert.equal(s.gaps, 0);
      assert.equal(s.closes, 0);
    } finally {
      meter.stop(); // idempotent; a failed wait must not leave its sampling timer keeping the run alive
      restoreCluster();
    }
  },
);
