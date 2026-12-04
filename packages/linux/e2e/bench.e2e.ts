// What strict output-commit costs, measured on the real cluster: the same TCP client run
//   - directly on a node (no ngd: the baseline),
//   - as an ngd workload with N=1 (output held until each checkpoint is taken, no standby),
//   - as an ngd workload with N=2 (held until the standby acknowledged the checkpoint).
// Two shapes: strictly sequential request/response (round-trip latency) and a pipelined
// stream (throughput). Results go to test-results/bench-<run>.json.
//
//   NGD_E2E_FILES=packages/linux/e2e/bench.e2e.ts scripts/e2e.sh
import assert from "node:assert/strict";
import { mkdirSync, writeFileSync } from "node:fs";
import { test } from "node:test";
import { activeOn, allLive, api, EDGE_IP, log, protectedBy, sh, waitFor, workloads } from "./harness.ts";

const RUN = `bn${Date.now().toString(36)}`;
const BENCH = "/ngd/packages/linux/itest/bench.mjs";
const EDGE = `${EDGE_IP}:7000`;
const SECONDS = Number(process.env.NGD_BENCH_SECONDS ?? 15);

type Result = { mode: string; msgPerSec: number; rttMs: { p50: number; p90: number; p99: number; max: number }; kbPerSec?: number };
const MODES = [
  ["rtt", []],
  ["tput", ["--window", "64", "--size", "1024"]],
] as const;

async function asWorkload(mode: string, extra: readonly string[], redundancy: number): Promise<Result> {
  const wid = `${RUN}-${mode}-n${redundancy}`;
  await api("POST", "/workloads", {
    id: wid,
    name: wid,
    redundancy,
    command: ["node", BENCH, "--mode", mode, "--name", wid, "--target", EDGE, "--seconds", String(SECONDS), "--out", "result.json", ...extra],
  });
  return waitFor(
    `${wid} result`,
    async () => {
      const w = (await workloads([wid])).get(wid);
      if (!activeOn(w, () => true) || (redundancy > 1 && !protectedBy(w))) return false;
      const out = sh(w!.activeNodeId!, `cat /var/lib/ngd/wk/${wid}/cwd/result.json 2>/dev/null || true`);
      return out ? (JSON.parse(out) as Result) : false;
    },
    (SECONDS + 120) * 1000,
    1000,
  );
}

function direct(mode: string, extra: readonly string[]): Result {
  const name = `${RUN}-${mode}-direct`;
  const out = `/tmp/${name}.json`;
  // Same client, same edge, but from the node's own network namespace: no ngd on the path.
  const res = sh(
    "node-1",
    `rm -f ${out}; timeout ${SECONDS + 60} node ${BENCH} --mode ${mode} --name ${name} --target ${EDGE} --seconds ${SECONDS} --out ${out} ${extra.join(" ")} & p=$!; ` +
      `while [ ! -s ${out} ] && kill -0 $p 2>/dev/null; do sleep 0.5; done; kill $p 2>/dev/null; cat ${out}`,
  );
  return JSON.parse(res) as Result;
}

test("output-commit cost: direct vs ngd N=1 vs ngd N=2", async () => {
  await allLive();
  const rows: Array<Record<string, unknown>> = [];
  for (const [mode, extra] of MODES) {
    const base = direct(mode, extra);
    log("bench.result", { ...base, setup: "direct" });
    rows.push({ ...base, setup: "direct (no ngd)" });
    for (const n of [1, 2]) {
      const r = await asWorkload(mode, extra, n);
      log("bench.result", { ...r, setup: `ngd N=${n}` });
      rows.push({ ...r, setup: `ngd N=${n}` });
    }
  }
  mkdirSync("test-results", { recursive: true });
  writeFileSync(`test-results/bench-${RUN}.json`, JSON.stringify({ run: RUN, at: new Date().toISOString(), seconds: SECONDS, rows }, null, 2));
  for (const r of rows) assert.ok((r.msgPerSec as number) > 0, `${r.setup} ${r.mode} made progress`);
});
