<div align="center">

# Never Go Down (`ngd`)

### Your program keeps going, even when its computer breaks.

[![Play the game](https://img.shields.io/badge/%F0%9F%94%A8_play-Break_the_Server-ef5a5a)](https://be-thomas.github.io/never-go-down/)
[![License: AGPL v3](https://img.shields.io/badge/License-AGPL_v3-blue.svg)](LICENSE)
[![Node.js 24+](https://img.shields.io/badge/node-%3E%3D24-339933?logo=node.js&logoColor=white)](package.json)
[![Linux](https://img.shields.io/badge/platform-Linux-FCC624?logo=linux&logoColor=black)](#install-on-ubuntu-2204-or-2404)
[![Chaos tested](https://img.shields.io/badge/chaos%20matrix-15%2F15%20on%20real%20VMs-success)](docs/CHAOS-MATRIX.md)
[![CRIU](https://img.shields.io/badge/checkpoint-CRIU%204.x-informational)](https://criu.org)

[The story](#the-story-in-one-minute) · [Before and after](#before-and-after) · [Try it](#try-it) · [For engineers](#for-engineers) · [Install](#install-on-ubuntu-2204-or-2404) · [Limits](#known-limits) · [FAQ](#faq)

<a href="https://be-thomas.github.io/never-go-down/"><img src="docs/game.png" width="760" alt="Break the Server: a normal computer that gets smashed forgets its count; with Never Go Down, a PASSIVE copy becomes ACTIVE and the program keeps counting"></a>

### 🔨 [Play "Break the Server" in your browser →](https://be-thomas.github.io/never-go-down/)

Smash or restart computers. A normal one forgets everything; with `ngd` a PASSIVE copy becomes ACTIVE and the program keeps counting.<br>
30 seconds, nothing to install.

</div>

---

## The story in one minute

Ana, Ben and Cleo are building one LEGO tower. People are watching.

- ⚡ **Ana is ACTIVE: she builds.** Every brick she adds, the people can see.
- 🧊 **Ben and Cleo are PASSIVE: they don't build.** They sit in other rooms.
  Ana keeps sending them photos of the tower, and they keep the newest one.
- ✋ **Ana has one rule:** she only shows a new brick to the people *after* Ben and Cleo
  both say "I have the photo with that brick in it."

Then a shelf falls on Ana's table. 💥 Her tower is gone, right in the middle of building.

- 🧑‍🏫 **The teacher notices** after a few seconds.
- 🚪 **The teacher locks Ana's door**, so even if Ana gets up again, she can't show
  anyone a brick anymore.
- ⚡ **Ben becomes ACTIVE.** He builds the tower again from the newest photo and keeps
  going, right where Ana stopped. Cleo stays PASSIVE and keeps getting photos.
- 🆕 **The teacher brings in Dev** as a new PASSIVE helper, so two photos are always safe.

The people wait a few seconds. Then the tower keeps growing.
**They never see a brick twice. They never see a brick go missing.**
Ana's rule makes sure of that: every brick they ever saw is already in the photos.

```mermaid
flowchart LR
    A["1️⃣ ⚡ Ana adds<br/>a brick"] --> B["2️⃣ 📸 Ana sends a photo<br/>to Ben and Cleo"]
    B --> C["3️⃣ 👍 Ben and Cleo:<br/>“We have it!”"]
    C --> D["4️⃣ 👀 Now the people<br/>may see the brick"]
```

### Now swap the LEGO for a real program

| In the story | In real life |
|---|---|
| ⚡ Ana, the ACTIVE one | the copy of your program that runs right now, on one computer (a **server**) |
| 🧊 Ben and Cleo, the PASSIVE ones | frozen copies of your program on other servers; they wait and do no work |
| 📸 a photo | a snapshot of everything your program remembers, taken again and again, very often |
| 🧱 showing a brick | your program sending a message out, like "pay Bob 10 €" to a bank |
| 👀 the people | everyone outside: the bank, the database, your users |
| 🧑‍🏫 the teacher | the **router**, a small program that watches all the servers |
| 🚪 locking Ana's door | blocking the broken server's way out, so it can never send anything again |
| 🆕 Dev joins | `ngd` starts a new PASSIVE copy on another server, so you keep the number of copies you asked for |

Say your program sends payments to a bank, all over one long phone call.
The server it runs on suddenly loses power. With `ngd`:

```mermaid
flowchart LR
    X["🔨 Server A<br/>(ACTIVE) breaks!"] --> T["🧑‍🏫 Router notices<br/>and locks<br/>Server A's door"]
    T --> B["⚡ The PASSIVE copy<br/>on Server B becomes<br/>ACTIVE, from the<br/>newest photo"]
    B --> K["🏦 The bank sees<br/>a short pause,<br/>then everything<br/>goes on"]
```

- The bank stays on **the same phone call**. Nobody hangs up and calls back.
- **No payment is sent twice. No payment goes missing.**
  If the bank had not heard a payment yet, Server B says it again.
  If the bank had already heard it, the bank's phone line quietly ignores the repeat.
- The wait is about **5 to 10 seconds**. The bank sees a pause, not an error.
- You **don't change a single line** of your program. Any Linux program works.

## Before and after

| When the server breaks… | Normal restart | With `ngd` |
|---|---|---|
| What the program remembers | 😵 forgets everything | 🧠 remembers everything up to the newest photo |
| The connection to the bank | 📵 hangs up, has to call back | 📞 the same call keeps going |
| The payment it was sending | 😬 might be sent twice, or lost | ✅ sent exactly once |
| Do you change your code? | maybe, to cope with all this | no |

## Two more tricks

```mermaid
flowchart LR
    R["🏃 Program<br/>running"] -- "pause" --> S["😴 Asleep in storage<br/>uses no computer at all"]
    S -- "wake up<br/>on any server" --> R2["🏃 Running again,<br/>same memory,<br/>same connections"]
```

- 😴 **Pause and wake up.** Put a program to sleep so it uses no computer at all.
  Wake it up later, on the same server or another one. It carries on as if nothing happened.
- 🚚 **Move.** Move a running program to another server while it keeps its connections.

## Who is it for?

Programs that run for a long time and must not lose their place: workers that send payments,
queue workers, trading bots, game and chat servers, long data jobs, AI agents with a lot in their
memory, and old programs nobody dares to touch.

## What it costs (the honest part)

- ⏱️ **Every message waits a little** (about 60 ms) until the newest photo is safe on the
  other server. That is fine for important work, but `ngd` is not for super-fast, high-volume traffic.
- 👯 **Keep at least two copies.** If every copy breaks at the same moment, the memory is gone.
- 🧑‍🏫 **Run three routers (teachers).** They vote for one leader. If one dies, another takes
  over in a few seconds. If two of three are down, programs keep running, but nobody can take over
  until one is back. Details in [Known limits](#known-limits).
- 🧪 **Tested on Hetzner Cloud and Docker so far.** Check other providers before you rely on them.
- 🔒 **Use a private network.** The password checks who is calling, but it does not hide the
  data on its way between servers.

## Try it

You need [Node.js](https://nodejs.org) 24 or later. Nothing on your computer is changed;
this runs a pretend cluster of servers on your own machine.

```sh
git clone https://github.com/be-thomas/never-go-down && cd never-go-down
npm install
npm run demo
```

Then smash a server with a hammer (press `h`) and watch the program jump to another one.
Or skip the install and [play it in your browser](https://be-thomas.github.io/never-go-down/).

---

## For engineers

Everything above, in precise terms. **`kill -9` the server. The TCP connection survives.**

**Zero-code-change high availability for any Linux process.** Transparent failover, live migration
and pause-to-zero for unmodified long-running programs, built on CRIU checkpoint/restore, nftables
and WireGuard. No SDK, no sidecar, no rewrite, no lost or duplicated output.

Your worker holds a Postgres connection, a WebSocket, a half-finished job and 2 GB of in-memory
state. The host dies. Normally that means a restart, a reconnect, a replay and, somewhere, a
duplicated charge or a lost message.

With `ngd`, one copy of the process is ACTIVE and frozen PASSIVE standbys wait on other hosts. When the
active host dies, a standby resumes from the newest checkpoint. Because no output ever leaves
before the standbys hold the checkpoint that produced it, that checkpoint already covers
everything any client has seen. The resumed process has **the same TCP sockets**, the same PID
tree and the same memory, so Postgres keeps the **same backend connection**. Nobody reconnects.
Nothing is sent twice.

```text
$ docker kill -s KILL node-1          # pull the plug on the active host
  ...  ≈5 s later, on node-2:
  same Postgres backend pid · 0 duplicate rows · 0 missing rows · no TCP reset
```

### Why ngd

| | Kubernetes / systemd restart | VM high availability | Application-level replication | **ngd** |
|---|---|---|---|---|
| Code changes | none | none | a lot | **none** |
| In-memory state after a crash | lost | lost (cold boot) | kept, if you wrote it | **kept** |
| Open TCP connections | reset | reset | reset | **kept (same socket)** |
| Duplicate side effects after failover | possible | possible | depends on you | **impossible by design** |
| Zombie old primary can still write | yes, unless fenced | yes, unless fenced | depends | **fenced at the egress gateway** |
| Pause to 0 CPU / 0 RAM, resume elsewhere | no | no | no | **yes** |

ngd is for **stateful, long-running processes whose value is not losing the session**: queue
consumers, trading and bidding bots, game and chat servers, long ETL jobs, scrapers, AI agents with
in-memory context, legacy daemons nobody dares to touch. It is not for latency-critical or
bulk-throughput paths (see [the cost](#known-limits)).

## How it works

1. **One ACTIVE, N−1 frozen PASSIVE standbys.** The process runs, unmodified, in its own network namespace
   with a stable virtual IP. Standbys on other hosts hold a CRIU image of it and use no CPU.
2. **Every outbound packet is held** (NFQUEUE, fail-closed) until every standby has acknowledged
   the checkpoint that produced it. Checkpoints are incremental: only changed 4 KB memory pages are
   shipped, zstd-compressed, straight to the standbys.
3. **So the outside world never sees anything a standby cannot reproduce.** After a crash the
   standby restores and transmits the unacknowledged packets for the first time from the
   checkpointed TCP send queue: no duplicates, no gaps.
4. **Failover is fenced, not trusted.** A new epoch is written to disk, every egress gateway is told
   which `(node, epoch)` may speak, the floating IP moves, and only then does the standby resume.
   A frozen "zombie" primary that wakes up later is dropped at its own gateway and self-fences.

**Output commit** (one burst of output):

```mermaid
sequenceDiagram
    participant P as Process (unmodified)
    participant G as Gateway
    participant A as ngd agent
    participant S as Standbys
    participant W as Outside world
    P->>G: sends a packet
    Note over G: held (fail-closed)
    G-->>A: output pending
    A->>S: checkpoint: changed pages only
    S-->>A: ack
    A->>G: release
    G->>W: packet leaves the host
```

## Architecture

```mermaid
flowchart LR
    R["ngd-router × 3 (Raft)<br/>one leader · epochs<br/>placement"]

    subgraph N1["node-1 · ACTIVE"]
      direction TB
      A1["agent<br/>CRIU checkpoints"]
      W1["your process<br/>(own netns + VIP)"]
      G1["gateway<br/>hold + epoch fence"]
      W1 --> G1
    end

    subgraph SB["standbys"]
      direction TB
      I2[("node-2<br/>frozen image<br/>0 CPU")]
      I3[("node-3<br/>frozen image<br/>0 CPU")]
    end

    FIP{{"floating IP"}}
    C(["clients · Postgres · APIs"])

    A1 -. "heartbeat" .-> R
    A1 -- "changed pages ⇄ ack" --> SB
    G1 ==> FIP ==> C
```

Each node runs one `ngd-node` process (agent + gateway + data plane). Every agent heartbeats to the
router; the router sets the fence on every gateway (`SET_EPOCH`) and moves the floating IP on
failover. See [Linux data plane](#linux-data-plane) for the namespaces and nftables rules.

**Failover, step by step:**

```mermaid
sequenceDiagram
    autonumber
    participant R as Router
    participant A as Node 1 (ACTIVE)
    participant G as All gateways
    participant F as Floating IP
    participant S as Node 2 (standby)
    A--xR: heartbeats stop (crash, power loss, partition)
    Note over A: lease expires: holds all output
    R->>R: save new epoch to disk
    R->>G: fence: only node 2 may send
    R->>F: move IP to node 2
    R->>S: PROMOTE
    S->>S: check fence, then CRIU restore
    Note over S: same TCP sockets continue.<br/>No reconnect, no duplicates.
```

## Results

Every number below was measured on real hardware; methodology and raw data are linked.

| | Measured | Where |
|---|---|---|
| 💥 **Power-off failover on real VMs** | a fresh `install.sh` cluster on two Hetzner VMs; the active VM powered off with no shutdown: **failed over in 6.2 s, state kept** (counter continued) | [`bench/hetzner/install-check.ts`](bench/hetzner/install-check.ts) |
| 🔥 **Chaos matrix** | 14 real-kernel fault scenarios (SIGKILL, freeze/zombie, partitions, router crash, disk, double faults) × 7 connection types: **15/15 on 3 Hetzner rounds and 3 Docker rounds** on the release code, 0 duplicates, 0 gaps; 300/300 randomized simulator seeds | [Chaos matrix](docs/CHAOS-MATRIX.md) |
| 🐘 **Postgres connection survives** | SIGKILL of the whole active node mid-INSERT stream: 1 Postgres backend for the whole run, 0 duplicate rows, 0 missing rows, no reset in the Postgres log | [Real cluster](#real-cluster-tests) |
| 🧠 **Sync cost on x86** | a 500 MB process checkpoints in **8 MB / ~70 ms** incrementally vs 506 MB / ~0.5 s in full: **61× less data**, flat in process size | [Hetzner x86 results](docs/HETZNER-X86.md#1-full-vs-incremental-checkpoints) |
| ✅ **Mixed Intel + AMD pools** | Intel Skylake + AMD Genoa, Milan, Rome: **32/32** tours around all four CPUs kept running with bit-identical results; without ngd's ISA masks **32/32 died** (SIGILL) | [Mixed-CPU pools](docs/CPU-POOL.md) |
| ⏱️ **Cost of the guarantee** | one checkpoint round trip per request/response (p50 59–66 ms on the arm64 dev cluster) | [Known limits](#known-limits) |

## Quick start

You need Node 24 or later. TypeScript runs natively, so there is no build step, and the simulator
runs unprivileged on any OS.

```sh
git clone https://github.com/be-thomas/never-go-down && cd never-go-down
npm install
npm run demo             # interactive terminal UI + dashboard at http://127.0.0.1:7777
npm run demo -- --script # scripted tour: failover, pause/resume, move, router restart
npm test                 # unit + scenario + pause/resume + HTTP + randomized chaos suite
```

In the demo, smash hosts and watch workloads fail over:

| Key | Action |
|---|---|
| `↑` `↓` or `1`–`5` | Select a host |
| `w` | Select a workload |
| `h` | Hammer smash the host (hard crash) |
| `g` | Graceful shutdown of the host |
| `t` | Toggle gray-failure throttle on the host |
| `p` | Partition the host from the router |
| `v` | Revive a crashed host |
| `r` | Restart the router |
| `+` / `-` | Raise or lower N for the workload |
| `z` / `x` / `m` | Pause / resume on the selected host / move to the selected host |

The dashboard has the same controls as buttons. Longer chaos runs:

```sh
NGD_CHAOS_SEEDS=1000 NGD_CHAOS_STEPS=90 node --disable-warning=ExperimentalWarning --test test/chaos.test.ts
```

To replay one failing seed with its event log, set `NGD_CHAOS_SEED=<n> NGD_CHAOS_DEBUG=1 NGD_TEST_LOG=1`.

**Run the real thing in Docker** (privileged containers, real kernel, real CRIU, real Postgres;
nothing privileged touches your machine):

```sh
npm run test:e2e   # 3-node cluster + edge + Postgres, every e2e suite and the chaos matrix
```

## Install on Ubuntu 22.04 or 24.04

Works on Hetzner, OVH or any VM. One command per host:

```sh
export NGD_CLUSTER_TOKEN=$(openssl rand -hex 32)   # same secret on every host

curl -sSL https://<host>/install.sh | sudo sh -s -- --source https://<host>/ngd.tar.gz \
  --role node --node-id node-1 --index 1 --addr 10.0.0.11 \
  --peers node-2=2@10.0.0.12,node-3=3@10.0.0.13 \
  --router http://10.0.0.5:7300,http://10.0.0.6:7300,http://10.0.0.7:7300 \
  --cluster-token "$NGD_CLUSTER_TOKEN"

# three routers (run on 10.0.0.5, .6 and .7 with --router-id router-1, router-2, router-3)
curl -sSL https://<host>/install.sh | sudo sh -s -- --source https://<host>/ngd.tar.gz \
  --role router --router-id router-1 \
  --routers router-1=http://10.0.0.5:7300,router-2=http://10.0.0.6:7300,router-3=http://10.0.0.7:7300 \
  --gateways node-1=http://10.0.0.11:7400,node-2=http://10.0.0.12:7400,node-3=http://10.0.0.13:7400 \
  --cluster-token "$NGD_CLUSTER_TOKEN" \
  --floating-ip 'hetzner:{"floatingIps":{"10.99.0.2":123},"servers":{"node-1":1001,"node-2":1002,"node-3":1003}}'
```

The three routers elect a leader by majority vote (Raft) and keep identical state. Lose any one
of them and another takes over in a few seconds; the workloads do not move because of it. A
router can share a host with a node (`--role all`). One router without `--routers` also works,
without router HA. With HA, give every router the same `HCLOUD_TOKEN` (floating IP) and make
`--snapshots` storage that every router can read (it holds paused workloads).

To upgrade a single router to three, re-run the installer on it with `--routers ...` plus
`--adopt-db --force-config`. Its database then becomes the cluster's state. Install the two new
routers with `--join`: they start empty and wait to be caught up from it, so they cannot elect each
other and drop that state. A router that finds pre-HA state in its database refuses to start
without `--adopt-db`.

Then deploy any command, with two copies:

```sh
curl -s -H "Authorization: Bearer $NGD_CLUSTER_TOKEN" -H 'content-type: application/json' \
  http://10.0.0.5:7300/workloads -d '{"id":"worker","name":"worker","command":["node","/srv/worker.js"],"redundancy":2}'
```

The installer:

- installs the OS packages, CRIU from the CRIU PPA, and a pinned, checksum-verified Node.js;
- rebuilds CRIU once with ngd's TCP repair fix (`packages/linux/native/build-criu.sh`, about a
  minute). Stock CRIU fails to checkpoint a TCP connection whose peer has acknowledged only part
  of the first queued segment, which is routine right after a restore. The node's capability
  check fails without the fix; `NGD_ALLOW_STOCK_CRIU=1` overrides that for workloads without TCP
  connections;
- runs `npm ci --omit=dev` from the lockfile;
- generates the node's WireGuard key on first start (kept in `/var/lib/ngd/keys`). Nodes exchange
  public keys through the router (`POST /nodes/mesh-key`, `GET /nodes/mesh-keys`, persisted in the
  router DB), so the order in which hosts are installed does not matter; a node waits up to 10
  minutes for its peers, and a reinstalled peer's new key is picked up within 30 s;
- writes the cluster token (`--cluster-token`, the same secret everywhere) as `NGD_CLUSTER_TOKEN`.
  The router, agent and gateway APIs then reject any call without `Authorization: Bearer <token>`
  (only `/healthz` is open), and the event stream needs it too. Without a token, anyone who can
  reach port 7300 can run commands as root on every node, so the installer refuses to run without
  one (`--insecure-no-token` for an isolated lab). The token authenticates callers but does not
  encrypt: keep ports 7300/7400/7500 on a private network or behind a firewall;
- builds `ngd-nfq` and `ngd-exec`;
- writes `/etc/ngd/{node,router}.env` (kept on re-run unless `--force-config`) and the
  `ngd-node`/`ngd-router` systemd units.

**Checkpoint drivers:** `NGD_CHECKPOINT=auto|criu|firecracker`.

- **`auto`** uses Firecracker only when `/dev/kvm`, `NGD_FC_KERNEL` and `NGD_FC_ROOTFS` are all
  present. Otherwise it uses CRIU.
- **Firecracker** runs the workload as the init process of a microVM. The microVM's tap device is
  bridged into the workload's netns, and the VIP lives in the guest kernel, so every TCP
  connection is part of the VM snapshot. A checkpoint pauses the VM, takes a snapshot, then
  resumes it. Only changed 4 KB pages of guest memory are shipped. Restore uses a `File` or
  `Uffd` (userfaultfd) memory backend.
- The guest rootfs is read-only. Writable state lives in a tmpfs overlay (`packages/linux/vm/ngd-init`).

## Router API

All calls need `Authorization: Bearer $NGD_CLUSTER_TOKEN`. Send them to any router: followers
forward to the leader. Each router also streams its own structured events over WebSocket at
`/events` (failovers are in the leader's), and `GET /raft/status` shows its role, term and leader.

| Method | Path | Purpose |
|---|---|---|
| POST | `/workloads` | Deploy a workload |
| PATCH | `/workloads/:id` | Change N or `maxDelayMs` |
| POST | `/workloads/:id/pause` | Pause to object storage (0 CPU, 0 RAM) |
| POST | `/workloads/:id/resume` | Resume; optional body `{"on": "<node>"}` |
| POST | `/workloads/:id/move` | Live-migrate; body `{"to": "<node>"}` |
| POST | `/workloads/:id/release` | Leave `QUARANTINED` (crash loop): reset the crash budget, promote the freshest standby |
| POST | `/workloads/:id/handoff` | Graceful handoff |
| GET | `/cluster` | Full cluster snapshot |

## How failover stays safe

1. **Epoch is written to SQLite before anything else.** Epoch numbers are never reused, even
   across router crashes.
2. **Gateway fence first.** The gateway is told "only `(node, epoch)` may emit traffic for this
   workload". It revokes every other peer and fails closed for unknown workloads. If the router
   can't confirm the fence, it promotes nothing. A fence with no admitted node is a
   **network-lock**: all traffic for the workload's VIP is dropped, and no RST leaks.
3. **PROMOTE and RESUME only after the fence.** The agent checks the fence at the gateway itself
   before restoring and unlocking the netns. It rejects stale epochs. Standbys reject page deltas
   from stale epochs, using the current holder's epoch as their floor.
4. **Strict `T0 -> T1` output holding, always on.** There is no setting to turn it off. Every
   outbound packet is held until every in-sync standby has acknowledged the checkpoint that
   produced it. Checkpoints are driven by activity:
   - The first held packet of a burst starts a **5 ms coalescing timer**, after which the agent
     takes checkpoint T1, streams it to all standbys and releases the batch once they acknowledge.
   - While the workload emits nothing, a relaxed **750 ms** background pre-dump runs. It is skipped
     entirely when no page is dirty and every standby already holds the latest checkpoint.
   - A standby whose pushes keep failing is evicted *through the router* before output is released
     without it. It is then not placed on the same host again for 30 s.
5. **Router lease and self-fencing.** A node releases output only while it holds a live router
   lease. The routers elect one leader by majority vote (Raft); only the leader grants leases, and
   only while a majority still follows it, so two routers can never both let a copy speak. A node cut off from the router stops emitting on its own, and a thawed zombie kills its
   stale copies the moment it hears it was replaced.
6. **Startup reconciliation.** A restarted router first asks every agent for its inventory and the
   gateway for its fences. It adopts the highest epoch seen anywhere, fences stale ACTIVEs, never
   re-adopts evicted standbys, and resolves interrupted pauses and resumes.

The data plane never depends on the router being up for running workloads; see the lease rules in
[Known limits](#known-limits) for what happens to output during a long router outage.

## Pause, resume, move

| Command | What happens |
|---|---|
| `pause` | New epoch and a network-lock at the gateway (nobody admitted). The ACTIVE's agent then runs `criu dump --tcp-established --network-lock skip --leave-stopped`, uploads the image to object storage with its SHA-256, and kills the process tree. Every standby is released, so the workload uses **0 CPU and 0 RAM anywhere**. |
| `resume [--on node]` | New epoch, and the gateway admits only the target. The target downloads the snapshot, verifies its SHA-256, creates the netns (locked), re-checks the fence, then runs `criu restore --tcp-established` and unlocks. Standbys are re-provisioned, and output is held until they acknowledge. Without `--on`, it resumes on the original host if healthy, otherwise on the scheduler's pick. |
| `move --to node` | Provisions a standby on the destination and pre-copies until it holds a checkpoint. Then the graceful handoff: lock, final dump, final delta, new epoch, restore on the destination, unlock. There is no state gap and the socket stays the same. Moving a paused workload resumes it on the destination. |

**Failure handling:**

- **A pause that never becomes durable** (upload fails, or the agent errors) is rolled back. The
  frozen ACTIVE is resumed in place under a fresh epoch. If the response was lost but the snapshot
  exists, the pause is completed.
- **A snapshot is consumed by resume.** Once a resume target has been admitted by the gateway and
  might have run, that snapshot is never used again, because replaying it would repeat side
  effects. If such a target dies before standbys exist, the workload cold-starts and reports
  `workload.state_lost`. This is deliberately conservative.
- **Router crash mid-pause:** the new router completes the pause if the snapshot is in object
  storage, and otherwise rolls back to RUNNING.
- **Router crash mid-resume:** if the gateway still holds the lock, nothing was admitted and the
  workload stays PAUSED. Otherwise the running target is adopted, or the snapshot counts as
  consumed.

## Linux data plane

```text
root ns     eth0 (underlay) · wg0 10.98.0.<i>/16 (mesh) · ngd-gw0 10.97.<i>.1 · SNAT for 10.99.0.0/16
ngd-gw-ns   ngd-up 10.97.<i>.2 · one veth per workload · nftables ngd_hold + ngd_fence · conntrackd (FTFW per peer)
ngd-wk-<id> eth0 = VIP 10.99.x.y/32, default via 169.254.99.1   (the unmodified process lives here)
```

Egress path inside `ngd-gw-ns`:

| hook / priority | table (owner) | rule |
|---|---|---|
| prerouting -150 | `ngd_hold` (agent) | stamp `meta mark = <epoch this replica was promoted at>` |
| forward 0 | `ngd_hold` (agent) | `queue num <q>` (no `bypass`: fail closed) — or, when network-locked, `counter drop` both directions |
| forward 10 | `ngd_fence` (gateway) | SET_EPOCH: admit only `allowed_node == self && mark == epoch`; stale / fenced / locked / unknown → `counter drop` |

The fence deliberately runs **after** the hold: a packet released from NFQUEUE is checked against the
fence that is current at release time, so a zombie releasing late is still dropped by its own gateway.
`packages/linux/native/ngd-nfq.c` is the NFQUEUE holder (libnetfilter_queue, line protocol over stdio):
`barrier()` = highest packet id seen while frozen, `release(b)` = one batch `NF_ACCEPT` up to `b`,
`dropAll` = batch `NF_DROP`; barriers are generation-qualified so a helper restart can never release
packets no checkpoint covers.

Output-commit latency with a 5 ms coalesce and a simulated 2 ms standby ack is **p50 ≈ 8.4 ms,
p99 ≈ 10–15 ms** (dev containers, arm64); node provisioning takes ~75 ms.

## Real cluster tests

`docker-compose.cluster.yml` runs everything privileged inside containers:

- **edge:** a stand-in for the provider network. It routes each VIP to the node that owns it and
  drops spoofed traffic using `(VIP, owner MAC)` pairs. Postgres 17 runs behind it.
- **control:** the router.
- **node-1..3:** each runs `ngd-node` (agent, gateway, data plane) and CRIU.

```sh
npm run test:e2e                        # fresh cluster, every e2e suite, leaves it running
NGD_E2E_FILES=packages/linux/e2e/connections.e2e.ts npm run test:e2e   # the chaos matrix only
NGD_E2E_FILES=packages/linux/e2e/connections.e2e.ts NGD_E2E_ONLY=sigkill,freeze npm run test:e2e
NGD_E2E_FILES=packages/linux/e2e/bench.e2e.ts npm run test:e2e        # output-commit cost
npm run test:linux                      # Linux data-plane exit criteria (privileged containers)
```

The same matrix runs on real Hetzner VMs with `bench/hetzner/e2e.ts`, and a from-scratch
installer test (install, deploy, move, power off a VM, check failover) with
`bench/hetzner/install-check.ts`. Both create their VMs and delete them afterwards.

The workload in the Postgres test is `packages/linux/itest/pg-writer.mjs`, an **unmodified** `pg`
client that inserts a numbered row every 20 ms over one connection. It is never told about ngd.

| Test | Result |
|---|---|
| `docker kill -s KILL` the active node (agent, gateway, conntrackd and workload all die at once) | 1 Postgres backend for the whole run, 0 duplicate rows, 0 missing rows, no reset in the Postgres log |
| pause, wait 60 s, then `resume {"on": "<other node>"}` | Same backend pid (same TCP socket), no RST, 0 duplicates, 0 gaps; no workload process on any node while paused |
| `docker pause` the active node, wait for failover, then thaw it | The thawed node writes nothing (fenced at its own gateway and by the edge), self-fences its process, 0 duplicates |

**Measured** on Apple Silicon, Docker Desktop, arm64:

| | |
|---|---|
| CRIU dump of a running Node.js process (`--leave-running`) | ≈34 ms |
| One checkpoint (dump, page diff, zstd, push to standby, ack) | ≈55–75 ms |
| Restore on the standby | 29–33 ms |
| SIGKILL to failover complete | ≈5 s (4 s heartbeat timeout + one watchdog tick) |
| Longest gap between INSERTs across a failover | 4.7–9.4 s |

The INSERT gap is longer than the failover itself because of Postgres's TCP retransmission
backoff: the reply to the in-flight query went to the dead node, and Postgres resends it on an
exponential timer. No packet is lost and no connection is reset.

## Timings (defaults)

| | default | notes |
|---|---|---|
| Egress-triggered checkpoint | first held packet + 5 ms | pre-dump → all standbys → release |
| Idle checkpoint | every 750 ms | skipped when no page is dirty and standbys are current |
| Heartbeat | 3 s (cluster: 1 s) | control plane only |
| Dead-node timeout | 10 s (cluster: 4 s) | dominates hard-crash failover time |
| Gray-failure window | 3 heartbeats | then graceful handoff; node quarantined for 5 min |
| Standby eviction | 2 s of failed pushes | via the router; that node is skipped for 30 s |
| Output-commit latency | coalesce window + one checkpoint round trip | the cost of the zero-duplicate guarantee |

## Known limits

Read these before you deploy. They are the honest edges of the design.

- **Routers need a majority.** Run 3 (or 5) routers. With 3, one can be lost at any time; if two
  are down, the last one refuses to act (it cannot tell a dead peer from a partition). Running
  workloads keep running, but failovers wait for a majority again, and after the lease (6 s by
  default) output is held until then (held, not dropped). Router membership is static: to replace
  a router host, reuse its id and address. A single router (no `--routers`) has no HA.
- **Strict holding costs one checkpoint round trip per request/response exchange.** Measured on
  the dev cluster (`bench.e2e.ts`): one message in flight runs at p50 0.07 ms / 16,500 msg/s
  directly, p50 59 ms / 16 msg/s at N=1 and p50 66 ms / 14 msg/s at N=2. With 64 1 KB messages in
  flight it is 178 MB/s directly vs 0.8 MB/s (N=1) and 0.65 MB/s (N=2). A sequential Postgres
  client does about 8 INSERTs/s. Bare TCP ACKs are held but do not trigger a checkpoint of their own.
- **Run ngd-node on the host, or give its container the host's `/run/netns`.** ngd's gateway and
  workload namespaces are named namespaces under `/run/netns`. On a host they outlive any crash
  of ngd itself, so the output hold stays fail-closed. In a container with a private `/run/netns`,
  killing the container dismantles those namespaces, and during that teardown a dead socket's RST
  can leak (see [docs/CHAOS-MATRIX.md](docs/CHAOS-MATRIX.md), section 4).
- **The cluster token authenticates, it does not encrypt.** Control calls and checkpoint deltas
  (which contain the workload's memory) travel as plain HTTP between nodes on their `--addr`
  network. Use a private network (Hetzner/OVH vSwitch, VPC) or a VPN for ports 7300/7400/7500.
- **arm64 has no soft-dirty tracking,** so there is no `criu --track-mem`. Every checkpoint is a
  full dump, diffed page by page in userspace before it is sent. On x86_64, soft-dirty counts let
  idle workloads skip checkpoints, but the driver still takes full dumps; measured on Hetzner,
  `--track-mem` incremental dumps would cut a 500 MB process from ~0.5 s / 506 MB to ~70 ms / 8 MB
  per checkpoint ([details](docs/HETZNER-X86.md#1-full-vs-incremental-checkpoints)).
- **Checkpoints only restore on compatible CPUs.** Never across architectures. Within one
  architecture, a process must not find an instruction missing after it moves (measured: AMD
  Genoa → Intel Skylake dies with SIGILL after a successful restore). By default (`cpu: "pool"`)
  ngd starts every workload with only the ISA features all nodes share (glibc tunables,
  `OPENSSL_ia32cap`, NumPy/OpenBLAS/JVM switches, set automatically), so any node can take it
  over. The price is the weakest node's instruction set: −64…−71% SHA-256 on AMD in a pool with
  Skylake (no SHA-NI), nothing for general code. `cpu: "native"` keeps full speed but only moves
  between nodes with every feature of its start node ([mixed-CPU pools](docs/CPU-POOL.md)).
  Runtimes with hand-written `CPUID` dispatch are not covered: test a `move` across your CPUs.
- **Disk state: only the working directory is replicated.** Every checkpoint carries a tar of
  `/var/lib/ngd/wk/<id>/cwd`, taken while the process tree is frozen, so files and memory come
  back from the same instant. Keep it small (MBs, not GBs); bulk data belongs in a database or
  object store. The root filesystem must be identical on every node. The workload's stdout/stderr
  go to `/dev/null`.
- **io_uring is disabled** for workloads via a seccomp filter in `ngd-exec`. Processes holding GPU,
  KVM, BPF, perf or userfaultfd fds are rejected by the preflight with `422 NOT_CHECKPOINTABLE`.
- **Firecracker driver** takes full snapshots plus a userspace page diff, and has only been tested
  against a fake Firecracker API (Hetzner Cloud VMs expose no `/dev/kvm`; it needs bare metal).
- **Paused snapshots** are stored by `FileObjectStore`, so resuming on another node needs a shared
  directory (NFS or a mounted bucket); there is no native S3 client yet. The HTTP body limit is 32 MB.
- **N=1:** there is no standby, so a hard crash means a cold restart and the state is lost
  (reported as `workload.state_lost`). Pause and resume do not lose state, even at N=1.
- **Output stalls rather than drops** when it cannot be released safely: an N≥2 workload that lost
  every standby holds until a replacement exists; losing a standby while the router is down holds
  until either returns. A node cannot tell "the router is down" from "I am cut off and being failed
  over", so it chooses safety. `NGD_ROUTER_LEASE=unprotected` trades that for availability at N=1.
- **Application crashes** fail over to the last committed checkpoint. Three exits within 10 minutes
  mean the bug replays from the checkpoint, so the workload goes `QUARANTINED` and
  `POST /workloads/:id/release` retries.
- **Tested on** Hetzner Cloud (Ubuntu 24.04, ccx13) and Docker; other providers' anti-spoofing and
  floating-IP behaviour should be checked before relying on them. No multi-week soak yet: roll out
  to non-critical workloads first. Multi-provider BGP anycast (v1.1) is planned, not built.

## FAQ

**Is this like CRIU?** It uses CRIU (with a TCP-repair fix) for the checkpoint itself. CRIU gives
you a dump and a restore; ngd adds everything that makes it a safe *failover*: continuous
incremental replication, output commit, epoch fencing at the egress gateway, floating IPs,
WireGuard mesh, self-fencing zombies, pause/resume/move and a control plane.

**Is this like VMware FT, Remus or COLO?** Same family of ideas (checkpoint-based fault tolerance
with output commit), applied to a single Linux process tree instead of a whole VM, with no
hypervisor and no lockstep.

**Do I need Kubernetes?** No. Three Linux hosts and a floating IP are enough. It is complementary
to Kubernetes for the stateful pods you cannot afford to restart.

**Which languages?** Any. ngd never looks inside the process: Node.js, Python, Go, Java, Rust,
C/C++ and shell scripts all checkpoint the same way.

**What does a failover cost?** About 5–10 s of stalled output (heartbeat timeout + restore), then
the same connections continue. Clients see a pause, not an error.

## Project layout

```text
packages/
  shared/         types, replica state machine, driver interfaces, RPC contracts, auth, clock, events
  router/         control plane: heartbeats, gray-failure detection, fencing epochs, placement, pause/resume/move, reconciliation (SQLite)
  gateway/        fencing authority + egress filter, incl. the network-lock used by pause
  agent/          host daemon: replica lifecycle, activity-gated checkpoints, strict output holding, self-fence
  linux/          Linux drivers: netns/veth/VIP, nftables, NFQUEUE holder (native/ngd-nfq.c), WireGuard + conntrackd,
                  provisioning, CriuCheckpointDriver (+ native/ngd-exec.c, preflight, image-delta),
                  FirecrackerCheckpointDriver, ngd-node / edge binaries; itest/ and e2e/ = privileged tests
  cli-simulator/  in-process cluster (SimCluster), `nevergodown demo` TUI + web dashboard
test/             scenario, pause/resume/move, HTTP integration and randomized chaos tests
bench/hetzner/    real-VM chaos matrix and installer check (creates and deletes its own VMs)
docs/             chaos matrix, Hetzner x86 results, mixed-CPU pools, raw data
```

## Contributing

Issues, benchmarks on other providers and bug reports with a failing chaos seed are very welcome.
See [CONTRIBUTING.md](CONTRIBUTING.md).

## License

`ngd` is free software under the [GNU Affero General Public License v3.0](LICENSE): you can use,
modify and self-host it, and if you offer a modified version as a network service you must
publish your changes.

**Commercial license.** If AGPL terms do not work for your company (embedding ngd in a proprietary
product, or offering it as a hosted service without publishing changes), a commercial license and
paid support are available. Open an issue titled "Commercial license" or contact
[@be-thomas](https://github.com/be-thomas) on GitHub.

<sub>Keywords: high availability, fault tolerance, zero downtime, transparent failover, live
migration, process migration, checkpoint/restore, CRIU, TCP connection migration, TCP repair,
hot standby, output commit, fencing, split brain, STONITH, floating IP, WireGuard, nftables,
NFQUEUE, Firecracker, Linux, self-hosted, stateful workloads, disaster recovery.</sub>
