# Chaos matrix

This page lists the faults ngd is tested against, crossed with the kinds of connections a workload holds. Each entry says what is expected and which test proves it.

**What "survives" means everywhere below.** The connection stays the **original TCP socket**: the client has no reconnect logic and exits on any error. The peer sees **zero duplicate and zero lost** messages, and **no RST** reaches it. The stall a user sees is reported as "longest stall", measured per connection.

Three test layers:

| Layer | Where it runs | What it proves | Command |
|---|---|---|---|
| **Real cluster (e2e)** | 3 privileged node containers + router + provider fabric + Postgres (`docker-compose.cluster.yml`) | Real CRIU, nftables, NFQUEUE, conntrackd, WireGuard, real TCP | `npm run test:e2e` |
| **Simulator** | One process, fake clock, mock CRIU/netns, partitionable network | The control plane's safety under faults that are slow, rare or non-deterministic on real hardware; 300 randomized chaos seeds | `npm test` (`NGD_CHAOS_SEEDS=300`) |
| **Unit** | macOS/Linux, no privileges | The rules each guarantee relies on: nft rules, routes, fan-out, drivers | `npm test` |

## 1. Connection types (the rows)

| Lane | Path | Both ends managed by ngd? | Real-cluster probe |
|---|---|---|---|
| **out-tcp** | workload → internet TCP peer | client only | `lane.mjs` → edge counting server |
| **out-pg** | workload → internet Postgres (unmodified `pg` driver, INSERT loop) | client only | `pg-writer.mjs`, checked in SQL: one backend pid, no duplicate or missing `seq` |
| **in-tcp** | internet client → server workload on its VIP | server only | edge-side `lane.mjs` → `srv-a` |
| **loop** | two processes in one workload over `127.0.0.1` | both (same process tree) | `lane.mjs --spawn-server` |
| **int-same** | workload → workload, both ACTIVE on the same node | both | `lane.mjs` → `srv-a` VIP |
| **int-cross** | workload → workload on another node, through the provider | both | `lane.mjs` on V → `srv-b` VIP on O |
| **int-rev** | healthy workload → workload on the **faulted** node | both (server side faulted) | `lane.mjs` on O → `srv-a` VIP on V |
| **disk** | workload → internet TCP peer, fsyncing every message to a file in its working directory **before** sending it | client only | `lane.mjs --disk journal`: exits if the file and its in-memory counter ever disagree; after each cell the journal on the ACTIVE node must be gap-free and reach the edge's last `seq` |
| **idle** | connection with no traffic for 60s while paused | client | Phase 3 exit test 2 (`phase3.e2e.ts`) |

Every lane is open at the same time. Before each fault, live `move`s put every faulted-side ACTIVE on the victim node **V**. `srv-b` and `int-rev` go on **O**. The third node **T** holds standbys only. The fault then hits server, client, both ends, or one end of every connection type at once.

## 2. The matrix (faults × connection types)

Legend:
- ✅ = survives (original socket, exactly-once, no RST). The source is given beside it.
- ⚠️ = survives with a documented cost.
- ❌ = state is lost, by design. The workload cold-starts, and that is reported.
- — = not applicable.
- Sources: **E** = real-cluster e2e, **S** = simulator, **U** = unit tests.

### Node faults

| # | Fault | out-tcp | out-pg | in-tcp | loop | int-same | int-cross | int-rev | Key assertions |
|---|---|---|---|---|---|---|---|---|---|
| N1 | SIGKILL of the ACTIVE node (power loss) | ✅ E S | ✅ E S | ✅ E | ✅ E | ✅ E | ✅ E | ✅ E | fence before promote; one Postgres backend; edge counters `connections=1 dupes=0 gaps=0 resets=0` |
| N2 | SIGKILL of a standby-only node | ✅ E S | ✅ E | ✅ E | ✅ E | ✅ E | ✅ E | ✅ E | no failover; re-replicates to N |
| N3 | Graceful shutdown (SIGTERM → drain + handoff) | ✅ E S | ✅ E S | ✅ E | ✅ E | ✅ E | ✅ E | ✅ E | zero state gap handoff |
| N4 | Frozen node (gray failure) failed over, then thawed as a zombie | ✅ E S | ✅ E | ✅ E | ✅ E | ✅ E | ✅ E | ✅ E | thawed copies self-fence; the provider's anti-spoofing drops their packets |
| N5 | Node cut off from the **router only** | ✅ E S | ✅ E | ✅ E | ✅ E | ✅ E | ✅ E | ✅ E | zombie egress is blocked; zombie self-fences after the heal |
| N6 | Node **fully isolated** (all underlay dropped), then healed | ✅ E | ✅ E | ✅ E | ✅ E | ✅ E | ✅ E | ✅ E | as N5, including mesh and conntrackd |
| N7 | Lossy, slow underlay (netem 40±10ms, 3% loss) | ⚠️ E | ⚠️ E | ⚠️ E | ✅ E | ✅ E | ⚠️ E | ⚠️ E | no failover needed; TCP retransmits; throughput drops while it lasts |
| N8 | Slow node (latency × 150), proactive handoff | ✅ S | ✅ S | — | — | — | — | — | handoff before the node dies |
| N9 | N=3: ACTIVE **and** one standby killed at once | ⚠️ E S | — | — | — | — | — | — | survives on the last replica, but output is **held** until a replacement standby exists (strict holding: nothing leaves that only one copy has). The test restarts a node; the stall is the restart time. |
| N10 | N=2: ACTIVE **and** its only standby killed at once | ❌ S | ❌ | ❌ | ❌ | ❌ | ❌ | ❌ | cold start, `workload.state_lost` reported, new connection |
| N12 | **N=1**, node cut off from the router only (still reaches the internet) | ✅ S | | | | | | | the cut-off copy releases nothing after its router lease expires (before the router cold-starts a second copy); held output is dropped when it self-fences. Gateway-independent: asserted on the agent's released packets |
| N13 | **Minority partition**, N=2: the ACTIVE and its only standby are cut off from the router together (they still reach each other) | ✅ S | | | | | | | the standby keeps acking, yet the old ACTIVE releases nothing after its lease; the router's side cold-starts (reported); the old copy self-fences on heal |
| N14 | Corrupt standby image (bit rot at rest, or a page diff applied to a base that silently differs) | ✅ U | | | | | | | per-file SHA-256 in every delta: a mismatch refuses the diff (`BASE_MISMATCH` → full resync), the image stays unrestorable; `restore` re-verifies first (`IMAGE_CORRUPT`) |
| N11 | Restarted node with stale `/run/netns` entries | ✅ E U | | | | | | | stale namespaces dropped and recreated |

### Process faults

| # | Fault | out-tcp | out-pg | in-tcp | loop | int-same | int-cross | int-rev | Key assertions |
|---|---|---|---|---|---|---|---|---|---|
| P1 | **Application crash** (every workload process SIGKILLed; the host stays up) | ✅ E S | ✅ E | ✅ E | ✅ E | ✅ E | ✅ E | ✅ E | `workload.process_exited`; self-fence; the standby resumes from the last **committed** checkpoint, so output after it never left |
| P2 | Application crash with N=1 | ❌ S | | | | | | | cold restart, reported as state loss |
| P3 | Application crash in randomized chaos | ✅ S (300 seeds) | | | | | | | invariants hold |
| P4 | **Crash loop**: the app crashes again after every restore | ✅ S | | | | | | | after 3 exits in 10 min (`crashLoopMax`, `crashLoopWindowMs`) the workload goes `QUARANTINED`: nothing runs, the gateway stays locked, standbys keep the pre-crash checkpoint, survives a router restart; `POST /workloads/:id/release` resumes it with 0 dupes / 0 gaps on the original connection. Exits spread wider than the window never quarantine. |

### Control-plane faults

| # | Fault | out-tcp | out-pg | in-tcp | loop | int-same | int-cross | int-rev | Key assertions |
|---|---|---|---|---|---|---|---|---|---|
| C1 | Router restart (shorter than the router lease) | ✅ E S | ✅ E | ✅ E | ✅ E | ✅ E | ✅ E | ✅ E | no spurious failover; reconcile first |
| C2 | Router down **and** the ACTIVE node killed; router returns | ✅ E | ✅ E | ✅ E | ✅ E | ✅ E | ✅ E | ✅ E | output is held (no unsafe release) until the new router fails over |
| C1b | Router down for 30s (longer than the 6s lease) | ⚠️ S | | | | | | | output **held** after the lease (no node can know it is not being failed over), then released on the same connection: 0 dupes, 0 gaps, no epoch bump. With `routerLease: 'unprotected'` output keeps flowing (separate test) |
| C3 | Router crashes mid-failover (after fence, before PROMOTE) | ✅ S | | | | | | | exactly one ACTIVE after reconcile |
| C4 | Router restarts while a stale ACTIVE exists | ✅ S | | | | | | | reconciliation fences it |
| C5 | Router cannot reach a gateway | ✅ S | | | | | | | no promotion (fail safe) until healed |
| C6 | Gateway of a dead node hangs (connect timeout) | ✅ U | | | | | | | fence/audit do not stall on it |
| C7 | Router crash at each step of pause/resume (4 points) | ✅ S | | | | | | | rolls back or completes; never two holders |
| C8 | **SIGKILL of the leader router** (3 routers) | ✅ E U | ✅ E | ✅ E | ✅ E | ✅ E | ✅ E | ✅ E | a follower is elected and serves the replicated state; no spurious failover, no epoch bump (`router-leader-kill`, `test/router-ha.test.ts`) |
| C9 | **Leader router and the ACTIVE node killed at the same moment** | ✅ E | ✅ E | ✅ E | ✅ E | ✅ E | ✅ E | ✅ E | the new leader fails the workload over, fenced, with state kept (`router-leader-and-active-kill`; Hetzner: `install-check.ts` powers off the VM hosting both) |
| C10 | **Router minority** (2 of 3 routers down) | ✅ U | | | | | | | the survivor never leads, refuses API calls (503), grants no leases; workloads keep running; a leader returns with the same state when a majority is back |
| C11 | Raft core: lossy network, crashes, partitions, Figure 8 | ✅ U (40 seeds) | | | | | | | at most one leader per term; committed entries never lost or reordered; only current-term entries committed by counting (`packages/router/test/raft.test.ts`; each test fails with its bug injected) |

### Operator actions under load

| # | Action | out-tcp | out-pg | in-tcp | loop | int-same | int-cross | int-rev | Key assertions |
|---|---|---|---|---|---|---|---|---|---|
| O1 | Live `move` (every lane, servers and clients together) | ✅ E S | ✅ E S | ✅ E | ✅ E | ✅ E | ✅ E | ✅ E | also runs before every fault (alignment) |
| O2 | `pause` everything 10s → `resume --on` another node | ✅ E S | ✅ E S | ✅ E | ✅ E | ✅ E | ✅ E | ✅ E | 0 processes while paused; network-lock, so no RST |
| O3 | `pause` 60s → `resume --on` another node | — | ✅ E | — | — | — | — | — | Phase 3 exit test 2: same Postgres backend |
| O4 | `pause`, the node dies while paused, `resume` anywhere | ✅ E | ✅ E | ✅ E | ✅ E | ✅ E | ✅ E | ✅ E | the snapshot is durable; the dead node is irrelevant |
| O5 | Pause upload fails / snapshot corrupt | ✅ S | | | | | | | rolled back / SHA-256 rejects, stays PAUSED |
| O6 | Redundancy slider changed during chaos | ✅ S | | | | | | | heals to the new N |
| O7 | Random pause/resume/move racing node, router and network faults | ✅ S (300 seeds) | | | | | | | no split brain, converges |

Empty cells in the rows sourced only from the simulator (S) mean that combination is untested on the real cluster. The simulator models one outbound write stream per workload.

## 3. Results (real cluster)

_Filled in by the latest `connections.e2e.ts` run._

### Cost of strict holding (`bench.e2e.ts`)

The same TCP client and counting peer, run directly on a node (no ngd) and as an ngd workload. 15s measured after a 20-message warm-up, dev cluster (Docker Desktop, arm64: every checkpoint is a full dump, ≈60ms).

| Setup | Sequential: msg/s | RTT p50 | p99 | max | Pipelined (64 × 1KB): msg/s | RTT p50 | p99 | throughput |
|---|---|---|---|---|---|---|---|---|
| direct (no ngd) | 16,524 | 0.07ms | 0.12ms | 4ms | 178,411 | 0.29ms | 1.15ms | 174MB/s |
| ngd N=1 | 16 | 59ms | 88ms | 92ms | 835 | 77ms | 149ms | 0.81MB/s |
| ngd N=2 | 14 | 66ms | 130ms | 143ms | 653 | 94ms | 246ms | 0.64MB/s |

Every message waits for the checkpoint that produced it (N=1), and for the standby's ack of it (N=2). The standby adds about 7ms at the median. Throughput is one window per checkpoint. This is the price of "no output that a failover could contradict": ngd fits services whose sessions are worth more than their latency.

## 4. What these tests found (and fixed)

| Found by | Problem | Fix |
|---|---|---|
| int-cross design | **Workload → workload across nodes never worked.** The root namespace routed the whole VIP range back into the local gateway namespace, and the fence there dropped traffic for VIPs that are ACTIVE elsewhere. A node holding only a **standby** also attracted the VIP and dropped it in the standby's locked veth. | The gateway namespace routes a VIP to its veth only while this node is the admitted ACTIVE (added on unlock, withdrawn by the gateway when a fence admits another node). Fence and hold rules judge only the local side of a packet (`iifname/oifname != ngd-up`), and uplink hairpins are dropped. The root namespace policy-routes VIP-bound traffic from `ngd-gw0` to the provider (`NGD_VIP_NEXTHOP`, `--vip-nexthop`). Floating-IP DNAT no longer catches the node's own outbound traffic. |
| external review (Fable) | **N=1 split brain on a router-only partition.** A DEAD node's gateway is skipped by the fence fan-out and N=1 needs no ack, so the cut-off copy kept emitting while the router cold-started another; only provider anti-spoofing separated them. | Router lease: the router states `leaseMs` (0.6 × DEAD timeout) in each heartbeat response; an agent releases N=1 output only within that lease, renewed after the heartbeat's assignments are applied. Test N12 fails without it. |
| external review (Fable), follow-up | **Same hole for N≥2 in a minority partition**: a standby cut off with its ACTIVE keeps acking. | The lease applies to every ACTIVE by default (`routerLease: 'all'`). Test N13 fails with `'unprotected'`. Cost documented as C1b. |
| external review (Fable) | **Replicated checkpoints were not integrity-checked** (only pause snapshots had SHA-256). | Per-file SHA-256 in every delta, verified on apply and before restore (N14). |
| external review (Fable) | **Doc error**: "a router outage alone does not stall output" was false (standby eviction needs the router). | Wording fixed; with the lease it is now explicitly a stall (C1b). |
| matrix run | **Pause failed on a TCP-repair race**: a packet that passed the filter before the network-lock landed in a socket queue while CRIU read it (`recv failed (1250, want 800)`). Rolled back safely, but the pause failed. | The final pause dump retries (up to 3 attempts, 100/200ms apart) before rolling back; the tree stays locked between attempts. |
| crash-loop review | **A deterministic crash failed over forever**: every restore resumed the state just before the crash. | Agents report each exit (`exits` in the heartbeat). The router counts them per workload; at the budget it sets `QUARANTINED`, fences the holder and promotes nothing. Operator `release` retries. |
| disk lane design | **CRIU did not replicate files.** A standby restored memory that referred to file contents the new node never had. | Each checkpoint now carries the working directory: a CRIU `post-dump` action script tars it while the tree is still frozen, so memory and disk come from the same instant. The tar is page-diffed like the memory images. On restore the directory is replaced first, so files written by a fenced node after its last committed checkpoint are discarded. First cluster run caught that the hook sat in `/dev/shm` (mounted `noexec`): every dump failed safe (output held); the hook now lives beside the working directory. |
| n3-double-fault | The test expected output to flow with **one** surviving copy. Strict holding (correctly) held it until a standby existed again. | Test restarts a node; N9 now documents the stall. |
| app-crash design | **A crashed application went unnoticed.** Checkpoints failed forever, output stayed held, and the router still showed it ACTIVE. | `CheckpointDriver.exited()` (CRIU: the pid is gone or a zombie; Firecracker: the VMM exited). The agent self-fences, the router sees `replica_missing` and promotes a standby. Event `workload.process_exited`. |
| matrix run (partition-router, disk lane) | **State lost after a router-only partition.** The cut-off ACTIVE still reached its standby and a checkpoint was mid-write there when the router promoted it, so CRIU restored memory and `cwd` files from different checkpoints (`journal has bad size 14438 (expect 14448)`) and refused. The agent then stayed `PROMOTING`, and the router fell through to a freshly provisioned standby with **no** checkpoint: a cold start, state lost. | Three fixes: a promotion waits for any in-flight checkpoint write; a failed restore returns the agent to `PASSIVE_STANDBY` (image kept) so it can be retried; the router never cold-starts on an empty standby while a live standby holding the checkpoint failed only transiently (up to 3 attempts; a corrupt image still falls through at once). Simulator tests `torn restore` and `never replaced by a cold start` fail without each fix. |
| matrix runs (Docker and Hetzner) | **CRIU restored a partially acknowledged send queue wrongly** (soccr): when the peer had acked only part of the first queued segment, the restored socket re-sent bytes with the wrong sequence numbers and the peer reset or stalled the connection. | Patched CRIU (`packages/linux/native/build-criu.sh`, `criu-soccr-acked-sndq-head.patch`; used by the node image and `scripts/install.sh`): keep the unacknowledged tail of the queue head. The agent checks for the fix at start-up (`soccrFix` in `agent.capabilities`) and refuses a stock CRIU unless `NGD_ALLOW_STOCK_CRIU=1`. |
| matrix run (pause) | **A failed pause dump left the workload half-paused**: the process was gone from the agent's view but still running, and later scenarios cascaded. | A pause whose final dump fails keeps the process running and re-keys it in place at the old epoch; the router rolls the pause back. |
| harness | A scenario that failed mid-pause left its lanes paused, failing every later scenario too. | The harness resumes paused lanes after any failed scenario. |
| Hetzner run (standby-node-kill) | **The last standby was evicted for being slow.** Under load, a healthy but busy standby missed the 2s ack deadline; evicting it could not release anything sooner (strict holding then waits for a whole new standby), so output was held 17s and a client connect timed out. | The last standby is evicted only after `lastStandbyEvictMs` (30s) of silence; a dead node is still removed by the router at once. Two simulator tests (kept while slow, replaced when silent). |
| matrix run logs (Docker 27s, Hetzner 12s failovers) | **Failover slowed down with every workload a dead node held.** One watchdog pass re-sent missing fences one workload at a time and placed new standbys on the node that had just died, and each call waited out an RPC timeout; heartbeats were checked only at the start of a pass. A double fault took 27s to fail over instead of ~4s. | Heartbeats are re-checked before each workload; nodes that have missed heartbeats get no new standbys; a node where provisioning failed is not retried for that workload for a while; fence re-asserts run after failover, in parallel. Simulator test `dies silently` (26s before, within the heartbeat timeout after). |
| matrix run (partition-router setup) | **A healthy workload was failed over right after a live move.** The new node's heartbeat, built while it was still finishing the promotion, arrived just after the router had marked it ACTIVE; it said `PROMOTING`, which the router read as "ACTIVE missing" and failed over (safe, but a needless outage). | A report of `PROMOTING` at the replica's current epoch counts as present. Simulator test `heartbeat built mid-promotion` fails without the fix. |
| matrix runs (standby-node-kill, app-crash; Docker and Hetzner) | **Output held 10–13 s because a standby took 3–8 s to apply one checkpoint.** Node's async zstd/gzip calls work in 16 KiB output chunks and each chunk waits for a main-loop turn; on a busy agent a 30 MB image needed about 2,000 turns. The primary's 3 s push then timed out and output stayed held until the standby caught up. | One 8 MiB chunk per call: decompressing the same image under a busy loop went from **28.8 s to 80 ms** (compress 285 ms → 30 ms). `sync_stats` now logs apply times and the worst main-loop lag, and a failed push logs `sync.push_failed` with the reason. |
| matrix runs (router-down-node-kill, Docker r8 and Hetzner hz5) | **A connection was reset by a node that had just been killed.** The client got a bare RST (no ACK, seq = its own last ACK) from the dead ACTIVE's gateway 200 ms after the kill, so the lane exited and the scenario timed out (198 s). Cause: the harness's "power loss" was `docker kill`. The node's named namespaces live in the container's `/run/netns`, so the kernel dismantles them after the kill, and during that teardown a namespace whose nftables hold had already gone forwarded the stateless RST its dead socket produced. Reproduced in isolation: 5 of 8 `docker kill`s leaked a RST through a fail-closed NFQUEUE hold; killing every process while the namespaces stay up (a host install, `scripts/install.sh`) leaked 0 of 8. | Harness: `powerOff()` downs every link of the node first (a powered-off host sends nothing), then kills it: 0 of 10 leaked. Running ngd-node in a container needs the host's `/run/netns` (README, Known limits). |
| `bench/hetzner/install-check.ts` (two fresh Ubuntu 24.04 VMs, `scripts/install.sh` as documented) | **A multi-host install never formed a cluster.** Nodes exchanged WireGuard public keys only through a shared directory, which existed in the Docker cluster (a volume) and nowhere else: every node waited for its peers' keys, then failed. | Nodes publish their key to the router and read their peers' keys from it (persisted in the router DB, cached on disk; a reinstalled peer's new key is applied within 10 s). A node that already knows every peer key starts even if the router is down or older. The check then passed: install, cluster formation, live `move` with state kept, and a hard `poweroff` of the VM running the workload failed over in 6–10 s with state kept. |
| review before release | **The control APIs had no authentication.** Anyone who reached the router could `POST /workloads` and run a command as root on every node. | Cluster token (`NGD_CLUSTER_TOKEN`, installer `--cluster-token`, required): router, agent and gateway APIs and the event stream reject calls without it (constant-time check; `/healthz` open). Unit test `cluster token`. |
| router HA (Docker matrix `align`, Hetzner `install-check.ts` with 3 routers) | **A fresh ACTIVE was failed over again by a late heartbeat.** With several routers a heartbeat can be forwarded by a follower or retried on the next router after a timeout, so a report built before a PROMOTE (still `PASSIVE_STANDBY` or `PROMOTING` at the old epoch) arrived after it. The router read it as "ACTIVE missing" and failed the workload over a second time (fenced, state kept, but a needless outage). | A report below the epoch the router saw the replica promoted at is ignored for that check (after a successful promotion an agent never reports an older epoch). Simulator test `a heartbeat built before the promotion` fails without the fix. |
| matrix run (Docker r14, freeze; caught by its "zombie killed its own copies" check) | **Four stale workload copies kept running on a node after it had self-fenced them.** They came from an earlier isolate/heal on that node: after the heal, several queued heartbeats were answered at once and the same replicas were self-fenced up to four times concurrently. The copies were fenced (gateway + lease), so nothing leaked, but they ran untracked until the node restarted. | Self-fence runs once per replica (concurrent callers share it); lock, kill and namespace teardown each run even if an earlier step fails (a lock error used to skip the kill after the replica was already forgotten); and the CRIU kill also SIGKILLs every process left in the workload's network namespace, not only the tracked PID (`criu.kill_untracked`: info for the tracked process's own children, warn for a process in a namespace nothing tracks). Tests `self-fence: concurrent fences run once…` and `CRIU kill: also sweeps…`. |
| matrix run (Docker r15/r16, after the fix above) | **A standby failed to resume with `nsenter: cannot open /run/netns/ngd-wk-…`.** Namespace teardown is keyed by workload id. When the slower (sweeping) kill of an old fenced copy was still running and a new copy of the same workload was placed on that node, the old copy's teardown deleted the new copy's namespace. | Before creating a workload's namespace, the agent waits for every teardown of that workload still in flight on the node. Unit test `a slow self-fence of an old copy never destroys the namespace of a newer copy…`, which fails without the barrier. |
| Hetzner x86 run ([results](HETZNER-X86.md)) | **A checkpoint from AMD EPYC restored on Intel Xeon died with SIGILL** (OpenSSL's SHA-NI path) right after `criu restore` succeeded; CRIU's CPU check did not catch it. Placement only compared the architecture. | Nodes report their ISA feature set; a workload is bound to the features of the node it started on and only goes to nodes with all of them (`test/platform.test.ts` with the two CPUs' real flags, `mixed Intel/AMD x86 pool` in `test/failover.test.ts`). |

## 5. Not covered yet

| Fault | Why it matters | Status |
|---|---|---|
| N=3 double fault late in a full run | Failed in earlier full runs: the restored N=3 workload's peers got `ECONNRESET` and the crash budget quarantined it. The scenario kills two nodes with `docker kill`, the same signature as the namespace-teardown RST in section 4. | **Likely fixed by `powerOff()`; watched in every run.** Passed in Docker runs 6–8 and Hetzner hz7 runs 1–3. |
| Cross-vendor microVM snapshots | Firecracker CPU templates should make Intel ↔ AMD restores safe without app-level masks | Not tested: Hetzner Cloud has no `/dev/kvm`; needs bare metal |
| Provider anti-spoofing on real clouds | The second layer against zombie egress (after the router lease). Tested only on the dev fabric. Matters most with `routerLease: 'unprotected'`. | Not tested on a real provider |
| Disk state beyond the working directory | Only `cwd` is shipped, and the whole tar is rebuilt per checkpoint (page-diffed on the wire, but read each time). Large or fast-changing directories raise checkpoint time and therefore output latency. Files outside `cwd` are not replicated. | Documented limit. Firecracker keeps writes inside guest memory instead. A block-level journal (or an eBPF write tracker) is future work. |
| Local disk divergence after a crash | Files written after the last committed checkpoint on a fenced node | Handled: restore replaces `cwd` from the checkpoint (unit test `CRIU disk state`). |
| UDP / QUIC flows | conntrack replicates them, but no lane exercises them | Not tested |
| Snapshot storage full / `/dev/shm` full | A checkpoint fails, so output stays held | Not tested (degrades to a stall, never to unsafe release) |
| Provider floating-IP API outage during failover | Failover can't move the address | Fails safe: promotion waits. Only the dev fabric is tested. |
| conntrackd crash on the target | Adopted flows would rely on `tcp_be_liberal` alone | Not tested |
| Clock skew between nodes | Epochs are not time-based; heartbeats use the router's clock | Believed safe, not tested |
| IPv6 VIPs, MTU black holes | | Not implemented / not tested |
| Firecracker on real KVM | Only tested against a fake API (Docker Desktop has no `/dev/kvm`) | Needs a KVM host |
