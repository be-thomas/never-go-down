import { DatabaseSync } from 'node:sqlite';
import type { ClusterNode, FencingEpoch, ReplicaRecord, WorkloadRecord } from '@ngd/shared';

/** What the router needs from its durable state (local SQLite, or replicated through Raft). */
export interface RouterStateStore {
  saveNode(n: ClusterNode): void;
  saveWorkload(w: WorkloadRecord): void;
  deleteWorkload(id: string): void;
  saveReplica(r: ReplicaRecord): void;
  deleteReplica(workloadId: string, nodeId: string): void;
  appendEpoch(e: FencingEpoch): void;
  getMeta(k: string): string | null;
  setMeta(k: string, v: string): void;
  loadNodes(): ClusterNode[];
  loadWorkloads(): WorkloadRecord[];
  loadReplicas(): ReplicaRecord[];
  epochHistory(workloadId: string): FencingEpoch[];
}

/** Every row of the router state, for Raft snapshots. */
export interface RouterStateDump {
  nodes: ClusterNode[];
  workloads: WorkloadRecord[];
  replicas: ReplicaRecord[];
  epochs: FencingEpoch[];
  meta: Array<[string, string]>;
}

/**
 * Durable router state (SQLite, synchronous write-through). Writes complete
 * before the call returns, so an epoch is on disk before the gateway is asked
 * to fence it.
 */
export class RouterStore implements RouterStateStore {
  readonly db: DatabaseSync;

  constructor(path = ':memory:') {
    this.db = new DatabaseSync(path);
    this.db.exec(`
      PRAGMA journal_mode = WAL;
      PRAGMA synchronous = FULL;
      CREATE TABLE IF NOT EXISTS nodes (id TEXT PRIMARY KEY, json TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS workloads (id TEXT PRIMARY KEY, json TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS replicas (workload_id TEXT NOT NULL, node_id TEXT NOT NULL, json TEXT NOT NULL, PRIMARY KEY (workload_id, node_id));
      CREATE TABLE IF NOT EXISTS epochs (workload_id TEXT NOT NULL, epoch INTEGER NOT NULL, json TEXT NOT NULL, PRIMARY KEY (workload_id, epoch));
      CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v TEXT NOT NULL);
    `);
  }

  saveNode(n: ClusterNode) {
    this.db.prepare('INSERT OR REPLACE INTO nodes (id, json) VALUES (?, ?)').run(n.id, JSON.stringify(n));
  }
  saveWorkload(w: WorkloadRecord) {
    this.db.prepare('INSERT OR REPLACE INTO workloads (id, json) VALUES (?, ?)').run(w.spec.id, JSON.stringify(w));
  }
  deleteWorkload(id: string) {
    this.db.prepare('DELETE FROM workloads WHERE id = ?').run(id);
    this.db.prepare('DELETE FROM replicas WHERE workload_id = ?').run(id);
  }
  saveReplica(r: ReplicaRecord) {
    this.db.prepare('INSERT OR REPLACE INTO replicas (workload_id, node_id, json) VALUES (?, ?, ?)').run(r.workloadId, r.nodeId, JSON.stringify(r));
  }
  deleteReplica(workloadId: string, nodeId: string) {
    this.db.prepare('DELETE FROM replicas WHERE workload_id = ? AND node_id = ?').run(workloadId, nodeId);
  }
  appendEpoch(e: FencingEpoch) {
    this.db.prepare('INSERT OR REPLACE INTO epochs (workload_id, epoch, json) VALUES (?, ?, ?)').run(e.workloadId, e.epoch, JSON.stringify(e));
  }
  getMeta(k: string): string | null {
    const row = this.db.prepare('SELECT v FROM meta WHERE k = ?').get(k) as { v: string } | undefined;
    return row?.v ?? null;
  }
  setMeta(k: string, v: string) {
    this.db.prepare('INSERT OR REPLACE INTO meta (k, v) VALUES (?, ?)').run(k, v);
  }

  private all<T>(sql: string): T[] {
    return (this.db.prepare(sql).all() as Array<{ json: string }>).map((r) => JSON.parse(r.json) as T);
  }
  loadNodes() {
    return this.all<ClusterNode>('SELECT json FROM nodes');
  }
  loadWorkloads() {
    return this.all<WorkloadRecord>('SELECT json FROM workloads');
  }
  loadReplicas() {
    return this.all<ReplicaRecord>('SELECT json FROM replicas');
  }
  epochHistory(workloadId: string): FencingEpoch[] {
    return (this.db.prepare('SELECT json FROM epochs WHERE workload_id = ? ORDER BY epoch').all(workloadId) as Array<{ json: string }>).map((r) => JSON.parse(r.json));
  }

  /** Any meta key starting with `prefix`? */
  hasMeta(prefix: string): boolean {
    return !!this.db.prepare('SELECT 1 FROM meta WHERE substr(k, 1, ?) = ? LIMIT 1').get(prefix.length, prefix);
  }

  /** Any router state (nodes, workloads, replicas, epochs, or meta outside the `raft.` keys)? */
  hasState(): boolean {
    for (const t of ['nodes', 'workloads', 'replicas', 'epochs']) if (this.db.prepare(`SELECT 1 FROM ${t} LIMIT 1`).get()) return true;
    return !!this.db.prepare("SELECT 1 FROM meta WHERE substr(k, 1, 5) != 'raft.' LIMIT 1").get();
  }

  /** Run `fn` atomically (nested calls join the outer transaction). */
  transaction<T>(fn: () => T): T {
    if (this.db.isTransaction) return fn();
    this.db.exec('BEGIN IMMEDIATE');
    try {
      const out = fn();
      this.db.exec('COMMIT');
      return out;
    } catch (err) {
      this.db.exec('ROLLBACK');
      throw err;
    }
  }

  /** Every row, excluding meta keys starting with `skipMetaPrefix`. */
  dump(skipMetaPrefix = 'raft.'): RouterStateDump {
    return {
      nodes: this.loadNodes(),
      workloads: this.loadWorkloads(),
      replicas: this.loadReplicas(),
      epochs: this.all<FencingEpoch>('SELECT json FROM epochs ORDER BY workload_id, epoch'),
      meta: (this.db.prepare('SELECT k, v FROM meta').all() as Array<{ k: string; v: string }>).filter((r) => !r.k.startsWith(skipMetaPrefix)).map((r) => [r.k, r.v]),
    };
  }

  /** Replace every row with `d` (meta keys starting with `keepMetaPrefix` are kept). */
  replaceAll(d: RouterStateDump, keepMetaPrefix = 'raft.') {
    this.transaction(() => {
      for (const t of ['nodes', 'workloads', 'replicas', 'epochs']) this.db.exec(`DELETE FROM ${t}`);
      this.db.prepare('DELETE FROM meta WHERE substr(k, 1, ?) != ?').run(keepMetaPrefix.length, keepMetaPrefix);
      for (const n of d.nodes) this.saveNode(n);
      for (const w of d.workloads) this.saveWorkload(w);
      for (const r of d.replicas) this.saveReplica(r);
      for (const e of d.epochs) this.appendEpoch(e);
      for (const [k, v] of d.meta) this.setMeta(k, v);
    });
  }

  close() {
    this.db.close();
  }
}
