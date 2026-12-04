import { DatabaseSync } from 'node:sqlite';
import type { ClusterNode, FencingEpoch, ReplicaRecord, WorkloadRecord } from '@ngd/shared';

/**
 * Durable router state (SQLite, synchronous write-through). Writes complete
 * before the call returns, so an epoch is on disk before the gateway is asked
 * to fence it.
 */
export class RouterStore {
  private db: DatabaseSync;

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

  close() {
    this.db.close();
  }
}
