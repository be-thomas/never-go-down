import type { Clock } from './clock.ts';

export type EventLevel = 'debug' | 'info' | 'warn' | 'error';

/**
 * Canonical event names. Every fencing epoch change, heartbeat timeout, latency
 * spike and dirty-page sync is logged as one of these, as structured JSON.
 */
export const Ev = {
  EPOCH_CHANGED: 'fence.epoch_changed',
  FENCE_FAILED: 'fence.failed',
  HEARTBEAT_TIMEOUT: 'heartbeat.timeout',
  NODE_REGISTERED: 'node.registered',
  NODE_RECOVERED: 'node.recovered',
  NODE_DEGRADED: 'node.degraded',
  NODE_HEALTHY: 'node.healthy',
  LATENCY_SPIKE: 'latency.spike',
  SYNC_DELTA: 'sync.delta',
  SYNC_REJECTED: 'sync.rejected',
  OUTPUT_COMMIT_DEGRADED: 'output_commit.degraded',
  WORKLOAD_DEPLOYED: 'workload.deployed',
  WORKLOAD_STATE_LOST: 'workload.state_lost',
  WORKLOAD_PAUSING: 'workload.pausing',
  WORKLOAD_PAUSED: 'workload.paused',
  WORKLOAD_RESUMING: 'workload.resuming',
  WORKLOAD_RESUMED: 'workload.resumed',
  WORKLOAD_MOVE_START: 'workload.move.start',
  WORKLOAD_MOVED: 'workload.moved',
  PAUSE_FAILED: 'pause.failed',
  RESUME_FAILED: 'resume.failed',
  REPLICA_PAUSED: 'replica.paused',
  REPLICA_RESUMED: 'replica.resumed',
  SNAPSHOT_CORRUPT: 'snapshot.corrupt',
  REPLICA_STATE: 'replica.state',
  REPLICA_PROVISIONED: 'replica.provisioned',
  REPLICA_PROMOTED: 'replica.promoted',
  REPLICA_SELF_FENCED: 'replica.self_fenced',
  WORKLOAD_EXITED: 'workload.process_exited',
  WORKLOAD_QUARANTINED: 'workload.quarantined',
  WORKLOAD_RELEASED: 'workload.quarantine_released',
  PROMOTE_FAILED: 'promote.failed',
  PROMOTE_REJECTED: 'promote.rejected',
  HANDOFF_START: 'handoff.start',
  HANDOFF_DRAINED: 'handoff.drained',
  HANDOFF_FAILED: 'handoff.failed',
  FAILOVER_START: 'failover.start',
  PLACEMENT_INSUFFICIENT: 'placement.insufficient_nodes',
  RECONCILE_START: 'router.reconcile.start',
  RECONCILE_DONE: 'router.reconcile.done',
  RECONCILE_FENCED_STALE: 'router.reconcile.fenced_stale',
  ROUTER_UNREACHABLE: 'agent.router_unreachable',
  ROUTER_REACHABLE: 'agent.router_reachable',
  GATEWAY_FENCE_APPLIED: 'gateway.fence_applied',
  FLOATING_IP_ASSIGNED: 'floating_ip.assigned',
  GATEWAY_FENCE_REJECTED: 'gateway.fence_rejected',
  GATEWAY_EGRESS_DROPPED: 'gateway.egress_dropped',
  AGENT_CAPABILITIES: 'agent.capabilities',
  CHAOS: 'chaos.injected',
} as const;

export interface NgdEvent {
  ts: number;
  level: EventLevel;
  component: string;
  event: string;
  [field: string]: unknown;
}

export type EventSink = (e: NgdEvent) => void;

export const jsonLinesSink =
  (write: (line: string) => void = (l) => process.stdout.write(l + '\n'), minLevel: EventLevel = 'info'): EventSink =>
  (e) => {
    if (LEVELS[e.level] >= LEVELS[minLevel]) write(JSON.stringify(e));
  };

const LEVELS: Record<EventLevel, number> = { debug: 10, info: 20, warn: 30, error: 40 };

/** Structured JSON event bus. Components get a scoped `Logger` via `.scope()`. */
export class EventLog {
  private sinks = new Set<EventSink>();
  private ring: NgdEvent[] = [];

  private clock: Clock;
  private ringSize: number;

  constructor(clock: Clock, ringSize = 2000) {
    this.clock = clock;
    this.ringSize = ringSize;
  }

  subscribe(sink: EventSink): () => void {
    this.sinks.add(sink);
    return () => this.sinks.delete(sink);
  }

  emit(level: EventLevel, component: string, event: string, fields: Record<string, unknown> = {}): NgdEvent {
    const e: NgdEvent = { ts: this.clock.now(), level, component, event, ...fields };
    this.ring.push(e);
    if (this.ring.length > this.ringSize) this.ring.splice(0, this.ring.length - this.ringSize);
    for (const s of this.sinks) {
      try {
        s(e);
      } catch {
        /* a broken sink must never break the control loop */
      }
    }
    return e;
  }

  recent(filter?: (e: NgdEvent) => boolean): NgdEvent[] {
    return filter ? this.ring.filter(filter) : [...this.ring];
  }

  scope(component: string): Logger {
    return new Logger(this, component);
  }
}

export class Logger {
  private log: EventLog;
  readonly component: string;

  constructor(log: EventLog, component: string) {
    this.log = log;
    this.component = component;
  }
  debug(event: string, fields?: Record<string, unknown>) {
    return this.log.emit('debug', this.component, event, fields);
  }
  info(event: string, fields?: Record<string, unknown>) {
    return this.log.emit('info', this.component, event, fields);
  }
  warn(event: string, fields?: Record<string, unknown>) {
    return this.log.emit('warn', this.component, event, fields);
  }
  error(event: string, fields?: Record<string, unknown>) {
    return this.log.emit('error', this.component, event, fields);
  }
}
