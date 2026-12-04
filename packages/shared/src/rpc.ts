// RPC contracts between components. Each has an HTTP implementation and an
// in-process implementation (used by the simulator and tests, with injectable
// network partitions).

import type {
  SetEpochRequest,
  AgentInventory,
  Assignment,
  DeltaPush,
  DrainRequest,
  DrainResult,
  FenceRequest,
  FenceState,
  HeartbeatResponse,
  PauseRequest,
  PauseResult,
  PromoteRequest,
  PromoteResult,
  ProvisionRequest,
  ResumeRequest,
  ResumeResult,
  TelemetryHeartbeat,
} from './types.ts';

export class RpcError extends Error {
  readonly status: number;
  readonly code: string;

  constructor(status: number, code: string, message: string) {
    super(message);
    this.status = status;
    this.code = code;
  }
}

export const unreachable = (from: string, to: string) => new RpcError(503, 'UNREACHABLE', `${from} -> ${to}: unreachable`);
export const conflict = (msg: string) => new RpcError(409, 'CONFLICT', msg);
export const badRequest = (msg: string) => new RpcError(400, 'BAD_REQUEST', msg);
export const notFound = (msg: string) => new RpcError(404, 'NOT_FOUND', msg);

export interface NodeRef {
  id: string;
  address: string;
}

/** Router -> agent. */
export interface AgentClient {
  inventory(node: NodeRef): Promise<AgentInventory>;
  provision(node: NodeRef, req: ProvisionRequest): Promise<void>;
  promote(node: NodeRef, req: PromoteRequest): Promise<PromoteResult>;
  drain(node: NodeRef, req: DrainRequest): Promise<DrainResult>;
  fence(node: NodeRef, req: FenceRequest): Promise<void>;
  assign(node: NodeRef, assignments: Assignment[]): Promise<void>;
  /** network-lock is already in force at the gateways; dump + upload + tear down compute. */
  pause(node: NodeRef, req: PauseRequest): Promise<PauseResult>;
  /** Hydrate the snapshot, verify the gateway fence, `criu restore`, network-unlock. */
  resume(node: NodeRef, req: ResumeRequest): Promise<ResumeResult>;
}

/** Router -> gateway, and agent -> gateway (read-only fence verification). */
export interface GatewayClient {
  /** `activeNodeId: null` installs a network-lock: every gateway drops all traffic for the workload. */
  fence(req: SetEpochRequest): Promise<FenceState>;
  state(workloadId: string): Promise<FenceState | null>;
  list(): Promise<FenceState[]>;
}

/** Agent -> router. */
export interface RouterClient {
  heartbeat(hb: TelemetryHeartbeat): Promise<HeartbeatResponse>;
  requestHandoff(workloadId: string, fromNodeId: string): Promise<void>;
  /**
   * The ACTIVE asks the router to drop a standby that stopped acknowledging checkpoints.
   * Only after this succeeds may the ACTIVE release output without that standby's ack.
   */
  evictStandby(req: { workloadId: string; standbyNodeId: string; fromNodeId: string; epoch: number }): Promise<void>;
}

/** Agent -> agent (dirty-page stream). */
export interface PeerClient {
  pushDelta(toNodeId: string, push: DeltaPush): Promise<{ ackSeq: number }>;
}

/**
 * True when the callee definitely did NOT perform the operation (it answered with a client
 * error). Unreachable / timeout / 5xx are ambiguous: the side effect may have happened.
 */
export function isDefinitiveRejection(err: unknown): boolean {
  return err instanceof RpcError && err.status >= 400 && err.status < 500;
}

export function withTimeout<T>(p: Promise<T>, ms: number, what: string): Promise<T> {
  let timer: NodeJS.Timeout | undefined;
  const t = new Promise<never>((_, rej) => {
    timer = setTimeout(() => rej(new RpcError(504, 'TIMEOUT', `${what} timed out after ${ms}ms`)), ms);
    timer.unref?.();
  });
  return Promise.race([p, t]).finally(() => clearTimeout(timer));
}
