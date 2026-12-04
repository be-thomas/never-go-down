import { callJson, JsonRouter, requireFields, type Assignment, type DeltaPush, type DrainRequest, type FenceRequest, type PauseRequest, type PeerClient, type PromoteRequest, type ProvisionRequest, type ResumeRequest } from '@ngd/shared';
import type { Agent } from './agent.ts';

export function agentRoutes(agent: Agent): JsonRouter {
  return new JsonRouter()
    .on('GET', '/agent/inventory', () => agent.inventory())
    .on('POST', '/agent/provision', ({ body }) => agent.provision(body as ProvisionRequest))
    .on('POST', '/agent/promote', ({ body }) => agent.promote(requireFields<PromoteRequest>(body, { workloadId: 'string', epoch: 'number' })))
    .on('POST', '/agent/drain', ({ body }) => agent.drain(requireFields<DrainRequest>(body, { workloadId: 'string', targetNodeId: 'string' })))
    .on('POST', '/agent/fence', ({ body }) => agent.fence(requireFields<FenceRequest>(body, { workloadId: 'string', epoch: 'number' })))
    .on('POST', '/agent/assign', ({ body }) => agent.assign(((body ?? {}) as { assignments?: Assignment[] }).assignments ?? []))
    .on('POST', '/agent/pause', ({ body }) => agent.pause(requireFields<PauseRequest>(body, { workloadId: 'string', epoch: 'number', snapshotKey: 'string' })))
    .on('POST', '/agent/resume', ({ body }) => agent.resume(requireFields<ResumeRequest>(body, { vip: 'string', epoch: 'number' })))
    .on('POST', '/agent/delta', ({ body }) => agent.receiveDelta(requireFields<DeltaPush>(body, { workloadId: 'string', fromNodeId: 'string', epoch: 'number' })));
}

/** Agent -> agent page stream over HTTP. Phase 3 replaces the payload path with `criu page-server`. */
export class HttpPeerClient implements PeerClient {
  private addressOf: (nodeId: string) => string | undefined;
  private timeoutMs: number;

  constructor(addressOf: (nodeId: string) => string | undefined, timeoutMs = 3000) {
    this.addressOf = addressOf;
    this.timeoutMs = timeoutMs;
  }
  pushDelta(toNodeId: string, push: DeltaPush) {
    const addr = this.addressOf(toNodeId);
    if (!addr) return Promise.reject(new Error(`unknown peer ${toNodeId}`));
    return callJson<{ ackSeq: number }>(addr, 'POST', '/agent/delta', push, this.timeoutMs);
  }
}
