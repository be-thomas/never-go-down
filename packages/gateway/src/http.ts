import { badRequest, callJson, JsonRouter, notFound, requireFields, type FenceState, type GatewayClient, type SetEpochRequest } from '@ngd/shared';
import type { EgressPacket, Gateway } from './gateway.ts';

export function gatewayRoutes(gw: Gateway): JsonRouter {
  return new JsonRouter()
    .on('POST', '/fence', ({ body }) => {
      const req = requireFields<SetEpochRequest>(body, { workloadId: "string", vip: "string", epoch: "number", reason: "string" });
      if (req.activeNodeId !== null && typeof req.activeNodeId !== 'string') throw badRequest('activeNodeId must be a string or null');
      return gw.fence(req);
    })
    .on('GET', '/fence', () => gw.list())
    .on('GET', '/fence/:workloadId', ({ params }) => {
      const s = gw.state(params.workloadId!);
      if (!s) throw notFound(`no fence for ${params.workloadId}`);
      return s;
    })
    .on('POST', '/egress', ({ body }) => ({ accepted: gw.egress(requireFields<EgressPacket>(body, { workloadId: 'string', nodeId: 'string', epoch: 'number' })) }))
    .on('GET', '/stats', () => gw.stats);
}

export class HttpGatewayClient implements GatewayClient {
  private base: string;
  private timeoutMs: number;

  constructor(base: string, timeoutMs = 3000) {
    this.base = base;
    this.timeoutMs = timeoutMs;
  }
  fence(req: SetEpochRequest) {
    return callJson<FenceState>(this.base, 'POST', '/fence', req, this.timeoutMs);
  }
  async state(workloadId: string) {
    try {
      return await callJson<FenceState>(this.base, 'GET', `/fence/${encodeURIComponent(workloadId)}`, undefined, this.timeoutMs);
    } catch (e) {
      if ((e as { status?: number }).status === 404) return null;
      throw e;
    }
  }
  list() {
    return callJson<FenceState[]>(this.base, 'GET', '/fence', undefined, this.timeoutMs);
  }
}
