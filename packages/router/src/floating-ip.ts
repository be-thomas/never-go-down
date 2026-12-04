// Floating IP placement (v1.0: one provider, several DCs).
//
//  * FabricFloatingIpDriver  — dev/test "provider": the edge fabric routes each VIP to the node it
//    is assigned to and drops packets sourced from a VIP by any other node (anti-spoofing), which
//    is how provider floating/routed IPs behave.
//  * HetznerFloatingIpDriver — Hetzner Cloud API (`POST /floating_ips/{id}/actions/assign`, then
//    poll the action). Nodes SNAT/DNAT VIP <-> public IP with `renderFloatingNat` (@ngd/linux).

import { RpcError, type FloatingIpDriver } from '@ngd/shared';

type FetchFn = typeof fetch;

export class FabricFloatingIpDriver implements FloatingIpDriver {
  readonly name = 'fabric';
  private url: string;
  private fetch: FetchFn;
  constructor(url: string, fetchFn: FetchFn = fetch) {
    this.url = url.replace(/\/$/, '');
    this.fetch = fetchFn;
  }
  async assign(req: { workloadId: string; vip: string; nodeId: string }): Promise<void> {
    let res: Response;
    try {
      res = await this.fetch(`${this.url}/v1/assign`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ ip: req.vip, node: req.nodeId }),
        signal: AbortSignal.timeout(5000),
      });
    } catch (err) {
      throw new RpcError(503, 'FLOATING_IP_UNREACHABLE', `fabric: ${(err as Error).message}`);
    }
    if (!res.ok) throw new RpcError(502, 'FLOATING_IP_FAILED', `fabric assign ${req.vip} -> ${req.nodeId}: HTTP ${res.status} ${await res.text()}`);
  }
}

export interface HetznerOptions {
  token: string;
  /** VIP -> Hetzner floating IP id. */
  floatingIps: Record<string, number>;
  /** ngd node id -> Hetzner server id. */
  servers: Record<string, number>;
  apiUrl?: string;
  fetch?: FetchFn;
  pollMs?: number;
  timeoutMs?: number;
}

export class HetznerFloatingIpDriver implements FloatingIpDriver {
  readonly name = 'hetzner';
  private o: HetznerOptions;
  constructor(o: HetznerOptions) {
    if (!o.token) throw new Error('Hetzner API token required');
    this.o = o;
  }

  private async call<T>(method: string, path: string, body?: unknown): Promise<T> {
    const f = this.o.fetch ?? fetch;
    let res: Response;
    try {
      res = await f(`${this.o.apiUrl ?? 'https://api.hetzner.cloud/v1'}${path}`, {
        method,
        headers: { authorization: `Bearer ${this.o.token}`, 'content-type': 'application/json' },
        body: body === undefined ? undefined : JSON.stringify(body),
        signal: AbortSignal.timeout(10_000),
      });
    } catch (err) {
      throw new RpcError(503, 'FLOATING_IP_UNREACHABLE', `hetzner: ${(err as Error).message}`);
    }
    const data = (await res.json().catch(() => ({}))) as T & { error?: { code: string; message: string } };
    if (!res.ok) throw new RpcError(502, 'FLOATING_IP_FAILED', `hetzner ${method} ${path}: ${data.error?.code ?? res.status} ${data.error?.message ?? ''}`);
    return data;
  }

  async assign(req: { workloadId: string; vip: string; nodeId: string }): Promise<void> {
    const fip = this.o.floatingIps[req.vip];
    const server = this.o.servers[req.nodeId];
    if (fip === undefined) throw new RpcError(400, 'FLOATING_IP_UNMAPPED', `no Hetzner floating IP mapped for ${req.vip}`);
    if (server === undefined) throw new RpcError(400, 'FLOATING_IP_UNMAPPED', `no Hetzner server mapped for ${req.nodeId}`);
    const { action } = await this.call<{ action: { id: number; status: string } }>('POST', `/floating_ips/${fip}/actions/assign`, { server });
    const deadline = Date.now() + (this.o.timeoutMs ?? 30_000);
    let a = action;
    while (a.status === 'running') {
      if (Date.now() > deadline) throw new RpcError(504, 'FLOATING_IP_TIMEOUT', `hetzner action ${a.id} still running`);
      await new Promise((r) => setTimeout(r, this.o.pollMs ?? 500));
      a = (await this.call<{ action: { id: number; status: string } }>('GET', `/actions/${a.id}`)).action;
    }
    if (a.status !== 'success') throw new RpcError(502, 'FLOATING_IP_FAILED', `hetzner action ${a.id} ended ${a.status}`);
  }
}

