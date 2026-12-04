import { badRequest } from './rpc.ts';
import type { TelemetryHeartbeat, WorkloadSpec } from './types.ts';
import { ReplicaState } from './types.ts';

const isObj = (v: unknown): v is Record<string, unknown> => typeof v === 'object' && v !== null && !Array.isArray(v);
const ID_RE = /^[a-z0-9][a-z0-9-]{0,62}$/;

export const MAX_REDUNDANCY = 7;

export function parseWorkloadSpec(input: unknown): WorkloadSpec {
  if (!isObj(input)) throw badRequest('workload spec must be an object');
  const name = input.name ?? input.id;
  if (typeof name !== 'string' || !name) throw badRequest('name is required');
  const id = typeof input.id === 'string' ? input.id : name.toLowerCase().replace(/[^a-z0-9-]+/g, '-');
  if (!ID_RE.test(id)) throw badRequest(`invalid workload id "${id}" (lowercase alnum/dash, max 63)`);
  const command = input.command ?? ['node', 'worker.js'];
  if (!Array.isArray(command) || command.length === 0 || !command.every((c) => typeof c === 'string'))
    throw badRequest('command must be a non-empty string array');
  const redundancy = input.redundancy ?? 2;
  if (typeof redundancy !== 'number' || !Number.isInteger(redundancy) || redundancy < 1 || redundancy > MAX_REDUNDANCY)
    throw badRequest(`redundancy must be an integer 1..${MAX_REDUNDANCY}`);
  const maxDelayMs = input.maxDelayMs ?? input.max_delay_ms ?? 2000;
  if (typeof maxDelayMs !== 'number' || !(maxDelayMs > 0)) throw badRequest('maxDelayMs must be a positive number');
  if ('outputCommit' in input || 'outputHolding' in input)
    throw badRequest('outputCommit/outputHolding was removed: strict T0 -> T1 output holding is always on');
  let env: Record<string, string> | undefined;
  if (input.env !== undefined) {
    if (!isObj(input.env) || !Object.values(input.env).every((v) => typeof v === 'string'))
      throw badRequest('env must be a string map');
    env = input.env as Record<string, string>;
  }
  const cpu = input.cpu ?? 'pool';
  if (cpu !== 'pool' && cpu !== 'native') throw badRequest("cpu must be 'pool' or 'native'");
  return { id, name, command: command as string[], env, redundancy, maxDelayMs, ...(cpu === 'native' ? { cpu } : {}) };
}

const STATES = new Set<string>(Object.values(ReplicaState));

export function parseHeartbeat(input: unknown): TelemetryHeartbeat {
  if (!isObj(input)) throw badRequest('heartbeat must be an object');
  for (const k of ['nodeId', 'provider', 'region', 'address'] as const)
    if (typeof input[k] !== 'string' || !input[k]) throw badRequest(`heartbeat.${k} is required`);
  if (typeof input.sentAt !== 'number') throw badRequest('heartbeat.sentAt is required');
  if (typeof input.nodeLatencyMs !== 'number') throw badRequest('heartbeat.nodeLatencyMs is required');
  if (!Array.isArray(input.replicas)) throw badRequest('heartbeat.replicas must be an array');
  for (const r of input.replicas) {
    if (!isObj(r) || typeof r.workloadId !== 'string' || !STATES.has(r.state as string) || typeof r.epoch !== 'number')
      throw badRequest('malformed replica report');
    parseWorkloadSpec(r.spec);
  }
  if (input.platform !== undefined && typeof input.platform !== 'string') throw badRequest('heartbeat.platform must be a string');
  if (input.exits !== undefined) {
    if (!Array.isArray(input.exits)) throw badRequest('heartbeat.exits must be an array');
    for (const e of input.exits)
      if (!isObj(e) || typeof e.workloadId !== 'string' || typeof e.epoch !== 'number' || typeof e.at !== 'number') throw badRequest('malformed exit report');
  }
  return input as unknown as TelemetryHeartbeat;
}

export function requireFields<T>(input: unknown, fields: Record<string, 'string' | 'number'>): T {
  if (!isObj(input)) throw badRequest('body must be an object');
  for (const [k, t] of Object.entries(fields)) if (typeof input[k] !== t) throw badRequest(`${k} must be a ${t}`);
  return input as T;
}
