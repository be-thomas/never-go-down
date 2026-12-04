export * from './types.ts';
export * from './state-machine.ts';
export * from './clock.ts';
export * from './events.ts';
export * from './drivers.ts';
export * from './rpc.ts';
export * from './validate.ts';
export * from './mutex.ts';
export * from './http.ts';
export * from './sim-network.ts';
export * from './object-store.ts';
export * from './platform.ts';

/** Deterministic VIP allocation inside 10.99.0.0/16 (skips .0/.1/.255 host octets). */
export function vipForIndex(index: number): string {
  const usable = 253; // .2 .. .254
  const third = Math.floor(index / usable);
  const fourth = (index % usable) + 2;
  if (third > 255) throw new Error('10.99.0.0/16 VIP space exhausted');
  return `10.99.${third}.${fourth}`;
}
export * from './cli.ts';

/** Drop keys whose value is undefined (so `{ ...defaults, ...definedOnly(overrides) }` keeps defaults). */
export function definedOnly<T extends object>(o: T | undefined): Partial<T> {
  return Object.fromEntries(Object.entries(o ?? {}).filter(([, v]) => v !== undefined)) as Partial<T>;
}
