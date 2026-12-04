import { createHash, randomUUID } from 'node:crypto';
import { mkdir, readFile, rename, rm, writeFile } from 'node:fs/promises';
import path from 'node:path';
import type { ObjectStore } from './drivers.ts';

export const sha256Hex = (data: string) => createHash('sha256').update(data).digest('hex');

/** In-memory object store (simulator and tests). `corruptNext` flips a byte on the next read. */
export class MemoryObjectStore implements ObjectStore {
  readonly name = 'memory';
  readonly blobs = new Map<string, string>();
  corruptNext = 0;
  failNextPut = 0;

  async put(key: string, data: string) {
    if (this.failNextPut > 0) {
      this.failNextPut--;
      throw new Error('object store: upload failed');
    }
    this.blobs.set(key, data);
    return { sha256: sha256Hex(data), bytes: Buffer.byteLength(data) };
  }
  async get(key: string) {
    const v = this.blobs.get(key) ?? null;
    if (v !== null && this.corruptNext > 0) {
      this.corruptNext--;
      return v.slice(0, -1) + (v.endsWith('}') ? ']' : '}');
    }
    return v;
  }
  async delete(key: string) {
    this.blobs.delete(key);
  }
  totalBytes(): number {
    let n = 0;
    for (const v of this.blobs.values()) n += Buffer.byteLength(v);
    return n;
  }
}

/** Directory-backed object store for single-host dev setups. Writes are atomic (tmp + rename). */
export class FileObjectStore implements ObjectStore {
  readonly name = 'file';
  private dir: string;

  constructor(dir: string) {
    this.dir = dir;
  }
  private file(key: string) {
    if (key.split('/').some((p) => p === '..' || p === '')) throw new Error(`invalid object key ${key}`);
    return path.join(this.dir, ...key.split('/'));
  }
  async put(key: string, data: string) {
    const f = this.file(key);
    await mkdir(path.dirname(f), { recursive: true });
    const tmp = `${f}.${randomUUID()}.tmp`;
    await writeFile(tmp, data, { flush: true });
    await rename(tmp, f);
    return { sha256: sha256Hex(data), bytes: Buffer.byteLength(data) };
  }
  async get(key: string) {
    try {
      return await readFile(this.file(key), 'utf8');
    } catch (e) {
      if ((e as NodeJS.ErrnoException).code === 'ENOENT') return null;
      throw e;
    }
  }
  async delete(key: string) {
    await rm(this.file(key), { force: true });
  }
}
