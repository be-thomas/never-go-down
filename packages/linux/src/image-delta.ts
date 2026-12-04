// Page-level delta transport for CRIU image directories ("dirty-page sync").
//
// Every checkpoint is a complete, restorable `criu dump` image. Standbys already hold the
// previous one, so only the 4 KiB pages of `pages-*.img` that differ are shipped (plus the small
// metadata images, always whole). This works on every architecture — arm64 kernels have no
// soft-dirty tracking, so `criu --track-mem` incremental dumps are unavailable there — and a
// typical idle-ish Node.js checkpoint shrinks from ~33 MB to tens of KB.
//
// Wire format (then zstd, then base64 inside the JSON CheckpointDelta):
//   u32be headerLen | header JSON | body
//   header = { v: 1, seq, base: number | null, files: [{ name, size, kind: 'full' | 'pages', len, pages? }] }
//   body   = for 'full': the whole file; for 'pages': each listed page (last page may be short)

import { closeSync, existsSync, ftruncateSync, mkdirSync, openSync, readdirSync, readFileSync, rmSync, writeFileSync, writeSync } from 'node:fs';
import { createHash } from 'node:crypto';
import { join } from 'node:path';
import { promisify } from 'node:util';
import zlib from 'node:zlib';

export const PAGE = 4096;
const BLOCK = 16 * PAGE;
const SEQ_FILE = '.ngd-seq';
/** Tar of the workload's working directory, taken while the tree was frozen (CRIU driver). */
export const FS_IMAGE = 'fs-cwd.tar';
const APPLYING = '.ngd-applying';
/** SHA-256 of every file of the complete image, written with SEQ_FILE; re-checked before a restore. */
const MANIFEST = '.ngd-sha256.json';

interface FileEntry {
  name: string;
  size: number;
  kind: 'full' | 'pages';
  len: number;
  pages?: number[];
  /** SHA-256 of the whole resulting file (after applying a page diff, too). */
  sha?: string;
}

interface Header {
  v: 1;
  seq: number;
  base: number | null;
  files: FileEntry[];
}

export interface EncodedDelta {
  data: string;
  /** Compressed bytes on the wire. */
  bytes: number;
  /** Uncompressed payload bytes. */
  rawBytes: number;
  changedPages: number;
  totalPages: number;
  full: boolean;
}

const sha256 = (b: Buffer) => createHash('sha256').update(b).digest('hex');

/** A received or stored image does not hash to what its sender recorded. Never restorable. */
export class ImageCorruptError extends Error {
  readonly files: string[];
  constructor(files: string[], where: string) {
    super(`image corrupt (${where}): ${files.join(', ')}`);
    this.files = files;
  }
}

export class BaseMismatchError extends Error {
  readonly have: number | null;
  readonly need: number;
  constructor(have: number | null, need: number) {
    super(`image base mismatch: standby has ${have ?? 'nothing'}, delta needs ${need}`);
    this.have = have;
    this.need = need;
  }
}

type Codec = { compress: (b: Buffer) => Promise<Buffer>; decompress: (b: Buffer) => Promise<Buffer>; name: string };
const z = zlib as unknown as Record<string, unknown>;
const CHUNK = 8 << 20;
const codec: Codec =
  typeof z.zstdCompress === 'function'
    ? {
        name: 'zstd',
        // Level 1: page deltas are on the output-commit critical path; speed beats ratio.
        // chunkSize: Node's async codecs default to 16 KiB output chunks, and every chunk costs a
        // main-loop turn. On a busy agent a 30 MB image then took ~29 s to decompress (vs 80 ms with
        // one big chunk), long enough for the primary's 3 s push to time out and hold output.
        compress: (b) => promisify(z.zstdCompress as (b: Buffer, o: object, cb: (e: Error | null, r: Buffer) => void) => void)(b, { params: { [(zlib.constants as Record<string, number>).ZSTD_c_compressionLevel!]: 1 }, chunkSize: CHUNK }),
        decompress: (b) => promisify(z.zstdDecompress as (b: Buffer, o: object, cb: (e: Error | null, r: Buffer) => void) => void)(b, { chunkSize: CHUNK }),
      }
    : {
        name: 'gzip',
        compress: (b) => promisify(zlib.gzip)(b, { level: 1, chunkSize: CHUNK }),
        decompress: (b) => promisify(zlib.gunzip)(b, { chunkSize: CHUNK }),
      };

function imageFiles(dir: string): string[] {
  return readdirSync(dir)
    .filter(isImageFile)
    .sort();
}

/** CRIU image files (plus the working-directory tar), or a Firecracker microVM snapshot (vm.state + vm.mem). */
function isImageFile(name: string): boolean {
  return name.endsWith('.img') || name === 'stats-dump' || name === 'vm.state' || name === 'vm.mem' || name === FS_IMAGE;
}

/** Files shipped as changed 4 KiB pages: CRIU page images, guest memory, the directory tar. */
function isPagesFile(name: string): boolean {
  return /^pages-\d+\.img$/.test(name) || name === 'vm.mem' || name === FS_IMAGE;
}

/** Pages of `cur` that differ from `prev` (block-wise fast path, then per page). */
export function changedPages(prev: Buffer, cur: Buffer): number[] {
  const out: number[] = [];
  const n = Math.ceil(cur.length / PAGE);
  for (let b = 0; b < cur.length; b += BLOCK) {
    const end = Math.min(b + BLOCK, cur.length);
    if (end <= prev.length && cur.compare(prev, b, end, b, end) === 0) continue;
    for (let p = b; p < end; p += PAGE) {
      const pe = Math.min(p + PAGE, cur.length);
      if (pe > prev.length || cur.compare(prev, p, pe, p, pe) !== 0) out.push(p / PAGE);
    }
  }
  return out.filter((i) => i < n);
}

/**
 * Encode the image in `dir` (checkpoint `seq`). With `prevDir` (the image the receivers hold,
 * checkpoint `base`), page files are diffed against it; without it the delta is self-contained.
 */
export async function encodeDelta(opts: { dir: string; seq: number; prevDir?: string | null; base?: number | null }): Promise<EncodedDelta> {
  const useBase = !!opts.prevDir && opts.base !== undefined && opts.base !== null;
  const files: FileEntry[] = [];
  const body: Buffer[] = [];
  let changed = 0;
  let total = 0;
  for (const name of imageFiles(opts.dir)) {
    const cur = readFileSync(join(opts.dir, name));
    const prevPath = useBase ? join(opts.prevDir!, name) : null;
    if (isPagesFile(name)) total += Math.ceil(cur.length / PAGE);
    if (prevPath && isPagesFile(name) && existsSync(prevPath)) {
      const pages = changedPages(readFileSync(prevPath), cur);
      let len = 0;
      for (const p of pages) {
        const chunk = cur.subarray(p * PAGE, Math.min((p + 1) * PAGE, cur.length));
        body.push(chunk);
        len += chunk.length;
      }
      changed += pages.length;
      files.push({ name, size: cur.length, kind: 'pages', len, pages, sha: sha256(cur) });
    } else {
      if (isPagesFile(name)) changed += Math.ceil(cur.length / PAGE);
      body.push(cur);
      files.push({ name, size: cur.length, kind: 'full', len: cur.length, sha: sha256(cur) });
    }
  }
  const header: Header = { v: 1, seq: opts.seq, base: useBase ? opts.base! : null, files };
  const h = Buffer.from(JSON.stringify(header));
  const len = Buffer.alloc(4);
  len.writeUInt32BE(h.length);
  const raw = Buffer.concat([len, h, ...body]);
  const packed = await codec.compress(raw);
  return { data: packed.toString('base64'), bytes: packed.length, rawBytes: raw.length, changedPages: changed, totalPages: total, full: !useBase };
}

/** Checkpoint seq of the complete image in `dir`, or null (missing / partially applied). */
export function imageSeq(dir: string): number | null {
  if (!existsSync(join(dir, SEQ_FILE)) || existsSync(join(dir, APPLYING))) return null;
  const n = Number(readFileSync(join(dir, SEQ_FILE), 'utf8'));
  return Number.isFinite(n) ? n : null;
}

/** Re-hash a complete image against its manifest (images without one pass). Throws ImageCorruptError. */
export function verifyImage(dir: string): void {
  const path = join(dir, MANIFEST);
  if (!existsSync(path)) return;
  const manifest = JSON.parse(readFileSync(path, 'utf8')) as Record<string, string>;
  const bad = Object.entries(manifest)
    .filter(([name, sha]) => !existsSync(join(dir, name)) || sha256(readFileSync(join(dir, name))) !== sha)
    .map(([name]) => name);
  if (bad.length) throw new ImageCorruptError(bad, `stored image ${imageSeq(dir) ?? '?'}`);
}

/** Make an image unrestorable (found corrupt): only a full delta can replace it. */
export function invalidateImage(dir: string): void {
  rmSync(join(dir, SEQ_FILE), { force: true });
}

export function markImage(dir: string, seq: number): void {
  writeFileSync(join(dir, SEQ_FILE), String(seq));
}

export async function peekDelta(data: string): Promise<{ seq: number; base: number | null }> {
  const raw = await codec.decompress(Buffer.from(data, 'base64'));
  const h = JSON.parse(raw.subarray(4, 4 + raw.readUInt32BE(0)).toString('utf8')) as Header;
  return { seq: h.seq, base: h.base };
}

/**
 * Apply a delta to the image in `dir` in place. A diff requires `dir` to hold exactly
 * checkpoint `base` (else BaseMismatchError, nothing touched); a full delta replaces the dir.
 * If applying fails midway, the dir is left marked incomplete (never restorable) until a
 * full delta arrives.
 */
export async function applyDelta(dir: string, data: string): Promise<{ seq: number; full: boolean }> {
  const raw = await codec.decompress(Buffer.from(data, 'base64'));
  const hlen = raw.readUInt32BE(0);
  const header = JSON.parse(raw.subarray(4, 4 + hlen).toString('utf8')) as Header;
  if (header.v !== 1) throw new Error(`unknown image delta version ${header.v}`);
  if (header.base !== null) {
    const have = imageSeq(dir);
    if (have !== header.base) throw new BaseMismatchError(have, header.base);
  } else {
    rmSync(dir, { recursive: true, force: true });
  }
  mkdirSync(dir, { recursive: true });
  writeFileSync(join(dir, APPLYING), String(header.seq));
  let off = 4 + hlen;
  const keep = new Set<string>([SEQ_FILE, APPLYING]);
  for (const f of header.files) {
    if (!/^[A-Za-z0-9._-]+$/.test(f.name)) throw new Error(`bad image file name ${f.name}`);
    keep.add(f.name);
    const path = join(dir, f.name);
    if (f.kind === 'full') {
      writeFileSync(path, raw.subarray(off, off + f.len));
    } else {
      if (!existsSync(path)) throw new BaseMismatchError(null, header.base ?? -1);
      const fd = openSync(path, 'r+');
      try {
        ftruncateSync(fd, f.size);
        let o = off;
        for (const p of f.pages ?? []) {
          const plen = Math.min(PAGE, f.size - p * PAGE);
          writeSync(fd, raw, o, plen, p * PAGE);
          o += plen;
        }
      } finally {
        closeSync(fd);
      }
    }
    off += f.len;
  }
  for (const f of readdirSync(dir)) if (!keep.has(f) && isImageFile(f)) rmSync(join(dir, f), { force: true });
  // End-to-end check: every file must hash to what the sender had. A page diff applied to a base
  // that silently differs from the sender's would otherwise ack a wrong image. On mismatch the
  // dir stays marked incomplete (never restorable); a diff answers BASE_MISMATCH so the sender
  // resends the full image.
  const manifest: Record<string, string> = {};
  const bad: string[] = [];
  for (const f of header.files) {
    if (!f.sha) continue;
    manifest[f.name] = f.sha;
    if (sha256(readFileSync(join(dir, f.name))) !== f.sha) bad.push(f.name);
  }
  if (bad.length) {
    if (header.base !== null) throw Object.assign(new BaseMismatchError(null, header.base), { corrupt: bad });
    throw new ImageCorruptError(bad, `full delta ${header.seq}`);
  }
  writeFileSync(join(dir, MANIFEST), JSON.stringify(manifest));
  markImage(dir, header.seq);
  rmSync(join(dir, APPLYING), { force: true });
  return { seq: header.seq, full: header.base === null };
}

export const deltaCodec = codec.name;
