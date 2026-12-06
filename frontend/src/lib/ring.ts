// Mirrors shared/consistent_hash.py so the UI can draw the real ring: a virtual node "shard#vnode_i" sits at the first
// 32 bits of md5 of that string. Shares shown next to the drawing still come from the coordinator.

function md5(input: string): string {
  const bytes = new TextEncoder().encode(input);
  const len = bytes.length;
  const words = new Uint32Array((((len + 8) >>> 6) + 1) * 16);
  for (let i = 0; i < len; i++) words[i >> 2] |= bytes[i] << ((i % 4) * 8);
  words[len >> 2] |= 0x80 << ((len % 4) * 8);
  words[words.length - 2] = len * 8;

  const S = [7, 12, 17, 22, 5, 9, 14, 20, 4, 11, 16, 23, 6, 10, 15, 21];
  const K = Array.from({ length: 64 }, (_, i) => Math.floor(Math.abs(Math.sin(i + 1)) * 2 ** 32) >>> 0);
  let a0 = 0x67452301, b0 = 0xefcdab89, c0 = 0x98badcfe, d0 = 0x10325476;

  for (let chunk = 0; chunk < words.length; chunk += 16) {
    let a = a0, b = b0, c = c0, d = d0;
    for (let i = 0; i < 64; i++) {
      let f: number, g: number;
      if (i < 16) { f = (b & c) | (~b & d); g = i; }
      else if (i < 32) { f = (d & b) | (~d & c); g = (5 * i + 1) % 16; }
      else if (i < 48) { f = b ^ c ^ d; g = (3 * i + 5) % 16; }
      else { f = c ^ (b | ~d); g = (7 * i) % 16; }
      const s = S[(i >> 4) * 4 + (i % 4)];
      const sum = (a + f + K[i] + words[chunk + g]) >>> 0;
      a = d; d = c; c = b;
      b = (b + ((sum << s) | (sum >>> (32 - s)))) >>> 0;
    }
    a0 = (a0 + a) >>> 0; b0 = (b0 + b) >>> 0; c0 = (c0 + c) >>> 0; d0 = (d0 + d) >>> 0;
  }
  return [a0, b0, c0, d0]
    .map((w) => Array.from({ length: 4 }, (_, i) => ((w >>> (i * 8)) & 0xff).toString(16).padStart(2, "0")).join(""))
    .join("");
}

/** Position of a key on the ring, 0 ≤ p < 1 (fraction of the 32-bit key space). */
export function ringPosition(key: string): number {
  return parseInt(md5(key).slice(0, 8), 16) / 2 ** 32;
}

export interface VNode {
  pos: number;
  shard: string;
}

/** Every virtual node of the given shards, sorted clockwise. */
export function virtualNodes(shards: string[], perShard: number): VNode[] {
  const out: VNode[] = [];
  for (const shard of shards) for (let i = 0; i < perShard; i++) out.push({ pos: ringPosition(`${shard}#vnode_${i}`), shard });
  return out.sort((x, y) => x.pos - y.pos);
}

/** The `rf` distinct shards that own `key`: walk clockwise from its position, like ConsistentHashRing.get_nodes. */
export function ownersOf(key: string, ring: VNode[], rf: number): string[] {
  if (!ring.length) return [];
  const p = ringPosition(key);
  let start = ring.findIndex((v) => v.pos >= p);
  if (start === -1) start = 0;
  const owners: string[] = [];
  for (let i = 0; i < ring.length && owners.length < rf; i++) {
    const shard = ring[(start + i) % ring.length].shard;
    if (!owners.includes(shard)) owners.push(shard);
  }
  return owners;
}

export const _md5ForTests = md5;
