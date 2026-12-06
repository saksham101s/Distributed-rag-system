import { describe, expect, it } from "vitest";
import { _md5ForTests as md5, ownersOf, ringPosition, virtualNodes } from "./ring";

describe("ring", () => {
  it("md5 matches known digests", () => {
    expect(md5("")).toBe("d41d8cd98f00b204e9800998ecf8427e");
    expect(md5("The quick brown fox jumps over the lazy dog")).toBe("9e107d9d372bb6826bd81d3542a419d6");
  });

  it("places vnodes like shared/consistent_hash.py", () => {
    // python: int(hashlib.md5(b"shard_0#vnode_0").hexdigest()[:8], 16) / 2**32
    expect(ringPosition("shard_0#vnode_0")).toBeCloseTo(parseInt(md5("shard_0#vnode_0").slice(0, 8), 16) / 2 ** 32, 12);
    const ring = virtualNodes(["shard_0", "shard_1", "shard_2"], 100);
    expect(ring).toHaveLength(300);
    expect(ring.every((v, i) => i === 0 || ring[i - 1].pos <= v.pos)).toBe(true);
    // Same owners the Python ring returns for these keys
    expect(ownersOf("readme", ring, 2)).toEqual(["shard_0", "shard_1"]);
    expect(ownersOf("doc_raft", ring, 2)).toEqual(["shard_1", "shard_0"]);
  });
});
