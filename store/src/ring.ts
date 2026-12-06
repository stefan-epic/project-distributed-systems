// Consistent-hashing ring with virtual nodes.
// Every node is placed at `vnodes` positions (hash of "<id>#<i>"); a key belongs to the first
// node clockwise from hash(key). The preference list of a key is the first N distinct nodes
// clockwise, so adding or removing one node only moves the keys of its ring segments.
import { createHash } from "node:crypto";

export function hash32(s: string): number {
  return createHash("sha1").update(s).digest().readUInt32BE(0);
}

export class Ring {
  private points: { h: number; node: string }[] = [];
  readonly nodes: string[];

  constructor(nodeIds: string[], vnodes = 64) {
    this.nodes = [...new Set(nodeIds)].sort();
    for (const node of this.nodes) {
      for (let i = 0; i < vnodes; i++) this.points.push({ h: hash32(`${node}#${i}`), node });
    }
    this.points.sort((a, b) => a.h - b.h || (a.node < b.node ? -1 : 1));
  }

  /** All distinct nodes, in ring order starting at the key's position. */
  walk(key: string): string[] {
    if (!this.points.length) return [];
    const h = hash32(key);
    // binary search for the first point with hash >= h
    let lo = 0;
    let hi = this.points.length;
    while (lo < hi) {
      const mid = (lo + hi) >> 1;
      if (this.points[mid]!.h < h) lo = mid + 1;
      else hi = mid;
    }
    const out: string[] = [];
    const seen = new Set<string>();
    for (let i = 0; i < this.points.length && out.length < this.nodes.length; i++) {
      const p = this.points[(lo + i) % this.points.length]!;
      if (!seen.has(p.node)) {
        seen.add(p.node);
        out.push(p.node);
      }
    }
    return out;
  }

  /** The first n distinct nodes clockwise from the key: its replicas. */
  preferenceList(key: string, n: number): string[] {
    return this.walk(key).slice(0, n);
  }
}
