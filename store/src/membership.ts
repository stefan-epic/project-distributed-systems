// Cluster membership: which store nodes exist and in which state.
//   active  - full member, holds and serves its keys
//   joining - receives copies of the keys it will own; not yet counted for quorums
//   leaving - still holds its keys until they are handed to the new replicas
// The view has a version; a node always adopts a view with a higher version. Views are spread
// by the node that changes them and piggybacked on the failure detector's pings, so a node
// that was down catches up.
import { readFile, writeFile, rename, mkdir } from "node:fs/promises";
import { join } from "node:path";
import { Ring } from "./ring.ts";

export type MemberState = "active" | "joining" | "leaving";

export interface Member {
  id: string;
  url: string;
  state: MemberState;
}

export interface MembershipView {
  version: number;
  members: Member[];
}

/** "a=http://a:7000,b=http://b:7000" -> members (active) */
export function parseSeeds(s: string | undefined): Member[] {
  if (!s) return [];
  return s
    .split(",")
    .map((x) => x.trim())
    .filter(Boolean)
    .map((x) => {
      const i = x.indexOf("=");
      return { id: x.slice(0, i), url: x.slice(i + 1).replace(/\/$/, ""), state: "active" as const };
    });
}

export class Membership {
  view: MembershipView;
  private file: string;
  private rings: { version: number; current: Ring; future: Ring } | undefined;
  readonly vnodes: number;

  constructor(dataDir: string, seeds: Member[], vnodes = 64) {
    this.file = join(dataDir, "membership.json");
    this.view = { version: seeds.length ? 1 : 0, members: seeds };
    this.vnodes = vnodes;
  }

  /** Loads a stored view if it is newer than the seed view. */
  async load(): Promise<void> {
    try {
      const v = JSON.parse(await readFile(this.file, "utf8")) as MembershipView;
      if (v.version >= this.view.version) this.view = v;
    } catch {
      /* no stored view yet */
    }
  }

  private async save(): Promise<void> {
    await mkdir(join(this.file, ".."), { recursive: true });
    const tmp = this.file + ".tmp";
    await writeFile(tmp, JSON.stringify(this.view));
    await rename(tmp, this.file);
  }

  /** Adopts a view if it is newer. Returns true if it changed. */
  async adopt(v: MembershipView): Promise<boolean> {
    if (!v || !Array.isArray(v.members) || v.version <= this.view.version) return false;
    this.view = { version: v.version, members: v.members.map((m) => ({ ...m })) };
    await this.save();
    return true;
  }

  /** Applies a change locally as a new version (the caller spreads it). */
  async change(fn: (members: Member[]) => Member[]): Promise<MembershipView> {
    const members = fn(this.view.members.map((m) => ({ ...m })));
    this.view = { version: this.view.version + 1, members };
    await this.save();
    return this.view;
  }

  member(id: string): Member | undefined {
    return this.view.members.find((m) => m.id === id);
  }

  private ringsNow() {
    if (!this.rings || this.rings.version !== this.view.version) {
      const ids = (pred: (m: Member) => boolean) => this.view.members.filter(pred).map((m) => m.id);
      this.rings = {
        version: this.view.version,
        // who holds data now: active and leaving nodes
        current: new Ring(ids((m) => m.state !== "joining"), this.vnodes),
        // who will hold it after the running change: active and joining nodes
        future: new Ring(ids((m) => m.state !== "leaving"), this.vnodes),
      };
    }
    return this.rings;
  }

  get current(): Ring {
    return this.ringsNow().current;
  }

  get future(): Ring {
    return this.ringsNow().future;
  }
}

/**
 * Failure detector: pings every other member. A node is down after `threshold` failed pings in
 * a row, or at once when a request to it fails (suspect); one successful ping brings it back.
 * This is only the local view used for routing; it does not change the membership.
 */
export class FailureDetector {
  private fails = new Map<string, number>();
  private down = new Set<string>();
  private timer: NodeJS.Timeout | undefined;
  private readonly threshold: number;

  constructor(threshold = 3) {
    this.threshold = threshold;
  }

  isUp(id: string): boolean {
    return !this.down.has(id);
  }

  suspect(id: string): void {
    this.down.add(id);
  }

  report(id: string, ok: boolean): void {
    if (ok) {
      this.fails.set(id, 0);
      this.down.delete(id);
    } else {
      const f = (this.fails.get(id) ?? 0) + 1;
      this.fails.set(id, f);
      if (f >= this.threshold) this.down.add(id);
    }
  }

  downNodes(): string[] {
    return [...this.down];
  }

  start(intervalMs: number, tick: () => Promise<void>): void {
    const loop = async () => {
      await tick().catch(() => {});
      this.timer = setTimeout(loop, intervalMs);
      this.timer.unref();
    };
    this.timer = setTimeout(loop, intervalMs);
    this.timer.unref();
  }

  stop(): void {
    clearTimeout(this.timer);
  }
}
