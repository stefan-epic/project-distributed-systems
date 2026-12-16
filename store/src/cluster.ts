// A store node as part of a cluster (MS3).
//
// Partitioning: consistent-hashing ring (ring.ts); the replicas of a key are the first N
// distinct nodes clockwise (preference list).
// Coordination: every node accepts requests and forwards them to the coordinator of the key,
// the first reachable node of its preference list. The coordinator serialises conditional
// puts per key (one thread, a lock per key) and replicates to the N replicas; it answers after
// W replicas acknowledged (reads: R replicas answered).
// Staged appends (Variant B): the coordinator answers after W replicas and reports separately
// when D replicas have the entries.
// Read repair: after a read the coordinator sends the newest state to replicas that are behind.
// Hinted hand-off: if a replica is down, the write goes to the next node of the ring with a
// hint; that node hands the data over when the replica is back (sloppy quorum, as in Dynamo).
// Membership changes: joining/leaving nodes; all holders copy the keys to the future replicas
// before the change takes effect; afterwards nodes drop keys they no longer replicate.
import { Store, StoreConflict } from "./store.ts";
import { Membership, FailureDetector, type Member, type MembershipView } from "./membership.ts";
import { compareVersion, nextVersion } from "./engine.ts";
import type { WalSync } from "./wal.ts";
import { resolveUrl } from "../../shared/src/resolve.ts";
import { Histogram, renderMetrics, type Sample } from "../../shared/src/metrics.ts";
import type { LogEntry, LogRead, Stored, Version } from "../../shared/src/types.ts";

export class Unavailable extends Error {
  constructor(message: string) {
    super(message);
    this.name = "Unavailable";
  }
}

class NodeDown extends Error {}

export interface ClusterOptions {
  id: string;
  /** URL under which the other nodes reach this node */
  url: string;
  dataDir: string;
  /** initial members; empty = this node alone */
  seeds?: Member[];
  n?: number;
  vnodes?: number;
  rpcTimeoutMs?: number;
  pingMs?: number;
  handoffMs?: number;
  walSync?: WalSync;
}

interface Target {
  id: string;
  /** set if this node replaces `hintFor`, which is down */
  hintFor?: string;
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

export class Cluster {
  readonly id: string;
  readonly url: string;
  readonly store: Store;
  readonly membership: Membership;
  readonly detector = new FailureDetector(3);
  private readonly nMax: number;
  private readonly rpcTimeoutMs: number;
  private readonly pingMs: number;
  private readonly handoffMs: number;
  private locks = new Map<string, Promise<unknown>>();
  private adminLock: Promise<unknown> = Promise.resolve();
  private knownUrls = new Map<string, string>();
  private handoffTimer: NodeJS.Timeout | undefined;
  private stopped = false;
  /** fault injection for tests: delay or drop incoming internal requests */
  fault = { delayMs: 0, dropRate: 0 };
  stats = { requests: 0, unavailable: 0, undurable: 0, forwarded: 0, hintsWritten: 0, hintsDelivered: 0, readRepairs: 0, movedKeys: 0, movedBytes: 0, dropped: 0 };

  readonly requestMs = new Histogram("nlam_store_request_ms", "Duration of coordinated requests in ms");

  constructor(opts: ClusterOptions) {
    this.id = opts.id;
    this.url = opts.url.replace(/\/$/, "");
    this.store = new Store({ dataDir: opts.dataDir, walSync: opts.walSync });
    const seeds = opts.seeds?.length ? opts.seeds : [{ id: this.id, url: this.url, state: "active" as const }];
    this.membership = new Membership(opts.dataDir, seeds, opts.vnodes ?? 64);
    this.nMax = opts.n ?? 3;
    this.rpcTimeoutMs = opts.rpcTimeoutMs ?? 500;
    this.pingMs = opts.pingMs ?? 500;
    this.handoffMs = opts.handoffMs ?? 1000;
  }

  async start(): Promise<void> {
    await this.store.open();
    await this.membership.load();
    for (const m of this.membership.view.members) this.knownUrls.set(m.id, m.url);
    this.detector.start(this.pingMs, () => this.pingAll());
    const loop = async () => {
      if (this.stopped) return;
      await this.handoff().catch(() => {});
      this.handoffTimer = setTimeout(loop, this.handoffMs);
      this.handoffTimer.unref();
    };
    this.handoffTimer = setTimeout(loop, this.handoffMs);
    this.handoffTimer.unref();
  }

  async stop(): Promise<void> {
    this.stopped = true;
    this.detector.stop();
    clearTimeout(this.handoffTimer);
    await this.store.close();
  }

  // ------------------------------------------------------------------ routing helpers

  private up(id: string): boolean {
    return id === this.id || this.detector.isUp(id);
  }

  /** Replication factor: N, but not more than there are nodes holding data. */
  n(): number {
    return Math.max(1, Math.min(this.nMax, this.membership.current.nodes.length));
  }

  private clamp(q: number | undefined, fallback: number): number {
    const v = Number.isInteger(q) && (q as number) > 0 ? (q as number) : fallback;
    return Math.min(v, this.n());
  }

  /** The node that coordinates requests for key: the first reachable node of its preference list. */
  coordinatorFor(key: string): string {
    const walk = this.membership.current.walk(key);
    return walk.find((id) => this.up(id)) ?? this.id;
  }

  /** Replicas a write goes to (with substitutes for nodes that are down) and spare nodes. */
  private plan(key: string): { counted: Target[]; spares: string[]; extras: string[]; uncovered: string[] } {
    const n = this.n();
    const walk = this.membership.current.walk(key);
    const pref = walk.slice(0, n);
    const spares = walk.slice(n).filter((id) => this.up(id));
    const counted: Target[] = [];
    const uncovered: string[] = [];
    for (const p of pref) {
      if (this.up(p)) counted.push({ id: p });
      else {
        const s = spares.shift();
        if (s) counted.push({ id: s, hintFor: p });
        else uncovered.push(p);
      }
    }
    // nodes that will be replicas after a running membership change get a copy, not counted
    const extras = this.membership.future
      .preferenceList(key, n)
      .filter((id) => !pref.includes(id) && !counted.some((c) => c.id === id) && this.up(id));
    return { counted, spares, extras, uncovered };
  }

  private withLock<T>(key: string, fn: () => Promise<T>): Promise<T> {
    const prev = this.locks.get(key) ?? Promise.resolve();
    const run = prev.then(fn, fn);
    const tail = run.catch(() => {});
    this.locks.set(key, tail);
    void tail.then(() => {
      if (this.locks.get(key) === tail) this.locks.delete(key);
    });
    return run;
  }

  // ------------------------------------------------------------------ calls to other nodes

  private urlOf(id: string): string {
    const url = this.membership.member(id)?.url ?? this.knownUrls.get(id);
    if (!url) throw new NodeDown(`unknown node ${id}`);
    return url;
  }

  async rpc(id: string, method: string, path: string, body?: unknown, timeoutMs = this.rpcTimeoutMs): Promise<{ status: number; body: any }> {
    let res: Response;
    try {
      res = await fetch(await resolveUrl(this.urlOf(id) + path), {
        method,
        headers: body === undefined ? undefined : { "content-type": "application/json" },
        body: body === undefined ? undefined : JSON.stringify(body),
        signal: AbortSignal.timeout(timeoutMs),
      });
    } catch (e) {
      this.detector.suspect(id);
      throw new NodeDown(`${id}: ${(e as Error).message}`);
    }
    const json = (await res.json().catch(() => ({}))) as any;
    if (res.status === 409) throw new StoreConflict(json.error ?? "conflict", json.current);
    if (res.status >= 500) throw new NodeDown(`${id} answered ${res.status}`);
    return { status: res.status, body: json };
  }

  /** Forwards a public request to the coordinator; returns its answer. */
  async forward(id: string, method: string, pathAndQuery: string, body: unknown): Promise<{ status: number; body: any }> {
    this.stats.forwarded++;
    let res: Response;
    try {
      res = await fetch(await resolveUrl(this.urlOf(id) + pathAndQuery), {
        method,
        headers: { "content-type": "application/json", "x-nlam-fwd": this.id },
        body: body === undefined ? undefined : JSON.stringify(body),
        signal: AbortSignal.timeout(this.rpcTimeoutMs * 6),
      });
    } catch (e) {
      this.detector.suspect(id);
      throw new NodeDown(String(e));
    }
    return { status: res.status, body: await res.json().catch(() => ({})) };
  }

  // Like forward, but returns the response as it is, so that a staged answer can be passed on line by line
  async forwardStream(id: string, method: string, pathAndQuery: string, body: unknown): Promise<Response> {
    this.stats.forwarded++;
    try {
      return await fetch(await resolveUrl(this.urlOf(id) + pathAndQuery), {
        method,
        headers: { "content-type": "application/json", "x-nlam-fwd": this.id },
        body: JSON.stringify(body),
        signal: AbortSignal.timeout(this.rpcTimeoutMs * 6),
      });
    } catch (e) {
      this.detector.suspect(id);
      throw new NodeDown(String(e));
    }
  }

  // ------------------------------------------------------------------ replica operations
  // Local calls go straight to the store; remote ones to /internal/* of the other node.

  async applyKv(key: string, stored: Stored<unknown>, hint?: string): Promise<boolean> {
    const changed = await this.store.mergeKv(key, stored);
    if (hint && hint !== this.id) {
      await this.store.addHint(key, hint);
      this.stats.hintsWritten++;
    }
    return changed;
  }

  async applyLog(key: string, b: { entries?: LogEntry[]; strict?: boolean; fence?: number; hint?: string }): Promise<number> {
    const entries = Array.isArray(b.entries) ? b.entries : [];
    let n: number;
    if (b.strict) {
      n = await this.store.appendLog(key, entries);
      if (b.fence) await this.store.mergeLog(key, [], b.fence);
    } else {
      n = await this.store.mergeLog(key, entries, b.fence ?? 0);
    }
    if (b.hint && b.hint !== this.id) {
      await this.store.addHint(key, b.hint);
      this.stats.hintsWritten++;
    }
    return n;
  }

  private async replicaGetKv(id: string, key: string): Promise<Stored<unknown> | undefined> {
    if (id === this.id) return this.store.get(key);
    const r = await this.rpc(id, "GET", `/internal/kv/${encodeURIComponent(key)}`);
    return r.status === 404 ? undefined : (r.body as Stored<unknown>);
  }

  private async replicaPutKv(id: string, key: string, stored: Stored<unknown>, hint?: string): Promise<boolean> {
    if (id === this.id) return this.applyKv(key, stored, hint);
    const r = await this.rpc(id, "POST", `/internal/kv/${encodeURIComponent(key)}`, { stored, hint });
    return Boolean(r.body.changed);
  }

  private async replicaLog(id: string, key: string, b: { entries?: LogEntry[]; strict?: boolean; fence?: number; hint?: string }): Promise<number> {
    if (id === this.id) return this.applyLog(key, b);
    const r = await this.rpc(id, "POST", `/internal/log/${encodeURIComponent(key)}`, b);
    return Number(r.body.appended ?? 0);
  }

  private async replicaReadLog(id: string, key: string, from: number): Promise<LogRead> {
    if (id === this.id) return this.store.readLog(key, from);
    return (await this.rpc(id, "GET", `/internal/log/${encodeURIComponent(key)}?from=${from}`)).body as LogRead;
  }

  private async replicaDeleteLog(id: string, key: string): Promise<void> {
    if (id === this.id) return this.store.deleteLog(key);
    await this.rpc(id, "DELETE", `/internal/log/${encodeURIComponent(key)}`);
  }

  // ------------------------------------------------------------------ quorum machinery

  /**
   * Sends a write to the replicas of key and resolves after w acknowledgements. A replica that
   * fails is replaced by the next spare node with a hint. A conflict (409) from any replica
   * fails the write: with R + W > N at least one replica of every write quorum has seen the
   * newest fence, so a fenced-off writer cannot collect W acknowledgements.
   * A replica that missed the write and could not be replaced (no spare node left) gets a hint
   * on this node, if this node holds a copy: the hand-off loop sends it the key once it is back.
   */
  private replicate<T>(
    key: string,
    w: number,
    send: (t: Target) => Promise<T>,
    sendExtra: (id: string) => Promise<unknown>,
    stage?: { d: number; resolve: () => void; reject: (e: Error) => void },
  ): Promise<T[]> {
    return new Promise((resolve, reject) => {
      const need = Math.max(w, stage?.d ?? w);
      let acks = 0;
      let failed = false;
      const { counted, spares, extras, uncovered } = this.plan(key);
      const missed = [...uncovered];
      const holdsCopy = counted.some((t) => t.id === this.id);
      let settled = false;
      const settle = () => {
        if (settled || pending > 0) return;
        settled = true;
        if (stage && acks < need) stage.reject(new Unavailable(`only ${acks} of ${need} replicas stored ${key}`));
        if (holdsCopy) for (const id of new Set(missed)) if (id !== this.id) void this.store.addHint(key, id).catch(() => {});
      };
      if (counted.length + spares.length < w) {
        reject(new Unavailable(`only ${counted.length + spares.length} replicas reachable, W=${w}`));
        return;
      }
      const results: T[] = [];
      let pending = 0;
      let done = false;
      const launch = (t: Target) => {
        pending++;
        send(t).then(
          (r) => {
            pending--;
            if (++acks === need) stage?.resolve();
            if (!done) {
              results.push(r);
              if (results.length >= w) {
                done = true;
                resolve(results);
              }
            }
            settle();
          },
          (e) => {
            pending--;
            if (e instanceof StoreConflict) {
              stage?.reject(e);
              if (!done) {
                done = true;
                failed = true;
                reject(e);
              }
              settle();
              return;
            }
            const s = failed || acks >= need ? undefined : spares.shift();
            if (s) launch({ id: s, hintFor: t.hintFor ?? t.id });
            else {
              missed.push(t.hintFor ?? t.id);
              if (!done && results.length + pending < w) {
                done = true;
                failed = true;
                reject(new Unavailable(`write quorum W=${w} not reached for ${key}`));
              }
            }
            settle();
          },
        );
      };
      counted.forEach(launch);
      for (const id of extras) void sendExtra(id).catch(() => {});
    });
  }

  /** Reads from replicas of key and resolves after r answers; onAll gets every answer for read repair. */
  private quorumRead<T>(key: string, r: number, fetchOne: (id: string) => Promise<T>, onAll: (all: { id: string; value: T }[]) => void): Promise<{ id: string; value: T }[]> {
    return new Promise((resolve, reject) => {
      const n = this.n();
      const candidates = this.membership.current.walk(key).filter((id) => this.up(id));
      const targets = candidates.slice(0, n);
      const spares = candidates.slice(n);
      if (targets.length + spares.length < r) {
        reject(new Unavailable(`only ${targets.length + spares.length} replicas reachable, R=${r}`));
        return;
      }
      const answers: { id: string; value: T }[] = [];
      let pending = 0;
      let done = false;
      const finishAll = () => {
        if (pending === 0) onAll(answers);
      };
      const launch = (id: string) => {
        pending++;
        fetchOne(id).then(
          (value) => {
            pending--;
            answers.push({ id, value });
            if (!done && answers.length >= r) {
              done = true;
              resolve([...answers]);
            }
            finishAll();
          },
          () => {
            pending--;
            const s = spares.shift();
            if (s) launch(s);
            else if (!done && answers.length + pending < r) {
              done = true;
              reject(new Unavailable(`read quorum R=${r} not reached for ${key}`));
            }
            finishAll();
          },
        );
      };
      targets.forEach(launch);
    });
  }

  // ------------------------------------------------------------------ coordinated operations

  async get(key: string, r?: number): Promise<Stored<unknown> | undefined> {
    const answers = await this.quorumRead(key, this.clamp(r, 2), (id) => this.replicaGetKv(id, key), (all) => this.repairKv(key, all));
    return newest(answers.map((a) => a.value));
  }

  private repairKv(key: string, all: { id: string; value: Stored<unknown> | undefined }[]): void {
    const best = newest(all.map((a) => a.value));
    if (!best) return;
    for (const a of all) {
      if (!a.value || compareVersion(best.version, a.value.version) > 0) {
        this.stats.readRepairs++;
        void this.replicaPutKv(a.id, key, best).catch(() => {});
      }
    }
  }

  async put(key: string, value: unknown, expected: Version | null | undefined, epoch: number | undefined, w?: number): Promise<Version> {
    const wq = this.clamp(w, 2);
    return this.withLock(key, async () => {
      // read quorum that overlaps every write quorum: R = N - W + 1
      const cur = await this.get(key, this.n() - wq + 1);
      const version = nextVersion(cur, value, expected, epoch);
      const stored = { value, version };
      await this.replicate(key, wq, (t) => this.replicaPutKv(t.id, key, stored, t.hintFor), (id) => this.replicaPutKv(id, key, stored));
      return version;
    });
  }

  async delete(key: string, w?: number): Promise<void> {
    const wq = this.clamp(w, 2);
    await this.withLock(key, async () => {
      const cur = await this.get(key, this.n() - wq + 1);
      if (!cur || cur.value === null) return;
      const tomb = { value: null, version: { epoch: cur.version.epoch, counter: cur.version.counter + 1 } };
      await this.replicate(key, wq, (t) => this.replicaPutKv(t.id, key, tomb, t.hintFor), (id) => this.replicaPutKv(id, key, tomb));
    });
  }

  /** Returns how many entries were new (max over the acknowledging replicas). */
  async appendLog(key: string, entries: LogEntry[], w?: number): Promise<number> {
    const results = await this.replicate(
      key,
      this.clamp(w, 2),
      (t) => this.replicaLog(t.id, key, { entries, strict: true, hint: t.hintFor }),
      (id) => this.replicaLog(id, key, { entries }),
    );
    return Math.max(0, ...results);
  }

  // Resolves after w replicas; `durable` settles once d replicas have the entries (or cannot get them)
  async appendLogStaged(key: string, entries: LogEntry[], w: number, d: number): Promise<{ appended: number; durable: Promise<void> }> {
    let stage!: { d: number; resolve: () => void; reject: (e: Error) => void };
    const durable = new Promise<void>((resolve, reject) => (stage = { d: this.clamp(d, 2), resolve, reject }));
    durable.catch(() => this.stats.undurable++);
    const results = await this.replicate(
      key,
      this.clamp(w, 1),
      (t) => this.replicaLog(t.id, key, { entries, strict: true, hint: t.hintFor }),
      (id) => this.replicaLog(id, key, { entries }),
      stage,
    );
    return { appended: Math.max(0, ...results), durable };
  }

  async readLog(key: string, fromSeq = 1, r?: number): Promise<LogRead> {
    const answers = await this.quorumRead(
      key,
      this.clamp(r, 2),
      (id) => this.replicaReadLog(id, key, fromSeq),
      (all) => this.repairLog(key, all),
    );
    return mergeLogs(answers.map((a) => a.value));
  }

  private repairLog(key: string, all: { id: string; value: LogRead }[]): void {
    const merged = mergeLogs(all.map((a) => a.value));
    for (const a of all) {
      const have = new Map(a.value.entries.map((e) => [e.seq, e.epoch]));
      const missing = merged.entries.filter((e) => !have.has(e.seq) || have.get(e.seq)! < e.epoch);
      if (missing.length || a.value.fence < merged.fence) {
        this.stats.readRepairs++;
        void this.replicaLog(a.id, key, { entries: missing, fence: merged.fence }).catch(() => {});
      }
    }
  }

  async fenceLog(key: string, epoch: number, w?: number): Promise<number> {
    if (!Number.isInteger(epoch)) throw new StoreConflict("invalid_epoch");
    await this.replicate(
      key,
      this.clamp(w, 2),
      (t) => this.replicaLog(t.id, key, { fence: epoch, hint: t.hintFor }),
      (id) => this.replicaLog(id, key, { fence: epoch }),
    );
    return epoch;
  }

  async deleteLog(key: string, w?: number): Promise<void> {
    await this.replicate(key, this.clamp(w, 2), (t) => this.replicaDeleteLog(t.id, key), (id) => this.replicaDeleteLog(id, key));
  }

  // ------------------------------------------------------------------ background work

  /** Pings all members; adopts newer membership views and pushes ours to nodes that are behind. */
  private async pingAll(): Promise<void> {
    const mine = this.membership.view;
    await Promise.all(
      mine.members
        .filter((m) => m.id !== this.id)
        .map(async (m) => {
          try {
            const r = await this.rpc(m.id, "GET", "/internal/ping");
            this.detector.report(m.id, true);
            const theirs = Number(r.body.version ?? 0);
            if (theirs > this.membership.view.version) {
              const v = await this.rpc(m.id, "GET", "/internal/membership");
              await this.adopt(v.body as MembershipView);
            } else if (theirs < this.membership.view.version) {
              await this.rpc(m.id, "POST", "/internal/membership", this.membership.view);
            }
          } catch {
            this.detector.report(m.id, false);
          }
        }),
    );
  }

  async adopt(v: MembershipView): Promise<boolean> {
    const changed = await this.membership.adopt(v);
    if (changed) for (const m of v.members) this.knownUrls.set(m.id, m.url);
    return changed;
  }

  /** Full state of a key on this node (value and/or log), for hand-off and rebalancing. */
  private async pushKey(target: string, key: string): Promise<{ changed: boolean; bytes: number }> {
    let changed = false;
    let bytes = 0;
    const kv = this.store.get(key);
    if (kv) {
      changed = (await this.replicaPutKv(target, key, kv)) || changed;
      bytes += JSON.stringify(kv).length;
    }
    if (this.store.engine.hasLog(key)) {
      const log = this.store.readLog(key);
      changed = (await this.replicaLog(target, key, { entries: log.entries, fence: log.fence })) > 0 || changed;
      bytes += JSON.stringify(log).length;
    }
    return { changed, bytes };
  }

  /** Hinted hand-off: deliver data held for nodes that are reachable again. */
  async handoff(): Promise<void> {
    for (const [key, targets] of [...this.store.engine.hints]) {
      for (const target of [...targets]) {
        if (!this.membership.member(target)) {
          await this.store.removeHint(key, target); // node left the cluster; rebalancing moved its data
          continue;
        }
        if (!this.detector.isUp(target)) continue;
        try {
          await this.pushKey(target, key);
          await this.store.removeHint(key, target);
          this.stats.hintsDelivered++;
        } catch {
          /* still not reachable; next round */
        }
      }
      if (!this.store.engine.hints.has(key) && !this.isReplica(key)) {
        await this.store.drop(key);
        this.stats.dropped++;
      }
    }
  }

  private isReplica(key: string): boolean {
    const n = this.n();
    return this.membership.current.preferenceList(key, n).includes(this.id) || this.membership.future.preferenceList(key, n).includes(this.id);
  }

  /** Copies every local key to the nodes that will be its replicas after the running change. */
  async rebalance(): Promise<{ moved: number; bytes: number; failed: number }> {
    const n = this.n();
    const { kv, logs } = this.store.engine.keys();
    let moved = 0;
    let bytes = 0;
    let failed = 0;
    for (const key of new Set([...kv, ...logs])) {
      const now = this.membership.current.preferenceList(key, n);
      const later = this.membership.future.preferenceList(key, Math.max(1, Math.min(this.nMax, this.membership.future.nodes.length)));
      for (const target of later) {
        if (target === this.id || now.includes(target)) continue;
        try {
          const r = await this.pushKey(target, key);
          if (r.changed) {
            moved++;
            bytes += r.bytes;
          }
        } catch {
          failed++;
        }
      }
    }
    this.stats.movedKeys += moved;
    this.stats.movedBytes += bytes;
    return { moved, bytes, failed };
  }

  /** Drops keys this node no longer replicates (after a membership change took effect). */
  async cleanup(): Promise<number> {
    const { kv, logs } = this.store.engine.keys();
    let dropped = 0;
    for (const key of new Set([...kv, ...logs])) {
      if (!this.isReplica(key) && !this.store.engine.hints.has(key)) {
        await this.store.drop(key);
        dropped++;
      }
    }
    this.stats.dropped += dropped;
    return dropped;
  }

  // ------------------------------------------------------------------ membership changes

  private async broadcast(view: MembershipView, extra: Member[] = []): Promise<void> {
    const targets = [...view.members, ...extra].filter((m) => m.id !== this.id);
    await Promise.all(targets.map((m) => this.rpc(m.id, "POST", "/internal/membership", view).catch(() => {})));
  }

  private async onAll<T>(members: Member[], fn: (m: Member) => Promise<T>): Promise<(T | undefined)[]> {
    return Promise.all(members.map((m) => fn(m).catch(() => undefined)));
  }

  private async rebalanceAll(): Promise<{ moved: number; bytes: number; failed: number }> {
    const sum = { moved: 0, bytes: 0, failed: 0 };
    const res = await this.onAll(this.membership.view.members, async (m) =>
      m.id === this.id ? this.rebalance() : ((await this.rpc(m.id, "POST", "/internal/rebalance", {}, 120_000)).body as typeof sum),
    );
    for (const r of res) {
      if (!r) continue;
      sum.moved += r.moved;
      sum.bytes += r.bytes;
      sum.failed += r.failed;
    }
    return sum;
  }

  private async cleanupAll(members: Member[]): Promise<number> {
    const res = await this.onAll(members, async (m) =>
      m.id === this.id ? this.cleanup() : Number((await this.rpc(m.id, "POST", "/internal/cleanup", {}, 120_000)).body.dropped ?? 0),
    );
    return res.reduce<number>((s, x) => s + (x ?? 0), 0);
  }

  /** Adds a node: joining -> copy keys -> active -> others drop what they no longer own. */
  join(id: string, url: string): Promise<{ moved: number; bytes: number; failed: number; dropped: number; version: number }> {
    const run = this.adminLock.then(async () => {
      if (this.membership.member(id)) throw new StoreConflict("already_member");
      this.knownUrls.set(id, url.replace(/\/$/, ""));
      // the new node must be running and answer under its id; otherwise a typo would add a
      // node that does not exist and gets ring segments that are then always written to spares
      let answer: string | undefined;
      try {
        answer = (await this.rpc(id, "GET", "/internal/ping")).body.id;
      } catch {
        this.knownUrls.delete(id);
        throw new StoreConflict("node_unreachable", { id, url });
      }
      if (answer !== id) {
        this.knownUrls.delete(id);
        throw new StoreConflict("wrong_node", { id, url, answeredAs: answer });
      }
      this.detector.report(id, true);
      await this.broadcast(await this.membership.change((ms) => [...ms, { id, url: url.replace(/\/$/, ""), state: "joining" }]));
      const moved = await this.rebalanceAll();
      const view = await this.membership.change((ms) => ms.map((m) => (m.id === id ? { ...m, state: "active" as const } : m)));
      await this.broadcast(view);
      const dropped = await this.cleanupAll(view.members);
      return { ...moved, dropped, version: view.version };
    });
    this.adminLock = run.catch(() => {});
    return run;
  }

  /** Removes a node: leaving -> copy its keys to the new replicas -> removed -> cleanup. */
  leave(id: string): Promise<{ moved: number; bytes: number; failed: number; dropped: number; version: number }> {
    const run = this.adminLock.then(async () => {
      const leaving = this.membership.member(id);
      if (!leaving) throw new StoreConflict("not_a_member");
      if (this.membership.view.members.length <= 1) throw new StoreConflict("last_member");
      await this.broadcast(await this.membership.change((ms) => ms.map((m) => (m.id === id ? { ...m, state: "leaving" as const } : m))));
      const moved = await this.rebalanceAll();
      const view = await this.membership.change((ms) => ms.filter((m) => m.id !== id));
      await this.broadcast(view, [leaving]);
      // the leaving node is no member of the new view: its cleanup drops everything it holds
      const dropped = await this.cleanupAll([...view.members, leaving]);
      return { ...moved, dropped, version: view.version };
    });
    this.adminLock = run.catch(() => {});
    return run;
  }

  status() {
    return {
      node: this.id,
      version: this.membership.view.version,
      members: this.membership.view.members,
      down: this.detector.downNodes().filter((id) => this.membership.member(id)),
      n: this.n(),
      keys: this.store.engine.keyCount(),
      hints: [...this.store.engine.hints.values()].reduce((s, t) => s + t.size, 0),
      stats: this.stats,
      fault: this.fault,
    };
  }

  metrics(): string {
    const s = this.stats;
    const c = (name: string, help: string, value: number): Sample => ({ name: `nlam_store_${name}_total`, type: "counter", help, value });
    const g = (name: string, help: string, value: number): Sample => ({ name: `nlam_store_${name}`, type: "gauge", help, value });
    const st = this.status();
    return renderMetrics(
      { node: this.id },
      [
        c("requests", "Requests coordinated by this node", s.requests),
        c("unavailable", "Requests that missed their quorum", s.unavailable),
        c("undurable", "Staged appends that did not reach the second stage", s.undurable),
        c("forwarded", "Requests forwarded to the coordinator", s.forwarded),
        c("hints_written", "Hints taken over for other nodes", s.hintsWritten),
        c("hints_delivered", "Hints delivered", s.hintsDelivered),
        c("read_repairs", "Replicas repaired after a read", s.readRepairs),
        c("moved_keys", "Keys copied in membership changes", s.movedKeys),
        c("moved_bytes", "Bytes copied in membership changes", s.movedBytes),
        c("wal_flushes", "Flushes of the write-ahead log", this.store.wal.stats.flushes),
        c("wal_records", "Records in the write-ahead log", this.store.wal.stats.records),
        g("keys", "Keys and logs on this node", st.keys),
        g("hints", "Hints waiting for delivery", st.hints),
        g("members", "Members of the ring", st.members.length),
        g("members_down", "Members this node regards as down", st.down.length),
      ],
      [this.requestMs],
    );
  }

  /** Applied to incoming internal requests (tests and experiments). */
  async injectFault(): Promise<"drop" | "ok"> {
    if (this.fault.dropRate > 0 && Math.random() < this.fault.dropRate) return "drop";
    if (this.fault.delayMs > 0) await sleep(this.fault.delayMs);
    return "ok";
  }
}

/** Newest of several replica answers (tombstones included). */
export function newest(values: (Stored<unknown> | undefined)[]): Stored<unknown> | undefined {
  let best: Stored<unknown> | undefined;
  for (const v of values) if (v && (!best || compareVersion(v.version, best.version) > 0)) best = v;
  return best;
}

/** Union of several replica logs; per seq the entry with the higher epoch wins. */
export function mergeLogs(reads: LogRead[]): LogRead {
  const bySeq = new Map<number, LogEntry>();
  let fence = 0;
  for (const r of reads) {
    fence = Math.max(fence, r.fence);
    for (const e of r.entries) {
      const cur = bySeq.get(e.seq);
      if (!cur || e.epoch > cur.epoch) bySeq.set(e.seq, e);
    }
  }
  return { entries: [...bySeq.values()].sort((a, b) => a.seq - b.seq), fence };
}
