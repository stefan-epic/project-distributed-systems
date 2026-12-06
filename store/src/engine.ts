// In-memory state of one store node (one replica).
// Every change is first turned into a WAL record (prepare*), then applied with apply().
// The same apply() is used when the WAL is replayed after a crash, so the state after a
// restart is exactly the state before it.
//
// Two kinds of writes:
//  - strict writes come from a coordinator for a new client request (put with a version the
//    coordinator computed, log append with fence and seq checks),
//  - merges come from read repair, hinted hand-off and rebalancing; they only ever move a
//    replica forward (newer version wins, per seq the higher epoch wins) and never fail.
import type { LogEntry, LogRead, Stored, Version } from "../../shared/src/types.ts";

export type WalRecord =
  | { op: "put"; key: string; value: unknown; version: Version }
  | { op: "del"; key: string; version: Version }
  | { op: "append"; key: string; entries: LogEntry[] }
  | { op: "fence"; key: string; epoch: number }
  | { op: "dellog"; key: string }
  /** merge of log entries (replacing entries with a lower epoch) and fence */
  | { op: "mergelog"; key: string; entries: LogEntry[]; fence: number }
  /** remove a key and its log locally (this node is no longer a replica) */
  | { op: "drop"; key: string }
  /** this node holds data of key on behalf of target (hinted hand-off) */
  | { op: "hint"; key: string; target: string }
  | { op: "unhint"; key: string; target: string };

export class StoreConflict extends Error {
  readonly reason: string;
  readonly current: unknown;
  constructor(reason: string, current?: unknown) {
    super(reason);
    this.reason = reason;
    this.current = current;
  }
}

interface Log {
  entries: Map<number, LogEntry>;
  fence: number;
}

export function sameVersion(a: Version, b: Version): boolean {
  return a.epoch === b.epoch && a.counter === b.counter;
}

/** > 0 if a is newer than b. Epoch first, then counter. */
export function compareVersion(a: Version, b: Version): number {
  return a.epoch !== b.epoch ? a.epoch - b.epoch : a.counter - b.counter;
}

/** JSON with sorted object keys, used to compare entries independent of key order. */
export function canonical(v: unknown): string {
  if (v === null || typeof v !== "object") return JSON.stringify(v);
  if (Array.isArray(v)) return `[${v.map(canonical).join(",")}]`;
  const o = v as Record<string, unknown>;
  return `{${Object.keys(o)
    .filter((k) => o[k] !== undefined)
    .sort()
    .map((k) => `${JSON.stringify(k)}:${canonical(o[k])}`)
    .join(",")}}`;
}

/**
 * Checks a conditional put against the current value and returns the new version.
 * Used by the single node (MS2) and by the coordinator of a replicated key (MS3).
 */
export function nextVersion(
  cur: Stored<unknown> | undefined,
  value: unknown,
  expected: Version | null | undefined,
  epoch: number | undefined,
): Version {
  if (value === undefined || value === null) throw new StoreConflict("invalid_value");
  if (expected !== undefined) {
    if (expected === null) {
      if (cur && cur.value !== null) throw new StoreConflict("exists", cur);
    } else if (!cur || !sameVersion(cur.version, expected)) {
      throw new StoreConflict("version_mismatch", cur);
    }
  }
  const e = epoch ?? cur?.version.epoch ?? 0;
  if (cur && e < cur.version.epoch) throw new StoreConflict("stale_epoch", cur);
  return { epoch: e, counter: (cur?.version.counter ?? 0) + 1 };
}

export class Engine {
  private kv = new Map<string, Stored<unknown>>();
  private logs = new Map<string, Log>();
  /** key -> nodes this replica holds the key for (hinted hand-off) */
  readonly hints = new Map<string, Set<string>>();

  get(key: string): Stored<unknown> | undefined {
    return this.kv.get(key);
  }

  keyCount(): number {
    return this.kv.size + this.logs.size;
  }

  /** all kv keys and log keys held by this replica */
  keys(): { kv: string[]; logs: string[] } {
    return { kv: [...this.kv.keys()], logs: [...this.logs.keys()] };
  }

  hasLog(key: string): boolean {
    return this.logs.has(key);
  }

  preparePut(key: string, value: unknown, expected: Version | null | undefined, epoch: number | undefined): WalRecord {
    return { op: "put", key, value, version: nextVersion(this.kv.get(key), value, expected, epoch) };
  }

  /** Returns null if there is nothing to delete. */
  prepareDelete(key: string): WalRecord | null {
    const cur = this.kv.get(key);
    if (!cur || cur.value === null) return null;
    return { op: "del", key, version: { epoch: cur.version.epoch, counter: cur.version.counter + 1 } };
  }

  /** Merge of a value with its version (null = tombstone). Returns null if the local one is not older. */
  prepareMergeKv(key: string, s: Stored<unknown>): WalRecord | null {
    const cur = this.kv.get(key);
    if (cur && compareVersion(s.version, cur.version) <= 0) return null;
    return s.value === null ? { op: "del", key, version: s.version } : { op: "put", key, value: s.value, version: s.version };
  }

  /**
   * Strict append of new entries. Returns null if all entries are already stored (retry).
   * An entry with a lower epoch than the log's fence is rejected (fencing). A seq that holds a
   * different entry is rejected, unless the new entry has a higher epoch (the new owner
   * overwrites a partial write of a fenced-off owner).
   */
  prepareAppend(key: string, entries: LogEntry[]): WalRecord | null {
    const log = this.logs.get(key);
    const fence = log?.fence ?? 0;
    const fresh: LogEntry[] = [];
    const seen = new Set<number>();
    for (const e of entries) {
      if (!Number.isInteger(e?.seq) || e.seq < 1 || !Number.isInteger(e.epoch)) throw new StoreConflict("invalid_entry");
      if (seen.has(e.seq)) throw new StoreConflict("duplicate_seq_in_batch");
      seen.add(e.seq);
      if (e.epoch < fence) throw new StoreConflict("stale_epoch", { fence });
      const existing = log?.entries.get(e.seq);
      if (existing) {
        if (canonical(existing) === canonical(e)) continue; // same entry again: nothing to do
        if (e.epoch <= existing.epoch) throw new StoreConflict("seq_taken", existing);
      }
      fresh.push(e);
    }
    return fresh.length ? { op: "append", key, entries: fresh } : null;
  }

  /** Merge of log entries and fence. Per seq the entry with the higher epoch wins. */
  prepareMergeLog(key: string, entries: LogEntry[], fence: number): WalRecord | null {
    const log = this.logs.get(key);
    const take: LogEntry[] = [];
    for (const e of entries) {
      if (!Number.isInteger(e?.seq) || e.seq < 1 || !Number.isInteger(e.epoch)) continue;
      const existing = log?.entries.get(e.seq);
      if (!existing || e.epoch > existing.epoch) take.push(e);
    }
    const newFence = Math.max(fence || 0, log?.fence ?? 0);
    if (!take.length && newFence <= (log?.fence ?? 0)) return null;
    return { op: "mergelog", key, entries: take, fence: newFence };
  }

  /** Returns null if the fence is already at least epoch. */
  prepareFence(key: string, epoch: number): WalRecord | null {
    if (!Number.isInteger(epoch)) throw new StoreConflict("invalid_epoch");
    const fence = this.logs.get(key)?.fence ?? 0;
    return epoch > fence ? { op: "fence", key, epoch } : null;
  }

  prepareDeleteLog(key: string): WalRecord | null {
    return this.logs.has(key) ? { op: "dellog", key } : null;
  }

  prepareDrop(key: string): WalRecord | null {
    return this.kv.has(key) || this.logs.has(key) || this.hints.has(key) ? { op: "drop", key } : null;
  }

  apply(r: WalRecord): void {
    switch (r.op) {
      case "put":
        this.kv.set(r.key, { value: r.value, version: r.version });
        break;
      case "del":
        // keep a tombstone, so that a later conditional put and replicas see the deletion
        this.kv.set(r.key, { value: null, version: r.version });
        break;
      case "append":
      case "mergelog": {
        const log = this.logOf(r.key);
        for (const e of r.entries) {
          log.entries.set(e.seq, e);
          if (r.op === "append" && e.epoch > log.fence) log.fence = e.epoch;
        }
        if (r.op === "mergelog" && r.fence > log.fence) log.fence = r.fence;
        break;
      }
      case "fence": {
        const log = this.logOf(r.key);
        if (r.epoch > log.fence) log.fence = r.epoch;
        break;
      }
      case "dellog":
        this.logs.delete(r.key);
        break;
      case "drop":
        this.kv.delete(r.key);
        this.logs.delete(r.key);
        this.hints.delete(r.key);
        break;
      case "hint": {
        let s = this.hints.get(r.key);
        if (!s) this.hints.set(r.key, (s = new Set()));
        s.add(r.target);
        break;
      }
      case "unhint": {
        const s = this.hints.get(r.key);
        s?.delete(r.target);
        if (s && s.size === 0) this.hints.delete(r.key);
        break;
      }
    }
  }

  readLog(key: string, fromSeq = 1): LogRead {
    const log = this.logs.get(key);
    if (!log) return { entries: [], fence: 0 };
    const entries = [...log.entries.values()].filter((e) => e.seq >= fromSeq).sort((a, b) => a.seq - b.seq);
    return { entries, fence: log.fence };
  }

  private logOf(key: string): Log {
    let log = this.logs.get(key);
    if (!log) {
      log = { entries: new Map(), fence: 0 };
      this.logs.set(key, log);
    }
    return log;
  }
}
