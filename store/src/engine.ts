// In-memory state of one store node.
// Every change is first turned into a WAL record (prepare*), then applied with apply().
// The same apply() is used when the WAL is replayed after a crash, so the state after a
// restart is exactly the state before it.
import type { LogEntry, LogRead, Stored, Version } from "../../shared/src/types.ts";

export type WalRecord =
  | { op: "put"; key: string; value: unknown; version: Version }
  | { op: "del"; key: string; version: Version }
  | { op: "append"; key: string; entries: LogEntry[] }
  | { op: "fence"; key: string; epoch: number }
  | { op: "dellog"; key: string };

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

export class Engine {
  private kv = new Map<string, Stored<unknown>>();
  private logs = new Map<string, Log>();

  get(key: string): Stored<unknown> | undefined {
    return this.kv.get(key);
  }

  keyCount(): number {
    return this.kv.size + this.logs.size;
  }

  preparePut(key: string, value: unknown, expected: Version | null | undefined, epoch: number | undefined): WalRecord {
    if (value === undefined || value === null) throw new StoreConflict("invalid_value");
    const cur = this.kv.get(key);
    if (expected !== undefined) {
      if (expected === null) {
        if (cur && cur.value !== null) throw new StoreConflict("exists", cur);
      } else if (!cur || !sameVersion(cur.version, expected)) {
        throw new StoreConflict("version_mismatch", cur);
      }
    }
    const e = epoch ?? cur?.version.epoch ?? 0;
    if (cur && e < cur.version.epoch) throw new StoreConflict("stale_epoch", cur);
    return { op: "put", key, value, version: { epoch: e, counter: (cur?.version.counter ?? 0) + 1 } };
  }

  /** Returns null if there is nothing to delete. */
  prepareDelete(key: string): WalRecord | null {
    const cur = this.kv.get(key);
    if (!cur || cur.value === null) return null;
    return { op: "del", key, version: { epoch: cur.version.epoch, counter: cur.version.counter + 1 } };
  }

  /** Returns null if all entries are already stored (idempotent retry). */
  prepareAppend(key: string, entries: LogEntry[]): WalRecord | null {
    const log = this.logs.get(key);
    const fence = log?.fence ?? 0;
    const fresh: LogEntry[] = [];
    const seen = new Set<number>();
    for (const e of entries) {
      if (!Number.isInteger(e?.seq) || e.seq < 1 || !Number.isInteger(e.epoch)) throw new StoreConflict("invalid_entry");
      if (seen.has(e.seq)) throw new StoreConflict("duplicate_seq_in_batch");
      seen.add(e.seq);
      const existing = log?.entries.get(e.seq);
      if (existing) {
        if (canonical(existing) !== canonical(e)) throw new StoreConflict("seq_taken", existing);
        continue; // same entry again: nothing to do
      }
      if (e.epoch < fence) throw new StoreConflict("stale_epoch", { fence });
      fresh.push(e);
    }
    return fresh.length ? { op: "append", key, entries: fresh } : null;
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

  apply(r: WalRecord): void {
    switch (r.op) {
      case "put":
        this.kv.set(r.key, { value: r.value, version: r.version });
        break;
      case "del":
        // keep a tombstone, so that a later conditional put sees the deletion
        this.kv.set(r.key, { value: null, version: r.version });
        break;
      case "append": {
        const log = this.logOf(r.key);
        for (const e of r.entries) {
          log.entries.set(e.seq, e);
          if (e.epoch > log.fence) log.fence = e.epoch;
        }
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
