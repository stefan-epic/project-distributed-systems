// One store node: engine (memory) + write-ahead log (disk).
// Each operation is checked and applied to memory in one synchronous step (Node runs one
// thread, so no other request can interleave), then written to the WAL. The caller gets
// the answer only after the WAL write, so an acknowledged write survives a crash.
import { join } from "node:path";
import { Engine, StoreConflict, type WalRecord } from "./engine.ts";
import { Wal, type WalSync } from "./wal.ts";
import type { LogEntry, LogRead, Stored, Version } from "../../shared/src/types.ts";

export { StoreConflict };

export interface StoreOptions {
  dataDir: string;
  walSync?: WalSync;
  /** called when the WAL cannot be written; default: exit the process (fail-stop) */
  onFatal?: (e: Error) => void;
}

export class Store {
  readonly engine = new Engine();
  readonly wal: Wal;
  private onFatal: (e: Error) => void;
  private closed = false;
  replayed = { records: 0, truncatedBytes: 0 };

  constructor(opts: StoreOptions) {
    this.wal = new Wal(join(opts.dataDir, "store.wal"), opts.walSync ?? "fsync");
    this.onFatal =
      opts.onFatal ??
      ((e) => {
        // Memory may now contain a write that is not on disk. Stop, so that the restart
        // rebuilds the state from the WAL instead of serving data that could vanish.
        console.error("WAL write failed, stopping:", e);
        process.exit(1);
      });
  }

  async open(): Promise<void> {
    const { records, truncatedBytes } = await this.wal.open();
    for (const r of records) this.engine.apply(r);
    this.replayed = { records: records.length, truncatedBytes };
  }

  private async commit(r: WalRecord | null): Promise<void> {
    if (!r) return;
    if (this.closed) throw new Error("store is closed");
    this.engine.apply(r);
    try {
      await this.wal.append(r);
    } catch (e) {
      this.onFatal(e as Error);
      throw e;
    }
  }

  get(key: string): Stored<unknown> | undefined {
    return this.engine.get(key);
  }

  async put(key: string, value: unknown, expected?: Version | null, epoch?: number): Promise<Version> {
    const r = this.engine.preparePut(key, value, expected, epoch);
    await this.commit(r);
    return (r as Extract<WalRecord, { op: "put" }>).version;
  }

  async delete(key: string): Promise<void> {
    await this.commit(this.engine.prepareDelete(key));
  }

  /** Returns how many entries were new (0 = retry of an append that is already stored). */
  async appendLog(key: string, entries: LogEntry[]): Promise<number> {
    const r = this.engine.prepareAppend(key, entries);
    await this.commit(r);
    return r && r.op === "append" ? r.entries.length : 0;
  }

  readLog(key: string, fromSeq?: number): LogRead {
    return this.engine.readLog(key, fromSeq);
  }

  async fenceLog(key: string, epoch: number): Promise<number> {
    await this.commit(this.engine.prepareFence(key, epoch));
    return this.engine.readLog(key, Number.MAX_SAFE_INTEGER).fence;
  }

  async deleteLog(key: string): Promise<void> {
    await this.commit(this.engine.prepareDeleteLog(key));
  }

  // ---- replica operations (MS3) ----

  /** Merges a value with its version; returns true if the local replica changed. */
  async mergeKv(key: string, s: Stored<unknown>): Promise<boolean> {
    const r = this.engine.prepareMergeKv(key, s);
    await this.commit(r);
    return r !== null;
  }

  /** Merges log entries and fence; returns the number of entries taken over. */
  async mergeLog(key: string, entries: LogEntry[], fence: number): Promise<number> {
    const r = this.engine.prepareMergeLog(key, entries, fence);
    await this.commit(r);
    return r && r.op === "mergelog" ? r.entries.length : 0;
  }

  /** Removes a key and its log from this replica only. */
  async drop(key: string): Promise<void> {
    await this.commit(this.engine.prepareDrop(key));
  }

  async addHint(key: string, target: string): Promise<void> {
    if (this.engine.hints.get(key)?.has(target)) return;
    await this.commit({ op: "hint", key, target });
  }

  async removeHint(key: string, target: string): Promise<void> {
    if (!this.engine.hints.get(key)?.has(target)) return;
    await this.commit({ op: "unhint", key, target });
  }

  close(): Promise<void> {
    this.closed = true;
    return this.wal.close();
  }
}
