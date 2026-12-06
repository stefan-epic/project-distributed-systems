// Write-ahead log: one JSON record per line.
// Group commit: records that arrive while a write is in progress are collected and written
// together with one fsync, so many concurrent requests share the cost of one disk flush.
import { open, readFile, truncate, mkdir, type FileHandle } from "node:fs/promises";
import { dirname } from "node:path";
import type { WalRecord } from "./engine.ts";

/** fsync: a write is confirmed only after fsync. none: after the write() call (OS cache). */
export type WalSync = "fsync" | "none";

export interface ReplayResult {
  records: WalRecord[];
  /** bytes of an incomplete last line that were cut off (crash during a write) */
  truncatedBytes: number;
}

interface Pending {
  line: string;
  resolve: () => void;
  reject: (e: Error) => void;
}

export class Wal {
  private fh: FileHandle | undefined;
  private queue: Pending[] = [];
  private flushing = false;
  readonly path: string;
  readonly sync: WalSync;
  /** number of flushes and records written (for tests and metrics) */
  stats = { flushes: 0, records: 0 };

  constructor(path: string, sync: WalSync = "fsync") {
    this.path = path;
    this.sync = sync;
  }

  /** Reads all complete records, cuts off a broken last line and opens the file for appending. */
  async open(): Promise<ReplayResult> {
    await mkdir(dirname(this.path), { recursive: true });
    let buf: Buffer;
    try {
      buf = await readFile(this.path);
    } catch (e) {
      if ((e as NodeJS.ErrnoException).code !== "ENOENT") throw e;
      buf = Buffer.alloc(0);
    }
    const records: WalRecord[] = [];
    let valid = 0; // byte offset after the last complete record
    let start = 0;
    while (start < buf.length) {
      const nl = buf.indexOf(0x0a, start);
      if (nl === -1) break; // last line without newline: incomplete write
      const line = buf.subarray(start, nl).toString("utf8");
      if (line.trim() !== "") {
        try {
          records.push(JSON.parse(line) as WalRecord);
        } catch {
          // A broken line in the middle means the file was changed by hand or the disk is damaged.
          // Starting with a part of the data could silently lose acknowledged writes.
          if (nl + 1 < buf.length) throw new Error(`WAL ${this.path} is corrupt at byte ${start}`);
          break; // broken last line: treat like an incomplete write
        }
      }
      valid = nl + 1;
      start = nl + 1;
    }
    const truncatedBytes = buf.length - valid;
    if (truncatedBytes > 0) await truncate(this.path, valid);
    this.fh = await open(this.path, "a");
    return { records, truncatedBytes };
  }

  /** Resolves when the record is on disk (according to the sync mode). */
  append(record: WalRecord): Promise<void> {
    if (!this.fh) return Promise.reject(new Error("WAL is not open"));
    return new Promise((resolve, reject) => {
      this.queue.push({ line: JSON.stringify(record) + "\n", resolve, reject });
      if (!this.flushing) void this.flush();
    });
  }

  private async flush(): Promise<void> {
    this.flushing = true;
    while (this.queue.length) {
      const batch = this.queue;
      this.queue = [];
      try {
        await this.fh!.write(batch.map((p) => p.line).join(""));
        if (this.sync === "fsync") await this.fh!.datasync();
        this.stats.flushes++;
        this.stats.records += batch.length;
        batch.forEach((p) => p.resolve());
      } catch (e) {
        batch.forEach((p) => p.reject(e as Error));
      }
    }
    this.flushing = false;
  }

  async close(): Promise<void> {
    while (this.flushing || this.queue.length) await new Promise((r) => setTimeout(r, 1));
    await this.fh?.close();
    this.fh = undefined;
  }
}
