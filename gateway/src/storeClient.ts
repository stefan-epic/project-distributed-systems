// HTTP client for the store (implements KvApi from shared/src/types.ts).
// Idempotent operations (reads, log appends, fence, deletes) are retried on network errors;
// a conditional put is not retried, because a lost answer could hide a successful write.
import { ConflictError, type KvApi, type LogEntry, type LogRead, type Stored, type Version } from "../../shared/src/types.ts";

export class StoreUnavailable extends Error {
  constructor(message: string) {
    super(message);
    this.name = "StoreUnavailable";
  }
}

export interface StoreClientOptions {
  timeoutMs?: number;
  retries?: number;
}

export class HttpKv implements KvApi {
  private base: string;
  private timeoutMs: number;
  private retries: number;

  constructor(baseUrl: string, opts: StoreClientOptions = {}) {
    this.base = baseUrl.replace(/\/$/, "");
    this.timeoutMs = opts.timeoutMs ?? 2000;
    this.retries = opts.retries ?? 2;
  }

  private async call(method: string, path: string, body: unknown, idempotent: boolean): Promise<{ status: number; body: any }> {
    let lastError: unknown;
    const attempts = idempotent ? this.retries + 1 : 1;
    for (let i = 0; i < attempts; i++) {
      if (i > 0) await new Promise((r) => setTimeout(r, 50 * 2 ** i));
      try {
        const res = await fetch(this.base + path, {
          method,
          headers: body === undefined ? undefined : { "content-type": "application/json" },
          body: body === undefined ? undefined : JSON.stringify(body),
          signal: AbortSignal.timeout(this.timeoutMs),
        });
        const json = (await res.json().catch(() => ({}))) as any;
        if (res.status === 409) throw new ConflictError(json.error ?? "conflict", json.current);
        if (res.status >= 500) {
          lastError = new StoreUnavailable(`store answered ${res.status}`);
          continue;
        }
        return { status: res.status, body: json };
      } catch (e) {
        if (e instanceof ConflictError) throw e;
        lastError = e;
      }
    }
    throw lastError instanceof StoreUnavailable ? lastError : new StoreUnavailable(`store not reachable: ${String(lastError)}`);
  }

  private static k(key: string): string {
    return encodeURIComponent(key);
  }

  async get<T>(key: string, r = 1): Promise<Stored<T> | undefined> {
    const res = await this.call("GET", `/kv/${HttpKv.k(key)}?r=${r}`, undefined, true);
    if (res.status === 404) return undefined;
    return res.body as Stored<T>;
  }

  async put<T>(key: string, value: T, opts: { expected?: Version | null; epoch?: number; w?: number } = {}): Promise<Version> {
    const res = await this.call(
      "PUT",
      `/kv/${HttpKv.k(key)}?w=${opts.w ?? 1}`,
      { value, expected: opts.expected, epoch: opts.epoch },
      false,
    );
    return res.body.version as Version;
  }

  async delete(key: string, w = 1): Promise<void> {
    await this.call("DELETE", `/kv/${HttpKv.k(key)}?w=${w}`, undefined, true);
  }

  async appendLog(key: string, entries: LogEntry[], w = 1): Promise<void> {
    await this.call("POST", `/log/${HttpKv.k(key)}?w=${w}`, { entries }, true);
  }

  async readLog(key: string, fromSeq = 1, r = 1): Promise<LogRead> {
    const res = await this.call("GET", `/log/${HttpKv.k(key)}?from=${fromSeq}&r=${r}`, undefined, true);
    return res.body as LogRead;
  }

  async fenceLog(key: string, epoch: number): Promise<number> {
    const res = await this.call("POST", `/log/${HttpKv.k(key)}/fence`, { epoch }, true);
    return res.body.fence as number;
  }

  async deleteLog(key: string, w = 1): Promise<void> {
    await this.call("DELETE", `/log/${HttpKv.k(key)}?w=${w}`, undefined, true);
  }
}
