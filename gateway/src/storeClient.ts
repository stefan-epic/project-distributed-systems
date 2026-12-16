// HTTP client for the store (implements KvApi from shared/src/types.ts).
// Knows several store nodes; any node accepts a request and forwards it to the key's
// coordinator. If a node does not answer, the next one is tried.
// Idempotent operations (reads, log appends, fence, deletes) are retried on network errors;
// a conditional put is tried on the next node only if the first one could not be reached at
// all, because a lost answer could hide a successful write.
import { resolveUrl, Unresolvable } from "../../shared/src/resolve.ts";
import { ConflictError, type KvApi, type LogEntry, type LogRead, type Stored, type Version } from "../../shared/src/types.ts";

export class StoreUnavailable extends Error {
  constructor(message: string) {
    super(message);
    this.name = "StoreUnavailable";
  }
}

async function* jsonLines(body: ReadableStream<Uint8Array>): AsyncGenerator<any, void> {
  const decoder = new TextDecoder();
  let buf = "";
  for await (const chunk of body) {
    buf += decoder.decode(chunk, { stream: true });
    for (let i = buf.indexOf("\n"); i >= 0; i = buf.indexOf("\n")) {
      const text = buf.slice(0, i);
      buf = buf.slice(i + 1);
      yield JSON.parse(text);
    }
  }
}

export interface StoreClientOptions {
  timeoutMs?: number;
  retries?: number;
  /** default read / write quorum for every request */
  r?: number;
  w?: number;
}

export class HttpKv implements KvApi {
  private bases: string[];
  private current = 0;
  private timeoutMs: number;
  private retries: number;
  readonly r: number;
  readonly w: number;

  /** baseUrls: one URL or several, comma-separated or as an array */
  constructor(baseUrls: string | string[], opts: StoreClientOptions = {}) {
    const list = Array.isArray(baseUrls) ? baseUrls : baseUrls.split(",");
    this.bases = list.map((u) => u.trim().replace(/\/$/, "")).filter(Boolean);
    this.timeoutMs = opts.timeoutMs ?? 2000;
    this.retries = opts.retries ?? Math.max(2, this.bases.length);
    this.r = opts.r ?? 2;
    this.w = opts.w ?? 2;
  }

  // Moves on to the next node, unless another request that failed at the same time already did
  private skip(base: string): void {
    if (this.bases[this.current % this.bases.length] === base) this.current++;
  }

  private async call(method: string, path: string, body: unknown, idempotent: boolean): Promise<{ status: number; body: any }> {
    let lastError: unknown;
    const attempts = idempotent ? this.retries + 1 : 1;
    for (let i = 0; i < attempts; i++) {
      if (i > 0) await new Promise((r) => setTimeout(r, 50 * 2 ** i));
      const base = this.bases[this.current % this.bases.length]!;
      let reached = false;
      try {
        const res = await fetch(await resolveUrl(base + path), {
          method,
          headers: body === undefined ? undefined : { "content-type": "application/json" },
          body: body === undefined ? undefined : JSON.stringify(body),
          signal: AbortSignal.timeout(this.timeoutMs),
        });
        reached = true;
        const json = (await res.json().catch(() => ({}))) as any;
        if (res.status === 409) throw new ConflictError(json.error ?? "conflict", json.current);
        if (res.status >= 500) {
          lastError = new StoreUnavailable(`store answered ${res.status}`);
          this.skip(base);
          continue;
        }
        return { status: res.status, body: json };
      } catch (e) {
        if (e instanceof ConflictError) throw e;
        lastError = e;
        this.skip(base);
        // A conditional put may only go to another node if the connection was refused: after a
        // timeout the first node may have applied it already.
        const refused = e instanceof Unresolvable || /ECONNREFUSED|ENOTFOUND|EAI_AGAIN|EHOSTUNREACH|ECONNRESET/.test(String((e as any)?.cause?.code ?? ""));
        if (!idempotent && !reached && refused && i === attempts - 1 && this.bases.length > 1) {
          return this.call(method, path, body, true);
        }
      }
    }
    throw lastError instanceof StoreUnavailable ? lastError : new StoreUnavailable(`store not reachable: ${String(lastError)}`);
  }

  private static k(key: string): string {
    return encodeURIComponent(key);
  }

  async get<T>(key: string, r = this.r): Promise<Stored<T> | undefined> {
    const res = await this.call("GET", `/kv/${HttpKv.k(key)}?r=${r}`, undefined, true);
    if (res.status === 404) return undefined;
    return res.body as Stored<T>;
  }

  async put<T>(key: string, value: T, opts: { expected?: Version | null; epoch?: number; w?: number } = {}): Promise<Version> {
    const res = await this.call(
      "PUT",
      `/kv/${HttpKv.k(key)}?w=${opts.w ?? this.w}`,
      { value, expected: opts.expected, epoch: opts.epoch },
      false,
    );
    return res.body.version as Version;
  }

  async delete(key: string, w = this.w): Promise<void> {
    await this.call("DELETE", `/kv/${HttpKv.k(key)}?w=${w}`, undefined, true);
  }

  async appendLog(key: string, entries: LogEntry[], w = this.w): Promise<void> {
    await this.call("POST", `/log/${HttpKv.k(key)}?w=${w}`, { entries }, true);
  }

  // Resolves after w replicas; `durable` resolves after d replicas and rejects if that fails or the answer breaks off
  async appendLogStaged(key: string, entries: LogEntry[], w: number, d: number): Promise<{ durable: Promise<void> }> {
    let lastError: unknown;
    for (let i = 0; i <= this.retries; i++) {
      if (i > 0) await new Promise((r) => setTimeout(r, 50 * 2 ** i));
      const base = this.bases[this.current % this.bases.length]!;
      try {
        const res = await fetch(await resolveUrl(`${base}/log/${HttpKv.k(key)}?w=${w}&d=${d}`), {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ entries }),
          signal: AbortSignal.timeout(this.timeoutMs),
        });
        if (res.status === 409) {
          const json = (await res.json().catch(() => ({}))) as any;
          throw new ConflictError(json.error ?? "conflict", json.current);
        }
        if (res.status >= 400 || !res.body) throw new StoreUnavailable(`store answered ${res.status}`);
        const lines = jsonLines(res.body);
        const first = await lines.next();
        if (first.done) throw new StoreUnavailable("store closed the answer early");
        const durable = (async () => {
          const second = await lines.next();
          if (second.done) throw new StoreUnavailable("store closed the answer before the second stage");
          if (second.value.conflict) throw new ConflictError(second.value.error ?? "conflict");
          if (!second.value.durable) throw new StoreUnavailable(second.value.error ?? "not durable");
        })();
        durable.catch(() => {});
        return { durable };
      } catch (e) {
        if (e instanceof ConflictError) throw e;
        lastError = e;
        this.skip(base);
      }
    }
    throw lastError instanceof StoreUnavailable ? lastError : new StoreUnavailable(`store not reachable: ${String(lastError)}`);
  }

  async readLog(key: string, fromSeq = 1, r = this.r): Promise<LogRead> {
    const res = await this.call("GET", `/log/${HttpKv.k(key)}?from=${fromSeq}&r=${r}`, undefined, true);
    return res.body as LogRead;
  }

  async fenceLog(key: string, epoch: number): Promise<number> {
    const res = await this.call("POST", `/log/${HttpKv.k(key)}/fence?w=${this.w}`, { epoch }, true);
    return res.body.fence as number;
  }

  async deleteLog(key: string, w = this.w): Promise<void> {
    await this.call("DELETE", `/log/${HttpKv.k(key)}?w=${w}`, undefined, true);
  }
}
