// HTTP/JSON interface of a store node.
//   GET    /health
//   GET    /kv/:key                 -> 200 {value, version} | 404
//   PUT    /kv/:key   {value, expected?, epoch?} -> 200 {version} | 409 {error, current}
//   DELETE /kv/:key                 -> 200
//   POST   /log/:key  {entries}     -> 200 {appended} | 409 {error, current}
//   GET    /log/:key?from=n         -> 200 {entries, fence}
//   POST   /log/:key/fence {epoch}  -> 200 {fence}
//   DELETE /log/:key                -> 200
// The query parameters r and w are accepted on every route. With one node they have no
// effect; from MS3 on they select the read/write quorum.
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { Store, StoreConflict } from "./store.ts";
import type { WalSync } from "./wal.ts";

const MAX_BODY = 1 << 20; // 1 MiB

class HttpError extends Error {
  readonly status: number;
  constructor(status: number, message: string) {
    super(message);
    this.status = status;
  }
}

function send(res: ServerResponse, status: number, body: unknown): void {
  const data = JSON.stringify(body);
  res.writeHead(status, { "content-type": "application/json", "content-length": Buffer.byteLength(data) });
  res.end(data);
}

async function readJson(req: IncomingMessage): Promise<any> {
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const c of req) {
    size += (c as Buffer).length;
    if (size > MAX_BODY) throw new HttpError(413, "body_too_large");
    chunks.push(c as Buffer);
  }
  if (size === 0) return {};
  try {
    return JSON.parse(Buffer.concat(chunks).toString("utf8"));
  } catch {
    throw new HttpError(400, "invalid_json");
  }
}

export function createHandler(store: Store, nodeId: string) {
  return async (req: IncomingMessage, res: ServerResponse): Promise<void> => {
    try {
      const url = new URL(req.url ?? "/", "http://store");
      const parts = url.pathname.split("/").filter(Boolean).map(decodeURIComponent);
      const method = req.method ?? "GET";

      if (parts[0] === "health" && method === "GET") {
        return send(res, 200, { ok: true, node: nodeId, keys: store.engine.keyCount(), replayed: store.replayed });
      }

      if (parts[0] === "kv" && parts.length === 2) {
        const key = parts[1]!;
        if (method === "GET") {
          const s = store.get(key);
          return s ? send(res, 200, s) : send(res, 404, { error: "not_found" });
        }
        if (method === "PUT") {
          const body = await readJson(req);
          const version = await store.put(key, body.value, body.expected, body.epoch);
          return send(res, 200, { version });
        }
        if (method === "DELETE") {
          await store.delete(key);
          return send(res, 200, { ok: true });
        }
      }

      if (parts[0] === "log" && parts.length === 2) {
        const key = parts[1]!;
        if (method === "GET") {
          const from = Number(url.searchParams.get("from") ?? 1);
          return send(res, 200, store.readLog(key, Number.isFinite(from) ? from : 1));
        }
        if (method === "POST") {
          const body = await readJson(req);
          if (!Array.isArray(body.entries)) throw new HttpError(400, "entries_missing");
          const appended = await store.appendLog(key, body.entries);
          return send(res, 200, { appended });
        }
        if (method === "DELETE") {
          await store.deleteLog(key);
          return send(res, 200, { ok: true });
        }
      }

      if (parts[0] === "log" && parts.length === 3 && parts[2] === "fence" && method === "POST") {
        const body = await readJson(req);
        const fence = await store.fenceLog(parts[1]!, body.epoch);
        return send(res, 200, { fence });
      }

      send(res, 404, { error: "no_route" });
    } catch (e) {
      if (e instanceof StoreConflict) return send(res, 409, { error: e.reason, current: e.current });
      if (e instanceof HttpError) return send(res, e.status, { error: e.message });
      console.error(e);
      send(res, 500, { error: "internal" });
    }
  };
}

export interface StoreNodeOptions {
  port?: number;
  host?: string;
  dataDir: string;
  nodeId?: string;
  walSync?: WalSync;
}

export interface StoreNode {
  url: string;
  port: number;
  store: Store;
  server: Server;
  close(): Promise<void>;
}

export async function startStoreNode(opts: StoreNodeOptions): Promise<StoreNode> {
  const store = new Store({ dataDir: opts.dataDir, walSync: opts.walSync });
  await store.open();
  const server = createServer(createHandler(store, opts.nodeId ?? "store-1"));
  server.keepAliveTimeout = 30_000;
  await new Promise<void>((resolve) => server.listen(opts.port ?? 0, opts.host ?? "127.0.0.1", resolve));
  const port = (server.address() as AddressInfo).port;
  return {
    url: `http://${opts.host === "0.0.0.0" || !opts.host ? "127.0.0.1" : opts.host}:${port}`,
    port,
    store,
    server,
    async close() {
      server.closeAllConnections();
      await new Promise<void>((resolve) => server.close(() => resolve()));
      await store.close();
    },
  };
}
