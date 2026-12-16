// HTTP/JSON interface of a store node.
//
// Public (used by gateways; any node accepts them and forwards to the key's coordinator):
//   GET    /health, /metrics
//   GET    /kv/:key?r=                       -> 200 {value, version} | 404
//   PUT    /kv/:key?w=  {value, expected?, epoch?} -> 200 {version} | 409 {error, current}
//   DELETE /kv/:key?w=                       -> 200
//   POST   /log/:key?w= {entries}            -> 200 {appended} | 409 {error, current}
//   POST   /log/:key?w=&d= {entries}         -> 200, two JSON lines: {appended} after w replicas,
//                                               {durable: true | false, error?} after d replicas
//   GET    /log/:key?from=&r=                -> 200 {entries, fence}
//   POST   /log/:key/fence?w= {epoch}        -> 200 {fence}
//   DELETE /log/:key?w=                      -> 200
//   (503 {error: "unavailable"} if the quorum cannot be reached)
// Internal (node to node): /internal/ping, /internal/membership, /internal/kv/:key,
//   /internal/log/:key, /internal/rebalance, /internal/cleanup
// Admin: POST /admin/join {id, url}, POST /admin/leave {id}, POST /admin/fault {delayMs, dropRate},
//   GET /admin/status
import { Readable } from "node:stream";
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { Cluster, Unavailable, type ClusterOptions } from "./cluster.ts";
import { StoreConflict, type Store } from "./store.ts";
import type { Member } from "./membership.ts";
import type { WalSync } from "./wal.ts";

const MAX_BODY = 8 << 20; // 8 MiB (rebalancing sends whole logs)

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

const line = (o: unknown) => JSON.stringify(o) + "\n";

const q = (url: URL, name: string): number | undefined => {
  const v = url.searchParams.get(name);
  return v === null ? undefined : Number(v);
};

export function createHandler(cluster: Cluster) {
  return async (req: IncomingMessage, res: ServerResponse): Promise<void> => {
    try {
      const url = new URL(req.url ?? "/", "http://store");
      const parts = url.pathname.split("/").filter(Boolean).map(decodeURIComponent);
      const method = req.method ?? "GET";
      const store = cluster.store;

      if (parts[0] === "health" && method === "GET") {
        return send(res, 200, {
          ok: true,
          node: cluster.id,
          keys: store.engine.keyCount(),
          replayed: store.replayed,
          version: cluster.membership.view.version,
        });
      }

      if (parts[0] === "metrics" && method === "GET") {
        res.writeHead(200, { "content-type": "text/plain; version=0.0.4" });
        res.end(cluster.metrics());
        return;
      }

      // ---------------- internal (node to node)
      if (parts[0] === "internal") {
        if ((await cluster.injectFault()) === "drop") {
          req.socket.destroy();
          return;
        }
        const key = parts[2];
        if (parts[1] === "ping") return send(res, 200, { id: cluster.id, version: cluster.membership.view.version });
        if (parts[1] === "membership") {
          if (method === "GET") return send(res, 200, cluster.membership.view);
          const changed = await cluster.adopt(await readJson(req));
          return send(res, 200, { changed, version: cluster.membership.view.version });
        }
        if (parts[1] === "kv" && key !== undefined) {
          if (method === "GET") {
            const s = store.get(key);
            return s ? send(res, 200, s) : send(res, 404, { error: "not_found" });
          }
          const body = await readJson(req);
          return send(res, 200, { changed: await cluster.applyKv(key, body.stored, body.hint) });
        }
        if (parts[1] === "log" && key !== undefined) {
          if (method === "GET") return send(res, 200, store.readLog(key, q(url, "from") ?? 1));
          if (method === "DELETE") {
            await store.deleteLog(key);
            return send(res, 200, { ok: true });
          }
          return send(res, 200, { appended: await cluster.applyLog(key, await readJson(req)) });
        }
        if (parts[1] === "rebalance") return send(res, 200, await cluster.rebalance());
        if (parts[1] === "cleanup") return send(res, 200, { dropped: await cluster.cleanup() });
        return send(res, 404, { error: "no_route" });
      }

      // ---------------- admin
      if (parts[0] === "admin") {
        if (parts[1] === "status" && method === "GET") return send(res, 200, cluster.status());
        const body = await readJson(req);
        if (parts[1] === "join" && method === "POST") return send(res, 200, await cluster.join(String(body.id), String(body.url)));
        if (parts[1] === "leave" && method === "POST") return send(res, 200, await cluster.leave(String(body.id)));
        if (parts[1] === "fault" && method === "POST") {
          cluster.fault = { delayMs: Number(body.delayMs ?? 0), dropRate: Number(body.dropRate ?? 0) };
          return send(res, 200, cluster.fault);
        }
        return send(res, 404, { error: "no_route" });
      }

      // ---------------- public (coordinated)
      const isKv = parts[0] === "kv" && parts.length === 2;
      const isLog = parts[0] === "log" && (parts.length === 2 || (parts.length === 3 && parts[2] === "fence"));
      if (!isKv && !isLog) return send(res, 404, { error: "no_route" });
      const key = parts[1]!;
      if (isKv && !["GET", "PUT", "DELETE"].includes(method)) return send(res, 404, { error: "no_route" });
      const body = method === "GET" || method === "DELETE" ? undefined : await readJson(req);

      // forward to the coordinator of the key (once; a forwarded request is handled here)
      const d = isLog && parts.length === 2 && method === "POST" ? q(url, "d") : undefined;
      const coord = cluster.coordinatorFor(key);
      if (coord !== cluster.id && !req.headers["x-nlam-fwd"]) {
        try {
          if (d !== undefined) {
            const r = await cluster.forwardStream(coord, method, url.pathname + url.search, body);
            res.writeHead(r.status, { "content-type": r.headers.get("content-type") ?? "application/json" });
            Readable.fromWeb(r.body as any).on("error", () => res.destroy()).pipe(res);
            return;
          }
          const r = await cluster.forward(coord, method, url.pathname + url.search, body);
          return send(res, r.status, r.body);
        } catch {
          /* coordinator not reachable: coordinate here */
        }
      }

      const r = q(url, "r");
      const w = q(url, "w");
      const t0 = performance.now();
      cluster.stats.requests++;
      res.once("finish", () => cluster.requestMs.observe(performance.now() - t0, { op: `${method.toLowerCase()}_${parts.length === 3 ? "fence" : parts[0]}` }));
      if (isKv) {
        if (method === "GET") {
          const s = await cluster.get(key, r);
          return s ? send(res, 200, s) : send(res, 404, { error: "not_found" });
        }
        if (method === "PUT") return send(res, 200, { version: await cluster.put(key, body.value, body.expected, body.epoch, w) });
        await cluster.delete(key, w);
        return send(res, 200, { ok: true });
      }
      if (parts.length === 3) return send(res, 200, { fence: await cluster.fenceLog(key, body.epoch, w) });
      if (method === "GET") return send(res, 200, await cluster.readLog(key, q(url, "from") ?? 1, r));
      if (method === "DELETE") {
        await cluster.deleteLog(key, w);
        return send(res, 200, { ok: true });
      }
      if (method === "POST") {
        if (!Array.isArray(body.entries)) throw new HttpError(400, "entries_missing");
        if (d !== undefined) {
          const { appended, durable } = await cluster.appendLogStaged(key, body.entries, w ?? 1, d);
          res.writeHead(200, { "content-type": "application/x-ndjson" });
          res.write(line({ appended }));
          await durable.then(
            () => res.end(line({ durable: true })),
            (e) => res.end(line({ durable: false, error: e instanceof StoreConflict ? e.reason : "unavailable", conflict: e instanceof StoreConflict })),
          );
          return;
        }
        return send(res, 200, { appended: await cluster.appendLog(key, body.entries, w) });
      }
      send(res, 404, { error: "no_route" });
    } catch (e) {
      if (e instanceof StoreConflict) return send(res, 409, { error: e.reason, current: e.current });
      if (e instanceof HttpError) return send(res, e.status, { error: e.message });
      if (e instanceof Unavailable) cluster.stats.unavailable++;
      if (e instanceof Unavailable) return send(res, 503, { error: "unavailable", detail: e.message });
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
  /** URL under which other nodes reach this one; default http://127.0.0.1:<port> */
  advertiseUrl?: string;
  seeds?: Member[];
  walSync?: WalSync;
  cluster?: Partial<Omit<ClusterOptions, "id" | "url" | "dataDir" | "seeds" | "walSync">>;
}

export interface StoreNode {
  url: string;
  port: number;
  id: string;
  cluster: Cluster;
  store: Store;
  server: Server;
  close(): Promise<void>;
}

export async function startStoreNode(opts: StoreNodeOptions): Promise<StoreNode> {
  let cluster: Cluster | undefined;
  const server = createServer((req, res) => {
    if (!cluster) return send(res, 503, { error: "starting" });
    void createHandler(cluster)(req, res);
  });
  server.keepAliveTimeout = 30_000;
  await new Promise<void>((resolve) => server.listen(opts.port ?? 0, opts.host ?? "127.0.0.1", resolve));
  const port = (server.address() as AddressInfo).port;
  const local = `http://${opts.host === "0.0.0.0" || !opts.host ? "127.0.0.1" : opts.host}:${port}`;
  const id = opts.nodeId ?? "store-1";
  const c = new Cluster({
    id,
    url: opts.advertiseUrl ?? local,
    dataDir: opts.dataDir,
    seeds: opts.seeds,
    walSync: opts.walSync,
    ...opts.cluster,
  });
  await c.start();
  cluster = c;
  return {
    url: local,
    port,
    id,
    cluster: c,
    store: c.store,
    server,
    async close() {
      server.closeAllConnections();
      await new Promise<void>((resolve) => server.close(() => resolve()));
      await c.stop();
    },
  };
}
