// Test helpers: a store node in a temp directory, gateways, and scripted players.
import { mkdtemp } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { WebSocket } from "ws";
import { startStoreNode, type StoreNode } from "../../store/src/http.ts";
import { startGateway, type RunningGateway, type GatewayOptions, type GatewayPeer } from "../src/gateway.ts";
import { freePort } from "../../store/test/clusterHelpers.ts";
import { HttpKv } from "../src/storeClient.ts";

export const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** Log of a session as stored on a (single) store node. */
export function logOf(store: StoreNode, code: string) {
  const logId = (store.store.get(`session:${code}`)?.value as any)?.logId;
  return store.store.readLog(`log:${logId}`);
}

export async function newStore(dataDir?: string, port?: number): Promise<StoreNode> {
  return startStoreNode({ dataDir: dataDir ?? (await mkdtemp(join(tmpdir(), "nlam-gw-"))), port, walSync: "none" });
}

export function newGateway(store: StoreNode, id = "gateway-1", reconnectWaitMs = 60_000): Promise<RunningGateway> {
  return startGateway({ store: new HttpKv(store.url, { timeoutMs: 500, retries: 1 }), gatewayId: id, reconnectWaitMs, storeWaitMs: 0, log: () => {} });
}

/** A scripted player that speaks the gateway protocol directly. */
export class Player {
  ws!: WebSocket;
  msgs: any[] = [];
  closeCode: number | undefined;
  cid = 0;
  lastSeq = 0;
  readonly id: string;
  code: string | undefined;

  constructor(id: string) {
    this.id = id;
  }

  async connect(url: string): Promise<this> {
    this.msgs = [];
    this.closeCode = undefined;
    this.ws = new WebSocket(url);
    this.ws.on("message", (raw) => {
      const m = JSON.parse(raw.toString());
      this.msgs.push(m);
      if (m.type === "move") this.lastSeq = Math.max(this.lastSeq, m.seq);
      if (m.type === "sessionCreated" || m.type === "sessionJoined") {
        this.code = m.code;
        this.lastSeq = m.seq;
      }
    });
    this.ws.on("close", (c) => (this.closeCode = c));
    await new Promise((r, j) => {
      this.ws.once("open", r);
      this.ws.once("error", j);
    });
    this.send({ type: "connect", id: this.id });
    await this.waitFor((m) => m.type === "welcome");
    return this;
  }

  send(o: unknown): void {
    this.ws.send(typeof o === "string" ? o : JSON.stringify(o));
  }

  /** sends a game message in a move envelope; returns its cid */
  move(msg: Record<string, unknown>, cid = ++this.cid): number {
    this.send({ type: "move", cid, msg });
    return cid;
  }

  async waitFor(pred: (m: any) => boolean, timeoutMs = 3000): Promise<any> {
    const start = Date.now();
    for (;;) {
      const m = this.msgs.find(pred);
      if (m) return m;
      if (Date.now() - start > timeoutMs) throw new Error(`${this.id}: timeout; got ${JSON.stringify(this.msgs.map((x) => x.type))}`);
      await sleep(5);
    }
  }

  moves(): any[] {
    return this.msgs.filter((m) => m.type === "move");
  }

  async resume(url: string): Promise<any> {
    await this.connect(url);
    this.send({ type: "resume", code: this.code, lastSeq: this.lastSeq });
    return this.waitFor((m) => m.type === "resumed" || m.type === "sessionDeleted");
  }

  close(): void {
    this.ws.terminate();
  }
}

/** Two connected players in one session. */
export async function pair(url: string, a = new Player("AAAAAA"), b = new Player("BBBBBB")) {
  await a.connect(url);
  await b.connect(url);
  a.send({ type: "createSession" });
  const { code } = await a.waitFor((m) => m.type === "sessionCreated");
  b.send({ type: "joinSession", code });
  await b.waitFor((m) => m.type === "sessionJoined");
  await a.waitFor((m) => m.type === "sessionReady");
  await b.waitFor((m) => m.type === "sessionReady");
  return { a, b, code: code as string };
}

/** Two gateways that know each other, in front of the given store nodes. */
export async function gatewayPair(nodes: StoreNode[], opts: Partial<GatewayOptions> = {}) {
  const ports = [await freePort(), await freePort()];
  const peers: GatewayPeer[] = ports.map((p, i) => ({ id: `g${i + 1}`, url: `ws://127.0.0.1:${p}`, healthUrl: `http://127.0.0.1:${p}/health` }));
  const start = (i: number) =>
    startGateway({
      store: new HttpKv(nodes.map((n) => n.url), { timeoutMs: 1000 }),
      port: ports[i],
      gatewayId: peers[i]!.id,
      peers,
      peerCheckMs: 100,
      reconnectWaitMs: 60_000,
      log: () => {},
      ...opts,
    });
  const gws: RunningGateway[] = [await start(0), await start(1)];
  return { gws, peers, start };
}
