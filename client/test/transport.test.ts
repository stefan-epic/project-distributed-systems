// Tests the browser transport (client/transport.js) in Node against a real gateway and store.
// Node 24 has WebSocket, EventTarget and MessageEvent built in, like a browser.
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { runInThisContext } from "node:vm";
import { fileURLToPath } from "node:url";
import { newStore, sleep } from "../../gateway/test/helpers.ts";
import { startGateway } from "../../gateway/src/gateway.ts";
import { HttpKv } from "../../gateway/src/storeClient.ts";
import type { StoreNode } from "../../store/src/http.ts";

runInThisContext(readFileSync(fileURLToPath(new URL("../transport.js", import.meta.url)), "utf8"));
const GameSocket = (globalThis as any).GameSocket;

const gatewayOn = (store: StoreNode, port = 0) =>
  startGateway({ store: new HttpKv(store.url, { timeoutMs: 500, retries: 1 }), port, reconnectWaitMs: 60_000, log: () => {} });

/** A client as the game sees it: gwent.js-style onmessage plus an abilities.js-style listener. */
function gameClient(url: string) {
  const s = new GameSocket(url, { reconnectDelay: 50, maxReconnectDelay: 100, log: () => {} });
  const viaOnmessage: any[] = [];
  const viaListener: any[] = [];
  s.onmessage = (e: MessageEvent) => viaOnmessage.push(JSON.parse(e.data));
  s.addEventListener("message", (e: Event) => viaListener.push(JSON.parse((e as MessageEvent).data)));
  return { s, viaOnmessage, viaListener };
}

async function until(cond: () => boolean, ms = 3000) {
  const start = Date.now();
  while (!cond()) {
    if (Date.now() - start > ms) throw new Error("timeout");
    await sleep(10);
  }
}

test("handlers survive a gateway restart; moves sent while it is down arrive exactly once", async () => {
  const store = await newStore();
  let gw = await gatewayOn(store);
  const port = gw.port;
  const A = gameClient(gw.url);
  const B = gameClient(gw.url);
  await until(() => A.s.playerId && B.s.playerId);

  A.s.send(JSON.stringify({ type: "createSession" }));
  await until(() => A.s.code !== null);
  B.s.send(JSON.stringify({ type: "joinSession", code: A.s.code }));
  await until(() => A.viaOnmessage.some((m) => m.type === "sessionReady"));

  A.s.send(JSON.stringify({ type: "play", n: 1 }));
  await until(() => B.viaOnmessage.some((m) => m.n === 1));

  await gw.close(); // gateway crash
  A.s.send(JSON.stringify({ type: "play", n: 2 })); // sent while no gateway is reachable
  A.s.send(JSON.stringify({ type: "play", n: 3 }));
  await sleep(200);
  gw = await gatewayOn(store, port); // restarted gateway, empty memory

  await until(() => B.viaOnmessage.some((m) => m.n === 3));
  await until(() => A.s.outbox.length === 0);
  const plays = (list: any[]) => list.filter((m) => m.type === "play").map((m) => m.n);
  assert.deepEqual(plays(B.viaOnmessage), [1, 2, 3]);
  assert.deepEqual(plays(B.viaListener), [1, 2, 3]); // addEventListener handlers moved along
  A.s.close(); B.s.close();
  await gw.close(); await store.close();
});

test("lost acks: the move is sent again after a reconnect, but the opponent sees it once", async () => {
  const store = await newStore();
  const gw = await gatewayOn(store);
  const A = gameClient(gw.url);
  const B = gameClient(gw.url);
  await until(() => A.s.playerId && B.s.playerId);
  A.s.send(JSON.stringify({ type: "createSession" }));
  await until(() => A.s.code !== null);
  B.s.send(JSON.stringify({ type: "joinSession", code: A.s.code }));
  await until(() => B.viaOnmessage.some((m) => m.type === "sessionReady"));

  // A's acks are lost: drop them, then cut the connection
  const origReceive = A.s._receive.bind(A.s);
  A.s._receive = (m: any) => (m.type === "ack" ? undefined : origReceive(m));
  A.s.send(JSON.stringify({ type: "play", n: 1 }));
  await until(() => B.viaOnmessage.some((m) => m.n === 1));
  assert.equal(A.s.outbox.length, 1);
  A.s._receive = origReceive;
  A.s.ws.close(); // reconnect -> resume -> resend outbox

  await until(() => A.s.outbox.length === 0);
  await sleep(100);
  assert.equal(B.viaOnmessage.filter((m) => m.n === 1).length, 1);
  assert.equal(gw.gateway.stats.duplicates, 1);
  A.s.close(); B.s.close();
  await gw.close(); await store.close();
});

test("game messages outside a session are dropped, not queued", async () => {
  const store = await newStore();
  const gw = await gatewayOn(store);
  const A = gameClient(gw.url);
  await until(() => A.s.playerId);
  A.s.send(JSON.stringify({ type: "opChangeFaction", faction: "monsters" }));
  assert.equal(A.s.outbox.length, 0);
  A.s.close();
  await gw.close(); await store.close();
});

test("gateway list: the client follows redirects and moves on to the other gateway when its gateway dies", async () => {
  const { startCluster } = await import("../../store/test/clusterHelpers.ts");
  const { gatewayPair } = await import("../../gateway/test/helpers.ts");
  const { nodes } = await startCluster(3, "tc");
  const { gws } = await gatewayPair(nodes);
  await sleep(250);
  const urls = gws.map((g) => g.url);
  // A starts on g1, B on g2: B's join is redirected to the gateway that owns the session
  const A = gameClient(urls[0]!);
  A.s.urls = urls;
  A.s.index = 0;
  const B = gameClient(urls[1]!);
  B.s.urls = urls;
  B.s.index = 1;
  await until(() => A.s.playerId && B.s.playerId);
  A.s.send(JSON.stringify({ type: "createSession" }));
  await until(() => A.s.code !== null);
  B.s.send(JSON.stringify({ type: "joinSession", code: A.s.code }));
  await until(() => B.viaOnmessage.some((m) => m.type === "sessionReady"));
  assert.equal(B.s.url, urls[0]);
  assert.equal(gws[1]!.gateway.stats.redirects, 1);

  A.s.send(JSON.stringify({ type: "play", n: 1 }));
  await until(() => B.viaOnmessage.some((m) => m.n === 1));
  await gws[0]!.close(); // the owning gateway dies
  A.s.send(JSON.stringify({ type: "play", n: 2 }));
  await until(() => B.viaOnmessage.some((m) => m.n === 2), 8000);
  assert.equal(A.s.url, urls[1]);
  assert.equal(B.viaOnmessage.filter((m) => m.type === "play").length, 2);
  A.s.close(); B.s.close();
  await gws[1]!.close();
  await Promise.all(nodes.map((n) => n.close()));
});

test("store down for a few seconds: the client keeps trying and the move arrives once the store is back", async () => {
  const { mkdtemp } = await import("node:fs/promises");
  const { tmpdir } = await import("node:os");
  const { join } = await import("node:path");
  const dir = await mkdtemp(join(tmpdir(), "nlam-down-"));
  let store = await newStore(dir);
  const { port } = store;
  const gw = await gatewayOn(store);
  const A = gameClient(gw.url);
  const B = gameClient(gw.url);
  await until(() => A.s.playerId && B.s.playerId);
  A.s.send(JSON.stringify({ type: "createSession" }));
  await until(() => A.s.code !== null);
  B.s.send(JSON.stringify({ type: "joinSession", code: A.s.code }));
  await until(() => B.viaOnmessage.some((m) => m.type === "sessionReady"));

  await store.close(); // store crash
  A.s.send(JSON.stringify({ type: "play", n: 1 }));
  await sleep(3000); // the client reconnects and tries to resume while the store is still down
  store = await newStore(dir, port);
  await until(() => B.viaOnmessage.some((m) => m.n === 1), 10000);
  await until(() => A.s.outbox.length === 0, 5000);
  assert.equal(B.viaOnmessage.filter((m) => m.n === 1).length, 1);
  A.s.close(); B.s.close();
  await gw.close(); await store.close();
});

test("a gateway that accepts the connection but never answers: the client moves on to the next one", async () => {
  const { createServer } = await import("node:net");
  const silent = createServer(() => {});
  await new Promise<void>((r) => silent.listen(0, "127.0.0.1", r));
  const store = await newStore();
  const gw = await gatewayOn(store);
  const s = new GameSocket([`ws://127.0.0.1:${(silent.address() as any).port}`], { reconnectDelay: 50, connectTimeout: 200, log: () => {} });
  s.urls.push(gw.url);
  await until(() => s.playerId !== null);
  assert.equal(s.url, gw.url);
  s.close();
  silent.close();
  await gw.close(); await store.close();
});
