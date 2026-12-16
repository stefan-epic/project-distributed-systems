// Variant B end to end: browser transport, two gateways, three store nodes.
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { runInThisContext } from "node:vm";
import { fileURLToPath } from "node:url";
import { gatewayPair, sleep } from "../../gateway/test/helpers.ts";
import { HttpKv } from "../../gateway/src/storeClient.ts";
import type { GatewayOptions } from "../../gateway/src/gateway.ts";
import { strategy } from "../../shared/src/replication.ts";
import { startCluster, until } from "../../store/test/clusterHelpers.ts";
import type { StoreNode } from "../../store/src/http.ts";

runInThisContext(readFileSync(fileURLToPath(new URL("../transport.js", import.meta.url)), "utf8"));
const GameSocket = (globalThis as any).GameSocket;
const assisted = strategy("assisted", 2);

function client(urls: string[]) {
  const s = new GameSocket([urls[0]], { reconnectDelay: 50, maxReconnectDelay: 200, log: () => {} });
  s.urls = urls;
  const got: any[] = [];
  const acked: number[] = [];
  s.onmessage = (e: MessageEvent) => got.push(JSON.parse(e.data));
  const receive = s._receive.bind(s);
  s._receive = (m: any) => {
    if (m.type === "ack") acked.push(s.outbox.find((e: any) => e.cid === m.cid)?.msg.n);
    receive(m);
  };
  return { s, got, acked, plays: () => got.filter((m) => m.type === "play").map((m) => m.n) };
}

async function setup(prefix: string, opts: Partial<GatewayOptions>) {
  const { nodes } = await startCluster(3, prefix);
  const { gws } = await gatewayPair(nodes, opts);
  await sleep(250);
  const urls = gws.map((g) => g.url);
  const A = client(urls);
  const B = client(urls);
  await until(() => A.s.playerId && B.s.playerId);
  A.s.send({ type: "createSession" });
  await until(() => A.s.code !== null);
  B.s.send({ type: "joinSession", code: A.s.code });
  await until(() => A.got.some((m) => m.type === "sessionReady"));
  const kv = new HttpKv(nodes.map((n) => n.url));
  const logKey = `log:${(await kv.get<any>(`session:${A.s.code}`))!.value.logId}`;
  const coordinator = nodes.find((n) => n.id === nodes[0]!.cluster.membership.current.walk(logKey)[0])!;
  const others = nodes.filter((n) => n !== coordinator);
  return { nodes, gws, A, B, logKey, coordinator, others };
}

type Setup = Awaited<ReturnType<typeof setup>>;

async function stop(t: Setup) {
  t.A.s.close();
  t.B.s.close();
  await Promise.all(t.gws.map((g) => g.close().catch(() => {})));
  await Promise.all(t.nodes.map((n) => n.close().catch(() => {})));
}

const isolate = (nodes: StoreNode[], on: boolean) => nodes.forEach((n) => (n.cluster.fault = { delayMs: 0, dropRate: on ? 1 : 0 }));
const playsIn = async (t: Setup, nodes: StoreNode[]) =>
  (await new HttpKv(nodes.map((n) => n.url)).readLog(t.logKey)).entries.filter((e) => e.type === "play").map((e) => (e.payload as any).n);

// Moves 2 and 3 reach only the coordinator; then the coordinator and the gateway crash together
async function loseOnlyReplica(t: Setup, beforeCrash: () => void = () => {}) {
  t.A.s.send({ type: "play", n: 1 });
  await until(() => t.A.acked.includes(1) && t.B.plays().includes(1));
  await sleep(150);
  isolate(t.others, true);
  t.A.s.send({ type: "play", n: 2 });
  await until(() => t.A.acked.includes(2) && t.B.plays().includes(2));
  t.A.s.send({ type: "play", n: 3 });
  await until(() => t.A.acked.includes(3) && t.B.plays().includes(3));
  beforeCrash();
  // the gateway runs in this process: cut its store client off, as a real crash would
  (t.gws[0]!.gateway.store as any).bases = ["http://127.0.0.1:1"];
  await t.gws[0]!.close();
  await sleep(150);
  await t.coordinator.close();
  isolate(t.others, false);
}

test("assisted: the buffers are empty once two replicas have the moves", async () => {
  const t = await setup("ba", { strategy: assisted });
  for (let n = 1; n <= 10; n++) (n % 2 ? t.A : t.B).s.send({ type: "play", n });
  await until(() => t.A.acked.length === 5 && t.B.acked.length === 5);
  await until(() => t.A.s.buffer.length === 0 && t.B.s.buffer.length === 0);
  assert.ok(t.gws[0]!.gateway.stats.dacks > 0);
  assert.equal((await playsIn(t, t.nodes)).length, 10);
  await stop(t);
});

test("assisted: slow replicas do not delay the ack, only the dack", async () => {
  const t = await setup("bs", { strategy: assisted });
  for (const n of t.others) n.cluster.fault = { delayMs: 200, dropRate: 0 };
  const t0 = performance.now();
  t.A.s.send({ type: "play", n: 1 });
  await until(() => t.A.acked.length === 1 && t.B.plays().length === 1, 5000, 5);
  assert.ok(performance.now() - t0 < 150);
  assert.equal(t.A.s.buffer.length, 1);
  assert.equal(t.B.s.buffer.length, 1);
  await until(() => t.A.s.buffer.length === 0 && t.B.s.buffer.length === 0);
  await stop(t);
});

test("assisted: gateway and only replica crash together; the moves come back from the client buffers", async () => {
  const t = await setup("bc", { strategy: assisted });
  await loseOnlyReplica(t);
  t.A.s.send({ type: "play", n: 4 });
  await until(() => t.B.plays().includes(4), 15000);
  assert.deepEqual(await playsIn(t, t.others), [1, 2, 3, 4]);
  assert.deepEqual(t.B.plays(), [1, 2, 3, 4]);
  assert.equal(t.gws[1]!.gateway.stats.restored, 2);
  await stop(t);
});

test("assisted: one remaining buffer is enough", async () => {
  const t = await setup("bo", { strategy: assisted });
  await loseOnlyReplica(t, () => (t.A.s.buffer = []));
  t.A.s.send({ type: "play", n: 4 });
  await until(() => t.B.plays().includes(4), 15000);
  assert.deepEqual(await playsIn(t, t.others), [1, 2, 3, 4]);
  await stop(t);
});

test("assisted: moves are lost if gateway, only replica and both buffers are gone", async () => {
  const t = await setup("bl", { strategy: assisted });
  await loseOnlyReplica(t, () => {
    t.A.s.buffer = [];
    t.B.s.buffer = [];
  });
  await until(() => t.gws[1]!.gateway.stats.resumes === 2, 15000);
  assert.deepEqual(await playsIn(t, t.others), [1]);
  await stop(t);
});

test("strict with W=1: the same crash loses acknowledged moves", async () => {
  const t = await setup("w1", { strategy: strategy("strict", 1) });
  await loseOnlyReplica(t);
  await until(() => t.gws[1]!.gateway.stats.resumes === 2, 15000);
  assert.deepEqual(await playsIn(t, t.others), [1]);
  await stop(t);
});

test("assisted: without a second replica the game goes on; the gateway completes the replication later", async () => {
  const t = await setup("br", { strategy: assisted });
  isolate(t.others, true);
  for (let n = 1; n <= 3; n++) t.A.s.send({ type: "play", n });
  await until(() => t.B.plays().length === 3);
  assert.equal(t.A.s.buffer.length, 3);
  isolate(t.others, false);
  await until(() => t.A.s.buffer.length === 0 && t.B.s.buffer.length === 0, 10000);
  assert.ok(t.gws[0]!.gateway.stats.secondStageFailed > 0);
  await t.coordinator.close();
  await sleep(400);
  assert.deepEqual(await playsIn(t, t.others), [1, 2, 3]);
  await stop(t);
});

test("assisted: after a takeover the session ends if the other player does not come back", async () => {
  const t = await setup("bd", { strategy: assisted, reconnectWaitMs: 600 });
  t.B.s.close();
  await t.gws[0]!.close();
  await until(() => t.A.got.some((m) => m.type === "sessionDeleted"), 10000);
  await stop(t);
});

test("assisted: two of three store nodes crash; the running match goes on with the remaining one", async () => {
  const t = await setup("b2", { strategy: assisted });
  t.A.s.send({ type: "play", n: 1 });
  await until(() => t.B.plays().includes(1));
  await Promise.all([t.coordinator.close(), t.others[0]!.close()]);
  for (let n = 2; n <= 4; n++) (n % 2 ? t.A : t.B).s.send({ type: "play", n });
  await until(() => t.A.acked.includes(3) && t.B.acked.includes(4), 10000);
  assert.equal(t.gws[0]!.gateway.stats.resets, 0);
  await stop(t);
});
