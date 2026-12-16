// Several gateways in front of a three-node store cluster.
import { test } from "node:test";
import assert from "node:assert/strict";
import { HttpKv } from "../src/storeClient.ts";
import { startCluster, until } from "../../store/test/clusterHelpers.ts";
import { Player, pair, sleep, gatewayPair } from "./helpers.ts";
import type { StoreNode } from "../../store/src/http.ts";
import type { LogEntry } from "../../shared/src/types.ts";

/** the whole log of a session, read through the cluster with R = 3 if possible */
async function sessionLog(nodes: StoreNode[], code: string): Promise<LogEntry[]> {
  const kv = new HttpKv(nodes.map((n) => n.url));
  const s = await kv.get<any>(`session:${code}`);
  return (await kv.readLog(`log:${s!.value.logId}`)).entries;
}

test("join through the wrong gateway is redirected to the one responsible for the session", async () => {
  const { nodes } = await startCluster(3, "gr");
  const { gws } = await gatewayPair(nodes);
  await sleep(250); // peer checks ran
  const a = await new Player("AAAAAA").connect(gws[0]!.url);
  a.send({ type: "createSession" });
  const { code } = await a.waitFor((m) => m.type === "sessionCreated");
  assert.equal(gws[0]!.gateway.ownerOf(code), "g1");
  assert.equal(gws[1]!.gateway.ownerOf(code), "g1");

  const b = await new Player("BBBBBB").connect(gws[1]!.url);
  b.send({ type: "joinSession", code });
  const r = await b.waitFor((m) => m.type === "redirect");
  assert.equal(r.gateway, "g1");
  await b.connect(r.url);
  b.send({ type: "joinSession", code });
  await b.waitFor((m) => m.type === "sessionJoined");
  await a.waitFor((m) => m.type === "sessionReady");
  a.close();
  b.close();
  await Promise.all(gws.map((g) => g.close()));
  await Promise.all(nodes.map((n) => n.close()));
});

test("gateway crash mid-game: the other gateway takes the session over, no acknowledged move is lost", async () => {
  const { nodes } = await startCluster(3, "gc");
  const { gws } = await gatewayPair(nodes);
  await sleep(250);
  const { a, b, code } = await pair(gws[0]!.url); // created on g1, so g1 owns it
  for (let i = 1; i <= 5; i++) a.move({ type: "play", n: i });
  await a.waitFor((m) => m.type === "ack" && m.cid === 5);
  await b.waitFor((m) => m.type === "move" && m.msg.n === 5);

  await gws[0]!.close(); // crash of the owner
  await until(() => gws[1]!.gateway.ownerOf(code) === "g2", 3000);
  assert.equal((await b.resume(gws[1]!.url)).type, "resumed");
  assert.equal((await a.resume(gws[1]!.url)).type, "resumed");
  // b had seen moves 1-5 already: the resume on g2 must not send them again
  assert.equal(b.moves().filter((m) => m.msg.type === "play").length, 0);
  a.move({ type: "play", n: 6 });
  await b.waitFor((m) => m.type === "move" && m.msg.n === 6);
  const plays = (await sessionLog(nodes, code)).filter((e) => e.type === "play").map((e) => (e.payload as any).n);
  assert.deepEqual(plays, [1, 2, 3, 4, 5, 6]);
  assert.equal(gws[1]!.gateway.stats.takeovers, 1);
  a.close();
  b.close();
  await gws[1]!.close();
  await Promise.all(nodes.map((n) => n.close()));
});

test("store node crash under load: every acknowledged move is still in the log", async () => {
  const { nodes } = await startCluster(3, "gs");
  const { gws } = await gatewayPair(nodes);
  await sleep(250);
  const { a, b, code } = await pair(gws[0]!.url);
  const acked = new Set<number>();
  let n = 0;
  const sender = (async () => {
    while (n < 60) {
      const cid = a.move({ type: "play", n: ++n });
      await a.waitFor((m) => m.type === "ack" && m.cid === cid, 5000);
      acked.add(n);
    }
  })();
  await sleep(100);
  await nodes[1]!.close(); // one of three store nodes dies
  await sender;
  const alive = [nodes[0]!, nodes[2]!];
  const plays = new Set((await sessionLog(alive, code)).filter((e) => e.type === "play").map((e) => (e.payload as any).n));
  for (const x of acked) assert.ok(plays.has(x), `acknowledged move ${x} missing`);
  assert.equal(acked.size, 60);
  a.close();
  b.close();
  await Promise.all(gws.map((g) => g.close()));
  await Promise.all(alive.map((x) => x.close()));
});

test("many requests failing at the same time move on to the next store node together", async () => {
  const { nodes } = await startCluster(3, "gm");
  await new HttpKv(nodes[1]!.url).put("session:M", { x: 1 });
  await nodes[0]!.close();
  await sleep(400);
  const kv = new HttpKv(nodes.map((n) => n.url), { retries: 1 });
  const got = await Promise.all(Array.from({ length: 30 }, () => kv.get("session:M")));
  assert.equal(got.filter((g) => g?.value).length, 30);
  await Promise.all(nodes.slice(1).map((n) => n.close()));
});
