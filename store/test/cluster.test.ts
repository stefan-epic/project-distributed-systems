import { test } from "node:test";
import assert from "node:assert/strict";
import { HttpKv } from "../../gateway/src/storeClient.ts";
import { Ring } from "../src/ring.ts";
import { startCluster, startNode, specs, seedsOf, call, until, sleep, k } from "./clusterHelpers.ts";
import type { StoreNode } from "../src/http.ts";
import type { LogEntry } from "../../shared/src/types.ts";

const entry = (seq: number, epoch = 1): LogEntry => ({ seq, sender: "A", to: "B", cid: seq, type: "play", payload: { seq }, epoch });
const closeAll = (nodes: StoreNode[]) => Promise.all(nodes.map((n) => n.close().catch(() => {})));
/** the nodes of `nodes` that are replicas of key */
const replicas = (nodes: StoreNode[], key: string) => {
  const pref = nodes[0]!.cluster.membership.current.preferenceList(key, 3);
  return nodes.filter((n) => pref.includes(n.id));
};

// ---------------------------------------------------------------- ring

test("ring: virtual nodes spread keys evenly; preference lists have distinct nodes", () => {
  const ring = new Ring(["a", "b", "c", "d", "e"], 64);
  const count = new Map<string, number>();
  for (let i = 0; i < 20000; i++) {
    const pref = ring.preferenceList(`session:${i}`, 3);
    assert.equal(new Set(pref).size, 3);
    count.set(pref[0]!, (count.get(pref[0]!) ?? 0) + 1);
  }
  for (const c of count.values()) assert.ok(Math.abs(c / 4000 - 1) < 0.35, `share ${c / 4000} of the mean`);
});

test("ring: adding a fifth node moves about 1/5 of the keys, not all", () => {
  const before = new Ring(["a", "b", "c", "d"], 64);
  const after = new Ring(["a", "b", "c", "d", "e"], 64);
  let moved = 0;
  for (let i = 0; i < 20000; i++) if (before.preferenceList(`k${i}`, 1)[0] !== after.preferenceList(`k${i}`, 1)[0]) moved++;
  const share = moved / 20000;
  assert.ok(share > 0.12 && share < 0.3, `moved share ${share}`);
});

// ---------------------------------------------------------------- replication

test("quorum write reaches all three replicas; any node answers reads", async () => {
  const { nodes } = await startCluster(3, "q");
  const put = await call(nodes[0]!, "PUT", `/kv/${k("session:AAAA")}?w=2`, { value: { x: 1 }, expected: null, epoch: 1 });
  assert.equal(put.status, 200);
  for (const n of nodes) assert.equal((await call(n, "GET", `/kv/${k("session:AAAA")}?r=2`)).body.value.x, 1);
  await until(() => nodes.every((n) => n.store.get("session:AAAA")?.value !== undefined));
  await closeAll(nodes);
});

test("compare-and-set stays exact with many concurrent writers on different nodes", async () => {
  const { nodes } = await startCluster(3, "c");
  const v = (await call(nodes[0]!, "PUT", `/kv/${k("session:CAS1")}`, { value: 0 })).body.version;
  const res = await Promise.all(
    Array.from({ length: 30 }, (_, i) => call(nodes[i % 3]!, "PUT", `/kv/${k("session:CAS1")}?w=2`, { value: i + 1, expected: v })),
  );
  assert.equal(res.filter((r) => r.status === 200).length, 1);
  assert.equal(res.filter((r) => r.status === 409).length, 29);
  await closeAll(nodes);
});

test("a dead replica: writes still reach W=2, the coordinator role moves on", async () => {
  const { nodes } = await startCluster(3, "d");
  const key = "session:DEAD";
  const coord = nodes[0]!.cluster.coordinatorFor(key);
  const dead = nodes.find((n) => n.id === coord)!;
  await dead.close();
  const alive = nodes.filter((n) => n !== dead);
  const put = await call(alive[0]!, "PUT", `/kv/${k(key)}?w=2`, { value: "x", expected: null });
  assert.equal(put.status, 200);
  assert.equal((await call(alive[1]!, "GET", `/kv/${k(key)}?r=2`)).body.value, "x");
  // W=3 cannot be reached with one of three nodes down and no spare node
  assert.equal((await call(alive[0]!, "PUT", `/kv/${k(key)}?w=3`, { value: "y" })).status, 503);
  await closeAll(alive);
});

test("hinted hand-off: a write for a dead replica goes to a spare node and is handed over later", async () => {
  const ns = await specs(4, "h");
  const seeds = seedsOf(ns);
  const nodes = await Promise.all(ns.map((n) => startNode(n, seeds)));
  const key = "session:HINT";
  const pref = nodes[0]!.cluster.membership.current.preferenceList(key, 3);
  const spare = nodes.find((n) => !pref.includes(n.id))!;
  const victimIdx = nodes.findIndex((n) => n.id === pref[1]);
  await nodes[victimIdx]!.close();
  const entry0 = nodes.find((n) => n.id === pref[0])!;
  assert.equal((await call(entry0, "PUT", `/kv/${k(key)}?w=3`, { value: "v1" })).status, 200); // W=3 with the spare
  assert.ok(spare.store.engine.hints.get(key)?.has(pref[1]!), "spare holds a hint for the dead replica");

  nodes[victimIdx] = await startNode(ns[victimIdx]!, seeds); // replica comes back (same data dir)
  await until(() => nodes[victimIdx]!.store.get(key)?.value === "v1", 5000);
  await until(() => !spare.store.engine.hints.has(key) && spare.store.get(key) === undefined, 5000);
  assert.ok(spare.cluster.stats.hintsDelivered >= 1);
  await closeAll(nodes);
});

test("without a spare node the coordinator keeps the hint and hands the write over itself", async () => {
  const ns = await specs(3, "ch");
  const seeds = seedsOf(ns);
  const nodes = await Promise.all(ns.map((n) => startNode(n, seeds)));
  const key = "log:CHNT-1";
  const coordId = nodes[0]!.cluster.coordinatorFor(key);
  const victimIdx = nodes.findIndex((n) => n.id !== coordId);
  await nodes[victimIdx]!.close();
  const coord = nodes.find((n) => n.id === coordId)!;
  assert.equal((await call(coord, "POST", `/log/${k(key)}?w=2`, { entries: [entry(1), entry(2)] })).status, 200);
  await until(() => coord.store.engine.hints.get(key)?.has(ns[victimIdx]!.id) === true);
  nodes[victimIdx] = await startNode(ns[victimIdx]!, seeds);
  // no read in between: the data arrives by hand-off alone
  await until(() => nodes[victimIdx]!.store.readLog(key).entries.length === 2, 5000);
  await until(() => !coord.store.engine.hints.has(key));
  assert.ok(coord.store.readLog(key).entries.length === 2, "the coordinator keeps its own copy");
  await closeAll(nodes);
});

test("read repair brings a replica that missed a write up to date", async () => {
  const { nodes } = await startCluster(3, "r");
  const key = "session:REPR";
  const stale = replicas(nodes, key).find((n) => n.id !== nodes[0]!.cluster.coordinatorFor(key))!;
  stale.cluster.fault = { delayMs: 0, dropRate: 1 }; // drops every internal request
  assert.equal((await call(nodes[0]!, "PUT", `/kv/${k(key)}?w=2`, { value: "new" })).status, 200);
  assert.equal(stale.store.get(key), undefined);
  stale.cluster.fault = { delayMs: 0, dropRate: 0 };
  await sleep(300); // failure detector sees the node again
  assert.equal((await call(nodes[0]!, "GET", `/kv/${k(key)}?r=3`)).body.value, "new");
  await until(() => stale.store.get(key)?.value === "new");
  await closeAll(nodes);
});

test("a slow replica (delay above the timeout) is replaced, the write is not slowed down by it", async () => {
  const { nodes } = await startCluster(4, "slow");
  const key = "session:SLOW";
  const coordId = nodes[0]!.cluster.coordinatorFor(key);
  const slow = replicas(nodes, key).find((n) => n.id !== coordId)!;
  slow.cluster.fault = { delayMs: 2000, dropRate: 0 };
  const t0 = Date.now();
  assert.equal((await call(nodes.find((n) => n.id === coordId)!, "PUT", `/kv/${k(key)}?w=3`, { value: 1 })).status, 200);
  assert.ok(Date.now() - t0 < 1500, `took ${Date.now() - t0} ms`);
  slow.cluster.fault = { delayMs: 0, dropRate: 0 };
  await closeAll(nodes);
});

// ---------------------------------------------------------------- logs and fencing

test("log: quorum append and read; a fenced-off writer is rejected even if one replica missed the fence", async () => {
  const { nodes } = await startCluster(3, "f");
  const key = "log:FFFF-1";
  assert.equal((await call(nodes[1]!, "POST", `/log/${k(key)}?w=2`, { entries: [entry(1), entry(2)] })).status, 200);
  const lagging = replicas(nodes, key).find((n) => n.id !== nodes[0]!.cluster.coordinatorFor(key))!;
  lagging.cluster.fault = { delayMs: 0, dropRate: 1 };
  assert.equal((await call(nodes[0]!, "POST", `/log/${k(key)}/fence?w=2`, { epoch: 2 })).status, 200);
  lagging.cluster.fault = { delayMs: 0, dropRate: 0 };
  await sleep(300);
  const stale = await call(nodes[2]!, "POST", `/log/${k(key)}?w=2`, { entries: [entry(3, 1)] });
  assert.equal(stale.status, 409);
  assert.equal(stale.body.error, "stale_epoch");
  // the new owner may append, and may overwrite a partial write of the old owner
  assert.equal((await call(nodes[2]!, "POST", `/log/${k(key)}?w=2`, { entries: [entry(3, 2)] })).status, 200);
  const log = await call(nodes[0]!, "GET", `/log/${k(key)}?from=1&r=3`);
  assert.deepEqual(log.body.entries.map((e: LogEntry) => [e.seq, e.epoch]), [[1, 1], [2, 1], [3, 2]]);
  assert.equal(log.body.fence, 2);
  await closeAll(nodes);
});

// ---------------------------------------------------------------- membership changes

test("join under write load: no key is lost, the new node takes over its share", async () => {
  const ns = await specs(4, "j");
  const seeds3 = seedsOf(ns.slice(0, 3));
  const nodes = await Promise.all(ns.slice(0, 3).map((n) => startNode(n, seeds3)));
  for (let i = 0; i < 150; i++) assert.equal((await call(nodes[i % 3]!, "PUT", `/kv/${k(`session:J${i}`)}`, { value: i })).status, 200);
  const newcomer = await startNode(ns[3]!, seeds3); // not a member yet
  nodes.push(newcomer);
  // keep writing while the node joins
  let writing = true;
  let extra = 0;
  const writer = (async () => {
    while (writing) {
      const r = await call(nodes[extra % 3]!, "PUT", `/kv/${k(`session:X${extra}`)}`, { value: extra });
      assert.equal(r.status, 200);
      extra++;
    }
  })();
  const join = await call(nodes[0]!, "POST", "/admin/join", { id: ns[3]!.id, url: `http://127.0.0.1:${ns[3]!.port}` });
  writing = false;
  await writer;
  assert.equal(join.status, 200, JSON.stringify(join.body));
  assert.ok(join.body.moved > 0);
  await until(() => nodes.every((n) => n.cluster.membership.view.version === join.body.version));
  for (let i = 0; i < 150; i++) assert.equal((await call(nodes[3]!, "GET", `/kv/${k(`session:J${i}`)}?r=2`)).body.value, i);
  for (let i = 0; i < extra; i++) assert.equal((await call(nodes[1]!, "GET", `/kv/${k(`session:X${i}`)}?r=2`)).body.value, i);
  // after cleanup every key is held exactly by its three replicas
  for (let i = 0; i < 150; i++) {
    const key = `session:J${i}`;
    const holders = nodes.filter((n) => n.store.get(key)).map((n) => n.id).sort();
    assert.deepEqual(holders, nodes[0]!.cluster.membership.current.preferenceList(key, 3).sort());
  }
  assert.ok(newcomer.store.engine.keyCount() > 0);
  await closeAll(nodes);
});

test("leave: the node's keys are copied to the remaining replicas before it is removed", async () => {
  const { nodes } = await startCluster(4, "l");
  for (let i = 0; i < 100; i++) await call(nodes[0]!, "PUT", `/kv/${k(`session:L${i}`)}`, { value: i });
  await call(nodes[0]!, "POST", `/log/${k("log:LLLL-1")}`, { entries: [entry(1), entry(2)] });
  const res = await call(nodes[0]!, "POST", "/admin/leave", { id: nodes[3]!.id });
  assert.equal(res.status, 200, JSON.stringify(res.body));
  assert.equal(nodes[3]!.store.engine.keyCount(), 0, "the leaving node dropped its data");
  await nodes[3]!.close(); // the node is gone for good
  const rest = nodes.slice(0, 3);
  for (let i = 0; i < 100; i++) assert.equal((await call(rest[i % 3]!, "GET", `/kv/${k(`session:L${i}`)}?r=3`)).body.value, i);
  assert.equal((await call(rest[1]!, "GET", `/log/${k("log:LLLL-1")}?r=3`)).body.entries.length, 2);
  await closeAll(rest);
});

test("a node that was down while the membership changed catches up", async () => {
  const ns = await specs(4, "m");
  const seeds3 = seedsOf(ns.slice(0, 3));
  const nodes = await Promise.all(ns.slice(0, 3).map((n) => startNode(n, seeds3)));
  await nodes[2]!.close();
  const n4 = await startNode(ns[3]!, seeds3);
  const join = await call(nodes[0]!, "POST", "/admin/join", { id: ns[3]!.id, url: `http://127.0.0.1:${ns[3]!.port}` });
  assert.equal(join.status, 200);
  nodes[2] = await startNode(ns[2]!, seeds3);
  await until(() => nodes[2]!.cluster.membership.view.version === join.body.version, 5000);
  await closeAll([...nodes, n4]);
});

test("join of a node that does not answer (or answers under another id) is refused; membership unchanged", async () => {
  const { nodes, ns } = await startCluster(3, "jr");
  const before = nodes[0]!.cluster.membership.view.version;
  const ghost = await call(nodes[0]!, "POST", "/admin/join", { id: "store", url: "http://127.0.0.1:1" });
  assert.equal(ghost.status, 409);
  assert.equal(ghost.body.error, "node_unreachable");
  const wrong = await call(nodes[0]!, "POST", "/admin/join", { id: "other", url: `http://127.0.0.1:${ns[1]!.port}` });
  assert.equal(wrong.status, 409);
  assert.equal(wrong.body.error, "wrong_node");
  assert.equal(nodes[0]!.cluster.membership.view.version, before);
  assert.equal(nodes[0]!.cluster.membership.view.members.length, 3);
  await closeAll(nodes);
});

test("staged append: answer after one replica, durable after the second; not durable if no second one answers", async () => {
  const { nodes } = await startCluster(3, "st");
  const kv = new HttpKv(nodes.map((n) => n.url));
  const coord = nodes.find((n) => n.id === nodes[0]!.cluster.coordinatorFor("log:x"))!;
  const others = nodes.filter((n) => n !== coord);
  const entry = (seq: number) => ({ seq, sender: "a", to: "b", type: "play", payload: { seq }, epoch: 1 });
  for (const n of others) n.cluster.fault = { delayMs: 150, dropRate: 0 };
  const t0 = performance.now();
  const first = await kv.appendLogStaged("log:x", [entry(1)], 1, 2);
  assert.ok(performance.now() - t0 < 120);
  await first.durable;
  assert.ok(performance.now() - t0 >= 140);
  for (const n of others) n.cluster.fault = { delayMs: 0, dropRate: 1 };
  const second = await kv.appendLogStaged("log:x", [entry(2)], 1, 2);
  await assert.rejects(second.durable);
  assert.equal(coord.store.readLog("log:x").entries.length, 2);
  await Promise.all(nodes.map((n) => n.close()));
});
