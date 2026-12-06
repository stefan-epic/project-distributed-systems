import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdtemp, readFile, appendFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Engine, StoreConflict } from "../src/engine.ts";
import { Store } from "../src/store.ts";
import { startStoreNode } from "../src/http.ts";
import type { LogEntry } from "../../shared/src/types.ts";

const tmp = () => mkdtemp(join(tmpdir(), "nlam-store-"));
const entry = (seq: number, epoch = 1, payload: unknown = { type: "play", seq }): LogEntry => ({
  seq, sender: "A", to: "B", cid: seq, type: "play", payload, epoch,
});
const conflict = (reason: string) => (e: unknown) => e instanceof StoreConflict && e.reason === reason;

// ---------- engine ----------

test("put: unconditional, create-only and compare-and-set", () => {
  const e = new Engine();
  e.apply(e.preparePut("k", { a: 1 }, undefined, undefined));
  assert.deepEqual(e.get("k"), { value: { a: 1 }, version: { epoch: 0, counter: 1 } });
  // expected = null: only if the key does not exist
  assert.throws(() => e.preparePut("k", { a: 2 }, null, undefined), conflict("exists"));
  // expected = version: only if it is the current version
  assert.throws(() => e.preparePut("k", { a: 2 }, { epoch: 0, counter: 7 }, undefined), conflict("version_mismatch"));
  e.apply(e.preparePut("k", { a: 2 }, { epoch: 0, counter: 1 }, undefined));
  assert.equal(e.get("k")!.version.counter, 2);
});

test("put: a writer with a lower epoch is fenced off", () => {
  const e = new Engine();
  e.apply(e.preparePut("s", { owner: "g2" }, undefined, 2));
  assert.throws(() => e.preparePut("s", { owner: "g1" }, undefined, 1), conflict("stale_epoch"));
  e.apply(e.preparePut("s", { owner: "g3" }, undefined, 3));
  assert.deepEqual(e.get("s")!.version, { epoch: 3, counter: 2 });
});

test("delete leaves a tombstone; create-only put works again afterwards", () => {
  const e = new Engine();
  e.apply(e.preparePut("k", 1, undefined, undefined));
  e.apply(e.prepareDelete("k")!);
  assert.deepEqual(e.get("k"), { value: null, version: { epoch: 0, counter: 2 } });
  assert.equal(e.prepareDelete("k"), null); // deleting twice is a no-op
  e.apply(e.preparePut("k", 2, null, undefined));
  assert.equal(e.get("k")!.value, 2);
});

test("log append is idempotent per seq and rejects a different entry under a taken seq", () => {
  const e = new Engine();
  e.apply(e.prepareAppend("log:X", [entry(1), entry(2)])!);
  assert.equal(e.prepareAppend("log:X", [entry(1), entry(2)]), null); // retry: nothing new
  assert.throws(() => e.prepareAppend("log:X", [entry(2, 1, { other: true })]), conflict("seq_taken"));
  const r = e.prepareAppend("log:X", [entry(2), entry(3)]);
  assert.deepEqual(r && r.op === "append" ? r.entries.map((x) => x.seq) : [], [3]);
});

test("readLog returns entries from a seq on, in order", () => {
  const e = new Engine();
  e.apply(e.prepareAppend("log:X", [entry(3), entry(1), entry(2)])!);
  assert.deepEqual(e.readLog("log:X", 2).entries.map((x) => x.seq), [2, 3]);
  assert.deepEqual(e.readLog("log:missing").entries, []);
});

test("log fence: appends with an older epoch are rejected", () => {
  const e = new Engine();
  e.apply(e.prepareAppend("log:X", [entry(1, 1)])!);
  e.apply(e.prepareFence("log:X", 2)!);
  assert.equal(e.prepareFence("log:X", 2), null); // never lowered or repeated
  assert.throws(() => e.prepareAppend("log:X", [entry(2, 1)]), conflict("stale_epoch"));
  e.apply(e.prepareAppend("log:X", [entry(2, 2)])!);
  assert.equal(e.readLog("log:X").fence, 2);
});

// ---------- WAL ----------

test("state survives a restart (WAL replay)", async () => {
  const dir = await tmp();
  const s1 = new Store({ dataDir: dir });
  await s1.open();
  await s1.put("session:AB12", { players: ["A"] }, null, 1);
  await s1.appendLog("log:AB12", [entry(1), entry(2)]);
  await s1.put("player:A", { sessionCode: "AB12" });
  await s1.delete("player:A");
  await s1.close();

  const s2 = new Store({ dataDir: dir });
  await s2.open();
  assert.equal(s2.replayed.records, 4);
  assert.deepEqual(s2.get("session:AB12"), { value: { players: ["A"] }, version: { epoch: 1, counter: 1 } });
  assert.equal(s2.get("player:A")!.value, null);
  assert.deepEqual(s2.readLog("log:AB12").entries.map((e) => e.seq), [1, 2]);
  await s2.close();
});

test("an incomplete last WAL line (crash during write) is cut off, earlier records survive", async () => {
  const dir = await tmp();
  const s1 = new Store({ dataDir: dir });
  await s1.open();
  await s1.appendLog("log:X", [entry(1)]);
  await s1.close();
  await appendFile(join(dir, "store.wal"), '{"op":"append","key":"log:X","entries":[{"seq":2'); // torn write

  const s2 = new Store({ dataDir: dir });
  await s2.open();
  assert.ok(s2.replayed.truncatedBytes > 0);
  assert.deepEqual(s2.readLog("log:X").entries.map((e) => e.seq), [1]);
  await s2.appendLog("log:X", [entry(2)]); // new records start on a clean line
  await s2.close();

  const s3 = new Store({ dataDir: dir });
  await s3.open();
  assert.deepEqual(s3.readLog("log:X").entries.map((e) => e.seq), [1, 2]);
  await s3.close();
});

test("a broken line in the middle of the WAL stops the start", async () => {
  const dir = await tmp();
  await writeFile(join(dir, "store.wal"), '{"op":"fence","key":"log:X","epoch":1}\nGARBAGE\n{"op":"fence","key":"log:X","epoch":2}\n');
  const s = new Store({ dataDir: dir });
  await assert.rejects(s.open(), /corrupt/);
});

test("group commit: concurrent writes share flushes", async () => {
  const dir = await tmp();
  const s = new Store({ dataDir: dir });
  await s.open();
  await Promise.all(Array.from({ length: 200 }, (_, i) => s.put(`k${i}`, i)));
  assert.equal(s.wal.stats.records, 200);
  assert.ok(s.wal.stats.flushes < 200, `expected fewer flushes than records, got ${s.wal.stats.flushes}`);
  await s.close();
  const lines = (await readFile(join(dir, "store.wal"), "utf8")).trim().split("\n");
  assert.equal(lines.length, 200);
});

test("concurrent compare-and-set on one key: exactly one wins", async () => {
  const dir = await tmp();
  const s = new Store({ dataDir: dir });
  await s.open();
  const v = await s.put("k", 0);
  const results = await Promise.allSettled(Array.from({ length: 10 }, (_, i) => s.put("k", i + 1, v)));
  assert.equal(results.filter((r) => r.status === "fulfilled").length, 1);
  await s.close();
});

// ---------- HTTP ----------

test("HTTP API: kv, log, fence, conflicts, restart", async () => {
  const dir = await tmp();
  let node = await startStoreNode({ dataDir: dir });
  const call = async (method: string, path: string, body?: unknown) => {
    const r = await fetch(node.url + path, { method, body: body === undefined ? undefined : JSON.stringify(body) });
    return { status: r.status, body: (await r.json()) as any };
  };
  assert.equal((await call("GET", "/health")).body.ok, true);
  assert.equal((await call("GET", "/kv/session%3AAB12")).status, 404);
  const put = await call("PUT", "/kv/session%3AAB12?w=1", { value: { players: ["A"] }, expected: null, epoch: 1 });
  assert.deepEqual(put.body.version, { epoch: 1, counter: 1 });
  assert.equal((await call("PUT", "/kv/session%3AAB12", { value: {}, expected: null })).status, 409);
  assert.equal((await call("POST", "/log/log%3AAB12", { entries: [entry(1), entry(2)] })).body.appended, 2);
  assert.equal((await call("POST", "/log/log%3AAB12", { entries: [entry(2)] })).body.appended, 0);
  assert.equal((await call("POST", "/log/log%3AAB12/fence", { epoch: 5 })).body.fence, 5);
  const stale = await call("POST", "/log/log%3AAB12", { entries: [entry(3, 1)] });
  assert.deepEqual([stale.status, stale.body.error], [409, "stale_epoch"]);
  assert.equal((await call("POST", "/kv/x", {})).status, 404);
  const bad = await fetch(node.url + "/kv/x", { method: "PUT", body: "{not json" });
  assert.equal(bad.status, 400);

  await node.close();
  node = await startStoreNode({ dataDir: dir });
  const log = await call("GET", "/log/log%3AAB12?from=2");
  assert.deepEqual(log.body.entries.map((e: LogEntry) => e.seq), [2]);
  assert.equal(log.body.fence, 5);
  assert.equal((await call("GET", "/kv/session%3AAB12")).body.value.players[0], "A");
  await node.close();
});
