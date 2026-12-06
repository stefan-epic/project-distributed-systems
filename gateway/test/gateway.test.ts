import { test } from "node:test";
import assert from "node:assert/strict";
import { newStore, newGateway, Player, pair, sleep, logOf } from "./helpers.ts";

test("create and join: both players get sessionReady, the joiner starts after the players marker", async () => {
  const store = await newStore();
  const gw = await newGateway(store);
  const { a, b, code } = await pair(gw.url);
  assert.match(code, /^[A-Z0-9]{4}$/);
  assert.equal(b.msgs.find((m) => m.type === "sessionJoined").seq, 1);
  const session = store.store.get(`session:${code}`)!.value as any;
  assert.deepEqual(session.players, ["AAAAAA", "BBBBBB"]);
  assert.equal(session.status, "ready");
  a.close(); b.close();
  await gw.close(); await store.close();
});

test("moves are logged before they are acknowledged and arrive in order", async () => {
  const store = await newStore();
  const gw = await newGateway(store);
  const { a, b, code } = await pair(gw.url);
  for (let i = 0; i < 50; i++) a.move({ type: "play", n: i });
  await a.waitFor((m) => m.type === "ack" && m.cid === 50);
  await b.waitFor((m) => m.type === "move" && m.msg.n === 49);
  assert.deepEqual(b.moves().map((m) => m.msg.n), [...Array(50).keys()]);
  const seqs = b.moves().map((m) => m.seq);
  assert.deepEqual(seqs, seqs.map((_, i) => seqs[0] + i)); // gap-free
  // every acked move is in the store log
  const log = logOf(store, code).entries.filter((e) => e.type === "play");
  assert.equal(log.length, 50);
  a.close(); b.close();
  await gw.close(); await store.close();
});

test("gameStart gives both players the same first player; the round starts when both finished the redraw", async () => {
  const store = await newStore();
  const gw = await newGateway(store);
  const { a, b } = await pair(gw.url);
  a.move({ type: "gameStart" });
  b.move({ type: "gameStart" });
  const ca = await a.waitFor((m) => m.type === "move" && m.msg.type === "coinToss");
  const cb = await b.waitFor((m) => m.type === "move" && m.msg.type === "coinToss");
  assert.equal(ca.msg.player, cb.msg.player);
  assert.ok(["AAAAAA", "BBBBBB"].includes(ca.msg.player));
  // A sends finished_redraw twice (two messages): no start yet (bug S8 of the original server)
  a.move({ type: "finished_redraw" });
  a.move({ type: "finished_redraw" });
  await a.waitFor((m) => m.type === "ack" && m.cid === 3);
  await sleep(50);
  assert.equal(b.moves().some((m) => m.msg.type === "start"), false);
  b.move({ type: "finished_redraw" });
  await a.waitFor((m) => m.type === "move" && m.msg.type === "start");
  await b.waitFor((m) => m.type === "move" && m.msg.type === "start");
  a.close(); b.close();
  await gw.close(); await store.close();
});

test("resume: a player who was disconnected gets exactly the missed messages", async () => {
  const store = await newStore();
  const gw = await newGateway(store);
  const { a, b } = await pair(gw.url);
  a.move({ type: "play", n: 0 });
  await b.waitFor((m) => m.type === "move" && m.msg.n === 0);
  b.close();
  await a.waitFor((m) => m.type === "opponentDisconnected");
  for (let i = 1; i <= 3; i++) a.move({ type: "play", n: i });
  await a.waitFor((m) => m.type === "ack" && m.cid === 4); // acknowledged while B is away
  const resumed = await b.resume(gw.url);
  assert.equal(resumed.type, "resumed");
  assert.deepEqual(b.moves().map((m) => m.msg.n), [1, 2, 3]);
  assert.equal(resumed.lastSeq, b.lastSeq);
  await a.waitFor((m) => m.type === "sessionReady" && a.msgs.indexOf(m) > 0);
  a.close(); b.close();
  await gw.close(); await store.close();
});

test("a move sent again with the same cid is acknowledged again but logged and relayed only once", async () => {
  const store = await newStore();
  const gw = await newGateway(store);
  const { a, b, code } = await pair(gw.url);
  a.move({ type: "play", n: 1 }, 1);
  const ack1 = await a.waitFor((m) => m.type === "ack" && m.cid === 1);
  a.msgs = [];
  a.move({ type: "play", n: 1 }, 1);
  const ack2 = await a.waitFor((m) => m.type === "ack" && m.cid === 1);
  assert.equal(ack2.seq, ack1.seq);
  await sleep(50);
  assert.equal(b.moves().length, 1);
  assert.equal(logOf(store, code).entries.filter((e) => e.type === "play").length, 1);
  assert.equal(gw.gateway.stats.duplicates, 1);
  a.close(); b.close();
  await gw.close(); await store.close();
});

test("gateway crash: a new gateway takes the session over from the store, nothing is lost", async () => {
  const store = await newStore();
  const gw1 = await newGateway(store, "gateway-1");
  const { a, b, code } = await pair(gw1.url);
  a.move({ type: "play", n: 1 });
  await b.waitFor((m) => m.type === "move" && m.msg.n === 1);
  b.close(); // B is offline when the gateway dies
  await a.waitFor((m) => m.type === "opponentDisconnected");
  a.move({ type: "play", n: 2 });
  await a.waitFor((m) => m.type === "ack" && m.cid === 2);
  await gw1.close(); // crash: all sockets gone, in-memory state gone

  const gw2 = await newGateway(store, "gateway-2");
  assert.equal((await a.resume(gw2.url)).type, "resumed");
  assert.equal((await b.resume(gw2.url)).type, "resumed");
  assert.deepEqual(b.moves().map((m) => m.msg.n), [2]); // the move B missed
  a.move({ type: "play", n: 3 });
  await b.waitFor((m) => m.type === "move" && m.msg.n === 3);
  const session = store.store.get(`session:${code}`)!;
  assert.equal((session.value as any).owner, "gateway-2");
  assert.equal(session.version.epoch, 2);
  const last = logOf(store, code).entries.at(-1)!;
  assert.equal(last.epoch, 2);
  a.close(); b.close();
  await gw2.close(); await store.close();
});

test("store crash: acknowledged moves survive the restart (WAL replay)", async () => {
  let store = await newStore();
  const { port } = store;
  const dir = (store.store.wal.path as string).replace(/[\\/]store\.wal$/, "");
  const gw = await newGateway(store);
  const { a, b } = await pair(gw.url);
  for (let i = 1; i <= 5; i++) a.move({ type: "play", n: i });
  await a.waitFor((m) => m.type === "ack" && m.cid === 5);
  b.close();
  await store.close();
  store = await newStore(dir, port); // same data directory and address
  // the gateway still has the session cached; B resumes and gets everything from seq 0 on
  b.lastSeq = 1;
  await b.resume(gw.url);
  assert.deepEqual(b.moves().map((m) => m.msg.n), [1, 2, 3, 4, 5]);
  assert.equal(store.store.replayed.records > 0, true);
  a.close(); b.close();
  await gw.close(); await store.close();
});

test("store down: the move is not acknowledged; after the store is back the client resends it once", async () => {
  let store = await newStore();
  const { port } = store;
  const dir = (store.store.wal.path as string).replace(/[\\/]store\.wal$/, "");
  const gw = await newGateway(store);
  const { a, b, code } = await pair(gw.url);
  await store.close();
  a.move({ type: "play", n: 1 }, 1);
  await sleep(1500); // retries run out
  assert.equal(a.msgs.some((m) => m.type === "ack"), false);
  assert.ok(a.closeCode === 1012 || a.ws.readyState !== a.ws.OPEN, "gateway closes the socket so that the client resumes");
  store = await newStore(dir, port);
  await a.resume(gw.url);
  if (b.closeCode !== undefined) await b.resume(gw.url);
  a.move({ type: "play", n: 1 }, 1); // the client sends its unacknowledged move again
  await a.waitFor((m) => m.type === "ack" && m.cid === 1);
  await b.waitFor((m) => m.type === "move" && m.msg.n === 1);
  assert.equal(logOf(store, code).entries.filter((e) => e.type === "play").length, 1);
  a.close(); b.close();
  await gw.close(); await store.close();
});

test("fencing: after a takeover the old gateway cannot append to the log any more", async () => {
  const store = await newStore();
  const gw1 = await newGateway(store, "gateway-1");
  const gw2 = await newGateway(store, "gateway-2");
  const { a, b, code } = await pair(gw1.url);
  // B moves to gateway-2 (e.g. after a network problem); gateway-2 takes the session over
  const b2 = new Player("BBBBBB");
  b2.code = code;
  b2.lastSeq = b.lastSeq;
  await b2.resume(gw2.url);
  // A is still connected to gateway-1, which has an outdated cache
  a.move({ type: "play", n: 1 });
  await sleep(300);
  assert.equal(a.msgs.some((m) => m.type === "ack"), false);
  assert.equal(a.closeCode, 1012); // gateway-1 noticed and closed the socket
  assert.equal(logOf(store, code).entries.some((e) => e.type === "play"), false);
  a.close(); b.close(); b2.close();
  await gw1.close(); await gw2.close(); await store.close();
});

test("regressions of the original server (S1, S4, S5, S6)", async () => {
  const store = await newStore();
  const gw = await newGateway(store);
  const { a, b, code } = await pair(gw.url);
  // S1: malformed JSON does not stop the gateway
  a.send("not json{");
  await a.waitFor((m) => m.type === "error");
  a.move({ type: "play", n: 1 });
  await b.waitFor((m) => m.type === "move");
  // S5: an outsider cannot cancel the session
  const c = await new Player("CCCCCC").connect(gw.url);
  c.send({ type: "cancelSession", code });
  await sleep(100);
  assert.ok(store.store.get(`session:${code}`)!.value);
  // S6: joining the own session is refused
  a.send({ type: "joinSession", code });
  await a.waitFor((m) => m.type === "sessionInvalid");
  // S4: after leaving, B is detached and A is told
  a.msgs = [];
  b.send({ type: "leaveSession", code });
  await a.waitFor((m) => m.type === "sessionUnready");
  b.move({ type: "play", n: 2 });
  await b.waitFor((m) => m.type === "error");
  assert.deepEqual((store.store.get(`session:${code}`)!.value as any).players, ["AAAAAA"]);
  // a cancel by the creator deletes session and log
  const logId = (store.store.get(`session:${code}`)!.value as any).logId;
  assert.ok(store.store.readLog(`log:${logId}`).entries.length > 0);
  a.send({ type: "cancelSession", code });
  await sleep(100);
  assert.equal(store.store.get(`session:${code}`)!.value, null);
  assert.equal(store.store.readLog(`log:${logId}`).entries.length, 0);
  a.close(); b.close(); c.close();
  await gw.close(); await store.close();
});

test("a session without reconnect is deleted after the wait time and the opponent is told", async () => {
  const store = await newStore();
  const gw = await newGateway(store, "gateway-1", 200);
  const { a, b, code } = await pair(gw.url);
  b.close();
  await a.waitFor((m) => m.type === "sessionDeleted", 2000);
  assert.equal(store.store.get(`session:${code}`)!.value, null);
  a.close();
  await gw.close(); await store.close();
});
