// End-to-end check against the Docker Compose stack.
//   docker compose up --build -d && node scripts/smoke.ts
// Plays a session, restarts the gateway container and kills the store container, and checks
// after each step that every acknowledged move is still delivered.
import { execSync } from "node:child_process";
import assert from "node:assert/strict";
import { Player, pair, sleep } from "../gateway/test/helpers.ts";

const URL = process.env.GATEWAY_URL ?? "ws://localhost:8080";
const STORE = process.env.STORE_URL ?? "http://localhost:7000";
const compose = (args: string) => execSync(`docker compose ${args}`, { stdio: "pipe" }).toString();

async function waitHealthy(service: string) {
  for (let i = 0; i < 60; i++) {
    const out = compose(`ps --format "{{.Service}} {{.Health}}"`);
    if (out.split("\n").some((l) => l.trim() === `${service} healthy`)) return;
    await sleep(500);
  }
  throw new Error(`${service} not healthy`);
}

async function resumeWithRetry(p: Player) {
  for (let i = 0; i < 40; i++) {
    try {
      const r = await p.resume(URL);
      if (r.type === "resumed") return r;
    } catch {
      /* gateway not up yet */
    }
    await sleep(250);
  }
  throw new Error(`${p.id} could not resume`);
}

const step = (s: string) => console.log(`- ${s}`);

const { a, b } = await pair(URL, new Player("SMOKEA"), new Player("SMOKEB"));
step(`session ${a.code} created and joined`);

let n = 0;
const sendAcked = async (count: number) => {
  for (let i = 0; i < count; i++) {
    const cid = a.move({ type: "play", n: ++n });
    await a.waitFor((m) => m.type === "ack" && m.cid === cid);
  }
};

await sendAcked(5);
await b.waitFor((m) => m.type === "move" && m.msg.n === 5);
step("5 moves acknowledged and relayed");

b.close();
await sendAcked(5);
step("B offline, 5 more moves acknowledged");

compose("restart gateway");
await waitHealthy("gateway");
await resumeWithRetry(a);
await resumeWithRetry(b);
assert.deepEqual(b.moves().map((m) => m.msg.n), [6, 7, 8, 9, 10]);
step("gateway restarted; B resumed and got exactly moves 6-10");

await sendAcked(3);
await b.waitFor((m) => m.type === "move" && m.msg.n === 13);
compose("kill store");
compose("start store");
await waitHealthy("store");
// Read the log directly from the store (not from the gateway's cache): it must come from the WAL.
const res = await fetch(`${STORE}/log/${encodeURIComponent(`log:${a.code}`)}`);
const { entries } = (await res.json()) as { entries: { type: string; payload: { n: number } }[] };
assert.deepEqual(
  entries.filter((e) => e.type === "play").map((e) => e.payload.n),
  Array.from({ length: 13 }, (_, i) => i + 1),
);
step("store killed (SIGKILL) and restarted; all 13 acknowledged moves read back from its WAL");

await sendAcked(1);
await b.waitFor((m) => m.type === "move" && m.msg.n === 14);
step("game continues after the store restart");

a.close();
b.close();
console.log("SMOKE TEST PASSED");
process.exit(0);
