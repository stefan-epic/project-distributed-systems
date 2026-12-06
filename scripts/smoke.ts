// End-to-end check against the Docker Compose stack (MS3: three store nodes, two gateways).
//   docker compose --profile scale down -v && docker compose up --build -d && node scripts/smoke.ts
// Plays a session and, step by step, kills a store node, kills the owning gateway and lets a
// new store node join. After each step every acknowledged move must still be in the log.
import { execSync } from "node:child_process";
import assert from "node:assert/strict";
import { Player, pair, sleep } from "../gateway/test/helpers.ts";

const GW = ["ws://localhost:8080", "ws://localhost:8081"];
const STORE = (i: number) => `http://localhost:${7000 + i}`;
const compose = (args: string) => execSync(`docker compose ${args}`, { stdio: "pipe" }).toString();
const step = (s: string) => console.log(`- ${s}`);
const json = async (url: string, init?: RequestInit) => (await fetch(url, init)).json() as Promise<any>;

async function waitHealthy(service: string) {
  for (let i = 0; i < 120; i++) {
    const out = compose(`--profile scale ps --format "{{.Service}} {{.Health}}"`);
    if (out.split("\n").some((l) => l.trim() === `${service} healthy`)) return;
    await sleep(500);
  }
  throw new Error(`${service} not healthy`);
}

async function until(what: string, cond: () => Promise<boolean>, ms = 15000) {
  const start = Date.now();
  while (!(await cond().catch(() => false))) {
    if (Date.now() - start > ms) throw new Error(`timeout: ${what}`);
    await sleep(200);
  }
}

/** Resume on any gateway; follows redirects. */
async function resumeAnywhere(p: Player, prefer: string): Promise<string> {
  let url = prefer;
  for (let i = 0; i < 60; i++) {
    try {
      await p.connect(url);
      p.send({ type: "resume", code: p.code, lastSeq: p.lastSeq });
      const r = await p.waitFor((m) => ["resumed", "sessionDeleted", "redirect"].includes(m.type), 2000);
      if (r.type === "resumed") return url;
      if (r.type === "redirect") {
        url = r.url;
        continue;
      }
      throw new Error("session deleted");
    } catch (e) {
      if (String(e).includes("session deleted")) throw e;
      url = GW[(GW.indexOf(url) + 1) % GW.length]!;
      await sleep(250);
    }
  }
  throw new Error(`${p.id} could not resume`);
}

const { a, b, code } = await pair(GW[0]!, new Player("SMOKEA"), new Player("SMOKEB"));
const session = await json(`${STORE(1)}/kv/${encodeURIComponent(`session:${code}`)}`);
const logKey = `log:${session.value.logId}`;
step(`session ${code} created on gateway1 (log ${logKey})`);

let n = 0;
const sendAcked = async (count: number) => {
  for (let i = 0; i < count; i++) {
    const cid = a.move({ type: "play", n: ++n });
    await a.waitFor((m) => m.type === "ack" && m.cid === cid, 10000);
  }
};
/** reads the log through store node i with the given read quorum and checks all moves 1..n */
const checkLog = async (i: number, r: number) => {
  const { entries } = await json(`${STORE(i)}/log/${encodeURIComponent(logKey)}?r=${r}`);
  const plays = entries.filter((e: any) => e.type === "play").map((e: any) => e.payload.n);
  assert.deepEqual(plays, Array.from({ length: n }, (_, k) => k + 1));
};

await sendAcked(5);
await b.waitFor((m) => m.type === "move" && m.msg.n === 5);
step("5 moves acknowledged and relayed");

// ---- store node failure
const status = await json(`${STORE(1)}/admin/status`);
const replicas = (await json(`${STORE(1)}/admin/status`)).members.map((m: any) => m.id);
assert.deepEqual(replicas.sort(), ["store1", "store2", "store3"], JSON.stringify(status));
compose("kill store2");
await sendAcked(5);
await b.waitFor((m) => m.type === "move" && m.msg.n === 10);
await checkLog(1, 2);
step("store2 killed (SIGKILL); 5 more moves acknowledged with W=2, log complete on R=2");
compose("start store2");
await waitHealthy("store2");
await until("store2 up to date", async () => {
  const { entries } = await json(`${STORE(2)}/internal/log/${encodeURIComponent(logKey)}`);
  return entries.filter((e: any) => e.type === "play").length === n;
});
await checkLog(2, 3);
step("store2 restarted from its WAL and caught up (hinted hand-off / read repair); R=3 read complete");

// ---- gateway failure
compose("kill gateway1");
const urlA = await resumeAnywhere(a, GW[1]!);
const urlB = await resumeAnywhere(b, GW[1]!);
assert.equal(urlA, GW[1]);
assert.equal(urlB, GW[1]);
await sendAcked(3);
await b.waitFor((m) => m.type === "move" && m.msg.n === 13);
await checkLog(3, 2);
step("gateway1 killed; both players resumed on gateway2, game continues, nothing lost");

// ---- a node joins while the game goes on
compose("--profile scale up -d store4");
await waitHealthy("store4");
let joining = true;
const background = (async () => {
  while (joining) {
    await sendAcked(1);
    await sleep(20);
  }
})();
const t0 = performance.now();
const join = await json(`${STORE(1)}/admin/join`, {
  method: "POST",
  headers: { "content-type": "application/json" },
  body: JSON.stringify({ id: "store4", url: "http://store4:7000" }),
});
const joinMs = performance.now() - t0;
joining = false;
await background;
assert.equal(typeof join.version, "number", JSON.stringify(join));
await b.waitFor((m) => m.type === "move" && m.msg.n === n);
await checkLog(4, 3);
step(`store4 joined in ${joinMs.toFixed(0)} ms (${join.moved} keys copied, ${join.dropped} dropped elsewhere) while moves went on; ${n} moves in the log`);

compose("start gateway1");
a.close();
b.close();
console.log("SMOKE TEST PASSED");
process.exit(0);
