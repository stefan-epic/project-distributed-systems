// Load generator: many concurrent matches, played with the browser's session layer.
//   node scripts/load.ts --sessions 50 --seconds 30 --speed 0 --out result.json
//     --trace    scripts/traces/synthetic.json   messages and think times of a match (see trace.ts)
//     --speed    divides the think times; 0 = no think time
//     --faults   "5 kill store2; 15 start store2; 20 reload; 25 join store4"   second and command (see faults.ts);
//                reload empties the outbox and the buffer of every client, like a page reload;
//                "6 kill store1 && reload" runs the second command right after the first
// A player sends the next message once the previous one is acknowledged and has reached the
// opponent. Commit latency = sending a move until its ack. At the end every acknowledged move
// is looked up in the store: it is lost if it is missing there.
// The matches are spread evenly over the gateways and the coordinators of their logs, and every
// match has the same weight in the percentiles, so that the placement does not change the result.
import { readFileSync } from "node:fs";
import { writeFile } from "node:fs/promises";
import { runInThisContext } from "node:vm";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";
import { HttpKv } from "../gateway/src/storeClient.ts";
import type { SessionValue } from "../shared/src/types.ts";
import { Ring } from "../store/src/ring.ts";
import { inject } from "./faults.ts";
import { GATEWAY_URLS, STORE_URLS } from "./stack.ts";

runInThisContext(readFileSync(fileURLToPath(new URL("../client/transport.js", import.meta.url)), "utf8"));
const GameSocket = (globalThis as any).GameSocket;

const { values: opt } = parseArgs({
  options: {
    sessions: { type: "string", default: "10" },
    seconds: { type: "string", default: "20" },
    warmup: { type: "string", default: "2" },
    speed: { type: "string", default: "0" },
    trace: { type: "string", default: fileURLToPath(new URL("traces/synthetic.json", import.meta.url)) },
    faults: { type: "string", default: "" },
    label: { type: "string", default: "" },
    out: { type: "string" },
  },
});
const GATEWAYS = GATEWAY_URLS.split(",");
const STORES = STORE_URLS;
const sessions = Number(opt.sessions);
const seconds = Number(opt.seconds);
const warmup = Number(opt.warmup);
const speed = Number(opt.speed);
const trace = JSON.parse(readFileSync(opt.trace!, "utf8")) as { from: number; think: number; msg: { type: string } }[];
const GATEWAY_DECISIONS = new Set(["gameStart", "finished_redraw"]);

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const pct = (xs: number[], p: number) => {
  const s = [...xs].sort((a, b) => a - b);
  return s.length ? s[Math.min(s.length - 1, Math.ceil((p / 100) * s.length) - 1)]! : NaN;
};
function weightedPct(xs: typeof commits, p: number): number {
  const perMatch = new Map<number, number>();
  for (const x of xs) perMatch.set(x.match, (perMatch.get(x.match) ?? 0) + 1);
  const s = [...xs].sort((a, b) => a.ms - b.ms);
  let sum = 0;
  for (const x of s) if ((sum += 1 / perMatch.get(x.match)!) >= (p / 100) * perMatch.size - 1e-9) return x.ms;
  return s.at(-1)?.ms ?? NaN;
}
const round = (x: number) => Math.round(x * 100) / 100;
async function until(what: string, cond: () => boolean, ms: number) {
  const start = performance.now();
  while (!cond()) {
    if (performance.now() - start > ms) throw new Error(`timeout: ${what}`);
    await sleep(10);
  }
}

const commits: { match: number; t: number; ms: number }[] = [];
const resumeMs: number[] = [];
let start = 0;
let running = true;

class LoadClient {
  socket: any;
  acked = new Set<number>();
  received: number[] = [];
  ready = false;
  deleted = false;
  maxBuffer = 0;
  private waiting = new Map<number, () => void>();
  private lostAt = 0;

  constructor(index: number) {
    const urls = [...GATEWAYS.slice(index % GATEWAYS.length), ...GATEWAYS.slice(0, index % GATEWAYS.length)];
    this.socket = new GameSocket([urls[0]], { reconnectDelay: 100, maxReconnectDelay: 500, log: () => {} });
    this.socket.urls = urls;
    const receive = this.socket._receive.bind(this.socket);
    this.socket._receive = (m: any) => {
      if (m.type === "ack") {
        this.acked.add(m.cid);
        this.waiting.get(m.cid)?.();
        this.waiting.delete(m.cid);
      }
      if (m.type === "resumed" && this.lostAt) {
        resumeMs.push(performance.now() - this.lostAt);
        this.lostAt = 0;
      }
      receive(m);
      this.maxBuffer = Math.max(this.maxBuffer, this.socket.buffer.length);
    };
    this.socket.onclose = () => {
      this.lostAt ||= performance.now();
    };
    this.socket.onmessage = (e: MessageEvent) => {
      const m = JSON.parse(e.data);
      if (m.type === "sessionReady") this.ready = true;
      if (m.type === "sessionDeleted") {
        this.deleted = true;
        this.release();
      }
      if (m.n !== undefined) this.received.push(m.n);
    };
  }

  send(msg: object): Promise<void> {
    this.socket.send(msg);
    const cid = this.socket.cid;
    return new Promise((resolve) => this.waiting.set(cid, resolve));
  }

  reload() {
    this.socket.outbox = [];
    this.socket.buffer = [];
    this.release();
  }

  private release() {
    for (const resolve of this.waiting.values()) resolve();
    this.waiting.clear();
  }
}

class Match {
  players: [LoadClient, LoadClient];
  error: string | undefined;
  // longest time without an acknowledged move
  longestStall = 0;
  reloads = 0;

  readonly index: number;

  constructor(index: number) {
    this.index = index;
    this.players = [new LoadClient(index), new LoadClient(index)];
  }

  async open() {
    const [a, b] = this.players;
    await until("connect", () => a.socket.playerId && b.socket.playerId, 10000);
    const target = storeIds[Math.floor(this.index / GATEWAYS.length) % storeIds.length];
    for (;;) {
      a.socket.send({ type: "createSession" });
      await until("create", () => a.socket.code, 10000);
      const { value } = (await kv2.get<SessionValue>(`session:${a.socket.code}`))!;
      if (ring.walk(`log:${value!.logId}`)[0] === target) break;
      a.socket.send({ type: "cancelSession", code: a.socket.code });
    }
    b.socket.send({ type: "joinSession", code: a.socket.code });
    await until("join", () => a.ready && b.ready, 10000);
  }

  async play() {
    let n = 0;
    let lastAck = performance.now();
    while (running) {
      for (const step of trace) {
        if (!running) return;
        if (speed > 0) {
          await sleep(step.think / speed);
          lastAck = performance.now();
        }
        const sender = this.players[step.from]!;
        const opponent = this.players[1 - step.from]!;
        if (sender.deleted) throw new Error("session deleted");
        const decision = GATEWAY_DECISIONS.has(step.msg.type);
        const number = decision ? undefined : ++n;
        const reloads = this.reloads;
        const t0 = performance.now();
        const acked = sender.send({ ...step.msg, n: number });
        await acked;
        if (sender.deleted) throw new Error("session deleted");
        const now = performance.now();
        this.longestStall = Math.max(this.longestStall, now - lastAck);
        lastAck = now;
        if (!decision && this.reloads === reloads) {
          if (t0 - start > warmup * 1000) commits.push({ match: this.index, t: now - start, ms: now - t0 });
          while (opponent.received.at(-1) !== number && this.reloads === reloads && !opponent.deleted) await nextMessage(opponent);
        }
      }
    }
  }

  reload() {
    this.reloads++;
    this.players.forEach((p) => p.reload());
  }

  async check(kv: HttpKv) {
    const [a, b] = this.players;
    const session = await kv.get<SessionValue>(`session:${a.socket.code}`);
    const result = { acked: a.acked.size + b.acked.size, lost: 0, duplicated: 0, unordered: 0 };
    const log = session?.value ? (await kv.readLog(`log:${session.value.logId}`)).entries : [];
    const stored = new Set(log.map((e) => `${e.sender}|${e.cid}`));
    for (const p of this.players) {
      for (const cid of p.acked) if (!stored.has(`${p.socket.playerId}|${cid}`)) result.lost++;
      result.duplicated += p.received.length - new Set(p.received).size;
      for (let i = 1; i < p.received.length; i++) if (p.received[i]! < p.received[i - 1]!) result.unordered++;
    }
    return result;
  }
}

function nextMessage(c: LoadClient): Promise<void> {
  return new Promise((resolve) => {
    const done = () => {
      clearTimeout(timer);
      c.socket.removeEventListener("message", done);
      resolve();
    };
    const timer = setTimeout(done, 100);
    c.socket.addEventListener("message", done);
  });
}

const health = await (await fetch(GATEWAYS[0]!.replace(/^ws/, "http") + "/health")).json() as { variant: string; w: number };
const kv = new HttpKv(STORES, { r: 3 });
const kv2 = new HttpKv(STORES, { r: 2 });
const status = await (await fetch(STORES.split(",")[0] + "/admin/status")).json() as { members: { id: string }[] };
const storeIds = status.members.map((m) => m.id).sort();
const ring = new Ring(storeIds, 64);
const matches = Array.from({ length: sessions }, (_, i) => new Match(i));
for (let i = 0; i < matches.length; i += 20) await Promise.all(matches.slice(i, i + 20).map((m) => m.open()));

start = performance.now();
const faultLog: { t: number; done: number; command: string }[] = [];
const faults = opt.faults!.split(";").map((x) => x.trim()).filter(Boolean).map(async (f) => {
  const [at, ...command] = f.split(/\s+/);
  await sleep(Number(at) * 1000);
  const text = command.join(" ");
  const t = round((performance.now() - start) / 1000);
  for (const step of text.split("&&").map((x) => x.trim())) {
    if (step === "reload") matches.forEach((m) => m.reload());
    else await inject(step);
  }
  faultLog.push({ t, done: round((performance.now() - start) / 1000), command: text });
});
const playing = matches.map((m) => m.play().catch((e) => (m.error = String(e))));
await sleep(seconds * 1000);
const end = performance.now();
running = false;
await Promise.all(faults);
await Promise.race([Promise.all(playing), sleep(30000)]);
await until("buffers empty", () => matches.every((m) => m.players.every((p) => !p.socket.outbox.length && !p.socket.buffer.length)), 15000).catch(() => {});

const total = { acked: 0, lost: 0, duplicated: 0, unordered: 0 };
for (const m of matches) {
  const r = await m.check(kv).catch(() => m.check(kv2));
  for (const k of Object.keys(total) as (keyof typeof total)[]) total[k] += r[k];
}
const measured = commits.filter((c) => c.t <= end - start);
const ms = measured.map((c) => c.ms);
const timeline = Array.from({ length: Math.ceil(seconds) }, (_, s) => {
  const xs = measured.filter((c) => Math.floor(c.t / 1000) === s).map((c) => c.ms);
  return { second: s, moves: xs.length, p50: round(pct(xs, 50)), p99: round(pct(xs, 99)) };
});
const result = {
  label: opt.label || `${health.variant} W=${health.w}`,
  variant: health.variant,
  w: health.w,
  sessions,
  seconds,
  speed,
  trace: opt.trace!.split(/[\\/]/).at(-1),
  faults: faultLog,
  commit: { n: ms.length, p50: round(weightedPct(measured, 50)), p95: round(weightedPct(measured, 95)), p99: round(weightedPct(measured, 99)), max: round(ms.reduce((a, b) => Math.max(a, b), 0)) },
  movesPerSecond: round(ms.length / (seconds - warmup)),
  resume: { n: resumeMs.length, p50: round(pct(resumeMs, 50)), max: round(Math.max(0, ...resumeMs)) },
  longestStall: round(Math.max(...matches.map((m) => m.longestStall))),
  maxBuffer: Math.max(...matches.flatMap((m) => m.players.map((p) => p.maxBuffer))),
  ...total,
  failedSessions: matches.filter((m) => m.error).map((m) => m.error),
  timeline,
};
for (const m of matches) m.players[0].socket.send({ type: "cancelSession", code: m.players[0].socket.code });
await sleep(500);
if (opt.out) await writeFile(opt.out, JSON.stringify(result, null, 2) + "\n");
const { timeline: _, failedSessions, ...short } = result;
console.log(JSON.stringify({ ...short, failedSessions: failedSessions.length }));
process.exit(0);
