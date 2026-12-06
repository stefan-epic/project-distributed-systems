// Latency measurement: move commit latency through gateway + store.
//   node scripts/bench.ts [sessions] [movesPerSession] [thinkMs]
//   GATEWAY_URLS=ws://localhost:8080,ws://localhost:8081  sessions are spread over the gateways
//   (the store's write quorum is set on the gateways: STORE_W=2 docker compose up -d)
// Each session has two players; player A sends moves one after another and waits for the ack.
// Commit latency = time from sending a move until its ack (= the move is in the store log).
// Delivery latency = time from sending until the opponent receives it.
import { Player, pair, sleep } from "../gateway/test/helpers.ts";

const URLS = (process.env.GATEWAY_URLS ?? process.env.GATEWAY_URL ?? "ws://localhost:8080,ws://localhost:8081").split(",");
const sessions = Number(process.argv[2] ?? 10);
const moves = Number(process.argv[3] ?? 200);
const thinkMs = Number(process.argv[4] ?? 0);

const pct = (xs: number[], p: number) => {
  const s = [...xs].sort((a, b) => a - b);
  return s[Math.min(s.length - 1, Math.ceil((p / 100) * s.length) - 1)]!;
};
const fmt = (xs: number[]) => `p50 ${pct(xs, 50).toFixed(2)} ms, p95 ${pct(xs, 95).toFixed(2)} ms, p99 ${pct(xs, 99).toFixed(2)} ms`;

const commit: number[] = [];
const failures: string[] = [];
const delivery: number[] = [];

async function runSession(i: number) {
  const { a, b } = await pair(URLS[i % URLS.length]!, new Player(`BA${i}`), new Player(`BB${i}`));
  const sentAt = new Map<number, number>();
  b.ws.on("message", (raw) => {
    const m = JSON.parse(raw.toString());
    if (m.type === "move" && m.msg.type === "play") delivery.push(performance.now() - sentAt.get(m.msg.n)!);
  });
  for (let n = 1; n <= moves; n++) {
    const t0 = performance.now();
    sentAt.set(n, t0);
    const cid = a.move({ type: "play", n, card: { filename: "geralt" }, row: "self-close" });
    await new Promise<void>((resolve, reject) => {
      const onMsg = (raw: any) => {
        const m = JSON.parse(raw.toString());
        if (m.type === "ack" && m.cid === cid) {
          commit.push(performance.now() - t0);
          a.ws.off("message", onMsg);
          a.ws.off("close", onClose);
          resolve();
        }
      };
      const onClose = (c: number, reason: Buffer) => reject(new Error(`session ${a.code}: closed by gateway at move ${n} (${c} ${reason})`));
      a.ws.on("message", onMsg);
      a.ws.once("close", onClose);
    });
    if (thinkMs) await sleep(thinkMs);
  }
  await sleep(200);
  a.send({ type: "cancelSession", code: a.code });
  await sleep(50);
  a.close();
  b.close();
}

const t0 = performance.now();
await Promise.all(Array.from({ length: sessions }, (_, i) => runSession(i).catch((e) => void failures.push(String(e)))));
const secs = (performance.now() - t0) / 1000;
console.log(`sessions=${sessions} moves/session=${moves} think=${thinkMs}ms gateways=${URLS.length}`);
console.log(`commit   (send -> ack):      ${fmt(commit)}  (n=${commit.length})`);
console.log(`delivery (send -> opponent): ${fmt(delivery)}  (n=${delivery.length})`);
console.log(`throughput: ${(commit.length / secs).toFixed(0)} moves/s over ${secs.toFixed(1)} s`);
if (failures.length) console.log(`FAILED sessions: ${failures.length}\n  ${failures.join("\n  ")}`);
process.exit(failures.length ? 1 : 0);
