// Runs load.ts for every variant under the same conditions and prints the medians.
//   node scripts/compare.ts <output dir> [repetitions] [condition,condition,...]
// The stack must be running (docker compose up -d). The order of the variants changes with every
// repetition, so that slow drifts of the machine do not favour one of them.
import { execFile } from "node:child_process";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { promisify } from "node:util";
import { clearNetem, compose, delayReplicas, inject, netem } from "./faults.ts";

const exec = promisify(execFile);
const STORES = ["store1", "store2", "store3"];
const VARIANTS = [
  { label: "A, W=1", env: { VARIANT: "strict", STORE_W: "1" } },
  { label: "A, W=2", env: { VARIANT: "strict", STORE_W: "2" } },
  { label: "A, W=3", env: { VARIANT: "strict", STORE_W: "3" } },
  { label: "B", env: { VARIANT: "assisted", STORE_W: "2" } },
];
const CONDITIONS: Record<string, { sessions: number; seconds: number; delay: [string, number][]; replicas?: number; faults?: string; skip?: string[] }> = {
  none12: { sessions: 12, seconds: 17, delay: [] },
  none48: { sessions: 48, seconds: 17, delay: [] },
  all10ms: { sessions: 12, seconds: 17, delay: STORES.map((s) => [s, 10]) },
  two40ms: { sessions: 12, seconds: 17, delay: [["store2", 40], ["store3", 40]] },
  // 40 ms between the store nodes, none to the gateways: an ack can overtake the replication.
  // store1 stays down until the log is checked; W=3 cannot store moves with two nodes
  crash: { sessions: 30, seconds: 14, delay: [], replicas: 40, faults: "6 kill store1 gateway1", skip: ["A, W=3"] },
};

const [dir, repetitions = "3", names = Object.keys(CONDITIONS).join(",")] = process.argv.slice(2);
if (!dir) throw new Error("usage: node scripts/compare.ts <output dir> [repetitions] [conditions]");
await mkdir(dir, { recursive: true });
const median = (xs: number[]) => [...xs].sort((a, b) => a - b)[Math.floor((xs.length - 1) / 2)]!;
const results: { condition: string; variant: string; r: any }[] = [];

for (const name of names.split(",")) {
  const c = CONDITIONS[name]!;
  for (let rep = 0; rep < Number(repetitions); rep++) {
    for (let i = 0; i < VARIANTS.length; i++) {
      const v = VARIANTS[(i + rep) % VARIANTS.length]!;
      if (c.skip?.includes(v.label)) continue;
      await compose(["up", "-d", "--wait", ...STORES]);
      await compose(["up", "-d", "--wait", "--force-recreate", "--no-deps", "gateway1", "gateway2"], v.env);
      for (const s of STORES) await clearNetem(s);
      for (const [s, ms] of c.delay) await netem(s, ms);
      if (c.replicas) for (const s of STORES) await delayReplicas(s, c.replicas);
      await new Promise((r) => setTimeout(r, 3000));
      const file = `${dir}/${name}_${v.label.replace(/\W+/g, "")}_${rep + 1}.json`;
      const args = ["scripts/load.ts", "--sessions", String(c.sessions), "--seconds", String(c.seconds), "--label", v.label, "--out", file];
      await exec(process.execPath, c.faults ? [...args, "--faults", c.faults] : args, { env: process.env, maxBuffer: 1 << 24 });
      const r = JSON.parse(await readFile(file, "utf8"));
      results.push({ condition: name, variant: v.label, r });
      console.log(name, v.label, `#${rep + 1}`, JSON.stringify(r.commit), `${r.movesPerSecond}/s lost=${r.lost}/${r.acked} failed=${r.failedSessions.length}`);
      if (c.faults) await inject("start store1 gateway1");
    }
  }
}
for (const s of STORES) await clearNetem(s);

let table = "condition  variant  p50  p95  p99  moves/s  resume_p50  lost(per run)  acked  failed\n";
for (const name of names.split(",")) {
  for (const v of VARIANTS) {
    const rs = results.filter((x) => x.condition === name && x.variant === v.label).map((x) => x.r);
    if (!rs.length) continue;
    const m = (f: (r: any) => number) => median(rs.map(f)).toFixed(1);
    table += `${name.padEnd(9)} ${v.label.padEnd(7)} ${m((r) => r.commit.p50)} ${m((r) => r.commit.p95)} ${m((r) => r.commit.p99)} ${m((r) => r.movesPerSecond)} ${m((r) => r.resume.p50 ?? 0)} ${rs.map((r) => r.lost).join("/")} ${rs.map((r) => r.acked).join("/")} ${rs.map((r) => r.failedSessions.length).join("/")}\n`;
  }
}
await writeFile(`${dir}/summary.txt`, table);
console.log(table);
