// MS5 experiments: runs load.ts for the variants of each experiment under the same conditions,
// locally or on AWS (HOSTS_FILE, see stack.ts). Plots: report/figures/make_plots.py.
//   node scripts/experiments.ts <output dir> <experiment,...> [repetitions]
//     load      6 to 96 concurrent matches without added delay
//     slow      0 to 80 ms delay on two of the three store nodes
//     crash     a store node and a gateway killed together, also with all pages reloaded right after,
//               and two of three store nodes down for 10 s
//     elastic   store4 and store5 join and store5 leaves again under load
// Every experiment starts with empty store nodes. The order of the variants changes with every
// repetition. Results that already exist are kept, so an interrupted run can be continued.
import { execFile } from "node:child_process";
import { existsSync } from "node:fs";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { promisify } from "node:util";
import { clearNetem, delayReplicas, inject, netem } from "./faults.ts";
import { admin, recreate, resetStores, up } from "./stack.ts";

const exec = promisify(execFile);
const STORES = ["store1", "store2", "store3"];
const VARIANTS: Record<string, Record<string, string>> = {
  "A, W=1": { VARIANT: "strict", STORE_W: "1" },
  "A, W=2": { VARIANT: "strict", STORE_W: "2" },
  "A, W=3": { VARIANT: "strict", STORE_W: "3" },
  B: { VARIANT: "assisted", STORE_W: "2" },
};
const ALL = Object.keys(VARIANTS);
const NO_W3 = ["A, W=1", "A, W=2", "B"];

type Run = {
  name: string;
  sessions: number;
  seconds: number;
  variants: string[];
  netem?: [string, number][];
  replicas?: number;
  speed?: number;
  faults?: string;
  after?: string;
  reset?: boolean;
};
const EXPERIMENTS: Record<string, Run[]> = {
  load: [6, 12, 24, 48, 96].map((n) => ({ name: `s${n}`, sessions: n, seconds: 15, variants: ALL })),
  slow: [0, 10, 20, 40, 80].map((d) => ({
    name: `d${d}`,
    sessions: 12,
    seconds: 15,
    variants: ALL,
    netem: d ? ([["store2", d], ["store3", d]] as [string, number][]) : [],
  })),
  // 40 ms between the store nodes, so that an ack can overtake the replication; W=3 cannot store
  // moves with two nodes. In "reload" all players lose their buffers right after the crash.
  // "twodown" uses think times: without them every match reaches the gateway's decisions (coin toss,
  // end of the redraw) many times per second, and these always need two replicas.
  crash: [
    { name: "crash", sessions: 30, seconds: 14, variants: NO_W3, replicas: 40, faults: "6 kill store1 gateway1", after: "start store1 gateway1" },
    { name: "reload", sessions: 30, seconds: 14, variants: NO_W3, replicas: 40, faults: "6 kill store1 gateway1 && reload", after: "start store1 gateway1" },
    { name: "twodown", sessions: 12, seconds: 30, speed: 5, variants: NO_W3, faults: "8 kill store2 store3; 18 start store2 store3" },
  ],
  elastic: [
    { name: "elastic", sessions: 24, seconds: 70, variants: ["A, W=2", "B"], faults: "10 join store4; 30 join store5; 50 leave store5", reset: true },
  ],
};

const [dir, names, repetitions = "3"] = process.argv.slice(2);
if (!dir || !names) throw new Error("usage: node scripts/experiments.ts <output dir> <load,slow,crash,elastic> [repetitions]");
const median = (xs: number[]) => [...xs].sort((a, b) => a - b)[Math.floor((xs.length - 1) / 2)]!;

async function clusterStats() {
  const stats: Record<string, unknown> = {};
  for (const id of ["store1", "store2", "store3", "store4", "store5"]) {
    const s = await admin(id, "/admin/status").catch(() => undefined);
    if (s?.status === 200) stats[id] = { keys: s.body.keys, members: s.body.members.map((m: any) => `${m.id}:${m.state}`), ...s.body.stats };
  }
  return stats;
}

for (const experiment of names.split(",")) {
  const runs = EXPERIMENTS[experiment];
  if (!runs) throw new Error(`unknown experiment ${experiment}`);
  await mkdir(`${dir}/${experiment}`, { recursive: true });
  let fresh = false;
  const results: { run: string; variant: string; r: any }[] = [];
  for (const run of runs) {
    for (let rep = 0; rep < Number(repetitions); rep++) {
      for (let i = 0; i < run.variants.length; i++) {
        const variant = run.variants[(i + rep) % run.variants.length]!;
        const file = `${dir}/${experiment}/${run.name}_${variant.replace(/\W+/g, "")}_${rep + 1}.json`;
        if (!existsSync(file)) {
          if (!fresh || run.reset) await resetStores();
          fresh = true;
          await up(STORES);
          await recreate(["gateway1", "gateway2"], VARIANTS[variant]!);
          for (const s of STORES) await clearNetem(s);
          for (const [s, ms] of run.netem ?? []) await netem(s, ms);
          if (run.replicas) for (const s of STORES) await delayReplicas(s, run.replicas);
          await new Promise((r) => setTimeout(r, 3000));
          const args = ["scripts/load.ts", "--sessions", String(run.sessions), "--seconds", String(run.seconds), "--speed", String(run.speed ?? 0), "--label", variant, "--out", file];
          await exec(process.execPath, run.faults ? [...args, "--faults", run.faults] : args, { env: process.env, maxBuffer: 1 << 24 });
          const r = JSON.parse(await readFile(file, "utf8"));
          r.cluster = await clusterStats();
          await writeFile(file, JSON.stringify(r, null, 2) + "\n");
          if (run.after) await inject(run.after);
        }
        const r = JSON.parse(await readFile(file, "utf8"));
        results.push({ run: run.name, variant, r });
        console.log(experiment, run.name, variant, `#${rep + 1}`, JSON.stringify(r.commit), `${r.movesPerSecond}/s lost=${r.lost}/${r.acked} stall=${r.longestStall} failed=${r.failedSessions.length}`);
      }
    }
  }
  for (const s of STORES) await clearNetem(s);

  let table = "run       variant  p50  p95  p99  moves/s  resume_p50  stall_ms  lost(per run)  acked  failed\n";
  for (const run of runs) {
    for (const v of run.variants) {
      const rs = results.filter((x) => x.run === run.name && x.variant === v).map((x) => x.r);
      if (!rs.length) continue;
      const m = (f: (r: any) => number) => median(rs.map(f)).toFixed(1);
      table += `${run.name.padEnd(9)} ${v.padEnd(7)} ${m((r) => r.commit.p50)} ${m((r) => r.commit.p95)} ${m((r) => r.commit.p99)} ${m((r) => r.movesPerSecond)} ${m((r) => r.resume.p50 || 0)} ${m((r) => r.longestStall)} ${rs.map((r) => r.lost).join("/")} ${rs.map((r) => r.acked).join("/")} ${rs.map((r) => r.failedSessions.length).join("/")}\n`;
    }
  }
  await writeFile(`${dir}/${experiment}/summary.txt`, table);
  console.log(table);
}
