// Exports the message sequence and think times of a played match as a trace for load.ts.
//   node scripts/trace.ts <session code> scripts/traces/match1.json      (while the session exists)
import { writeFile } from "node:fs/promises";
import { HttpKv } from "../gateway/src/storeClient.ts";
import type { SessionValue } from "../shared/src/types.ts";

const [code, file] = process.argv.slice(2);
if (!code || !file) {
  console.log("usage: node scripts/trace.ts <session code> <file>");
  process.exit(1);
}
const kv = new HttpKv(process.env.STORE_URLS ?? "http://localhost:7001,http://localhost:7002,http://localhost:7003");
const session = await kv.get<SessionValue>(`session:${code.toUpperCase()}`);
if (!session?.value) throw new Error(`session ${code} not found`);
const { entries } = await kv.readLog(`log:${session.value.logId}`);
let last = 0;
const steps = entries
  .filter((e) => e.sender !== "gateway")
  .map((e) => {
    const think = last && e.at ? Math.max(0, e.at - last) : 0;
    last = e.at ?? last;
    return { from: session.value!.players.indexOf(e.sender), think, msg: e.payload };
  });
await writeFile(file, "[\n" + steps.map((s) => "  " + JSON.stringify(s)).join(",\n") + "\n]\n");
console.log(`${steps.length} messages written to ${file}`);
