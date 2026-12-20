// Administration of the store cluster, locally or on AWS (see stack.ts).
//   node scripts/cluster.ts status          membership, keys and hints per node
//   node scripts/cluster.ts join store4     add a running node to the ring
//   node scripts/cluster.ts leave store2    move a node's keys away and remove it
//   node scripts/cluster.ts owner ABCD      gateway that serves the session with code ABCD (live demo)
import { membership } from "./faults.ts";
import { admin, liveStore } from "./stack.ts";

const [cmd, id] = process.argv.slice(2);
if (cmd === "status") {
  for (let i = 1; i <= 5; i++) {
    const s = (await admin(`store${i}`, "/admin/status").catch(() => undefined))?.body;
    if (!s) console.log(`store${i}: not reachable`);
    else console.log(`${s.node}: v${s.version} [${s.members.map((m: any) => `${m.id}:${m.state}`).join(" ")}] down=[${s.down.join(" ")}] keys=${s.keys} hints=${s.hints} moved=${s.stats.movedKeys} keys/${s.stats.movedBytes} B`);
  }
} else if ((cmd === "join" || cmd === "leave") && id) {
  const t0 = performance.now();
  await membership(cmd, id);
  console.log(`${cmd} ${id} done in ${(performance.now() - t0).toFixed(0)} ms`);
} else if (cmd === "owner" && id) {
  console.log((await admin(await liveStore(), `/kv/session:${id.toUpperCase()}`)).body.value?.owner ?? "no such session");
} else {
  console.log("usage: node scripts/cluster.ts status | join <id> | leave <id> | owner <code>");
  process.exit(1);
}
