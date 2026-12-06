// Administration of the store cluster in the Docker Compose stack.
//   node scripts/cluster.ts status                 membership, keys and hints per node
//   node scripts/cluster.ts join store4            add a running node to the ring
//   node scripts/cluster.ts leave store2           move a node's keys away and remove it
//   node scripts/cluster.ts fault store2 300 0.1   delay (ms) / drop rate of its internal requests
// Store node storeN is reachable from the host at http://localhost:700N.
const [cmd, id, ...rest] = process.argv.slice(2);
if ((cmd === "join" || cmd === "leave") && rest.length) {
  console.log(`unexpected argument "${rest.join(" ")}": write the node id without a space, e.g. store4`);
  process.exit(1);
}
const host = (node: string) => `http://localhost:${7000 + Number(node.replace(/\D/g, ""))}`;
const ADMIN = process.env.ADMIN_NODE ?? "store1";

async function call(url: string, method = "GET", body?: unknown) {
  const r = await fetch(url, {
    method,
    headers: body === undefined ? undefined : { "content-type": "application/json" },
    body: body === undefined ? undefined : JSON.stringify(body),
    signal: AbortSignal.timeout(300_000),
  });
  return { status: r.status, body: (await r.json().catch(() => ({}))) as any };
}

if (cmd === "status") {
  for (let i = 1; i <= 5; i++) {
    try {
      const s = (await call(`${host(`store${i}`)}/admin/status`)).body;
      console.log(
        `${s.node}: membership v${s.version} [${s.members.map((m: any) => `${m.id}:${m.state}`).join(" ")}]` +
          ` down=[${s.down.join(" ")}] keys=${s.keys} hints=${s.hints}` +
          ` moved=${s.stats.movedKeys} keys/${s.stats.movedBytes} B repairs=${s.stats.readRepairs} forwarded=${s.stats.forwarded}`,
      );
    } catch {
      console.log(`store${i}: not reachable`);
    }
  }
} else if (cmd === "join" && id) {
  const t0 = performance.now();
  const r = await call(`${host(ADMIN)}/admin/join`, "POST", { id, url: `http://${id}:7000` });
  console.log(r.status, JSON.stringify(r.body), `${(performance.now() - t0).toFixed(0)} ms`);
  if (r.status !== 200) process.exit(1);
} else if (cmd === "leave" && id) {
  const t0 = performance.now();
  const r = await call(`${host(id === ADMIN ? "store2" : ADMIN)}/admin/leave`, "POST", { id });
  console.log(r.status, JSON.stringify(r.body), `${(performance.now() - t0).toFixed(0)} ms`);
  if (r.status !== 200) process.exit(1);
} else if (cmd === "fault" && id) {
  const r = await call(`${host(id)}/admin/fault`, "POST", { delayMs: Number(rest[0] ?? 0), dropRate: Number(rest[1] ?? 0) });
  console.log(r.status, JSON.stringify(r.body));
} else {
  console.log("usage: node scripts/cluster.ts status | join <id> | leave <id> | fault <id> <delayMs> <dropRate>");
  process.exit(1);
}
