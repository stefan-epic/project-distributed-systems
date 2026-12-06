// Starts one store node. Configuration via environment:
//   PORT (7000), HOST (0.0.0.0), DATA_DIR (./data), NODE_ID (store-1), WAL_SYNC (fsync | none)
//   NODE_URL     URL under which the other nodes reach this node (default http://<NODE_ID>:<PORT>)
//   SEEDS        initial members "id=url,id=url" (default: this node alone); a node that is not in
//                SEEDS starts outside the ring and becomes a member with POST /admin/join
//   N (3), VNODES (64), RPC_TIMEOUT_MS (500), PING_MS (500), HANDOFF_MS (1000)
import { startStoreNode } from "./http.ts";
import { parseSeeds } from "./membership.ts";
import type { WalSync } from "./wal.ts";

const id = process.env.NODE_ID ?? "store-1";
const port = Number(process.env.PORT ?? 7000);
const env = (k: string, d: number) => (process.env[k] ? Number(process.env[k]) : d);

const node = await startStoreNode({
  port,
  host: process.env.HOST ?? "0.0.0.0",
  dataDir: process.env.DATA_DIR ?? "./data",
  nodeId: id,
  advertiseUrl: process.env.NODE_URL ?? (process.env.SEEDS ? `http://${id}:${port}` : undefined),
  seeds: parseSeeds(process.env.SEEDS),
  walSync: (process.env.WAL_SYNC as WalSync | undefined) ?? "fsync",
  cluster: {
    n: env("N", 3),
    vnodes: env("VNODES", 64),
    rpcTimeoutMs: env("RPC_TIMEOUT_MS", 500),
    pingMs: env("PING_MS", 500),
    handoffMs: env("HANDOFF_MS", 1000),
  },
});
const view = node.cluster.membership.view;
console.log(
  `store ${id} listening on port ${node.port}, replayed ${node.store.replayed.records} WAL records` +
    (node.store.replayed.truncatedBytes ? `, cut off ${node.store.replayed.truncatedBytes} bytes of an incomplete record` : "") +
    `; membership v${view.version}: ${view.members.map((m) => `${m.id}(${m.state})`).join(", ")}`,
);

for (const sig of ["SIGINT", "SIGTERM"] as const) {
  process.on(sig, async () => {
    await node.close();
    process.exit(0);
  });
}
