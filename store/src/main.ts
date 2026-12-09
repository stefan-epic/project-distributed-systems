// Starts one store node. Configuration via environment:
//   PORT (7000), HOST (0.0.0.0), DATA_DIR (./data), NODE_ID (store-1), WAL_SYNC (fsync | none)
import { startStoreNode } from "./http.ts";
import type { WalSync } from "./wal.ts";

const node = await startStoreNode({
  port: Number(process.env.PORT ?? 7000),
  host: process.env.HOST ?? "0.0.0.0",
  dataDir: process.env.DATA_DIR ?? "./data",
  nodeId: process.env.NODE_ID ?? "store-1",
  walSync: (process.env.WAL_SYNC as WalSync | undefined) ?? "fsync",
});
console.log(
  `store ${process.env.NODE_ID ?? "store-1"} listening on port ${node.port}, ` +
    `replayed ${node.store.replayed.records} WAL records` +
    (node.store.replayed.truncatedBytes ? `, cut off ${node.store.replayed.truncatedBytes} bytes of an incomplete record` : ""),
);

for (const sig of ["SIGINT", "SIGTERM"] as const) {
  process.on(sig, async () => {
    await node.close();
    process.exit(0);
  });
}
