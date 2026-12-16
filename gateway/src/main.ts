// Starts one gateway. Configuration via environment:
//   PORT (8080), HOST (0.0.0.0), GATEWAY_ID (gateway-1), RECONNECT_WAIT_MS (20000)
//   STORE_URLS   store nodes, comma-separated (default http://localhost:7000; STORE_URL also works)
//   STORE_R, STORE_W   read / write quorum for every request (default 2 / 2)
//   VARIANT      strict (A, default): ack after W replicas; assisted (B): ack after one replica
//   PEERS        the other gateways: "id|publicWsUrl|healthHttpUrl,..." (default: none)
//   PUBLIC_URL   WebSocket URL of this gateway as clients reach it (for the peers' redirects)
import { startGateway, type GatewayPeer } from "./gateway.ts";
import { HttpKv } from "./storeClient.ts";
import { strategy } from "../../shared/src/replication.ts";

const storeUrls = process.env.STORE_URLS ?? process.env.STORE_URL ?? "http://localhost:7000";
const peers: GatewayPeer[] = (process.env.PEERS ?? "")
  .split(",")
  .map((x) => x.trim())
  .filter(Boolean)
  .map((x) => {
    const [id, url, healthUrl] = x.split("|");
    return { id: id!, url: url!, healthUrl: healthUrl ?? url!.replace(/^ws/, "http") + "/health" };
  });
const store = new HttpKv(storeUrls, { r: Number(process.env.STORE_R ?? 2), w: Number(process.env.STORE_W ?? 2) });
const variant = strategy(process.env.VARIANT, store.w);
if (variant.name === "assisted" && (store.w < 2 || store.r < 2)) throw new Error("VARIANT=assisted needs STORE_R and STORE_W of at least 2");
const gw = await startGateway({
  store,
  strategy: variant,
  port: Number(process.env.PORT ?? 8080),
  host: process.env.HOST ?? "0.0.0.0",
  gatewayId: process.env.GATEWAY_ID ?? "gateway-1",
  reconnectWaitMs: Number(process.env.RECONNECT_WAIT_MS ?? 20000),
  peers,
  publicUrl: process.env.PUBLIC_URL,
});
console.log(
  `## ${gw.gateway.id} is up on port ${gw.port}; store ${storeUrls} (R=${store.r}, W=${store.w}), variant ${variant.name}; ` +
    `peers: ${peers.map((p) => p.id).join(", ") || "none"} ##`,
);

for (const sig of ["SIGINT", "SIGTERM"] as const) {
  process.on(sig, async () => {
    await gw.close();
    process.exit(0);
  });
}
