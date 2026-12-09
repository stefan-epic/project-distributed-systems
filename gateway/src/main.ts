// Starts one gateway. Configuration via environment:
//   PORT (8080), HOST (0.0.0.0), STORE_URL (http://localhost:7000), GATEWAY_ID (gateway-1),
//   RECONNECT_WAIT_MS (20000)
import { startGateway } from "./gateway.ts";
import { HttpKv } from "./storeClient.ts";

const storeUrl = process.env.STORE_URL ?? "http://localhost:7000";
const gw = await startGateway({
  store: new HttpKv(storeUrl),
  port: Number(process.env.PORT ?? 8080),
  host: process.env.HOST ?? "0.0.0.0",
  gatewayId: process.env.GATEWAY_ID ?? "gateway-1",
  reconnectWaitMs: Number(process.env.RECONNECT_WAIT_MS ?? 20000),
});
console.log(`## ${gw.gateway.id} is up on port ${gw.port}, store at ${storeUrl} ##`);

for (const sig of ["SIGINT", "SIGTERM"] as const) {
  process.on(sig, async () => {
    await gw.close();
    process.exit(0);
  });
}
