// Where the services run and how the scripts control them: the local Docker Compose stack, or on
// AWS (deploy/aws) when HOSTS_FILE names the hosts.json with the private IP of every service.
// On AWS every service has its own VM and its container is controlled with svc.sh over ssh.
import { execFile } from "node:child_process";
import { readFileSync } from "node:fs";
import { promisify } from "node:util";

const exec = promisify(execFile);
const hosts: Record<string, string> | undefined = process.env.HOSTS_FILE ? JSON.parse(readFileSync(process.env.HOSTS_FILE, "utf8")) : undefined;

// URL of a store node for the scripts; inside the Compose network the nodes use http://storeN:7000
export const storeUrl = (id: string) => (hosts ? `http://${hosts[id]}:7000` : `http://localhost:${7000 + Number(id.slice(5))}`);
export const internalStoreUrl = (id: string) => (hosts ? storeUrl(id) : `http://${id}:7000`);
export const STORE_URLS = ["store1", "store2", "store3"].map(storeUrl).join(",");
export const GATEWAY_URLS = hosts ? `ws://${hosts.gateway1}:8080,ws://${hosts.gateway2}:8080` : "ws://localhost:8080,ws://localhost:8081";

export async function compose(args: string[], env: Record<string, string> = {}): Promise<void> {
  await exec("docker", ["compose", ...args], { env: { ...process.env, ...env } });
}

async function svc(service: string, args: string[]): Promise<void> {
  const options = ["-o", "StrictHostKeyChecking=no", "-o", "UserKnownHostsFile=/dev/null", "-o", "LogLevel=ERROR"];
  await exec("ssh", [...options, `ec2-user@${hosts![service]}`, "sudo", "/opt/nlam/svc.sh", ...args]);
}

// action: kill (SIGKILL) or start
export async function control(action: string, services: string[]): Promise<void> {
  if (!hosts) await compose([action, ...services]);
  else await Promise.all(services.map((s) => svc(s, [action])));
}

// Starts the services if they are not running and waits until they are healthy
export async function up(services: string[]): Promise<void> {
  if (!hosts) await compose(["up", "-d", "--wait", ...services]);
  else await Promise.all(services.map((s) => svc(s, ["up"])));
}

// Starts the services again with other environment variables (VARIANT, STORE_W)
export async function recreate(services: string[], env: Record<string, string>): Promise<void> {
  if (!hosts) await compose(["up", "-d", "--wait", "--force-recreate", "--no-deps", ...services], env);
  else await Promise.all(services.map((s) => svc(s, ["recreate", ...Object.entries(env).map(([k, v]) => `${k}=${v}`)])));
}

// Deletes the data of all store nodes and starts store1-3 as a new cluster; store4/5 run outside the ring
export async function resetStores(): Promise<void> {
  if (!hosts) {
    await compose(["--profile", "scale", "down", "-v"]);
    await compose(["--profile", "scale", "up", "-d", "--wait"]);
  } else await Promise.all(["store1", "store2", "store3", "store4", "store5"].map((s) => svc(s, ["reset"])));
}

export async function execIn(service: string, command: string[]): Promise<void> {
  if (!hosts) await compose(["exec", "-T", service, ...command]);
  else await svc(service, ["exec", ...command]);
}

export async function admin(id: string, path: string, body?: unknown): Promise<{ status: number; body: any }> {
  const r = await fetch(storeUrl(id) + path, {
    method: body === undefined ? "GET" : "POST",
    headers: { "content-type": "application/json" },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  return { status: r.status, body: await r.json().catch(() => ({})) };
}

// First of store1-3 that answers (other than `except`), to send admin requests to while nodes are down
export async function liveStore(except?: string): Promise<string> {
  for (const id of ["store1", "store2", "store3"]) if (id !== except && (await admin(id, "/health").catch(() => undefined))) return id;
  throw new Error("no store node reachable");
}
