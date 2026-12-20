// Where the services run and how the scripts control them: the local Docker Compose stack, or the
// AWS deployment when HOSTS_FILE names the hosts.json written by Terraform (deploy/aws). On AWS
// every service runs in its own container on its own VM and is controlled with svc.sh over ssh.
import { execFile } from "node:child_process";
import { readFileSync } from "node:fs";
import { promisify } from "node:util";

const exec = promisify(execFile);

type Hosts = Record<string, { ip: string; public?: string }>;
export const hosts: Hosts | undefined = process.env.HOSTS_FILE ? JSON.parse(readFileSync(process.env.HOSTS_FILE, "utf8")) : undefined;
export const onAws = hosts !== undefined;
const number = (service: string) => Number(service.replace(/\D/g, ""));

// URL of a store node as seen by the scripts
export function storeUrl(id: string): string {
  return hosts ? `http://${hosts[id]!.ip}:7000` : `http://localhost:${7000 + number(id)}`;
}

// URL of a store node as seen by the other store nodes
export function internalStoreUrl(id: string): string {
  return hosts ? `http://${hosts[id]!.ip}:7000` : `http://${id}:7000`;
}

export const STORE_URLS = process.env.STORE_URLS ?? ["store1", "store2", "store3"].map(storeUrl).join(",");
export const GATEWAY_URLS = process.env.GATEWAY_URLS ?? (hosts ? ["gateway1", "gateway2"].map((g) => `ws://${hosts![g]!.ip}:8080`).join(",") : "ws://localhost:8080,ws://localhost:8081");

export async function compose(args: string[], env: Record<string, string> = {}): Promise<string> {
  return (await exec("docker", ["compose", ...args], { env: { ...process.env, ...env }, maxBuffer: 1 << 24 })).stdout;
}

async function ssh(service: string, args: string[]): Promise<string> {
  const target = `ec2-user@${hosts![service]!.ip}`;
  const options = ["-o", "StrictHostKeyChecking=no", "-o", "UserKnownHostsFile=/dev/null", "-o", "LogLevel=ERROR", "-o", "ConnectTimeout=5"];
  return (await exec("ssh", [...options, target, "sudo", "/opt/nlam/svc.sh", ...args], { maxBuffer: 1 << 24 })).stdout;
}

// kill (SIGKILL), start, pause, unpause
export async function control(action: string, services: string[]): Promise<void> {
  if (!hosts) await compose([action, ...services]);
  else await Promise.all(services.map((s) => ssh(s, [action])));
}

// Starts the services if they are not running and waits until they are healthy
export async function up(services: string[]): Promise<void> {
  if (!hosts) await compose(["up", "-d", "--wait", ...services]);
  else await Promise.all(services.map((s) => ssh(s, ["up"])));
}

// Starts the services again with other environment variables (VARIANT, STORE_W)
export async function recreate(services: string[], env: Record<string, string>): Promise<void> {
  if (!hosts) await compose(["up", "-d", "--wait", "--force-recreate", "--no-deps", ...services], env);
  else await Promise.all(services.map((s) => ssh(s, ["recreate", ...Object.entries(env).map(([k, v]) => `${k}=${v}`)])));
}

// Deletes the data of all store nodes and starts store1-3 as a new cluster; store4/5 run outside the ring
export async function resetStores(): Promise<void> {
  const all = ["store1", "store2", "store3", "store4", "store5"];
  if (!hosts) {
    await compose(["--profile", "scale", "rm", "-f", "-s", ...all]);
    const project = (await compose(["config", "--format", "json"]).then((x) => JSON.parse(x).name)) as string;
    await exec("docker", ["volume", "rm", "-f", ...all.map((s) => `${project}_${s}-data`)]);
    await compose(["--profile", "scale", "up", "-d", "--wait", ...all]);
  } else await Promise.all(all.filter((s) => hosts![s]).map((s) => ssh(s, ["reset"])));
}

export async function execIn(service: string, command: string[]): Promise<void> {
  if (!hosts) await compose(["exec", "-T", service, ...command]);
  else await ssh(service, ["exec", ...command]);
}

export async function admin(id: string, path: string, body?: unknown): Promise<{ status: number; body: any }> {
  const r = await fetch(`${storeUrl(id)}${path}`, {
    method: body === undefined ? "GET" : "POST",
    headers: body === undefined ? undefined : { "content-type": "application/json" },
    body: body === undefined ? undefined : JSON.stringify(body),
    signal: AbortSignal.timeout(300_000),
  });
  return { status: r.status, body: await r.json().catch(() => ({})) };
}
