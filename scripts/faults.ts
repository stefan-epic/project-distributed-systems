// Fault injection for the Docker Compose stack; also used by load.ts for timed faults.
//   node scripts/faults.ts kill store2 [gateway1 ...]   SIGKILL
//   node scripts/faults.ts start store2                 start again
//   node scripts/faults.ts pause | unpause store2       freeze the process
//   node scripts/faults.ts netem store2 40 5 1          delay 40 ms +- 5 ms, 1 % loss on outgoing packets
//   node scripts/faults.ts replicas store2 40           delay only requests from other store nodes
//   node scripts/faults.ts clear store2                 remove the delays
import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { pathToFileURL } from "node:url";

const exec = promisify(execFile);

export async function compose(args: string[], env: Record<string, string> = {}): Promise<string> {
  return (await exec("docker", ["compose", ...args], { env: { ...process.env, ...env }, maxBuffer: 1 << 24 })).stdout;
}

export async function netem(service: string, delayMs: number, jitterMs = 0, lossPercent = 0): Promise<void> {
  const rule = ["delay", `${delayMs}ms`, ...(jitterMs ? [`${jitterMs}ms`] : []), ...(lossPercent ? ["loss", `${lossPercent}%`] : [])];
  await compose(["exec", "-T", service, "tc", "qdisc", "replace", "dev", "eth0", "root", "netem", ...rule]);
}

export async function delayReplicas(service: string, delayMs: number): Promise<void> {
  await fetch(`http://localhost:${7000 + Number(service.replace(/\D/g, ""))}/admin/fault`, { method: "POST", body: JSON.stringify({ delayMs }) });
}

export async function clearNetem(service: string): Promise<void> {
  await delayReplicas(service, 0).catch(() => {});
  await compose(["exec", "-T", service, "tc", "qdisc", "del", "dev", "eth0", "root"]).catch(() => {});
}

export async function inject(command: string): Promise<void> {
  const [action, ...args] = command.trim().split(/\s+/);
  if (["kill", "start", "pause", "unpause"].includes(action!) && args.length) await compose([action!, ...args]);
  else if (action === "netem" && args.length >= 2) await netem(args[0]!, Number(args[1]), Number(args[2] ?? 0), Number(args[3] ?? 0));
  else if (action === "replicas" && args.length === 2) await delayReplicas(args[0]!, Number(args[1]));
  else if (action === "clear" && args.length) await Promise.all(args.map(clearNetem));
  else throw new Error(`unknown fault "${command}"`);
}

if (import.meta.url === pathToFileURL(process.argv[1] ?? "").href) {
  await inject(process.argv.slice(2).join(" ")).catch((e) => {
    console.error(String(e.stderr || e.message));
    process.exit(1);
  });
}
