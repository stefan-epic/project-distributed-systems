// Fault injection, locally or on AWS (see stack.ts); also used by load.ts for timed faults.
//   node scripts/faults.ts kill store2 [gateway1 ...]   SIGKILL
//   node scripts/faults.ts start store2                 start again
//   node scripts/faults.ts netem store2 40              delay all outgoing packets of store2 by 40 ms
//   node scripts/faults.ts replicas store2 40           delay only requests from other store nodes
//   node scripts/faults.ts clear store2                 remove the delays
//   node scripts/faults.ts join store4 | leave store4   add a running node to the ring / remove it
import { pathToFileURL } from "node:url";
import { admin, control, execIn, internalStoreUrl } from "./stack.ts";

export async function netem(service: string, delayMs: number): Promise<void> {
  await execIn(service, ["tc", "qdisc", "replace", "dev", "eth0", "root", "netem", "delay", `${delayMs}ms`]);
}

export async function delayReplicas(service: string, delayMs: number): Promise<void> {
  await admin(service, "/admin/fault", { delayMs });
}

export async function clearNetem(service: string): Promise<void> {
  await delayReplicas(service, 0).catch(() => {});
  await execIn(service, ["tc", "qdisc", "del", "dev", "eth0", "root"]).catch(() => {});
}

// join and leave are run by store1 (a leaving store1 by store2)
export async function membership(action: "join" | "leave", id: string): Promise<void> {
  const r = await admin(action === "leave" && id === "store1" ? "store2" : "store1", `/admin/${action}`, action === "join" ? { id, url: internalStoreUrl(id) } : { id });
  if (r.status !== 200) throw new Error(`${action} ${id}: ${r.status} ${JSON.stringify(r.body)}`);
}

export async function inject(command: string): Promise<void> {
  const [action, ...args] = command.trim().split(/\s+/);
  if ((action === "kill" || action === "start") && args.length) await control(action, args);
  else if (action === "netem" && args.length === 2) await netem(args[0]!, Number(args[1]));
  else if (action === "replicas" && args.length === 2) await delayReplicas(args[0]!, Number(args[1]));
  else if (action === "clear" && args.length) await Promise.all(args.map(clearNetem));
  else if ((action === "join" || action === "leave") && args.length === 1) await membership(action, args[0]!);
  else throw new Error(`unknown fault "${command}"`);
}

if (import.meta.url === pathToFileURL(process.argv[1] ?? "").href) {
  await inject(process.argv.slice(2).join(" ")).catch((e) => {
    console.error(String(e.stderr || e.message));
    process.exit(1);
  });
}
