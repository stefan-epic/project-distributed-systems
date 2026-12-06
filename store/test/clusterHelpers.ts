// Starts store clusters in-process for tests.
import { createServer } from "node:net";
import { mkdtemp } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { startStoreNode, type StoreNode } from "../src/http.ts";
import type { Member } from "../src/membership.ts";

export const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

export async function freePort(): Promise<number> {
  return new Promise((resolve) => {
    const s = createServer();
    s.listen(0, "127.0.0.1", () => {
      const port = (s.address() as any).port;
      s.close(() => resolve(port));
    });
  });
}

export interface NodeSpec {
  id: string;
  port: number;
  dir: string;
}

export const FAST = { rpcTimeoutMs: 300, pingMs: 100, handoffMs: 200 };

export async function specs(count: number, prefix = "s"): Promise<NodeSpec[]> {
  const out: NodeSpec[] = [];
  for (let i = 1; i <= count; i++) {
    out.push({ id: `${prefix}${i}`, port: await freePort(), dir: await mkdtemp(join(tmpdir(), `nlam-${prefix}${i}-`)) });
  }
  return out;
}

export const seedsOf = (ns: NodeSpec[]): Member[] => ns.map((n) => ({ id: n.id, url: `http://127.0.0.1:${n.port}`, state: "active" }));

export function startNode(n: NodeSpec, seeds: Member[]): Promise<StoreNode> {
  return startStoreNode({ port: n.port, dataDir: n.dir, nodeId: n.id, seeds, walSync: "none", cluster: FAST });
}

export async function startCluster(count: number, prefix = "s") {
  const ns = await specs(count, prefix);
  const seeds = seedsOf(ns);
  const nodes = await Promise.all(ns.map((n) => startNode(n, seeds)));
  return { ns, seeds, nodes };
}

export async function call(node: { url: string }, method: string, path: string, body?: unknown) {
  const r = await fetch(node.url + path, {
    method,
    headers: body === undefined ? undefined : { "content-type": "application/json" },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  return { status: r.status, body: (await r.json().catch(() => ({}))) as any };
}

export async function until(cond: () => boolean | Promise<boolean>, ms = 5000, step = 25): Promise<void> {
  const start = Date.now();
  while (!(await cond())) {
    if (Date.now() - start > ms) throw new Error("timeout waiting for condition");
    await sleep(step);
  }
}

export const k = (key: string) => encodeURIComponent(key);
