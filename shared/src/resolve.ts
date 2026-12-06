// Name resolution for calls between the services.
// fetch() resolves host names with getaddrinfo, which runs on libuv's small thread pool (4
// threads). In Docker, resolving the name of a stopped container takes 4-5 s; with a health
// check every 500 ms these lookups fill the pool and every other lookup (and file access)
// waits behind them. This resolver asks DNS directly (c-ares, no thread), gives up after 300 ms
// and caches answers for 2 s. IP addresses and "localhost" are passed through.
import { Resolver } from "node:dns/promises";
import { isIP } from "node:net";

const resolver = new Resolver({ timeout: 300, tries: 1 });
const cache = new Map<string, { ip: string; until: number }>();
const TTL_MS = 2000;

export class Unresolvable extends Error {}

/** Returns url with its host name replaced by an IPv4 address. */
export async function resolveUrl(url: string): Promise<string> {
  const u = new URL(url);
  const host = u.hostname;
  if (isIP(host.replace(/^\[|\]$/g, "")) || host === "localhost") return url;
  const now = Date.now();
  let hit = cache.get(host);
  if (!hit || hit.until < now) {
    let ips: string[];
    try {
      ips = await resolver.resolve4(host);
    } catch (e) {
      cache.delete(host);
      throw new Unresolvable(`${host}: ${(e as NodeJS.ErrnoException).code ?? String(e)}`);
    }
    hit = { ip: ips[0]!, until: now + TTL_MS };
    cache.set(host, hit);
  }
  u.hostname = hit.ip;
  return u.toString();
}
