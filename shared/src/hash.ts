// Hash functions shared by the store ring and the gateway assignment.
import { createHash } from "node:crypto";

/** First 32 bits of SHA-1. */
export function hash32(s: string): number {
  return createHash("sha1").update(s).digest().readUInt32BE(0);
}

/**
 * Rendezvous (highest random weight) hashing: every candidate gets a score for the key, the
 * highest score wins. When a candidate disappears, only its keys move to other candidates.
 */
export function rendezvous(key: string, candidates: string[]): string | undefined {
  let best: string | undefined;
  let bestScore = -1;
  for (const c of candidates) {
    const s = hash32(`${key}|${c}`);
    if (s > bestScore || (s === bestScore && best !== undefined && c < best)) {
      best = c;
      bestScore = s;
    }
  }
  return best;
}
