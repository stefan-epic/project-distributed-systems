// State of one session as a gateway sees it, rebuilt from the store.
// The gateway keeps no state of its own that cannot be rebuilt: everything below is either
// read from session:<code> or derived from log:<code>.
import type { LogEntry, SessionValue, Version } from "../../shared/src/types.ts";

export const sessionKey = (code: string) => `session:${code}`;
export const logKey = (logId: string) => `log:${logId}`;

/** Log entry type that marks a new pair of players (a new game starts after it). */
export const PLAYERS_MARKER = "players";

export class SessionState {
  readonly code: string;
  value: SessionValue;
  version: Version;
  /** owner epoch of this gateway; written into every log entry */
  epoch: number;
  log: LogEntry[] = [];
  nextSeq = 1;
  /** sender -> cid -> seq, to detect messages a client sends again after a reconnect */
  seen = new Map<string, Map<number, number>>();
  firstPlayer: string | undefined;
  redrawDone = new Set<string>();

  constructor(code: string, value: SessionValue, version: Version, epoch: number) {
    this.code = code;
    this.value = value;
    this.version = version;
    this.epoch = epoch;
  }

  /** Applies a stored log entry to the derived state. Used for live entries and for rebuilding. */
  applyEntry(e: LogEntry): void {
    this.log.push(e);
    this.nextSeq = Math.max(this.nextSeq, e.seq + 1);
    if (e.cid !== undefined) {
      let m = this.seen.get(e.sender);
      if (!m) this.seen.set(e.sender, (m = new Map()));
      m.set(e.cid, e.seq);
    }
    if (e.sender === "gateway" && e.type === PLAYERS_MARKER) {
      this.firstPlayer = undefined;
      this.redrawDone.clear();
    } else if (e.sender === "gateway" && e.type === "coinToss") {
      this.firstPlayer = (e.payload as { player: string }).player;
    } else if (e.type === "finished_redraw") {
      this.redrawDone.add(e.sender);
    } else if (e.sender === "gateway" && e.type === "start") {
      this.redrawDone.clear();
    }
  }

  seqOf(sender: string, cid: number): number | undefined {
    return this.seen.get(sender)?.get(cid);
  }

  opponentOf(playerId: string): string | undefined {
    return this.value.players.find((p) => p !== playerId);
  }

  /** Entries after lastSeq that are meant for this player. */
  entriesFor(playerId: string, lastSeq: number): LogEntry[] {
    return this.log.filter((e) => e.seq > lastSeq && isFor(e, playerId));
  }

  get logKey(): string {
    return logKey(this.value.logId);
  }

  head(): number {
    return this.nextSeq - 1;
  }
}

export function isFor(e: LogEntry, playerId: string): boolean {
  return e.to === playerId || e.to === "*";
}
