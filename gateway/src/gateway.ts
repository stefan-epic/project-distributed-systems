// Stateless gateway. Based on the server of gwent-multiplayer (lobby logic, relay,
// reconnect timer), with the bug fixes of commit 3a04a4d, but all session state lives in
// the store:
//   session:<code>  players, status, owner          (conditional puts, owner epoch)
//   log:<code>      every message of the session     (gap-free seq, one total order)
// A move is acknowledged to the sender only after it is in the log. Then it is relayed.
// After a reconnect (to this or a restarted gateway) the client sends resume(code, lastSeq)
// and gets every message after lastSeq from the log.
// Variant B (strategy "assisted"): a move is acknowledged and relayed after one replica stored
// it, marked with buffer = true. The second stage of the append sends dack(seq) to both players.
// If it fails, the gateway writes the entry again until two replicas have it. A gateway that
// takes a session over first collects the buffers of both players (sync), writes the entries
// the store has lost back and only then lets the game continue.
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { randomInt } from "node:crypto";
import { WebSocketServer, WebSocket } from "ws";
import { ConflictError, type KvApi, type LogEntry, type SessionValue } from "../../shared/src/types.ts";
import type { GameMessage, GatewayMessage } from "../../shared/src/protocol.ts";
import { SessionState, type BufferedMove, sessionKey, logKey, isFor, PLAYERS_MARKER } from "./session.ts";
import { rendezvous } from "../../shared/src/hash.ts";
import { strategy, type ReplicationStrategy } from "../../shared/src/replication.ts";
import { Histogram, renderMetrics, type Sample } from "../../shared/src/metrics.ts";
import { resolveUrl } from "../../shared/src/resolve.ts";

interface Client extends WebSocket {
  playerId?: string;
  sessionCode?: string;
  replaced?: boolean;
  handedOver?: boolean;
}

export interface GatewayPeer {
  id: string;
  url: string;
  healthUrl: string;
}

export interface GatewayOptions {
  store: KvApi;
  strategy?: ReplicationStrategy;
  port?: number;
  host?: string;
  gatewayId?: string;
  reconnectWaitMs?: number;
  storeWaitMs?: number;
  log?: (msg: string) => void;
  peers?: GatewayPeer[];
  publicUrl?: string;
  peerCheckMs?: number;
}

const CODE_CHARS = "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
const randomCode = (n: number) => Array.from({ length: n }, () => CODE_CHARS[randomInt(CODE_CHARS.length)]).join("");
const validId = (v: unknown): v is string => typeof v === "string" && /^[A-Za-z0-9_-]{1,32}$/.test(v);

export class Gateway {
  readonly store: KvApi;
  readonly strategy: ReplicationStrategy;
  readonly id: string;
  private reconnectWaitMs: number;
  private storeWaitMs: number;
  private log: (msg: string) => void;
  private clients = new Map<string, Client>();
  private sessions = new Map<string, SessionState>();
  private locks = new Map<string, Promise<unknown>>();
  private timers = new Map<string, { code: string; timer: NodeJS.Timeout }>();
  stats = { moves: 0, duplicates: 0, resumes: 0, takeovers: 0, redirects: 0, dacks: 0, secondStageFailed: 0, syncs: 0, restored: 0, holes: 0, resets: 0, storeRetries: 0 };
  readonly commitMs = new Histogram("nlam_gateway_commit_ms", "Time from receiving a move until its ack in ms");
  readonly durableMs = new Histogram("nlam_gateway_durable_ms", "Time from receiving a move until two replicas have it in ms");
  readonly peers: GatewayPeer[];
  private peerFails = new Map<string, number>();
  private peerTimer: NodeJS.Timeout | undefined;
  private peerCheckMs: number;

  constructor(opts: GatewayOptions) {
    this.store = opts.store;
    this.strategy = opts.strategy ?? strategy("strict", 2);
    this.id = opts.gatewayId ?? "gateway-1";
    this.reconnectWaitMs = opts.reconnectWaitMs ?? 20_000;
    this.storeWaitMs = opts.storeWaitMs ?? 5000;
    this.log = opts.log ?? ((m) => console.log(m));
    this.peers = (opts.peers ?? []).filter((p) => p.id !== this.id);
    this.peerCheckMs = opts.peerCheckMs ?? 500;
  }

  private peerUp(id: string): boolean {
    return (this.peerFails.get(id) ?? 0) < 2;
  }

  // Gateway responsible for a session: rendezvous hashing over the reachable gateways
  ownerOf(code: string): string {
    return rendezvous(code, [this.id, ...this.peers.filter((p) => this.peerUp(p.id)).map((p) => p.id)]) ?? this.id;
  }

  // Sends a redirect if another gateway is responsible for code. Returns true if it did
  private redirected(ws: Client, code: string): boolean {
    const owner = this.ownerOf(code);
    if (owner === this.id) return false;
    const peer = this.peers.find((p) => p.id === owner)!;
    this.stats.redirects++;
    this.log(`# Player ${ws.playerId}: Session ${code} belongs to ${owner}, redirecting`);
    this.send(ws, { type: "redirect", url: peer.url, gateway: owner });
    return true;
  }

  startPeerChecks(): void {
    if (!this.peers.length) return;
    const tick = async () => {
      await Promise.all(
        this.peers.map(async (p) => {
          try {
            const r = await fetch(await resolveUrl(p.healthUrl), { signal: AbortSignal.timeout(Math.max(200, this.peerCheckMs)) });
            this.peerFails.set(p.id, r.ok ? 0 : (this.peerFails.get(p.id) ?? 0) + 1);
          } catch {
            this.peerFails.set(p.id, (this.peerFails.get(p.id) ?? 0) + 1);
          }
        }),
      );
      this.peerTimer = setTimeout(tick, this.peerCheckMs);
      this.peerTimer.unref();
    };
    void tick();
  }

  peerStatus(): Record<string, "up" | "down"> {
    return Object.fromEntries(this.peers.map((p) => [p.id, this.peerUp(p.id) ? "up" : "down"]));
  }

  // Forgets all sessions, so that nothing is written to the store any more
  stop(): void {
    clearTimeout(this.peerTimer);
    for (const st of this.sessions.values()) this.endSync(st);
    this.sessions.clear();
  }

  private send(ws: Client | undefined, msg: GatewayMessage): void {
    if (ws && ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(msg));
  }

  private online(playerId: string, code: string): Client | undefined {
    const ws = this.clients.get(playerId);
    return ws && ws.sessionCode === code ? ws : undefined;
  }

  // Runs fn exclusively for one session, so that seq numbers and state changes do not interleave
  private withLock<T>(code: string, fn: () => Promise<T>): Promise<T> {
    const prev = this.locks.get(code) ?? Promise.resolve();
    const run = prev.then(fn, fn);
    const tail = run.catch(() => {});
    this.locks.set(code, tail);
    void tail.then(() => {
      if (this.locks.get(code) === tail) this.locks.delete(code);
    });
    return run;
  }

  private async load(code: string): Promise<SessionState | undefined> {
    const cached = this.sessions.get(code);
    if (cached) return cached;
    for (let attempt = 0; attempt < 3; attempt++) {
      const stored = await this.store.get<SessionValue>(sessionKey(code));
      if (!stored || stored.value === null) return undefined;
      const lk = logKey(stored.value.logId);
      const { entries, fence } = await this.store.readLog(lk);
      const epoch = Math.max(stored.version.epoch, fence) + 1;
      const value: SessionValue = { ...stored.value, owner: this.id };
      try {
        const version = await this.store.put(sessionKey(code), value, { expected: stored.version, epoch });
        await this.store.fenceLog(lk, epoch);
        const after = await this.store.readLog(lk, entries.length ? entries[entries.length - 1]!.seq + 1 : 1);
        const st = new SessionState(code, value, version, epoch);
        for (const e of [...entries, ...after.entries]) st.applyEntry(e);
        this.sessions.set(code, st);
        this.stats.takeovers++;
        if (this.strategy.name === "assisted" && value.players.length === 2) this.startSync(st);
        this.log(`# Session ${code} loaded from store (epoch ${epoch}, ${st.log.length} log entries)`);
        return st;
      } catch (e) {
        if (!(e instanceof ConflictError)) throw e;
      }
    }
    throw new Error(`could not take over session ${code}`);
  }

  private async dropIfOutdated(code: string): Promise<boolean> {
    const st = this.sessions.get(code);
    if (!st) return false;
    const stored = await this.store.get<SessionValue>(sessionKey(code));
    if (stored && stored.value && stored.version.epoch === st.epoch && stored.value.owner === this.id) return false;
    this.endSync(st);
    this.sessions.delete(code);
    this.log(`# Session ${code}: cache outdated (taken over or deleted), dropped`);
    return true;
  }

  private async save(st: SessionState, value: SessionValue): Promise<void> {
    st.version = await this.store.put(sessionKey(st.code), value, { expected: st.version, epoch: st.epoch });
    st.value = value;
  }

  private number(st: SessionState, entries: Omit<LogEntry, "seq" | "epoch">[]): LogEntry[] {
    const at = Date.now();
    return entries.map((e, i) => ({ ...e, seq: st.nextSeq + i, epoch: st.epoch, at }) as LogEntry);
  }

  // Repeats an append while the store is not available. This is safe because the entries stay the
  // same, and it avoids dropping a session that would need a read quorum to be loaded again
  private async persist<T>(st: SessionState, write: () => Promise<T>): Promise<T> {
    const start = performance.now();
    for (;;) {
      try {
        return await write();
      } catch (e) {
        if (e instanceof ConflictError || this.sessions.get(st.code) !== st || performance.now() - start > this.storeWaitMs) throw e;
        this.stats.storeRetries++;
        await new Promise((r) => setTimeout(r, 100));
      }
    }
  }

  // Appends entries for a session (atomically) and updates the cached state
  private async append(st: SessionState, entries: Omit<LogEntry, "seq" | "epoch">[], w?: number): Promise<LogEntry[]> {
    const full = this.number(st, entries);
    await this.persist(st, () => this.store.appendLog(st.logKey, full, w));
    for (const e of full) st.applyEntry(e);
    return full;
  }

  // Variant B: returns after the first replica; the second stage is followed with track()
  private async appendStaged(st: SessionState, entries: Omit<LogEntry, "seq" | "epoch">[]) {
    const full = this.number(st, entries);
    const { durable } = await this.persist(st, () => this.store.appendLogStaged(st.logKey, full, this.strategy.ackQuorum, this.strategy.durableQuorum));
    for (const e of full) {
      st.applyEntry(e);
      st.undurable.add(e.seq);
    }
    return { full, durable };
  }

  private track(st: SessionState, entries: LogEntry[], t0: number, durable: Promise<void>): void {
    durable.then(
      () => {
        this.durableMs.observe(performance.now() - t0);
        this.markDurable(st, entries);
      },
      (e) => {
        if (this.sessions.get(st.code) !== st) return;
        if (e instanceof ConflictError) return this.reset(st.code, `ownership lost (${e.message})`);
        this.stats.secondStageFailed++;
        st.retry.push(...entries);
        void this.retryUndurable(st);
      },
    );
  }

  private markDurable(st: SessionState, entries: LogEntry[]): void {
    for (const e of entries) st.undurable.delete(e.seq);
    if (this.sessions.get(st.code) !== st || st.durableSeq() <= st.sentDurable) return;
    st.sentDurable = st.durableSeq();
    this.stats.dacks++;
    for (const p of st.value.players) this.send(this.online(p, st.code), { type: "dack", seq: st.sentDurable });
  }

  // Writes entries that missed the second stage again, until two replicas have them
  private async retryUndurable(st: SessionState): Promise<void> {
    if (st.retrying) return;
    st.retrying = true;
    while (st.retry.length && this.sessions.get(st.code) === st) {
      const batch = st.retry;
      st.retry = [];
      try {
        await this.store.appendLog(st.logKey, batch, this.strategy.durableQuorum);
        this.markDurable(st, batch);
      } catch (e) {
        if (e instanceof ConflictError) {
          if (this.sessions.get(st.code) === st) this.reset(st.code, `ownership lost (${e.message})`);
          break;
        }
        st.retry = [...batch, ...st.retry];
        await new Promise((r) => setTimeout(r, 250));
      }
    }
    st.retrying = false;
  }

  private startSync(st: SessionState): void {
    const timer = setTimeout(() => {
      void this.withLock(st.code, async () => {
        if (this.sessions.get(st.code) !== st || !st.sync) return;
        this.log(`# Session ${st.code} deleted: a player did not come back after the takeover`);
        await this.deleteSession(st.code, true);
      }).catch((e) => this.log(`# deleting session ${st.code} failed: ${e}`));
    }, this.reconnectWaitMs);
    timer.unref();
    st.sync = { waiting: new Set(st.value.players), dseq: 0, lastSeq: new Map(), entries: [], timer };
    this.stats.syncs++;
    for (const p of st.value.players) this.send(this.online(p, st.code), { type: "sync", code: st.code });
  }

  private endSync(st: SessionState): void {
    clearTimeout(st.sync?.timer);
    st.sync = undefined;
  }

  private async synced(ws: Client, data: any): Promise<void> {
    const pid = ws.playerId!;
    const code = ws.sessionCode;
    if (!code || data.code !== code) return;
    await this.withLock(code, async () => {
      const st = this.sessions.get(code);
      if (!st?.sync || !st.value.players.includes(pid)) return;
      const players = st.value.players;
      const valid = (e: any): e is BufferedMove =>
        Number.isSafeInteger(e?.seq) && e.seq > 0 && Number.isInteger(e.cid) && players.includes(e.from) && typeof e.msg?.type === "string";
      st.sync.lastSeq.set(pid, Number.isInteger(data.lastSeq) ? data.lastSeq : 0);
      if (Number.isInteger(data.dseq)) st.sync.dseq = Math.max(st.sync.dseq, data.dseq);
      if (st.sync.waiting.delete(pid) && Array.isArray(data.entries)) st.sync.entries.push(...data.entries.filter(valid));
      if (st.sync.waiting.size === 0) await this.restore(st);
    });
  }

  // Both buffers are here: merge them into the log, store everything that may be on one replica
  // only with the strict quorum, then let both players continue
  private async restore(st: SessionState): Promise<void> {
    const { dseq, entries, lastSeq } = st.sync!;
    const log = new Map(st.log.map((e) => [e.seq, e]));
    const restored = new Set<string>();
    const displaced: LogEntry[] = [];
    for (const b of entries.sort((x, y) => x.seq - y.seq)) {
      const id = `${b.from}|${b.cid}`;
      if (restored.has(id) || st.seqOf(b.from, b.cid) !== undefined) continue;
      restored.add(id);
      const e: LogEntry = { seq: b.seq, sender: b.from, to: st.opponentOf(b.from) ?? "gateway", cid: b.cid, type: b.msg.type, payload: b.msg, epoch: st.epoch, at: Date.now() };
      if (log.has(b.seq)) displaced.push(e);
      else log.set(b.seq, e);
    }
    let head = Math.max(0, ...log.keys());
    for (const e of displaced) log.set(++head, { ...e, seq: head });
    const write = [...log.values()].filter((e) => e.seq > dseq).map((e) => ({ ...e, epoch: st.epoch }));
    if (write.length) await this.store.appendLog(st.logKey, write);
    for (const e of write) log.set(e.seq, e);
    st.rebuild([...log.values()]);
    st.undurable.clear();
    st.sentDurable = st.head();
    this.endSync(st);
    this.stats.restored += restored.size;
    this.stats.holes += st.head() - st.log.length;
    this.log(`# Session ${st.code}: buffers of both players merged, ${restored.size} entries restored, ${st.head() - st.log.length} missing`);
    for (const p of st.value.players) {
      const ws = this.online(p, st.code);
      if (ws) this.catchUp(st, ws, p, lastSeq.get(p) ?? 0);
    }
    this.notifyReady(st);
  }

  // Sends everything after `from`, then resumed
  private catchUp(st: SessionState, ws: Client, pid: string, from: number): number {
    const missed = st.entriesFor(pid, from);
    for (const e of missed) this.sendEntry(ws, st, e);
    if (this.strategy.name === "assisted") this.send(ws, { type: "dack", seq: st.durableSeq() });
    this.send(ws, { type: "resumed", code: st.code, lastSeq: st.head() });
    this.stats.resumes++;
    this.log(`# Player ${pid} resumed Session ${st.code} from seq ${from} (${missed.length} missed messages)`);
    return missed.length;
  }

  private sendEntry(ws: Client | undefined, st: SessionState, e: LogEntry): void {
    this.send(ws, { type: "move", seq: e.seq, from: e.sender, cid: e.cid, msg: e.payload as GameMessage, buffer: st.undurable.has(e.seq) || undefined });
  }

  // Sends logged entries to every online player they are meant for
  private deliver(st: SessionState, entries: LogEntry[]): void {
    for (const p of st.value.players) {
      const ws = this.online(p, st.code);
      for (const e of entries) if (isFor(e, p)) this.sendEntry(ws, st, e);
    }
  }

  private notifyReady(st: SessionState): void {
    if (st.value.players.length !== 2) return;
    const all = st.value.players.map((p) => this.online(p, st.code));
    if (all.some((ws) => !ws)) return;
    all.forEach((ws, i) => this.send(ws, { type: "sessionReady", player: i + 1 }));
  }

  private reset(code: string, reason: string): void {
    this.log(`# Session ${code}: ${reason}; dropping cached state`);
    const st = this.sessions.get(code);
    this.stats.resets++;
    if (st) this.endSync(st);
    this.sessions.delete(code);
    for (const p of st?.value.players ?? []) {
      const ws = this.online(p, code);
      if (ws) {
        ws.handedOver = true;
        ws.close(1012, reason.slice(0, 100));
      }
    }
  }

  private async deleteSession(code: string, notify: boolean, except?: string): Promise<void> {
    const st = this.sessions.get(code);
    if (st) this.endSync(st);
    this.sessions.delete(code);
    for (const p of st?.value.players ?? []) {
      const t = this.timers.get(p);
      if (t?.code === code) {
        clearTimeout(t.timer);
        this.timers.delete(p);
      }
      const ws = this.online(p, code);
      if (ws) {
        ws.sessionCode = undefined;
        if (notify && p !== except) this.send(ws, { type: "sessionDeleted" });
      }
    }
    await this.store.delete(sessionKey(code));
    if (st) await this.store.deleteLog(st.logKey);
  }

  private async leave(ws: Client): Promise<void> {
    const code = ws.sessionCode;
    const pid = ws.playerId!;
    ws.sessionCode = undefined;
    if (!code) return;
    await this.withLock(code, async () => {
      const st = await this.load(code);
      if (!st || !st.value.players.includes(pid)) return;
      const players = st.value.players.filter((p) => p !== pid);
      if (players.length === 0) return this.deleteSession(code, false);
      await this.save(st, { ...st.value, players, status: "waiting" });
      if (st.sync) {
        this.endSync(st);
        for (const p of players) this.send(this.online(p, code), { type: "resumed", code, lastSeq: st.head() });
      }
      for (const p of players) this.send(this.online(p, code), { type: "sessionUnready" });
    });
  }

  private connect(ws: Client, id: unknown): void {
    const pid = validId(id) ? id : randomCode(6);
    const old = this.clients.get(pid);
    if (old && old !== ws) {
      old.replaced = true;
      old.terminate();
    }
    ws.playerId = pid;
    this.clients.set(pid, ws);
    this.log(`# Player ${pid} connected`);
    this.send(ws, { type: "welcome", playerId: pid });
  }

  private async createSession(ws: Client): Promise<void> {
    await this.leave(ws);
    for (let i = 0; i < 200; i++) {
      const code = randomCode(4);
      if (this.ownerOf(code) !== this.id) continue;
      const value: SessionValue = {
        code,
        players: [ws.playerId!],
        status: "waiting",
        owner: this.id,
        createdAt: Date.now(),
        logId: `${code}-${Date.now().toString(36)}-${randomCode(4)}`,
      };
      try {
        const version = await this.store.put(sessionKey(code), value, { expected: null, epoch: 1 });
        const st = new SessionState(code, value, version, 1);
        this.sessions.set(code, st);
        ws.sessionCode = code;
        this.log(`# Player ${ws.playerId} created Session ${code}`);
        this.send(ws, { type: "sessionCreated", code, seq: 0 });
        this.send(ws, { type: "sessionJoined", code, seq: 0 });
        return;
      } catch (e) {
        if (!(e instanceof ConflictError)) throw e;
      }
    }
    throw new Error("no free session code");
  }

  private async joinSession(ws: Client, rawCode: unknown): Promise<void> {
    const code = typeof rawCode === "string" ? rawCode.trim().toUpperCase() : "";
    const pid = ws.playerId!;
    if (!/^[A-Z0-9]{4}$/.test(code)) return this.send(ws, { type: "sessionInvalid" });
    if (this.redirected(ws, code)) return;
    if (ws.sessionCode !== code) await this.leave(ws);
    await this.withLock(code, async () => {
      const st = await this.load(code);
      if (!st || st.value.players.length !== 1 || st.value.players[0] === pid) {
        this.log(`# Player ${pid} attempted to join invalid Session ${code}`);
        return this.send(ws, { type: "sessionInvalid" });
      }
      await this.save(st, { ...st.value, players: [...st.value.players, pid], status: "ready" });
      const [marker] = await this.append(st, [{ sender: "gateway", to: "gateway", type: PLAYERS_MARKER, payload: { players: st.value.players } }]);
      ws.sessionCode = code;
      this.log(`# Player ${pid} joined Session ${code}`);
      this.send(ws, { type: "sessionJoined", code, seq: marker!.seq });
      this.notifyReady(st);
    });
  }

  private async cancelSession(ws: Client, code: unknown): Promise<void> {
    if (typeof code !== "string" || ws.sessionCode !== code) return;
    await this.withLock(code, async () => {
      const st = await this.load(code);
      if (!st || !st.value.players.includes(ws.playerId!)) return;
      this.log(`# Player ${ws.playerId} cancelled Session ${code}`);
      await this.deleteSession(code, true, ws.playerId);
    });
  }

  private async resume(ws: Client, code: unknown, lastSeq: unknown): Promise<void> {
    const pid = ws.playerId!;
    if (typeof code !== "string" || !/^[A-Z0-9]{4}$/.test(code)) return this.send(ws, { type: "sessionDeleted" });
    const from = Number.isInteger(lastSeq) && (lastSeq as number) >= 0 ? (lastSeq as number) : 0;
    if (this.redirected(ws, code)) return;
    await this.withLock(code, async () => {
      await this.dropIfOutdated(code);
      const st = await this.load(code);
      if (!st || !st.value.players.includes(pid)) {
        this.log(`# Player ${pid} cannot resume Session ${code} (gone)`);
        return this.send(ws, { type: "sessionDeleted" });
      }
      const t = this.timers.get(pid);
      if (t) {
        clearTimeout(t.timer);
        this.timers.delete(pid);
      }
      ws.sessionCode = code;
      if (st.sync) return this.send(ws, { type: "sync", code });
      this.catchUp(st, ws, pid, from);
      this.notifyReady(st);
    });
  }

  private async move(ws: Client, cid: unknown, msg: unknown): Promise<void> {
    const pid = ws.playerId!;
    const code = ws.sessionCode;
    if (!Number.isInteger(cid) || !msg || typeof msg !== "object" || typeof (msg as GameMessage).type !== "string") {
      return this.send(ws, { type: "error", reason: "invalid move" });
    }
    if (!code) return this.send(ws, { type: "error", reason: "not in a session" });
    const m = msg as GameMessage;
    const t0 = performance.now();
    await this.withLock(code, async () => {
      const st = await this.load(code);
      if (!st || !st.value.players.includes(pid)) return this.send(ws, { type: "sessionDeleted" });
      // during a recovery the client keeps the move and sends it again after resumed
      if (st.sync) return;

      const known = st.seqOf(pid, cid as number);
      if (known !== undefined) {
        this.stats.duplicates++;
        return this.send(ws, { type: "ack", cid: cid as number, seq: known, buffer: st.undurable.has(known) || undefined });
      }

      const entries: Omit<LogEntry, "seq" | "epoch">[] = [];
      if (m.type === "gameStart") {
        entries.push({ sender: pid, to: "gateway", cid: cid as number, type: m.type, payload: m });
        const first = st.firstPlayer ?? st.value.players[randomInt(st.value.players.length)]!;
        entries.push({ sender: "gateway", to: pid, type: "coinToss", payload: { type: "coinToss", player: first } });
      } else if (m.type === "finished_redraw") {
        entries.push({ sender: pid, to: "gateway", cid: cid as number, type: m.type, payload: m });
        const done = new Set(st.redrawDone).add(pid);
        if (st.value.players.every((p) => done.has(p)) && st.value.players.length === 2) {
          entries.push({ sender: "gateway", to: "*", type: "start", payload: { type: "start" } });
        }
      } else {
        entries.push({ sender: pid, to: st.opponentOf(pid) ?? "gateway", cid: cid as number, type: m.type, payload: m });
      }

      // a decision of the gateway exists in no client buffer, so it always needs the default quorum
      const relayed = m.type !== "gameStart" && m.type !== "finished_redraw";
      const assisted = relayed && this.strategy.name === "assisted";
      const staged = assisted ? await this.appendStaged(st, entries) : undefined;
      const stored = staged?.full ?? (await this.append(st, entries, relayed ? this.strategy.ackQuorum : undefined));
      this.stats.moves++;
      this.commitMs.observe(performance.now() - t0);
      this.send(ws, { type: "ack", cid: cid as number, seq: stored[0]!.seq, buffer: assisted || undefined });
      this.deliver(st, stored);
      if (staged) this.track(st, stored, t0, staged.durable);
      if (m.type === "gameStart" && st.value.status !== "running") {
        await this.save(st, { ...st.value, status: "running" });
      }
    });
  }

  private disconnected(ws: Client): void {
    const pid = ws.playerId;
    if (!pid || ws.replaced) return;
    if (ws.handedOver) {
      if (this.clients.get(pid) === ws) this.clients.delete(pid);
      return;
    }
    if (this.clients.get(pid) === ws) this.clients.delete(pid);
    this.log(`# Player ${pid} disconnected`);
    const code = ws.sessionCode;
    if (!code) return;
    const st = this.sessions.get(code);
    const other = st?.opponentOf(pid);
    if (other) {
      const ows = this.online(other, code);
      this.send(ows, { type: "opponentDisconnected", playerId: pid });
      this.send(ows, { type: "sessionUnready" });
    }
    const timer = setTimeout(() => {
      this.timers.delete(pid);
      void this.withLock(code, async () => {
        if (this.online(pid, code)) return;
        if (!this.sessions.has(code) || (await this.dropIfOutdated(code))) return;
        this.log(`# Session ${code} deleted due to no reconnection`);
        await this.deleteSession(code, true);
      }).catch((e) => this.log(`# deleting session ${code} failed: ${e}`));
    }, this.reconnectWaitMs);
    timer.unref();
    this.timers.set(pid, { code, timer });
  }

  metrics(): string {
    const s = this.stats;
    const c = (name: string, help: string, value: number): Sample => ({ name: `nlam_gateway_${name}_total`, type: "counter", help, value });
    const g = (name: string, help: string, value: number): Sample => ({ name: `nlam_gateway_${name}`, type: "gauge", help, value });
    let undurable = 0;
    for (const st of this.sessions.values()) undurable += st.undurable.size;
    return renderMetrics(
      { gateway: this.id, variant: this.strategy.name, w: String(this.strategy.ackQuorum) },
      [
        c("moves", "Moves stored and acknowledged", s.moves),
        c("duplicates", "Moves received again and not stored twice", s.duplicates),
        c("resumes", "Players that resumed a session", s.resumes),
        c("takeovers", "Sessions loaded from the store", s.takeovers),
        c("redirects", "Clients redirected to another gateway", s.redirects),
        c("resets", "Sessions dropped after a store error or lost ownership", s.resets),
        c("store_retries", "Appends repeated because the store was not available", s.storeRetries),
        c("dacks", "Durability confirmations", s.dacks),
        c("second_stage_failed", "Moves the gateway had to write again for the second replica", s.secondStageFailed),
        c("syncs", "Recoveries with client buffers", s.syncs),
        c("restored", "Log entries restored from client buffers", s.restored),
        c("holes", "Log entries missing after a recovery", s.holes),
        g("players", "Connected players", this.clients.size),
        g("sessions", "Sessions in the cache", this.sessions.size),
        g("undurable", "Acknowledged moves on one replica only", undurable),
        g("peers_down", "Gateways this gateway regards as down", this.peers.filter((p) => !this.peerUp(p.id)).length),
      ],
      [this.commitMs, this.durableMs],
    );
  }

  handle(ws: Client): void {
    ws.on("message", (raw) => {
      let data: any;
      try {
        data = JSON.parse(raw.toString());
      } catch {
        return this.send(ws, { type: "error", reason: "malformed JSON" });
      }
      if (!data || typeof data !== "object") return;
      if (data.type !== "connect" && !ws.playerId) return this.send(ws, { type: "error", reason: "connect first" });

      let work: Promise<void> | undefined;
      switch (data.type) {
        case "connect":
          return this.connect(ws, data.id);
        case "createSession":
          work = this.createSession(ws);
          break;
        case "joinSession":
          work = this.joinSession(ws, data.code);
          break;
        case "cancelSession":
          work = this.cancelSession(ws, data.code);
          break;
        case "leaveSession":
          if (data.code === ws.sessionCode) work = this.leave(ws);
          break;
        case "resume":
          work = this.resume(ws, data.code, data.lastSeq);
          break;
        case "synced":
          work = this.synced(ws, data);
          break;
        case "move":
          work = this.move(ws, data.cid, data.msg);
          break;
        default:
          return this.send(ws, { type: "error", reason: `unknown message type ${String(data.type)}` });
      }
      void Promise.resolve(work).catch((e) => {
        const code = ws.sessionCode;
        if (code) this.reset(code, e instanceof ConflictError ? `ownership lost (${e.message})` : `store error (${e.message})`);
        else if (data.type === "resume") {
          this.log(`# Player ${ws.playerId}: resume failed (${(e as Error).message}), closing the connection`);
          ws.close(1013, "store not available, try again");
        } else this.send(ws, { type: "error", reason: "store not available" });
      });
    });
    ws.on("close", () => this.disconnected(ws));
    ws.on("error", () => {});
  }
}

export interface RunningGateway {
  gateway: Gateway;
  server: Server;
  port: number;
  url: string;
  close(): Promise<void>;
}

export async function startGateway(opts: GatewayOptions): Promise<RunningGateway> {
  const gateway = new Gateway(opts);
  gateway.startPeerChecks();
  const server = createServer((req, res) => {
    if (req.url === "/health") {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ ok: true, gateway: gateway.id, variant: gateway.strategy.name, w: gateway.strategy.ackQuorum, peers: gateway.peerStatus(), stats: gateway.stats }));
    } else if (req.url === "/metrics") {
      res.writeHead(200, { "content-type": "text/plain; version=0.0.4" });
      res.end(gateway.metrics());
    } else {
      res.writeHead(404).end();
    }
  });
  const wss = new WebSocketServer({ server, maxPayload: 1 << 20 });
  wss.on("connection", (ws) => gateway.handle(ws as Client));
  await new Promise<void>((resolve) => server.listen(opts.port ?? 0, opts.host ?? "127.0.0.1", resolve));
  const port = (server.address() as AddressInfo).port;
  return {
    gateway,
    server,
    port,
    url: `ws://127.0.0.1:${port}`,
    async close() {
      gateway.stop();
      for (const ws of wss.clients) ws.terminate();
      await new Promise<void>((r) => wss.close(() => r()));
      server.closeAllConnections();
      await new Promise<void>((r) => server.close(() => r()));
    },
  };
}
