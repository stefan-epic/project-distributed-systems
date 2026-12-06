// Stateless gateway. Based on the server of gwent-multiplayer (lobby logic, relay,
// reconnect timer), with the bug fixes of commit 3a04a4d, but all session state lives in
// the store:
//   session:<code>  players, status, owner          (conditional puts, owner epoch)
//   log:<code>      every message of the session     (gap-free seq, one total order)
// A move is acknowledged to the sender only after it is in the log. Then it is relayed.
// After a reconnect (to this or a restarted gateway) the client sends resume(code, lastSeq)
// and gets every message after lastSeq from the log.
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { randomInt } from "node:crypto";
import { WebSocketServer, WebSocket } from "ws";
import { ConflictError, type KvApi, type LogEntry, type SessionValue } from "../../shared/src/types.ts";
import type { GameMessage, GatewayMessage } from "../../shared/src/protocol.ts";
import { SessionState, sessionKey, logKey, isFor, PLAYERS_MARKER } from "./session.ts";
import { rendezvous } from "../../shared/src/hash.ts";
import { resolveUrl } from "../../shared/src/resolve.ts";

interface Client extends WebSocket {
  playerId?: string;
  sessionCode?: string;
  /** set when a newer connection of the same player replaced this socket */
  replaced?: boolean;
  /** set when the gateway closes the socket because another gateway took the session over */
  handedOver?: boolean;
}

/** Another gateway: public WebSocket URL for redirects, HTTP URL for health checks. */
export interface GatewayPeer {
  id: string;
  url: string;
  healthUrl: string;
}

export interface GatewayOptions {
  store: KvApi;
  port?: number;
  host?: string;
  gatewayId?: string;
  /** how long a session waits for a disconnected player before it is deleted */
  reconnectWaitMs?: number;
  log?: (msg: string) => void;
  /** the other gateways; sessions are assigned to gateways by rendezvous hashing of the code */
  peers?: GatewayPeer[];
  /** public WebSocket URL of this gateway (for redirects by the others) */
  publicUrl?: string;
  /** how often the other gateways are checked */
  peerCheckMs?: number;
}

const CODE_CHARS = "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
const randomCode = (n: number) => Array.from({ length: n }, () => CODE_CHARS[randomInt(CODE_CHARS.length)]).join("");
const validId = (v: unknown): v is string => typeof v === "string" && /^[A-Za-z0-9_-]{1,32}$/.test(v);

export class Gateway {
  readonly store: KvApi;
  readonly id: string;
  private reconnectWaitMs: number;
  private log: (msg: string) => void;
  /** online players: playerId -> current socket */
  private clients = new Map<string, Client>();
  /** cache of sessions this gateway owns; can always be rebuilt from the store */
  private sessions = new Map<string, SessionState>();
  private locks = new Map<string, Promise<unknown>>();
  private timers = new Map<string, { code: string; timer: NodeJS.Timeout }>();
  /** counters for tests and later metrics */
  stats = { moves: 0, duplicates: 0, resumes: 0, takeovers: 0, redirects: 0 };
  readonly peers: GatewayPeer[];
  private peerFails = new Map<string, number>();
  private peerTimer: NodeJS.Timeout | undefined;
  private peerCheckMs: number;

  constructor(opts: GatewayOptions) {
    this.store = opts.store;
    this.id = opts.gatewayId ?? "gateway-1";
    this.reconnectWaitMs = opts.reconnectWaitMs ?? 20_000;
    this.log = opts.log ?? ((m) => console.log(m));
    this.peers = (opts.peers ?? []).filter((p) => p.id !== this.id);
    this.peerCheckMs = opts.peerCheckMs ?? 500;
  }

  // ---------------------------------------------------------------- gateway assignment

  private peerUp(id: string): boolean {
    return (this.peerFails.get(id) ?? 0) < 2;
  }

  /** Gateway responsible for a session: rendezvous hashing over the reachable gateways. */
  ownerOf(code: string): string {
    return rendezvous(code, [this.id, ...this.peers.filter((p) => this.peerUp(p.id)).map((p) => p.id)]) ?? this.id;
  }

  /** Sends a redirect if another gateway is responsible for code. Returns true if it did. */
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

  stopPeerChecks(): void {
    clearTimeout(this.peerTimer);
  }

  // ---------------------------------------------------------------- helpers

  private send(ws: Client | undefined, msg: GatewayMessage): void {
    if (ws && ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(msg));
  }

  private online(playerId: string, code: string): Client | undefined {
    const ws = this.clients.get(playerId);
    return ws && ws.sessionCode === code ? ws : undefined;
  }

  /** Runs fn exclusively for one session, so that seq numbers and state changes do not interleave. */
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

  /**
   * Returns the session, loading it from the store if it is not cached. Loading takes over
   * ownership: the owner epoch is raised by one with a conditional put, and the log is fenced
   * with the new epoch, so that a gateway with an older epoch can no longer append.
   */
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
        // read again after the fence: entries appended by the old owner in between are included
        const after = await this.store.readLog(lk, entries.length ? entries[entries.length - 1]!.seq + 1 : 1);
        const st = new SessionState(code, value, version, epoch);
        for (const e of [...entries, ...after.entries]) st.applyEntry(e);
        this.sessions.set(code, st);
        this.stats.takeovers++;
        this.log(`# Session ${code} loaded from store (epoch ${epoch}, ${st.log.length} log entries)`);
        return st;
      } catch (e) {
        if (!(e instanceof ConflictError)) throw e; // someone else changed it in between: try again
      }
    }
    throw new Error(`could not take over session ${code}`);
  }

  /**
   * Drops the cached session if another gateway has taken it over in the meantime (its epoch in
   * the store is newer). Returns true if the cache was outdated.
   */
  private async dropIfOutdated(code: string): Promise<boolean> {
    const st = this.sessions.get(code);
    if (!st) return false;
    const stored = await this.store.get<SessionValue>(sessionKey(code));
    if (stored && stored.value && stored.version.epoch === st.epoch && stored.value.owner === this.id) return false;
    this.sessions.delete(code);
    this.log(`# Session ${code}: cache outdated (taken over or deleted), dropped`);
    return true;
  }

  private async save(st: SessionState, value: SessionValue): Promise<void> {
    st.version = await this.store.put(sessionKey(st.code), value, { expected: st.version, epoch: st.epoch });
    st.value = value;
  }

  /** Appends entries for a session (atomically) and updates the cached state. */
  private async append(st: SessionState, entries: Omit<LogEntry, "seq" | "epoch">[]): Promise<LogEntry[]> {
    const full = entries.map((e, i) => ({ ...e, seq: st.nextSeq + i, epoch: st.epoch }) as LogEntry);
    await this.store.appendLog(st.logKey, full);
    for (const e of full) st.applyEntry(e);
    return full;
  }

  /** Sends logged entries to every online player they are meant for. */
  private deliver(st: SessionState, entries: LogEntry[]): void {
    for (const p of st.value.players) {
      const ws = this.online(p, st.code);
      for (const e of entries) if (isFor(e, p)) this.send(ws, { type: "move", seq: e.seq, msg: e.payload as GameMessage });
    }
  }

  private notifyReady(st: SessionState): void {
    if (st.value.players.length !== 2) return;
    const all = st.value.players.map((p) => this.online(p, st.code));
    if (all.some((ws) => !ws)) return;
    all.forEach((ws, i) => this.send(ws, { type: "sessionReady", player: i + 1 }));
  }

  /**
   * The cached state may be wrong after a failed store call (e.g. another gateway took the
   * session over, or the store did not answer). Drop it and close the players' sockets; their
   * clients reconnect, resume, and the session is loaded again from the store.
   */
  private reset(code: string, reason: string): void {
    this.log(`# Session ${code}: ${reason}; dropping cached state`);
    const st = this.sessions.get(code);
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

  /** Removes a player from the session they are in (leave semantics of the original server). */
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
      for (const p of players) this.send(this.online(p, code), { type: "sessionUnready" });
    });
  }

  // ---------------------------------------------------------------- message handlers

  private connect(ws: Client, id: unknown): void {
    const pid = validId(id) ? id : randomCode(6);
    const old = this.clients.get(pid);
    if (old && old !== ws) {
      // A newer connection of the same player (e.g. the old one is half-open). The old socket's
      // close event must not mark the player as disconnected.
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
      if (this.ownerOf(code) !== this.id) continue; // only codes this gateway is responsible for
      const value: SessionValue = {
        code,
        players: [ws.playerId!],
        status: "waiting",
        owner: this.id,
        createdAt: Date.now(),
        logId: `${code}-${Date.now().toString(36)}-${randomCode(4)}`,
      };
      try {
        // create-only put: two gateways can never hand out the same code
        const version = await this.store.put(sessionKey(code), value, { expected: null, epoch: 1 });
        const st = new SessionState(code, value, version, 1);
        this.sessions.set(code, st);
        ws.sessionCode = code;
        this.log(`# Player ${ws.playerId} created Session ${code}`);
        this.send(ws, { type: "sessionCreated", code, seq: 0 });
        this.send(ws, { type: "sessionJoined", code, seq: 0 });
        return;
      } catch (e) {
        if (!(e instanceof ConflictError)) throw e; // code taken: draw another one
      }
    }
    throw new Error("no free session code");
  }

  private async joinSession(ws: Client, rawCode: unknown): Promise<void> {
    const code = typeof rawCode === "string" ? rawCode.trim().toUpperCase() : "";
    const pid = ws.playerId!;
    if (!/^[A-Z0-9]{4}$/.test(code)) return this.send(ws, { type: "sessionInvalid" });
    if (this.redirected(ws, code)) return;
    if (ws.sessionCode !== code) await this.leave(ws); // outside the lock of the new session
    await this.withLock(code, async () => {
      const st = await this.load(code);
      if (!st || st.value.players.length !== 1 || st.value.players[0] === pid) {
        this.log(`# Player ${pid} attempted to join invalid Session ${code}`);
        return this.send(ws, { type: "sessionInvalid" });
      }
      await this.save(st, { ...st.value, players: [...st.value.players, pid], status: "ready" });
      // marker: a new pair of players, the game state (first player, redraw) starts fresh
      const [marker] = await this.append(st, [{ sender: "gateway", to: "gateway", type: PLAYERS_MARKER, payload: { players: st.value.players } }]);
      ws.sessionCode = code;
      this.log(`# Player ${pid} joined Session ${code}`);
      this.send(ws, { type: "sessionJoined", code, seq: marker!.seq });
      this.notifyReady(st);
    });
  }

  private async cancelSession(ws: Client, code: unknown): Promise<void> {
    if (typeof code !== "string" || ws.sessionCode !== code) return; // only members may cancel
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
      const missed = st.entriesFor(pid, from);
      for (const e of missed) this.send(ws, { type: "move", seq: e.seq, msg: e.payload as GameMessage });
      this.send(ws, { type: "resumed", code, lastSeq: st.head() });
      this.stats.resumes++;
      this.log(`# Player ${pid} resumed Session ${code} from seq ${from} (${missed.length} missed messages)`);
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
    await this.withLock(code, async () => {
      const st = await this.load(code);
      if (!st || !st.value.players.includes(pid)) return this.send(ws, { type: "sessionDeleted" });

      // sent again after a reconnect: it is already in the log
      const known = st.seqOf(pid, cid as number);
      if (known !== undefined) {
        this.stats.duplicates++;
        return this.send(ws, { type: "ack", cid: cid as number, seq: known });
      }

      const entries: Omit<LogEntry, "seq" | "epoch">[] = [];
      if (m.type === "gameStart") {
        // The first player is drawn once per game and is the same for both clients.
        entries.push({ sender: pid, to: "gateway", cid: cid as number, type: m.type, payload: m });
        const first = st.firstPlayer ?? st.value.players[randomInt(st.value.players.length)]!;
        entries.push({ sender: "gateway", to: pid, type: "coinToss", payload: { type: "coinToss", player: first } });
      } else if (m.type === "finished_redraw") {
        // counted per player, the round starts when both players are done
        entries.push({ sender: pid, to: "gateway", cid: cid as number, type: m.type, payload: m });
        const done = new Set(st.redrawDone).add(pid);
        if (st.value.players.every((p) => done.has(p)) && st.value.players.length === 2) {
          entries.push({ sender: "gateway", to: "*", type: "start", payload: { type: "start" } });
        }
      } else {
        // every other game message is relayed to the opponent
        entries.push({ sender: pid, to: st.opponentOf(pid) ?? "gateway", cid: cid as number, type: m.type, payload: m });
      }

      const stored = await this.append(st, entries);
      this.stats.moves++;
      this.send(ws, { type: "ack", cid: cid as number, seq: stored[0]!.seq });
      this.deliver(st, stored);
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
    // wait for a reconnect, then delete the session (behaviour of the original server)
    const timer = setTimeout(() => {
      this.timers.delete(pid);
      void this.withLock(code, async () => {
        if (this.online(pid, code)) return;
        // only the current owner deletes; the player may have resumed on another gateway
        if (!this.sessions.has(code) || (await this.dropIfOutdated(code))) return;
        this.log(`# Session ${code} deleted due to no reconnection`);
        await this.deleteSession(code, true);
      }).catch((e) => this.log(`# deleting session ${code} failed: ${e}`));
    }, this.reconnectWaitMs);
    timer.unref();
    this.timers.set(pid, { code, timer });
  }

  // ---------------------------------------------------------------- socket entry point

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
          // the session could not be loaded (store not reachable): close the connection, so that
          // the client reconnects after a pause and tries to resume again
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

/** Starts a gateway: WebSocket on /, plain HTTP GET /health for health checks. */
export async function startGateway(opts: GatewayOptions): Promise<RunningGateway> {
  const gateway = new Gateway(opts);
  gateway.startPeerChecks();
  const server = createServer((req, res) => {
    if (req.url === "/health") {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ ok: true, gateway: gateway.id, peers: gateway.peerStatus(), stats: gateway.stats }));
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
      gateway.stopPeerChecks();
      for (const ws of wss.clients) ws.terminate();
      await new Promise<void>((r) => wss.close(() => r()));
      server.closeAllConnections();
      await new Promise<void>((r) => server.close(() => r()));
    },
  };
}
