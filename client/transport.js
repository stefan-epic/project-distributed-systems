// Client session layer: a WebSocket replacement for the game code.
//
// gwent.js and abilities.js use the global `socket` with send(), onmessage and
// add/removeEventListener("message"). GameSocket keeps exactly this interface but
//  - survives reconnects: the real WebSocket is replaced underneath, the handlers stay,
//  - wraps every game message into {type: "move", cid, msg} and keeps it in an outbox
//    until the gateway acknowledges that it is stored in the session log,
//  - after a reconnect sends resume(code, lastSeq), receives the missed messages and
//    sends the unacknowledged moves again (the gateway drops duplicates by cid),
//  - drops messages it has already seen (by seq), so every game message reaches the
//    game code exactly once and in log order,
//  - knows several gateways: follows redirect(url) to the gateway responsible for a
//    session and tries the next gateway when one cannot be reached or does not answer in time,
//  - Variant B: keeps own and received moves marked with buffer until dack(seq) says that two
//    replicas have them, and sends this buffer when a gateway asks for it (sync).
// Limitation: the outbox, the buffer and the game state live in the page. Reloading the page ends the
// session for this player (the moves already acknowledged stay in the store).
(function (global) {
  "use strict";

  const LOBBY_TYPES = new Set(["connect", "createSession", "joinSession", "cancelSession", "leaveSession", "resume"]);
  const OPEN = 1;

  class GameSocket extends EventTarget {
    constructor(urls, options = {}) {
      super();
      this.urls = (Array.isArray(urls) ? urls : String(urls).split(",")).map((u) => u.trim()).filter(Boolean);
      this.index = Math.floor(Math.random() * this.urls.length);
      this.url = this.urls[this.index];
      this.pendingJoin = null;
      this.WS = options.WebSocket || global.WebSocket;
      this.minDelay = options.reconnectDelay ?? 1000;
      this.connectTimeout = options.connectTimeout ?? 2000;
      this.maxDelay = options.maxReconnectDelay ?? 5000;
      this.log = options.log || ((...a) => console.log(...a));
      this.onmessage = null;
      this.onopen = null;
      this.onclose = null;
      this.playerId = null;
      this.code = null;
      this.lastSeq = 0;
      this.cid = 0;
      this.outbox = [];
      this.buffer = [];
      this.dseq = 0;
      this.peerCid = new Map();
      this.canSendMoves = false;
      this.attempts = 0;
      this.stopped = false;
      this.redirecting = false;
      this.ws = null;
      this._open();
    }

    get readyState() {
      return this.ws ? this.ws.readyState : 3;
    }

    _open() {
      const ws = new this.WS(this.url);
      this.ws = ws;
      const timer = setTimeout(() => {
        ws.onopen = ws.onmessage = null;
        ws.close();
        closed();
      }, this.connectTimeout);
      ws.onopen = () => {
        clearTimeout(timer);
        this.attempts = 0;
        this._raw({ type: "connect", id: this.playerId || undefined });
        if (this.pendingJoin && !this.code) this._raw(this.pendingJoin);
        if (this.code) {
          this.canSendMoves = false;
          this._raw({ type: "resume", code: this.code, lastSeq: this.lastSeq });
        } else {
          this.canSendMoves = true;
        }
        if (this.onopen) this.onopen(new Event("open"));
        this.dispatchEvent(new Event("open"));
      };
      ws.onmessage = (e) => this._receive(JSON.parse(e.data));
      const closed = () => {
        clearTimeout(timer);
        if (this.ws !== ws) return;
        this.ws = null;
        this.canSendMoves = false;
        if (this.redirecting) {
          this.redirecting = false;
          if (!this.stopped) this._open();
          return;
        }
        if (this.onclose) this.onclose(new Event("close"));
        this.dispatchEvent(new Event("close"));
        this.index = (this.index + 1) % this.urls.length;
        this.url = this.urls[this.index];
        if (!this.stopped) this._reconnect();
      };
      ws.onclose = closed;
      ws.onerror = () => {};
    }

    _reconnect() {
      this.attempts++;
      const delay = Math.min(this.minDelay * this.attempts, this.maxDelay);
      this.log(`Reconnecting in ${delay} ms (attempt ${this.attempts})`);
      setTimeout(() => {
        if (!this.stopped) this._open();
      }, delay);
    }

    _raw(obj) {
      if (this.ws && this.ws.readyState === OPEN) this.ws.send(JSON.stringify(obj));
    }

    _deliver(obj) {
      const event = new MessageEvent("message", { data: JSON.stringify(obj) });
      if (this.onmessage) this.onmessage(event);
      this.dispatchEvent(event);
    }

    _flush() {
      for (const { cid, msg } of this.outbox) this._raw({ type: "move", cid, msg });
    }

    _keep(seq, cid, from, msg) {
      if (seq > this.dseq && !this.buffer.some((e) => e.seq === seq)) this.buffer.push({ seq, cid, from, msg });
    }

    _resetSession(code, seq) {
      this.code = code;
      this.lastSeq = seq;
      this.outbox = [];
      this.buffer = [];
      this.dseq = 0;
      this.peerCid.clear();
    }

    _receive(m) {
      switch (m.type) {
        case "welcome":
          this.playerId = m.playerId;
          return this._deliver(m);
        case "redirect": {
          this.log(`Redirected to ${m.gateway} (${m.url})`);
          this.url = m.url;
          const i = this.urls.indexOf(m.url);
          if (i >= 0) this.index = i;
          this.redirecting = true;
          if (this.ws) this.ws.close();
          return;
        }
        case "sessionInvalid":
          this.pendingJoin = null;
          return this._deliver(m);
        case "sessionCreated":
        case "sessionJoined":
          this.pendingJoin = null;
          if (m.code !== this.code) this._resetSession(m.code, m.seq);
          this.canSendMoves = true;
          return this._deliver(m);
        case "sessionDeleted":
          this._resetSession(null, 0);
          this.canSendMoves = true;
          return this._deliver(m);
        case "ack": {
          const entry = this.outbox.find((e) => e.cid === m.cid);
          if (entry && m.buffer) this._keep(m.seq, m.cid, this.playerId, entry.msg);
          this.outbox = this.outbox.filter((e) => e.cid !== m.cid);
          return;
        }
        case "dack":
          this.dseq = Math.max(this.dseq, m.seq);
          this.buffer = this.buffer.filter((e) => e.seq > this.dseq);
          return;
        case "sync":
          if (m.code !== this.code) return;
          this.canSendMoves = false;
          this._raw({ type: "synced", code: this.code, lastSeq: this.lastSeq, dseq: this.dseq, entries: this.buffer });
          return;
        case "move":
          if (m.seq <= this.lastSeq) return;
          this.lastSeq = m.seq;
          if (m.cid !== undefined) {
            if (m.cid <= (this.peerCid.get(m.from) || 0)) return;
            this.peerCid.set(m.from, m.cid);
            if (m.buffer) this._keep(m.seq, m.cid, m.from, m.msg);
          }
          return this._deliver(m.msg);
        case "resumed":
          this.canSendMoves = true;
          this._flush();
          return;
        case "error":
          this.log("Gateway error:", m.reason);
          return;
        default:
          return this._deliver(m);
      }
    }

    send(data) {
      const msg = typeof data === "string" ? JSON.parse(data) : data;
      if (LOBBY_TYPES.has(msg.type)) {
        if (msg.type === "connect") return;
        if (msg.type === "cancelSession" || msg.type === "leaveSession") {
          this._raw(msg);
          this._resetSession(null, 0);
          this.pendingJoin = null;
          return;
        }
        if (msg.type === "joinSession") this.pendingJoin = msg;
        return this._raw(msg);
      }
      if (!this.code) return;
      const entry = { cid: ++this.cid, msg };
      this.outbox.push(entry);
      if (this.canSendMoves) this._raw({ type: "move", cid: entry.cid, msg });
    }

    close() {
      this.stopped = true;
      if (this.ws) this.ws.close();
    }
  }

  global.GameSocket = GameSocket;
})(typeof window !== "undefined" ? window : globalThis);
