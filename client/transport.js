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
//    session and tries the next gateway when one cannot be reached.
// Limitation: the outbox and the game state live in the page. Reloading the page ends the
// session for this player (the moves already acknowledged stay in the store).
(function (global) {
  "use strict";

  const LOBBY_TYPES = new Set(["connect", "createSession", "joinSession", "cancelSession", "leaveSession", "resume"]);
  const OPEN = 1;

  class GameSocket extends EventTarget {
    /** urls: one gateway URL, an array, or a comma-separated list */
    constructor(urls, options = {}) {
      super();
      this.urls = (Array.isArray(urls) ? urls : String(urls).split(",")).map((u) => u.trim()).filter(Boolean);
      this.index = Math.floor(Math.random() * this.urls.length); // spread clients over the gateways
      this.url = this.urls[this.index];
      this.pendingJoin = null; // joinSession to send again after a redirect
      this.WS = options.WebSocket || global.WebSocket;
      this.minDelay = options.reconnectDelay ?? 1000;
      this.maxDelay = options.maxReconnectDelay ?? 5000;
      this.log = options.log || ((...a) => console.log(...a));
      this.onmessage = null;
      this.onopen = null;
      this.onclose = null;
      this.playerId = null;
      this.code = null; // session code, null = not in a session
      this.lastSeq = 0; // highest seq of the session log delivered to the game
      this.cid = 0; // id of the last game message sent
      this.outbox = []; // [{cid, msg}] not yet acknowledged
      this.canSendMoves = false; // false between (re)connect and the end of resume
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
      ws.onopen = () => {
        this.attempts = 0;
        this._raw({ type: "connect", id: this.playerId || undefined });
        if (this.pendingJoin && !this.code) this._raw(this.pendingJoin);
        if (this.code) {
          // moves wait until the gateway has sent everything we missed
          this.canSendMoves = false;
          this._raw({ type: "resume", code: this.code, lastSeq: this.lastSeq });
        } else {
          this.canSendMoves = true;
        }
        if (this.onopen) this.onopen(new Event("open"));
        this.dispatchEvent(new Event("open"));
      };
      ws.onmessage = (e) => this._receive(JSON.parse(e.data));
      ws.onclose = () => {
        if (this.ws !== ws) return;
        this.canSendMoves = false;
        if (this.redirecting) {
          // follow a redirect at once, without a delay
          this.redirecting = false;
          if (!this.stopped) this._open();
          return;
        }
        if (this.onclose) this.onclose(new Event("close"));
        this.dispatchEvent(new Event("close"));
        // try the next gateway; the one that answers redirects us if needed
        this.index = (this.index + 1) % this.urls.length;
        this.url = this.urls[this.index];
        if (!this.stopped) this._reconnect();
      };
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

    _resetSession(code, seq) {
      this.code = code;
      this.lastSeq = seq;
      this.outbox = [];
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
        case "ack":
          this.outbox = this.outbox.filter((e) => e.cid !== m.cid);
          return;
        case "move":
          if (m.seq <= this.lastSeq) return; // already delivered
          this.lastSeq = m.seq;
          return this._deliver(m.msg);
        case "resumed":
          this.canSendMoves = true;
          this._flush();
          return;
        case "error":
          this.log("Gateway error:", m.reason);
          return;
        default:
          return this._deliver(m); // lobby notifications: sessionReady, sessionUnready, ...
      }
    }

    /** Same signature as WebSocket.send: a JSON string. */
    send(data) {
      const msg = typeof data === "string" ? JSON.parse(data) : data;
      if (LOBBY_TYPES.has(msg.type)) {
        if (msg.type === "connect") return; // sent by the transport itself
        if (msg.type === "cancelSession" || msg.type === "leaveSession") {
          this._raw(msg);
          this._resetSession(null, 0);
          this.pendingJoin = null;
          return;
        }
        if (msg.type === "joinSession") this.pendingJoin = msg;
        return this._raw(msg);
      }
      // Outside a session the original server dropped game messages; so do we.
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
