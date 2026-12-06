// Client <-> gateway messages (WebSocket, JSON).
// The game messages of gwent.js stay unchanged; the client session layer wraps them
// into a "move" envelope with a client message id (cid).

/** Lobby messages that the client sends directly (not wrapped, not logged). */
export const LOBBY_TYPES = ["connect", "createSession", "joinSession", "cancelSession", "leaveSession", "resume"] as const;
export type LobbyType = (typeof LOBBY_TYPES)[number];

/** A game message of gwent.js, e.g. { type: "play", card: ..., row: ... }. */
export interface GameMessage {
  type: string;
  [k: string]: unknown;
}

// ---- client -> gateway ----
export type ClientMessage =
  | { type: "connect"; id?: string }
  | { type: "createSession" }
  | { type: "joinSession"; code: string }
  | { type: "cancelSession"; code: string }
  | { type: "leaveSession"; code: string }
  /** after a reconnect: send me every message of the session after lastSeq */
  | { type: "resume"; code: string; lastSeq: number }
  /** a game message; cid grows by one per message of this client */
  | { type: "move"; cid: number; msg: GameMessage };

// ---- gateway -> client ----
export type GatewayMessage =
  | { type: "welcome"; playerId: string }
  /** seq = current end of the session log; the client counts its lastSeq from there */
  | { type: "sessionCreated"; code: string; seq: number }
  | { type: "sessionJoined"; code: string; seq: number }
  | { type: "sessionInvalid" }
  | { type: "sessionReady"; player: number }
  | { type: "sessionUnready" }
  | { type: "sessionDeleted" }
  | { type: "opponentDisconnected"; playerId: string }
  /** the move with this cid is stored in the log under seq */
  | { type: "ack"; cid: number; seq: number }
  /** a logged message for this client */
  | { type: "move"; seq: number; msg: GameMessage }
  /** resume finished; the client has everything up to lastSeq */
  | { type: "resumed"; code: string; lastSeq: number }
  /** this session is served by another gateway: reconnect there and send the request again */
  | { type: "redirect"; url: string; gateway: string }
  | { type: "error"; reason: string };

/** Game messages the gateway interprets itself instead of only relaying them. */
export const GATEWAY_HANDLED = ["gameStart", "finished_redraw"] as const;
