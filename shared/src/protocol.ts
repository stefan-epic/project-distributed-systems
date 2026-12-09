// Client <-> gateway messages (WebSocket, JSON).
// The game messages of gwent.js stay unchanged; the client session layer wraps them
// into a "move" envelope with a client message id (cid).

export const LOBBY_TYPES = ["connect", "createSession", "joinSession", "cancelSession", "leaveSession", "resume"] as const;
export type LobbyType = (typeof LOBBY_TYPES)[number];

export interface GameMessage {
  type: string;
  [k: string]: unknown;
}

export type ClientMessage =
  | { type: "connect"; id?: string }
  | { type: "createSession" }
  | { type: "joinSession"; code: string }
  | { type: "cancelSession"; code: string }
  | { type: "leaveSession"; code: string }
  | { type: "resume"; code: string; lastSeq: number }
  | { type: "move"; cid: number; msg: GameMessage };

export type GatewayMessage =
  | { type: "welcome"; playerId: string }
  | { type: "sessionCreated"; code: string; seq: number }
  | { type: "sessionJoined"; code: string; seq: number }
  | { type: "sessionInvalid" }
  | { type: "sessionReady"; player: number }
  | { type: "sessionUnready" }
  | { type: "sessionDeleted" }
  | { type: "opponentDisconnected"; playerId: string }
  | { type: "ack"; cid: number; seq: number }
  | { type: "move"; seq: number; msg: GameMessage }
  | { type: "resumed"; code: string; lastSeq: number }
  | { type: "redirect"; url: string; gateway: string }
  | { type: "error"; reason: string };

export const GATEWAY_HANDLED = ["gameStart", "finished_redraw"] as const;
