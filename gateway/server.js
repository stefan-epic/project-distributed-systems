const WebSocket = require("ws");
// Bind address and port are configurable so that the server also runs inside a container.
const WS_HOST = process.env.HOST ?? "localhost";
const WS_PORT = Number(process.env.PORT ?? 8080);

const wss = new WebSocket.Server({ port: WS_PORT, host: WS_HOST });

let sessions = {};
let players = [];
let disconnectedPlayers = {}; // { [playerId]: { code, timeoutId } }

// Helper function to generate a random character sequence
function generateCode(length = 4) {
  const characters = "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
  let code = "";
  for (let i = 0; i < length; i++) {
    code += characters.charAt(Math.floor(Math.random() * characters.length));
  }
  return code;
}

// Session code that is not in use yet
function newSessionCode() {
  let code;
  do {
    code = generateCode();
  } while (sessions[code]);
  return code;
}

function sendTo(ws, msg) {
  if (ws && ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(msg));
}

// Removes ws from its current session (if any) and informs the remaining player.
function leaveCurrentSession(ws) {
  const code = ws.sessionCode;
  ws.sessionCode = undefined;
  const session = code && sessions[code];
  if (!session) return;
  session.players = session.players.filter((p) => p !== ws);
  session.playersReady.delete(ws.playerId);
  if (session.players.length === 0) {
    delete sessions[code];
  } else {
    session.players.forEach((p) => sendTo(p, { type: "sessionUnready" }));
  }
}

// How long to wait for reconnection before deleting session (ms).
// Match client's reconnect attempts: 5 attempts * 3000ms = 15000ms; give a small buffer.
const RECONNECT_WAIT_MS = Number(process.env.RECONNECT_WAIT_MS ?? 20000);

wss.on("listening", () => {
  const address = wss.address();
  console.log(`WebSocket server bound to:`, address);
});

wss.on("connection", (ws) => {
  ws.on("message", (message) => {
    // A malformed message must not crash the process (and with it every session).
    let data;
    try {
      data = JSON.parse(message);
    } catch {
      console.log(`# Ignoring malformed message from ${ws.playerId ?? "?"}`);
      return;
    }
    if (!data || typeof data !== "object") return;

    if (data.type === "connect") {
      ws.playerId = data?.id ?? generateCode(6);

      // If data.id is provided, check for existing player and replace it
      if (data?.id) {
        const existingIdx = players.findIndex((p) => p.playerId === data.id);
        if (existingIdx !== -1) {
          players[existingIdx] = ws;
        } else {
          players.push(ws);
        }
      } else {
        players.push(ws);
      }

      console.log(`# Player ${ws.playerId} connected`);
      ws.send(JSON.stringify({ type: "welcome", playerId: ws.playerId }));

      // If this player was previously disconnected, cancel the deletion timer
      const d = disconnectedPlayers[ws.playerId];
      if (d) {
        clearTimeout(d.timeoutId);
        delete disconnectedPlayers[ws.playerId];
      }

      // Restore the session of this player. The old socket may not be closed yet
      // (half-open connection), so look the player up in all sessions, not only
      // in the disconnected list.
      const code =
        d?.code ??
        Object.keys(sessions).find((c) =>
          sessions[c].players.some((p) => p.playerId === ws.playerId),
        );
      const session = code && sessions[code];
      if (session) {
        const idx = session.players.findIndex(
          (p) => p.playerId === ws.playerId,
        );
        if (idx !== -1) {
          const old = session.players[idx];
          session.players[idx] = ws;
          if (old !== ws) {
            old.sessionCode = undefined; // its late close event must not affect the session
            old.terminate();
          }
        } else if (session.players.length < 2) {
          session.players.push(ws);
        }
        ws.sessionCode = code;
        console.log(`# Player ${ws.playerId} reconnected to Session ${code}`);
        // Tell both players that the session is complete again
        if (session.players.length === 2) {
          session.players.forEach((player, index) =>
            sendTo(player, { type: "sessionReady", player: index + 1 }),
          );
        }
      }

      return;
    }

    if (data.type === "createSession") {
      leaveCurrentSession(ws);
      const sessionCode = newSessionCode();
      sessions[sessionCode] = {
        players: [ws],
        code: sessionCode,
        playersReady: new Set(),
      };
      ws.sessionCode = sessionCode;
      ws.send(JSON.stringify({ type: "sessionCreated", code: sessionCode }));
      console.log(`# Player ${ws.playerId} created Session ${sessionCode}`);

      ws.send(JSON.stringify({ type: "sessionJoined", code: sessionCode }));
      return;
    }

    if (data.type === "cancelSession") {
      const sessionCode = data.code;
      const session = sessions[sessionCode];
      // Only a member of the session may cancel it
      if (!session || !session.players.includes(ws)) return;

      console.log(`# Player ${ws.playerId} cancelled Session ${sessionCode}`);
      // clear any pending reconnect timers for that session
      Object.keys(disconnectedPlayers).forEach((pid) => {
        if (disconnectedPlayers[pid].code === sessionCode) {
          clearTimeout(disconnectedPlayers[pid].timeoutId);
          delete disconnectedPlayers[pid];
        }
      });

      session.players.forEach((p) => {
        p.sessionCode = undefined;
        if (p !== ws) sendTo(p, { type: "sessionDeleted" });
      });
      delete sessions[sessionCode];
      return;
    }

    if (data.type === "leaveSession") {
      const sessionCode = data.code;
      if (!sessions[sessionCode] || ws.sessionCode !== sessionCode) return;

      console.log(`# Player ${ws.playerId} left Session ${sessionCode}`);
      leaveCurrentSession(ws);
      return;
    }

    if (data.type === "joinSession") {
      const sessionCode =
        typeof data.code === "string" ? data.code.trim().toUpperCase() : "";
      const session = sessions[sessionCode];
      if (
        session &&
        session.players.length === 1 &&
        session.players[0].playerId !== ws.playerId
      ) {
        leaveCurrentSession(ws);
        session.players.push(ws);
        ws.sessionCode = sessionCode;
        ws.send(JSON.stringify({ type: "sessionJoined", code: sessionCode }));
        console.log(`# Player ${ws.playerId} joined Session ${sessionCode}`);

        session.players.forEach((player, index) => {
          sendTo(player, { type: "sessionReady", player: index + 1 });
        });
      } else {
        ws.send(JSON.stringify({ type: "sessionInvalid" }));
        console.log(
          `# Player ${ws.playerId} attempted to join invalid Session ${sessionCode}`,
        );
      }
      return;
    }

    if (data.type === "gameStart") {
      if (ws.sessionCode && sessions[ws.sessionCode]) {
        const session = sessions[ws.sessionCode];
        if (!sessions[ws.sessionCode]?.firstPlayer) {
          const firstPlayer =
            session.players[Math.floor(Math.random() * session.players.length)]
              .playerId;
          sessions[ws.sessionCode].firstPlayer = firstPlayer;
        }
        console.log("firstPlayer = ", sessions[ws.sessionCode].firstPlayer);

        session.players.forEach((player) => {
          sendTo(player, {
            type: "coinToss",
            player: sessions[ws.sessionCode].firstPlayer,
          });
        });
      }
      return;
    }

    if (data.type === "finished_redraw") {
      if (ws.sessionCode && sessions[ws.sessionCode]) {
        const session = sessions[ws.sessionCode];
        // Count players, not messages: a repeated message must not start the round early
        session.playersReady.add(ws.playerId);

        console.log(
          `# Players ready in session ${ws.sessionCode}: ${session.playersReady.size}`,
        );

        if (session.playersReady.size === 2) {
          session.players.forEach((player) => {
            sendTo(player, { type: "start" });
          });
          session.playersReady.clear();
        }
      }
      return;
    }

    // Relay messages to the other player in the same session
    if (ws.sessionCode) {
      const sessionPlayers = sessions[ws.sessionCode]?.players || [];
      sessionPlayers.forEach((player) => {
        if (player !== ws && player.readyState === WebSocket.OPEN) {
          player.send(JSON.stringify(data));
        }
      });
    }
  });

  ws.on("close", () => {
    players = players.filter((player) => player !== ws);
    if (!ws.playerId) return;
    console.log(`# Player ${ws.playerId} disconnected`);

    const code = ws.sessionCode;
    const session = code && sessions[code];
    // Ignore sockets that are no longer part of the session (replaced by a reconnect)
    if (!session || !session.players.includes(ws)) return;

    // mark disconnected and wait for reconnection
    const timeoutId = setTimeout(() => {
      // if still disconnected after wait, delete session (notify remaining)
      if (disconnectedPlayers[ws.playerId] && sessions[code]) {
        const sess = sessions[code];
        const other = sess.players.find((p) => p.playerId !== ws.playerId);
        sendTo(other, { type: "sessionDeleted" });
        if (other) other.sessionCode = undefined;
        console.log(`# Session ${code} deleted due to no reconnection`);
        // cleanup any disconnected entries for this session
        Object.keys(disconnectedPlayers).forEach((pid) => {
          if (disconnectedPlayers[pid].code === code) {
            clearTimeout(disconnectedPlayers[pid].timeoutId);
            delete disconnectedPlayers[pid];
          }
        });
        delete sessions[code];
      }
    }, RECONNECT_WAIT_MS);

    disconnectedPlayers[ws.playerId] = { code, timeoutId };

    // Notify the other player
    const otherPlayer = session.players.find((p) => p !== ws);
    sendTo(otherPlayer, { type: "opponentDisconnected", playerId: ws.playerId });
    sendTo(otherPlayer, { type: "sessionUnready" });

    console.log(
      `# Player ${ws.playerId} disconnected from Session ${code}. Waiting for reconnection...`,
    );
  });
});

console.log(`## Server is up and running ##`);
