const websocketAddress = `ws://${CLIENT_CONFIG}`;

// Listeners that gwent.js and abilities.js register with socket.addEventListener("message", ...).
// They are remembered so that they can be moved to the new socket after a reconnect;
// otherwise the client would not receive any message after a reconnect.
const messageListeners = new Set();

function createSocket() {
  const s = new WebSocket(websocketAddress);
  s.addEventListener = (type, listener, options) => {
    if (type === "message") messageListeners.add(listener);
    EventTarget.prototype.addEventListener.call(s, type, listener, options);
  };
  s.removeEventListener = (type, listener, options) => {
    if (type === "message") messageListeners.delete(listener);
    EventTarget.prototype.removeEventListener.call(s, type, listener, options);
  };
  return s;
}

let socket = createSocket();
const noServerWarningElement = document.getElementById("no-server");

const btnCreateElem = document.getElementById("create-game");
btnCreateElem.addEventListener("click", () => createGame());
btnCreateElem.classList.add("disabled");

const btnJoinElem = document.getElementById("join-game");
btnJoinElem.addEventListener("click", () => joinGame());
btnJoinElem.classList.add("disabled");

btnReadyElem = document.getElementById("start-game");
btnReadyElem.classList.add("hidden");

const btnCancelElem = document.getElementById("cancel-game");
btnCancelElem.addEventListener("click", () => cancelSession());
btnCancelElem.classList.add("hidden");

const btnConfirmJoin = document.getElementById("confirm-join");
btnConfirmJoin.classList.add("hidden");

const inputGroup = document.getElementById("join-input");
const inputField = document.getElementById("session-input");
inputField.value = "";

const sessionIdDiv = document.getElementById("session-id");
sessionIdDiv.addEventListener("click", () => copySessionId());
sessionIdDiv.classList.add("hidden");

inputGroup.classList.add("hidden");

// Reconnection variables
// The client keeps trying (with a growing delay up to maxReconnectDelay), so that it
// also survives a server restart that takes longer than a few seconds.
let reconnectAttempts = 0;
const reconnectDelay = 1000; // first retry after 1 second
const maxReconnectDelay = 5000;
let reconnectTimeout = null;

function reconnectWebSocket() {
  reconnectAttempts++;
  const delay = Math.min(reconnectDelay * reconnectAttempts, maxReconnectDelay);
  console.log(
    `Attempting to reconnect... (attempt ${reconnectAttempts}, in ${delay} ms)`,
  );

  reconnectTimeout = setTimeout(() => {
    const oldSocket = socket;
    socket = createSocket();
    // Move the handlers of the game code to the new socket
    socket.onmessage = oldSocket.onmessage;
    messageListeners.forEach((listener) =>
      EventTarget.prototype.addEventListener.call(socket, "message", listener),
    );
    attachSocketListeners();
  }, delay);
}

function attachSocketListeners() {
  socket.onopen = () => {
    socket.send(
      JSON.stringify({
        type: "connect",
        id: playerId,
      }),
    );
    console.log("Connected to the server");
    reconnectAttempts = 0;
    noServerWarningElement.classList.add("hidden");
    btnCreateElem.classList.remove("disabled");
    btnJoinElem.classList.remove("disabled");
  };

  socket.onclose = () => {
    console.log("Disconnected from the server");
    noServerWarningElement.classList.remove("hidden");
    btnCreateElem.classList.add("disabled");
    btnJoinElem.classList.add("disabled");

    // Attempt to reconnect
    reconnectWebSocket();
  };

  socket.onerror = (error) => {
    console.error("WebSocket error:", error);
  };
}

// Initial socket listeners
attachSocketListeners();

var createdSessionId = null;
var joinedSessionId = null;

function createGame() {
  btnReadyElem.classList.add("disabled");
  btnCreateElem.classList.add("hidden");
  btnJoinElem.classList.add("hidden");

  btnReadyElem.classList.remove("hidden");
  btnCancelElem.classList.remove("hidden");
  socket.send(JSON.stringify({ type: "createSession" }));
}

function joinGame() {
  btnReadyElem.classList.add("hidden");
  btnCreateElem.classList.add("hidden");
  btnJoinElem.classList.add("hidden");

  btnCancelElem.classList.remove("hidden");
  btnConfirmJoin.classList.remove("hidden");
  inputGroup.classList.remove("hidden");

}

// Registered once. Registering it inside joinGame() added another listener on every
// click on "Join", so that one confirmation sent several joinSession messages.
btnConfirmJoin.addEventListener("click", async () => {
  const sessionCode = inputField.value.trim().toUpperCase();

  if (sessionCode.length) {
    socket.send(JSON.stringify({ type: "joinSession", code: sessionCode }));
    const joined = await findSession();

    if (joined) {
      btnReadyElem.classList.remove("hidden");
      inputGroup.classList.add("hidden");
      btnConfirmJoin.classList.add("hidden");
      joinedSessionId = sessionCode;
    } else {
      alert("Invalid session");
      joinedSessionId = null;
    }
  }
});

async function findSession() {
  return new Promise((resolve) => {
    const handleMessage = (event) => {
      const data = JSON.parse(event.data);

      if (data.type === "sessionJoined") {
        socket.removeEventListener("message", handleMessage);
        resolve(true);
      } else if (data.type === "sessionInvalid") {
        socket.removeEventListener("message", handleMessage);
        resolve(false);
      }
    };

    socket.addEventListener("message", handleMessage);
  });
}

function cancelSession() {
  console.log("cancelSession");
  btnReadyElem.classList.add("hidden");
  btnCreateElem.classList.remove("hidden");
  btnJoinElem.classList.remove("hidden");

  btnCancelElem.classList.add("hidden");
  sessionIdDiv.classList.add("hidden");
  btnConfirmJoin.classList.add("hidden");
  inputGroup.classList.add("hidden");

  if (createdSessionId) {
    console.log("Cancelled Session of code: " + createdSessionId);
    socket.send(
      JSON.stringify({ type: "cancelSession", code: createdSessionId }),
    );
    createdSessionId = null;
  } else if (joinedSessionId) {
    console.log("Left Session of code: " + joinedSessionId);
    socket.send(
      JSON.stringify({ type: "leaveSession", code: joinedSessionId }),
    );
    joinedSessionId = null;
  }
}

function copySessionId() {
  var sessionIdText = sessionIdDiv.innerText.slice(9);

  navigator.clipboard
    .writeText(sessionIdText)
    .then(() => {
      const tooltip = document.getElementById("tooltip");
      tooltip.classList.add("show");

      // Hide tooltip after 2 seconds
      setTimeout(() => {
        tooltip.classList.remove("show");
      }, 1500);
    })
    .catch((err) => {
      console.error("Failed to copy text: ", err);
    });
}

socket.addEventListener("message", (event) => {
  const data = JSON.parse(event.data);

  if (data.type === "sessionCreated") {
    createdSessionId = data.code;
    sessionIdDiv.classList.remove("hidden");

    sessionIdDiv.children[0].innerText = `Session: ${createdSessionId}`;
  }
});
