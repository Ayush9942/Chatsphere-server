const http = require("http");
const WebSocket = require("ws");

const PORT = Number(process.env.PORT) || 3000;
const HOST = "0.0.0.0";

const MAX_USERS = 20;
const MAX_MESSAGE_LENGTH = 2000;
const MAX_USERNAME_LENGTH = 64;
const MAX_MESSAGE_ID_LENGTH = 128;
const MAX_SEEN_IDS = 500;
const MAX_PAYLOAD_BYTES = 65536;

const CLOSE_INVALID_JOIN = 4000;
const CLOSE_ROOM_FULL = 4001;
const CLOSE_USERNAME_TAKEN = 4002;

const ROOM_PATH_REGEX = /^\/room\/([A-Za-z0-9_-]+)$/;

// In-memory only: Map<roomCode, Map<WebSocket, { username, isGuest, uid, joinedAt }>>
const rooms = new Map();

function getOrCreateRoom(roomCode) {
  let room = rooms.get(roomCode);
  if (!room) {
    room = new Map();
    rooms.set(roomCode, room);
  }
  return room;
}

function pruneDeadSockets(roomCode) {
  const room = rooms.get(roomCode);
  if (!room) {
    return null;
  }
  for (const ws of Array.from(room.keys())) {
    if (ws.readyState !== WebSocket.OPEN) {
      room.delete(ws);
    }
  }
  if (room.size === 0) {
    rooms.delete(roomCode);
    return null;
  }
  return room;
}

function getParticipants(room) {
  const participants = [];
  for (const session of room.values()) {
    participants.push({
      username: session.username,
      isGuest: session.isGuest
    });
  }
  return participants;
}

function safeSend(ws, payload) {
  if (ws.readyState !== WebSocket.OPEN) {
    return false;
  }
  try {
    ws.send(JSON.stringify(payload));
    return true;
  } catch {
    return false;
  }
}

function safeClose(ws, code, reason) {
  try {
    const isValidCode =
      typeof code === "number" &&
      (code === 1000 || (code >= 3000 && code <= 4999));
    if (isValidCode) {
      ws.close(code, typeof reason === "string" ? reason : "");
    } else {
      ws.close();
    }
  } catch {
    // Socket already closed
  }
}

function broadcastToOthers(roomCode, senderWs, payload) {
  const room = rooms.get(roomCode);
  if (!room) {
    return;
  }

  const serialized = JSON.stringify(payload);
  const deadSockets = [];

  for (const socket of room.keys()) {
    if (socket === senderWs) {
      continue;
    }
    if (socket.readyState !== WebSocket.OPEN) {
      deadSockets.push(socket);
      continue;
    }
    try {
      socket.send(serialized);
    } catch {
      deadSockets.push(socket);
    }
  }

  for (const deadWs of deadSockets) {
    handleDisconnect(deadWs, roomCode);
    safeClose(deadWs, 1011, "Connection lost");
  }
}

function handleDisconnect(ws, roomCode) {
  const room = rooms.get(roomCode);
  if (!room) {
    return;
  }

  const session = room.get(ws);
  if (!session) {
    if (room.size === 0) {
      rooms.delete(roomCode);
    }
    return;
  }

  // Immediately remove from active room map so guest usernames are freed
  room.delete(ws);

  if (room.size === 0) {
    rooms.delete(roomCode);
    return;
  }

  const participants = getParticipants(room);
  broadcastToOthers(roomCode, ws, {
    type: "peer-left",
    username: session.username,
    participants
  });
}

function handleJoin(ws, roomCode, data) {
  pruneDeadSockets(roomCode);
  const room = getOrCreateRoom(roomCode);

  if (room.has(ws)) {
    safeSend(ws, {
      type: "connected",
      room: roomCode,
      participants: getParticipants(room),
      maxUsers: MAX_USERS
    });
    return;
  }

  if (room.size >= MAX_USERS) {
    safeSend(ws, {
      type: "room-full",
      maxUsers: MAX_USERS
    });
    safeClose(ws, CLOSE_ROOM_FULL, "Room is full");
    return;
  }

  if (typeof data.username !== "string") {
    safeSend(ws, {
      type: "error",
      message: "Username is required"
    });
    safeClose(ws, CLOSE_INVALID_JOIN, "Invalid username");
    return;
  }

  const username = data.username.trim();
  if (username.length === 0 || username.length > MAX_USERNAME_LENGTH) {
    safeSend(ws, {
      type: "error",
      message: `Username must be between 1 and ${MAX_USERNAME_LENGTH} characters`
    });
    safeClose(ws, CLOSE_INVALID_JOIN, "Invalid username");
    return;
  }

  const normalizedUsername = username.toLowerCase();
  for (const [otherWs, existingSession] of room.entries()) {
    if (
      otherWs !== ws &&
      existingSession.username.toLowerCase() === normalizedUsername
    ) {
      safeSend(ws, {
        type: "username-taken"
      });
      safeClose(ws, CLOSE_USERNAME_TAKEN, "Username already taken");
      return;
    }
  }

  const isGuest = Boolean(data.isGuest);
  const uid =
    typeof data.uid === "string" && data.uid.trim().length > 0
      ? data.uid.trim()
      : undefined;

  const session = {
    username,
    isGuest,
    uid,
    joinedAt: Date.now()
  };

  room.set(ws, session);

  const participants = getParticipants(room);

  safeSend(ws, {
    type: "connected",
    room: roomCode,
    participants,
    maxUsers: MAX_USERS
  });

  broadcastToOthers(roomCode, ws, {
    type: "peer-joined",
    username: session.username,
    participants
  });
}

function handleMessage(ws, roomCode, data) {
  const room = rooms.get(roomCode);
  const session = room ? room.get(ws) : null;
  if (!session) {
    return;
  }

  if (
    typeof data.id !== "string" ||
    data.id.trim().length === 0 ||
    data.id.length > MAX_MESSAGE_ID_LENGTH
  ) {
    safeSend(ws, {
      type: "error",
      message: "Invalid message id"
    });
    return;
  }

  if (
    typeof data.text !== "string" ||
    data.text.trim().length === 0 ||
    data.text.length > MAX_MESSAGE_LENGTH
  ) {
    safeSend(ws, {
      type: "error",
      message: `Message text must be non-empty and at most ${MAX_MESSAGE_LENGTH} characters`
    });
    return;
  }

  const timestamp = Date.now();

  safeSend(ws, {
    type: "delivered",
    id: data.id
  });

  broadcastToOthers(roomCode, ws, {
    type: "message",
    id: data.id,
    text: data.text,
    sender: session.username,
    isGuest: session.isGuest,
    timestamp
  });
}

function handleSeen(ws, roomCode, data) {
  const room = rooms.get(roomCode);
  const session = room ? room.get(ws) : null;
  if (!session) {
    return;
  }

  if (!Array.isArray(data.messageIds)) {
    return;
  }

  const seenSet = new Set();
  const messageIds = [];

  for (const rawId of data.messageIds) {
    if (messageIds.length >= MAX_SEEN_IDS) {
      break;
    }
    if (
      typeof rawId === "string" &&
      rawId.trim().length > 0 &&
      rawId.length <= MAX_MESSAGE_ID_LENGTH &&
      !seenSet.has(rawId)
    ) {
      seenSet.add(rawId);
      messageIds.push(rawId);
    }
  }

  if (messageIds.length === 0) {
    return;
  }

  broadcastToOthers(roomCode, ws, {
    type: "seen",
    messageIds,
    seenBy: session.username
  });
}

function handleRoomConnection(ws, roomCode) {
  const activeRoom = pruneDeadSockets(roomCode);

  if (activeRoom && activeRoom.size >= MAX_USERS) {
    safeSend(ws, {
      type: "room-full",
      maxUsers: MAX_USERS
    });
    safeClose(ws, CLOSE_ROOM_FULL, "Room is full");
    return;
  }

  ws.on("message", (rawData) => {
    const rawText = rawData.toString();
    if (rawText.length > MAX_PAYLOAD_BYTES) {
      safeSend(ws, {
        type: "error",
        message: "Payload too large"
      });
      return;
    }

    let data;
    try {
      data = JSON.parse(rawText);
    } catch {
      return;
    }

    if (!data || typeof data !== "object" || Array.isArray(data)) {
      return;
    }

    switch (data.type) {
      case "join":
        handleJoin(ws, roomCode, data);
        break;
      case "message":
        handleMessage(ws, roomCode, data);
        break;
      case "seen":
        handleSeen(ws, roomCode, data);
        break;
      case "ping":
        safeSend(ws, { type: "pong" });
        break;
      default:
        break;
    }
  });

  ws.on("close", () => {
    handleDisconnect(ws, roomCode);
  });

  ws.on("error", () => {
    handleDisconnect(ws, roomCode);
    safeClose(ws, 1011, "WebSocket error");
  });
}

const httpServer = http.createServer((req, res) => {
  let pathname = "/";
  try {
    pathname = new URL(req.url || "/", `http://${req.headers.host || "localhost"}`).pathname;
  } catch {
    pathname = "/";
  }

  res.setHeader("Content-Type", "text/plain; charset=utf-8");

  if (ROOM_PATH_REGEX.test(pathname)) {
    res.writeHead(200);
    res.end("ChatSphere room is running.");
    return;
  }

  res.writeHead(200);
  res.end("ChatSphere signaling server is running.");
});

const wss = new WebSocket.Server({
  noServer: true,
  maxPayload: MAX_PAYLOAD_BYTES
});

httpServer.on("upgrade", (request, socket, head) => {
  let pathname = "/";
  try {
    pathname = new URL(request.url || "/", `http://${request.headers.host || "localhost"}`).pathname;
  } catch {
    socket.destroy();
    return;
  }

  const match = pathname.match(ROOM_PATH_REGEX);
  if (!match) {
    socket.write("HTTP/1.1 404 Not Found\r\nConnection: close\r\n\r\n");
    socket.destroy();
    return;
  }

  const roomCode = match[1];
  wss.handleUpgrade(request, socket, head, (ws) => {
    handleRoomConnection(ws, roomCode);
  });
});

httpServer.listen(PORT, HOST, () => {
  console.log(`ChatSphere server running on http://${HOST}:${PORT}`);
});