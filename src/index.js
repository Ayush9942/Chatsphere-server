const MAX_USERS = 20;
const MAX_MESSAGE_LENGTH = 2000;
const MAX_USERNAME_LENGTH = 64;
const MAX_MESSAGE_ID_LENGTH = 128;
const MAX_SEEN_IDS = 500;
const MAX_PAYLOAD_BYTES = 65536;

const CLOSE_ROOM_FULL = 4001;
const CLOSE_USERNAME_TAKEN = 4002;
const CLOSE_INVALID_JOIN = 4000;

const ROOM_PATH_REGEX = /^\/room\/([A-Za-z0-9_-]+)$/;

export class ChatRoom {
  constructor(state, env) {
    this.state = state;
    this.env = env;
    this.roomCode = null;
    // In-memory only: Map<WebSocket, { username, isGuest, uid, joinedAt }>
    this.sessions = new Map();
    this.hydrateSessions();
  }

  hydrateSessions() {
    if (typeof this.state.getWebSockets !== "function") {
      return;
    }

    const openSockets = this.state.getWebSockets();
    const openSet = new Set(openSockets);

    // Remove any stale sockets that are no longer open
    for (const ws of Array.from(this.sessions.keys())) {
      const isClosedState =
        typeof ws.readyState === "number" && ws.readyState !== 1;
      if (!openSet.has(ws) || isClosedState) {
        this.sessions.delete(ws);
      }
    }

    // Re-hydrate in-memory map from live WebSocket hibernation attachments (no persistent storage)
    for (const ws of openSockets) {
      const attachment = this.getAttachment(ws);
      if (!attachment) {
        continue;
      }
      if (!this.roomCode && typeof attachment.roomCode === "string") {
        this.roomCode = attachment.roomCode;
      }
      if (attachment.joined && !this.sessions.has(ws)) {
        this.sessions.set(ws, {
          username: attachment.username,
          isGuest: Boolean(attachment.isGuest),
          uid: attachment.uid,
          joinedAt: attachment.joinedAt
        });
      }
    }
  }

  getAttachment(ws) {
    if (typeof ws.deserializeAttachment !== "function") {
      return null;
    }
    try {
      return ws.deserializeAttachment();
    } catch {
      return null;
    }
  }

  setAttachment(ws, data) {
    if (typeof ws.serializeAttachment !== "function") {
      return;
    }
    try {
      ws.serializeAttachment(data);
    } catch {
      // Ignore if socket is already closing/closed
    }
  }

  safeSend(ws, payload) {
    try {
      ws.send(JSON.stringify(payload));
      return true;
    } catch {
      return false;
    }
  }

  safeClose(ws, code, reason) {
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

  getParticipants() {
    const participants = [];
    for (const session of this.sessions.values()) {
      participants.push({
        username: session.username,
        isGuest: session.isGuest
      });
    }
    return participants;
  }

  broadcastToOthers(senderWs, payload) {
    const serialized = JSON.stringify(payload);
    const deadSockets = [];

    for (const socket of this.sessions.keys()) {
      if (socket === senderWs) {
        continue;
      }
      try {
        socket.send(serialized);
      } catch {
        deadSockets.push(socket);
      }
    }

    for (const deadWs of deadSockets) {
      this.handleDisconnect(deadWs);
      this.safeClose(deadWs, 1011, "Connection lost");
    }
  }

  extractRoomCode(request) {
    try {
      const url = new URL(request.url);
      const match = url.pathname.match(ROOM_PATH_REGEX);
      return match ? match[1] : null;
    } catch {
      return null;
    }
  }

  async fetch(request) {
    const upgrade = request.headers.get("Upgrade");

    if (!upgrade || upgrade.toLowerCase() !== "websocket") {
      return new Response("ChatSphere room is running.", {
        status: 200
      });
    }

    const roomCode = this.extractRoomCode(request);
    if (roomCode) {
      this.roomCode = roomCode;
    }

    this.hydrateSessions();

    const pair = new WebSocketPair();
    const client = pair[0];
    const server = pair[1];

    this.state.acceptWebSocket(server);

    if (this.sessions.size >= MAX_USERS) {
      this.safeSend(server, {
        type: "room-full",
        maxUsers: MAX_USERS
      });
      this.safeClose(server, CLOSE_ROOM_FULL, "Room is full");

      return new Response(null, {
        status: 101,
        webSocket: client
      });
    }

    this.setAttachment(server, {
      roomCode: this.roomCode,
      joined: false
    });

    return new Response(null, {
      status: 101,
      webSocket: client
    });
  }

  webSocketMessage(ws, message) {
    this.hydrateSessions();

    let rawText;
    if (typeof message === "string") {
      rawText = message;
    } else if (message instanceof ArrayBuffer) {
      rawText = new TextDecoder().decode(message);
    } else {
      return;
    }

    if (rawText.length > MAX_PAYLOAD_BYTES) {
      this.safeSend(ws, {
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
        this.handleJoin(ws, data);
        break;
      case "message":
        this.handleMessage(ws, data);
        break;
      case "seen":
        this.handleSeen(ws, data);
        break;
      case "ping":
        this.safeSend(ws, { type: "pong" });
        break;
      default:
        break;
    }
  }

  handleJoin(ws, data) {
    // Idempotent re-join on the same already-joined socket
    if (this.sessions.has(ws)) {
      this.safeSend(ws, {
        type: "connected",
        room: this.roomCode,
        participants: this.getParticipants(),
        maxUsers: MAX_USERS
      });
      return;
    }

    if (this.sessions.size >= MAX_USERS) {
      this.safeSend(ws, {
        type: "room-full",
        maxUsers: MAX_USERS
      });
      this.safeClose(ws, CLOSE_ROOM_FULL, "Room is full");
      return;
    }

    if (typeof data.username !== "string") {
      this.safeSend(ws, {
        type: "error",
        message: "Username is required"
      });
      this.safeClose(ws, CLOSE_INVALID_JOIN, "Invalid username");
      return;
    }

    const username = data.username.trim();
    if (username.length === 0 || username.length > MAX_USERNAME_LENGTH) {
      this.safeSend(ws, {
        type: "error",
        message: `Username must be between 1 and ${MAX_USERNAME_LENGTH} characters`
      });
      this.safeClose(ws, CLOSE_INVALID_JOIN, "Invalid username");
      return;
    }

    const normalizedUsername = username.toLowerCase();
    for (const [otherWs, existingSession] of this.sessions.entries()) {
      if (
        otherWs !== ws &&
        existingSession.username.toLowerCase() === normalizedUsername
      ) {
        this.safeSend(ws, {
          type: "username-taken"
        });
        this.safeClose(ws, CLOSE_USERNAME_TAKEN, "Username already taken");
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

    this.sessions.set(ws, session);
    this.setAttachment(ws, {
      roomCode: this.roomCode,
      joined: true,
      ...session
    });

    const participants = this.getParticipants();

    this.safeSend(ws, {
      type: "connected",
      room: this.roomCode,
      participants,
      maxUsers: MAX_USERS
    });

    this.broadcastToOthers(ws, {
      type: "peer-joined",
      username: session.username,
      participants
    });
  }

  handleMessage(ws, data) {
    const session = this.sessions.get(ws);
    if (!session) {
      return;
    }

    if (
      typeof data.id !== "string" ||
      data.id.trim().length === 0 ||
      data.id.length > MAX_MESSAGE_ID_LENGTH
    ) {
      this.safeSend(ws, {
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
      this.safeSend(ws, {
        type: "error",
        message: `Message text must be non-empty and at most ${MAX_MESSAGE_LENGTH} characters`
      });
      return;
    }

    const timestamp = Date.now();

    // Single-tick delivery receipt back to sender
    this.safeSend(ws, {
      type: "delivered",
      id: data.id
    });

    // Broadcast message with authenticated sender identity and server timestamp
    this.broadcastToOthers(ws, {
      type: "message",
      id: data.id,
      text: data.text,
      sender: session.username,
      isGuest: session.isGuest,
      timestamp
    });
  }

  handleSeen(ws, data) {
    const session = this.sessions.get(ws);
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

    this.broadcastToOthers(ws, {
      type: "seen",
      messageIds,
      seenBy: session.username
    });
  }

  handleDisconnect(ws) {
    let session = this.sessions.get(ws);

    if (!session) {
      const attachment = this.getAttachment(ws);
      if (attachment && attachment.joined && typeof attachment.username === "string") {
        session = {
          username: attachment.username,
          isGuest: Boolean(attachment.isGuest),
          uid: attachment.uid,
          joinedAt: attachment.joinedAt
        };
        if (!this.roomCode && typeof attachment.roomCode === "string") {
          this.roomCode = attachment.roomCode;
        }
      }
    }

    // Immediately remove from active room map and clear ephemeral attachment so guest usernames are freed
    this.sessions.delete(ws);
    this.setAttachment(ws, null);

    // Sync remaining active sockets (handles hibernation wake-up and stale peers)
    this.hydrateSessions();

    if (!session) {
      return;
    }

    if (this.sessions.size === 0) {
      this.sessions.clear();
      if (
        typeof this.state.getWebSockets === "function" &&
        this.state.getWebSockets().length === 0
      ) {
        this.roomCode = null;
      }
      return;
    }

    const participants = this.getParticipants();

    this.broadcastToOthers(ws, {
      type: "peer-left",
      username: session.username,
      participants
    });
  }

  webSocketClose(ws, code, reason) {
    this.handleDisconnect(ws);
    this.safeClose(ws, code, reason);
  }

  webSocketError(ws) {
    this.handleDisconnect(ws);
    this.safeClose(ws, 1011, "WebSocket error");
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);

    const match = url.pathname.match(ROOM_PATH_REGEX);

    if (!match) {
      return new Response("ChatSphere signaling server is running.", {
        status: 200
      });
    }

    const roomCode = match[1];

    const room =
      typeof env.CHAT_ROOM.getByName === "function"
        ? env.CHAT_ROOM.getByName(roomCode)
        : env.CHAT_ROOM.get(env.CHAT_ROOM.idFromName(roomCode));

    return room.fetch(request);
  }
};