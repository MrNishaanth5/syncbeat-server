/**
 * SyncBeat Server
 * Handles room creation/joining (HTTP) and real-time sync (WebSocket).
 * Uses in-memory storage (no database needed) — simple and free to deploy.
 * Rooms auto-expire after 4 hours of inactivity.
 */

const express = require('express');
const cors = require('cors');
const http = require('http');
const { WebSocketServer } = require('ws');

const app = express();
app.use(cors());
app.use(express.json());

const server = http.createServer(app);
const wss = new WebSocketServer({ server });

// ---- In-memory room store ----
// rooms = Map<roomCode, { hostId, state, trackId, positionMs, lastUpdated, members: Map<userId, ws> }>
const rooms = new Map();
const MAX_MEMBERS = 5;
const ROOM_TTL_MS = 4 * 60 * 60 * 1000; // 4 hours

function generateRoomCode() {
  const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  let code;
  do {
    code = Array.from({ length: 6 }, () => chars[Math.floor(Math.random() * chars.length)]).join('');
  } while (rooms.has(code));
  return code;
}

function cleanupStaleRooms() {
  const now = Date.now();
  for (const [code, room] of rooms.entries()) {
    if (now - room.lastUpdated > ROOM_TTL_MS) {
      rooms.delete(code);
      console.log(`[cleanup] Removed stale room ${code}`);
    }
  }
}
setInterval(cleanupStaleRooms, 30 * 60 * 1000); // every 30 min

// ---- HTTP Routes ----

app.get('/', (req, res) => {
  res.json({ status: 'SyncBeat server running', rooms: rooms.size });
});

app.get('/health', (req, res) => res.json({ ok: true }));

// Create a room
app.post('/api/rooms', (req, res) => {
  const { userId } = req.body;
  if (!userId) return res.status(400).json({ error: 'userId required' });

  const code = generateRoomCode();
  rooms.set(code, {
    hostId: userId,
    state: 'paused',
    trackId: null,
    trackSource: null,
    positionMs: 0,
    lastUpdated: Date.now(),
    members: new Map(), // userId -> ws connection
  });

  console.log(`[room] Created ${code} by host ${userId}`);
  res.json({ room_code: code });
});

// Join a room
app.post('/api/rooms/:code/join', (req, res) => {
  const { code } = req.params;
  const { userId } = req.body;
  const room = rooms.get(code.toUpperCase());

  if (!room) return res.status(404).json({ error: 'Room not found' });
  if (room.members.size >= MAX_MEMBERS) return res.status(403).json({ error: 'Room full' });

  res.json({
    ok: true,
    current_state: {
      state: room.state,
      track_id: room.trackId,
      position_ms: room.positionMs,
      server_time: Date.now(),
    },
  });
});

// ---- WebSocket handling ----

wss.on('connection', (ws, req) => {
  const url = new URL(req.url, `http://${req.headers.host}`);
  const pathParts = url.pathname.split('/'); // ['', 'ws', 'CODE']
  const roomCode = (pathParts[2] || '').toUpperCase();
  const userId = url.searchParams.get('userId');

  const room = rooms.get(roomCode);
  if (!room || !userId) {
    ws.close(1008, 'Invalid room or userId');
    return;
  }

  room.members.set(userId, ws);
  ws.roomCode = roomCode;
  ws.userId = userId;
  console.log(`[ws] ${userId} joined ${roomCode} (${room.members.size}/${MAX_MEMBERS})`);

  // Notify everyone of new member
  broadcastToRoom(roomCode, {
    type: 'MEMBER_JOINED',
    user_id: userId,
    count: room.members.size,
  });

  // Send current room state to the newly connected client
  ws.send(JSON.stringify({
    type: 'ROOM_STATE',
    state: room.state,
    track_id: room.trackId,
    position_ms: room.positionMs,
    server_time: Date.now(),
  }));

  ws.on('message', (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }
    handleMessage(roomCode, userId, msg, ws);
  });

  ws.on('close', () => {
    room.members.delete(userId);
    console.log(`[ws] ${userId} left ${roomCode} (${room.members.size}/${MAX_MEMBERS})`);
    broadcastToRoom(roomCode, { type: 'MEMBER_LEFT', user_id: userId, count: room.members.size });

    // If host left and room is empty, clean it up
    if (room.members.size === 0) {
      rooms.delete(roomCode);
      console.log(`[room] ${roomCode} closed (empty)`);
    }
  });
});

function handleMessage(roomCode, userId, msg, senderWs) {
  const room = rooms.get(roomCode);
  if (!room) return;
  room.lastUpdated = Date.now();

  switch (msg.type) {
    case 'CLOCK_SYNC': {
      // Reply only to sender with server receive time
      const t2 = Date.now();
      senderWs.send(JSON.stringify({
        type: 'CLOCK_SYNC_REPLY',
        T1: msg.T1,
        T2: t2,
      }));
      break;
    }

    case 'PLAY': {
      // Only host can control playback
      if (userId !== room.hostId) return;
      room.state = 'playing';
      room.positionMs = msg.position_ms || 0;
      room.trackId = msg.track_id || room.trackId;
      broadcastToRoom(roomCode, {
        type: 'PLAY',
        track_id: room.trackId,
        position_ms: room.positionMs,
        play_at: msg.play_at,
      });
      break;
    }

    case 'PAUSE': {
      if (userId !== room.hostId) return;
      room.state = 'paused';
      broadcastToRoom(roomCode, {
        type: 'PAUSE',
        pause_at: msg.pause_at,
      });
      break;
    }

    case 'SEEK': {
      if (userId !== room.hostId) return;
      room.state = 'playing';
      room.positionMs = msg.position_ms;
      broadcastToRoom(roomCode, {
        type: 'SEEK',
        position_ms: msg.position_ms,
        play_at: msg.play_at,
      });
      break;
    }

    case 'TRACK_LOADED': {
      if (userId !== room.hostId) return;
      room.trackId = msg.track_id;
      room.trackSource = msg.track_source;
      broadcastToRoom(roomCode, {
        type: 'TRACK_LOADED',
        track_id: msg.track_id,
        track_source: msg.track_source,
        title: msg.title,
        artist: msg.artist,
      });
      break;
    }

    default:
      break;
  }
}

function broadcastToRoom(roomCode, payload) {
  const room = rooms.get(roomCode);
  if (!room) return;
  const json = JSON.stringify(payload);
  for (const ws of room.members.values()) {
    if (ws.readyState === ws.OPEN) {
      ws.send(json);
    }
  }
}

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`SyncBeat server running on port ${PORT}`);
});
