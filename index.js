/**
 * SyncBeat Server
 * Handles room creation/joining (HTTP), file uploads for playlists,
 * and real-time sync (WebSocket). In-memory storage — no database needed.
 * Uploaded songs are deleted automatically when a room closes.
 */

const express = require('express');
const cors = require('cors');
const http = require('http');
const fs = require('fs');
const path = require('path');
const multer = require('multer');
const { WebSocketServer } = require('ws');

const app = express();
app.use(cors());
app.use(express.json());

const server = http.createServer(app);
const wss = new WebSocketServer({ server });

const UPLOADS_DIR = path.join(__dirname, 'uploads');
if (!fs.existsSync(UPLOADS_DIR)) fs.mkdirSync(UPLOADS_DIR);

// Serve uploaded files statically at /files/<roomCode>/<filename>
app.use('/files', express.static(UPLOADS_DIR));

// ---- Multer setup: saves each upload under uploads/<roomCode>/ ----
const storage = multer.diskStorage({
  destination: (req, file, cb) => {
    const code = (req.params.code || '').toUpperCase();
    const dir = path.join(UPLOADS_DIR, code);
    if (!fs.existsSync(dir)) fs.mkdirSync(dir, { recursive: true });
    cb(null, dir);
  },
  filename: (req, file, cb) => {
    const safe = Date.now() + '-' + file.originalname.replace(/[^a-zA-Z0-9.\-_]/g, '_');
    cb(null, safe);
  },
});
const upload = multer({ storage, limits: { fileSize: 20 * 1024 * 1024 } }); // 20MB per file max

// ---- In-memory room store ----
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

function deleteRoomFiles(code) {
  const dir = path.join(UPLOADS_DIR, code);
  if (fs.existsSync(dir)) {
    fs.rmSync(dir, { recursive: true, force: true });
    console.log(`[cleanup] Deleted files for room ${code}`);
  }
}

function closeRoom(code) {
  rooms.delete(code);
  deleteRoomFiles(code);
  console.log(`[room] ${code} closed`);
}

function cleanupStaleRooms() {
  const now = Date.now();
  for (const [code, room] of rooms.entries()) {
    if (now - room.lastUpdated > ROOM_TTL_MS) {
      closeRoom(code);
    }
  }
}
setInterval(cleanupStaleRooms, 30 * 60 * 1000);

// ---- HTTP Routes ----

app.get('/', (req, res) => {
  res.json({ status: 'SyncBeat server running', rooms: rooms.size });
});

app.get('/health', (req, res) => res.json({ ok: true }));

app.post('/api/rooms', (req, res) => {
  const { userId } = req.body;
  if (!userId) return res.status(400).json({ error: 'userId required' });

  const code = generateRoomCode();
  rooms.set(code, {
    hostId: userId,
    state: 'paused',
    trackId: null,
    positionMs: 0,
    lastUpdated: Date.now(),
    members: new Map(),
  });

  console.log(`[room] Created ${code} by host ${userId}`);
  res.json({ room_code: code });
});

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

// Upload a song file for a room (host only). Field name: "file", plus "userId" field.
app.post('/api/rooms/:code/upload', upload.single('file'), (req, res) => {
  const code = (req.params.code || '').toUpperCase();
  const room = rooms.get(code);
  const { userId } = req.body;

  if (!room) return res.status(404).json({ error: 'Room not found' });
  if (userId !== room.hostId) return res.status(403).json({ error: 'Only host can upload' });
  if (!req.file) return res.status(400).json({ error: 'No file uploaded' });

  const relativeUrl = `/files/${code}/${req.file.filename}`;

  // Build an absolute URL for clients. Prefer an explicit BASE_URL env var if provided
  // (useful behind proxies); otherwise derive from request proto/host.
  const fullUrl = (process.env.BASE_URL && process.env.BASE_URL.length > 0)
    ? `${process.env.BASE_URL}${relativeUrl}`
    : `${req.headers['x-forwarded-proto'] || req.protocol}://${req.get('host')}${relativeUrl}`;

  console.log(`[upload] ${code}: ${req.file.originalname} -> ${relativeUrl} (${(req.file.size / 1024 / 1024).toFixed(2)}MB)`);
  res.json({ url: fullUrl });
});

// ---- WebSocket handling ----

wss.on('connection', (ws, req) => {
  const url = new URL(req.url, `http://${req.headers.host}`);
  const pathParts = url.pathname.split('/');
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

  broadcastToRoom(roomCode, { type: 'MEMBER_JOINED', user_id: userId, count: room.members.size });

  ws.send(JSON.stringify({
    type: 'ROOM_STATE',
    state: room.state,
    track_id: room.trackId,
    position_ms: room.positionMs,
    server_time: Date.now(),
  }));

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch { return; }
    handleMessage(roomCode, userId, msg, ws);
  });

  ws.on('close', () => {
    room.members.delete(userId);
    console.log(`[ws] ${userId} left ${roomCode} (${room.members.size}/${MAX_MEMBERS})`);
    broadcastToRoom(roomCode, { type: 'MEMBER_LEFT', user_id: userId, count: room.members.size });

    if (room.members.size === 0) {
      closeRoom(roomCode);
    }
  });
});

function handleMessage(roomCode, userId, msg, senderWs) {
  const room = rooms.get(roomCode);
  if (!room) return;
  room.lastUpdated = Date.now();

  switch (msg.type) {
    case 'CLOCK_SYNC': {
      const t2 = Date.now();
      senderWs.send(JSON.stringify({ type: 'CLOCK_SYNC_REPLY', T1: msg.T1, T2: t2 }));
      break;
    }
    case 'PLAY': {
      if (userId !== room.hostId) return;
      room.state = 'playing';
      room.positionMs = msg.position_ms || 0;
      room.trackId = msg.track_id || room.trackId;
      broadcastToRoom(roomCode, { type: 'PLAY', track_id: room.trackId, position_ms: room.positionMs, play_at: msg.play_at });
      break;
    }
    case 'PAUSE': {
      if (userId !== room.hostId) return;
      room.state = 'paused';
      broadcastToRoom(roomCode, { type: 'PAUSE', pause_at: msg.pause_at });
      break;
    }
    case 'SEEK': {
      if (userId !== room.hostId) return;
      room.state = 'playing';
      room.positionMs = msg.position_ms;
      broadcastToRoom(roomCode, { type: 'SEEK', position_ms: msg.position_ms, play_at: msg.play_at });
      break;
    }
    case 'TRACK_LOADED': {
      if (userId !== room.hostId) return;
      room.trackId = msg.track_id;
      broadcastToRoom(roomCode, {
        type: 'TRACK_LOADED',
        track_id: msg.track_id,
        title: msg.title,
        artist: msg.artist,
      });
      break;
    }
    case 'QUEUE_UPDATE': {
      if (userId !== room.hostId) return;
      broadcastToRoom(roomCode, {
        type: 'QUEUE_UPDATE',
        current_index: msg.current_index,
        total: msg.total,
        next_title: msg.next_title,
        next_artist: msg.next_artist,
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
    if (ws.readyState === ws.OPEN) ws.send(json);
  }
}

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`SyncBeat server running on port ${PORT}`);
});
