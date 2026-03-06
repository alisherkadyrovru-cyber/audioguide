'use strict';

const express   = require('express');
const { WebSocketServer } = require('ws');
const https     = require('https');
const http      = require('http');
const fs        = require('fs');
const path      = require('path');
const QRCode    = require('qrcode');

// ── Config ────────────────────────────────────────────────────────────────────
const MAX_LISTENERS    = 30;          // max tourists per room
const PORT             = process.env.PORT || 3000;
const GUIDE_TIMEOUT_MS = 30_000;      // close room 30s after guide leaves
const HEARTBEAT_MS     = 10_000;      // native ws ping/pong interval

// ── HTTP / HTTPS server ───────────────────────────────────────────────────────
// Railway terminates SSL at the proxy — use plain HTTP in production.
// Locally: use HTTPS if certs/ exist, otherwise fall back to HTTP.
const app = express();
app.use(express.static(path.join(__dirname, 'public')));

const keyPath  = path.join(__dirname, 'certs', 'key.pem');
const certPath = path.join(__dirname, 'certs', 'cert.pem');
const useHttps = fs.existsSync(keyPath) && fs.existsSync(certPath);

const server = useHttps
  ? https.createServer({ key: fs.readFileSync(keyPath), cert: fs.readFileSync(certPath) }, app)
  : http.createServer(app);

const wss = new WebSocketServer({ server, perMessageDeflate: false });

// ── Room storage ──────────────────────────────────────────────────────────────
// code -> { guideWs, tourists: Set<ws>, mimeType, closeTimer }
const rooms = new Map();

// ── Code generation ───────────────────────────────────────────────────────────
const CODE_CHARS = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'; // no O/0/I/1

function generateCode() {
  let code;
  do {
    code = Array.from({ length: 6 }, () =>
      CODE_CHARS[Math.floor(Math.random() * CODE_CHARS.length)]
    ).join('');
  } while (rooms.has(code));
  return code;
}

// ── Helpers ───────────────────────────────────────────────────────────────────
function send(ws, obj) {
  if (ws.readyState === 1) ws.send(JSON.stringify(obj));
}

function broadcastTouristCount(room) {
  if (!room || !room.guideWs) return;
  send(room.guideWs, { type: 'tourist_count', count: room.tourists.size });
}

function closeRoom(code, reason) {
  const room = rooms.get(code);
  if (!room) return;
  clearTimeout(room.closeTimer);

  // notify all tourists
  for (const tw of room.tourists) {
    send(tw, { type: 'room_closed', reason: reason || 'Гид завершил сессию' });
    tw._roomCode = null;
  }
  rooms.delete(code);
  console.log(`[room ${code}] closed. Reason: ${reason}`);
}

function scheduleRoomClose(code) {
  const room = rooms.get(code);
  if (!room) return;
  clearTimeout(room.closeTimer);
  room.closeTimer = setTimeout(() => {
    console.log(`[room ${code}] guide timeout — closing`);
    closeRoom(code, 'Гид отключился');
  }, GUIDE_TIMEOUT_MS);
}

// ── Heartbeat ─────────────────────────────────────────────────────────────────
const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) {
      ws.terminate();
      continue;
    }
    ws.isAlive = false;
    ws.ping();
  }
}, HEARTBEAT_MS);

wss.on('close', () => clearInterval(heartbeat));

// ── WebSocket connection handler ───────────────────────────────────────────────
wss.on('connection', (ws, req) => {
  ws.isAlive   = true;
  ws._role     = null;   // 'guide' | 'tourist'
  ws._roomCode = null;

  ws.on('pong', () => { ws.isAlive = true; });

  ws.on('message', async (data, isBinary) => {
    // ── Binary: audio chunk from guide ──────────────────────────────────────
    if (isBinary) {
      if (ws._role !== 'guide') return;
      const room = rooms.get(ws._roomCode);
      if (!room) return;
      let relayed = 0;
      for (const tw of room.tourists) {
        if (tw.readyState === 1) { tw.send(data, { binary: true }); relayed++; }
      }
      console.log(`[room ${ws._roomCode}] chunk ${data.length}B → relayed to ${relayed}/${room.tourists.size} tourists`);
      return;
    }

    // ── JSON messages ────────────────────────────────────────────────────────
    let msg;
    try { msg = JSON.parse(data.toString()); } catch { return; }

    if (msg.type === 'ping') return; // keepalive

    // ── create_room ──────────────────────────────────────────────────────────
    if (msg.type === 'create_room') {
      // cleanup previous room if guide reconnects
      if (ws._roomCode) closeRoom(ws._roomCode, 'Гид создал новую комнату');

      const code = generateCode();
      // On Railway the app runs behind a TLS proxy — detect real protocol
      const proto  = req.headers['x-forwarded-proto'] || (useHttps ? 'https' : 'http');
      const origin = `${proto}://${req.headers.host}`;
      const url    = `${origin}/?code=${code}`;

      let qrDataUrl;
      try {
        qrDataUrl = await QRCode.toDataURL(url, { width: 240, margin: 2 });
      } catch (e) {
        qrDataUrl = '';
      }

      rooms.set(code, {
        guideWs:    ws,
        tourists:   new Set(),
        mimeType:   null,
        closeTimer: null,
        url,
      });

      ws._role     = 'guide';
      ws._roomCode = code;

      send(ws, { type: 'room_created', code, qrDataUrl, url });
      console.log(`[room ${code}] created. URL: ${url}`);
      return;
    }

    // ── join_room ────────────────────────────────────────────────────────────
    if (msg.type === 'join_room') {
      const code = (msg.code || '').toString().trim().toUpperCase();
      const room = rooms.get(code);

      if (!room) {
        send(ws, { type: 'error', message: 'Комната не найдена. Проверьте код.' });
        return;
      }
      if (room.tourists.size >= MAX_LISTENERS) {
        send(ws, { type: 'error', message: 'Комната заполнена. Попробуйте позже.' });
        return;
      }

      // leave previous room if any
      if (ws._roomCode) {
        const prevRoom = rooms.get(ws._roomCode);
        if (prevRoom) {
          prevRoom.tourists.delete(ws);
          broadcastTouristCount(prevRoom);
        }
      }

      ws._role     = 'tourist';
      ws._roomCode = code;
      room.tourists.add(ws);

      send(ws, { type: 'room_joined', code });

      // if guide is already streaming, tell tourist which codec
      if (room.mimeType) {
        send(ws, { type: 'audio_start', mimeType: room.mimeType });
      }

      broadcastTouristCount(room);
      console.log(`[room ${code}] tourist joined (${room.tourists.size}/${MAX_LISTENERS})`);
      return;
    }

    // ── audio_start ──────────────────────────────────────────────────────────
    if (msg.type === 'audio_start' && ws._role === 'guide') {
      const room = rooms.get(ws._roomCode);
      if (!room) return;
      room.mimeType = msg.mimeType;
      for (const tw of room.tourists) {
        send(tw, { type: 'audio_start', mimeType: msg.mimeType });
      }
      console.log(`[room ${ws._roomCode}] audio_start codec=${msg.mimeType}`);
      return;
    }

    // ── audio_stop ───────────────────────────────────────────────────────────
    if (msg.type === 'audio_stop' && ws._role === 'guide') {
      const room = rooms.get(ws._roomCode);
      if (!room) return;
      room.mimeType = null;
      for (const tw of room.tourists) {
        send(tw, { type: 'audio_stop' });
      }
      return;
    }
  });

  // ── disconnect ───────────────────────────────────────────────────────────────
  ws.on('close', () => {
    const code = ws._roomCode;
    if (!code) return;
    const room = rooms.get(code);
    if (!room) return;

    if (ws._role === 'guide') {
      room.guideWs = null;
      room.mimeType = null;
      // notify tourists that guide disconnected (they can keep waiting)
      for (const tw of room.tourists) {
        send(tw, { type: 'guide_disconnected' });
      }
      scheduleRoomClose(code);
      console.log(`[room ${code}] guide disconnected — will close in ${GUIDE_TIMEOUT_MS / 1000}s`);
    } else {
      room.tourists.delete(ws);
      broadcastTouristCount(room);
      console.log(`[room ${code}] tourist left (${room.tourists.size} remain)`);
    }
  });
});

// ── Start ─────────────────────────────────────────────────────────────────────
server.listen(PORT, '0.0.0.0', () => {
  const proto = useHttps ? 'https' : 'http';
  console.log(`\n🎙  Audio guide server running`);
  console.log(`   Local:   ${proto}://localhost:${PORT}`);
  console.log(`   Network: ${proto}://<your-IP>:${PORT}`);
  console.log(`   MAX_LISTENERS per room: ${MAX_LISTENERS}\n`);
});
