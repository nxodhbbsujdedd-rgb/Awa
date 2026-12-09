import crypto from 'node:crypto';
import http from 'node:http';
import path from 'node:path';
import fs from 'node:fs';
import { fileURLToPath } from 'node:url';
import express from 'express';
import { WebSocketServer, WebSocket } from 'ws';
import type { RawData } from 'ws';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const PORT = Number(process.env.PORT || 3000);
const IS_PROD = process.env.NODE_ENV === 'production';

// Security & capacity limits
const MAX_ROOMS = 250;
const ROOM_TTL_MS = 2 * 60 * 60 * 1000; // 2 hours
const SENDER_HEARTBEAT_TIMEOUT_MS = 3800; // Fast offline detection (<= 3.8s)
const WS_MAX_PAYLOAD_BYTES = 512 * 1024; // 512 KB cap per frame/message
const MAX_SIGNAL_TEXT_BYTES = 64 * 1024; // 64 KB cap for JSON signaling (SDP/ICE)
const CREATE_ROOM_WINDOW_MS = 60 * 1000;
const CREATE_ROOM_MAX_PER_IP = 30;

const ROOM_ID_RE = /^[A-Za-z0-9_-]{6,16}$/;
const TOKEN_RE = /^[A-Za-z0-9_-]{16,64}$/;

type SenderStatus = 'waiting' | 'ready' | 'streaming' | 'offline' | 'stopped' | 'closed';

interface StreamMeta {
  width: number;
  height: number;
  source: 'screen' | 'camera-back' | 'camera-front';
  deviceLabel?: string;
  hasAudio?: boolean;
  epoch: number;
}

interface RoomRecord {
  roomId: string;
  hostToken: string;
  joinToken: string;
  createdAt: number;
  lastActivityAt: number;
  expiresAt: number;
  hostSocket: WebSocket | null;
  senderSocket: WebSocket | null;
  senderLastSeen: number;
  senderHadEverConnected: boolean;
  senderStatus: SenderStatus;
  meta: StreamMeta | null;
  transport: 'none' | 'webrtc' | 'relay';
}

const rooms = new Map<string, RoomRecord>();
const rateBuckets = new Map<string, { count: number; resetAt: number }>();

function safeTokenEqual(a: string, b: string): boolean {
  const bufA = Buffer.from(a, 'utf8');
  const bufB = Buffer.from(b, 'utf8');
  if (bufA.length !== bufB.length) return false;
  return crypto.timingSafeEqual(bufA, bufB);
}

function generateRoomId(): string {
  // Readable 8-char URL-safe room ID
  return crypto.randomBytes(6).toString('base64url');
}

function generateToken(): string {
  return crypto.randomBytes(24).toString('base64url');
}

function sendJson(socket: WebSocket | null, payload: unknown): void {
  if (!socket || socket.readyState !== WebSocket.OPEN) return;
  try {
    socket.send(JSON.stringify(payload));
  } catch {
    // Ignore transient write errors on closing sockets
  }
}

function sanitizeMeta(raw: unknown): StreamMeta | null {
  if (!raw || typeof raw !== 'object') return null;
  const obj = raw as Record<string, unknown>;
  const width = typeof obj.width === 'number' && Number.isFinite(obj.width)
    ? Math.max(0, Math.min(4096, Math.round(obj.width)))
    : 0;
  const height = typeof obj.height === 'number' && Number.isFinite(obj.height)
    ? Math.max(0, Math.min(4096, Math.round(obj.height)))
    : 0;
  const allowedSources = new Set(['screen', 'camera-back', 'camera-front']);
  const source = typeof obj.source === 'string' && allowedSources.has(obj.source)
    ? (obj.source as StreamMeta['source'])
    : 'screen';
  const deviceLabel = typeof obj.deviceLabel === 'string'
    ? obj.deviceLabel.slice(0, 64).trim()
    : undefined;
  const hasAudio = Boolean(obj.hasAudio);
  const epoch = typeof obj.epoch === 'number' && Number.isFinite(obj.epoch)
    ? Math.max(0, Math.min(1_000_000, Math.floor(obj.epoch)))
    : 1;
  return { width, height, source, deviceLabel, hasAudio, epoch };
}

function checkRateLimit(ip: string): boolean {
  const now = Date.now();
  const bucket = rateBuckets.get(ip);
  if (!bucket || now > bucket.resetAt) {
    rateBuckets.set(ip, { count: 1, resetAt: now + CREATE_ROOM_WINDOW_MS });
    return true;
  }
  if (bucket.count >= CREATE_ROOM_MAX_PER_IP) {
    return false;
  }
  bucket.count += 1;
  return true;
}

function getClientIp(req: express.Request): string {
  const forwarded = req.headers['x-forwarded-for'];
  if (typeof forwarded === 'string' && forwarded.length > 0) {
    return forwarded.split(',')[0].trim();
  }
  return req.socket.remoteAddress || 'unknown';
}

function evictExpiredRooms(): void {
  const now = Date.now();
  for (const [id, room] of rooms.entries()) {
    if (now > room.expiresAt || now - room.lastActivityAt > ROOM_TTL_MS) {
      sendJson(room.hostSocket, { type: 'sender:status', status: 'closed' });
      sendJson(room.senderSocket, { type: 'host:end-session' });
      try { room.hostSocket?.close(1000, 'Room expired'); } catch { /* noop */ }
      try { room.senderSocket?.close(1000, 'Room expired'); } catch { /* noop */ }
      rooms.delete(id);
    }
  }
  for (const [ip, bucket] of rateBuckets.entries()) {
    if (now > bucket.resetAt) rateBuckets.delete(ip);
  }
}

async function startServer(): Promise<void> {
  const app = express();
  app.set('trust proxy', 1);
  app.use(express.json({ limit: '16kb' }));

  // Safe baseline headers (omit X-Frame-Options so AI Studio iframe preview works)
  app.use((_req, res, next) => {
    res.setHeader('X-Content-Type-Options', 'nosniff');
    res.setHeader('Referrer-Policy', 'no-referrer');
    next();
  });

  // Health check
  app.get('/api/health', (_req, res) => {
    res.json({ ok: true });
  });

  // Create a new authenticated mirroring session room
  app.post('/api/rooms', (req, res) => {
    const ip = getClientIp(req);
    if (!checkRateLimit(ip)) {
      res.status(429).json({ error: 'تم تجاوز حد إنشاء الروابط مؤقتاً، يرجى الانتظار دقيقة.' });
      return;
    }

    evictExpiredRooms();
    if (rooms.size >= MAX_ROOMS) {
      // Evict oldest inactive room without live sender
      let oldestId: string | null = null;
      let oldestTs = Infinity;
      for (const [id, r] of rooms.entries()) {
        if (!r.senderSocket && r.lastActivityAt < oldestTs) {
          oldestTs = r.lastActivityAt;
          oldestId = id;
        }
      }
      if (oldestId) {
        rooms.delete(oldestId);
      } else {
        res.status(503).json({ error: 'الخادم مزدحم حالياً، يرجى المحاولة بعد قليل.' });
        return;
      }
    }

    let roomId = generateRoomId();
    while (rooms.has(roomId)) {
      roomId = generateRoomId();
    }
    const now = Date.now();
    const record: RoomRecord = {
      roomId,
      hostToken: generateToken(),
      joinToken: generateToken(),
      createdAt: now,
      lastActivityAt: now,
      expiresAt: now + ROOM_TTL_MS,
      hostSocket: null,
      senderSocket: null,
      senderLastSeen: 0,
      senderHadEverConnected: false,
      senderStatus: 'waiting',
      meta: null,
      transport: 'none',
    };
    rooms.set(roomId, record);

    res.status(201).json({
      roomId: record.roomId,
      hostToken: record.hostToken,
      joinToken: record.joinToken,
      createdAt: record.createdAt,
      expiresAt: record.expiresAt,
    });
  });

  // Validate room link without leaking hostToken
  app.get('/api/rooms/:roomId/verify', (req, res) => {
    const roomId = String(req.params.roomId || '');
    const token = typeof req.query.t === 'string' ? req.query.t : '';
    if (!ROOM_ID_RE.test(roomId) || !TOKEN_RE.test(token)) {
      res.status(404).json({ valid: false });
      return;
    }
    const room = rooms.get(roomId);
    if (!room || Date.now() > room.expiresAt || !safeTokenEqual(token, room.joinToken)) {
      res.status(404).json({ valid: false });
      return;
    }
    res.json({
      valid: true,
      hostConnected: Boolean(room.hostSocket && room.hostSocket.readyState === WebSocket.OPEN),
      expiresAt: room.expiresAt,
    });
  });

  // Close a room explicitly (requires hostToken in Authorization header)
  app.delete('/api/rooms/:roomId', (req, res) => {
    const roomId = String(req.params.roomId || '');
    const auth = req.headers.authorization || '';
    const token = auth.startsWith('Bearer ') ? auth.slice(7).trim() : '';
    if (!ROOM_ID_RE.test(roomId) || !TOKEN_RE.test(token)) {
      res.status(401).json({ error: 'غير مصرح' });
      return;
    }
    const room = rooms.get(roomId);
    if (!room || !safeTokenEqual(token, room.hostToken)) {
      res.status(404).json({ error: 'الجلسة غير موجودة' });
      return;
    }
    sendJson(room.senderSocket, { type: 'host:end-session' });
    try { room.senderSocket?.close(1000, 'Session closed by host'); } catch { /* noop */ }
    try { room.hostSocket?.close(1000, 'Session closed by host'); } catch { /* noop */ }
    rooms.delete(roomId);
    res.json({ ok: true });
  });

  const server = http.createServer(app);

  // WebSocket server mounted on /ws (same port 3000)
  const wss = new WebSocketServer({
    server,
    path: '/ws',
    maxPayload: WS_MAX_PAYLOAD_BYTES,
  });

  wss.on('connection', (ws, req) => {
    let reqUrl: URL;
    try {
      reqUrl = new URL(req.url || '/ws', 'http://localhost');
    } catch {
      ws.close(4001, 'Invalid URL');
      return;
    }
    const roomId = reqUrl.searchParams.get('room') || '';
    const role = reqUrl.searchParams.get('role') || '';
    const token = reqUrl.searchParams.get('token') || '';

    if (
      !ROOM_ID_RE.test(roomId) ||
      !TOKEN_RE.test(token) ||
      (role !== 'host' && role !== 'sender')
    ) {
      sendJson(ws, { type: 'error', code: 'INVALID_PARAMS', message: 'رابط الجلسة غير صالح.' });
      ws.close(4001, 'Invalid parameters');
      return;
    }

    const room = rooms.get(roomId);
    if (!room || Date.now() > room.expiresAt) {
      sendJson(ws, {
        type: 'error',
        code: 'ROOM_NOT_FOUND',
        message: 'انتهت صلاحية هذا الرابط أو لم تعد الجلسة نشطة. اطلب رابطاً جديداً من الكمبيوتر.',
      });
      ws.close(4004, 'Room not found');
      return;
    }

    const expectedToken = role === 'host' ? room.hostToken : room.joinToken;
    if (!safeTokenEqual(token, expectedToken)) {
      sendJson(ws, { type: 'error', code: 'UNAUTHORIZED', message: 'رمز التحقق غير صحيح.' });
      ws.close(4003, 'Unauthorized');
      return;
    }

    room.lastActivityAt = Date.now();

    if (role === 'host') {
      // Replace any stale host socket seamlessly
      if (room.hostSocket && room.hostSocket !== ws) {
        try { room.hostSocket.close(1000, 'Replaced by new host connection'); } catch { /* noop */ }
      }
      room.hostSocket = ws;

      // Initial state sync to host
      sendJson(ws, {
        type: 'room:state',
        senderStatus: room.senderStatus,
        hostConnected: true,
        meta: room.meta,
        transport: room.transport,
      });

      // Notify connected sender that host is online
      if (room.senderSocket && room.senderSocket.readyState === WebSocket.OPEN) {
        sendJson(room.senderSocket, { type: 'host:status', connected: true });
      }
    } else {
      // Sender (mobile phone) connected or reconnected after internet drop
      if (room.senderSocket && room.senderSocket !== ws) {
        const oldSocket = room.senderSocket;
        room.senderSocket = ws;
        try { oldSocket.close(4009, 'Reconnected'); } catch { /* noop */ }
      } else {
        room.senderSocket = ws;
      }

      room.senderLastSeen = Date.now();
      room.senderHadEverConnected = true;

      // If sender was waiting or offline, wait briefly for its status announcement (defaults to ready)
      if (room.senderStatus === 'waiting' || room.senderStatus === 'offline') {
        room.senderStatus = 'ready';
      }

      const hostOnline = Boolean(room.hostSocket && room.hostSocket.readyState === WebSocket.OPEN);
      sendJson(ws, {
        type: 'room:state',
        senderStatus: room.senderStatus,
        hostConnected: hostOnline,
        meta: room.meta,
        transport: room.transport,
      });

      sendJson(room.hostSocket, {
        type: 'sender:status',
        status: room.senderStatus,
        meta: room.meta,
      });
    }

    ws.on('pong', () => {
      if (role === 'sender' && room.senderSocket === ws) {
        room.senderLastSeen = Date.now();
      }
    });

    ws.on('message', (data: RawData, isBinary: boolean) => {
      room.lastActivityAt = Date.now();
      if (role === 'sender' && room.senderSocket === ws) {
        room.senderLastSeen = Date.now();
      }

      // Binary message = live compressed screen frame relay from sender -> host
      if (isBinary) {
        if (role !== 'sender' || room.senderSocket !== ws) return;
        if (!room.hostSocket || room.hostSocket.readyState !== WebSocket.OPEN) return;
        // Drop frame if host buffer is congested to keep real-time low latency
        if (room.hostSocket.bufferedAmount > 1024 * 1024) return;
        if (room.senderStatus !== 'streaming') {
          room.senderStatus = 'streaming';
          room.transport = 'relay';
          sendJson(room.hostSocket, { type: 'sender:status', status: 'streaming', meta: room.meta });
          sendJson(room.hostSocket, { type: 'sender:transport', transport: 'relay' });
        }
        try {
          room.hostSocket.send(data, { binary: true });
        } catch {
          // Ignore transient failure
        }
        return;
      }

      // Text message = JSON signaling
      const text = typeof data === 'string' ? data : data.toString('utf8');
      if (Buffer.byteLength(text, 'utf8') > MAX_SIGNAL_TEXT_BYTES) return;

      let msg: Record<string, unknown>;
      try {
        const parsed = JSON.parse(text);
        if (!parsed || typeof parsed !== 'object') return;
        msg = parsed as Record<string, unknown>;
      } catch {
        return;
      }

      const type = typeof msg.type === 'string' ? msg.type : '';

      if (type === 'ping') {
        const ts = typeof msg.ts === 'number' ? msg.ts : Date.now();
        sendJson(ws, { type: 'pong', ts });
        return;
      }

      if (role === 'sender' && room.senderSocket === ws) {
        switch (type) {
          case 'sender:status': {
            const allowed = new Set<SenderStatus>(['ready', 'streaming', 'offline', 'stopped']);
            if (typeof msg.status !== 'string' || !allowed.has(msg.status as SenderStatus)) return;
            room.senderStatus = msg.status as SenderStatus;
            if (msg.meta !== undefined) {
              room.meta = sanitizeMeta(msg.meta);
            }
            if (room.senderStatus === 'stopped' || room.senderStatus === 'offline' || room.senderStatus === 'ready') {
              room.transport = 'none';
            }
            sendJson(room.hostSocket, {
              type: 'sender:status',
              status: room.senderStatus,
              meta: room.meta,
            });
            break;
          }
          case 'sender:meta': {
            const clean = sanitizeMeta(msg.meta);
            if (!clean) return;
            room.meta = clean;
            sendJson(room.hostSocket, { type: 'sender:meta', meta: clean });
            break;
          }
          case 'sender:transport': {
            const allowed = new Set(['none', 'webrtc', 'relay']);
            if (typeof msg.transport !== 'string' || !allowed.has(msg.transport)) return;
            room.transport = msg.transport as 'none' | 'webrtc' | 'relay';
            sendJson(room.hostSocket, { type: 'sender:transport', transport: room.transport });
            break;
          }
          case 'webrtc:offer': {
            if (!msg.sdp || typeof msg.sdp !== 'object') return;
            const rawSdp = msg.sdp as Record<string, unknown>;
            if (rawSdp.type !== 'offer' || typeof rawSdp.sdp !== 'string') return;
            const epoch = typeof msg.epoch === 'number' ? Math.floor(msg.epoch) : 1;
            sendJson(room.hostSocket, {
              type: 'webrtc:offer',
              sdp: { type: 'offer', sdp: rawSdp.sdp },
              epoch,
            });
            break;
          }
          case 'webrtc:ice': {
            if (!msg.candidate || typeof msg.candidate !== 'object') return;
            const rawIce = msg.candidate as Record<string, unknown>;
            if (typeof rawIce.candidate !== 'string') return;
            const epoch = typeof msg.epoch === 'number' ? Math.floor(msg.epoch) : 1;
            sendJson(room.hostSocket, {
              type: 'webrtc:ice',
              candidate: {
                candidate: rawIce.candidate,
                sdpMid: typeof rawIce.sdpMid === 'string' || rawIce.sdpMid === null ? rawIce.sdpMid : undefined,
                sdpMLineIndex: typeof rawIce.sdpMLineIndex === 'number' || rawIce.sdpMLineIndex === null ? rawIce.sdpMLineIndex : undefined,
                usernameFragment: typeof rawIce.usernameFragment === 'string' || rawIce.usernameFragment === null ? rawIce.usernameFragment : undefined,
              },
              epoch,
            });
            break;
          }
          default:
            break;
        }
      } else if (role === 'host' && room.hostSocket === ws) {
        switch (type) {
          case 'webrtc:answer': {
            if (!msg.sdp || typeof msg.sdp !== 'object') return;
            const rawSdp = msg.sdp as Record<string, unknown>;
            if (rawSdp.type !== 'answer' || typeof rawSdp.sdp !== 'string') return;
            const epoch = typeof msg.epoch === 'number' ? Math.floor(msg.epoch) : 1;
            sendJson(room.senderSocket, {
              type: 'webrtc:answer',
              sdp: { type: 'answer', sdp: rawSdp.sdp },
              epoch,
            });
            break;
          }
          case 'webrtc:ice': {
            if (!msg.candidate || typeof msg.candidate !== 'object') return;
            const rawIce = msg.candidate as Record<string, unknown>;
            if (typeof rawIce.candidate !== 'string') return;
            const epoch = typeof msg.epoch === 'number' ? Math.floor(msg.epoch) : 1;
            sendJson(room.senderSocket, {
              type: 'webrtc:ice',
              candidate: {
                candidate: rawIce.candidate,
                sdpMid: typeof rawIce.sdpMid === 'string' || rawIce.sdpMid === null ? rawIce.sdpMid : undefined,
                sdpMLineIndex: typeof rawIce.sdpMLineIndex === 'number' || rawIce.sdpMLineIndex === null ? rawIce.sdpMLineIndex : undefined,
                usernameFragment: typeof rawIce.usernameFragment === 'string' || rawIce.usernameFragment === null ? rawIce.usernameFragment : undefined,
              },
              epoch,
            });
            break;
          }
          case 'host:request-offer': {
            const epoch = typeof msg.epoch === 'number' ? Math.floor(msg.epoch) : 1;
            sendJson(room.senderSocket, { type: 'host:request-offer', epoch });
            break;
          }
          case 'host:prefer-transport': {
            const mode = msg.mode === 'relay' ? 'relay' : 'auto';
            sendJson(room.senderSocket, { type: 'host:prefer-transport', mode });
            break;
          }
          case 'host:set-quality': {
            const allowedQ = new Set(['auto', 'high', 'saver']);
            const quality = typeof msg.quality === 'string' && allowedQ.has(msg.quality) ? msg.quality : 'auto';
            sendJson(room.senderSocket, { type: 'host:set-quality', quality });
            break;
          }
          case 'host:end-session': {
            sendJson(room.senderSocket, { type: 'host:end-session' });
            room.senderStatus = 'stopped';
            room.transport = 'none';
            break;
          }
          default:
            break;
        }
      }
    });

    ws.on('close', () => {
      if (role === 'host' && room.hostSocket === ws) {
        room.hostSocket = null;
        sendJson(room.senderSocket, { type: 'host:status', connected: false });
      } else if (role === 'sender' && room.senderSocket === ws) {
        room.senderSocket = null;
        room.transport = 'none';
        if (room.senderStatus !== 'stopped' && room.senderStatus !== 'closed') {
          room.senderStatus = room.senderHadEverConnected ? 'offline' : 'waiting';
          sendJson(room.hostSocket, {
            type: 'sender:status',
            status: room.senderStatus,
            meta: room.meta,
          });
        }
      }
    });

    ws.on('error', () => {
      // Handled gracefully on subsequent close event
    });
  });

  // Fast watchdog loop: detects silent mobile internet drops (airplane mode / Wi-Fi off)
  // within <= 3.8s and immediately signals host to hide the screen.
  const watchdog = setInterval(() => {
    const now = Date.now();
    for (const room of rooms.values()) {
      const sender = room.senderSocket;
      if (sender && sender.readyState === WebSocket.OPEN) {
        if (now - room.senderLastSeen > SENDER_HEARTBEAT_TIMEOUT_MS) {
          room.senderSocket = null;
          room.transport = 'none';
          if (room.senderStatus !== 'stopped' && room.senderStatus !== 'closed') {
            room.senderStatus = 'offline';
            sendJson(room.hostSocket, {
              type: 'sender:status',
              status: 'offline',
              meta: room.meta,
            });
          }
          try {
            sender.terminate();
          } catch {
            // noop
          }
        } else {
          try {
            sender.ping();
          } catch {
            // noop
          }
        }
      }
    }
  }, 1500);

  const cleanupTimer = setInterval(evictExpiredRooms, 5 * 60 * 1000);

  server.on('close', () => {
    clearInterval(watchdog);
    clearInterval(cleanupTimer);
  });

  // Frontend middleware / static serving
  if (!IS_PROD) {
    const { createServer: createViteServer } = await import('vite');
    const vite = await createViteServer({
      server: { middlewareMode: true },
      appType: 'spa',
    });
    app.use(vite.middlewares);
  } else {
    const distPath = path.resolve(__dirname, 'dist');
    app.use(express.static(distPath, { index: false }));
    app.get('*', (_req, res) => {
      const indexHtml = path.join(distPath, 'index.html');
      if (fs.existsSync(indexHtml)) {
        res.sendFile(indexHtml);
      } else {
        res.status(404).send('Build not found. Run npm run build first.');
      }
    });
  }

  server.listen(PORT, '0.0.0.0', () => {
    console.log(`ShashaLink server listening on http://0.0.0.0:${PORT}`);
  });
}

startServer().catch((err) => {
  console.error('Failed to start server:', err);
  process.exit(1);
});
