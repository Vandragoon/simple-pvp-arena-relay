import { WebSocketServer } from 'ws';

const PORT = Number(process.env.PORT || 8080);
const wss = new WebSocketServer({ port: PORT });

const clients = new Map(); // ws -> { id, nick, cls, roomCode, role }
const rooms = new Map();   // code -> { code, hostWs, guestWs, hostNick, hostCls, private, pass, rounds, count }
const chatHistory = [];    // últimos 80 mensajes del lobby

const MAX_CHAT = 80;
const makeId = () => 'c_' + Math.random().toString(36).slice(2, 9);

function safeSend(ws, obj) {
  if (!ws || ws.readyState !== 1) return;
  try {
    ws.send(JSON.stringify(obj));
  } catch (_) {}
}

function publicRoomsList() {
  return [...rooms.values()]
    .filter((r) => r.hostWs && r.hostWs.readyState === 1)
    .map((r) => ({
      code: r.code,
      host: r.hostNick,
      cls: r.hostCls,
      rounds: r.rounds,
      private: !!r.private,
      count: r.count,
    }));
}

function broadcastLobbyState() {
  const payload = {
    type: 'lobby_state',
    online: wss.clients.size,
    rooms: publicRoomsList(),
  };
  for (const client of wss.clients) {
    safeSend(client, payload);
  }
}

function cleanupRoomForClient(ws) {
  const meta = clients.get(ws);
  if (!meta?.roomCode) return;

  const room = rooms.get(meta.roomCode);
  if (!room) {
    meta.roomCode = null;
    meta.role = null;
    return;
  }

  const peer = room.hostWs === ws ? room.guestWs : room.hostWs;
  if (peer && peer.readyState === 1) {
    const peerMeta = clients.get(peer);
    if (peerMeta) {
      peerMeta.roomCode = null;
      peerMeta.role = null;
    }
    safeSend(peer, { type: 'error', message: 'El rival se desconectó de la sala.' });
  }

  rooms.delete(meta.roomCode);
  meta.roomCode = null;
  meta.role = null;
  broadcastLobbyState();
}

wss.on('connection', (ws) => {
  clients.set(ws, { id: makeId(), nick: 'PLAYER 1', cls: 0, roomCode: null, role: null });

  safeSend(ws, { type: 'lobby_chat_history', messages: chatHistory });
  broadcastLobbyState();

  ws.on('message', (raw) => {
    let msg;
    try {
      msg = JSON.parse(String(raw));
    } catch {
      return;
    }
    if (!msg || typeof msg.type !== 'string') return;

    const meta = clients.get(ws);
    if (!meta) return;

    if (msg.type === 'ping') {
      safeSend(ws, { type: 'pong', t: msg.t });
      return;
    }

    if (msg.type === 'hello') {
      meta.nick = String(msg.nick || meta.nick || 'PLAYER 1').trim().slice(0, 16) || 'PLAYER 1';
      meta.cls = Number.isFinite(Number(msg.cls)) ? Number(msg.cls) : 0;
      broadcastLobbyState();
      return;
    }

    if (msg.type === 'global_chat') {
      const text = String(msg.text || '').trim().slice(0, 120);
      if (!text) return;
      const entry = {
        nick: String(msg.nick || meta.nick || 'Jugador').trim().slice(0, 18) || 'Jugador',
        text,
        ts: Date.now(),
      };
      chatHistory.push(entry);
      if (chatHistory.length > MAX_CHAT) chatHistory.shift();

      const packet = { type: 'global_chat', ...entry };
      for (const client of wss.clients) {
        safeSend(client, packet);
      }
      return;
    }

    if (msg.type === 'create_room') {
      cleanupRoomForClient(ws);
      const code = String(msg.code || '').trim().slice(0, 24) || ('ARENA-' + Math.random().toString(36).slice(2, 6).toUpperCase());
      if (rooms.has(code)) {
        safeSend(ws, { type: 'error', message: `La sala "${code}" ya existe.` });
        return;
      }

      const room = {
        code,
        hostWs: ws,
        guestWs: null,
        hostNick: String(msg.nick || meta.nick || 'HOST').trim().slice(0, 16),
        hostCls: Number.isFinite(Number(msg.cls)) ? Number(msg.cls) : meta.cls,
        private: !!msg.private || !!msg.pass,
        pass: String(msg.pass || ''),
        rounds: msg.rounds === 'Infinity' || msg.rounds === 'inf' ? 'Infinity' : (Number(msg.rounds) || 3),
        count: 1,
      };
      rooms.set(code, room);
      meta.roomCode = code;
      meta.role = 'host';

      safeSend(ws, { type: 'room_created', code });
      broadcastLobbyState();
      return;
    }

    if (msg.type === 'join_room') {
      const code = String(msg.code || '').trim();
      const room = rooms.get(code);
      if (!room || !room.hostWs || room.hostWs.readyState !== 1) {
        safeSend(ws, { type: 'error', message: 'La sala no existe o cerró.' });
        broadcastLobbyState();
        return;
      }
      if (room.guestWs && room.guestWs.readyState === 1) {
        safeSend(ws, { type: 'error', message: 'La sala ya está llena.' });
        return;
      }
      if (room.private && String(msg.pass || '') !== room.pass) {
        safeSend(ws, { type: 'error', message: 'Contraseña de sala incorrecta.' });
        return;
      }

      cleanupRoomForClient(ws);
      const guestNick = String(msg.nick || meta.nick || 'GUEST').trim().slice(0, 16);
      const guestCls = Number.isFinite(Number(msg.cls)) ? Number(msg.cls) : meta.cls;

      room.guestWs = ws;
      room.count = 2;
      meta.roomCode = code;
      meta.role = 'guest';

      const baseStart = {
        type: 'match_start',
        code,
        rounds: room.rounds,
        hostNick: room.hostNick,
        hostCls: room.hostCls,
        guestNick,
        guestCls,
      };
      safeSend(room.hostWs, { ...baseStart, role: 'host' });
      safeSend(room.guestWs, { ...baseStart, role: 'guest' });
      broadcastLobbyState();
      return;
    }

    if (msg.type === 'relay') {
      const room = meta.roomCode ? rooms.get(meta.roomCode) : null;
      if (!room) return;
      const target = room.hostWs === ws ? room.guestWs : room.hostWs;
      safeSend(target, { type: 'relay', payload: msg.payload });
    }
  });

  ws.on('close', () => {
    cleanupRoomForClient(ws);
    clients.delete(ws);
    broadcastLobbyState();
  });
});

console.log(`WS relay listening on ws://localhost:${PORT}`);
