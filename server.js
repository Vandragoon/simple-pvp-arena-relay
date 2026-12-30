const http = require('http');
const WebSocket = require('ws');

const PORT = process.env.PORT || 8080;
const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('Simple PvP Arena WS Relay OK\n');
});

const wss = new WebSocket.Server({ server });
const clients = new Map(); // ws -> { id, nick, cls, roomCode }
const rooms = new Map();   // code -> { code, host, hostId, cls, private, pass, players: Set }

const uid = () => 'p_' + Math.random().toString(36).slice(2, 9);

function send(ws, payload) {
  if (ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(payload));
  }
}

function publicRooms() {
  return [...rooms.values()].map(r => ({
    code: r.code,
    host: r.host,
    cls: r.cls,
    private: !!r.private,
    count: r.players.size
  }));
}

function broadcastLobby() {
  const msg = {
    type: 'lobby_state',
    online: clients.size,
    rooms: publicRooms()
  };
  for (const ws of clients.keys()) send(ws, msg);
}

function cleanupRoom(code) {
  const r = rooms.get(code);
  if (!r) return;
  for (const pws of r.players) {
    const meta = clients.get(pws);
    if (meta && meta.roomCode === code) meta.roomCode = null;
  }
  rooms.delete(code);
}

wss.on('connection', (ws) => {
  const id = uid();
  clients.set(ws, { id, nick: 'PLAYER', cls: 0, roomCode: null });
  send(ws, { type: 'welcome', id });
  broadcastLobby();

  ws.on('message', (raw) => {
    let data;
    try { data = JSON.parse(raw.toString()); } catch { return; }
    const meta = clients.get(ws);
    if (!meta) return;

    if (data.type === 'hello') {
      meta.nick = String(data.nick || 'PLAYER').slice(0, 16);
      meta.cls = Number.isInteger(data.cls) ? data.cls : 0;
      broadcastLobby();
      return;
    }

    if (data.type === 'create_room') {
      const code = String(data.code || '').trim().slice(0, 24);
      if (!code) return;
      if (meta.roomCode) {
        const old = rooms.get(meta.roomCode);
        if (old) { old.players.delete(ws); if (old.players.size === 0) cleanupRoom(old.code); }
      }
      const room = {
        code,
        host: String(data.nick || meta.nick || 'HOST').slice(0, 16),
        hostId: meta.id,
        cls: Number.isInteger(data.cls) ? data.cls : 0,
        private: !!data.private,
        pass: String(data.pass || ''),
        players: new Set([ws])
      };
      rooms.set(code, room);
      meta.roomCode = code;
      send(ws, { type: 'room_created', code });
      broadcastLobby();
      return;
    }

    if (data.type === 'join_room') {
      const code = String(data.code || '').trim();
      const room = rooms.get(code);
      if (!room) {
        send(ws, { type: 'error', message: 'La sala no existe.' });
        return;
      }
      if (room.private && String(data.pass || '') !== room.pass) {
        send(ws, { type: 'error', message: 'Contraseña incorrecta.' });
        return;
      }
      if (room.players.size >= 2) {
        send(ws, { type: 'error', message: 'La sala está llena (2/2).' });
        return;
      }
      room.players.add(ws);
      meta.roomCode = code;
      const guestNick = String(data.nick || meta.nick || 'RIVAL').slice(0, 16);
      const guestCls = Number.isInteger(data.cls) ? data.cls : 0;

      for (const pws of room.players) {
        send(pws, {
          type: 'match_start',
          code,
          hostNick: room.host,
          hostCls: room.cls,
          guestNick,
          guestCls,
          role: pws === roomHostWs(room) ? 'host' : 'guest'
        });
      }
      broadcastLobby();
      return;
    }

    if (data.type === 'relay' && meta.roomCode) {
      const room = rooms.get(meta.roomCode);
      if (!room) return;
      for (const pws of room.players) {
        if (pws !== ws) {
          send(pws, { type: 'relay', from: meta.id, payload: data.payload });
        }
      }
    }
  });

  ws.on('close', () => {
    const meta = clients.get(ws);
    if (meta && meta.roomCode) {
      const room = rooms.get(meta.roomCode);
      if (room) {
        room.players.delete(ws);
        for (const pws of room.players) {
          send(pws, { type: 'peer_left' });
        }
        if (room.players.size === 0) cleanupRoom(room.code);
      }
    }
    clients.delete(ws);
    broadcastLobby();
  });
});

function roomHostWs(room) {
  for (const pws of room.players) {
    const m = clients.get(pws);
    if (m && m.id === room.hostId) return pws;
  }
  return [...room.players][0];
}

server.listen(PORT, () => {
  console.log(`Simple PvP Arena WS Relay escuchando en ws://0.0.0.0:${PORT}`);
});
