const http = require('http');
const WebSocket = require('ws');

const PORT = process.env.PORT || 8080;
const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('Simple PvP Arena WS Relay OK\n');
});

const wss = new WebSocket.Server({ server });
const clients = new Map(); // ws -> { id, nick, cls, roomCode }
const rooms = new Map();   // code -> { code, host, hostId, cls, rounds, private, pass, players: Set }
const lobbyChat = [];      // últimos mensajes globales del lobby (máx. 50)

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
    rounds: r.rounds,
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

function broadcastGlobal(payload) {
  for (const ws of clients.keys()) send(ws, payload);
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

function roomHostWs(room) {
  for (const pws of room.players) {
    const m = clients.get(pws);
    if (m && m.id === room.hostId) return pws;
  }
  return [...room.players][0];
}

wss.on('connection', (ws) => {
  const id = uid();
  clients.set(ws, { id, nick: 'PLAYER', cls: 0, roomCode: null });
  send(ws, { type: 'welcome', id });
  if (lobbyChat.length) {
    send(ws, { type: 'lobby_chat_history', messages: lobbyChat });
  }
  broadcastLobby();

  ws.on('message', (raw) => {
    let data;
    try { data = JSON.parse(raw.toString()); } catch { return; }
    const meta = clients.get(ws);
    if (!meta) return;

    if (data.type === 'hello') {
      meta.nick = String(data.nick || 'PLAYER').trim().slice(0, 16) || 'PLAYER';
      meta.cls = Number.isInteger(data.cls) ? data.cls : 0;
      if (lobbyChat.length) {
        send(ws, { type: 'lobby_chat_history', messages: lobbyChat });
      }
      broadcastLobby();
      return;
    }

    if (data.type === 'global_chat') {
      const nick = String(data.nick || meta.nick || 'Jugador').trim().slice(0, 18) || 'Jugador';
      const text = String(data.text || '').trim().slice(0, 120);
      if (!text) return;
      const msg = { type: 'global_chat', nick, text, ts: Date.now() };
      lobbyChat.push(msg);
      if (lobbyChat.length > 50) lobbyChat.shift();
      broadcastGlobal(msg);
      return;
    }

    if (data.type === 'create_room') {
      const code = String(data.code || '').trim().slice(0, 24);
      if (!code) return;
      if (meta.roomCode) {
        const old = rooms.get(meta.roomCode);
        if (old) { old.players.delete(ws); if (old.players.size === 0) cleanupRoom(old.code); }
      }
      const rounds = data.rounds === 'inf' ? 'inf' : (Number.isFinite(Number(data.rounds)) ? Number(data.rounds) : 3);
      const room = {
        code,
        host: String(data.nick || meta.nick || 'HOST').trim().slice(0, 16) || 'HOST',
        hostId: meta.id,
        cls: Number.isInteger(data.cls) ? data.cls : 0,
        rounds,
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
      const guestNick = String(data.nick || meta.nick || 'RIVAL').trim().slice(0, 16) || 'RIVAL';
      const guestCls = Number.isInteger(data.cls) ? data.cls : 0;

      for (const pws of room.players) {
        send(pws, {
          type: 'match_start',
          code,
          rounds: room.rounds,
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

server.listen(PORT, () => {
  console.log(`Simple PvP Arena WS Relay escuchando en ws://0.0.0.0:${PORT}`);
});
