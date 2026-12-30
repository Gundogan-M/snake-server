/**
 * Snake Revival — Optimized Authoritative WebSocket Room Server
 * Upgrades:
 *  - Fixed 3s server-side start countdown (no movement / no DIR / no collisions during 3-2-1)
 *  - Offset spawn rows (y=10 vs y=17) so players never collide head-on at start
 *  - Mutual Rematch system (REMATCH_REQUEST / REMATCH_ACCEPT / REMATCH_DECLINE / REMATCH_WAITING)
 *    with 45s finished-room TTL & automatic cleanup
 *  - Lag reduction: perMessageDeflate disabled, TCP_NODELAY enabled, single JSON.stringify per tick,
 *    2-step input queue per player (prevents dropped fast turns), ws ping/pong dead-socket cleanup
 *  - Relays player `profile` (RP, rank tier, mythic, CIP/VIP tag, avatarId) on MATCH_START & CHAT
 *  - Supports CHAT, ROOM_CHAT, and client PING/PONG without UNKNOWN_TYPE errors
 */

const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = Number(process.env.PORT) || 8080;
const GRID = 28;
const TARGET_APPLES = 15;
const TICK_MS = 130;
const START_COUNTDOWN_MS = 3000;
const REMATCH_TTL_MS = 45000;
const HEARTBEAT_MS = 25000;

// === CHAT SAFETY: Profanity Filter, Rate Limit & Reports ===
const CHAT_MIN_INTERVAL_MS = 1200;
const CHAT_BURST_MAX = 6;
const CHAT_BURST_WINDOW_MS = 10000;
const userReports = [];
const BAD_WORDS_RE = /\b(amk|aq|sik|siktir|orospu|oç|piç|yarak|yarrak|göt|ibne|puşt|pezevenk|fuck|fucking|shit|bitch|asshole|nigger|faggot|slut|whore)\b/gi;

function filterChatText(raw) {
  return String(raw || '').trim().slice(0, 140).replace(BAD_WORDS_RE, '***');
}

function checkChatRateLimit(ws) {
  const now = Date.now();
  if (!ws.chatTimestamps) ws.chatTimestamps = [];
  if (ws.lastChatAt && now - ws.lastChatAt < CHAT_MIN_INTERVAL_MS) return false;
  ws.chatTimestamps = ws.chatTimestamps.filter((ts) => now - ts < CHAT_BURST_WINDOW_MS);
  if (ws.chatTimestamps.length >= CHAT_BURST_MAX) return false;
  ws.lastChatAt = now;
  ws.chatTimestamps.push(now);
  return true;
}

const rooms = new Map();
const lobbies = new Map();
const LOBBY_MAX_PLAYERS = 10;
const LOBBY_IDLE_MS = 30 * 60 * 1000; // 30 dk hareketsizlikte otomatik kapat
const LOBBY_SWEEP_MS = 60 * 1000;
const matchQueue = [];
let clientSeq = 0;

const DIRS = {
  U: { x: 0, y: -1 },
  D: { x: 0, y: 1 },
  L: { x: -1, y: 0 },
  R: { x: 1, y: 0 }
};

function generateRoomCode() {
  for (let i = 0; i < 100; i++) {
    const code = `SNK-${Math.floor(1000 + Math.random() * 9000)}`;
    if (!rooms.has(code) && !lobbies.has(code)) return code;
  }
  return `SNK-${Date.now().toString().slice(-4)}`;
}

function isOpposite(a, b) {
  return a.x === -b.x && a.y === -b.y;
}

function sendRaw(ws, rawString) {
  if (!ws || ws.readyState !== ws.OPEN) return;
  try {
    ws.send(rawString);
  } catch (_) {
    // Ignore transient write errors
  }
}

function sendJson(ws, payload) {
  if (!ws || ws.readyState !== ws.OPEN) return;
  try {
    ws.send(JSON.stringify(payload));
  } catch (_) {
    // Ignore transient write errors
  }
}

function sanitizeProfile(profile, fallbackName) {
  if (!profile || typeof profile !== 'object') return null;
  return {
    name: String(profile.name || fallbackName || 'Player').slice(0, 24),
    rp: Math.max(0, Number(profile.rp) || 0),
    mythic: !!profile.mythic,
    level: Math.max(1, Number(profile.level) || 1),
    stars: Math.max(0, Number(profile.stars) || 0),
    achs: Math.max(0, Number(profile.achs) || 0),
    best: Math.max(0, Number(profile.best) || 0),
    avatarId: String(profile.avatarId || '').slice(0, 32),
    memberTag: (profile.memberTag === 'VIP' || profile.memberTag === 'CIP') ? profile.memberTag : ''
  };
}

function makePlayer(ws, slot) {
  const isP0 = slot === 0;
  return {
    slot,
    id: ws.clientId,
    name: ws.playerName || `Player ${slot + 1}`,
    profile: ws.playerProfile || null,
    ws,
    // Offset rows so snakes do NOT spawn directly head-on
    snake: isP0
      ? [{ x: 6, y: 10 }, { x: 5, y: 10 }, { x: 4, y: 10 }]
      : [{ x: 21, y: 17 }, { x: 22, y: 17 }, { x: 23, y: 17 }],
    dir: isP0 ? { x: 1, y: 0 } : { x: -1, y: 0 },
    dirQueue: [],
    score: 0,
    apples: 0,
    alive: true,
    boostUntil: 0,
    shield: false,
    nextStepAt: 0
  };
}

function spawnApple(room) {
  const occupied = new Set();
  for (const p of room.players) {
    if (!p) continue;
    for (const s of p.snake) occupied.add(`${s.x},${s.y}`);
  }
  for (const o of room.obstacles) occupied.add(`${o.x},${o.y}`);

  for (let i = 0; i < 200; i++) {
    const x = Math.floor(Math.random() * GRID);
    const y = Math.floor(Math.random() * GRID);
    if (!occupied.has(`${x},${y}`)) {
      room.apple = { x, y };
      return;
    }
  }
  room.apple = { x: 14, y: 13 };
}

function serializeLobby(lobby, includePassword = false) {
  const members = [];
  for (const m of lobby.members.values()) {
    members.push({
      id: m.id,
      name: m.name,
      profile: m.profile || null,
      status: m.status || 'idle',
      isHost: m.id === lobby.hostId
    });
  }
  return {
    code: lobby.code,
    name: lobby.name || '',
    hasPassword: !!lobby.password,
    password: includePassword ? lobby.password : '',
    hostId: lobby.hostId,
    maxPlayers: LOBBY_MAX_PLAYERS,
    memberCount: members.length,
    passWalls: !!lobby.passWalls,
    lastActiveAt: lobby.lastActiveAt,
    members,
    chat: lobby.chat.slice(-30)
  };
}

function broadcastLobbyState(lobby) {
  if (!lobby) return;
  for (const m of lobby.members.values()) {
    sendJson(m.ws, {
      type: 'LOBBY_STATE',
      youId: m.id,
      lobby: serializeLobby(lobby, !!lobby.password)
    });
  }
}

function setLobbyMemberStatus(ws, status) {
  if (!ws || !ws.lobbyCode) return;
  const lobby = lobbies.get(ws.lobbyCode);
  if (!lobby) {
    ws.lobbyCode = null;
    return;
  }
  const m = lobby.members.get(ws.clientId);
  if (!m) return;
  m.status = status === 'playing' ? 'playing' : 'idle';
  lobby.lastActiveAt = Date.now();
  broadcastLobbyState(lobby);
}

function closeLobby(code, reason = 'HOST_CLOSED') {
  const lobby = lobbies.get(code);
  if (!lobby) return;
  for (const m of lobby.members.values()) {
    if (m.ws && m.ws.lobbyCode === code) m.ws.lobbyCode = null;
    sendJson(m.ws, { type: 'LOBBY_CLOSED', roomCode: code, reason });
  }
  lobbies.delete(code);
}

function leaveLobby(ws) {
  if (!ws || !ws.lobbyCode) return;
  const code = ws.lobbyCode;
  const lobby = lobbies.get(code);
  ws.lobbyCode = null;
  if (!lobby) return;
  lobby.members.delete(ws.clientId);
  // Drop pending duel invites involving this player
  for (const [invId, inv] of lobby.pendingDuels.entries()) {
    if (inv.fromId === ws.clientId || inv.toId === ws.clientId) {
      lobby.pendingDuels.delete(invId);
    }
  }
  if (lobby.members.size === 0) {
    lobbies.delete(code);
    return;
  }
  if (lobby.hostId === ws.clientId) {
    const nextHost = lobby.members.values().next().value;
    if (nextHost) lobby.hostId = nextHost.id;
  }
  lobby.lastActiveAt = Date.now();
  broadcastLobbyState(lobby);
}

// Periodically close idle lobbies
const lobbySweepTimer = setInterval(() => {
  const now = Date.now();
  for (const [code, lobby] of lobbies.entries()) {
    if (now - lobby.lastActiveAt >= LOBBY_IDLE_MS) {
      closeLobby(code, 'INACTIVE');
    }
  }
}, LOBBY_SWEEP_MS);
lobbySweepTimer.unref?.();

function createRoom(hostSocket, passWalls = false, password = '', roomName = '') {
  const code = generateRoomCode();
  const cleanPassword = String(password || '').trim().slice(0, 16);
  const cleanName = String(roomName || '').trim().slice(0, 28);
  const room = {
    code,
    name: cleanName,
    status: 'waiting', // waiting | playing | finished
    tick: 0,
    startAt: 0,
    passWalls: !!passWalls,
    password: cleanPassword,
    obstacles: [],
    apple: { x: 14, y: 13 },
    interval: null,
    rematchVotes: new Set(),
    rematchTimer: null,
    players: [makePlayer(hostSocket, 0), null]
  };
  hostSocket.roomCode = code;
  hostSocket.slot = 0;
  rooms.set(code, room);
  return room;
}

function serializeState(room) {
  return {
    tick: room.tick,
    apple: room.apple,
    passWalls: !!room.passWalls,
    obstacles: room.obstacles,
    players: room.players.map((p) => (p ? {
      slot: p.slot,
      name: p.name,
      snake: p.snake,
      score: p.score,
      apples: p.apples,
      alive: p.alive
    } : null))
  };
}

function resetPlayersForMatch(room) {
  room.players = room.players.map((p, idx) => (p ? makePlayer(p.ws, idx) : null));
}

function startMatch(room, isRematch = false) {
  if (room.rematchTimer) {
    clearTimeout(room.rematchTimer);
    room.rematchTimer = null;
  }
  room.rematchVotes.clear();
  if (isRematch) resetPlayersForMatch(room);

  room.status = 'playing';
  room.tick = 0;
  // Server-authoritative 3s countdown before any snake moves or collides
  room.startAt = Date.now() + START_COUNTDOWN_MS;
  spawnApple(room);

  const initialState = serializeState(room);
  room.players.forEach((p) => { if (p && p.ws) setLobbyMemberStatus(p.ws, 'playing'); });

  room.players.forEach((p, idx) => {
    if (!p) return;
    const opp = room.players[1 - idx];
    sendJson(p.ws, {
      type: 'MATCH_START',
      roomCode: room.code,
      slot: idx,
      grid: GRID,
      targetApples: TARGET_APPLES,
      passWalls: !!room.passWalls,
      countdownSec: Math.round(START_COUNTDOWN_MS / 1000),
      opponentName: opp?.name || 'Opponent',
      opponentProfile: opp?.profile || null,
      state: initialState
    });
  });

  clearInterval(room.interval);
  room.interval = setInterval(() => stepRoom(room), TICK_MS);
}

function finishMatch(room, winnerSlot, reason, allowRematch = true) {
  if (room.status === 'finished') return;
  room.status = 'finished';
  clearInterval(room.interval);
  room.interval = null;
  room.rematchVotes.clear();

  const winnerName = (winnerSlot === 0 || winnerSlot === 1) ? (room.players[winnerSlot]?.name || '') : '';
  const finalState = serializeState(room);
  room.players.forEach((p) => { if (p && p.ws) setLobbyMemberStatus(p.ws, 'idle'); });

  room.players.forEach((p) => {
    if (!p) return;
    sendJson(p.ws, {
      type: 'MATCH_END',
      roomCode: room.code,
      winnerSlot,
      winnerName,
      youWon: p.slot === winnerSlot,
      reason,
      state: finalState
    });
  });

  const bothConnected = room.players[0]?.ws?.readyState === 1 && room.players[1]?.ws?.readyState === 1;
  if (allowRematch && bothConnected) {
    if (room.rematchTimer) clearTimeout(room.rematchTimer);
    room.rematchTimer = setTimeout(() => {
      if (rooms.get(room.code)?.status === 'finished') {
        cleanupRoom(room.code);
      }
    }, REMATCH_TTL_MS);
  } else {
    cleanupRoom(room.code);
  }
}

function cleanupRoom(code) {
  const room = rooms.get(code);
  if (!room) return;
  clearInterval(room.interval);
  if (room.rematchTimer) clearTimeout(room.rematchTimer);
  room.players.forEach((p) => {
    if (p && p.ws && p.ws.roomCode === code) {
      p.ws.roomCode = null;
      p.ws.slot = null;
      setLobbyMemberStatus(p.ws, 'idle');
    }
  });
  rooms.delete(code);
}

function stepRoom(room) {
  if (room.status !== 'playing') return;
  // Hold snakes frozen during the authoritative 3s start countdown
  if (Date.now() < room.startAt) return;

  const p0 = room.players[0];
  const p1 = room.players[1];
  if (!p0 || !p1) {
    finishMatch(room, p0 ? 0 : 1, 'OPPONENT_DISCONNECTED', false);
    return;
  }

  room.tick += 1;

  const nextHeads = [p0, p1].map((p) => {
    if (p.dirQueue.length > 0) {
      const next = p.dirQueue.shift();
      if (!isOpposite(next, p.dir)) p.dir = next;
    }
    let nx = p.snake[0].x + p.dir.x;
    let ny = p.snake[0].y + p.dir.y;
    if (room.passWalls) {
      nx = (nx + GRID) % GRID;
      ny = (ny + GRID) % GRID;
    }
    return { x: nx, y: ny };
  });

  if (nextHeads[0].x === nextHeads[1].x && nextHeads[0].y === nextHeads[1].y) {
    let winner = -1;
    if (p0.score !== p1.score) winner = p0.score > p1.score ? 0 : 1;
    else if (p0.apples !== p1.apples) winner = p0.apples > p1.apples ? 0 : 1;
    finishMatch(room, winner, winner === -1 ? 'DRAW_HEAD_ON' : 'HEAD_ON');
    return;
  }

  const dead = [false, false];
  [p0, p1].forEach((p, idx) => {
    const h = nextHeads[idx];
    const other = room.players[1 - idx];
    const outOfBounds = !room.passWalls && (h.x < 0 || h.y < 0 || h.x >= GRID || h.y >= GRID);
    const hitSelf = p.snake.some((seg) => seg.x === h.x && seg.y === h.y);
    const hitOther = other.snake.some((seg) => seg.x === h.x && seg.y === h.y);
    const hitObstacle = room.obstacles.some((o) => o.x === h.x && o.y === h.y);
    if (outOfBounds || hitSelf || hitOther || hitObstacle) {
      dead[idx] = true;
    }
  });

  if (dead[0] && dead[1]) {
    finishMatch(room, -1, 'DOUBLE_CRASH');
    return;
  }
  if (dead[0]) {
    finishMatch(room, 1, 'P0_CRASH');
    return;
  }
  if (dead[1]) {
    finishMatch(room, 0, 'P1_CRASH');
    return;
  }

  let ateApple = false;
  [p0, p1].forEach((p, idx) => {
    const h = nextHeads[idx];
    p.snake.unshift(h);
    if (h.x === room.apple.x && h.y === room.apple.y) {
      p.apples += 1;
      p.score += 10;
      ateApple = true;
    } else {
      p.snake.pop();
    }
  });

  if (p0.apples >= TARGET_APPLES) {
    finishMatch(room, 0, 'TARGET_APPLES');
    return;
  }
  if (p1.apples >= TARGET_APPLES) {
    finishMatch(room, 1, 'TARGET_APPLES');
    return;
  }

  if (ateApple) spawnApple(room);

  // Serialize ONCE per tick and broadcast raw JSON string to both players
  const rawSnap = JSON.stringify({
    type: 'STATE_SNAPSHOT',
    roomCode: room.code,
    state: serializeState(room)
  });
  sendRaw(p0.ws, rawSnap);
  sendRaw(p1.ws, rawSnap);
}

function removeFromQueue(ws) {
  const idx = matchQueue.indexOf(ws);
  if (idx !== -1) matchQueue.splice(idx, 1);
}

// Optional Google Play Billing server-side verification helper (loads only when env vars + googleapis exist)
const PLAY_PACKAGE_NAME = process.env.PACKAGE_NAME || '';
let playPublisherClient = null;
function getPlayPublisher() {
  if (playPublisherClient) return playPublisherClient;
  const rawCreds = process.env.GOOGLE_PLAY_SERVICE_ACCOUNT_JSON;
  if (!rawCreds || !PLAY_PACKAGE_NAME) return null;
  try {
    const { google } = require('googleapis');
    const credentials = JSON.parse(rawCreds);
    const auth = new google.auth.GoogleAuth({
      credentials,
      scopes: ['https://www.googleapis.com/auth/androidpublisher']
    });
    playPublisherClient = google.androidpublisher({ version: 'v3', auth });
    return playPublisherClient;
  } catch (err) {
    console.warn('Google Play Billing client init skipped:', err.message);
    return null;
  }
}

function readJsonBody(req, maxBytes = 8192) {
  return new Promise((resolve, reject) => {
    let body = '';
    req.on('data', (chunk) => {
      body += chunk;
      if (body.length > maxBytes) { reject(new Error('BODY_TOO_LARGE')); req.destroy(); }
    });
    req.on('end', () => {
      try { resolve(JSON.parse(body || '{}')); } catch (_) { reject(new Error('INVALID_JSON')); }
    });
    req.on('error', reject);
  });
}

function setCorsHeaders(res) {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
}

const server = http.createServer(async (req, res) => {
  setCorsHeaders(res);
  if (req.method === 'OPTIONS') {
    res.writeHead(204);
    res.end();
    return;
  }
  if (req.url === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ ok: true, rooms: rooms.size, lobbies: lobbies.size, queued: matchQueue.length, billingReady: !!getPlayPublisher(), reports: userReports.length }));
    return;
  }
  if (req.url === '/verify-purchase' && req.method === 'POST') {
    try {
      const { productId, purchaseToken } = await readJsonBody(req);
      if (!productId || !purchaseToken) {
        res.writeHead(400, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ ok: false, error: 'MISSING_FIELDS' }));
        return;
      }
      const publisher = getPlayPublisher();
      if (!publisher) {
        res.writeHead(503, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ ok: false, error: 'BILLING_NOT_CONFIGURED' }));
        return;
      }
      const check = await publisher.purchases.products.get({
        packageName: PLAY_PACKAGE_NAME,
        productId: String(productId),
        token: String(purchaseToken)
      });
      const data = check.data || {};
      // purchaseState: 0 = Purchased
      if (data.purchaseState !== 0) {
        res.writeHead(402, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ ok: false, error: 'NOT_PURCHASED', purchaseState: data.purchaseState }));
        return;
      }
      let acknowledged = data.acknowledgementState === 1;
      if (!acknowledged) {
        await publisher.purchases.products.acknowledge({
          packageName: PLAY_PACKAGE_NAME,
          productId: String(productId),
          token: String(purchaseToken),
          requestBody: {}
        });
        acknowledged = true;
      }
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ ok: true, productId: String(productId), acknowledged }));
    } catch (err) {
      res.writeHead(500, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ ok: false, error: 'VERIFY_FAILED', detail: err.message }));
    }
    return;
  }
  res.writeHead(404);
  res.end('Not Found');
});

// Disable perMessageDeflate for lower latency on small frequent game ticks
const wss = new WebSocketServer({ server, perMessageDeflate: false });

// Heartbeat to purge dead/stale mobile sockets promptly
const heartbeatTimer = setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) {
      ws.terminate();
      continue;
    }
    ws.isAlive = false;
    try { ws.ping(); } catch (_) {}
  }
}, HEARTBEAT_MS);

wss.on('close', () => clearInterval(heartbeatTimer));

wss.on('connection', (ws) => {
  ws.clientId = `c_${++clientSeq}`;
  ws.roomCode = null;
  ws.lobbyCode = null;
  ws.slot = null;
  ws.playerName = 'Player';
  ws.playerProfile = null;
  ws.isAlive = true;

  // Disable Nagle's algorithm so tiny DIR / STATE_SNAPSHOT packets leave immediately
  try { ws._socket?.setNoDelay?.(true); } catch (_) {}

  ws.on('pong', () => { ws.isAlive = true; });

  ws.on('message', (raw) => {
    ws.isAlive = true;
    let msg;
    try {
      msg = JSON.parse(String(raw));
    } catch (_) {
      sendJson(ws, { type: 'ERROR', code: 'INVALID_JSON' });
      return;
    }

    if (msg.name) ws.playerName = String(msg.name).slice(0, 24);
    if (msg.profile) ws.playerProfile = sanitizeProfile(msg.profile, ws.playerName);

    switch (msg.type) {
      case 'PING': {
        sendJson(ws, { type: 'PONG', t: msg.t || Date.now() });
        break;
      }

      case 'LOBBY_CREATE': {
        removeFromQueue(ws);
        if (ws.lobbyCode) leaveLobby(ws);
        const code = generateRoomCode();
        const lobbyPw = String(msg.password || '').trim().slice(0, 16);
        const lobbyName = String(msg.roomName || '').trim().slice(0, 28);
        const now = Date.now();
        const lobby = {
          code,
          name: lobbyName,
          password: lobbyPw,
          hostId: ws.clientId,
          maxPlayers: LOBBY_MAX_PLAYERS,
          passWalls: !!msg.passWalls,
          createdAt: now,
          lastActiveAt: now,
          members: new Map(),
          chat: [],
          pendingDuels: new Map()
        };
        lobby.members.set(ws.clientId, {
          ws,
          id: ws.clientId,
          name: ws.playerName,
          profile: ws.playerProfile,
          status: ws.roomCode ? 'playing' : 'idle'
        });
        ws.lobbyCode = code;
        lobbies.set(code, lobby);
        broadcastLobbyState(lobby);
        break;
      }

      case 'LOBBY_JOIN': {
        removeFromQueue(ws);
        const code = String(msg.roomCode || '').trim().toUpperCase();
        const lobby = lobbies.get(code);
        if (!lobby) {
          sendJson(ws, { type: 'ERROR', code: 'ROOM_UNAVAILABLE' });
          return;
        }
        if (lobby.members.size >= LOBBY_MAX_PLAYERS && !lobby.members.has(ws.clientId)) {
          sendJson(ws, { type: 'ERROR', code: 'LOBBY_FULL' });
          return;
        }
        if (lobby.password) {
          const enteredPw = String(msg.password || '').trim().slice(0, 16);
          if (enteredPw !== lobby.password) {
            sendJson(ws, { type: 'ERROR', code: 'WRONG_PASSWORD' });
            return;
          }
        }
        if (ws.lobbyCode && ws.lobbyCode !== code) leaveLobby(ws);
        ws.lobbyCode = code;
        lobby.members.set(ws.clientId, {
          ws,
          id: ws.clientId,
          name: ws.playerName,
          profile: ws.playerProfile,
          status: ws.roomCode ? 'playing' : 'idle'
        });
        lobby.lastActiveAt = Date.now();
        broadcastLobbyState(lobby);
        break;
      }

      case 'LOBBY_LEAVE': {
        leaveLobby(ws);
        sendJson(ws, { type: 'LOBBY_CLOSED', reason: 'LEFT' });
        break;
      }

      case 'LOBBY_CLOSE': {
        const lobby = ws.lobbyCode ? lobbies.get(ws.lobbyCode) : null;
        if (!lobby) return;
        if (lobby.hostId !== ws.clientId) {
          sendJson(ws, { type: 'ERROR', code: 'NOT_HOST' });
          return;
        }
        closeLobby(lobby.code, 'HOST_CLOSED');
        break;
      }

      case 'LOBBY_KICK': {
        const lobby = ws.lobbyCode ? lobbies.get(ws.lobbyCode) : null;
        if (!lobby) return;
        if (lobby.hostId !== ws.clientId) {
          sendJson(ws, { type: 'ERROR', code: 'NOT_HOST' });
          return;
        }
        const targetId = String(msg.targetId || '');
        if (!targetId || targetId === ws.clientId) return;
        const target = lobby.members.get(targetId);
        if (!target) return;
        lobby.members.delete(targetId);
        if (target.ws && target.ws.lobbyCode === lobby.code) target.ws.lobbyCode = null;
        sendJson(target.ws, { type: 'LOBBY_KICKED', roomCode: lobby.code, roomName: lobby.name });
        lobby.lastActiveAt = Date.now();
        broadcastLobbyState(lobby);
        break;
      }

      case 'LOBBY_CHAT': {
        const lobby = ws.lobbyCode ? lobbies.get(ws.lobbyCode) : null;
        if (!lobby) return;
        if (!checkChatRateLimit(ws)) {
          sendJson(ws, { type: 'ERROR', code: 'CHAT_RATE_LIMIT' });
          return;
        }
        const text = filterChatText(msg.text);
        if (!text) return;
        const entry = {
          senderId: ws.clientId,
          name: ws.playerName,
          profile: ws.playerProfile,
          text,
          ts: Date.now()
        };
        lobby.chat.push(entry);
        if (lobby.chat.length > 30) lobby.chat.shift();
        lobby.lastActiveAt = Date.now();
        const raw = JSON.stringify({ type: 'LOBBY_CHAT', roomCode: lobby.code, ...entry });
        for (const m of lobby.members.values()) sendRaw(m.ws, raw);
        break;
      }

      case 'LOBBY_DUEL_INVITE': {
        const lobby = ws.lobbyCode ? lobbies.get(ws.lobbyCode) : null;
        if (!lobby) return;
        const targetId = String(msg.targetId || '');
        if (!targetId || targetId === ws.clientId) return;
        const from = lobby.members.get(ws.clientId);
        const to = lobby.members.get(targetId);
        if (!from || !to) return;
        if (from.status === 'playing' || to.status === 'playing') {
          sendJson(ws, { type: 'ERROR', code: 'PLAYER_BUSY' });
          return;
        }
        const inviteId = `di_${Date.now()}_${Math.floor(Math.random() * 999)}`;
        lobby.pendingDuels.set(inviteId, {
          id: inviteId,
          fromId: from.id,
          fromName: from.name,
          toId: to.id,
          toName: to.name,
          createdAt: Date.now()
        });
        lobby.lastActiveAt = Date.now();
        sendJson(to.ws, {
          type: 'LOBBY_DUEL_INVITED',
          inviteId,
          roomCode: lobby.code,
          fromId: from.id,
          fromName: from.name
        });
        sendJson(from.ws, {
          type: 'LOBBY_DUEL_SENT',
          inviteId,
          toName: to.name
        });
        break;
      }

      case 'LOBBY_DUEL_ACCEPT': {
        const lobby = ws.lobbyCode ? lobbies.get(ws.lobbyCode) : null;
        if (!lobby) return;
        const inviteId = String(msg.inviteId || '');
        const inv = lobby.pendingDuels.get(inviteId);
        if (!inv || inv.toId !== ws.clientId) return;
        lobby.pendingDuels.delete(inviteId);
        const from = lobby.members.get(inv.fromId);
        const to = lobby.members.get(inv.toId);
        if (!from || !to || from.status === 'playing' || to.status === 'playing') {
          sendJson(ws, { type: 'ERROR', code: 'PLAYER_BUSY' });
          return;
        }
        if (from.ws.roomCode) cleanupRoom(from.ws.roomCode);
        if (to.ws.roomCode) cleanupRoom(to.ws.roomCode);
        const room = createRoom(from.ws, !!lobby.passWalls, '', lobby.name);
        to.ws.roomCode = room.code;
        to.ws.slot = 1;
        room.players[1] = makePlayer(to.ws, 1);
        lobby.lastActiveAt = Date.now();
        startMatch(room, false);
        break;
      }

      case 'LOBBY_DUEL_DECLINE': {
        const lobby = ws.lobbyCode ? lobbies.get(ws.lobbyCode) : null;
        if (!lobby) return;
        const inviteId = String(msg.inviteId || '');
        const inv = lobby.pendingDuels.get(inviteId);
        if (!inv || inv.toId !== ws.clientId) return;
        lobby.pendingDuels.delete(inviteId);
        const from = lobby.members.get(inv.fromId);
        if (from) sendJson(from.ws, { type: 'LOBBY_DUEL_DECLINED', toName: ws.playerName });
        break;
      }

      case 'CREATE_ROOM': {
        removeFromQueue(ws);
        if (ws.roomCode) cleanupRoom(ws.roomCode);
        const roomPw = String(msg.password || '').trim().slice(0, 16);
        const roomName = String(msg.roomName || '').trim().slice(0, 28);
        const room = createRoom(ws, !!msg.passWalls, roomPw, roomName);
        sendJson(ws, { type: 'ROOM_WAITING', roomCode: room.code, roomName: room.name, slot: 0, passWalls: room.passWalls, hasPassword: !!room.password, password: room.password });
        break;
      }

      case 'JOIN_ROOM': {
        removeFromQueue(ws);
        if (ws.roomCode) cleanupRoom(ws.roomCode);
        const code = String(msg.roomCode || '').trim().toUpperCase();
        const room = rooms.get(code);
        if (!room || room.status !== 'waiting' || room.players[1]) {
          sendJson(ws, { type: 'ERROR', code: 'ROOM_UNAVAILABLE' });
          return;
        }
        if (room.password) {
          const enteredPw = String(msg.password || '').trim().slice(0, 16);
          if (enteredPw !== room.password) {
            sendJson(ws, { type: 'ERROR', code: 'WRONG_PASSWORD' });
            return;
          }
        }
        ws.roomCode = code;
        ws.slot = 1;
        room.players[1] = makePlayer(ws, 1);
        startMatch(room, false);
        break;
      }

      case 'QUICK_MATCH': {
        if (ws.roomCode) {
          const existing = rooms.get(ws.roomCode);
          if (existing && existing.status === 'finished') cleanupRoom(ws.roomCode);
          else if (existing) return;
        }
        if (matchQueue.includes(ws)) return;
        while (matchQueue.length && matchQueue[0].readyState !== matchQueue[0].OPEN) {
          matchQueue.shift();
        }
        if (matchQueue.length > 0) {
          const host = matchQueue.shift();
          const room = createRoom(host, false);
          ws.roomCode = room.code;
          ws.slot = 1;
          room.players[1] = makePlayer(ws, 1);
          startMatch(room, false);
        } else {
          matchQueue.push(ws);
          sendJson(ws, { type: 'QUEUE_WAITING' });
        }
        break;
      }

      case 'DIR': {
        const room = rooms.get(ws.roomCode);
        if (!room || room.status !== 'playing') return;
        // Ignore steering inputs during the 3s countdown
        if (Date.now() < room.startAt) return;
        const player = room.players[ws.slot];
        if (!player) return;
        const mapped = DIRS[String(msg.dir || '').toUpperCase()];
        if (!mapped) return;
        const lastQueued = player.dirQueue.length > 0
          ? player.dirQueue[player.dirQueue.length - 1]
          : player.dir;
        // Ignore exact duplicate or 180-degree reversal; keep up to 2 queued rapid turns
        if ((mapped.x === lastQueued.x && mapped.y === lastQueued.y) || isOpposite(mapped, lastQueued)) return;
        if (player.dirQueue.length < 2) {
          player.dirQueue.push(mapped);
        }
        break;
      }

      case 'REMATCH_REQUEST': {
        const code = ws.roomCode || String(msg.roomCode || '').trim().toUpperCase();
        const room = rooms.get(code);
        if (!room || room.status !== 'finished') {
          sendJson(ws, { type: 'REMATCH_DECLINED' });
          return;
        }
        const opp = room.players[1 - ws.slot];
        if (!opp || opp.ws.readyState !== opp.ws.OPEN) {
          sendJson(ws, { type: 'REMATCH_DECLINED' });
          cleanupRoom(code);
          return;
        }
        room.rematchVotes.add(ws.slot);
        if (room.rematchVotes.size >= 2) {
          startMatch(room, true);
        } else {
          sendJson(ws, { type: 'REMATCH_WAITING', roomCode: code });
          sendJson(opp.ws, {
            type: 'REMATCH_REQUEST',
            roomCode: code,
            fromName: ws.playerName,
            profile: ws.playerProfile
          });
        }
        break;
      }

      case 'REMATCH_ACCEPT': {
        const code = ws.roomCode || String(msg.roomCode || '').trim().toUpperCase();
        const room = rooms.get(code);
        if (!room || room.status !== 'finished') {
          sendJson(ws, { type: 'REMATCH_DECLINED' });
          return;
        }
        const opp = room.players[1 - ws.slot];
        if (!opp || opp.ws.readyState !== opp.ws.OPEN) {
          sendJson(ws, { type: 'REMATCH_DECLINED' });
          cleanupRoom(code);
          return;
        }
        room.rematchVotes.add(ws.slot);
        if (room.rematchVotes.size >= 2) {
          startMatch(room, true);
        } else {
          sendJson(ws, { type: 'REMATCH_WAITING', roomCode: code });
        }
        break;
      }

      case 'REMATCH_DECLINE': {
        const code = ws.roomCode || String(msg.roomCode || '').trim().toUpperCase();
        const room = rooms.get(code);
        if (room) {
          const opp = room.players[1 - ws.slot];
          if (opp) sendJson(opp.ws, { type: 'REMATCH_DECLINED', roomCode: code });
          cleanupRoom(code);
        }
        break;
      }

      case 'REPORT_USER': {
        const reportedName = String(msg.reportedName || '').trim().slice(0, 24);
        if (!reportedName) return;
        const entry = {
          ts: new Date().toISOString(),
          reporter: ws.playerName,
          reported: reportedName,
          roomCode: String(msg.roomCode || ws.roomCode || ''),
          reason: String(msg.reason || 'Uygunsuz davranış').slice(0, 80)
        };
        userReports.push(entry);
        if (userReports.length > 200) userReports.shift();
        console.log('[REPORT_USER]', JSON.stringify(entry));
        sendJson(ws, { type: 'REPORT_RECEIVED', reportedName });
        break;
      }

      case 'ROOM_CHAT':
      case 'CHAT': {
        if (!checkChatRateLimit(ws)) {
          sendJson(ws, { type: 'ERROR', code: 'CHAT_RATE_LIMIT' });
          return;
        }
        const text = filterChatText(msg.text);
        if (!text) return;
        const payload = {
          type: msg.type,
          roomCode: ws.roomCode || msg.roomCode || '',
          name: ws.playerName,
          profile: ws.playerProfile,
          text
        };
        if (msg.type === 'ROOM_CHAT') {
          const room = rooms.get(ws.roomCode);
          if (!room) return;
          const rawChat = JSON.stringify(payload);
          room.players.forEach((p) => { if (p) sendRaw(p.ws, rawChat); });
        } else {
          const rawChat = JSON.stringify(payload);
          for (const client of wss.clients) sendRaw(client, rawChat);
        }
        break;
      }

      case 'LEAVE_ROOM': {
        removeFromQueue(ws);
        if (ws.roomCode) {
          const room = rooms.get(ws.roomCode);
          if (room && room.status === 'playing') {
            finishMatch(room, 1 - ws.slot, 'OPPONENT_LEFT', false);
          } else if (room && room.status === 'finished') {
            const opp = room.players[1 - ws.slot];
            if (opp) sendJson(opp.ws, { type: 'REMATCH_DECLINED', roomCode: room.code });
            cleanupRoom(room.code);
          } else {
            cleanupRoom(ws.roomCode);
          }
        }
        break;
      }

      default:
        sendJson(ws, { type: 'ERROR', code: 'UNKNOWN_TYPE' });
    }
  });

  ws.on('close', () => {
    removeFromQueue(ws);
    leaveLobby(ws);
    if (!ws.roomCode) return;
    const room = rooms.get(ws.roomCode);
    if (!room) return;
    if (room.status === 'playing') {
      finishMatch(room, 1 - ws.slot, 'OPPONENT_DISCONNECTED', false);
    } else if (room.status === 'finished') {
      const opp = room.players[1 - ws.slot];
      if (opp) sendJson(opp.ws, { type: 'REMATCH_DECLINED', roomCode: room.code });
      cleanupRoom(room.code);
    } else {
      cleanupRoom(room.code);
    }
  });
});

server.listen(PORT, () => {
  console.log(`Snake Revival WS server listening on :${PORT}`);
});
