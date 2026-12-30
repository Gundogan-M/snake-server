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

const rooms = new Map();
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
    if (!rooms.has(code)) return code;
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
    alive: true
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

function createRoom(hostSocket) {
  const code = generateRoomCode();
  const room = {
    code,
    status: 'waiting', // waiting | playing | finished
    tick: 0,
    startAt: 0,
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
  room.players.forEach((p, idx) => {
    if (!p) return;
    const opp = room.players[1 - idx];
    sendJson(p.ws, {
      type: 'MATCH_START',
      roomCode: room.code,
      slot: idx,
      grid: GRID,
      targetApples: TARGET_APPLES,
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

  const finalState = serializeState(room);
  room.players.forEach((p) => {
    if (!p) return;
    sendJson(p.ws, {
      type: 'MATCH_END',
      roomCode: room.code,
      winnerSlot,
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
    return {
      x: p.snake[0].x + p.dir.x,
      y: p.snake[0].y + p.dir.y
    };
  });

  if (nextHeads[0].x === nextHeads[1].x && nextHeads[0].y === nextHeads[1].y) {
    const winner = p0.apples === p1.apples ? -1 : (p0.apples > p1.apples ? 0 : 1);
    finishMatch(room, winner, winner === -1 ? 'DRAW_HEAD_ON' : 'HEAD_ON');
    return;
  }

  const dead = [false, false];
  [p0, p1].forEach((p, idx) => {
    const h = nextHeads[idx];
    const other = room.players[1 - idx];
    const outOfBounds = h.x < 0 || h.y < 0 || h.x >= GRID || h.y >= GRID;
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

const server = http.createServer((req, res) => {
  if (req.url === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ ok: true, rooms: rooms.size, queued: matchQueue.length }));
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

      case 'CREATE_ROOM': {
        removeFromQueue(ws);
        if (ws.roomCode) cleanupRoom(ws.roomCode);
        const room = createRoom(ws);
        sendJson(ws, { type: 'ROOM_WAITING', roomCode: room.code, slot: 0 });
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
          const room = createRoom(host);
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

      case 'ROOM_CHAT':
      case 'CHAT': {
        const text = String(msg.text || '').trim().slice(0, 140);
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
