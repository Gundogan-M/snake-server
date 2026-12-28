/**
 * Snake Revival — Minimal Authoritative WebSocket Room Server
 * Supports:
 * - CREATE_ROOM  -> creates a SNK-XXXX room and waits for opponent
 * - JOIN_ROOM    -> joins an existing room and starts the 1v1 match
 * - QUICK_MATCH  -> pairs waiting players into a room
 * - DIR          -> validates and queues player direction inputs (U/D/L/R)
 * - STATE_SNAPSHOT / MATCH_START / MATCH_END / ROOM_WAITING / ERROR
 */

const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = Number(process.env.PORT) || 8080;
const GRID = 28;
const TARGET_APPLES = 15;
const TICK_MS = 130;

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
  let code = '';
  for (let i = 0; i < 100; i++) {
    const num = Math.floor(1000 + Math.random() * 9000);
    code = `SNK-${num}`;
    if (!rooms.has(code)) return code;
  }
  return `SNK-${Date.now().toString().slice(-4)}`;
}

function isOpposite(a, b) {
  return a.x === -b.x && a.y === -b.y;
}

function sendJson(ws, payload) {
  if (!ws || ws.readyState !== ws.OPEN) return;
  try {
    ws.send(JSON.stringify(payload));
  } catch (err) {
    // Ignore transient socket write errors
  }
}

function spawnApple(room) {
  const occupied = new Set([
    ...room.players[0].snake.map(s => `${s.x},${s.y}`),
    ...room.players[1].snake.map(s => `${s.x},${s.y}`),
    ...room.obstacles.map(o => `${o.x},${o.y}`)
  ]);

  for (let i = 0; i < 200; i++) {
    const x = Math.floor(Math.random() * GRID);
    const y = Math.floor(Math.random() * GRID);
    if (!occupied.has(`${x},${y}`)) {
      room.apple = { x, y };
      return;
    }
  }
  room.apple = { x: 14, y: 14 };
}

function createRoom(hostSocket, playerName = 'Player 1') {
  const code = generateRoomCode();
  const room = {
    code,
    status: 'waiting', // waiting | playing | finished
    tick: 0,
    obstacles: [],
    apple: { x: 14, y: 14 },
    interval: null,
    players: [
      {
        slot: 0,
        id: hostSocket.clientId,
        name: String(playerName || 'Player 1').slice(0, 24),
        ws: hostSocket,
        snake: [{ x: 6, y: 14 }, { x: 5, y: 14 }, { x: 4, y: 14 }],
        dir: { x: 1, y: 0 },
        nextDir: { x: 1, y: 0 },
        score: 0,
        apples: 0,
        alive: true
      },
      null
    ]
  };

  hostSocket.roomCode = code;
  hostSocket.slot = 0;
  rooms.set(code, room);
  return room;
}

function startMatch(room) {
  room.status = 'playing';
  room.tick = 0;
  spawnApple(room);

  room.players.forEach((p, idx) => {
    if (!p) return;
    sendJson(p.ws, {
      type: 'MATCH_START',
      roomCode: room.code,
      slot: idx,
      grid: GRID,
      targetApples: TARGET_APPLES,
      opponentName: room.players[1 - idx]?.name || 'Opponent',
      state: serializeState(room)
    });
  });

  clearInterval(room.interval);
  room.interval = setInterval(() => stepRoom(room), TICK_MS);
}

function serializeState(room) {
  return {
    tick: room.tick,
    apple: room.apple,
    obstacles: room.obstacles,
    players: room.players.map(p => p ? ({
      slot: p.slot,
      name: p.name,
      snake: p.snake,
      score: p.score,
      apples: p.apples,
      alive: p.alive
    }) : null)
  };
}

function finishMatch(room, winnerSlot, reason) {
  if (room.status === 'finished') return;
  room.status = 'finished';
  clearInterval(room.interval);
  room.interval = null;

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

  cleanupRoom(room.code);
}

function cleanupRoom(code) {
  const room = rooms.get(code);
  if (!room) return;
  clearInterval(room.interval);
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
  const p0 = room.players[0];
  const p1 = room.players[1];
  if (!p0 || !p1) {
    finishMatch(room, p0 ? 0 : 1, 'OPPONENT_DISCONNECTED');
    return;
  }

  room.tick += 1;

  const nextHeads = [p0, p1].map((p) => {
    p.dir = { ...p.nextDir };
    return {
      x: p.snake[0].x + p.dir.x,
      y: p.snake[0].y + p.dir.y
    };
  });

  if (nextHeads[0].x === nextHeads[1].x && nextHeads[0].y === nextHeads[1].y) {
    if (p0.apples === p1.apples) {
      finishMatch(room, -1, 'DRAW_HEAD_ON');
    } else {
      finishMatch(room, p0.apples > p1.apples ? 0 : 1, 'HEAD_ON');
    }
    return;
  }

  const dead = [false, false];
  [p0, p1].forEach((p, idx) => {
    const h = nextHeads[idx];
    const other = room.players[1 - idx];
    const outOfBounds = h.x < 0 || h.y < 0 || h.x >= GRID || h.y >= GRID;
    const hitSelf = p.snake.some(seg => seg.x === h.x && seg.y === h.y);
    const hitOther = other.snake.some(seg => seg.x === h.x && seg.y === h.y);
    const hitObstacle = room.obstacles.some(o => o.x === h.x && o.y === h.y);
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

  if (ateApple) {
    spawnApple(room);
  }

  const snapshot = {
    type: 'STATE_SNAPSHOT',
    roomCode: room.code,
    state: serializeState(room)
  };
  sendJson(p0.ws, snapshot);
  sendJson(p1.ws, snapshot);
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

const wss = new WebSocketServer({ server });

wss.on('connection', (ws) => {
  ws.clientId = `c_${++clientSeq}`;
  ws.roomCode = null;
  ws.slot = null;
  ws.playerName = 'Player';

  ws.on('message', (raw) => {
    let msg;
    try {
      msg = JSON.parse(String(raw));
    } catch (e) {
      sendJson(ws, { type: 'ERROR', code: 'INVALID_JSON' });
      return;
    }

    if (msg.name) ws.playerName = String(msg.name).slice(0, 24);

    switch (msg.type) {
      case 'CREATE_ROOM': {
        removeFromQueue(ws);
        if (ws.roomCode) cleanupRoom(ws.roomCode);
        const room = createRoom(ws, ws.playerName);
        sendJson(ws, { type: 'ROOM_WAITING', roomCode: room.code, slot: 0 });
        break;
      }

      case 'JOIN_ROOM': {
        removeFromQueue(ws);
        const code = String(msg.roomCode || '').trim().toUpperCase();
        const room = rooms.get(code);
        if (!room || room.status !== 'waiting' || room.players[1]) {
          sendJson(ws, { type: 'ERROR', code: 'ROOM_UNAVAILABLE' });
          return;
        }
        ws.roomCode = code;
        ws.slot = 1;
        room.players[1] = {
          slot: 1,
          id: ws.clientId,
          name: ws.playerName,
          ws,
          snake: [{ x: 21, y: 14 }, { x: 22, y: 14 }, { x: 23, y: 14 }],
          dir: { x: -1, y: 0 },
          nextDir: { x: -1, y: 0 },
          score: 0,
          apples: 0,
          alive: true
        };
        startMatch(room);
        break;
      }

      case 'QUICK_MATCH': {
        if (ws.roomCode || matchQueue.includes(ws)) return;
        while (matchQueue.length && matchQueue[0].readyState !== matchQueue[0].OPEN) {
          matchQueue.shift();
        }
        if (matchQueue.length > 0) {
          const host = matchQueue.shift();
          const room = createRoom(host, host.playerName);
          ws.roomCode = room.code;
          ws.slot = 1;
          room.players[1] = {
            slot: 1,
            id: ws.clientId,
            name: ws.playerName,
            ws,
            snake: [{ x: 21, y: 14 }, { x: 22, y: 14 }, { x: 23, y: 14 }],
            dir: { x: -1, y: 0 },
            nextDir: { x: -1, y: 0 },
            score: 0,
            apples: 0,
            alive: true
          };
          startMatch(room);
        } else {
          matchQueue.push(ws);
          sendJson(ws, { type: 'QUEUE_WAITING' });
        }
        break;
      }

      case 'DIR': {
        const room = rooms.get(ws.roomCode);
        if (!room || room.status !== 'playing') return;
        const player = room.players[ws.slot];
        if (!player) return;
        const mapped = DIRS[String(msg.dir || '').toUpperCase()];
        if (!mapped) return;
        if (!isOpposite(mapped, player.dir)) {
          player.nextDir = mapped;
        }
        break;
      }

      case 'LEAVE_ROOM': {
        removeFromQueue(ws);
        if (ws.roomCode) {
          const room = rooms.get(ws.roomCode);
          if (room && room.status === 'playing') {
            finishMatch(room, 1 - ws.slot, 'OPPONENT_LEFT');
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
      finishMatch(room, 1 - ws.slot, 'OPPONENT_DISCONNECTED');
    } else {
      cleanupRoom(ws.roomCode);
    }
  });
});

server.listen(PORT, () => {
  console.log(`Snake Revival WS server listening on :${PORT}`);
});