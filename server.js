/**
 * TypeRace DS — Distributed Systems Multiplayer Server
 * Savitribai Phule Pune University — BE IT (2019 Course)
 * Subject: 414450 Distributed Systems
 * 
 * Run: node server.js
 * Then open: http://localhost:3000
 */

const http    = require('http');
const fs      = require('fs');
const path    = require('path');
const { Server } = require('socket.io');

const PORT = process.env.PORT || 3000;

// ══════════════════════════════════════════════════════════
// LAMPORT CLOCK — Unit III: Clock Synchronization
// ══════════════════════════════════════════════════════════
class LamportClock {
  constructor() { this.time = 0; }
  tick()          { return ++this.time; }
  recv(remote)    { this.time = Math.max(this.time, remote) + 1; return this.time; }
  get()           { return this.time; }
}

// ══════════════════════════════════════════════════════════
// REPLICATED STATE STORE — Unit IV: Replication
// ══════════════════════════════════════════════════════════
class ReplicaStore {
  constructor() { this.log = []; this.state = null; }
  commit(state, lc) {
    const entry = { state: JSON.parse(JSON.stringify(state)), lc, ts: Date.now() };
    this.log.push(entry);
    this.state = entry.state;
    if (this.log.length > 100) this.log.shift(); // keep log bounded
    return entry;
  }
  read() { return this.state; }
  logSize() { return this.log.length; }
}

// ══════════════════════════════════════════════════════════
// GAME ROOM — Client-Server Model (Unit I)
// Each Room = one distributed game session
// ══════════════════════════════════════════════════════════
const TEXTS = {
  easy: [
    "The quick brown fox jumps over the lazy dog near the river.",
    "Distributed systems connect multiple computers to work as one.",
    "A good programmer writes code that humans can understand easily.",
    "Open source software is the foundation of the modern internet.",
    "She sells sea shells by the sea shore every single day."
  ],
  medium: [
    "In a distributed system, multiple nodes communicate over a network to achieve a common computational goal.",
    "Clock synchronization ensures that all nodes in a distributed system agree on the ordering of events.",
    "The client-server architecture divides system tasks between service providers and service requesters.",
    "Fault tolerance is the ability of a system to continue operating correctly after component failures.",
    "Message passing is a fundamental communication mechanism between processes in distributed computing."
  ],
  hard: [
    "Lamport's logical clocks provide a partial ordering of events in a distributed system by assigning timestamps that respect causality without requiring synchronized physical clocks.",
    "The CAP theorem states that a distributed system cannot simultaneously guarantee consistency, availability, and partition tolerance, and must sacrifice one of these properties.",
    "Byzantine fault tolerance allows a distributed system to reach consensus even when some nodes fail arbitrarily or send conflicting information to different parts of the system.",
    "Distributed hash tables enable decentralized key-value storage across many nodes providing scalability and fault tolerance without a single point of failure in the network."
  ]
};

const COLORS = ['#00f5c4','#ff3d6e','#ffd93d','#a78bfa','#fb923c','#34d399'];
const EMOJIS = ['🚀','⚡','🔥','💫','🎯','🌟'];

class GameRoom {
  constructor(code, hostId, hostName, diff, mode) {
    this.code    = code;
    this.hostId  = hostId;
    this.diff    = diff;
    this.mode    = mode;
    this.phase   = 'lobby'; // lobby | countdown | racing | finished
    this.clock   = new LamportClock();
    this.store   = new ReplicaStore();
    this.players = {};
    this.text    = TEXTS[diff][Math.floor(Math.random() * TEXTS[diff].length)];
    this.startTs = null;
    this.created = Date.now();
    this.endTimer = null;

    // Add host
    this.addPlayer(hostId, hostName, true);
    console.log(`[ROOM ${code}] Created by ${hostName} (${hostId.slice(-6)})`);
  }

  addPlayer(id, name, isHost=false) {
    const idx = Object.keys(this.players).length;
    this.players[id] = {
      id, name, isHost,
      color:    COLORS[idx % COLORS.length],
      emoji:    EMOJIS[idx % EMOJIS.length],
      progress: 0,
      wpm:      0,
      finished: false,
      finishTime: null,
      joinedAt: Date.now(),
      lc:       this.clock.tick()
    };
    this.store.commit(this.players, this.clock.get());
    console.log(`[ROOM ${this.code}] Player joined: ${name} | Total: ${Object.keys(this.players).length}`);
  }

  removePlayer(id) {
    const p = this.players[id];
    if (p) {
      delete this.players[id];
      console.log(`[ROOM ${this.code}] Player left: ${p.name}`);
    }
    this.store.commit(this.players, this.clock.get());
  }

  getPublicState() {
    return {
      code:    this.code,
      diff:    this.diff,
      mode:    this.mode,
      phase:   this.phase,
      text:    this.text,
      players: Object.values(this.players).map(p => ({
        id: p.id, name: p.name, color: p.color, emoji: p.emoji,
        isHost: p.isHost, progress: p.progress, wpm: p.wpm,
        finished: p.finished, finishTime: p.finishTime
      })),
      lc:      this.clock.get(),
      replicaWrites: this.store.logSize()
    };
  }

  playerCount()    { return Object.keys(this.players).length; }
  allFinished()    { return Object.values(this.players).every(p => p.finished); }
  isEmpty()        { return this.playerCount() === 0; }
}

// ══════════════════════════════════════════════════════════
// SERVER — Manages all rooms
// ══════════════════════════════════════════════════════════
const rooms    = new Map();   // roomCode -> GameRoom
const socketRoom = new Map(); // socketId -> roomCode
const serverClock = new LamportClock();

function sortResults(room) {
  const players = Object.values(room.players);
  if (room.mode === 'timed') {
    return players.sort((a, b) => {
      if (b.progress !== a.progress) return b.progress - a.progress;
      if (b.wpm !== a.wpm) return b.wpm - a.wpm;
      return (a.finishTime || Number.MAX_SAFE_INTEGER) - (b.finishTime || Number.MAX_SAFE_INTEGER);
    });
  }

  return players.sort((a, b) => {
    if (a.finished && b.finished) return a.finishTime - b.finishTime;
    if (a.finished) return -1;
    if (b.finished) return 1;
    return b.progress - a.progress;
  });
}

function finalizeRoom(code, room) {
  if (!room || room.phase === 'finished') return;
  room.phase = 'finished';
  if (room.endTimer) {
    clearTimeout(room.endTimer);
    room.endTimer = null;
  }
  serverClock.tick();
  const results = sortResults(room);
  console.log(`[BROADCAST] race_end → room ${code} | T=${serverClock.get()}`);
  io.to(code).emit('race_end', {
    results,
    lc: serverClock.get(),
    replicaWrites: room.store.logSize()
  });
  room.store.commit(results, serverClock.get());
}

function genCode() {
  let code;
  do { code = Math.random().toString(36).slice(2,8).toUpperCase(); }
  while (rooms.has(code));
  return code;
}

// ══════════════════════════════════════════════════════════
// HTTP SERVER — Serve index.html
// ══════════════════════════════════════════════════════════
const httpServer = http.createServer((req, res) => {
  if (req.url === '/' || req.url === '/index.html') {
    fs.readFile(path.join(__dirname, 'index.html'), (err, data) => {
      if (err) { res.writeHead(404); res.end('index.html not found'); return; }
      res.writeHead(200, { 'Content-Type': 'text/html' });
      res.end(data);
    });
  } else if (req.url === '/status' || req.url === '/healthz') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({
      ok: true,
      rooms: rooms.size,
      players: socketRoom.size,
      serverClock: serverClock.get(),
      uptime: process.uptime().toFixed(0) + 's'
    }));
  } else {
    res.writeHead(404); res.end('Not found');
  }
});

// ══════════════════════════════════════════════════════════
// SOCKET.IO — Real-time IPC (Unit III)
// ══════════════════════════════════════════════════════════
const io = new Server(httpServer, {
  cors: { origin: '*', methods: ['GET','POST'] }
});

io.on('connection', (socket) => {
  const clientId = socket.id;
  console.log(`[CONNECT] ${clientId.slice(-8)}`);
  serverClock.tick();

  // ── CREATE ROOM ──
  socket.on('create_room', ({ name, diff, mode }) => {
    const code = genCode();
    const room = new GameRoom(code, clientId, name || 'Player1', diff || 'medium', mode || 'race');
    rooms.set(code, room);
    socketRoom.set(clientId, code);
    socket.join(code);
    serverClock.tick();

    console.log(`[IPC→] room_created: ${code} | T=${serverClock.get()}`);
    socket.emit('room_created', {
      code,
      myId:     clientId,
      ...room.getPublicState(),
      lc:       serverClock.get()
    });
  });

  // ── JOIN ROOM ──
  socket.on('join_room', ({ name, code }) => {
    const room = rooms.get(code?.toUpperCase());
    if (!room) { socket.emit('error', { msg: 'Room not found!' }); return; }
    if (room.phase !== 'lobby') { socket.emit('error', { msg: 'Game already started!' }); return; }
    if (room.playerCount() >= 6) { socket.emit('error', { msg: 'Room is full (max 6)!' }); return; }

    room.addPlayer(clientId, name || 'Player');
    socketRoom.set(clientId, code.toUpperCase());
    socket.join(code.toUpperCase());
    serverClock.tick();

    const state = room.getPublicState();
    console.log(`[IPC→] join_ack: ${name} in ${code} | T=${serverClock.get()}`);
    socket.emit('join_ack', { myId: clientId, ...state, lc: serverClock.get() });
    // Notify all others — multicast (Unit III)
    socket.to(code.toUpperCase()).emit('player_joined', { player: room.players[clientId], ...state, lc: serverClock.get() });
  });

  // ── START RACE (host only) ──
  socket.on('start_race', ({ code }) => {
    const room = rooms.get(code);
    if (!room || room.hostId !== clientId) return;
    if (room.playerCount() < 2) { socket.emit('error', { msg: 'Need at least 2 players!' }); return; }

    room.phase   = 'countdown';
    room.startTs = Date.now() + 3500;
    serverClock.tick();

    const payload = {
      startTs:  room.startTs,
      text:     room.text,
      mode:     room.mode,
      diff:     room.diff,
      players:  Object.values(room.players),
      lc:       serverClock.get()
    };

    console.log(`[BROADCAST] race_start → room ${code} | T=${serverClock.get()} | players=${room.playerCount()}`);
    // Broadcast to ALL in room including host (multicast)
    io.to(code).emit('race_start', payload);

    // After 3.5s, officially mark as racing
    setTimeout(() => {
      if (room) { room.phase = 'racing'; serverClock.tick(); }
    }, 3500);

    if (room.mode === 'timed') {
      room.endTimer = setTimeout(() => {
        finalizeRoom(code, room);
      }, 63500);
    }
  });

  // ── PROGRESS UPDATE ──
  socket.on('progress', ({ code, progress, wpm, finished, finishTime }) => {
    const room = rooms.get(code);
    if (!room || room.phase !== 'racing') return;
    const p = room.players[clientId];
    if (!p) return;

    p.progress    = progress;
    p.wpm         = wpm;
    p.finished    = finished || false;
    p.finishTime  = finishTime || null;
    serverClock.recv(room.clock.tick());

    // Replicate state (Unit IV)
    room.store.commit({ id: clientId, progress, wpm }, serverClock.get());

    // Broadcast to others (IPC — message passing)
    socket.to(code).emit('player_progress', {
      id:         clientId,
      progress,
      wpm,
      finished:   p.finished,
      finishTime: p.finishTime,
      lc:         serverClock.get()
    });

    // Check if all done
    if (room.allFinished() || (finished && room.phase === 'racing')) {
      const allDone = room.allFinished();
      if (allDone) {
        finalizeRoom(code, room);
      }
    }
  });

  // ── CLOCK PING (NTP-like sync) ──
  socket.on('ping_sync', ({ clientTs }) => {
    socket.emit('pong_sync', {
      clientTs,
      serverTs:  Date.now(),
      serverLc:  serverClock.tick()
    });
  });

  // ── DISCONNECT ──
  socket.on('disconnect', () => {
    const code = socketRoom.get(clientId);
    console.log(`[DISCONNECT] ${clientId.slice(-8)} from room ${code||'?'}`);
    if (code) {
      const room = rooms.get(code);
      if (room) {
        const wasHost = room.hostId === clientId;
        room.removePlayer(clientId);
        serverClock.tick();

        if (room.isEmpty()) {
          if (room.endTimer) clearTimeout(room.endTimer);
          rooms.delete(code);
          console.log(`[ROOM ${code}] Deleted (empty)`);
        } else {
          // Reassign host if needed
          if (wasHost) {
            const newHost = Object.keys(room.players)[0];
            room.hostId = newHost;
            room.players[newHost].isHost = true;
            console.log(`[ROOM ${code}] Host reassigned to ${room.players[newHost].name}`);
          }
          io.to(code).emit('player_left', {
            id: clientId, ...room.getPublicState(), lc: serverClock.get()
          });
        }
      }
      socketRoom.delete(clientId);
    }
  });
});

// ══════════════════════════════════════════════════════════
// START SERVER
// ══════════════════════════════════════════════════════════
httpServer.listen(PORT, () => {
  console.log('');
  console.log('╔════════════════════════════════════════════════╗');
  console.log('║   TypeRace DS — Distributed Multiplayer Game   ║');
  console.log('║   BE IT 414450: Distributed Systems            ║');
  console.log('╠════════════════════════════════════════════════╣');
  console.log(`║   Server running at http://localhost:${PORT}       ║`);
  console.log(`║   Status API: http://localhost:${PORT}/status      ║`);
  console.log('╠════════════════════════════════════════════════╣');
  console.log('║   DS Concepts:                                  ║');
  console.log('║   ✅ Lamport Logical Clock                      ║');
  console.log('║   ✅ IPC via Socket.IO (Message Passing)        ║');
  console.log('║   ✅ Client-Server Architecture                 ║');
  console.log('║   ✅ Replication (ReplicaStore)                 ║');
  console.log('║   ✅ Multicast Broadcast                        ║');
  console.log('║   ✅ Fault Tolerance (host reassignment)        ║');
  console.log('║   ✅ NTP-like Clock Synchronization             ║');
  console.log('╚════════════════════════════════════════════════╝');
  console.log('');
});
