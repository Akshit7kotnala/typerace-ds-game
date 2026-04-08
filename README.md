# TypeRace DS — Distributed Multiplayer Typing Game
## BE IT (2019 Course) | 414450: Distributed Systems | LP-V Mini Project

---

## 🚀 HOW TO RUN

### Option A — Single File (No install needed)
Just open `index.html` in browser. Open multiple tabs and use Room Code to play!

### Option B — Real Network Multiplayer (Recommended for Demo)
```bash
# Step 1: Install dependencies
npm install

# Step 2: Start server
node server.js

# Step 3: Open browser
# http://localhost:3000

# Share your IP with friends on same WiFi:
# http://YOUR_IP:3000
```

### Option C — Deploy Online
This project has a Node.js + Socket.IO backend, so deploy the full app on a platform like Render, Railway, or Koyeb.

Required settings:
- Build command: `npm install`
- Start command: `npm start`
- Environment: `Node`
- Port: provided automatically by the platform via `process.env.PORT`

GitHub Pages can host only the standalone `index.html` version, not the real multiplayer server.

---

## 📚 Distributed Systems Concepts Covered

| Concept | Unit | Implementation |
|---|---|---|
| **Lamport Logical Clock** | III | `LamportClock` class — ordering events across nodes |
| **Inter-Process Communication (IPC)** | III | Socket.IO / BroadcastChannel message passing |
| **Client-Server Architecture** | I | Server = Host node, Clients = Player nodes |
| **Multicast Communication** | III | Broadcasting race start/progress to all players |
| **State Replication** | IV | `ReplicaStore` — game state across 3 replicas |
| **Fault Tolerance** | IV | Host reassignment on disconnect |
| **Clock Synchronization** | III | NTP-like ping-pong for offset correction |
| **Message-Oriented Middleware** | III | MOM class wrapping Socket.IO |

---

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────┐
│              DISTRIBUTED GAME SERVER             │
│  (Node.js + Socket.IO — Server Node)            │
│                                                  │
│  LamportClock   ReplicaStore   RoomManager       │
└──────────┬──────────────────────────┬────────────┘
           │  Socket.IO (IPC/MOM)     │
    ┌──────▼──────┐           ┌───────▼──────┐
    │  Player 1   │           │   Player 2   │
    │ (Host Node) │           │(Client Node) │
    │  Browser    │           │   Browser    │
    └─────────────┘           └──────────────┘
```

---

## 📁 File Structure
```
typerace/
├── index.html    ← Frontend (works standalone too)
├── server.js     ← Node.js backend server
├── package.json  ← Dependencies
└── README.md     ← This file
```
