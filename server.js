// Real-time chat server: HTTP (static files) + WebSocket on the same port.
const http = require("http");
const fs = require("fs");
const path = require("path");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 3000;
const PUBLIC_DIR = path.join(__dirname, "public");
const HISTORY_LIMIT = 100;      // messages kept per room
const MAX_TEXT = 1000;          // max characters per message
const RATE_LIMIT = { capacity: 5, refillPerSec: 1 }; // token bucket per connection

// ---------- static file server ----------
const MIME = { ".html": "text/html", ".js": "text/javascript", ".css": "text/css" };
const server = http.createServer((req, res) => {
  const urlPath = req.url === "/" ? "/index.html" : req.url.split("?")[0];
  const filePath = path.normalize(path.join(PUBLIC_DIR, urlPath));
  if (!filePath.startsWith(PUBLIC_DIR)) { res.writeHead(403); return res.end(); }
  fs.readFile(filePath, (err, data) => {
    if (err) { res.writeHead(404); return res.end("Not found"); }
    res.writeHead(200, { "Content-Type": MIME[path.extname(filePath)] || "text/plain" });
    res.end(data);
  });
});

// ---------- chat state (in memory) ----------
// rooms: Map<roomName, { clients: Set<ws>, history: Message[] }>
const rooms = new Map();

function getRoom(name) {
  if (!rooms.has(name)) rooms.set(name, { clients: new Set(), history: [] });
  return rooms.get(name);
}

function send(ws, payload) {
  if (ws.readyState === ws.OPEN) ws.send(JSON.stringify(payload));
}

function broadcast(roomName, payload, except = null) {
  const room = rooms.get(roomName);
  if (!room) return;
  for (const client of room.clients) if (client !== except) send(client, payload);
}

function broadcastPresence(roomName) {
  const room = rooms.get(roomName);
  if (!room) return;
  const users = [...room.clients].map((c) => c.username);
  broadcast(roomName, { type: "presence", users });
}

function takeToken(ws) {
  const now = Date.now();
  const elapsed = (now - ws.bucket.last) / 1000;
  ws.bucket.tokens = Math.min(RATE_LIMIT.capacity, ws.bucket.tokens + elapsed * RATE_LIMIT.refillPerSec);
  ws.bucket.last = now;
  if (ws.bucket.tokens < 1) return false;
  ws.bucket.tokens -= 1;
  return true;
}

function leave(ws) {
  if (!ws.room) return;
  const room = rooms.get(ws.room);
  if (room) {
    room.clients.delete(ws);
    broadcast(ws.room, { type: "system", text: `${ws.username} left` });
    broadcastPresence(ws.room);
    if (room.clients.size === 0 && room.history.length === 0) rooms.delete(ws.room);
  }
  ws.room = null;
}

// ---------- WebSocket handling ----------
const wss = new WebSocketServer({ server });

wss.on("connection", (ws) => {
  ws.isAlive = true;
  ws.room = null;
  ws.username = null;
  ws.bucket = { tokens: RATE_LIMIT.capacity, last: Date.now() };

  ws.on("pong", () => { ws.isAlive = true; });

  ws.on("message", (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return send(ws, { type: "error", text: "Invalid JSON" }); }

    switch (msg.type) {
      case "join": {
        const username = String(msg.username || "").trim().slice(0, 20);
        const roomName = String(msg.room || "general").trim().toLowerCase().replace(/[^a-z0-9-_]/g, "").slice(0, 30) || "general";
        if (!username) return send(ws, { type: "error", text: "Username is required" });

        const room = getRoom(roomName);
        if ([...room.clients].some((c) => c.username.toLowerCase() === username.toLowerCase())) {
          return send(ws, { type: "error", text: `"${username}" is already taken in #${roomName}` });
        }
        leave(ws);
        ws.username = username;
        ws.room = roomName;
        room.clients.add(ws);

        send(ws, { type: "joined", room: roomName, username });
        send(ws, { type: "history", messages: room.history });
        broadcast(roomName, { type: "system", text: `${username} joined` }, ws);
        broadcastPresence(roomName);
        break;
      }

      case "message": {
        if (!ws.room) return send(ws, { type: "error", text: "Join a room first" });
        const text = String(msg.text || "").trim().slice(0, MAX_TEXT);
        if (!text) return;
        if (!takeToken(ws)) return send(ws, { type: "error", text: "Slow down, you're sending too fast" });

        const message = { id: Date.now() + "-" + Math.random().toString(36).slice(2, 8), user: ws.username, text, ts: Date.now() };
        const room = getRoom(ws.room);
        room.history.push(message);
        if (room.history.length > HISTORY_LIMIT) room.history.shift();
        broadcast(ws.room, { type: "message", message });
        break;
      }

      case "typing": {
        if (!ws.room) return;
        broadcast(ws.room, { type: "typing", user: ws.username, isTyping: !!msg.isTyping }, ws);
        break;
      }
    }
  });

  ws.on("close", () => leave(ws));
  ws.on("error", () => leave(ws));
});

// Heartbeat: drop connections that stop responding to pings
const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false;
    ws.ping();
  }
}, 30000);
wss.on("close", () => clearInterval(heartbeat));

if (require.main === module) {
  server.listen(PORT, () => console.log(`Chat server running at http://localhost:${PORT}`));
}
module.exports = { server, wss };
