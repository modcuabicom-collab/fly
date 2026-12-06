const http = require("http");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 8080;

// HTTP server for cloud health checks (Render / Railway / Fly.io)
const server = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "text/plain" });
  res.end("Flight 3D Simulator WebSocket Relay is running.\n");
});

const wss = new WebSocketServer({ server });
const rooms = new Map(); // roomCode -> Set<ws>
let nextPeerId = 1;

function broadcastToRoom(roomCode, senderWs, payload) {
  const room = rooms.get(roomCode);
  if (!room) return;
  const msg = JSON.stringify(payload);
  for (const client of room) {
    if (client !== senderWs && client.readyState === 1) {
      client.send(msg);
    }
  }
}

wss.on("connection", (ws) => {
  ws.peerId = `P${nextPeerId++}`;
  ws.roomCode = null;

  ws.on("message", (raw) => {
    let data;
    try {
      data = JSON.parse(raw.toString());
    } catch {
      return;
    }

    if (data.type === "join") {
      const code = String(data.room || "TR-101").trim().toUpperCase().slice(0, 16);
      if (ws.roomCode && rooms.has(ws.roomCode)) {
        rooms.get(ws.roomCode).delete(ws);
        broadcastToRoom(ws.roomCode, ws, { type: "leave", id: ws.peerId });
      }
      ws.roomCode = code;
      if (!rooms.has(code)) rooms.set(code, new Set());
      rooms.get(code).add(ws);
      ws.send(JSON.stringify({ type: "joined", id: ws.peerId, room: code, count: rooms.get(code).size }));
      return;
    }

    if (data.type === "state" && ws.roomCode) {
      data.id = ws.peerId;
      broadcastToRoom(ws.roomCode, ws, data);
    }

    if (data.type === "voice" && ws.roomCode) {
      data.id = ws.peerId;
      broadcastToRoom(ws.roomCode, ws, data);
    }
  });

  ws.on("close", () => {
    if (ws.roomCode && rooms.has(ws.roomCode)) {
      const room = rooms.get(ws.roomCode);
      room.delete(ws);
      broadcastToRoom(ws.roomCode, ws, { type: "leave", id: ws.peerId });
      if (room.size === 0) rooms.delete(ws.roomCode);
    }
  });
});

server.listen(PORT, () => {
  console.log(`Flight 3D Relay listening on port ${PORT}`);
});
