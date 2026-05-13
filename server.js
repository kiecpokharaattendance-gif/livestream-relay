const express = require("express");
const http = require("http");
const { Server } = require("socket.io");
const cors = require("cors");
const path = require("path");

const app = express();
const server = http.createServer(app);

const io = new Server(server, {
  cors: {
    origin: "*",
    methods: ["GET", "POST"],
  },
  transports: ["websocket", "polling"],
});

app.use(cors());
app.use(express.static(path.join(__dirname, "public")));

// Track rooms: roomId -> { broadcaster, viewers[] }
const rooms = {};

io.on("connection", (socket) => {
  console.log("Client connected:", socket.id);

  // ── BROADCASTER ──────────────────────────────────────────
  socket.on("broadcaster-join", ({ roomId }) => {
    if (!rooms[roomId]) rooms[roomId] = { broadcaster: null, viewers: [] };
    rooms[roomId].broadcaster = socket.id;
    socket.join(roomId);
    socket.roomId = roomId;
    socket.role = "broadcaster";
    console.log(`Broadcaster joined room: ${roomId}`);

    // Notify existing viewers that broadcaster is live
    socket.to(roomId).emit("broadcaster-ready");
  });

  // ── VIEWER ───────────────────────────────────────────────
  socket.on("viewer-join", ({ roomId }) => {
    if (!rooms[roomId]) rooms[roomId] = { broadcaster: null, viewers: [] };
    rooms[roomId].viewers.push(socket.id);
    socket.join(roomId);
    socket.roomId = roomId;
    socket.role = "viewer";
    console.log(`Viewer joined room: ${roomId}`);

    // Tell broadcaster a new viewer wants to connect
    const bcastId = rooms[roomId].broadcaster;
    if (bcastId) {
      io.to(bcastId).emit("viewer-request", { viewerId: socket.id });
    } else {
      socket.emit("waiting-for-broadcaster");
    }
  });

  // ── WebRTC SIGNALING (offer / answer / ice) ───────────────
  socket.on("offer", ({ to, offer }) => {
    io.to(to).emit("offer", { from: socket.id, offer });
  });

  socket.on("answer", ({ to, answer }) => {
    io.to(to).emit("answer", { from: socket.id, answer });
  });

  socket.on("ice-candidate", ({ to, candidate }) => {
    io.to(to).emit("ice-candidate", { from: socket.id, candidate });
  });

  // ── DISCONNECT ───────────────────────────────────────────
  socket.on("disconnect", () => {
    const roomId = socket.roomId;
    if (!roomId || !rooms[roomId]) return;

    if (socket.role === "broadcaster") {
      rooms[roomId].broadcaster = null;
      io.to(roomId).emit("broadcaster-disconnected");
      console.log(`Broadcaster left room: ${roomId}`);
    } else {
      rooms[roomId].viewers = rooms[roomId].viewers.filter(
        (id) => id !== socket.id
      );
      // Notify broadcaster this viewer left
      const bcastId = rooms[roomId].broadcaster;
      if (bcastId) {
        io.to(bcastId).emit("viewer-left", { viewerId: socket.id });
      }
    }
  });
});

// REST: list active rooms
app.get("/api/rooms", (req, res) => {
  const active = Object.entries(rooms)
    .filter(([, r]) => r.broadcaster)
    .map(([id, r]) => ({ id, viewers: r.viewers.length }));
  res.json(active);
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log(`Server running on port ${PORT}`));
