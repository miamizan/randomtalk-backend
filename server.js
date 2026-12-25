const express = require("express");
const http = require("http");
const { Server } = require("socket.io");

const app = express();
const server = http.createServer(app);

const io = new Server(server, {
  cors: {
    origin: ["https://randomtalk.free.nf", "http://randomtalk.free.nf"],
    methods: ["GET", "POST"]
  }
});

let waitingQueue = [];
const partnerOf = new Map();
const lastMessageTime = new Map();

function removeFromQueue(socketId) {
  waitingQueue = waitingQueue.filter((s) => s.id !== socketId);
}

function tryMatch(socket) {
  removeFromQueue(socket.id);

  while (waitingQueue.length > 0) {
    const partner = waitingQueue.shift();
    if (!partner || !partner.connected || partner.id === socket.id || partnerOf.has(partner.id)) {
      continue;
    }

    const roomId = `room_${partner.id}_${socket.id}`;
    socket.join(roomId);
    partner.join(roomId);

    partnerOf.set(socket.id, partner.id);
    partnerOf.set(partner.id, socket.id);
    socket.data.roomId = roomId;
    partner.data.roomId = roomId;

    io.to(roomId).emit("matched", { message: "You are connected to a stranger!" });
    return;
  }

  waitingQueue.push(socket);
  socket.emit("waiting", { message: "Looking for someone to chat with..." });
}

function leaveCurrentChat(socket, notifyPartner = true) {
  removeFromQueue(socket.id);

  const partnerId = partnerOf.get(socket.id);
  const roomId = socket.data.roomId;

  if (partnerId) {
    const partnerSocket = io.sockets.sockets.get(partnerId);
    partnerOf.delete(socket.id);
    partnerOf.delete(partnerId);

    if (partnerSocket) {
      if (roomId) partnerSocket.leave(roomId);
      partnerSocket.data.roomId = null;
      if (notifyPartner) {
        partnerSocket.emit("partner_left", { message: "Stranger has disconnected." });
      }
    }
  }

  if (roomId) socket.leave(roomId);
  socket.data.roomId = null;
}

io.on("connection", (socket) => {
  io.emit("online_count", io.engine.clientsCount);

  socket.on("find_partner", () => {
    leaveCurrentChat(socket, true);
    tryMatch(socket);
  });

  socket.on("chat_message", (text) => {
    const roomId = socket.data.roomId;
    if (!roomId) return;

    const now = Date.now();
    const prev = lastMessageTime.get(socket.id) || 0;
    if (now - prev < 400) return;
    lastMessageTime.set(socket.id, now);

    const clean = String(text || "").trim().slice(0, 500);
    if (!clean) return;

    socket.to(roomId).emit("chat_message", { text: clean, ts: now });
  });

  socket.on("typing", (isTyping) => {
    const roomId = socket.data.roomId;
    if (!roomId) return;
    socket.to(roomId).emit("typing", Boolean(isTyping));
  });

  socket.on("stop_chat", () => {
    leaveCurrentChat(socket, true);
    socket.emit("stopped", { message: "You left the chat." });
  });

  socket.on("disconnect", () => {
    leaveCurrentChat(socket, true);
    lastMessageTime.delete(socket.id);
    io.emit("online_count", io.engine.clientsCount);
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`Server running on ${PORT}`);
});
