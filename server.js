const express = require("express");
const http = require("http");
const { Server } = require("socket.io");
const { WebcastPushConnection } = require("tiktok-live-connector");
const path = require("path");

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: "*" }
});

app.use(express.static(path.join(__dirname, "public")));

app.get("/health", (req, res) => {
  res.status(200).send("OK");
});

let tiktokConnection = null;
let currentChannel = "";
let isConnected = false;
let customerMap = new Map();
let nextStt = 1;
let commentHistory = [];

function parseTikTokUsername(input) {
  if (!input) return "";
  let str = input.trim();
  const match = str.match(/@([a-zA-Z0-9_.]+)/);
  if (match) return match[1];
  str = str.replace(/^https?:\/\/(www\.|vm\.|vt\.)?tiktok\.com\//i, "");
  str = str.split("/")[0].split("?")[0].replace(/^@/, "");
  return str.trim();
}

io.on("connection", (socket) => {
  socket.emit("init_state", {
    isConnected,
    currentChannel,
    customers: Array.from(customerMap.values()),
    comments: commentHistory.slice(0, 100),
    nextStt
  });

  socket.on("connect_live", async (rawLink) => {
    const username = parseTikTokUsername(rawLink);
    if (!username) {
      socket.emit("status_update", {
        ok: false,
        msg: "Link hoặc tên kênh không hợp lệ! Hãy dán link dạng https://www.tiktok.com/@ten_kenh/live"
      });
      return;
    }

    if (tiktokConnection) {
      try {
        tiktokConnection.disconnect();
      } catch (e) {}
      tiktokConnection = null;
    }

    isConnected = false;
    currentChannel = username;
    io.emit("status_update", {
      ok: true,
      pending: true,
      msg: `Đang kết nối vào phòng live của @${username}...`
    });

    try {
      tiktokConnection = new WebcastPushConnection(username, {
        processInitialData: false,
        enableExtendedGiftInfo: false,
        enableWebsocketUpgrade: true,
        requestPollingIntervalMs: 2000,
        clientParams: {
          app_language: "vi-VN",
          device_platform: "web_pc"
        },
        requestHeaders: {
          "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
          "Referer": `https://www.tiktok.com/@${username}/live`
        }
      });

      const state = await tiktokConnection.connect();
      isConnected = true;

      io.emit("status_update", {
        ok: true,
        pending: false,
        channel: username,
        roomId: state.roomId,
        msg: `ĐÃ KẾT NỐI TRỰC TIẾP: @${username}`
      });

      tiktokConnection.on("chat", (data) => {
        const uid = String(data.userId || data.uniqueId);
        const displayName = data.nickname || data.uniqueId;
        const uniqueId = data.uniqueId || uid;
        const text = data.comment || "";
        const timeStr = new Date().toLocaleTimeString("vi-VN", {
          timeZone: "Asia/Ho_Chi_Minh",
          hour12: false
        });

        let isNewCustomer = false;
        if (!customerMap.has(uid)) {
          isNewCustomer = true;
          customerMap.set(uid, {
            uid,
            stt: nextStt++,
            name: displayName,
            uniqueId,
            count: 1,
            lots: 1,
            lastCmt: text,
            lastTime: timeStr
          });
        } else {
          const info = customerMap.get(uid);
          info.count += 1;
          info.name = displayName;
          info.lastCmt = text;
          info.lastTime = timeStr;
        }

        const customer = customerMap.get(uid);
        const commentEvent = {
          id: Date.now() + "_" + Math.random().toString(36).slice(2, 6),
          stt: customer.stt,
          name: customer.name,
          uniqueId: customer.uniqueId,
          comment: text,
          count: customer.count,
          lots: customer.lots,
          isNewCustomer,
          time: timeStr
        };

        commentHistory.unshift(commentEvent);
        if (commentHistory.length > 300) commentHistory.pop();

        io.emit("new_comment", commentEvent);
      });

      tiktokConnection.on("streamEnd", () => {
        isConnected = false;
        io.emit("status_update", {
          ok: false,
          msg: `Phiên live của @${username} đã kết thúc.`
        });
      });

      tiktokConnection.on("disconnected", () => {
        isConnected = false;
      });
    } catch (err) {
      isConnected = false;
      io.emit("status_update", {
        ok: false,
        msg: `Không kết nối được tới @${username} (Hãy chắc chắn kênh đang bật Live công khai). Chi tiết: ${err.message}`
      });
    }
  });

  socket.on("update_lots", ({ uid, delta }) => {
    if (customerMap.has(uid)) {
      const c = customerMap.get(uid);
      c.lots = Math.max(0, (c.lots || 0) + delta);
      io.emit("customer_updated", c);
    }
  });

  socket.on("reset_all", () => {
    customerMap.clear();
    commentHistory = [];
    nextStt = 1;
    io.emit("init_state", {
      isConnected,
      currentChannel,
      customers: [],
      comments: [],
      nextStt: 1
    });
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, "0.0.0.0", () => {
  console.log(`Server TikTok LiveSTT Cloud dang chay tai cong ${PORT}`);
});
