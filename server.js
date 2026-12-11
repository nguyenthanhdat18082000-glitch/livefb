const express = require("express");
const http = require("http");
const { Server } = require("socket.io");
const { TikTokLiveConnection, WebcastEvent } = require("tiktok-live-connector");
const path = require("path");

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: "*" }
});

app.use(express.json());
app.use(express.static(path.join(__dirname, "public")));

app.get("/health", (req, res) => {
  res.status(200).send("OK");
});

let tiktokConnection = null;
let fbInterval = null;
let seenFbCommentIds = new Set();

let currentPlatform = "";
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

function parseFacebookVideoId(input) {
  if (!input) return "";
  const str = input.trim();
  if (/^\d+$/.test(str)) return str;
  const patterns = [
    /videos\/(\d+)/,
    /live\/(\d+)/,
    /v=(\d+)/,
    /fbid=(\d+)/,
    /posts\/(\d+)/
  ];
  for (const p of patterns) {
    const m = str.match(p);
    if (m) return m[1];
  }
  return "";
}

function extractUserAndText(data) {
  const u = data.user || data.userDetails || data;
  const rawId = u.userId || u.id || u.secUid || u.uniqueId || data.userId || data.uniqueId;
  const displayName = u.nickname || u.displayName || u.uniqueId || data.nickname || data.uniqueId || "Khách ẩn danh";
  const uniqueId = u.uniqueId || data.uniqueId || (rawId ? String(rawId) : displayName);
  const uid = rawId ? `tt_${String(rawId)}` : `tt_name_${displayName.trim().toLowerCase()}`;
  const text = data.comment || data.text || data.content || (data.common && data.common.describe) || "";
  return { uid, displayName, uniqueId, text };
}

function processIncomingComment({ uid, displayName, uniqueId, text, platform }) {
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
      uniqueId: uniqueId || platform,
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
    uid: customer.uid,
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
}

async function stopAllConnections() {
  if (tiktokConnection) {
    try {
      await tiktokConnection.disconnect();
    } catch (e) {}
    tiktokConnection = null;
  }
  if (fbInterval) {
    clearInterval(fbInterval);
    fbInterval = null;
  }
  isConnected = false;
}

// API nhận bình luận bắn trực tiếp từ Cầu nối Facebook Cá nhân
app.post("/api/fb-bridge", (req, res) => {
  res.header("Access-Control-Allow-Origin", "*");
  const { userId, name, comment } = req.body || {};
  if (!name || !comment) {
    return res.status(400).json({ ok: false });
  }
  const cleanName = String(name).trim();
  const uid = userId ? `fb_${userId}` : `fb_name_${cleanName.toLowerCase()}`;

  if (!isConnected || currentPlatform !== "fb_personal") {
    isConnected = true;
    currentPlatform = "fb_personal";
    currentChannel = "Facebook Cá Nhân (Cầu nối)";
    io.emit("status_update", {
      ok: true,
      pending: false,
      msg: "ĐÃ KẾT NỐI TRỰC TIẾP: Facebook Cá Nhân (Đang nhận bình luận...)"
    });
  }

  processIncomingComment({
    uid,
    displayName: cleanName,
    uniqueId: "FB Cá Nhân",
    text: String(comment).trim(),
    platform: "FB"
  });

  res.json({ ok: true });
});

app.options("/api/fb-bridge", (req, res) => {
  res.header("Access-Control-Allow-Origin", "*");
  res.header("Access-Control-Allow-Headers", "Content-Type");
  res.sendStatus(200);
});

io.on("connection", (socket) => {
  socket.emit("init_state", {
    isConnected,
    currentPlatform,
    currentChannel,
    customers: Array.from(customerMap.values()),
    comments: commentHistory.slice(0, 100),
    nextStt
  });

  // Kết nối TikTok Live
  socket.on("connect_tiktok", async (rawLink) => {
    const username = parseTikTokUsername(rawLink);
    if (!username) {
      socket.emit("status_update", {
        ok: false,
        msg: "Link TikTok không hợp lệ! Hãy dán link dạng https://www.tiktok.com/@ten_kenh/live"
      });
      return;
    }

    await stopAllConnections();
    currentPlatform = "tiktok";
    currentChannel = username;

    io.emit("status_update", {
      ok: true,
      pending: true,
      msg: `Đang kết nối vào phòng live TikTok @${username}...`
    });

    try {
      tiktokConnection = new TikTokLiveConnection(username, {
        processInitialData: false,
        enableExtendedGiftInfo: false
      });

      const state = await tiktokConnection.connect();
      isConnected = true;

      io.emit("status_update", {
        ok: true,
        pending: false,
        msg: `ĐÃ KẾT NỐI TIKTOK LIVE: @${username}`
      });

      const chatEventName = (WebcastEvent && WebcastEvent.CHAT) ? WebcastEvent.CHAT : "chat";
      tiktokConnection.on(chatEventName, (data) => {
        const { uid, displayName, uniqueId, text } = extractUserAndText(data);
        processIncomingComment({ uid, displayName, uniqueId, text, platform: "TikTok" });
      });

      const endEventName = (WebcastEvent && WebcastEvent.STREAM_END) ? WebcastEvent.STREAM_END : "streamEnd";
      tiktokConnection.on(endEventName, () => {
        isConnected = false;
        io.emit("status_update", { ok: false, msg: `Phiên live TikTok @${username} đã kết thúc.` });
      });
    } catch (err) {
      isConnected = false;
      io.emit("status_update", {
        ok: false,
        msg: `Không kết nối được TikTok @${username}: ${err.message}`
      });
    }
  });

  // Kết nối Facebook Fanpage Live qua Graph API
  socket.on("connect_fb_page", async ({ link, token }) => {
    const videoId = parseFacebookVideoId(link);
    const cleanToken = (token || "").trim();

    if (!videoId || !cleanToken) {
      socket.emit("status_update", {
        ok: false,
        msg: "Vui lòng nhập đầy đủ Link video livestream Fanpage và Page Access Token!"
      });
      return;
    }

    await stopAllConnections();
    seenFbCommentIds.clear();
    currentPlatform = "fb_page";
    currentChannel = videoId;

    io.emit("status_update", {
      ok: true,
      pending: true,
      msg: `Đang kết nối tới bài Live Facebook ID: ${videoId}...`
    });

    const pollComments = async () => {
      try {
        const url = `https://graph.facebook.com/v19.0/${videoId}/comments?fields=id,message,from{id,name}&order=reverse_chronological&limit=30&access_token=${encodeURIComponent(cleanToken)}`;
        const resp = await fetch(url);
        const json = await resp.json();

        if (json.error) {
          await stopAllConnections();
          io.emit("status_update", {
            ok: false,
            msg: `Lỗi Facebook API: ${json.error.message}`
          });
          return;
        }

        if (!isConnected) {
          isConnected = true;
          io.emit("status_update", {
            ok: true,
            pending: false,
            msg: `ĐÃ KẾT NỐI FACEBOOK FANPAGE LIVE (ID: ${videoId})`
          });
        }

        const list = (json.data || []).reverse();
        for (const item of list) {
          if (seenFbCommentIds.has(item.id)) continue;
          seenFbCommentIds.add(item.id);

          const fromObj = item.from || {};
          const displayName = fromObj.name || "Khách Facebook";
          const uid = fromObj.id ? `fb_${fromObj.id}` : `fb_name_${displayName.toLowerCase()}`;

          processIncomingComment({
            uid,
            displayName,
            uniqueId: "Fanpage",
            text: item.message || "",
            platform: "FB"
          });
        }
      } catch (err) {
        io.emit("status_update", {
          ok: false,
          msg: `Mất kết nối tạm thời tới Facebook: ${err.message}`
        });
      }
    };

    await pollComments();
    fbInterval = setInterval(pollComments, 2000);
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
    seenFbCommentIds.clear();
    commentHistory = [];
    nextStt = 1;
    io.emit("init_state", {
      isConnected,
      currentPlatform,
      currentChannel,
      customers: [],
      comments: [],
      nextStt: 1
    });
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, "0.0.0.0", () => {
  console.log(`Server Multi-LiveSTT (TikTok + Facebook) dang chay tai cong ${PORT}`);
});
