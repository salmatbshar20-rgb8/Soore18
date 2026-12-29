
const express = require('express');
const cors = require('cors');
const WebSocket = require('ws');
const https = require('https');

const app = express();
app.use(cors({ origin: '*', methods: ['GET', 'POST', 'OPTIONS'], allowedHeaders: ['*'] }));
app.use(express.json({ limit: '1mb' }));

const HOST_DOMAIN = ["soore18", "onrender", "com"].join(".");
const QX_DOMAIN = ["qxbroker", "com"].join(".");
const QX_WS_ENDPOINT = "wss://ws2." + QX_DOMAIN + "/socket.io/?EIO=3&transport=websocket";
const QX_ORIGIN = "https://" + QX_DOMAIN;

const ALLOWED_LICENSES = ["bshar", "vip1", "vip2", "vip3"];
const ALL_16_PAIRS = [
  "USDEGP_otc", "USDARS_otc", "USDBDT_otc", "USDNGN_otc",
  "USDJPY_otc", "USDMXN_otc", "EURJPY_otc", "USDIDR_otc",
  "USDCOP_otc", "USDDZD_otc", "XAGUSD_otc", "USDINR_otc",
  "USDPHP_otc", "EURUSD_otc", "USDPKR_otc", "USDZAR_otc"
];

const rooms = {};
const globalPrices = {};
const globalCandles = {};

function cleanSsid(raw) {
  let s = String(raw || "").trim();
  if (s.includes('"')) s = s.split('"')[0];
  return s.replace(/[^a-zA-Z0-9_\-]/g, "");
}

function getRoom(licenseKey) {
  const key = String(licenseKey || "bshar").toLowerCase().trim();
  if (!ALLOWED_LICENSES.includes(key)) return null;
  if (!rooms[key]) {
    rooms[key] = {
      license: key, active: false, ssid: "", isDemo: true, amount: 50,
      netProfit: 0, wins: 0, losses: 0, connected: false, authenticated: false,
      message: `متوقف · افتح المنصة داخل التطبيق لالتقاط الجلسة`,
      ws: null, pingTimer: null, reconnectTimer: null, authTimeoutTimer: null
    };
  }
  return rooms[key];
}

function stopRoom(room, msg) {
  room.active = false; room.authenticated = false;
  if (room.pingTimer) { clearInterval(room.pingTimer); room.pingTimer = null; }
  if (room.reconnectTimer) { clearTimeout(room.reconnectTimer); room.reconnectTimer = null; }
  if (room.authTimeoutTimer) { clearTimeout(room.authTimeoutTimer); room.authTimeoutTimer = null; }
  if (room.ws) { try { room.ws.removeAllListeners(); room.ws.terminate(); } catch (e) {} room.ws = null; }
  room.connected = false;
  if (msg) room.message = msg;
}

function startRoom(room) {
  stopRoom(room, "⚡ جاري الاتصال بالمنصة وتوثيق الجلسة...");
  if (!room.ssid || room.ssid.length < 10) {
    room.message = "❌ بانتظار تسجيل الدخول في المنصة داخل التطبيق";
    return;
  }
  room.active = true;
  const ws = new WebSocket(QX_WS_ENDPOINT, {
    headers: {
      "Origin": QX_ORIGIN,
      "User-Agent": "Mozilla/5.0 (Linux; Android 14; SM-S928B) AppleWebKit/537.36 Chrome/131.0.0.0 Mobile Safari/537.36",
      "Cookie": `ssid=${room.ssid}`
    },
    handshakeTimeout: 10000, perMessageDeflate: false
  });
  room.ws = ws;

  ws.on('open', () => {
    room.connected = true;
    ws.send(`42["authorization",{"session":"${room.ssid}","isDemo":${room.isDemo ? 1 : 0},"tournamentId":0}]`);
    room.authTimeoutTimer = setTimeout(() => {
      if (room.active && !room.authenticated) stopRoom(room, "⚠️ انتهت مهلة التوثيق · أعد فتح المنصة في التطبيق");
    }, 8000);
    room.pingTimer = setInterval(() => {
      if (room.ws && room.ws.readyState === WebSocket.OPEN) room.ws.send("2");
    }, 10000);
  });

  ws.on('unexpected-response', (req, res) => {
    stopRoom(room, `🚫 حظر Cloudflare (كود ${res.statusCode}) · استخدم زر صفقة الاختبار عبر المتصفح الداخلي`);
  });

  ws.on('message', (data) => {
    const str = data.toString();
    if (!str.startsWith("42")) return;
    try {
      const [event, payload] = JSON.parse(str.slice(2));
      if (event === "successauth") {
        room.authenticated = true;
        if (room.authTimeoutTimer) { clearTimeout(room.authTimeoutTimer); room.authTimeoutTimer = null; }
        room.message = `🟢 متصل بنجاح 24/7 · جاهز لدخول الصفقات (${room.license})`;
        ALL_16_PAIRS.forEach((asset, idx) => {
          setTimeout(() => {
            if (room.ws && room.ws.readyState === WebSocket.OPEN) {
              room.ws.send(`42["instruments/update",{"asset":"${asset}","period":60}]`);
            }
          }, idx * 50);
        });
      }
      if (event === "error" || event === "failauth") {
        stopRoom(room, "❌ مفتاح الجلسة منتهي · سجّل الدخول مجدداً داخل التطبيق");
      }
      if (event === "orders/closed" && payload) {
        const p = Number(payload.profit || 0);
        room.netProfit = Number((room.netProfit + p).toFixed(2));
        if (p > 0) room.wins++; else if (p < 0) room.losses++;
      }
    } catch (e) {}
  });

  ws.on('close', (code) => {
    room.connected = false;
    if (room.active && room.authenticated) {
      room.reconnectTimer = setTimeout(() => startRoom(room), 2000);
    }
  });
}

app.post('/api/test-order/:license', (req, res) => {
  const room = getRoom(req.params.license);
  if (!room) return res.status(403).json({ ok: false });
  if (!room.ws || room.ws.readyState !== WebSocket.OPEN || !room.authenticated) {
    return res.json({ ok: false, message: "⚠️ السيرفر غير متصل بالجلسة بعد · اضغط تشغيل أولاً أو نفّذ الاختبار عبر المتصفح الداخلي" });
  }
  const orderPacket = `42["orders/open",{"asset":"EURUSD_otc","amount":${room.amount},"time":60,"action":"call","isDemo":${room.isDemo ? 1 : 0},"requestId":${Date.now()},"optionType":100}]`;
  room.ws.send(orderPacket);
  room.message = `🧪 تم إرسال صفقة اختبار: صعود (CALL) على EURUSD_otc بمبلغ $${room.amount}`;
  res.json({ ok: true, message: room.message });
});

app.all('/api/control/:license', (req, res) => {
  const room = getRoom(req.params.license);
  if (!room) return res.status(403).json({ ok: false });
  if (req.method === 'POST') {
    const { action, ssid, isDemo, amount } = req.body || {};
    if (ssid) room.ssid = cleanSsid(ssid);
    if (typeof isDemo === 'boolean') room.isDemo = isDemo;
    if (amount > 0) room.amount = Number(amount);
    if (action === 'start') startRoom(room);
    else if (action === 'stop') stopRoom(room, "⏹ متوقف يدوياً");
  }
  const { ws, pingTimer, reconnectTimer, authTimeoutTimer, ssid, ...safe } = room;
  res.json({ ok: true, hasSsid: Boolean(room.ssid), ...safe });
});

app.get('/admin', (req, res) => {
  res.json({ ok: true, rooms: Object.values(rooms).map(r => ({ license: r.license, connected: r.connected, authenticated: r.authenticated, message: r.message })) });
});

setInterval(() => { https.get("https://" + HOST_DOMAIN + "/admin", (res) => res.resume()).on('error', () => {}); }, 7 * 60 * 1000);
const PORT = process.env.PORT || 3000;
app.listen(PORT, () => console.log(`DOLLAR 701 Hybrid Server ready on port ${PORT}`));
