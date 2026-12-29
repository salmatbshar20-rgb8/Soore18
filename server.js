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

function getRoom(licenseKey) {
  const key = String(licenseKey || "bshar").toLowerCase().trim();
  if (!ALLOWED_LICENSES.includes(key)) return null;
  if (!rooms[key]) {
    const envSsid = key === "bshar" ? String(process.env.QUOTEX_SSID || "").trim() : "";
    rooms[key] = {
      license: key,
      active: false,
      ssid: envSsid,
      isDemo: true,
      amount: 50,
      netProfit: 0,
      wins: 0,
      losses: 0,
      connected: false,
      authenticated: false,
      lastHeartbeat: Date.now(),
      message: `متوقف · جاهز للتشغيل · ترخيص (${key})`,
      ws: null,
      pingTimer: null,
      reconnectTimer: null,
      authTimeoutTimer: null,
      pendingOrder: null
    };
  }
  return rooms[key];
}

function stopRoom(room, msg) {
  room.active = false;
  room.authenticated = false;
  if (room.pingTimer) { clearInterval(room.pingTimer); room.pingTimer = null; }
  if (room.reconnectTimer) { clearTimeout(room.reconnectTimer); room.reconnectTimer = null; }
  if (room.authTimeoutTimer) { clearTimeout(room.authTimeoutTimer); room.authTimeoutTimer = null; }
  if (room.ws) {
    try { room.ws.removeAllListeners(); room.ws.terminate(); } catch (e) {}
    room.ws = null;
  }
  room.connected = false;
  if (msg) room.message = msg;
}

function startRoom(room) {
  stopRoom(room, "⚡ جاري تأسيس الاتصال السحابي فائق السرعة...");
  if (!room.ssid || room.ssid.length < 15) {
    room.message = "❌ خطأ: مفتاح الجلسة (SSID) قصير أو غير مكتمل";
    return;
  }
  room.active = true;

  const ws = new WebSocket(QX_WS_ENDPOINT, {
    headers: {
      "Origin": QX_ORIGIN,
      "User-Agent": "Mozilla/5.0 (Linux; Android 14; SM-S928B) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Mobile Safari/537.36",
      "Accept-Language": "en-US,en;q=0.9,ar;q=0.8",
      "Cache-Control": "no-cache",
      "Pragma": "no-cache",
      "Cookie": `ssid=${room.ssid}`
    },
    handshakeTimeout: 10000,
    perMessageDeflate: false
  });
  room.ws = ws;

  ws.on('open', () => {
    room.connected = true;
    room.lastHeartbeat = Date.now();
    room.message = "🔑 تم فتح القناة · جاري توثيق الجلسة...";
    ws.send(`42["authorization",{"session":"${room.ssid}","isDemo":${room.isDemo ? 1 : 0},"tournamentId":0}]`);

    room.authTimeoutTimer = setTimeout(() => {
      if (room.active && !room.authenticated) {
        stopRoom(room, "⚠️ انتهت مهلة التوثيق: مفتاح الجلسة (SSID) منتهي الصلاحية أو غير صالح");
      }
    }, 8000);

    room.pingTimer = setInterval(() => {
      if (room.ws && room.ws.readyState === WebSocket.OPEN) room.ws.send("2");
    }, 10000);
  });

  ws.on('unexpected-response', (req, res) => {
    stopRoom(room, `🚫 حظر حماية (كود ${res.statusCode}) · السيرفر محجوب من Cloudflare`);
  });

  ws.on('error', (err) => {
    room.connected = false;
    room.message = `❌ خطأ في الشبكة: ${err.message}`;
  });

  ws.on('message', (data) => {
    room.lastHeartbeat = Date.now();
    const str = data.toString();
    if (!str.startsWith("42")) return;
    try {
      const [event, payload] = JSON.parse(str.slice(2));
      if (event === "successauth") {
        room.authenticated = true;
        if (room.authTimeoutTimer) { clearTimeout(room.authTimeoutTimer); room.authTimeoutTimer = null; }
        room.message = `🟢 متصل ويعمل بقوة 24/7 · ترخيص (${room.license})`;
        ALL_16_PAIRS.forEach((asset, idx) => {
          setTimeout(() => {
            if (room.ws && room.ws.readyState === WebSocket.OPEN) {
              room.ws.send(`42["instruments/update",{"asset":"${asset}","period":60}]`);
            }
          }, idx * 50);
        });
      }
      if (event === "error" || event === "failauth") {
        stopRoom(room, "❌ مفتاح الجلسة (SSID) منتهي الصلاحية · استخرج مفتاحاً جديداً");
      }
      if (event === "quotes/stream" && Array.isArray(payload)) {
        const [asset, ts, price] = payload;
        const val = parseFloat(price);
        if (!asset || isNaN(val)) return;
        globalPrices[asset] = { price: val, time: Date.now() };
        const min = Math.floor(Number(ts) / 60) * 60;
        if (!globalCandles[asset]) globalCandles[asset] = [];
        const arr = globalCandles[asset];
        const last = arr[arr.length - 1];
        if (!last || last.time < min) {
          arr.push({ time: min, open: val, high: val, low: val, close: val });
          if (arr.length > 60) arr.shift();
        } else {
          last.close = val;
          if (val > last.high) last.high = val;
          if (val < last.low) last.low = val;
        }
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
    if (room.active && !room.authenticated) {
      stopRoom(room, `❌ الجلسة مرفوضة أو منتهية (كود ${code}) · جدّد مفتاح SSID`);
    } else if (room.active && room.ssid) {
      room.message = `🔄 انقطع الاتصال مؤقتاً (كود ${code}) · إعادة ربط فورية...`;
      room.reconnectTimer = setTimeout(() => startRoom(room), 1500);
    }
  });
}

setInterval(() => {
  const sec = new Date().getSeconds();
  Object.values(rooms).forEach(room => {
    if (!room.active || !room.connected || !room.authenticated) return;
    if (sec === 54) {
      let best = null;
      for (const [asset, rows] of Object.entries(globalCandles)) {
        if (rows.length < 15) continue;
        const last = rows[rows.length - 1], prev = rows[rows.length - 2];
        const ema5 = rows.slice(-5).reduce((a, b) => a + b.close, 0) / 5;
        const ema14 = rows.slice(-14).reduce((a, b) => a + b.close, 0) / 14;
        const momentum = Math.abs(last.close - prev.close) / prev.close;
        if (ema5 > ema14 && last.close > prev.close && (!best || momentum > best.momentum)) best = { asset, action: "call", momentum };
        else if (ema5 < ema14 && last.close < prev.close && (!best || momentum > best.momentum)) best = { asset, action: "put", momentum };
      }
      room.pendingOrder = best;
    }
    if ((sec === 0 || sec === 1) && room.pendingOrder && room.ws && room.ws.readyState === WebSocket.OPEN) {
      const order = room.pendingOrder;
      room.pendingOrder = null;
      room.ws.send(`42["orders/open",{"asset":"${order.asset}","amount":${room.amount},"time":60,"action":"${order.action}","isDemo":${room.isDemo ? 1 : 0},"requestId":${Date.now()},"optionType":100}]`);
      room.message = `⚡ صفقة منفذة: ${order.action.toUpperCase()} على ${order.asset} ($${room.amount})`;
    }
  });
}, 350);

app.all('/api/control/:license', (req, res) => {
  const room = getRoom(req.params.license);
  if (!room) return res.status(403).json({ ok: false, message: "ترخيص غير صالح" });
  if (req.method === 'POST') {
    const { action, ssid, isDemo, amount } = req.body || {};
    if (ssid && ssid.length > 5) room.ssid = ssid.trim();
    if (typeof isDemo === 'boolean') room.isDemo = isDemo;
    if (amount > 0) room.amount = Number(amount);
    if (action === 'start') startRoom(room);
    else if (action === 'stop') stopRoom(room, "⏹ متوقف يدوياً · يمكنك الآن فتح المنصة بأمان");
  }
  const { ws, pingTimer, reconnectTimer, authTimeoutTimer, pendingOrder, ssid, ...safe } = room;
  res.json({ ok: true, ...safe });
});

app.get('/admin', (req, res) => {
  res.json({ ok: true, rooms: Object.values(rooms).map(r => ({ license: r.license, connected: r.connected, authenticated: r.authenticated, wins: r.wins, losses: r.losses, netProfit: r.netProfit, message: r.message })) });
});

setInterval(() => {
  https.get("https://" + HOST_DOMAIN + "/admin", (res) => res.resume()).on('error', () => {});
}, 7 * 60 * 1000);

const PORT = process.env.PORT || 3000;
app.listen(PORT, () => console.log(`DOLLAR 701 VIP Pro Server active on port ${PORT}`));
