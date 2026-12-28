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
    rooms[key] = {
      license: key,
      ok: true,
      healthy: true,
      status: "online",
      active: key === "bshar" && Boolean(process.env.QUOTEX_SSID),
      running: key === "bshar" && Boolean(process.env.QUOTEX_SSID),
      ssid: key === "bshar" ? (process.env.QUOTEX_SSID || "") : "",
      isDemo: true,
      accountType: "demo",
      amount: 50,
      dailyStopLoss: 150,
      dailyTakeProfit: 300,
      netProfit: 0,
      profit: 0,
      wins: 0,
      losses: 0,
      connected: false,
      phoneOnline: false,
      lastPhonePing: 0,
      lastHeartbeat: Date.now(),
      reconnectCount: 0,
      pairsCount: ALL_16_PAIRS.length,
      message: `خادم الأمير السحابي نشط 24/7 · ترخيص (${key})`,
      ws: null,
      pingTimer: null,
      reconnectTimer: null,
      pendingOrder: null
    };
  }
  return rooms[key];
}

function disconnectRoomWS(room, reasonMsg) {
  if (room.pingTimer) { clearInterval(room.pingTimer); room.pingTimer = null; }
  if (room.reconnectTimer) { clearTimeout(room.reconnectTimer); room.reconnectTimer = null; }
  if (room.ws) {
    try { room.ws.removeAllListeners(); room.ws.terminate(); } catch (e) {}
    room.ws = null;
  }
  room.connected = false;
  if (reasonMsg) room.message = reasonMsg;
}

function connectRoomWS(room) {
  // منع التصادم: لا يفتح السيرفر جلسة WebSocket طالما الهاتف متصل بالمنصة حالياً
  if (room.phoneOnline && Date.now() - room.lastPhonePing < 18000) {
    disconnectRoomWS(room, `وضع الاستعداد · المنصة نشطة على هاتفك (منع تصادم الجلسات)`);
    return;
  }

  disconnectRoomWS(room);
  if (!room.ssid || !room.active) return;

  const ws = new WebSocket(QX_WS_ENDPOINT, {
    headers: { "Origin": QX_ORIGIN, "User-Agent": "Mozilla/5.0 (Linux; Android 13) AppleWebKit/537.36 Chrome/120.0.0.0 Mobile Safari/537.36" },
    handshakeTimeout: 8000,
    perMessageDeflate: false
  });
  room.ws = ws;

  ws.on('open', () => {
    room.connected = true;
    room.lastHeartbeat = Date.now();
    room.message = `السيرفر يستلم التداول السحابي 24/7 · ترخيص (${room.license})`;
    ws.send(`42["authorization",{"session":"${room.ssid}","isDemo":${room.isDemo ? 1 : 0},"tournamentId":0}]`);
    room.pingTimer = setInterval(() => {
      if (room.ws && room.ws.readyState === WebSocket.OPEN) room.ws.send("2");
    }, 12000);
  });

  ws.on('message', (data) => {
    room.lastHeartbeat = Date.now();
    const str = data.toString();
    if (!str.startsWith("42")) return;
    try {
      const [event, payload] = JSON.parse(str.slice(2));
      if (event === "successauth") {
        ALL_16_PAIRS.forEach((asset, idx) => {
          setTimeout(() => {
            if (room.ws && room.ws.readyState === WebSocket.OPEN) {
              room.ws.send(`42["instruments/update",{"asset":"${asset}","period":60}]`);
            }
          }, idx * 60);
        });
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
          if (arr.length > 45) arr.shift();
        } else {
          last.close = val;
          if (val > last.high) last.high = val;
          if (val < last.low) last.low = val;
        }
      }
      if (event === "orders/closed" && payload) {
        const p = Number(payload.profit || 0);
        room.netProfit = Number((room.netProfit + p).toFixed(2));
        room.profit = room.netProfit;
        if (p > 0) room.wins++; else if (p < 0) room.losses++;
      }
    } catch (e) {}
  });

  ws.on('close', () => {
    room.connected = false;
    if (room.active && room.ssid && (!room.phoneOnline || Date.now() - room.lastPhonePing >= 18000)) {
      room.reconnectCount++;
      room.reconnectTimer = setTimeout(() => connectRoomWS(room), 1500);
    }
  });
}

// مراقب الاستلام التلقائي (Auto-Takeover): يراقب كل 4 ثوانٍ إذا أغلق الهاتف ليستلم الجلسة فوراً
setInterval(() => {
  Object.values(rooms).forEach(room => {
    if (room.phoneOnline && Date.now() - room.lastPhonePing > 18000) {
      room.phoneOnline = false;
      if (room.active && room.ssid && !room.connected) {
        connectRoomWS(room);
      }
    }
  });
}, 4000);

// محرك التداول السحابي عند إغلاق الهاتف
setInterval(() => {
  const sec = new Date().getSeconds();
  Object.values(rooms).forEach(room => {
    if (!room.active || !room.connected) return;
    if (sec === 54) {
      let best = null;
      for (const [asset, rows] of Object.entries(globalCandles)) {
        if (rows.length < 10) continue;
        const last = rows[rows.length - 1], prev = rows[rows.length - 2];
        const ema5 = rows.slice(-5).reduce((a, b) => a + b.close, 0) / 5;
        const ema10 = rows.slice(-10).reduce((a, b) => a + b.close, 0) / 10;
        const momentum = Math.abs(last.close - prev.close) / prev.close;
        if (ema5 > ema10 && last.close > prev.close && (!best || momentum > best.momentum)) best = { asset, action: "call", momentum };
        else if (ema5 < ema10 && last.close < prev.close && (!best || momentum > best.momentum)) best = { asset, action: "put", momentum };
      }
      room.pendingOrder = best;
    }
    if ((sec === 0 || sec === 1) && room.pendingOrder && room.ws && room.ws.readyState === WebSocket.OPEN) {
      const order = room.pendingOrder;
      room.pendingOrder = null;
      room.ws.send(`42["orders/open",{"asset":"${order.asset}","amount":${room.amount},"time":60,"action":"${order.action}","isDemo":${room.isDemo ? 1 : 0},"requestId":${Date.now()},"optionType":100}]`);
      room.message = `صفقة سحابية (${room.license}): ${order.action.toUpperCase()} على ${order.asset}`;
    }
  });
}, 350);

app.get('/admin', (req, res) => {
  const list = Object.values(rooms).map(r => ({
    license: r.license,
    phoneOnline: r.phoneOnline,
    cloudConnected: r.connected,
    active: r.active,
    netProfit: r.netProfit,
    wins: r.wins,
    losses: r.losses,
    message: r.message
  }));
  res.json({ ok: true, allowedLicenses: ALLOWED_LICENSES, activeRooms: list });
});

app.get(['/prices', '/u/:license/prices'], (req, res) => {
  res.set('Cache-Control', 'no-store');
  res.status(200).json({ ok: true, prices: globalPrices, candles: globalCandles, timestamp: Date.now() });
});

app.all('*', (req, res) => {
  const match = req.path.match(/^\/u\/([^\/]+)/);
  const license = match ? match[1] : (req.query.key || "bshar");
  const room = getRoom(license);
  if (!room) return res.status(403).json({ ok: false, error: "ترخيص غير صالح" });

  const body = req.body || {};
  // تحديث نبضة الهاتف لمنع التصادم أثناء فتح المنصة على الهاتف
  if (req.method === 'POST' || body.ping || body.ssid || body.quotexConnected) {
    room.phoneOnline = true;
    room.lastPhonePing = Date.now();
    if (room.connected) {
      disconnectRoomWS(room, `وضع الاستعداد · المنصة نشطة على هاتفك (منع تصادم الجلسات)`);
    }
  }

  if (body.ssid && body.ssid !== room.ssid) {
    room.ssid = String(body.ssid).trim();
    room.active = true;
    room.running = true;
  }
  if (typeof body.isDemo === 'boolean') {
    room.isDemo = body.isDemo;
    room.accountType = body.isDemo ? "demo" : "real";
  }
  if (body.amount && Number(body.amount) > 0) room.amount = Number(body.amount);
  if (typeof body.active === 'boolean') {
    room.active = body.active;
    room.running = body.active;
  }

  const { ws, pingTimer, reconnectTimer, pendingOrder, ssid, ...safeState } = room;
  res.status(200).json({ ...safeState, ok: true, status: "ok", healthy: true, serverTime: Date.now() });
});

setInterval(() => {
  https.get("https://" + HOST_DOMAIN + "/admin", (res) => res.resume()).on('error', () => {});
}, 7 * 60 * 1000);

const PORT = process.env.PORT || 3000;
app.listen(PORT, () => {
  console.log(`DOLLAR 701 Anti-Collision Cloud Server ready on port ${PORT}`);
});
