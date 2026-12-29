const express = require('express');
const cors = require('cors');
const WebSocket = require('ws');
const https = require('https');

const app = express();
app.use(cors({ origin: '*', methods: ['GET', 'POST', 'OPTIONS'], allowedHeaders: ['*'] }));
app.use(express.json({ limit: '2mb' }));

const HOST_DOMAIN = ["soore18", "onrender", "com"].join(".");
const QX_DOMAIN = ["qxbroker", "com"].join(".");
const QX_WS_ENDPOINT = "wss://ws2." + QX_DOMAIN + "/socket.io/?EIO=3&transport=websocket";
const QX_ORIGIN = "https://" + QX_DOMAIN;
const UNIFIED_UA = "Mozilla/5.0 (Linux; Android 14; SM-S928B) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Mobile Safari/537.36";

const OWNER_MASTER_KEY = "NT-DPLP4QTzPne-n8px9sN6PeHx";
const ALL_16_PAIRS = [
  "EURUSD_otc", "USDJPY_otc", "EURJPY_otc", "XAGUSD_otc",
  "USDEGP_otc", "USDARS_otc", "USDBDT_otc", "USDNGN_otc",
  "USDMXN_otc", "USDIDR_otc", "USDCOP_otc", "USDDZD_otc",
  "USDINR_otc", "USDPHP_otc", "USDPKR_otc", "USDZAR_otc"
];

const licensesDB = {
  [OWNER_MASTER_KEY]: { code: OWNER_MASTER_KEY, role: "owner", plan: "ترخيص المالك الدائم", expiresAt: null }
};

const rooms = {};
const livePrices = {};
const candlesHistory = {};
const signalsState = {};

function verifyAndGetRoom(code) {
  const key = String(code || "").trim();
  const lic = licensesDB[key];
  if (!lic) return { error: "❌ رمز الترخيص غير صحيح" };
  if (lic.expiresAt && Date.now() > lic.expiresAt) return { error: "⏳ انتهت مدة اشتراكك" };
  if (!rooms[key]) {
    rooms[key] = {
      license: key, role: lic.role, plan: lic.plan, expiresAt: lic.expiresAt,
      active: false, ssid: "", fullCookies: "", localStorageData: "", userAgent: UNIFIED_UA,
      isDemo: true, amount: 50, duration: 60, minAccuracy: 85, takeProfit: 500, stopLoss: 200,
      scanMode: "all", selectedPair: "EURUSD_otc",
      demoBalance: null, liveBalance: null,
      netProfit: 0, wins: 0, losses: 0, connected: false, authenticated: false,
      ws: null, pingTimer: null, reconnectTimer: null, lastTradeMinute: -1, lastError: ""
    };
  }
  return { room: rooms[key] };
}

function connectRoomStream(room) {
  if ((!room.ssid || room.ssid.length < 10) && (!room.fullCookies || room.fullCookies.length < 10)) return;
  if (room.ws && room.ws.readyState === WebSocket.OPEN) return;
  if (room.pingTimer) clearInterval(room.pingTimer);
  if (room.reconnectTimer) clearTimeout(room.reconnectTimer);
  if (room.ws) { try { room.ws.removeAllListeners(); room.ws.terminate(); } catch (e) {} }

  const cookieStr = (room.fullCookies && room.fullCookies.length > 10)
    ? (room.fullCookies.includes("ssid=") ? room.fullCookies : `${room.fullCookies}; ssid=${room.ssid}`)
    : `ssid=${room.ssid}`;

  const ws = new WebSocket(QX_WS_ENDPOINT, {
    headers: {
      "Origin": QX_ORIGIN,
      "User-Agent": room.userAgent || UNIFIED_UA,
      "Cookie": cookieStr,
      "Accept-Language": "ar,en-US;q=0.9,en;q=0.8"
    },
    handshakeTimeout: 12000,
    perMessageDeflate: false
  });
  room.ws = ws;

  ws.on('open', () => {
    room.connected = true;
    room.lastError = "";
    if (room.ssid) {
      ws.send(`42["authorization",{"session":"${room.ssid}","isDemo":${room.isDemo ? 1 : 0},"tournamentId":0}]`);
    }
    room.pingTimer = setInterval(() => {
      if (room.ws && room.ws.readyState === WebSocket.OPEN) room.ws.send("2");
    }, 15000);
  });
  ws.on('message', (data) => {
    const str = data.toString();
    if (!str.startsWith("42")) return;
    try {
      const parsed = JSON.parse(str.slice(2));
      const event = parsed[0];
      const payload = parsed[1];

      if (payload && typeof payload === "object" && !Array.isArray(payload)) {
        if (payload.demoBalance !== undefined) room.demoBalance = Number(payload.demoBalance);
        if (payload.demo_balance !== undefined) room.demoBalance = Number(payload.demo_balance);
        if (payload.liveBalance !== undefined) room.liveBalance = Number(payload.liveBalance);
        if (payload.realBalance !== undefined) room.liveBalance = Number(payload.realBalance);
        if (payload.balance !== undefined) {
          if (room.isDemo) room.demoBalance = Number(payload.balance);
          else room.liveBalance = Number(payload.balance);
        }
        if (event === "successauth") {
          room.authenticated = true;
          ALL_16_PAIRS.forEach((asset, idx) => {
            setTimeout(() => {
              if (room.ws && room.ws.readyState === WebSocket.OPEN) {
                room.ws.send(`42["instruments/update",{"asset":"${asset}","period":60}]`);
              }
            }, idx * 60);
          });
        }
      }

      if ((event === "s_orders/close" || event === "orders/close") && payload) {
        const deals = Array.isArray(payload.deals) ? payload.deals : [payload];
        deals.forEach(d => {
          const profit = Number(d.profit || 0);
          room.netProfit = Number((room.netProfit + profit).toFixed(2));
          if (profit > 0) room.wins++; else if (profit < 0) room.losses++;
        });
      }

      if (Array.isArray(parsed) && typeof parsed[0] === "string" && parsed[0].includes("_otc") && !isNaN(parseFloat(parsed[2]))) {
        const asset = parsed[0];
        const price = parseFloat(parsed[2]);
        livePrices[asset] = price;
        const bucket = Math.floor(Number(parsed[1] || Date.now() / 1000) / 15) * 15;
        if (!candlesHistory[asset]) candlesHistory[asset] = [];
        const arr = candlesHistory[asset];
        const last = arr[arr.length - 1];
        if (!last || last.time < bucket) {
          arr.push({ time: bucket, open: price, high: price, low: price, close: price });
          while (arr.length > 30) arr.shift();
        } else {
          last.close = price;
          if (price > last.high) last.high = price;
          if (price < last.low) last.low = price;
        }
      }
    } catch (e) {}
  });

  ws.on('error', (err) => { room.lastError = err.message || "WS Error"; });
  ws.on('close', (code) => {
    room.connected = false;
    room.authenticated = false;
    room.lastError = `Closed (${code})`;
    if (room.ssid || room.fullCookies) {
      room.reconnectTimer = setTimeout(() => connectRoomStream(room), 3000);
    }
  });
}

function executeCloudOrder(room, asset, action, amount, duration) {
  if (!room.ws || room.ws.readyState !== WebSocket.OPEN) return false;
  const pkt = `42["orders/open",{"asset":"${asset}","amount":${Number(amount)},"time":${Number(duration)},"action":"${action}","isDemo":${room.isDemo ? 1 : 0},"tournamentId":0}]`;
  room.ws.send(pkt);
  return true;
}

app.post('/api/auth', (req, res) => {
  const check = verifyAndGetRoom(req.body?.code);
  if (check.error) return res.status(403).json({ ok: false, message: check.error });
  const { ws, pingTimer, reconnectTimer, ssid, fullCookies, localStorageData, ...safeRoom } = check.room;
  res.json({ ok: true, isOwner: check.room.role === "owner", room: safeRoom });
});

app.post('/api/licenses/generate', (req, res) => {
  const { ownerKey, days } = req.body || {};
  if (String(ownerKey || "").trim() !== OWNER_MASTER_KEY) return res.status(403).json({ ok: false, message: "🚫 غير مصرح" });
  const numDays = Number(days) || 1;
  const chars = "ABCDEFGHJKLMNPQRSTUVWXYZ";
  let prefix = "";
  for (let i = 0; i < 6; i++) prefix += chars[Math.floor(Math.random() * chars.length)];
  const newCode = `${prefix}${Math.floor(1000 + Math.random() * 9000)}_${numDays}`;
  const planName = numDays === 1 ? "يوم واحد" : (numDays === 7 ? "أسبوع كامل" : "شهر كامل");
  const expiresAt = Date.now() + numDays * 24 * 60 * 60 * 1000;
  licensesDB[newCode] = { code: newCode, role: "client", plan: planName, expiresAt };
  verifyAndGetRoom(newCode);
  res.json({ ok: true, code: newCode, plan: planName, expiresAt });
});

app.all('/api/control/:license', (req, res) => {
  const check = verifyAndGetRoom(req.params.license);
  if (check.error) return res.status(403).json({ ok: false, expired: true, message: check.error });
  const room = check.room;

  if (req.method === 'POST') {
    const b = req.body || {};
    let shouldReconnect = false;
    if (b.ssid && b.ssid.length > 10 && b.ssid !== room.ssid) { room.ssid = b.ssid; shouldReconnect = true; }
    if (b.fullCookies && b.fullCookies.length > 10 && b.fullCookies !== room.fullCookies) { room.fullCookies = b.fullCookies; shouldReconnect = true; }
    if (b.localStorage) room.localStorageData = b.localStorage;
    if (b.userAgent) room.userAgent = b.userAgent;
    if (typeof b.isDemo === 'boolean') room.isDemo = b.isDemo;
    if (b.amount > 0) room.amount = Number(b.amount);
    if (b.duration > 0) room.duration = Number(b.duration);
    if (b.selectedPair) room.selectedPair = b.selectedPair;
    if (b.action === 'start') { room.active = true; shouldReconnect = true; }
    if (b.action === 'stop') { room.active = false; }
    if (b.action === 'test_order') {
      executeCloudOrder(room, b.asset || room.selectedPair, b.direction || "call", b.amount || room.amount, b.duration || 60);
    }
    if (shouldReconnect) connectRoomStream(room);
  }

  const { ws, pingTimer, reconnectTimer, ssid, fullCookies, localStorageData, ...safe } = room;
  res.json({ ok: true, ...safe, prices: livePrices, candles: candlesHistory[room.selectedPair] || [] });
});

app.get('/admin', (req, res) => {
  res.json({
    ok: true,
    rooms: Object.values(rooms).map(r => ({
      license: r.license, connected: r.connected, authenticated: r.authenticated,
      demoBalance: r.demoBalance, liveBalance: r.liveBalance, lastError: r.lastError
    }))
  });
});

setInterval(() => { https.get("https://" + HOST_DOMAIN + "/admin", (res) => res.resume()).on('error', () => {}); }, 7 * 60 * 1000);
const PORT = process.env.PORT || 3000;
app.listen(PORT, () => console.log(`DOLLAR 701 Unified Session Server running on ${PORT}`));
