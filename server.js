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
      active: false, ssid: "", isDemo: true, amount: 50, duration: 60,
      minAccuracy: 85, minPayout: 80, takeProfit: 500, stopLoss: 200,
      scanMode: "all", selectedPair: "EURUSD_otc",
      demoBalance: null, liveBalance: null,
      netProfit: 0, wins: 0, losses: 0, connected: false,
      ws: null, pingTimer: null, reconnectTimer: null,
      pendingTrade: null, lastTradeMinute: -1
    };
  }
  return { room: rooms[key] };
}
function connectRoomStream(room) {
  if (!room.ssid || room.ssid.length < 10) return;
  if (room.ws && room.ws.readyState === WebSocket.OPEN) return;
  if (room.pingTimer) clearInterval(room.pingTimer);
  if (room.reconnectTimer) clearTimeout(room.reconnectTimer);
  if (room.ws) { try { room.ws.removeAllListeners(); room.ws.terminate(); } catch (e) {} }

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
    room.pingTimer = setInterval(() => {
      if (room.ws && room.ws.readyState === WebSocket.OPEN) room.ws.send("2");
    }, 10000);
  });

  ws.on('message', (data) => {
    const str = data.toString();
    if (!str.startsWith("42")) return;
    try {
      const [event, payload] = JSON.parse(str.slice(2));
      if ((event === "successauth" || event === "balance" || event === "user/info") && payload) {
        if (typeof payload.demoBalance !== "undefined") room.demoBalance = Number(payload.demoBalance);
        if (typeof payload.liveBalance !== "undefined") room.liveBalance = Number(payload.liveBalance);
        if (typeof payload.balance !== "undefined") {
          if (payload.isDemo === 1) room.demoBalance = Number(payload.balance);
          else room.liveBalance = Number(payload.balance);
        }
        ALL_16_PAIRS.forEach((asset, idx) => {
          setTimeout(() => {
            if (room.ws && room.ws.readyState === WebSocket.OPEN) {
              room.ws.send(`42["instruments/update",{"asset":"${asset}","period":60}]`);
            }
          }, idx * 60);
        });
      }
      if (event === "quotes/stream" && Array.isArray(payload)) {
        const [asset, ts, rawP] = payload;
        const price = parseFloat(rawP);
        if (!asset || isNaN(price)) return;
        livePrices[asset] = price;
        const bucket = Math.floor(Number(ts || Date.now() / 1000) / 15) * 15;
        if (!candlesHistory[asset]) candlesHistory[asset] = [];
        const arr = candlesHistory[asset];
        const last = arr[arr.length - 1];
        if (!last || last.time < bucket) {
          arr.push({ time: bucket, open: price, high: price, low: price, close: price });
          if (arr.length > 40) arr.shift();
        } else {
          last.close = price;
          if (price > last.high) last.high = price;
          if (price < last.low) last.low = price;
        }
        analyzeServerStrategy(asset);
      }
    } catch (e) {}
  });

  ws.on('close', () => {
    room.connected = false;
    if (room.ssid) {
      room.reconnectTimer = setTimeout(() => connectRoomStream(room), 3000);
    }
  });
}
function analyzeServerStrategy(asset) {
  const rows = candlesHistory[asset] || [];
  if (rows.length < 10) return;
  const last = rows[rows.length - 1];
  const prev = rows[rows.length - 2];
  const ema5 = rows.slice(-5).reduce((s, c) => s + c.close, 0) / 5;
  const ema14 = rows.slice(-Math.min(14, rows.length)).reduce((s, c) => s + c.close, 0) / Math.min(14, rows.length);
  const diff = (last.close - prev.close) / prev.close;

  if (ema5 > ema14 && last.close > prev.close) {
    const acc = Math.min(97, Math.max(78, Math.round(83 + Math.abs(diff) * 4500)));
    signalsState[asset] = { action: "CALL", accuracy: acc, price: last.close };
  } else if (ema5 < ema14 && last.close < prev.close) {
    const acc = Math.min(97, Math.max(78, Math.round(83 + Math.abs(diff) * 4500)));
    signalsState[asset] = { action: "PUT", accuracy: acc, price: last.close };
  }
}

setInterval(() => {
  const now = new Date();
  const sec = now.getSeconds();
  const minKey = now.getHours() * 60 + now.getMinutes();

  Object.values(rooms).forEach(room => {
    if (!room.active || room.lastTradeMinute === minKey) return;
    if (room.netProfit >= room.takeProfit || room.netProfit <= -room.stopLoss) {
      room.active = false;
      return;
    }
    if (sec === 0 || sec === 1) {
      const pool = (room.scanMode === "single") ? [room.selectedPair] : ALL_16_PAIRS;
      let best = null;
      pool.forEach(asset => {
        const sig = signalsState[asset];
        if (sig && sig.accuracy >= room.minAccuracy) {
          if (!best || sig.accuracy > best.sig.accuracy) best = { asset, sig };
        }
      });
      if (best) {
        room.lastTradeMinute = minKey;
        room.pendingTrade = {
          id: Date.now(),
          asset: best.asset,
          action: best.sig.action.toLowerCase(),
          accuracy: best.sig.accuracy,
          amount: room.amount,
          duration: room.duration,
          isDemo: room.isDemo ? 1 : 0
        };
      }
    }
  });
}, 400);
app.post('/api/auth', (req, res) => {
  const check = verifyAndGetRoom(req.body?.code);
  if (check.error) return res.status(403).json({ ok: false, message: check.error });
  const { ws, pingTimer, reconnectTimer, ssid, ...safeRoom } = check.room;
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
    if (b.ssid && b.ssid.length > 10 && b.ssid !== room.ssid) {
      room.ssid = b.ssid;
      connectRoomStream(room);
    }
    if (typeof b.isDemo === 'boolean') room.isDemo = b.isDemo;
    if (b.amount > 0) room.amount = Number(b.amount);
    if (b.duration > 0) room.duration = Number(b.duration);
    if (b.minAccuracy > 0) room.minAccuracy = Number(b.minAccuracy);
    if (b.takeProfit > 0) room.takeProfit = Number(b.takeProfit);
    if (b.stopLoss > 0) room.stopLoss = Number(b.stopLoss);
    if (b.scanMode) room.scanMode = b.scanMode;
    if (b.selectedPair) room.selectedPair = b.selectedPair;
    if (typeof b.demoBalance === 'number') room.demoBalance = b.demoBalance;
    if (typeof b.liveBalance === 'number') room.liveBalance = b.liveBalance;
    if (typeof b.netProfit === 'number') room.netProfit = b.netProfit;
    if (typeof b.wins === 'number') room.wins = b.wins;
    if (typeof b.losses === 'number') room.losses = b.losses;
    if (b.action === 'start') { room.active = true; connectRoomStream(room); }
    else if (b.action === 'stop') { room.active = false; }
  }

  const tradeToRun = room.pendingTrade;
  room.pendingTrade = null;

  const { ws, pingTimer, reconnectTimer, ssid, ...safe } = room;
  res.json({
    ok: true,
    ...safe,
    prices: livePrices,
    candles: candlesHistory[room.selectedPair] || [],
    signals: signalsState,
    tradeOrder: tradeToRun
  });
});

app.get('/admin', (req, res) => {
  res.json({ ok: true, pairsStreaming: Object.keys(livePrices).length, prices: livePrices });
});

setInterval(() => { https.get("https://" + HOST_DOMAIN + "/admin", (res) => res.resume()).on('error', () => {}); }, 7 * 60 * 1000);
const PORT = process.env.PORT || 3000;
app.listen(PORT, () => console.log(`DOLLAR 701 Cloud Strategy & Stream Server active on port ${PORT}`));
