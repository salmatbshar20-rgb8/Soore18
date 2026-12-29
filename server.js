const express = require('express');
const cors = require('cors');
const WebSocket = require('ws');
const https = require('https');
const fs = require('fs');
const path = require('path');

const app = express();
app.use(cors({ origin: '*', methods: ['GET', 'POST', 'OPTIONS'], allowedHeaders: ['*'] }));
app.use(express.json({ limit: '5mb' }));

// ================= الإعدادات والثوابت =================
const HOST_DOMAIN = ["soore18", "onrender", "com"].join(".");
const QX_DOMAIN = ["qxbroker", "com"].join(".");
const QX_WS_ENDPOINT = "wss://ws2." + QX_DOMAIN + "/socket.io/?EIO=3&transport=websocket";
const QX_ORIGIN = "https://" + QX_DOMAIN;
const UNIFIED_UA = "Mozilla/5.0 (Linux; Android 14; SM-S928B) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Mobile Safari/537.36";

const OWNER_MASTER_KEY = "NT-DPLP4QTzPne-n8px9sN6PeHx";
const DB_FILE = path.join(__dirname, 'licenses_backup.json');

const ALL_16_PAIRS = [
  "EURUSD_otc", "USDJPY_otc", "EURJPY_otc", "XAGUSD_otc",
  "USDEGP_otc", "USDARS_otc", "USDBDT_otc", "USDNGN_otc",
  "USDMXN_otc", "USDIDR_otc", "USDCOP_otc", "USDDZD_otc",
  "USDINR_otc", "USDPHP_otc", "USDPKR_otc", "USDZAR_otc"
];

// ================= قاعدة بيانات التراخيص المستمرة =================
let licensesDB = {
  [OWNER_MASTER_KEY]: { code: OWNER_MASTER_KEY, role: "owner", plan: "ترخيص المالك الدائم", expiresAt: null }
};

function loadLicenses() {
  try {
    if (fs.existsSync(DB_FILE)) {
      const saved = JSON.parse(fs.readFileSync(DB_FILE, 'utf8'));
      licensesDB = { ...licensesDB, ...saved };
    }
  } catch (e) {
    console.error("Error loading licenses:", e.message);
  }
}

function saveLicenses() {
  try {
    fs.writeFileSync(DB_FILE, JSON.stringify(licensesDB, null, 2), 'utf8');
  } catch (e) {
    console.error("Error saving licenses:", e.message);
  }
}

loadLicenses();

// ================= إدارة الغرف والأسعار =================
const rooms = {};
const livePrices = {};
const candlesHistory = {};

function cleanSessionString(raw) {
  if (!raw) return "";
  let s = String(raw).trim();
  try {
    if (s.includes('%')) s = decodeURIComponent(s);
  } catch (e) {}
  return s.replace(/^["']+|["']+$/g, '').trim();
}

function verifyAndGetRoom(code) {
  const key = String(code || "").trim();
  const lic = licensesDB[key];
  if (!lic) return { error: "❌ رمز الترخيص غير صحيح" };
  if (lic.expiresAt && Date.now() > lic.expiresAt) return { error: "⏳ انتهت مدة اشتراكك" };

  if (!rooms[key]) {
    rooms[key] = {
      license: key,
      role: lic.role,
      plan: lic.plan,
      expiresAt: lic.expiresAt,
      active: false,
      ssid: "",
      fullCookies: "",
      localStorageData: "",
      userAgent: UNIFIED_UA,
      isDemo: true,
      amount: 50,
      duration: 60,
      minAccuracy: 85,
      takeProfit: 500,
      stopLoss: 200,
      scanMode: "all",
      selectedPair: "EURUSD_otc",
      demoBalance: null,
      liveBalance: null,
      netProfit: 0,
      wins: 0,
      losses: 0,
      connected: false,
      authenticated: false,
      reconnectAttempts: 0,
      lastPong: 0,
      ws: null,
      pingTimer: null,
      reconnectTimer: null,
      lastError: ""
    };
  }
  return { room: rooms[key] };
}

// ================= محرك الاتصال المستمر (WebSocket Engine) =================
function cleanupRoomTimers(room) {
  if (room.pingTimer) {
    clearInterval(room.pingTimer);
    room.pingTimer = null;
  }
  if (room.reconnectTimer) {
    clearTimeout(room.reconnectTimer);
    room.reconnectTimer = null;
  }
}

function connectRoomStream(room) {
  const cleanSsid = cleanSessionString(room.ssid);
  const hasCookies = room.fullCookies && room.fullCookies.length > 10;

  if (cleanSsid.length < 10 && !hasCookies) {
    room.lastError = "بانتظار بيانات الجلسة (SSID / Cookies)";
    return;
  }

  if (room.ws && (room.ws.readyState === WebSocket.OPEN || room.ws.readyState === WebSocket.CONNECTING)) {
    return;
  }

  cleanupRoomTimers(room);

  if (room.ws) {
    try {
      room.ws.removeAllListeners();
      room.ws.terminate();
    } catch (e) {}
    room.ws = null;
  }

  let cookieHeader = "";
  if (hasCookies) {
    cookieHeader = room.fullCookies.includes("ssid=")
      ? room.fullCookies
      : `${room.fullCookies}; ssid=${cleanSsid}`;
  } else {
    cookieHeader = `ssid=${cleanSsid}`;
  }

  let ws;
  try {
    ws = new WebSocket(QX_WS_ENDPOINT, {
      headers: {
        "Origin": QX_ORIGIN,
        "User-Agent": room.userAgent || UNIFIED_UA,
        "Cookie": cookieHeader,
        "Accept-Language": "ar,en-US;q=0.9,en;q=0.8",
        "Cache-Control": "no-cache",
        "Pragma": "no-cache"
      },
      handshakeTimeout: 15000,
      perMessageDeflate: false
    });
  } catch (err) {
    room.lastError = `Init Error: ${err.message}`;
    scheduleReconnect(room);
    return;
  }

  room.ws = ws;

  ws.on('open', () => {
    room.connected = true;
    room.lastError = "";
    room.lastPong = Date.now();

    room.pingTimer = setInterval(() => {
      if (!room.ws || room.ws.readyState !== WebSocket.OPEN) return;
      if (Date.now() - room.lastPong > 40000) {
        room.lastError = "Timeout - Reconnecting...";
        try { room.ws.terminate(); } catch (e) {}
        return;
      }
      ws.send("2");
    }, 12000);
  });

  ws.on('message', (data) => {
    room.lastPong = Date.now();
    const str = data.toString();

    if (str === "2") {
      if (ws.readyState === WebSocket.OPEN) ws.send("3");
      return;
    }

    if (str === "3") {
      return;
    }

    if (str.startsWith("40")) {
      if (cleanSsid && ws.readyState === WebSocket.OPEN) {
        const authPayload = ["authorization", {
          session: cleanSsid,
          isDemo: room.isDemo ? 1 : 0,
          tournamentId: 0
        }];
        ws.send("42" + JSON.stringify(authPayload));
      }
      return;
    }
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
          room.reconnectAttempts = 0;
          room.lastError = "";

          ALL_16_PAIRS.forEach((asset, idx) => {
            setTimeout(() => {
              if (room.ws && room.ws.readyState === WebSocket.OPEN) {
                room.ws.send("42" + JSON.stringify(["instruments/update", { asset, period: 60 }]));
              }
            }, idx * 80);
          });
        }
      }

      if ((event === "s_orders/close" || event === "orders/close") && payload) {
        const deals = Array.isArray(payload.deals) ? payload.deals : [payload];
        deals.forEach(d => {
          const profit = Number(d.profit || 0);
          room.netProfit = Number((room.netProfit + profit).toFixed(2));
          if (profit > 0) room.wins++;
          else if (profit < 0) room.losses++;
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

  ws.on('error', (err) => {
    room.lastError = err.message || "WS Connection Error";
  });

  ws.on('close', (code) => {
    room.connected = false;
    room.authenticated = false;
    if (!room.lastError) room.lastError = `Disconnected (${code})`;
    cleanupRoomTimers(room);
    scheduleReconnect(room);
  });
}

function scheduleReconnect(room) {
  if (!room.ssid && !room.fullCookies) return;
  if (room.reconnectTimer) clearTimeout(room.reconnectTimer);

  const delay = Math.min(2000 * Math.pow(1.5, room.reconnectAttempts), 25000);
  room.reconnectAttempts++;

  room.reconnectTimer = setTimeout(() => {
    connectRoomStream(room);
  }, delay);
}

function executeCloudOrder(room, asset, action, amount, duration) {
  if (!room.ws || room.ws.readyState !== WebSocket.OPEN || !room.authenticated) return false;
  const pkt = ["orders/open", {
    asset: String(asset),
    amount: Number(amount),
    time: Number(duration),
    action: String(action),
    isDemo: room.isDemo ? 1 : 0,
    tournamentId: 0
  }];
  room.ws.send("42" + JSON.stringify(pkt));
  return true;
}

// ================= مسارات API =================
app.get('/', (req, res) => {
  res.json({ status: "online", service: "DOLLAR 701 Persistent Server", uptime: Math.floor(process.uptime()) });
});

app.post('/api/auth', (req, res) => {
  const check = verifyAndGetRoom(req.body?.code);
  if (check.error) return res.status(403).json({ ok: false, message: check.error });
  const { ws, pingTimer, reconnectTimer, ssid, fullCookies, localStorageData, ...safeRoom } = check.room;
  res.json({ ok: true, isOwner: check.room.role === "owner", room: safeRoom });
});

app.post('/api/licenses/generate', (req, res) => {
  const { ownerKey, days } = req.body || {};
  if (String(ownerKey || "").trim() !== OWNER_MASTER_KEY) {
    return res.status(403).json({ ok: false, message: "🚫 غير مصرح" });
  }
  const numDays = Number(days) || 1;
  const chars = "ABCDEFGHJKLMNPQRSTUVWXYZ";
  let prefix = "";
  for (let i = 0; i < 6; i++) prefix += chars[Math.floor(Math.random() * chars.length)];
  const newCode = `${prefix}${Math.floor(1000 + Math.random() * 9000)}_${numDays}`;
  const planName = numDays === 1 ? "يوم واحد" : (numDays === 7 ? "أسبوع كامل" : "شهر كامل");
  const expiresAt = Date.now() + numDays * 24 * 60 * 60 * 1000;

  licensesDB[newCode] = { code: newCode, role: "client", plan: planName, expiresAt };
  saveLicenses();
  verifyAndGetRoom(newCode);

  res.json({ ok: true, code: newCode, plan: planName, expiresAt });
});

app.all('/api/control/:license', (req, res) => {
  const check = verifyAndGetRoom(req.params.license);
  if (check.error) return res.status(403).json({ ok: false, expired: true, message: check.error });
  const room = check.room;

  if (req.method === 'POST') {
    const b = req.body || {};
    let forceReconnect = false;

    if (b.ssid && b.ssid.length > 10 && cleanSessionString(b.ssid) !== cleanSessionString(room.ssid)) {
      room.ssid = cleanSessionString(b.ssid);
      forceReconnect = true;
    }
    if (b.fullCookies && b.fullCookies.length > 10 && b.fullCookies !== room.fullCookies) {
      room.fullCookies = b.fullCookies;
      forceReconnect = true;
    }
    if (b.localStorage) room.localStorageData = b.localStorage;
    if (b.userAgent) room.userAgent = b.userAgent;

    if (typeof b.isDemo === 'boolean' && b.isDemo !== room.isDemo) {
      room.isDemo = b.isDemo;
      if (room.ws && room.ws.readyState === WebSocket.OPEN && room.ssid) {
        room.ws.send("42" + JSON.stringify(["authorization", {
          session: cleanSessionString(room.ssid),
          isDemo: room.isDemo ? 1 : 0,
          tournamentId: 0
        }]));
      }
    }

    if (b.amount > 0) room.amount = Number(b.amount);
    if (b.duration > 0) room.duration = Number(b.duration);
    if (b.selectedPair) room.selectedPair = b.selectedPair;

    if (b.action === 'start') {
      room.active = true;
      forceReconnect = true;
    }
    if (b.action === 'stop') {
      room.active = false;
    }
    if (b.action === 'test_order') {
      const sent = executeCloudOrder(
        room,
        b.asset || room.selectedPair,
        b.direction || "call",
        b.amount || room.amount,
        b.duration || 60
      );
      if (!sent) room.lastError = "فشل إرسال الصفقة: الاتصال غير موثق بعد";
    }

    if (forceReconnect) {
      room.reconnectAttempts = 0;
      if (room.ws) {
        try { room.ws.removeAllListeners(); room.ws.terminate(); } catch (e) {}
        room.ws = null;
      }
      connectRoomStream(room);
    }
  }

  const { ws, pingTimer, reconnectTimer, ssid, fullCookies, localStorageData, ...safe } = room;
  res.json({
    ok: true,
    ...safe,
    prices: livePrices,
    candles: candlesHistory[room.selectedPair] || []
  });
});

app.get('/admin', (req, res) => {
  res.json({
    ok: true,
    uptime: Math.floor(process.uptime()),
    rooms: Object.values(rooms).map(r => ({
      license: r.license,
      connected: r.connected,
      authenticated: r.authenticated,
      reconnectAttempts: r.reconnectAttempts,
      demoBalance: r.demoBalance,
      liveBalance: r.liveBalance,
      lastError: r.lastError
    }))
  });
});

// نبض ذاتي كل 5 دقائق لإبقاء سيرفر Render نشطاً
setInterval(() => {
  https.get("https://" + HOST_DOMAIN + "/admin", (res) => res.resume()).on('error', () => {});
}, 5 * 60 * 1000);

process.on('uncaughtException', (err) => console.error('Uncaught Exception:', err.message));
process.on('unhandledRejection', (reason) => console.error('Unhandled Rejection:', reason));

const PORT = process.env.PORT || 3000;
app.listen(PORT, () => console.log(`DOLLAR 701 Persistent Server running on port ${PORT}`));
