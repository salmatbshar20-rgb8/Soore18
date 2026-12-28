const express = require('express');
const cors = require('cors');
const WebSocket = require('ws');
const https = require('https');

const app = express();
app.use(cors({ origin: '*' }));
app.use(express.json());

const HOST_DOMAIN = "https://onrender.com";
const QX_DOMAIN = "qxbroker.com";
const QX_WS_ENDPOINT = "wss://ws2." + QX_DOMAIN + "/socket.io/?EIO=3&transport=websocket";
const QX_ORIGIN = "https://" + QX_DOMAIN;

const ALL_16_PAIRS = [
  "USDEGP_otc", "USDARS_otc", "USDBDT_otc", "USDNGN_otc",
  "USDJPY_otc", "USDMXN_otc", "EURJPY_otc", "USDIDR_otc",
  "USDCOP_otc", "USDDZD_otc", "XAGUSD_otc", "USDINR_otc",
  "USDPHP_otc", "EURUSD_otc", "USDPKR_otc", "USDZAR_otc"
];

let state = {
  ok: true,
  healthy: true,
  status: "online",
  active: Boolean(process.env.QUOTEX_SSID),
  running: Boolean(process.env.QUOTEX_SSID),
  ssid: process.env.QUOTEX_SSID || "",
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
  lastHeartbeat: Date.now(),
  reconnectCount: 0,
  pairsCount: ALL_16_PAIRS.length,
  message: "الخادم السحابي الفائق متصل ونشط 24/7"
};

let ws = null;
let pingTimer = null;
let reconnectTimer = null;
let watchdogTimer = null;
const candles = {};
const latestPrices = {};
let pendingOrder = null;

function clearAllTimers() {
  if (pingTimer) { clearInterval(pingTimer); pingTimer = null; }
  if (reconnectTimer) { clearTimeout(reconnectTimer); reconnectTimer = null; }
  if (watchdogTimer) { clearInterval(watchdogTimer); watchdogTimer = null; }
}

function subscribeAllPairs() {
  if (!ws || ws.readyState !== WebSocket.OPEN) return;
  ALL_16_PAIRS.forEach((asset, index) => {
    setTimeout(() => {
      if (ws && ws.readyState === WebSocket.OPEN) {
        ws.send(`42["instruments/update",{"asset":"${asset}","period":60}]`);
      }
    }, index * 90);
  });
}

function startSmartQuotexWS() {
  clearAllTimers();

  if (!state.ssid || !state.active) {
    state.connected = false;
    state.message = state.ssid ? "متوقف يدوياً" : "الخادم السحابي جاهز · بانتظار التفويض";
    return;
  }

  if (ws) {
    try { ws.removeAllListeners(); ws.terminate(); } catch (e) {}
    ws = null;
  }

  ws = new WebSocket(QX_WS_ENDPOINT, {
    headers: {
      "Origin": QX_ORIGIN,
      "User-Agent": "Mozilla/5.0 (Linux; Android 13) AppleWebKit/537.36 Chrome/120.0.0.0 Mobile Safari/537.36"
    },
    handshakeTimeout: 10000
  });

  ws.on('open', () => {
    state.connected = true;
    state.lastHeartbeat = Date.now();
    state.message = "متصل بكويتكس سحابياً 24/7 (16 زوج)";

    ws.send(`42["authorization",{"session":"${state.ssid}","isDemo":${state.isDemo ? 1 : 0},"tournamentId":0}]`);

    // 1. نبضة إبقاء الجلسة حية كل 15 ثانية لمنع انتهاء الجلسة
    pingTimer = setInterval(() => {
      if (ws && ws.readyState === WebSocket.OPEN) {
        ws.send("2");
      }
    }, 15000);

    // 2. حارس المراقبة الذكي: يعيد الاتصال خلال 1.5 ثانية إذا توقفت التكات 20 ثانية
    watchdogTimer = setInterval(() => {
      if (state.active && state.ssid && Date.now() - state.lastHeartbeat > 20000) {
        state.reconnectCount++;
        startSmartQuotexWS();
      }
    }, 8000);
  });

  ws.on('message', (data) => {
    state.lastHeartbeat = Date.now();
    const str = data.toString();
    if (!str.startsWith("42")) return;

    try {
      const [event, payload] = JSON.parse(str.slice(2));

      if (event === "successauth") {
        subscribeAllPairs();
      }

      if (event === "quotes/stream" && Array.isArray(payload)) {
        const [asset, ts, price] = payload;
        const val = parseFloat(price);
        if (!asset || isNaN(val)) return;

        latestPrices[asset] = { price: val, time: Date.now() };
        const min = Math.floor(Number(ts) / 60) * 60;
        if (!candles[asset]) candles[asset] = [];
        const arr = candles[asset];
        const last = arr[arr.length - 1];
        if (!last || last.time < min) {
          arr.push({ time: min, open: val, high: val, low: val, close: val });
          if (arr.length > 40) arr.shift();
        } else {
          last.close = val;
          if (val > last.high) last.high = val;
          if (val < last.low) last.low = val;
        }
      }

      if (event === "orders/closed" && payload) {
        const p = Number(payload.profit || 0);
        state.netProfit = Number((state.netProfit + p).toFixed(2));
        state.profit = state.netProfit;
        if (p > 0) state.wins++;
        else if (p < 0) state.losses++;

        if (state.netProfit <= -Math.abs(state.dailyStopLoss) || state.netProfit >= Math.abs(state.dailyTakeProfit)) {
          state.active = false;
          state.running = false;
          state.message = "توقف تلقائي لبلوغ حد الربح أو وقف الخسارة اليومي";
          clearAllTimers();
          if (ws) try { ws.terminate(); } catch (e) {}
        }
      }
    } catch (e) {}
  });

  ws.on('error', () => {
    state.connected = false;
  });

  ws.on('close', () => {
    clearAllTimers();
    state.connected = false;
    if (state.active && state.ssid) {
      state.reconnectCount++;
      state.message = "إعادة اتصال فورية خلال 1.5 ثانية...";
      reconnectTimer = setTimeout(startSmartQuotexWS, 1500);
    }
  });
}

// 3. محرك التحليل والتنفيذ السحابي الدقيق (التحليل عند 54 والدخول عند 00-01)
setInterval(() => {
  if (!state.active || !state.connected) return;
  const sec = new Date().getSeconds();

  if (sec === 54) {
    let best = null;
    for (const [asset, rows] of Object.entries(candles)) {
      if (rows.length < 10) continue;
      const last = rows[rows.length - 1];
      const prev = rows[rows.length - 2];
      const ema5 = rows.slice(-5).reduce((a, b) => a + b.close, 0) / 5;
      const ema10 = rows.slice(-10).reduce((a, b) => a + b.close, 0) / 10;
      const momentum = Math.abs(last.close - prev.close) / prev.close;

      if (ema5 > ema10 && last.close > prev.close && (!best || momentum > best.momentum)) {
        best = { asset, action: "call", momentum };
      } else if (ema5 < ema10 && last.close < prev.close && (!best || momentum > best.momentum)) {
        best = { asset, action: "put", momentum };
      }
    }
    pendingOrder = best;
  }

  if ((sec === 0 || sec === 1) && pendingOrder && ws && ws.readyState === WebSocket.OPEN) {
    const order = pendingOrder;
    pendingOrder = null;
    ws.send(`42["orders/open",{"asset":"${order.asset}","amount":${state.amount},"time":60,"action":"${order.action}","isDemo":${state.isDemo ? 1 : 0},"requestId":${Date.now()},"optionType":100}]`);
    state.message = `صفقة سحابية: ${order.action.toUpperCase()} على ${order.asset}`;
  }
}, 400);

// 4. جسر الأسعار والشموع المستقرة لمنع وميض الشارت وتقطيع الـ VPN في التطبيق
app.get('/prices', (req, res) => {
  res.status(200).json({
    ok: true,
    connected: state.connected,
    prices: latestPrices,
    candles,
    timestamp: Date.now()
  });
});

// بوابة المزامنة والفحص الشاملة للتطبيق
app.all('*', (req, res) => {
  const body = req.body || {};
  let needRestart = false;

  if (body.ssid && body.ssid !== state.ssid) {
    state.ssid = body.ssid;
    state.active = true;
    state.running = true;
    needRestart = true;
  }
  if (typeof body.isDemo === 'boolean' && body.isDemo !== state.isDemo) {
    state.isDemo = body.isDemo;
    state.accountType = body.isDemo ? "demo" : "real";
    needRestart = true;
  }
  if (body.accountType) {
    const demoFlag = String(body.accountType).toLowerCase() === "demo";
    if (demoFlag !== state.isDemo) {
      state.isDemo = demoFlag;
      state.accountType = demoFlag ? "demo" : "real";
      needRestart = true;
    }
  }
  if (body.amount && Number(body.amount) > 0) {
    state.amount = Number(body.amount);
  }
  if (typeof body.active === 'boolean') {
    state.active = body.active;
    state.running = body.active;
  }

  if (state.active && state.ssid && (!state.connected || needRestart)) {
    startSmartQuotexWS();
  } else if (!state.active && ws) {
    clearAllTimers();
    try { ws.terminate(); } catch (e) {}
    state.connected = false;
  }

  res.status(200).json({ ...state, ok: true, status: "ok", healthy: true });
});

// 5. منع السكون 24/7: نبضة ذاتية خارجية كل 8 دقائق
setInterval(() => {
  https.get("https://" + HOST_DOMAIN + "/prices", (res) => res.resume()).on('error', () => {});
}, 8 * 60 * 1000);

const PORT = process.env.PORT || 3000;
app.listen(PORT, () => {
  console.log(`DOLLAR 701 Ultra Cloud Server 24/7 active on port ${PORT}`);
  if (state.ssid) startSmartQuotexWS();
});
