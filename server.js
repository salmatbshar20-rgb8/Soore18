const express = require('express');
const cors = require('cors');
const WebSocket = require('ws');

const app = express();
app.use(cors());
app.use(express.json());

// قائمة الـ 16 زوج المطلوبة بالضبط
const ALL_16_PAIRS = [
  "USDEGP_otc",
  "USDARS_otc",
  "USDBDT_otc",
  "USDNGN_otc",
  "USDJPY_otc",
  "USDMXN_otc",
  "EURJPY_otc",
  "USDIDR_otc",
  "USDCOP_otc",
  "USDDZD_otc",
  "XAGUSD_otc", // Silver (OTC)
  "USDINR_otc",
  "USDPHP_otc",
  "EURUSD_otc",
  "USDPKR_otc",
  "USDZAR_otc"
];

let state = {
  active: false,
  ssid: process.env.QUOTEX_SSID || "",
  isDemo: true,
  amount: 4,
  dailyStopLoss: 40,
  dailyTakeProfit: 80,
  netProfit: 0,
  wins: 0,
  losses: 0,
  connected: false,
  pairsCount: ALL_16_PAIRS.length,
  message: "السيرفر السحابي جاهز ومتصل بالـ 16 زوج"
};

let ws = null;
const candles = {};
let pendingOrder = null;

function startQuotexWS() {
  if (!state.ssid || !state.active) return;
  if (ws) { try { ws.terminate(); } catch (e) {} }

  ws = new WebSocket("wss://https://qxbroker.com", {
    headers: { "Origin": "https://qxbroker.com", "User-Agent": "Mozilla/5.0" }
  });

  ws.on('open', () => {
    state.connected = true;
    state.message = "متصل بكويتكس سحابياً 24/7 (16 زوج)";
    ws.send(`42["authorization",{"session":"${state.ssid}","isDemo":${state.isDemo ? 1 : 0},"tournamentId":0}]`);
    setInterval(() => { if (ws && ws.readyState === 1) ws.send("2"); }, 20000);
  });

  ws.on('message', (data) => {
    const str = data.toString();
    if (!str.startsWith("42")) return;
    try {
      const [event, payload] = JSON.parse(str.slice(2));
      if (event === "successauth") {
        // الاشتراك بالـ 16 زوج دفعة واحدة
        ALL_16_PAIRS.forEach(asset => {
          ws.send(`42["instruments/update",{"asset":"${asset}","period":60}]`);
        });
      }
      if (event === "quotes/stream" && Array.isArray(payload)) {
        const [asset, ts, price] = payload;
        const min = Math.floor(ts / 60) * 60;
        if (!candles[asset]) candles[asset] = [];
        const arr = candles[asset], last = arr[arr.length - 1];
        if (!last || last.time < min) {
          arr.push({ time: min, open: price, high: price, low: price, close: price });
          if (arr.length > 30) arr.shift();
        } else {
          last.close = price;
          if (price > last.high) last.high = price;
          if (price < last.low) last.low = price;
        }
      }
      if (event === "orders/closed" && payload) {
        const p = Number(payload.profit || 0);
        state.netProfit += p;
        if (p > 0) state.wins++; else if (p < 0) state.losses++;
        if (state.netProfit <= -state.dailyStopLoss || state.netProfit >= state.dailyTakeProfit) {
          state.active = false;
          state.message = "توقف تلقائي لبلوغ حد الربح أو الخسارة اليومي";
        }
      }
    } catch (e) {}
  });

  ws.on('close', () => {
    state.connected = false;
    if (state.active) setTimeout(startQuotexWS, 4000);
  });
}

setInterval(() => {
  if (!state.active || !state.connected) return;
  const sec = new Date().getSeconds();
  if (sec === 54) {
    let pick = null;
    for (const [asset, rows] of Object.entries(candles)) {
      if (rows.length < 10) continue;
      const last = rows[rows.length - 1], prev = rows[rows.length - 2];
      const ema5 = rows.slice(-5).reduce((a, b) => a + b.close, 0) / 5;
      const ema10 = rows.slice(-10).reduce((a, b) => a + b.close, 0) / 10;
      if (ema5 > ema10 && last.close > prev.close) pick = { asset, action: "call" };
      if (ema5 < ema10 && last.close < prev.close) pick = { asset, action: "put" };
    }
    pendingOrder = pick;
  }
  if ((sec === 0 || sec === 1) && pendingOrder && ws?.readyState === 1) {
    const order = pendingOrder;
    pendingOrder = null;
    ws.send(`42["orders/open",{"asset":"${order.asset}","amount":${state.amount},"time":60,"action":"${order.action}","isDemo":${state.isDemo ? 1 : 0},"requestId":${Date.now()},"optionType":100}]`);
    state.message = `صفقة: ${order.action.toUpperCase()} على ${order.asset}`;
  }
}, 500);

app.post(['/sync', '/sync-session', '/'], (req, res) => {
  const { ssid, isDemo, amount, active } = req.body || {};
  if (ssid) state.ssid = ssid;
  if (typeof isDemo === 'boolean') state.isDemo = isDemo;
  if (amount) state.amount = Number(amount);
  if (typeof active === 'boolean') state.active = active;
  if (state.active && state.ssid) startQuotexWS();
  else if (!state.active && ws) ws.terminate();
  res.json({ ok: true, state });
});

app.get(['/status', '/'], (req, res) => res.json(state));

app.listen(process.env.PORT || 3000, () => console.log("Cloud Server Ready with 16 Pairs"));
