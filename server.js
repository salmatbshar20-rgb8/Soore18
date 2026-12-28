const express = require('express');
const cors = require('cors');
const WebSocket = require('ws');

const app = express();
app.use(cors({ origin: '*' }));
app.use(express.json());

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
  active: false,
  running: false,
  ssid: process.env.QUOTEX_SSID || "",
  isDemo: true,
  accountType: "demo",
  amount: 50,
  dailyStopLoss: 100,
  dailyTakeProfit: 200,
  netProfit: 0,
  profit: 0,
  wins: 0,
  losses: 0,
  connected: false,
  pairsCount: 16,
  message: "الخادم السحابي متصل ونشط 24/7"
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
    state.message = "متصل بكويتكس سحابياً 24/7";
    ws.send(`42["authorization",{"session":"${state.ssid}","isDemo":${state.isDemo ? 1 : 0},"tournamentId":0}]`);
    setInterval(() => { if (ws && ws.readyState === 1) ws.send("2"); }, 20000);
  });

  ws.on('message', (data) => {
    const str = data.toString();
    if (!str.startsWith("42")) return;
    try {
      const [event, payload] = JSON.parse(str.slice(2));
      if (event === "successauth") {
        ALL_16_PAIRS.forEach(asset => ws.send(`42["instruments/update",{"asset":"${asset}","period":60}]`));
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
        state.profit = state.netProfit;
        if (p > 0) state.wins++; else if (p < 0) state.losses++;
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

app.all('*', (req, res) => {
  const body = req.body || {};
  if (body.ssid) state.ssid = body.ssid;
  if (typeof body.isDemo === 'boolean') state.isDemo = body.isDemo;
  if (body.accountType) { state.accountType = body.accountType; state.isDemo = body.accountType === "demo"; }
  if (body.amount) state.amount = Number(body.amount);
  if (typeof body.active === 'boolean') { state.active = body.active; state.running = body.active; }

  if (state.active && state.ssid && !state.connected) startQuotexWS();
  res.status(200).json({ ...state, ok: true, status: "ok", healthy: true });
});

app.listen(process.env.PORT || 3000, () => console.log("Universal Cloud Server Ready"));
