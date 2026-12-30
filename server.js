const express = require('express');
const cors = require('cors');
const https = require('https');

const app = express();
app.use(cors({
  origin: '*',
  methods: ['GET', 'POST', 'PUT', 'DELETE', 'OPTIONS'],
  allowedHeaders: ['*']
}));
app.use(express.json({ limit: '1mb' }));

const HOST_DOMAIN = ["soore18", "onrender", "com"].join(".");
const KEEP_ALIVE_URL = "https://" + HOST_DOMAIN + "/health";

let liveMonitorData = {
  connected: true,
  online: true,
  active: true,
  isDemo: true,
  amount: 50,
  netProfit: 0,
  wins: 0,
  losses: 0,
  lastHeartbeat: Date.now()
};

app.all('*', (req, res) => {
  if (req.method === 'POST' && req.body && typeof req.body === 'object') {
    liveMonitorData = {
      ...liveMonitorData,
      ...req.body,
      connected: true,
      online: true,
      lastHeartbeat: Date.now()
    };
  }
  res.status(200).json({
    ok: true,
    status: "online",
    connected: true,
    online: true,
    active: true,
    message: "الخادم السحابي متصل ومستقر 24/7",
    data: liveMonitorData,
    ...liveMonitorData
  });
});

// نبض ذاتي كل 5 دقائق لمنع خادم Render من الدخول في وضع السكون نهائياً
setInterval(() => {
  https.get(KEEP_ALIVE_URL, (r) => r.resume()).on('error', () => {});
}, 5 * 60 * 1000);

const PORT = process.env.PORT || 3000;
app.listen(PORT, () => {
  console.log(`ASTRA MX Keep-Alive Cloud Monitor active 24/7 on port ${PORT}`);
});
