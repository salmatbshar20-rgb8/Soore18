function startRoom(room) {
  stopRoom(room, "جاري الاتصال بالمنصة...");
  if (!room.ssid || room.ssid.length < 10) {
    room.message = "خطأ: مفتاح الجلسة (SSID) قصير أو غير صالح";
    return;
  }
  room.active = true;

  const ws = new WebSocket(QX_WS_ENDPOINT, {
    headers: {
      "Origin": QX_ORIGIN,
      "User-Agent": "Mozilla/5.0 (Linux; Android 13; SM-S918B) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Mobile Safari/537.36",
      "Accept-Language": "ar,en-US;q=0.9,en;q=0.8",
      "Cookie": `ssid=${room.ssid}`
    },
    handshakeTimeout: 10000,
    perMessageDeflate: false
  });
  room.ws = ws;

  ws.on('open', () => {
    room.connected = true;
    room.lastHeartbeat = Date.now();
    room.message = `متصل ويعمل سحابياً 24/7 · ترخيص (${room.license})`;
    ws.send(`42["authorization",{"session":"${room.ssid}","isDemo":${room.isDemo ? 1 : 0},"tournamentId":0}]`);
    room.pingTimer = setInterval(() => {
      if (room.ws && room.ws.readyState === WebSocket.OPEN) room.ws.send("2");
    }, 12000);
  });

  ws.on('error', (err) => {
    room.connected = false;
    room.message = `خطأ اتصال السيرفر: ${err.message}`;
  });

  ws.on('unexpected-response', (req, res) => {
    room.connected = false;
    room.active = false;
    room.message = `حظر من المنصة (كود ${res.statusCode}) · السيرفر السحابي محجوب`;
  });

  ws.on('message', (data) => {
    room.lastHeartbeat = Date.now();
    const str = data.toString();
    if (!str.startsWith("42")) return;
    try {
      const [event, payload] = JSON.parse(str.slice(2));
      if (event === "successauth") {
        room.message = `تم توثيق الجلسة بنجاح 24/7 · ترخيص (${room.license})`;
        ALL_16_PAIRS.forEach((asset, idx) => {
          setTimeout(() => {
            if (room.ws && room.ws.readyState === WebSocket.OPEN) {
              room.ws.send(`42["instruments/update",{"asset":"${asset}","period":60}]`);
            }
          }, idx * 60);
        });
      }
      if (event === "error" || event === "failauth") {
        room.active = false;
        room.connected = false;
        room.message = `فشل المصادقة: مفتاح الجلسة (SSID) منتهي أو خاطئ`;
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
    if (room.active && room.ssid) {
      room.message = `انقطع الاتصال (كود ${code}) · جاري إعادة المحاولة...`;
      room.reconnectTimer = setTimeout(() => startRoom(room), 3000);
    }
  });
}
