const express = require('express');
const cors = require('cors');
const https = require('https');

const app = express();
app.use(cors({ origin: '*', methods: ['GET', 'POST', 'OPTIONS'], allowedHeaders: ['*'] }));
app.use(express.json({ limit: '1mb' }));

const HOST_DOMAIN = ["soore18", "onrender", "com"].join(".");
const OWNER_MASTER_KEY = "NT-DPLP4QTzPne-n8px9sN6PeHx";

const licensesDB = {
  [OWNER_MASTER_KEY]: {
    code: OWNER_MASTER_KEY,
    role: "owner",
    plan: "ترخيص المالك الدائم",
    expiresAt: null,
    createdAt: Date.now()
  }
};

const rooms = {};

function verifyAndGetRoom(code) {
  const key = String(code || "").trim();
  const lic = licensesDB[key];
  if (!lic) return { error: "❌ رمز الترخيص غير صحيح أو غير مسجل" };
  if (lic.expiresAt && Date.now() > lic.expiresAt) {
    return { error: "⏳ انتهت مدة اشتراكك · يرجى تجديد الرمز من الإدارة" };
  }
  if (!rooms[key]) {
    rooms[key] = {
      license: key,
      role: lic.role,
      plan: lic.plan,
      expiresAt: lic.expiresAt,
      active: false,
      ssid: "",
      isDemo: true,
      amount: 50,
      netProfit: 0,
      wins: 0,
      losses: 0,
      connected: false,
      message: `🟢 متصل بسيرفرك الخاص (${lic.plan})`
    };
  }
  return { room: rooms[key] };
}

// التحقق من الترخيص عند الدخول
app.post('/api/auth', (req, res) => {
  const check = verifyAndGetRoom(req.body?.code);
  if (check.error) return res.status(403).json({ ok: false, message: check.error });
  const { ssid, ...safeRoom } = check.room;
  res.json({ ok: true, isOwner: check.room.role === "owner", room: safeRoom });
});

// غرفة توليد التراخيص (تفتح برمز المالك فقط)
app.post('/api/licenses/generate', (req, res) => {
  const { ownerKey, days } = req.body || {};
  if (String(ownerKey || "").trim() !== OWNER_MASTER_KEY) {
    return res.status(403).json({ ok: false, message: "🚫 غير مصرح · رمز المالك مطلوب" });
  }
  const numDays = Number(days) || 1;
  const chars = "ABCDEFGHJKLMNPQRSTUVWXYZ";
  let prefix = "";
  for (let i = 0; i < 6; i++) prefix += chars[Math.floor(Math.random() * chars.length)];
  const digits = Math.floor(1000 + Math.random() * 9000);
  const newCode = `${prefix}${digits}_${numDays}`;
  const planName = numDays === 1 ? "يوم واحد" : (numDays === 7 ? "أسبوع كامل" : "شهر كامل");
  const expiresAt = Date.now() + numDays * 24 * 60 * 60 * 1000;

  licensesDB[newCode] = {
    code: newCode,
    role: "client",
    plan: planName,
    days: numDays,
    expiresAt,
    createdAt: Date.now()
  };
  verifyAndGetRoom(newCode);

  res.json({ ok: true, code: newCode, plan: planName, expiresAt });
});

// التحكم بالسيرفر الخاص لكل ترخيص بشكل معزول 100%
app.all('/api/control/:license', (req, res) => {
  const check = verifyAndGetRoom(req.params.license);
  if (check.error) return res.status(403).json({ ok: false, expired: true, message: check.error });
  const room = check.room;

  if (req.method === 'POST') {
    const { action, ssid, isDemo, amount, netProfit, wins, losses } = req.body || {};
    if (ssid && ssid.length > 5) room.ssid = ssid;
    if (typeof isDemo === 'boolean') room.isDemo = isDemo;
    if (amount > 0) room.amount = Number(amount);
    if (typeof netProfit === 'number') room.netProfit = netProfit;
    if (typeof wins === 'number') room.wins = wins;
    if (typeof losses === 'number') room.losses = losses;

    if (action === 'start') {
      room.active = true;
      room.connected = true;
      room.message = `🟢 سيرفرك الخاص نشط 24/7 (${room.plan})`;
    } else if (action === 'stop') {
      room.active = false;
      room.connected = false;
      room.message = `⏹ تم إيقاف سيرفرك الخاص مؤقتاً`;
    }
  }
  const { ssid, ...safe } = room;
  res.json({ ok: true, hasSsid: Boolean(room.ssid), ...safe });
});

app.get('/admin', (req, res) => {
  res.json({
    ok: true,
    totalLicenses: Object.keys(licensesDB).length,
    licenses: Object.values(licensesDB).map(l => ({ code: l.code, role: l.role, plan: l.plan, expiresAt: l.expiresAt })),
    rooms: Object.values(rooms).map(r => ({ license: r.license, plan: r.plan, connected: r.connected, netProfit: r.netProfit }))
  });
});

setInterval(() => {
  https.get("https://" + HOST_DOMAIN + "/admin", (res) => res.resume()).on('error', () => {});
}, 7 * 60 * 1000);

const PORT = process.env.PORT || 3000;
app.listen(PORT, () => console.log(`DOLLAR 701 Private Server & License System active on port ${PORT}`));
