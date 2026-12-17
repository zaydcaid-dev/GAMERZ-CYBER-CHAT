const express = require('express');
const http = require('http');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');
const Database = require('better-sqlite3');

const PORT = process.env.PORT || 3000;
const DB_PATH = process.env.DB_PATH || path.join(__dirname, 'chat.db');
const ADMIN_KEY = process.env.ADMIN_KEY || '';

/* ---------- Base de données ---------- */
const db = new Database(DB_PATH);
db.pragma('journal_mode = WAL');
db.exec(`
  CREATE TABLE IF NOT EXISTS rooms (
    code TEXT PRIMARY KEY,
    created_at INTEGER NOT NULL
  );
  CREATE TABLE IF NOT EXISTS messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    room TEXT NOT NULL,
    pseudo TEXT NOT NULL,
    text TEXT NOT NULL,
    ts INTEGER NOT NULL
  );
  CREATE INDEX IF NOT EXISTS idx_messages_room ON messages(room, id);
`);

const q = {
  roomExists: db.prepare('SELECT 1 FROM rooms WHERE code = ?'),
  insertRoom: db.prepare('INSERT INTO rooms (code, created_at) VALUES (?, ?)'),
  insertMsg: db.prepare('INSERT INTO messages (room, pseudo, text, ts) VALUES (?, ?, ?, ?)'),
  history: db.prepare('SELECT pseudo, text, ts FROM messages WHERE room = ? ORDER BY id DESC LIMIT 50'),
  oldRooms: db.prepare('SELECT code FROM rooms WHERE created_at < ?'),
  delRoom: db.prepare('DELETE FROM rooms WHERE code = ?'),
  delRoomMsgs: db.prepare('DELETE FROM messages WHERE room = ?')
};

/* ---------- Journal des connexions (en mémoire, effacé au redémarrage) ---------- */
const connLog = [];
const MAX_LOG = 300;

function parseUA(ua) {
  let device = 'PC';
  if (/iPad|Tablet|Android(?!.*Mobile)/i.test(ua)) device = 'Tablette';
  else if (/iPhone|iPod|Android|Mobile/i.test(ua)) device = 'Téléphone';

  let os = 'Inconnu';
  let model = '';
  let m;
  if ((m = ua.match(/iPhone OS (\d+)/))) os = 'iOS ' + m[1];
  else if (/iPad/.test(ua) && (m = ua.match(/CPU OS (\d+)/))) os = 'iPadOS ' + m[1];
  else if ((m = ua.match(/Android ([\d.]+)/))) {
    os = 'Android ' + m[1];
    const mm = ua.match(/Android [\d.]+; ([^;)]+)/);
    if (mm) {
      const name = mm[1].trim();
      if (name && name !== 'K' && !/^Linux/.test(name)) model = name;
    }
  }
  else if (/Windows/.test(ua)) os = 'Windows';
  else if (/Mac OS X/.test(ua)) os = 'macOS';
  else if (/CrOS/.test(ua)) os = 'ChromeOS';
  else if (/Linux/.test(ua)) os = 'Linux';

  let browser = 'Inconnu';
  if (/EdgA?\/|Edg\//.test(ua)) browser = 'Edge';
  else if (/OPR\/|Opera/.test(ua)) browser = 'Opera';
  else if (/Firefox\/|FxiOS/.test(ua)) browser = 'Firefox';
  else if (/CriOS|Chrome\//.test(ua)) browser = 'Chrome';
  else if (/Safari\//.test(ua)) browser = 'Safari';

  return { device, os, model, browser };
}

function esc(s) {
  return String(s == null ? '' : s)
    .replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;').replace(/'/g, '&#39;');
}

/* ---------- Serveur HTTP ---------- */
const app = express();
app.use(express.static(path.join(__dirname, 'public')));
app.get('/health', (req, res) => res.send('ok'));

/* Page privée : /admin?key=TA_CLE (désactivée si ADMIN_KEY n'est pas définie) */
app.get('/admin', (req, res) => {
  res.set('X-Robots-Tag', 'noindex, nofollow');
  res.set('Cache-Control', 'no-store');
  const key = Buffer.from(String(req.query.key || ''));
  const good = Buffer.from(ADMIN_KEY);
  if (!ADMIN_KEY || key.length !== good.length || !crypto.timingSafeEqual(key, good)) {
    return res.status(404).send('Not found');
  }
  const rows = connLog.slice().reverse().map(e => {
    const when = new Date(e.t).toLocaleString('fr-FR', { timeZone: 'Europe/Paris' });
    const dev = e.device + (e.model ? ' (' + e.model + ')' : '');
    return '<tr>' +
      '<td>' + esc(when) + '</td>' +
      '<td><a href="https://ipinfo.io/' + esc(e.ip) + '" target="_blank" rel="noopener noreferrer">' + esc(e.ip) + '</a></td>' +
      '<td>' + esc(dev) + '</td>' +
      '<td>' + esc(e.os) + '</td>' +
      '<td>' + esc(e.browser) + '</td>' +
      '<td>' + esc(e.room || '-') + '</td>' +
      '<td>' + esc(e.pseudo || '-') + '</td>' +
      '<td>' + (e.online ? '🟢' : '⚪') + '</td>' +
      '</tr>';
  }).join('');
  res.send('<!DOCTYPE html><html lang="fr"><head><meta charset="utf-8">' +
    '<meta name="viewport" content="width=device-width, initial-scale=1">' +
    '<meta name="robots" content="noindex, nofollow"><title>Admin</title>' +
    '<style>body{margin:0;padding:14px;background:#05050f;color:#e8faff;font-family:system-ui,sans-serif}' +
    'h1{font-size:18px;color:#00fff0}p{color:#7f8fb0;font-size:13px}' +
    '.w{overflow-x:auto}table{border-collapse:collapse;font-size:13px;white-space:nowrap}' +
    'th,td{padding:7px 10px;border-bottom:1px solid #1d2a4a;text-align:left}th{color:#00b3ff}' +
    'a{color:#b026ff}</style></head><body>' +
    '<h1>Dernières connexions (' + connLog.length + ')</h1>' +
    '<p>Touche une IP pour voir sa ville approximative. Les données sont effacées au redémarrage du serveur.</p>' +
    '<div class="w"><table><tr><th>Heure</th><th>IP</th><th>Appareil</th><th>Système</th><th>Navigateur</th><th>Salon</th><th>Pseudo</th><th>En ligne</th></tr>' +
    rows + '</table></div></body></html>');
});

const server = http.createServer(app);
const wss = new WebSocketServer({ server, maxPayload: 1000000 });

/* ---------- État en mémoire ---------- */
const rooms = new Map();      // code -> Set<ws>
const ipCount = new Map();    // ip -> nombre de connexions

const MAX_CONN_PER_IP = 15;
const MAX_MSG_LEN = 500;
const MAX_IMG_LEN = 350000;
const MAX_AUDIO_LEN = 800000;
const MAX_VOICE = 6;          // personnes max dans le vocal

function send(ws, data) {
  if (ws.readyState === 1) ws.send(JSON.stringify(data));
}

function broadcast(code, data) {
  const set = rooms.get(code);
  if (!set) return;
  const payload = JSON.stringify(data);
  for (const c of set) if (c.readyState === 1) c.send(payload);
}

function userList(code) {
  const set = rooms.get(code);
  return set
    ? [...set].map(c => ({ id: c.id, pseudo: c.pseudo, voice: !!c.voice, muted: !!c.muted }))
    : [];
}

function cleanPseudo(p) {
  return String(p || '').replace(/[\u0000-\u001f<>]/g, '').trim().slice(0, 16);
}

function genCode() {
  for (let i = 0; i < 50; i++) {
    const code = String(Math.floor(10000 + Math.random() * 90000));
    if (!q.roomExists.get(code)) return code;
  }
  return null;
}

/* Limite le nombre d'actions d'un utilisateur sur une période */
function rateLimited(ws, key, max, windowMs) {
  const now = Date.now();
  ws[key] = (ws[key] || []).filter(t => now - t < windowMs);
  if (ws[key].length >= max) return true;
  ws[key].push(now);
  return false;
}

function leave(ws) {
  const code = ws.room;
  if (!code) return;
  const set = rooms.get(code);
  ws.room = null;
  const wasVoice = ws.voice;
  ws.voice = false;
  ws.muted = false;
  if (!set) return;
  set.delete(ws);
  if (set.size === 0) {
    rooms.delete(code);
    return;
  }
  if (wasVoice) broadcast(code, { type: 'vleft', id: ws.id });
  broadcast(code, { type: 'system', text: ws.pseudo + ' a quitté le salon.' });
  broadcast(code, { type: 'users', users: userList(code) });
}

function joinRoom(ws, code, pseudo) {
  leave(ws);
  let set = rooms.get(code);
  if (set) {
    for (const c of set) {
      if (c.pseudo.toLowerCase() === pseudo.toLowerCase()) {
        return send(ws, { type: 'error', code: 'PSEUDO_TAKEN', message: 'Ce pseudo est déjà pris dans ce salon.' });
      }
    }
  } else {
    set = new Set();
    rooms.set(code, set);
  }
  ws.room = code;
  ws.pseudo = pseudo;
  set.add(ws);

  if (ws.entry) {
    ws.entry.room = code;
    ws.entry.pseudo = pseudo;
  }
  console.log('Salon', code, '| pseudo:', pseudo, '| ip:', ws.ip, '|', ws.info ? ws.info.device + ', ' + ws.info.os + ', ' + ws.info.browser : '');

  const history = q.history.all(code).reverse();
  send(ws, { type: 'joined', code, history, you: ws.id });
  broadcast(code, { type: 'system', text: pseudo + ' a rejoint le salon.' });
  broadcast(code, { type: 'users', users: userList(code) });
}

/* ---------- WebSocket ---------- */
wss.on('connection', (ws, req) => {
  const ip = (req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').split(',')[0].trim();
  const n = (ipCount.get(ip) || 0) + 1;
  if (n > MAX_CONN_PER_IP) {
    send(ws, { type: 'error', code: 'TOO_MANY', message: 'Trop de connexions depuis cette adresse.' });
    return ws.close();
  }
  ipCount.set(ip, n);

  const ua = String(req.headers['user-agent'] || '').slice(0, 400);
  ws.ip = ip;
  ws.info = parseUA(ua);
  ws.entry = Object.assign({ t: Date.now(), ip, room: null, pseudo: null, online: true }, ws.info);
  connLog.push(ws.entry);
  if (connLog.length > MAX_LOG) connLog.shift();
  console.log('Connexion', ip, '|', ws.info.device + (ws.info.model ? ' ' + ws.info.model : '') + ', ' + ws.info.os + ', ' + ws.info.browser);

  ws.id = crypto.randomBytes(6).toString('hex');
  ws.isAlive = true;
  ws.room = null;
  ws.pseudo = '';
  ws.voice = false;
  ws.muted = false;
  ws.on('pong', () => { ws.isAlive = true; });

  ws.on('message', raw => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch { return; }
    if (!msg || typeof msg.type !== 'string') return;

    if (msg.type === 'create' || msg.type === 'join') {
      const pseudo = cleanPseudo(msg.pseudo);
      if (pseudo.length < 2) {
        return send(ws, { type: 'error', message: 'Pseudo : 2 caractères minimum.' });
      }
      if (msg.type === 'create') {
        const code = genCode();
        if (!code) return send(ws, { type: 'error', message: 'Impossible de créer un salon pour le moment.' });
        q.insertRoom.run(code, Date.now());
        return joinRoom(ws, code, pseudo);
      }
      const code = String(msg.code || '');
      if (!/^\d{5}$/.test(code)) {
        return send(ws, { type: 'error', message: 'Le code doit faire 5 chiffres.' });
      }
      if (!q.roomExists.get(code)) {
        return send(ws, { type: 'error', message: 'Salon introuvable. Vérifie le code.' });
      }
      return joinRoom(ws, code, pseudo);
    }

    if (msg.type === 'img') {
      if (!ws.room) return;
      const img = String(msg.image || '');
      if (img.length > MAX_IMG_LEN || !/^data:image\/(jpeg|png|webp);base64,[A-Za-z0-9+\/=]+$/.test(img)) {
        return send(ws, { type: 'system', text: 'Image refusée (format ou taille).' });
      }
      if (rateLimited(ws, 'imgStamps', 3, 30000)) {
        return send(ws, { type: 'system', text: 'Maximum 3 images toutes les 30 secondes.' });
      }
      return broadcast(ws.room, { type: 'img', pseudo: ws.pseudo, image: img, ts: Date.now() });
    }

    if (msg.type === 'audio') {
      if (!ws.room) return;
      const audio = String(msg.audio || '');
      if (audio.length > MAX_AUDIO_LEN ||
          !/^data:audio\/(mp4|x-m4a|aac|mpeg|webm|ogg)(;codecs=[^;,]+)?;base64,[A-Za-z0-9+\/=]+$/.test(audio)) {
        return send(ws, { type: 'system', text: 'Message vocal refusé (format ou taille).' });
      }
      if (rateLimited(ws, 'audioStamps', 4, 30000)) {
        return send(ws, { type: 'system', text: 'Maximum 4 messages vocaux toutes les 30 secondes.' });
      }
      const dur = Math.max(0, Math.min(60, Math.round(Number(msg.dur) || 0)));
      return broadcast(ws.room, { type: 'audio', pseudo: ws.pseudo, audio, dur, ts: Date.now() });
    }

    /* ----- Vocal en direct : le serveur sert seulement à relayer les signaux ----- */
    if (msg.type === 'vjoin') {
      if (!ws.room || ws.voice) return;
      if (rateLimited(ws, 'vjoinStamps', 6, 30000)) return;
      const set = rooms.get(ws.room);
      if (!set) return;
      const peers = [...set].filter(c => c !== ws && c.voice).map(c => c.id);
      if (peers.length >= MAX_VOICE - 1) return send(ws, { type: 'vfull' });
      ws.voice = true;
      ws.muted = !!msg.muted;
      send(ws, { type: 'vpeers', peers });
      return broadcast(ws.room, { type: 'users', users: userList(ws.room) });
    }

    if (msg.type === 'vleave') {
      if (!ws.room || !ws.voice) return;
      ws.voice = false;
      ws.muted = false;
      broadcast(ws.room, { type: 'vleft', id: ws.id });
      return broadcast(ws.room, { type: 'users', users: userList(ws.room) });
    }

    if (msg.type === 'vmute') {
      if (!ws.room || !ws.voice) return;
      ws.muted = !!msg.muted;
      return broadcast(ws.room, { type: 'users', users: userList(ws.room) });
    }

    if (msg.type === 'vsignal') {
      if (!ws.room || !ws.voice) return;
      if (rateLimited(ws, 'sigStamps', 300, 10000)) return;
      const set = rooms.get(ws.room);
      const to = String(msg.to || '');
      const data = msg.data;
      if (!set || !data || typeof data !== 'object') return;
      if (JSON.stringify(data).length > 20000) return;
      for (const c of set) {
        if (c.id === to && c.voice) {
          send(c, { type: 'vsignal', from: ws.id, data });
          break;
        }
      }
      return;
    }

    if (msg.type === 'msg') {
      if (!ws.room) return;
      const text = String(msg.text || '').replace(/[\u0000-\u001f]/g, ' ').trim().slice(0, MAX_MSG_LEN);
      if (!text) return;
      if (rateLimited(ws, 'stamps', 5, 6000)) {
        return send(ws, { type: 'system', text: 'Doucement : trop de messages envoyés trop vite.' });
      }
      const ts = Date.now();
      q.insertMsg.run(ws.room, ws.pseudo, text, ts);
      broadcast(ws.room, { type: 'msg', pseudo: ws.pseudo, text, ts });
    }
  });

  ws.on('close', () => {
    leave(ws);
    if (ws.entry) ws.entry.online = false;
    const left = (ipCount.get(ip) || 1) - 1;
    if (left <= 0) ipCount.delete(ip); else ipCount.set(ip, left);
  });

  ws.on('error', () => {});
});

/* Détecte les connexions mortes et garde le serveur éveillé */
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false;
    try { ws.ping(); } catch {}
  }
}, 25000);

/* Supprime les salons de plus de 7 jours qui sont vides */
setInterval(() => {
  const limit = Date.now() - 7 * 24 * 3600 * 1000;
  for (const { code } of q.oldRooms.all(limit)) {
    if (!rooms.has(code)) {
      q.delRoomMsgs.run(code);
      q.delRoom.run(code);
    }
  }
}, 3600 * 1000);

server.listen(PORT, '0.0.0.0', () => console.log('Gamerz Cyber Chat sur le port ' + PORT));
