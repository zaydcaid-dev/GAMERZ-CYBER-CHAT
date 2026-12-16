const express = require('express');
const http = require('http');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');
const Database = require('better-sqlite3');

const PORT = process.env.PORT || 3000;
const DB_PATH = process.env.DB_PATH || path.join(__dirname, 'chat.db');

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

/* ---------- Serveur HTTP ---------- */
const app = express();
app.use(express.static(path.join(__dirname, 'public')));
app.get('/health', (req, res) => res.send('ok'));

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
