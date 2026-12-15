const express = require('express');
const http = require('http');
const { WebSocketServer } = require('ws');
const Database = require('better-sqlite3');

const db = new Database(process.env.DB_PATH || 'chat.db');
db.pragma('journal_mode = WAL');
db.exec(`CREATE TABLE IF NOT EXISTS rooms(code TEXT PRIMARY KEY, created INTEGER);
CREATE TABLE IF NOT EXISTS messages(id INTEGER PRIMARY KEY AUTOINCREMENT, room TEXT, nick TEXT, text TEXT, ts INTEGER);
CREATE INDEX IF NOT EXISTS idx_room ON messages(room, id);`);
const q = {
  has: db.prepare('SELECT 1 FROM rooms WHERE code=?'),
  add: db.prepare('INSERT INTO rooms VALUES(?,?)'),
  ins: db.prepare('INSERT INTO messages(room,nick,text,ts) VALUES(?,?,?,?)'),
  hist: db.prepare('SELECT nick,text,ts FROM messages WHERE room=? ORDER BY id DESC LIMIT 50'),
};

const app = express();
app.set('trust proxy', 1);
const path = require('path'), fs = require('fs');
const page = [path.join(__dirname, 'public', 'index.html'), path.join(__dirname, 'index.html')].find(fs.existsSync);
app.get('/', (req, res) => page ? res.sendFile(page) : res.status(404).send('index.html introuvable'));

// Anti-saturation : création de salons limitée par IP
const created = new Map();
app.post('/api/create', (req, res) => {
  const now = Date.now(), list = (created.get(req.ip) || []).filter(t => now - t < 3600e3);
  if (list.length >= 10) return res.status(429).json({ error: 'Trop de salons créés. Réessaie plus tard.' });
  let code, tries = 0;
  do { code = String(10000 + Math.floor(Math.random() * 90000)); } while (q.has.get(code) && ++tries < 200);
  if (tries >= 200) return res.status(503).json({ error: 'Aucun code disponible.' });
  q.add.run(code, now);
  list.push(now); created.set(req.ip, list);
  res.json({ code });
});
app.get('/api/room/:code', (req, res) => res.json({ exists: !!q.has.get(req.params.code) }));

const server = http.createServer(app);
const wss = new WebSocketServer({ server, maxPayload: 2048 });
const rooms = new Map(); // code -> Set<ws>

const BAD = /\b(connard|salope|encul[eé]|nique ta|pute)\b/gi;
const clean = s => String(s || '').replace(/[\u0000-\u001f<>]/g, '').trim();
const send = (ws, o) => ws.readyState === 1 && ws.send(JSON.stringify(o));
const users = code => [...(rooms.get(code) || [])].map(w => w.nick);
const bcast = (code, o) => (rooms.get(code) || new Set()).forEach(w => send(w, o));
const pushUsers = code => bcast(code, { t: 'users', users: users(code) });
const nickTaken = (code, nick, me) => [...(rooms.get(code) || [])].some(w => w !== me && w.nick.toLowerCase() === nick.toLowerCase());

function leave(ws) {
  const set = rooms.get(ws.room);
  if (!set || !set.delete(ws)) return;
  if (!set.size) rooms.delete(ws.room);
  bcast(ws.room, { t: 'sys', text: `${ws.nick} a quitté le salon` });
  pushUsers(ws.room);
  ws.room = null;
}

wss.on('connection', ws => {
  ws.stamps = []; ws.alive = true;
  ws.on('pong', () => (ws.alive = true));
  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (m.t === 'join' && !ws.room) {
      const code = clean(m.code), nick = clean(m.nick).slice(0, 16);
      if (!/^\d{5}$/.test(code) || !q.has.get(code)) return send(ws, { t: 'err', text: 'Ce salon n’existe pas.' });
      if (nick.length < 2) return send(ws, { t: 'err', text: 'Pseudo : 2 caractères minimum.' });
      if (nickTaken(code, nick, ws)) return send(ws, { t: 'err', text: 'Ce pseudo est déjà pris dans ce salon.' });
      ws.room = code; ws.nick = nick;
      if (!rooms.has(code)) rooms.set(code, new Set());
      rooms.get(code).add(ws);
      send(ws, { t: 'joined', code, history: q.hist.all(code).reverse(), users: users(code) });
      bcast(code, { t: 'sys', text: `${nick} a rejoint le salon` });
      pushUsers(code);
    } else if (m.t === 'msg' && ws.room) {
      const now = Date.now();
      ws.stamps = ws.stamps.filter(t => now - t < 6000);
      if (ws.stamps.length >= 5) return send(ws, { t: 'err', text: 'Doucement ! Trop de messages.' });
      const text = clean(m.text).slice(0, 500).replace(BAD, '***');
      if (!text) return;
      if (text === ws.last && now - ws.lastAt < 10000) return send(ws, { t: 'err', text: 'Message déjà envoyé.' });
      ws.stamps.push(now); ws.last = text; ws.lastAt = now;
      q.ins.run(ws.room, ws.nick, text, now);
      bcast(ws.room, { t: 'msg', nick: ws.nick, text, ts: now });
    } else if (m.t === 'nick' && ws.room) {
      const nick = clean(m.nick).slice(0, 16);
      if (nick.length < 2 || nickTaken(ws.room, nick, ws)) return send(ws, { t: 'err', text: 'Pseudo invalide ou déjà pris.' });
      const old = ws.nick; ws.nick = nick;
      send(ws, { t: 'me', nick });
      bcast(ws.room, { t: 'sys', text: `${old} est maintenant ${nick}` });
      pushUsers(ws.room);
    } else if (m.t === 'leave') leave(ws);
  });
  ws.on('close', () => leave(ws));
});

// Détection des connexions mortes
setInterval(() => wss.clients.forEach(ws => { if (!ws.alive) return ws.terminate(); ws.alive = false; ws.ping(); }), 30000);

server.listen(process.env.PORT || 3000, () => console.log('NEXUS en ligne sur le port', process.env.PORT || 3000));
