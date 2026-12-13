'use strict';
/*
 * Ocean Odyssey — servidor autoritativo multiplayer (v15.10.1)
 * Node.js >= 18, SOMENTE biblioteca padrão (http, crypto). Zero dependências.
 *
 * O servidor é a autoridade do MUNDO de cada sala: relógio (tod), clima,
 * Aurora Borealis, eventos oceânicos, redemoinho de Vertigo e meta coletiva.
 * Presença/estado dos jogadores é retransmitida com validação (clamp,
 * rate limit, seq, anti-salto). Save/inventário continuam no cliente.
 *
 * Protocolo completo documentado no README.md.
 */
const http = require('http');
const crypto = require('crypto');
const VERSION = '15.10.1';

// ------------------------------------------------------------------ config
function envNum(name, def) {
  const v = Number(process.env[name]);
  return Number.isFinite(v) && process.env[name] !== undefined && process.env[name] !== '' ? v : def;
}
const CFG = {
  port: envNum('PORT', 8080),
  host: process.env.HOST || '0.0.0.0',
  maxPayload: 64 * 1024,                       // mensagens > 64KB são descartadas
  graceSec: envNum('OO_GRACE_SEC', 20),        // reconexão sem player-leave
  roomTtlSec: envNum('OO_ROOM_TTL_SEC', 60),   // sala vazia removida após isso
  maxPlayersPerRoom: envNum('OO_MAX_PLAYERS_PER_ROOM', 32),
  startTod: envNum('OO_START_TOD', 8.0),       // hora inicial do mundo (0–24)
  todRate: envNum('OO_TOD_RATE', 0.045),       // horas de jogo por segundo real (24h ≈ 533s)
  weatherMinSec: envNum('OO_WEATHER_MIN_SEC', 110),
  weatherMaxSec: envNum('OO_WEATHER_MAX_SEC', 200),
  auroraDenominator: envNum('OO_AURORA_DENOMINATOR', 169), // 1/169 ao entrar na noite
  firstEventSec: envNum('OO_FIRST_EVENT_SEC', 90),
  eventGapMinSec: envNum('OO_EVENT_GAP_MIN_SEC', 180),
  eventGapMaxSec: envNum('OO_EVENT_GAP_MAX_SEC', 300),
  eventChance: envNum('OO_EVENT_CHANCE', 0.75),            // chance no sorteio do intervalo
  eventGuaranteeSec: envNum('OO_EVENT_GUARANTEE_SEC', 720),// evento garantido a cada 720s (rotação)
  eventDurationSec: envNum('OO_EVENT_DURATION_SEC', 0),    // 0 = duração de cada def (testes)
  whirlpoolCooldownSec: envNum('OO_WHIRLPOOL_COOLDOWN_SEC', 300),
  whirlpoolFirstSec: envNum('OO_WHIRLPOOL_FIRST_SEC', -1), // -1 = usa o cooldown
  whirlpoolDurationSec: envNum('OO_WHIRLPOOL_DURATION_SEC', 150),
  worldBroadcastSec: 2,
  helloTimeoutSec: envNum('OO_HELLO_TIMEOUT_SEC', 15),
  maxConnections: envNum('OO_MAX_CONNECTIONS', 512),
  // Botão de teste (redemoinho/evento): recusado por padrão; só com
  // OO_ALLOW_TEST_EVENTS=1 (desenvolvimento) o servidor cria a pedido.
  allowTestEvents: process.env.OO_ALLOW_TEST_EVENTS === '1',
  requireOrigin: process.env.OO_REQUIRE_ORIGIN === '1',
};
// Origens (Origin do navegador) permitidas no handshake WebSocket.
// ALLOWED_ORIGINS (ou OO_ALLOWED_ORIGINS) substitui o padrão: lista separada
// por vírgula de origens exatas (ex.: https://usuario.github.io), com suporte
// a curinga de subdomínio (https://*.github.io) e a '*' (qualquer origem —
// só use conscientemente; em produção prefira a lista explícita).
// Padrão: o GitHub Pages do jogo + localhost/127.0.0.1 (qualquer porta).
// Health checks HTTP (Render/Railway) não passam por esta checagem.
const DEFAULT_ALLOWED_ORIGINS = [
  'https://ryanoliveiralages-create.github.io',
  'http://localhost', 'https://localhost',
  'http://127.0.0.1', 'https://127.0.0.1',
];
function loadAllowedOrigins() {
  const raw = process.env.ALLOWED_ORIGINS !== undefined
    ? process.env.ALLOWED_ORIGINS : process.env.OO_ALLOWED_ORIGINS;
  if (raw === undefined) return DEFAULT_ALLOWED_ORIGINS;
  return raw.split(',').map(x => x.trim().replace(/\/$/, '')).filter(Boolean);
}
const ALLOWED_ORIGINS = loadAllowedOrigins();
function originAllowed(origin) {
  if (!origin) return !CFG.requireOrigin; // cliente não-navegador; ver README
  if (ALLOWED_ORIGINS.includes('*')) return true;
  let u;
  try { u = new URL(origin); } catch (e) { return false; }
  if (u.protocol !== 'http:' && u.protocol !== 'https:') return false;
  const host = u.hostname.toLowerCase();
  for (const entry of ALLOWED_ORIGINS) {
    if (entry === origin.replace(/\/$/, '')) return true;
    let e;
    try { e = new URL(entry.replace('*.', 'wildcard.')); } catch (err) { continue; }
    if (e.protocol !== u.protocol) continue;
    const eHost = e.hostname.toLowerCase();
    if (entry.includes('*.')) {
      const suffix = eHost.replace(/^wildcard\./, '');
      if (host.length > suffix.length + 1 && host.endsWith('.' + suffix) &&
          (!e.port || e.port === u.port)) return true;
    } else if ((eHost === 'localhost' || eHost === '127.0.0.1') && host === eHost && !e.port) {
      return true; // localhost padrão: qualquer porta (dev local)
    }
  }
  return false;
}
if (CFG.whirlpoolFirstSec < 0) CFG.whirlpoolFirstSec = CFG.whirlpoolCooldownSec;

const WORLD_HALF = 5300;
const COORD_LIMIT = 5500;
const MAX_SPEED = 900;          // px/s (clamp de vx,vy e do deslocamento)
const WEATHERS = [              // [nome, peso]
  ['Ensolarado', 35], ['Nublado', 25], ['Chuvoso', 15], ['Tempestade', 7],
  ['Neblina', 8], ['Ventania', 7], ['Nevasca', 3],
];
const EVENT_DEFS = [            // rotação nesta ordem; durações em segundos
  { id: 'cardume', duration: 150 },
  { id: 'redemoinho', duration: 120 },
  { id: 'bioluminescente', duration: 180, nightOnly: true },
  { id: 'criatura_rara', duration: 150 },
];
const EVENT_KINDS = new Set([
  'catch', 'trade-req', 'trade-accept', 'trade-decline', 'trade-offer',
  'trade-confirm', 'trade-cancel', 'goal-sync-req', 'world-sync-req',
]);

// Âncoras reais das regiões do jogo (x, y, raio da ilha). O evento oceânico
// nasce num anel ao redor de uma âncora sorteada. Sobrescreva com
// OO_ANCHORS_JSON='[{"id":"porto","name":"Porto Inicial","x":0,"y":0,"radius":260}]'
const DEFAULT_ANCHORS = [
  { id: 'porto', name: 'Porto Inicial', x: 0, y: 0, radius: 260 },
  { id: 'palmeiras', name: 'Ilha das Palmeiras', x: 1390, y: -750, radius: 280 },
  { id: 'recife', name: 'Recife Colorido', x: 1220, y: 1220, radius: 240 },
  { id: 'naufragios', name: 'Baía dos Naufrágios', x: -1330, y: 1100, radius: 270 },
  { id: 'vulcanica', name: 'Ilha Vulcânica', x: 2580, y: 1290, radius: 300 },
  { id: 'glacial', name: 'Arquipélago Glacial', x: -2520, y: -1430, radius: 310 },
  { id: 'submersa', name: 'Floresta Submersa', x: -1290, y: -1330, radius: 250 },
  { id: 'cristalina', name: 'Caverna Cristalina', x: 1900, y: -2240, radius: 265 },
  { id: 'tempestades', name: 'Mar das Tempestades', x: -2690, y: 1430, radius: 285 },
  { id: 'abismo', name: 'Abismo Oceânico', x: 270, y: 2690, radius: 290 },
  { id: 'fantasma', name: 'Ilha Fantasma', x: -480, y: -2690, radius: 260 },
  { id: 'santuario', name: 'Santuário do Leviatã', x: 2960, y: -820, radius: 320 },
  { id: 'atlantida', name: 'Cidade Submersa de Atlântida', x: -3820, y: -3140, radius: 340 },
  { id: 'celestial', name: 'Arquipélago Celestial', x: 4000, y: -3660, radius: 330 },
  { id: 'fenda_vulc', name: 'Fenda Vulcânica', x: 4110, y: 3320, radius: 335 },
  { id: 'cemiterio', name: 'Cemitério dos Navios', x: -3940, y: 3370, radius: 345 },
];
function loadAnchors() {
  if (!process.env.OO_ANCHORS_JSON) return DEFAULT_ANCHORS;
  try {
    const arr = JSON.parse(process.env.OO_ANCHORS_JSON);
    const ok = Array.isArray(arr) && arr.length > 0 && arr.every(a =>
      a && typeof a.id === 'string' && typeof a.name === 'string' &&
      Number.isFinite(a.x) && Number.isFinite(a.y));
    if (ok) return arr.map(a => ({ id: a.id, name: a.name, x: a.x, y: a.y, radius: Number(a.radius) || 260 }));
    console.error('[config] OO_ANCHORS_JSON inválido, usando âncoras padrão');
  } catch (e) { console.error('[config] OO_ANCHORS_JSON inválido, usando âncoras padrão'); }
  return DEFAULT_ANCHORS;
}
const ANCHORS = loadAnchors();

// ------------------------------------------------------------------ utils
const now = () => Date.now();
const clamp = (v, lo, hi) => Math.min(hi, Math.max(lo, v));
const rand = (lo, hi) => lo + Math.random() * (hi - lo);
const isNightTod = tod => tod >= 19.5 || tod < 5;
function cleanStr(v, max, def) {
  if (typeof v !== 'string') return def;
  const s = v.replace(/[\u0000-\u001f\u007f]/g, '').trim().slice(0, max);
  return s || def;
}
const ID_STR_RE = /^[A-Za-z0-9_-]*$/;
function cleanIdStr(v, max) {
  return typeof v === 'string' && v.length <= max && ID_STR_RE.test(v) ? v : null;
}
// Aparência: só valores no formato que o cliente usa (cor #rrggbb + ids).
// Campo ausente/inválido NÃO inventa equipamento: mantém o anterior (ou ''
// = ausente, e quem renderiza decide o padrão visual).
function cleanAppearance(a, prev) {
  const out = prev ? { ...prev } : { o: '', sk: '', ha: '', ht: '', hs: '' };
  if (a && typeof a === 'object' && !Array.isArray(a)) {
    if (typeof a.o === 'string' && /^#[0-9a-fA-F]{6}$/.test(a.o)) out.o = a.o;
    else if (a.o === '') out.o = '';
    for (const k of ['sk', 'ha', 'ht', 'hs']) {
      const v = cleanIdStr(a[k], 32);
      if (v !== null) out[k] = v;
    }
  }
  return out;
}
function cleanLevel(v) {           // cliente usa 1..100; ausente/inválido = null
  if (v === undefined || v === null || v === '') return null;
  const n = Math.floor(Number(v));
  return Number.isFinite(n) ? clamp(n, 1, 100) : null;
}
function cleanGear(v) {            // mask/tank: nível 1..9; ausente/inválido = null
  if (v === undefined || v === null || v === '') return null;
  const n = Math.floor(Number(v));
  return Number.isFinite(n) ? clamp(n, 1, 9) : null;
}
const bool01 = v => (v === true || v === 1) ? 1 : 0;
// BOIA — formato canônico único: [x, y] (array), que é o que o cliente envia
// e o que a renderização remota consome. Na ENTRADA aceitamos também o
// objeto legado {x, y}; na SAÍDA (snapshot) vai SEMPRE [x, y] ou null.
function cleanBobber(v, px, py) {
  let bx, by;
  if (Array.isArray(v) && v.length >= 2) { bx = Number(v[0]); by = Number(v[1]); }
  else if (v && typeof v === 'object') { bx = Number(v.x); by = Number(v.y); }
  else return null;
  if (!Number.isFinite(bx) || !Number.isFinite(by)) return null;
  bx = clamp(Math.round(bx), -COORD_LIMIT, COORD_LIMIT);
  by = clamp(Math.round(by), -COORD_LIMIT, COORD_LIMIT);
  // boia plausível: perto de quem pesca (alcance da vara é ~200px; folga ampla)
  if (Number.isFinite(px) && Number.isFinite(py) && Math.hypot(bx - px, by - py) > 900) return null;
  return [bx, by];
}
// Janela deslizante: true se ainda cabe `limit` em `windowMs`.
function rateOk(stamps, limit, windowMs, t) {
  while (stamps.length && t - stamps[0] >= windowMs) stamps.shift();
  if (stamps.length >= limit) return false;
  stamps.push(t);
  return true;
}

// ------------------------------------------------------- WebSocket RFC6455
const WS_GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
let connSeq = 0;

class Conn {
  constructor(socket) {
    this.id = ++connSeq;
    this.cid = 'c' + this.id + '-' + crypto.randomBytes(4).toString('hex');
    this.createdAt = now();
    this.msgStamps = [];          // rate limit geral de mensagens
    this.helloFails = 0;
    this.socket = socket;
    this.buf = Buffer.alloc(0);
    this.fragOpcode = 0;          // 0 = sem fragmento em andamento
    this.fragChunks = [];
    this.fragSize = 0;
    this.closed = false;
    this.replaced = false;        // socket substituído por reconexão do mesmo pid
    this.player = null;           // preenchido no hello
    this.room = null;
    this.lastActivity = now();
    socket.on('data', d => this._onData(d));
    socket.on('end', () => this._onClose());   // FIN do cliente: socket de upgrade não fecha sozinho
    socket.on('close', () => this._onClose());
    socket.on('error', () => this._onClose());
  }
  send(obj) {
    if (this.closed) return;
    let s;
    try { s = JSON.stringify(obj); } catch (e) { return; }
    this._sendFrame(0x1, Buffer.from(s, 'utf8'));
  }
  sendError(code, message) { this.send({ t: 'error', code, message }); }
  _sendFrame(opcode, payload) {
    if (this.closed || this.socket.destroyed) return;
    if (this.socket.writableLength > 1024 * 1024) { this.socket.destroy(); return; }
    const len = payload.length;
    let head;
    if (len < 126) { head = Buffer.alloc(2); head[1] = len; }
    else if (len < 65536) { head = Buffer.alloc(4); head[1] = 126; head.writeUInt16BE(len, 2); }
    else { head = Buffer.alloc(10); head[1] = 127; head.writeBigUInt64BE(BigInt(len), 2); }
    head[0] = 0x80 | opcode;
    try { this.socket.write(Buffer.concat([head, payload])); } catch (e) { /* socket morto */ }
  }
  close(code, reason) {
    if (this.closed) return;
    const r = Buffer.from(String(reason || '').slice(0, 100), 'utf8');
    const p = Buffer.alloc(2 + r.length);
    p.writeUInt16BE(code || 1000, 0);
    r.copy(p, 2);
    this._sendFrame(0x8, p);
    this.closed = true;
    try { this.socket.end(); } catch (e) {}
    setTimeout(() => { try { this.socket.destroy(); } catch (e) {} }, 250).unref();
  }
  _onClose() {
    if (this._closeHandled) return;
    this._closeHandled = true;
    this.closed = true;
    try { this.socket.end(); } catch (e) {}
    setTimeout(() => { try { this.socket.destroy(); } catch (e) {} }, 100).unref();
    onConnClosed(this);
  }
  _onData(chunk) {
    this.lastActivity = now();
    this.buf = this.buf.length ? Buffer.concat([this.buf, chunk]) : chunk;
    for (;;) {
      const frame = this._parseFrame();
      if (!frame) return;                    // frame incompleto: espera mais bytes
      if (frame.fatal) { this.close(frame.fatal); return; }
      this._handleFrame(frame);
      if (this.closed) return;
    }
  }
  _parseFrame() {
    const b = this.buf;
    if (b.length < 2) return null;
    const fin = (b[0] & 0x80) !== 0;
    const rsv = b[0] & 0x70;
    const opcode = b[0] & 0x0f;
    const masked = (b[1] & 0x80) !== 0;
    let len = b[1] & 0x7f;
    let off = 2;
    if (rsv !== 0) return { fatal: 1002 };            // sem extensões negociadas
    if (![0x0, 0x1, 0x2, 0x8, 0x9, 0xA].includes(opcode)) return { fatal: 1002 };
    if (!masked) return { fatal: 1002 };              // cliente DEVE mascarar (§5.1)
    if (len === 126) {
      if (b.length < off + 2) return null;
      len = b.readUInt16BE(off); off += 2;
      if (len < 126) return { fatal: 1002 };          // comprimento não-mínimo
    } else if (len === 127) {
      if (b.length < off + 8) return null;
      const big = b.readBigUInt64BE(off); off += 8;
      if (big > BigInt(CFG.maxPayload)) return { fatal: 1009 };
      if (big < 65536n) return { fatal: 1002 };       // comprimento não-mínimo
      len = Number(big);
    }
    if (opcode >= 0x8) {                              // frame de controle
      if (!fin || len > 125) return { fatal: 1002 };  // controle nunca fragmenta
    } else if (len > CFG.maxPayload) {
      return { fatal: 1009 };                         // mensagem > 64KB: encerra
    }
    if (b.length < off + 4) return null;
    const mask = b.slice(off, off + 4); off += 4;
    if (b.length < off + len) return null;
    const payload = Buffer.from(b.slice(off, off + len));
    for (let i = 0; i < payload.length; i++) payload[i] ^= mask[i & 3];
    this.buf = b.slice(off + len);
    return { fin, opcode, payload };
  }
  _handleFrame({ fin, opcode, payload }) {
    if (opcode === 0x9) { this._sendFrame(0xA, payload); return; }  // ping -> pong
    if (opcode === 0xA) return;                                      // pong
    if (opcode === 0x8) {                                            // close
      if (payload.length === 1) { this.close(1002); this._onClose(); return; }
      let code = 1000;
      if (payload.length >= 2) {
        code = payload.readUInt16BE(0);
        const valid = (code >= 1000 && code <= 1014 && ![1004, 1005, 1006].includes(code)) ||
                      (code >= 3000 && code <= 4999);
        if (!valid) code = 1002;
      }
      if (!this.closed) { const p = Buffer.alloc(2); p.writeUInt16BE(code, 0);
                          this._sendFrame(0x8, p); this.closed = true; }
      try { this.socket.end(); } catch (e) {}
      this._onClose();
      return;
    }
    if (opcode === 0x2) { this.close(1003); return; }  // binário não é do protocolo
    if (opcode === 0x1) {                              // texto
      if (this.fragOpcode !== 0) { this.close(1002); return; }
      if (fin) { this._onText(payload); return; }
      this.fragOpcode = opcode;
      this.fragChunks = [payload];
      this.fragSize = payload.length;
      return;
    }
    if (opcode === 0x0) {                              // continuação de fragmento
      if (this.fragOpcode === 0) { this.close(1002); return; }
      this.fragSize += payload.length;
      if (this.fragSize > CFG.maxPayload) {            // total fragmentado > 64KB
        this.fragOpcode = 0; this.fragChunks = []; this.fragSize = 0;
        this.close(1009); return;
      }
      this.fragChunks.push(payload);
      if (fin) {
        const full = Buffer.concat(this.fragChunks);
        this.fragOpcode = 0; this.fragChunks = []; this.fragSize = 0;
        this._onText(full);
      }
      return;
    }
    this.close(1002);
  }
  _onText(payload) {
    if (payload.length > CFG.maxPayload) { this.close(1009); return; }
    if (!rateOk(this.msgStamps, 60, 1000, now())) return;  // teto geral 60 msg/s
    let text;
    try { text = new TextDecoder('utf-8', { fatal: true }).decode(payload); }
    catch (e) { this.close(1007); return; }                // UTF-8 inválido
    let msg;
    try { msg = JSON.parse(text); } catch (e) { return; }  // JSON inválido: ignora
    if (!msg || typeof msg !== 'object' || Array.isArray(msg)) return;
    if (this.replaced) return;                             // conexão antiga: sem voz
    try { handleMessage(this, msg); }
    catch (e) { console.error('[erro] handleMessage:', e && e.message); }
  }
}

// ------------------------------------------------------------------ salas
const rooms = new Map();   // roomId -> Room
const startedAt = now();

class Room {
  constructor(id) {
    this.id = id;
    this.worldId = 'w-' + now().toString(36) + '-' + crypto.randomBytes(4).toString('hex');
    this.createdAt = now();
    this.players = new Map();          // pid -> player
    this.rev = 0;
    this.tod = ((CFG.startTod % 24) + 24) % 24;
    this.weather = pickWeather(null);
    this.weatherNextAt = now() + rand(CFG.weatherMinSec, CFG.weatherMaxSec) * 1000;
    this.aurora = false;
    this.ev = null;                    // evento oceânico ativo
    this.eventIdx = 0;                 // rotação das defs
    this.eventCounter = 0;
    this.lastEventStartedAt = 0;
    this.nextEventAt = now() + CFG.firstEventSec * 1000;
    this.whirlpool = { active: false, x: 0, y: 0, radius: 78, startedAt: null, endsAt: null,
                       nextAt: now() + CFG.whirlpoolFirstSec * 1000 };
    this.goal = { catches: 0, parts: new Map() };  // pid -> {pid,n,c}
    this.seenEvents = new Set();       // `${pid}:${eid}` (dedupe)
    this.seenOrder = [];
    this.emptySince = null;
    this.nextWorldBroadcastAt = now() + CFG.worldBroadcastSec * 1000;
    this.lastTickAt = now();
  }
  goalPartsSorted() {
    return [...this.goal.parts.values()]
      .sort((a, b) => b.c - a.c || (a.pid < b.pid ? -1 : 1))
      .map(p => ({ pid: p.pid, n: p.n, c: p.c }));
  }
  // O cliente valida snapshots da meta com no máximo 24 participantes:
  // acima disso a meta vai PAGINADA (page/pages), nunca truncada em silêncio.
  goalSnapshot(page) {
    const all = this.goalPartsSorted();
    const pages = Math.max(1, Math.ceil(all.length / 24));
    const pg = clamp(Math.floor(page) || 1, 1, pages);
    return { catches: this.goal.catches, page: pg, pages,
             parts: all.slice((pg - 1) * 24, pg * 24) };
  }
  goalPages() {
    const pages = Math.max(1, Math.ceil(this.goal.parts.size / 24));
    return Array.from({ length: pages }, (_, i) => this.goalSnapshot(i + 1));
  }
  broadcastGoal() {
    for (const goal of this.goalPages()) {
      this.broadcast({ t: 'event', kind: 'goal-state',
                       eid: 'srv-' + crypto.randomBytes(6).toString('hex'),
                       from: 'server', goal, serverTs: now() });
    }
  }
  worldSnapshot() {
    const wp = this.whirlpool;
    return {
      tod: Math.round(this.tod * 10000) / 10000,
      weather: this.weather,
      // 1/0 (não boolean): é o formato que o cliente consome (=== 1 / === 0),
      // igual ao modo broker. Boolean aqui fazia a Aurora nunca aplicar.
      aurora: this.aurora ? 1 : 0,
      ev: this.ev,
      nextEventAt: this.ev ? null : this.nextEventAt,
      // null quando inativo (cliente só desliga o redemoinho local com null);
      // objeto completo quando ativo. O próximo horário vai à parte.
      whirlpool: wp.active ? { active: true, x: wp.x, y: wp.y, radius: wp.radius,
                                startedAt: wp.startedAt, endsAt: wp.endsAt, nextAt: null } : null,
      whirlpoolNextAt: wp.active ? null : wp.nextAt,
      goal: this.goalSnapshot(1),
    };
  }
  broadcast(obj, exceptPid) {
    for (const p of this.players.values()) {
      if (p.pid === exceptPid) continue;
      if (p.conn && !p.conn.closed) p.conn.send(obj);
    }
  }
  broadcastWorld() {
    this.rev++;
    const w = this.worldSnapshot();
    this.broadcast({ t: 'world', rev: this.rev, serverTs: now(), ...w });
    this.nextWorldBroadcastAt = now() + CFG.worldBroadcastSec * 1000;
  }
  markSeen(key) {
    this.seenEvents.add(key);
    this.seenOrder.push(key);
    if (this.seenOrder.length > 2000) {
      const old = this.seenOrder.splice(0, this.seenOrder.length - 2000);
      for (const k of old) this.seenEvents.delete(k);
    }
  }
}

function pickWeather(current) {
  let total = 0;
  for (const [, w] of WEATHERS) total += w;
  for (let tries = 0; tries < 5; tries++) {
    let r = Math.random() * total;
    for (const [name, w] of WEATHERS) {
      r -= w;
      if (r <= 0) { if (name !== current || tries === 4) return name; break; }
    }
  }
  return 'Ensolarado';
}

function crossed(prev, next, mark) {
  // tod avança sempre; trata a virada 24 -> 0
  if (prev <= next) return prev < mark && next >= mark;
  return mark > prev || mark <= next;
}

function startOceanEvent(room, t) {
  // rotação das defs; bioluminescente só à noite (pula p/ próxima se for dia)
  let def = null;
  for (let i = 0; i < EVENT_DEFS.length; i++) {
    const cand = EVENT_DEFS[(room.eventIdx + i) % EVENT_DEFS.length];
    if (cand.nightOnly && !isNightTod(room.tod)) continue;
    def = cand;
    room.eventIdx = (room.eventIdx + i + 1) % EVENT_DEFS.length;
    break;
  }
  if (!def) { room.nextEventAt = t + 60000; return; }
  const anchor = ANCHORS[Math.floor(Math.random() * ANCHORS.length)];
  const ang = Math.random() * Math.PI * 2;
  const dist = anchor.radius + rand(180, 460);       // anel ao redor da ilha (na água)
  const x = Math.round(clamp(anchor.x + Math.cos(ang) * dist, -WORLD_HALF + 200, WORLD_HALF - 200));
  const y = Math.round(clamp(anchor.y + Math.sin(ang) * dist, -WORLD_HALF + 200, WORLD_HALF - 200));
  const durationSec = CFG.eventDurationSec > 0 ? CFG.eventDurationSec : def.duration;
  room.eventCounter++;
  room.ev = {
    wid: 'ev-' + room.eventCounter + '-' + crypto.randomBytes(3).toString('hex'),
    defId: def.id, x, y,
    regionId: anchor.id, regionName: anchor.name,
    startedAt: t, endsAt: t + durationSec * 1000,
    seed: Math.floor(Math.random() * 2147483647),
  };
  room.lastEventStartedAt = t;
  console.log(`[sala ${room.id}] evento ${def.id} em ${anchor.name} (${x},${y})`);
  room.broadcastWorld();
}

function scheduleNextEvent(room, t) {
  let next = t + rand(CFG.eventGapMinSec, CFG.eventGapMaxSec) * 1000;
  // garantia: pelo menos um evento a cada OO_EVENT_GUARANTEE_SEC desde o último início
  const guaranteeAt = (room.lastEventStartedAt || room.createdAt) + CFG.eventGuaranteeSec * 1000;
  if (next > guaranteeAt) next = Math.max(t + 5000, guaranteeAt);
  room.nextEventAt = next;
}

function startWhirlpool(room, t, near) {
  // posição plausível no oceano, longe das âncoras de ilha (redemoinho de Vertigo)
  let x = 0, y = 0, ok = false;
  if (near && Number.isFinite(near.x) && Number.isFinite(near.y)) {
    for (let i = 0; i < 24 && !ok; i++) {
      const ang = (i / 24) * Math.PI * 2;
      x = Math.round(clamp(near.x + Math.cos(ang) * 260, -4900, 4900));
      y = Math.round(clamp(near.y + Math.sin(ang) * 260, -4900, 4900));
      ok = ANCHORS.every(a => Math.hypot(x - a.x, y - a.y) > a.radius + 170);
    }
  }
  for (let i = 0; i < 60 && !ok; i++) {
    const ang = Math.random() * Math.PI * 2;
    const dist = rand(800, 4600);
    x = Math.round(clamp(Math.cos(ang) * dist, -4900, 4900));
    y = Math.round(clamp(Math.sin(ang) * dist, -4900, 4900));
    ok = ANCHORS.every(a => Math.hypot(x - a.x, y - a.y) > a.radius + 350);
  }
  room.whirlpool = {
    active: true, x, y, radius: 78,
    startedAt: t, endsAt: t + CFG.whirlpoolDurationSec * 1000, nextAt: null,
  };
  console.log(`[sala ${room.id}] redemoinho de Vertigo em (${x},${y})`);
  room.broadcastWorld();
}

function tickRoom(room, t) {
  const dtSec = Math.min(2, Math.max(0, (t - room.lastTickAt) / 1000)); // teto: sem salto de relógio
  room.lastTickAt = t;
  const prevTod = room.tod;
  room.tod = (room.tod + dtSec * CFG.todRate) % 24;

  // Aurora: sorteio 1/169 ao ENTRAR na noite (19.5); termina às 5h
  if (crossed(prevTod, room.tod, 19.5)) {
    if (!room.aurora && Math.random() * CFG.auroraDenominator < 1) {
      room.aurora = true;
      console.log(`[sala ${room.id}] Aurora Borealis (sorteio 1/${CFG.auroraDenominator})`);
      room.broadcastWorld();
    }
  }
  if (room.aurora && crossed(prevTod, room.tod, 5)) {
    room.aurora = false;
    room.broadcastWorld();
  }
  // clima global
  if (t >= room.weatherNextAt) {
    room.weather = pickWeather(room.weather);
    room.weatherNextAt = t + rand(CFG.weatherMinSec, CFG.weatherMaxSec) * 1000;
    room.broadcastWorld();
  }
  // evento oceânico: um por vez
  if (room.ev && t >= room.ev.endsAt) {
    room.ev = null;
    scheduleNextEvent(room, t);
    room.broadcastWorld();
  } else if (!room.ev && room.nextEventAt && t >= room.nextEventAt) {
    const guaranteed = room.eventCounter === 0 || // primeiro evento da sala sempre acontece
      t >= (room.lastEventStartedAt || room.createdAt) + CFG.eventGuaranteeSec * 1000;
    if (guaranteed || Math.random() < CFG.eventChance) startOceanEvent(room, t);
    else { room.nextEventAt = t + rand(60, 120) * 1000; room.broadcastWorld(); }
  }
  // redemoinho de Vertigo
  const wp = room.whirlpool;
  if (wp.active && t >= wp.endsAt) {
    room.whirlpool = { active: false, x: wp.x, y: wp.y, radius: 78,
                       startedAt: null, endsAt: null,
                       nextAt: t + CFG.whirlpoolCooldownSec * 1000 };
    room.broadcastWorld();
  } else if (!wp.active && wp.nextAt && t >= wp.nextAt) {
    startWhirlpool(room, t);
  }
  // grace expirado -> saída de verdade
  for (const p of [...room.players.values()]) {
    if (p.stale && p.graceUntil && t >= p.graceUntil) removePlayer(room, p, true);
  }
  // sala vazia -> removida após o TTL (mundo/meta zeram)
  if (room.players.size === 0) {
    if (!room.emptySince) room.emptySince = t;
    else if (t - room.emptySince >= CFG.roomTtlSec * 1000) {
      rooms.delete(room.id);
      console.log(`[sala ${room.id}] removida (vazia)`);
      return;
    }
  } else room.emptySince = null;
  // mundo periódico a cada 2s
  if (room.players.size > 0 && t >= room.nextWorldBroadcastAt) room.broadcastWorld();
}

// ---------------------------------------------------------------- jogadores
// Snapshot canônico do jogador — TODOS os campos que o cliente envia no
// `state` e consome na renderização remota, validados. Campo ausente vai
// neutro/ausente ('' / null / 0), nunca um equipamento/animação inventado:
//   identidade: pid, sessionId, cid, name, level (null se ausente)
//   posição:    x, y (null até o 1º state; hasState diz se já houve), vx, vy,
//               dir, state, vertigo 0/1, inBoat 0/1, angle, boatSpeed, teleport 0/1
//   visual:     appearance {o,sk,ha,ht,hs}, rod, lastRod, rodState,
//               bobber [x,y]|null, boat, moving 0/1, diving 0/1,
//               suit (''|cold|thermal|omni), mask/tank (1..9|null)
//   sessão:     seq, stale, presence ('online'|'reconnecting'), graceUntil,
//               joinedAt, lastSeen
function playerSnapshot(p) {
  return {
    pid: p.pid, sessionId: p.sessionId, cid: p.cid, name: p.name, level: p.level,
    appearance: { ...p.appearance },
    rod: p.rod, lastRod: p.lastRod, boat: p.boat,
    x: p.hasState ? p.x : null, y: p.hasState ? p.y : null,
    vx: p.vx, vy: p.vy, dir: p.dir, state: p.state,
    vertigo: p.vertigo, inBoat: p.inBoat, angle: p.angle, boatSpeed: p.boatSpeed,
    rodState: p.rodState, bobber: p.bobber ? [p.bobber[0], p.bobber[1]] : null,
    moving: p.moving, diving: p.diving, teleport: p.teleport,
    suit: p.suit, mask: p.mask, tank: p.tank,
    seq: p.seq, hasState: p.hasState, stale: p.stale,
    presence: p.stale ? 'reconnecting' : 'online',
    graceUntil: p.stale ? p.graceUntil : null,
    joinedAt: p.joinedAt, lastSeen: p.lastSeen,
  };
}
function cleanSessionId(v, pid) {
  return typeof v === 'string' && /^[A-Za-z0-9_-]{4,64}$/.test(v) ? v : pid;
}
const SUITS = new Set(['cold', 'thermal', 'omni']);
// Campos de identidade/equipamento presentes no hello E no state.
// Ausente ou inválido mantém o valor atual (nunca inventa); '' explícito limpa.
function applyIdentityFields(p, msg) {
  if (typeof msg.name === 'string' && msg.name.trim()) p.name = cleanStr(msg.name, 24, p.name);
  const lv = cleanLevel(msg.level); if (lv !== null) p.level = lv;
  if (msg.appearance) p.appearance = cleanAppearance(msg.appearance, p.appearance);
  const rod = cleanIdStr(msg.rod, 32); if (rod !== null) p.rod = rod;
  const lrod = cleanIdStr(msg.lastRod, 32); if (lrod !== null) p.lastRod = lrod;
  if (msg.boat === null || msg.boat === '') p.boat = null;
  else { const bt = cleanIdStr(msg.boat, 32); if (bt) p.boat = bt; }
  if (typeof msg.suit === 'string') p.suit = SUITS.has(msg.suit) ? msg.suit : '';
  const mk = cleanGear(msg.mask); if (mk !== null) p.mask = mk;
  const tk = cleanGear(msg.tank); if (tk !== null) p.tank = tk;
}
function newPlayer(pid, msg, conn) {
  const p = {
    pid,
    sessionId: cleanSessionId(msg.sessionId, pid),
    cid: conn ? conn.cid : '',
    name: '', level: null,
    appearance: cleanAppearance(null),
    rod: '', lastRod: '', boat: null,
    x: 0, y: 0, vx: 0, vy: 0, dir: '', state: '',
    vertigo: 0, inBoat: 0, angle: 0, boatSpeed: 0, rodState: '', bobber: null,
    moving: 0, diving: 0, teleport: 0, suit: '', mask: null, tank: null,
    seq: -1, hasState: false, jumpFree: true, lastStateAt: 0,
    stale: false, graceUntil: null, conn: null,
    joinedAt: now(), lastSeen: now(),
    takeoverStamps: [],
    rate: { state: [], chat: [], event: [], aurora: [], test: [] },
  };
  applyIdentityFields(p, msg);
  return p;
}
function removePlayer(room, p, announce) {
  if (!room.players.has(p.pid)) return;
  room.players.delete(p.pid);
  if (p.conn) { p.conn.player = null; p.conn.room = null; }
  p.conn = null;
  if (announce) room.broadcast({ t: 'player-leave', pid: p.pid, sessionId: p.sessionId, cid: p.cid });
  console.log(`[sala ${room.id}] ${p.pid} saiu (${room.players.size} na sala)`);
}
function onConnClosed(conn) {
  const p = conn.player, room = conn.room;
  conn.player = null; conn.room = null;
  if (!p || !room || conn.replaced) return;      // socket antigo substituído: ignora
  if (p.conn !== conn) return;
  p.conn = null;
  p.stale = true;                                 // grace: continua na lista, sem player-leave
  p.graceUntil = now() + CFG.graceSec * 1000;
  room.broadcast({ t: 'player-state', player: playerSnapshot(p), serverTs: now() });
}

// ---------------------------------------------------------------- mensagens
const ROOM_RE = /^[a-z0-9][a-z0-9_-]{2,23}$/;
const PID_RE = /^[A-Za-z0-9_-]{4,64}$/;

function handleHello(conn, msg) {
  const roomId = typeof msg.room === 'string' ? msg.room : '';
  const pid = typeof msg.pid === 'string' ? msg.pid : '';
  const fail = (code, message) => {
    if (++conn.helloFails >= 5) { conn.sendError(code, message); conn.close(1008, 'hello'); return; }
    conn.sendError(code, message);
  };
  if (!ROOM_RE.test(roomId)) return fail('invalid-room', 'Sala inválida: use 3-24 caracteres [a-z0-9_-], começando com letra ou número.');
  if (!PID_RE.test(pid)) return fail('invalid-pid', 'pid inválido: use 4-64 caracteres [A-Za-z0-9_-].');
  if (conn.player) {
    if (conn.room.id === roomId && conn.player.pid === pid) return sendWelcome(conn); // hello repetido
    return conn.sendError('already-joined', 'Esta conexão já entrou numa sala; abra uma nova conexão para trocar.');
  }
  let room = rooms.get(roomId);
  if (!room) {
    room = new Room(roomId);
    rooms.set(roomId, room);
    console.log(`[sala ${roomId}] criada`);
  }
  room.emptySince = null;
  const existing = room.players.get(pid);
  if (existing) {
    // Reconexão/takeover com o mesmo pid: UMA identidade, sem duplicar e sem
    // anunciar saída/entrada. A conexão antiga é avisada e encerrada, e a
    // partir daí não tem voz (replaced) nem remove a nova ao fechar.
    const t = now();
    if (existing.conn && !existing.conn.closed && existing.conn !== conn) {
      // anti ping-pong (duas abas/aparelhos brigando pela mesma identidade):
      // takeovers demais em pouco tempo = recusa explícita, quem está fica.
      existing.takeoverStamps = existing.takeoverStamps.filter(ts => t - ts < 30000);
      if (existing.takeoverStamps.length >= 5) {
        conn.sendError('session-in-use', 'Esta identidade já está conectada em outra aba/aparelho e houve trocas demais seguidas. Feche a outra conexão e tente de novo em alguns segundos.');
        conn.close(4001, 'session-in-use');
        return;
      }
      existing.takeoverStamps.push(t);
      existing.conn.replaced = true;
      existing.conn.sendError('session-replaced', 'Sua sessão foi assumida por uma nova conexão (reconexão ou outra aba).');
      const old = existing.conn;
      old.player = null; old.room = null;
      old.close(4001, 'session-replaced');
    }
    existing.conn = conn;
    existing.cid = conn.cid;
    existing.stale = false;
    existing.graceUntil = null;
    existing.sessionId = cleanSessionId(msg.sessionId, pid);
    applyIdentityFields(existing, msg);
    existing.seq = -1;              // seq pode recomeçar na reconexão
    existing.jumpFree = true;       // 1º state pós-reconexão não sofre anti-salto
    existing.lastSeen = t;
    conn.player = existing; conn.room = room;
    sendWelcome(conn);
    room.broadcast({ t: 'player-state', player: playerSnapshot(existing), serverTs: t }, pid);
    console.log(`[sala ${roomId}] ${pid} reconectou`);
    return;
  }
  if (room.players.size >= CFG.maxPlayersPerRoom) {
    return conn.sendError('room-full', `Sala cheia (${CFG.maxPlayersPerRoom} jogadores, incluindo quem está reconectando). Tente outra sala ou aguarde alguém sair.`);
  }
  const p = newPlayer(pid, msg, conn);
  p.conn = conn;
  room.players.set(pid, p);
  conn.player = p; conn.room = room;
  sendWelcome(conn);
  room.broadcast({ t: 'player-join', player: playerSnapshot(p) }, pid);
  console.log(`[sala ${roomId}] ${pid} entrou (${room.players.size} na sala)`);
}

function sendWelcome(conn) {
  const room = conn.room;
  conn.send({
    t: 'welcome', pid: conn.player.pid, room: room.id, worldId: room.worldId,
    serverTs: now(), rev: room.rev,
    world: room.worldSnapshot(),
    players: [...room.players.values()].map(playerSnapshot), // inclui você
    goal: room.goalSnapshot(1),
  });
  // meta com >24 participantes: páginas restantes logo após o welcome
  const pages = room.goalPages();
  for (let i = 1; i < pages.length; i++) {
    conn.send({ t: 'event', kind: 'goal-state',
                eid: 'srv-' + crypto.randomBytes(6).toString('hex'),
                from: 'server', goal: pages[i], serverTs: now() });
  }
}

const DIRS = new Set(['up', 'down', 'left', 'right']);
const PSTATES = new Set(['pe', 'barco', 'nadando', 'pescando']);
const ROD_STATES = new Set(['idle', 'casting', 'waiting', 'bite', 'reeling', 'stowed']);
function handleState(conn, msg) {
  const p = conn.player, room = conn.room, t = now();
  if (!rateOk(p.rate.state, 30, 1000, t)) return;          // 30/s: excedente descartado
  const seq = Number(msg.seq);
  if (!Number.isInteger(seq) || seq < 0) return;           // seq obrigatório e inteiro
  if (seq <= p.seq) return;                                // velho/duplicado: descarta
  let x = Number(msg.x), y = Number(msg.y);
  if (!Number.isFinite(x) || !Number.isFinite(y)) return;  // posição inválida: descarta
  p.seq = seq;
  x = clamp(x, -COORD_LIMIT, COORD_LIMIT);
  y = clamp(y, -COORD_LIMIT, COORD_LIMIT);
  const vertigo = bool01(msg.vertigo);
  const teleport = bool01(msg.teleport);   // cliente envia 1 (ou true): os dois valem
  // Anti-salto com clamp suave: deslocamento máximo = MAX_SPEED*dt + folga.
  // Teleporte legítimo (viagem rápida, respawn, entrar/sair de Vertigo,
  // 1º state após reconectar) libera; o resto é puxado p/ o plausível.
  if (p.hasState && !p.jumpFree && !teleport && vertigo === p.vertigo) {
    const dt = Math.max(0.001, (t - p.lastStateAt) / 1000);
    const dx = x - p.x, dy = y - p.y;
    const dist = Math.hypot(dx, dy);
    const allowed = MAX_SPEED * dt + 60;
    if (dist > allowed) {
      x = p.x + dx / dist * allowed;
      y = p.y + dy / dist * allowed;
    }
  }
  let vx = Number.isFinite(Number(msg.vx)) ? Number(msg.vx) : 0;
  let vy = Number.isFinite(Number(msg.vy)) ? Number(msg.vy) : 0;
  const speed = Math.hypot(vx, vy);
  if (speed > MAX_SPEED) { vx = vx / speed * MAX_SPEED; vy = vy / speed * MAX_SPEED; }
  p.x = Math.round(x * 10) / 10; p.y = Math.round(y * 10) / 10;
  p.vx = Math.round(vx); p.vy = Math.round(vy);
  if (DIRS.has(msg.dir)) p.dir = msg.dir;
  if (PSTATES.has(msg.state)) p.state = msg.state;
  p.teleport = (teleport || (p.hasState && vertigo !== p.vertigo)) ? 1 : 0;
  p.vertigo = vertigo;
  p.inBoat = bool01(msg.inBoat);
  p.moving = bool01(msg.moving);
  p.diving = bool01(msg.diving);
  const ang = Number(msg.angle);
  if (Number.isFinite(ang)) p.angle = Math.round(Math.atan2(Math.sin(ang), Math.cos(ang)) * 1000) / 1000;
  const bs = Number(msg.boatSpeed);
  p.boatSpeed = Number.isFinite(bs) ? Math.round(clamp(bs, -600, 600)) : 0;
  if (ROD_STATES.has(msg.rodState)) p.rodState = msg.rodState;
  else if (msg.rodState === '') p.rodState = '';
  p.bobber = cleanBobber(msg.bobber, p.x, p.y);   // entrada [x,y] ou {x,y}; saída [x,y]
  applyIdentityFields(p, msg);
  p.hasState = true;
  p.jumpFree = false;
  p.lastStateAt = t;
  p.lastSeen = t;
  room.broadcast({ t: 'player-state', player: playerSnapshot(p), serverTs: t }, p.pid);
}

function handleChat(conn, msg) {
  const p = conn.player, room = conn.room, t = now();
  const text = typeof msg.text === 'string'
    ? msg.text.replace(/[\u0000-\u001f\u007f]/g, '').trim().slice(0, 120) : '';
  if (!text) return;
  if (!rateOk(p.rate.chat, 3, 3000, t)) {
    return conn.sendError('rate-limited', 'Chat: no máximo 3 mensagens a cada 3 segundos.');
  }
  const mid = typeof msg.mid === 'string' && /^[A-Za-z0-9_-]{1,64}$/.test(msg.mid)
    ? msg.mid : 'm-' + crypto.randomBytes(6).toString('hex');
  // Eco para TODOS, inclusive o remetente (confirmação; deduplique por mid).
  room.broadcast({ t: 'chat', from: p.pid, sessionId: p.sessionId, name: p.name, text, mid, serverTs: t });
}

const SERVER_ONLY_KINDS = new Set(['world-state', 'goal-state', 'room-close']);
const TEST_KINDS = new Set(['whirlpool-test', 'test-whirlpool', 'spawn-whirlpool',
                            'ocean-event-test', 'test-ocean-event', 'test-event']);
function handleEvent(conn, msg) {
  const p = conn.player, room = conn.room, t = now();
  const kind = typeof msg.kind === 'string' ? msg.kind : '';
  if (TEST_KINDS.has(kind)) return handleTestEvent(conn, kind);
  if (SERVER_ONLY_KINDS.has(kind)) {
    // Mundo/meta são do servidor; cliente nunca os impõe nem fecha a sala.
    return conn.sendError('server-authoritative',
      `Evento '${kind}' não é aceito de clientes: o servidor é a autoridade do mundo desta sala.`);
  }
  if (!EVENT_KINDS.has(kind)) {
    return conn.sendError('unknown-event', `Evento desconhecido: ${kind || '(sem kind)'}`);
  }
  const eid = typeof msg.eid === 'string' ? msg.eid : '';
  if (!/^[A-Za-z0-9_-]{1,80}$/.test(eid)) return conn.sendError('invalid-eid', 'Evento precisa de eid (1-80 caracteres [A-Za-z0-9_-]).');
  if (!rateOk(p.rate.event, 30, 5000, t)) {
    return conn.sendError('rate-limited', 'Eventos: no máximo 30 a cada 5 segundos.');
  }
  const dedupeKey = p.pid + ':' + eid;
  if (room.seenEvents.has(dedupeKey)) return;              // duplicado: ignora em silêncio

  if (kind === 'goal-sync-req') {
    room.markSeen(dedupeKey);
    for (const goal of room.goalPages()) {
      conn.send({ t: 'event', kind: 'goal-state', eid: 'srv-' + crypto.randomBytes(6).toString('hex'),
                  from: 'server', goal, serverTs: t });
    }
    return;
  }
  if (kind === 'world-sync-req') {
    room.markSeen(dedupeKey);
    room.rev++;
    conn.send({ t: 'world', rev: room.rev, serverTs: t, ...room.worldSnapshot() });
    return;
  }
  if (kind === 'catch') {
    const rawCopies = msg.copies !== undefined ? msg.copies : msg.n2;
    const copies = rawCopies === undefined ? 1 : Number(rawCopies);
    if (!Number.isInteger(copies) || copies < 1 || copies > 4) {
      return conn.sendError('invalid-event', 'catch: copies/n2 deve ser inteiro de 1 a 4.');
    }
    // somente os campos que o cliente envia/consome, validados
    const data = { copies, n2: copies };
    if (msg.fish !== undefined) {
      if (typeof msg.fish !== 'string' || !msg.fish.trim()) {
        return conn.sendError('invalid-event', 'catch: fish deve ser texto não vazio.');
      }
      data.fish = cleanStr(msg.fish, 80, 'um peixe');
    }
    const rar = cleanIdStr(msg.rarity, 32); if (rar) data.rarity = rar;
    if (typeof msg.mut === 'string') data.mut = cleanStr(msg.mut, 48, '');
    const kg = Number(msg.kg);
    if (msg.kg !== undefined && msg.kg !== null) {
      if (!Number.isFinite(kg) || kg < 0 || kg > 100000) {
        return conn.sendError('invalid-event', 'catch: kg deve ser número entre 0 e 100000.');
      }
      data.kg = Math.round(kg * 10) / 10;
    }
    if (msg.x !== undefined && msg.x !== null && Number.isFinite(Number(msg.x))) data.x = clamp(Math.round(Number(msg.x)), -COORD_LIMIT, COORD_LIMIT);
    if (msg.y !== undefined && msg.y !== null && Number.isFinite(Number(msg.y))) data.y = clamp(Math.round(Number(msg.y)), -COORD_LIMIT, COORD_LIMIT);
    if (msg.v !== undefined) data.v = bool01(msg.v);
    room.markSeen(dedupeKey);
    // meta coletiva autoritativa: conta UMA vez por (pid, eid)
    room.goal.catches += copies;
    const part = room.goal.parts.get(p.pid) || { pid: p.pid, n: p.name || 'Pescador', c: 0 };
    part.n = p.name || part.n; part.c += copies;
    room.goal.parts.set(p.pid, part);
    room.broadcast({ t: 'event', kind, eid, from: p.pid, fromSessionId: p.sessionId,
                     name: p.name, serverTs: t, ...data }, p.pid);
    room.broadcastGoal();   // todos (inclusive quem pescou), paginado se preciso
    return;
  }
  // trade-*: destino e tid obrigatórios e validados; entrega só ao destinatário
  const to = typeof msg.to === 'string' ? msg.to : '';
  const tid = typeof msg.tid === 'string' ? msg.tid : '';
  if (!PID_RE.test(to) || !/^[A-Za-z0-9_-]{1,64}$/.test(tid)) {
    return conn.sendError('invalid-event', 'trade-*: precisa de `to` (pid/sessionId do destinatário) e `tid` válidos.');
  }
  const data = { to, tid };
  if (msg.offer !== undefined) {
    const o = msg.offer;
    if (!o || typeof o !== 'object' || Array.isArray(o)) {
      return conn.sendError('invalid-event', 'trade-offer: offer deve ser objeto {uid, fishId, label}.');
    }
    data.offer = {
      uid: cleanStr(typeof o.uid === 'string' ? o.uid : '', 64, ''),
      fishId: cleanIdStr(o.fishId, 48) || '',
      label: cleanStr(typeof o.label === 'string' ? o.label : '', 120, ''),
    };
  }
  room.markSeen(dedupeKey);
  const target = room.players.get(to) ||
    [...room.players.values()].find(pl => pl.sessionId === to);
  if (!target) return conn.sendError('player-not-found', 'Destinatário da troca não está na sala.');
  if (target.pid === p.pid) return conn.sendError('invalid-event', 'trade-*: destinatário é você mesmo.');
  if (!target.conn || target.conn.closed || target.stale) {
    return conn.sendError('player-unavailable', 'Destinatário está reconectando; tente a troca de novo quando ele voltar.');
  }
  target.conn.send({ t: 'event', kind, eid, from: p.pid, fromSessionId: p.sessionId,
                     name: p.name, serverTs: t, ...data });
}

// Botão de teste (redemoinho/evento oceânico): conectado, quem cria é o
// SERVIDOR — e só em modo dev (OO_ALLOW_TEST_EVENTS=1). Fora disso, recusa
// explícita: o cliente nunca deve criar o evento local achando que valeu.
function handleTestEvent(conn, kind) {
  const p = conn.player, room = conn.room, t = now();
  if (!CFG.allowTestEvents) {
    return conn.sendError('test-event-disabled',
      'Evento de teste desativado neste servidor: conectado, o redemoinho/eventos são criados pelo servidor no horário dele. (Desenvolvimento: OO_ALLOW_TEST_EVENTS=1.)');
  }
  if (!rateOk(p.rate.test, 6, 10000, t)) {
    return conn.sendError('rate-limited', 'Teste: no máximo 6 pedidos a cada 10 segundos.');
  }
  if (kind.includes('whirlpool')) {
    if (room.whirlpool.active) {
      return conn.sendError('whirlpool-active', 'Já há um redemoinho ativo nesta sala.');
    }
    startWhirlpool(room, t, p.hasState ? { x: p.x, y: p.y } : null);
    return;
  }
  if (room.ev) return conn.sendError('event-active', 'Já há um evento oceânico ativo nesta sala.');
  startOceanEvent(room, t);
}

function handleAuroraTotem(conn) {
  const room = conn.room;
  if (!rateOk(conn.player.rate.aurora, 3, 10000, now())) {
    return conn.sendError('rate-limited', 'Totem de Aurora: pedidos demais seguidos.');
  }
  if (!isNightTod(room.tod)) {
    return conn.sendError('not-night', 'O Totem de Aurora só funciona à noite (19h30–5h do mundo).');
  }
  if (room.aurora) return conn.sendError('aurora-active', 'A Aurora já está ativa nesta sala.');
  room.aurora = true;
  console.log(`[sala ${room.id}] Aurora ativada por totem (${conn.player.pid})`);
  room.broadcastWorld();   // todos, inclusive quem usou o totem
}

function handleMessage(conn, msg) {
  const t = msg.t;
  if (conn.replaced) return;                       // conexão antiga substituída
  if (conn.player && conn.player.conn !== conn) return;
  if (t === 'ping') {
    const ts = (typeof msg.ts === 'number' && Number.isFinite(msg.ts)) ||
               (typeof msg.ts === 'string' && msg.ts.length <= 32) ? msg.ts : null;
    conn.send({ t: 'pong', ts, serverTs: now() });
    return;
  }
  if (t === 'hello') return handleHello(conn, msg);
  if (!conn.player) return conn.sendError('not-joined', 'Envie {t:"hello",...} antes de qualquer outra mensagem.');
  switch (t) {
    case 'state': return handleState(conn, msg);
    case 'chat': return handleChat(conn, msg);
    case 'event': return handleEvent(conn, msg);
    case 'aurora-totem': return handleAuroraTotem(conn);
    case 'whirlpool-test': case 'test-whirlpool': case 'spawn-whirlpool':
    case 'ocean-event-test': case 'test-ocean-event': case 'test-event':
      return handleTestEvent(conn, t);
    case 'leave': {
      const room = conn.room, p = conn.player;
      conn.player = null; conn.room = null;
      removePlayer(room, p, true);   // saída definitiva: player-leave imediato, sem grace
      conn.close(1000);
      return;
    }
    default:
      return conn.sendError('unknown-message', `Tipo de mensagem desconhecido: ${String(t).slice(0, 32)}`);
  }
}

// ------------------------------------------------------------------ HTTP/WS
function headerHasToken(value, token) {
  return String(value || '').toLowerCase().split(',').map(x => x.trim()).includes(token);
}
function rejectUpgrade(socket, status, extra) {
  try {
    socket.write(`HTTP/1.1 ${status}\r\nConnection: close\r\n${extra || ''}\r\n`);
  } catch (e) {}
  socket.destroy();
}
function createServer() {
  const server = http.createServer((req, res) => {
    // Tentativa de WebSocket sem os headers completos cai aqui (o Node só
    // emite 'upgrade' com Connection: Upgrade): recusa explícita, nunca health.
    if (req.headers.upgrade || req.headers['sec-websocket-key']) {
      res.writeHead(400, { 'Content-Type': 'application/json; charset=utf-8', Connection: 'close' });
      res.end(JSON.stringify({ ok: false, error: 'bad-websocket-handshake' }));
      return;
    }
    let pathname = '/';
    try { pathname = new URL(req.url, 'http://localhost').pathname; } catch (e) {}
    if (pathname === '/' || pathname === '/health') {
      if (req.method !== 'GET' && req.method !== 'HEAD') {
        res.writeHead(405, { 'Content-Type': 'application/json; charset=utf-8', Allow: 'GET, HEAD' });
        res.end(JSON.stringify({ ok: false, error: 'method-not-allowed' }));
        return;
      }
      let players = 0, online = 0, reconnecting = 0;
      for (const r of rooms.values()) {
        for (const pl of r.players.values()) {
          players++;
          if (pl.stale) reconnecting++; else online++;
        }
      }
      const body = JSON.stringify({
        ok: true, service: 'ocean-odyssey-server', version: VERSION,
        rooms: rooms.size, players, online, reconnecting,
        connections: conns.size,
        uptime: Math.floor((now() - startedAt) / 1000),
      });
      res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
      res.end(req.method === 'HEAD' ? undefined : body);
    } else {
      res.writeHead(404, { 'Content-Type': 'application/json; charset=utf-8' });
      res.end(JSON.stringify({ ok: false, error: 'not-found' }));
    }
  });
  server.headersTimeout = 10000;
  server.requestTimeout = 15000;
  server.on('upgrade', (req, socket, head) => {
    socket.on('error', () => {});
    let pathname = '';
    try { pathname = new URL(req.url, 'http://localhost').pathname; } catch (e) {}
    if (req.method !== 'GET') return rejectUpgrade(socket, '405 Method Not Allowed', 'Allow: GET\r\n');
    if (pathname !== '/' && pathname !== '/ws') return rejectUpgrade(socket, '404 Not Found');
    if (!headerHasToken(req.headers.upgrade, 'websocket') ||
        !headerHasToken(req.headers.connection, 'upgrade')) {
      return rejectUpgrade(socket, '400 Bad Request');
    }
    if (String(req.headers['sec-websocket-version'] || '') !== '13') {
      return rejectUpgrade(socket, '426 Upgrade Required', 'Sec-WebSocket-Version: 13\r\n');
    }
    const key = req.headers['sec-websocket-key'];
    if (typeof key !== 'string' || Buffer.from(key, 'base64').length !== 16) {
      return rejectUpgrade(socket, '400 Bad Request');
    }
    if (!originAllowed(req.headers.origin)) {
      return rejectUpgrade(socket, '403 Forbidden');
    }
    if (conns.size >= CFG.maxConnections) return rejectUpgrade(socket, '503 Service Unavailable');
    const accept = crypto.createHash('sha1').update(key + WS_GUID).digest('base64');
    socket.write(
      'HTTP/1.1 101 Switching Protocols\r\n' +
      'Upgrade: websocket\r\n' +
      'Connection: Upgrade\r\n' +
      'Sec-WebSocket-Accept: ' + accept + '\r\n\r\n');
    socket.setNoDelay(true);
    const conn = new Conn(socket);
    conns.add(conn);
    socket.on('close', () => conns.delete(conn));
    if (head && head.length) conn._onData(head);
  });
  return server;
}

const conns = new Set();
// tick global: mundo das salas + heartbeat de protocolo (ping a cada 30s)
const tickTimer = setInterval(() => {
  const t = now();
  for (const room of [...rooms.values()]) {
    try { tickRoom(room, t); } catch (e) { console.error('[erro] tick:', e && e.message); }
  }
}, 250);
tickTimer.unref();
const pingTimer = setInterval(() => {
  const t = now();
  for (const conn of conns) {
    if (conn.closed) continue;
    if (!conn.player && t - conn.createdAt > CFG.helloTimeoutSec * 1000) {
      conn.close(1008, 'hello-timeout'); continue;   // conectou e nunca entrou
    }
    if (t - conn.lastActivity > 90000) { conn.socket.destroy(); continue; }
    if (!conn._lastPingAt || t - conn._lastPingAt >= 30000) {
      conn._lastPingAt = t;
      conn._sendFrame(0x9, Buffer.alloc(0));
    }
  }
}, 1000);
pingTimer.unref();

if (require.main === module) {
  const server = createServer();
  server.listen(CFG.port, CFG.host, () => {
    console.log(`[ocean-odyssey] servidor v${VERSION} ouvindo em ${CFG.host}:${CFG.port} (health: GET /)`);
  });
  const shutdown = () => { console.log('[ocean-odyssey] encerrando...'); server.close(() => process.exit(0)); setTimeout(() => process.exit(0), 3000).unref(); };
  process.on('SIGTERM', shutdown);
  process.on('SIGINT', shutdown);
}

module.exports = { createServer, rooms, CFG, VERSION, originAllowed, ALLOWED_ORIGINS };
