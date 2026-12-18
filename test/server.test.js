'use strict';
/*
 * Teste automatizado do servidor Ocean Odyssey (sem dependências).
 * Sobe o server.js de verdade num processo filho, com relógios curtos via env,
 * e conversa com ele por um cliente WebSocket mínimo próprio (frames mascarados).
 * Rodar: npm test   (ou: node test/server.test.js)
 */
const net = require('net');
const fs = require('fs');
const os = require('os');
// testes legados: sem persistência em disco e sem intervalo mínimo de
// captura (a seção v17.2 liga os dois explicitamente nos seus servidores)
process.env.OO_STATE_FILE = 'off';
process.env.OO_CATCH_MIN_INTERVAL_MS = '0';
const http = require('http');
const crypto = require('crypto');
const { spawn } = require('child_process');
const path = require('path');
const srv = require('../server.js');   // unit: agenda da Bolsa + filtro (sem escutar)

const PORT = 18000 + Math.floor(Math.random() * 2000);
let passed = 0, failed = 0;
const TEST_STARTED_AT = Date.now();
let lastCheck = '(início)';
const CHILDREN = new Set();
const CLIENTS = new Set();
function check(name, cond, extra) {
  lastCheck = name;
  if (cond) { passed++; console.log('  ok  ' + name); }
  else { failed++; console.log('FALHA ' + name + (extra ? ' — ' + extra : '')); }
}
// Harness anti-travamento (v18.1.1): watchdog global + registro de filhos/
// clientes + kill com escalada SIGTERM->SIGKILL. Antes, uma exceção ou um
// filho órfão segurando porta fazia a suíte pendurar sem dizer onde.
function spawnTracked(...args) {
  const proc = spawn(...args);
  CHILDREN.add(proc);
  proc.once('exit', () => CHILDREN.delete(proc));
  return proc;
}
function killProc(proc, timeoutMs) {
  if (!proc || proc.exitCode !== null || proc.signalCode) {
    return Promise.resolve();
  }
  return new Promise(resolve => {
    let done = false;
    const finish = () => { if (!done) { done = true; resolve(); } };
    proc.once('exit', finish);
    try { proc.kill('SIGTERM'); } catch (e) { finish(); return; }
    setTimeout(() => {
      try { proc.kill('SIGKILL'); } catch (e) {}
      setTimeout(finish, 1000).unref();
    }, timeoutMs || 2500).unref();
  });
}
async function cleanupHarness() {
  for (const c of [...CLIENTS]) {
    try { if (c.sock) c.sock.destroy(); } catch (e) {}
  }
  CLIENTS.clear();
  await Promise.all([...CHILDREN].map(proc => killProc(proc, 1500)));
}
async function withTimeout(label, ms, fn) {
  let timer = null;
  try {
    return await Promise.race([
      fn(),
      new Promise((_, reject) => {
        timer = setTimeout(() => reject(new Error(
          'timeout de seção (' + ms + 'ms): ' + label +
          ' | último check: ' + lastCheck)), ms);
      }),
    ]);
  } finally { if (timer) clearTimeout(timer); }
}
const TEST_TIMEOUT_MS = Number(process.env.OO_TEST_TIMEOUT_MS) || 150000;
const watchdog = setTimeout(() => {
  console.error('TIMEOUT GLOBAL DA SUÍTE (' + TEST_TIMEOUT_MS +
    'ms) | último check: ' + lastCheck +
    ' | passaram=' + passed + ' falharam=' + failed);
  cleanupHarness().finally(() => process.exit(2));
}, TEST_TIMEOUT_MS);
const sleep = ms => new Promise(r => setTimeout(r, ms));
const TOKENS = new Map();   // pid -> sessionToken mais recente (cliente v17.2)

// ------------------------------------------------ cliente WS mínimo (RFC6455)
class WsClient {
  constructor() {
    this.buf = Buffer.alloc(0);
    this.messages = [];        // JSONs recebidos
    this.waiters = [];
    this.pongs = 0;            // pong de protocolo
    this.closed = false;
    this.closeCode = null;     // código do frame close recebido
    this._closeWaiters = [];
  }
  connect(port, opts) {
    CLIENTS.add(this);
    const p = port || PORT;
    const o = opts || {};
    return new Promise((resolve, reject) => {
      const key = crypto.randomBytes(16).toString('base64');
      this.sock = net.connect(p, '127.0.0.1', () => {
        this.sock.write(
          'GET ' + (o.path || '/') + ' HTTP/1.1\r\nHost: 127.0.0.1:' + p + '\r\nUpgrade: websocket\r\n' +
          'Connection: Upgrade\r\nSec-WebSocket-Key: ' + key + '\r\nSec-WebSocket-Version: 13\r\n' +
          (o.origin ? 'Origin: ' + o.origin + '\r\n' : '') + '\r\n');
      });
      let handshaked = false;
      this.sock.on('data', d => {
        if (!handshaked) {
          const idx = d.indexOf('\r\n\r\n');
          const head = d.slice(0, idx).toString();
          if (!head.includes('101')) return reject(new Error('handshake falhou: ' + head));
          handshaked = true;
          resolve();
          d = d.slice(idx + 4);
          if (!d.length) return;
        }
        this.buf = Buffer.concat([this.buf, d]);
        this._parse();
      });
      this.sock.on('close', () => {
        this.closed = true;
        this._closeWaiters.splice(0).forEach(f => f(this.closeCode));
      });
      this.sock.on('error', e => { if (!handshaked) reject(e); });
    });
  }
  _parse() {
    for (;;) {
      const b = this.buf;
      if (b.length < 2) return;
      const opcode = b[0] & 0x0f;
      let len = b[1] & 0x7f, off = 2;
      if (len === 126) { if (b.length < 4) return; len = b.readUInt16BE(2); off = 4; }
      else if (len === 127) { if (b.length < 10) return; len = Number(b.readBigUInt64BE(2)); off = 10; }
      if (b.length < off + len) return;
      const payload = b.slice(off, off + len);
      this.buf = b.slice(off + len);
      if (opcode === 0xA) { this.pongs++; continue; }
      if (opcode === 0x9) { this._frame(0xA, payload); continue; }
      if (opcode === 0x8) {
        this.closed = true;
        if (payload.length >= 2) this.closeCode = payload.readUInt16BE(0);
        this._closeWaiters.splice(0).forEach(f => f(this.closeCode));
        continue;
      }
      if (opcode === 0x1) {
        let msg; try { msg = JSON.parse(payload.toString('utf8')); } catch (e) { continue; }
        if (msg.t === 'welcome' && msg.sessionToken) TOKENS.set(msg.pid, msg.sessionToken);
        this.messages.push(msg);
        this.waiters = this.waiters.filter(w => !w(msg));
      }
    }
  }
  _frame(opcode, payload, fin) {
    const mask = crypto.randomBytes(4);
    const len = payload.length;
    let head;
    if (len < 126) { head = Buffer.alloc(2); head[1] = 0x80 | len; }
    else if (len < 65536) { head = Buffer.alloc(4); head[1] = 0x80 | 126; head.writeUInt16BE(len, 2); }
    else { head = Buffer.alloc(10); head[1] = 0x80 | 127; head.writeBigUInt64BE(BigInt(len), 2); }
    head[0] = (fin === false ? 0 : 0x80) | opcode;
    const masked = Buffer.from(payload);
    for (let i = 0; i < masked.length; i++) masked[i] ^= mask[i & 3];
    this.sock.write(Buffer.concat([head, mask, masked]));
  }
  send(obj) {
    if (obj && obj.t === 'hello') {
      obj = { ...obj };
      if ('stok' in obj) { if (obj.stok === null) delete obj.stok; }
      else if (TOKENS.has(obj.pid)) obj.stok = TOKENS.get(obj.pid);
    }
    this._frame(0x1, Buffer.from(JSON.stringify(obj), 'utf8'));
  }
  sendRaw(text) { this._frame(0x1, Buffer.from(text, 'utf8')); }
  sendFragmented(obj) {
    const s = Buffer.from(JSON.stringify(obj), 'utf8');
    const half = Math.floor(s.length / 2);
    this._frame(0x1, s.slice(0, half), false);
    this._frame(0x0, s.slice(half), true);
  }
  pingFrame() { this._frame(0x9, Buffer.from('oi')); }
  closeFrame(code) { const b = Buffer.alloc(2); b.writeUInt16BE(code || 1000, 0); this._frame(0x8, b); }
  // frame cru p/ testes de protocolo (sem máscara, RSV, binário, UTF-8 inválido...)
  rawFrame(opcode, payload, opts) {
    const o = opts || {};
    const mask = crypto.randomBytes(4);
    const len = payload.length;
    let head;
    if (len < 126) { head = Buffer.alloc(2); head[1] = len; }
    else if (len < 65536) { head = Buffer.alloc(4); head[1] = 126; head.writeUInt16BE(len, 2); }
    else { head = Buffer.alloc(10); head[1] = 127; head.writeBigUInt64BE(BigInt(len), 2); }
    head[0] = (o.fin === false ? 0 : 0x80) | (o.rsv || 0) | opcode;
    if (o.masked === false) { this.sock.write(Buffer.concat([head, payload])); return; }
    head[1] |= 0x80;
    const masked = Buffer.from(payload);
    for (let i = 0; i < masked.length; i++) masked[i] ^= mask[i & 3];
    this.sock.write(Buffer.concat([head, mask, masked]));
  }
  waitClosed(timeoutMs) {
    if (this.closed && this.closeCode !== null) return Promise.resolve(this.closeCode);
    return new Promise((resolve, reject) => {
      const to = setTimeout(() => reject(new Error('timeout esperando close')), timeoutMs || 4000);
      this._closeWaiters.push(code => { clearTimeout(to); resolve(code); });
    });
  }
  destroy() { this.sock.destroy(); }
  // espera uma mensagem (já recebida ou futura) que passe no predicado
  waitFor(pred, timeoutMs, label) {
    const found = this.messages.find(pred);
    if (found) return Promise.resolve(found);
    return new Promise((resolve, reject) => {
      const to = setTimeout(() => reject(new Error('timeout esperando: ' + label)), timeoutMs || 5000);
      this.waiters.push(msg => {
        if (pred(msg)) { clearTimeout(to); resolve(msg); return true; }
        return false;
      });
    });
  }
  count(pred) { return this.messages.filter(pred).length; }
}

// v18.1.1: cliente mescla catch-session-window na agenda local e ecoa o
// challengeId mais recente nas amostras (protocolo novo do servidor)
function mergeCatchWindows(client, ticket) {
  if (!ticket || !ticket.session) return;
  if (!ticket._challenge && ticket.session.challenge) {
    ticket._challenge = ticket.session.challenge;
  }
  ticket._mergeIdx = ticket._mergeIdx || new Map();
  const fromIdx = ticket._mergeIdx.get(client) || 0;
  for (let i = fromIdx; i < client.messages.length; i++) {
    const m = client.messages[i];
    if (m.t !== 'catch-session-window' || m.ticketId !== ticket.ticketId) {
      continue;
    }
    const win = m.window || {};
    for (const e of win.schedule || []) {
      if (!ticket.session.schedule.some(x => x.atMs === e.atMs)) {
        ticket.session.schedule.push(e);
      }
    }
    ticket.session.schedule.sort((a, b) => a.atMs - b.atMs);
    if (win.challenge) ticket._challenge = win.challenge;
  }
  ticket._mergeIdx.set(client, client.messages.length);
}
function rawHandshake(port, request) {
  return new Promise((resolve, reject) => {
    const sock = net.connect(port, '127.0.0.1', () => sock.write(request));
    let data = '';
    const to = setTimeout(() => { sock.destroy(); resolve(data.split('\r\n')[0] || ''); }, 2500);
    sock.on('data', d => {
      data += d.toString();
      if (data.includes('\r\n\r\n') || data.length > 512) {
        clearTimeout(to); sock.destroy();
        resolve(data.split('\r\n')[0] || '');
      }
    });
    sock.on('error', () => { clearTimeout(to); resolve(data.split('\r\n')[0] || ''); });
  });
}
const hsReq = (port, extra) =>
  'GET / HTTP/1.1\r\nHost: 127.0.0.1:' + port + '\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n' +
  'Sec-WebSocket-Key: ' + crypto.randomBytes(16).toString('base64') + '\r\nSec-WebSocket-Version: 13\r\n' +
  (extra || '') + '\r\n';

function httpGet(pathname, port) {
  return new Promise((resolve, reject) => {
    http.get({ host: '127.0.0.1', port: port || PORT, path: pathname }, res => {
      let body = '';
      res.on('data', d => body += d);
      res.on('end', () => resolve({ status: res.statusCode, body }));
    }).on('error', reject);
  });
}

async function main() {
  const server = spawnTracked(process.execPath, [path.join(__dirname, '..', 'server.js')], {
    env: { ...process.env, PORT: String(PORT),
           OO_FIRST_EVENT_SEC: '1', OO_WHIRLPOOL_FIRST_SEC: '1',
           OO_GRACE_SEC: '1', OO_START_TOD: '20' },   // noite: dá p/ testar o totem
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  server.stderr.on('data', d => process.stderr.write('[server] ' + d));
  if (process.env.OO_TEST_VERBOSE) server.stdout.on('data', d => process.stderr.write('[server] ' + d));
  try {
    // espera o health responder
    let health = null;
    for (let i = 0; i < 50 && !health; i++) {
      try { health = await httpGet('/'); } catch (e) { await sleep(100); }
    }
    check('health GET / responde ok', !!health && JSON.parse(health.body).ok === true, health && health.body);

    const room = 'sala-teste';
    const hello = (pid, name) => ({ t: 'hello', pid, sessionId: 'sessao-' + pid.slice(-1), name, room, level: 12,
      appearance: { o: 'azul', sk: 'clara', ha: 'preto', ht: '', hs: 'curto' }, rod: 'vara-teste', boat: null });

    // --- A entra: welcome + snapshot
    const A = new WsClient(); await A.connect();
    A.send(hello('jogador-a', 'Alice'));
    const welA = await A.waitFor(m => m.t === 'welcome', 5000, 'welcome A');
    check('welcome A: pid/room/worldId/rev', welA.pid === 'jogador-a' && welA.room === room && !!welA.worldId && typeof welA.rev === 'number');
    check('welcome A: snapshot inclui só A', welA.players.length === 1 && welA.players[0].pid === 'jogador-a');
    check('welcome A: world com tod/weather/aurora(0)/ev/nextEventAt/whirlpool(null inativo)',
      typeof welA.world.tod === 'number' && typeof welA.world.weather === 'string' &&
      welA.world.aurora === 0 && 'ev' in welA.world && 'nextEventAt' in welA.world &&
      welA.world.whirlpool === null && typeof welA.world.whirlpoolNextAt === 'number');
    check('welcome A: sessionToken emitido (v17.2, >=40 chars)',
      typeof welA.sessionToken === 'string' && welA.sessionToken.length >= 40);
    check('welcome A: goal zerado {catches:0,parts:[]}',
      welA.goal.catches === 0 && Array.isArray(welA.goal.parts) && welA.goal.parts.length === 0);

    // --- B entra: snapshot com os dois, A recebe player-join uma vez
    const B = new WsClient(); await B.connect();
    B.send(hello('jogador-b', 'Bruno'));
    const welB = await B.waitFor(m => m.t === 'welcome', 5000, 'welcome B');
    check('welcome B: snapshot com A e B', welB.players.length === 2 &&
      welB.players.some(p => p.pid === 'jogador-a') && welB.players.some(p => p.pid === 'jogador-b'));
    check('snapshot traz sessionId além de pid',
      welB.players.find(p => p.pid === 'jogador-a').sessionId === 'sessao-a' &&
      welB.players.find(p => p.pid === 'jogador-b').sessionId === 'sessao-b');
    await A.waitFor(m => m.t === 'player-join' && m.player.pid === 'jogador-b', 5000, 'join B em A');
    await sleep(200);
    check('player-join de B chegou 1x em A (sem duplicar)',
      A.count(m => m.t === 'player-join' && m.player.pid === 'jogador-b') === 1);
    check('player-join traz sessionId',
      A.messages.find(m => m.t === 'player-join').player.sessionId === 'sessao-b');

    // --- estado: retransmissão validada + seq velho descartado
    const stateA = (seq, x, y, extra) => ({ t: 'state', seq, x, y, vx: 0, vy: 0, dir: 'right',
      state: 'walk', vertigo: false, inBoat: false, angle: 0, rod: 'vara-teste', rodState: '',
      bobber: null, appearance: { o: 'azul', sk: 'clara', ha: 'preto', ht: '', hs: 'curto' },
      level: 12, name: 'Alice', ...(extra || {}) });
    A.send(stateA(5, 100, 50));
    const stB = await B.waitFor(m => m.t === 'player-state' && m.player.pid === 'jogador-a' && m.player.seq === 5, 5000, 'state A em B');
    check('player-state retransmitido com posição e serverTs', stB.player.x === 100 && stB.player.y === 50 && typeof stB.serverTs === 'number');
    check('player-state traz sessionId', stB.player.sessionId === 'sessao-a');
    A.send(stateA(4, 999, 999));   // seq velho
    await sleep(300);
    check('seq velho descartado', B.count(m => m.t === 'player-state' && m.player.seq === 4) === 0);

    // --- anti-salto: 5000px instantâneo vira clamp suave; teleport:true libera
    A.send(stateA(6, 5000, 50));
    const stJump = await B.waitFor(m => m.t === 'player-state' && m.player.seq === 6, 5000, 'salto clampado');
    check('salto impossível clampado (não chegou em 5000)', stJump.player.x < 600, 'x=' + stJump.player.x);
    A.send(stateA(7, 1000, 50, { teleport: true }));
    const stTp = await B.waitFor(m => m.t === 'player-state' && m.player.seq === 7, 5000, 'teleport');
    check('teleport:true aceito em 1000', stTp.player.x === 1000);

    // --- TODOS os campos visuais cliente->servidor->outro cliente, conteúdo exato
    A.send(stateA(8, 1010, 60, { vx: 120, vy: -40, dir: 'left', state: 'barco',
      vertigo: 0, inBoat: 1, boat: 'veleiro', angle: 1.23, boatSpeed: -123,
      rod: 'vara-x', lastRod: 'vara-y', rodState: 'waiting', bobber: [1111, 222],
      moving: 1, diving: 1, suit: 'thermal', mask: 3, tank: 4, level: 33,
      appearance: { o: '#112233', sk: 'morena', ha: 'loiro', ht: 'pirata', hs: 'longo' } }));
    const full = (await B.waitFor(m => m.t === 'player-state' && m.player.seq === 8, 5000, 'state completo')).player;
    check('campos visuais preservados (moving/diving/boatSpeed/suit/mask/tank/lastRod/boat/angle)',
      full.moving === 1 && full.diving === 1 && full.boatSpeed === -123 && full.suit === 'thermal' &&
      full.mask === 3 && full.tank === 4 && full.lastRod === 'vara-y' && full.boat === 'veleiro' &&
      Math.abs(full.angle - 1.23) < 0.01 && full.inBoat === 1 && full.vertigo === 0 &&
      full.dir === 'left' && full.state === 'barco' && full.rod === 'vara-x' &&
      full.rodState === 'waiting' && full.level === 33 && full.name === 'Alice' &&
      full.presence === 'online' && full.hasState === true && typeof full.cid === 'string' && !!full.cid,
      JSON.stringify(full));
    check('aparência preservada campo a campo',
      full.appearance.o === '#112233' && full.appearance.sk === 'morena' &&
      full.appearance.ha === 'loiro' && full.appearance.ht === 'pirata' && full.appearance.hs === 'longo');
    check('boia [x,y] entra e sai [x,y] (canônico)', JSON.stringify(full.bobber) === '[1111,222]');
    A.send(stateA(9, 1010, 60, { rodState: 'bite', bobber: { x: 1050, y: 120 } }));
    const bobObj = (await B.waitFor(m => m.t === 'player-state' && m.player.seq === 9, 5000, 'boia objeto')).player;
    check('boia {x,y} (legado) aceita e sai [x,y]', JSON.stringify(bobObj.bobber) === '[1050,120]');
    A.send(stateA(9, 2000, 2000));           // seq duplicado
    A.send(stateA(8, 2000, 2000));           // seq fora de ordem (velho)
    await sleep(250);
    check('seq duplicado/fora de ordem descartados',
      B.count(m => m.t === 'player-state' && m.player.seq === 9) === 1 &&
      B.count(m => m.t === 'player-state' && m.player.seq === 8) === 1);
    A.send(stateA(11, 1010, 60, { vx: 5000, vy: 0, dir: 'diagonal', state: 'voando',
      rodState: 'dancando', suit: 'hack', mask: 99, tank: 'x',
      appearance: { o: 'red', sk: '<script>', ha: 'loiro', ht: 'pirata', hs: 'longo' } }));
    const inv = (await B.waitFor(m => m.t === 'player-state' && m.player.seq === 11, 5000, 'state inválido')).player;
    check('campos inválidos saneados sem inventar (suit/mask/tank/dir/state/rodState/aparência/velocidade)',
      inv.suit === '' && inv.mask === 9 && inv.tank === 4 && inv.dir === 'right' &&
      inv.state === 'barco' && inv.rodState === 'bite' && inv.appearance.o === '#112233' &&
      inv.appearance.sk === 'clara' && Math.hypot(inv.vx, inv.vy) <= 900, JSON.stringify(inv));
    A.send(stateA(12, 1010, 60));
    await B.waitFor(m => m.t === 'player-state' && m.player.seq === 12, 5000, 'state normal de volta');
    A.send(stateA(13, 3000, 60, { teleport: 1 }));   // cliente envia 1, não true
    const tp1 = (await B.waitFor(m => m.t === 'player-state' && m.player.seq === 13, 5000, 'teleport 1')).player;
    check('teleport:1 (formato do cliente) aceito e retransmitido', tp1.x === 3000 && tp1.teleport === 1);
    A.send(stateA(14, 1010, 60, { teleport: true }));
    await B.waitFor(m => m.t === 'player-state' && m.player.seq === 14, 5000, 'volta teleport');
    A.send(stateA(15, 'abc', 60));           // posição impossível/inválida
    await sleep(200);
    check('posição não-numérica descartada', B.count(m => m.t === 'player-state' && m.player.seq === 15) === 0);

    // --- chat (fragmentado) + eco p/ remetente
    A.sendFragmented({ t: 'chat', mid: 'chat-1', text: 'olá, sala!' });
    const chatB = await B.waitFor(m => m.t === 'chat' && m.mid === 'chat-1', 5000, 'chat em B');
    check('chat fragmentado entregue a B com from/name', chatB.from === 'jogador-a' && chatB.name === 'Alice' && chatB.text === 'olá, sala!');
    await A.waitFor(m => m.t === 'chat' && m.mid === 'chat-1', 5000, 'eco chat em A');
    check('chat ecoa p/ o remetente (dedupe por mid)', true);

    // --- rate limit de chat: B manda 4 de uma vez, só 3 passam
    for (let i = 1; i <= 4; i++) B.send({ t: 'chat', mid: 'spam-' + i, text: 'spam ' + i });
    await B.waitFor(m => m.t === 'error' && m.code === 'rate-limited', 5000, 'rate-limit chat');
    await sleep(200);
    check('chat rate limit 3/3s (4ª barrada)', A.count(m => m.t === 'chat' && String(m.mid).startsWith('spam-')) === 3);

    // --- evento catch: retransmite, conta meta 1x por eid, goal-state p/ todos
    A.send({ t: 'event', kind: 'catch', eid: 'catch-1', fish: 'Peixe-Galo Real', rarity: 'Epico', n2: 2, kg: 10.5 });
    const catchB = await B.waitFor(m => m.t === 'event' && m.kind === 'catch' && m.eid === 'catch-1', 5000, 'catch em B');
    check('catch retransmitido com from/name e extras preservados (fish/rarity/kg/n2/eid)',
      catchB.from === 'jogador-a' && catchB.name === 'Alice' && catchB.fish === 'Peixe-Galo Real' &&
      catchB.rarity === 'Epico' && catchB.kg === 10.5 && catchB.n2 === 2 && catchB.copies === 2);
    const goalA = await A.waitFor(m => m.t === 'event' && m.kind === 'goal-state' && m.goal.catches === 2, 5000, 'goal-state em A');
    check('goal-state: catches=2, parts=[{pid,n,c}]',
      goalA.goal.parts.length === 1 && goalA.goal.parts[0].pid === 'jogador-a' &&
      goalA.goal.parts[0].n === 'Alice' && goalA.goal.parts[0].c === 2, JSON.stringify(goalA.goal));
    A.send({ t: 'event', kind: 'catch', eid: 'catch-1', fish: 'Peixe-Galo Real', rarity: 'Epico', copies: 2 }); // duplicado
    await sleep(300);
    check('catch duplicado (mesmo eid) não retransmite nem conta de novo',
      B.count(m => m.t === 'event' && m.kind === 'catch') === 1);
    B.send({ t: 'event', kind: 'goal-sync-req', eid: 'gs-1' });
    const goalSync = await B.waitFor(m => m.t === 'event' && m.kind === 'goal-state' && m.from === 'server' && m.goal.catches === 2, 5000, 'goal-sync');
    check('goal-sync-req responde snapshot da meta', goalSync.goal.parts[0].c === 2);

    // --- trade legado (sem perfil) desligado na v18.1
    A.send({ t: 'event', kind: 'trade-req', eid: 'trade-1', to: 'sessao-b', tid: 't1' });
    const tradeErr = await A.waitFor(m => m.t === 'error' &&
      m.code === 'trade-requires-profile', 5000, 'trade legado recusado');
    await sleep(200);
    check('v18.1 trade-req legado recusado (trade-requires-profile), nada entregue',
      !!tradeErr && B.count(m => m.t === 'event' && m.kind === 'trade-req') === 0);

    // --- mundo igual p/ os dois + evento forçado + redemoinho
    const worldEvA = await A.waitFor(m => m.t === 'world' && m.ev && m.goal && m.goal.catches === 2, 8000, 'world com evento em A');
    const worldEvB = await B.waitFor(m => m.t === 'world' && m.ev && m.ev.wid === worldEvA.ev.wid, 8000, 'world com evento em B');
    check('evento oceânico forçado (env 1s) igual p/ A e B',
      worldEvA.ev.defId === worldEvB.ev.defId && worldEvA.ev.x === worldEvB.ev.x &&
      worldEvA.ev.y === worldEvB.ev.y && !!worldEvA.ev.regionId && worldEvA.ev.endsAt > worldEvA.ev.startedAt);
    check('world periódico traz goal {catches,parts}', !!worldEvA.goal && worldEvA.goal.catches === 2 &&
      worldEvA.goal.parts[0].pid === 'jogador-a' && worldEvA.goal.parts[0].c === 2);
    check('world igual: weather/tod/aurora batem',
      worldEvA.weather === worldEvB.weather && Math.abs(worldEvA.tod - worldEvB.tod) < 0.2 &&
      worldEvA.aurora === worldEvB.aurora);
    const worldWp = await A.waitFor(m => m.t === 'world' && m.whirlpool && m.whirlpool.active, 8000, 'redemoinho ativo');
    check('redemoinho de Vertigo ativo (radius 78, endsAt futuro)',
      worldWp.whirlpool.radius === 78 && worldWp.whirlpool.endsAt > Date.now());

    // --- entrada tardia: C recebe evento + redemoinho + meta no welcome
    const C = new WsClient(); await C.connect();
    C.send(hello('jogador-c', 'Clara'));
    const welC = await C.waitFor(m => m.t === 'welcome', 5000, 'welcome C');
    check('entrada tardia: welcome traz o evento ativo (mesmo wid)', !!welC.world.ev && welC.world.ev.wid === worldEvA.ev.wid);
    check('entrada tardia: welcome traz redemoinho ativo', welC.world.whirlpool.active === true);
    check('entrada tardia: welcome traz meta (catches=2)', welC.goal.catches === 2 && welC.goal.parts.length === 1);
    check('entrada tardia: snapshot com 3 jogadores', welC.players.length === 3);
    check('entrada tardia: mesmo clima/hora/redemoinho (x/y/endsAt) de quem já estava',
      welC.world.weather === worldEvA.weather && Math.abs(welC.world.tod - worldEvA.tod) < 0.5 &&
      welC.world.whirlpool.x === worldWp.whirlpool.x && welC.world.whirlpool.y === worldWp.whirlpool.y &&
      welC.world.whirlpool.endsAt === worldWp.whirlpool.endsAt);
    const joinC = (await A.waitFor(m => m.t === 'player-join' && m.player.pid === 'jogador-c', 5000, 'join C em A')).player;
    check('snapshot antes do 1º state: ausente é neutro (x null, sem equipamento inventado)',
      joinC.hasState === false && joinC.x === null && joinC.y === null && joinC.suit === '' &&
      joinC.mask === null && joinC.tank === null && joinC.moving === 0 && joinC.diving === 0 &&
      joinC.boatSpeed === 0 && joinC.lastRod === '' && joinC.bobber === null &&
      joinC.presence === 'online', JSON.stringify(joinC));

    // --- totem de Aurora (mundo começou 20h = noite)
    A.send({ t: 'aurora-totem' });
    await B.waitFor(m => m.t === 'world' && m.aurora === 1, 5000, 'aurora em B');
    check('aurora-totem à noite ativa Aurora p/ sala', true);
    A.send({ t: 'aurora-totem' });
    const auroraErr = await A.waitFor(m => m.t === 'error' && m.code === 'aurora-active', 5000, 'aurora já ativa');
    check('segundo totem recusado (aurora-active)', !!auroraErr);

    // --- botão de teste conectado: recusa explícita (nunca cria local em silêncio)
    A.send({ t: 'whirlpool-test' });
    const testErr = await A.waitFor(m => m.t === 'error' && m.code === 'test-event-disabled', 5000, 'teste recusado');
    check('redemoinho de teste recusado sem OO_ALLOW_TEST_EVENTS', !!testErr);
    A.send({ t: 'event', kind: 'world-state', eid: 'ws-1', tod: 3, weather: 'Nevasca', aurora: 1 });
    A.send({ t: 'event', kind: 'room-close', eid: 'rc-1' });
    await sleep(250);
    check('world-state/room-close de cliente recusados (servidor é a autoridade)',
      A.count(m => m.t === 'error' && m.code === 'server-authoritative') === 2);
    A.send({ t: 'event', kind: 'trade-req', eid: 'trade-sem-to', tid: 't9' });
    A.send({ t: 'event', kind: 'catch', eid: 'catch-invalido', copies: 9 });
    await sleep(250);
    check('trade sem destino e catch inválido recusados',
      A.count(m => m.t === 'error' && m.code === 'invalid-event') >= 1 &&
      A.count(m => m.t === 'error' && m.code === 'catch-rejected' &&
        m.reason === 'invalid-copies') === 1);

    // --- ping JSON + ping de protocolo + JSON inválido + mensagem >64KB
    A.send({ t: 'ping', ts: 12345 });
    const pong = await A.waitFor(m => m.t === 'pong' && m.ts === 12345, 5000, 'pong JSON');
    check('ping JSON -> pong com ts e serverTs', typeof pong.serverTs === 'number');
    A.pingFrame();
    await sleep(200);
    check('ping de protocolo -> pong de protocolo', A.pongs >= 1);
    A.sendRaw('isso não é json {{{');
    await sleep(150);
    A.send({ t: 'ping', ts: 999 });
    await A.waitFor(m => m.t === 'pong' && m.ts === 999, 5000, 'pong após lixo');
    check('JSON inválido ignorado sem derrubar a conexão', true);
    const big = new WsClient(); await big.connect();
    big.sendRaw(JSON.stringify({ t: 'chat', mid: 'grande', text: 'x'.repeat(300000) }));
    check('mensagem >256KB encerra com 1009 (v18: import de perfil)', (await big.waitClosed()) === 1009);
    check('chat >256KB não foi entregue', B.count(m => m.t === 'chat' && m.mid === 'grande') === 0);

    // --- rate limit de state: rajada de 40, no máximo 30/s chegam
    const beforeStates = B.count(m => m.t === 'player-state' && m.player.pid === 'jogador-a');
    for (let i = 0; i < 40; i++) A.send(stateA(100 + i, 1000 + i, 50));
    await sleep(600);
    const gotStates = B.count(m => m.t === 'player-state' && m.player.pid === 'jogador-a') - beforeStates;
    check('state rate limit 30/s (rajada de 40 entregou <=30)', gotStates <= 30 && gotStates >= 10, 'entregues=' + gotStates);

    // --- validação de hello
    const D = new WsClient(); await D.connect();
    D.send({ t: 'hello', pid: 'jogador-d', name: 'Davi', room: 'SALA INVÁLIDA!' });
    const roomErr = await D.waitFor(m => m.t === 'error' && m.code === 'invalid-room', 5000, 'invalid-room');
    check('room inválida recusada', !!roomErr);
    D.send({ t: 'state', seq: 1, x: 0, y: 0 });
    const njErr = await D.waitFor(m => m.t === 'error' && m.code === 'not-joined', 5000, 'not-joined');
    check('state antes do hello recusado', !!njErr);
    D.destroy();

    // --- reconexão mesmo pid: sem player-leave, sem player-join, sem duplicar
    const joinsBefore = A.count(m => m.t === 'player-join' && m.player.pid === 'jogador-b');
    B.destroy();                       // cai sem 'leave' -> grace (1s no teste)
    const staleMsg = await A.waitFor(m => m.t === 'player-state' && m.player.pid === 'jogador-b' && m.player.stale === true, 800, 'stale B');
    check('jogador em grace marcado stale/reconnecting p/ os outros',
      staleMsg.player.presence === 'reconnecting' && typeof staleMsg.player.graceUntil === 'number');
    check('queda sem leave NÃO gera player-leave (grace)',
      A.count(m => m.t === 'player-leave' && m.pid === 'jogador-b') === 0);
    const B2 = new WsClient(); await B2.connect();
    B2.send(hello('jogador-b', 'Bruno'));
    const welB2 = await B2.waitFor(m => m.t === 'welcome', 5000, 'welcome B reconectado');
    check('reconexão: snapshot sem duplicar B',
      welB2.players.filter(p => p.pid === 'jogador-b').length === 1 && welB2.players.length === 3);
    await sleep(300);
    check('reconexão NÃO gera player-join novo',
      A.count(m => m.t === 'player-join' && m.player.pid === 'jogador-b') === joinsBefore);
    check('reconexão NÃO gera player-leave',
      A.count(m => m.t === 'player-leave' && m.pid === 'jogador-b') === 0);

    // --- takeover ao vivo: C2 assume a identidade de C (sem duplicar/anunciar)
    const joinsC = A.count(m => m.t === 'player-join' && m.player.pid === 'jogador-c');
    const C2 = new WsClient(); await C2.connect();
    C2.send(hello('jogador-c', 'Clara'));
    const welC2 = await C2.waitFor(m => m.t === 'welcome', 5000, 'welcome takeover C');
    check('takeover: snapshot com 1 jogador-c só',
      welC2.players.filter(p => p.pid === 'jogador-c').length === 1);
    const replacedErr = await C.waitFor(m => m.t === 'error' && m.code === 'session-replaced', 5000, 'session-replaced');
    check('conexão antiga avisada (session-replaced) e encerrada 4001',
      !!replacedErr && (await C.waitClosed()) === 4001);
    await sleep(250);
    check('takeover sem player-join/player-leave novos',
      A.count(m => m.t === 'player-join' && m.player.pid === 'jogador-c') === joinsC &&
      A.count(m => m.t === 'player-leave' && m.pid === 'jogador-c') === 0);
    C2.send({ t: 'state', seq: 1, x: 10, y: 10, vx: 0, vy: 0, dir: 'down', state: 'pe',
              vertigo: 0, inBoat: 0, angle: 0, boatSpeed: 0, rod: '', lastRod: '',
              rodState: 'idle', bobber: null, moving: 0, diving: 0, teleport: 0,
              suit: '', mask: 1, tank: 1, level: 12, name: 'Clara' });
    await A.waitFor(m => m.t === 'player-state' && m.player.pid === 'jogador-c' && m.player.seq === 1, 5000, 'state C2');
    check('nova conexão assume e publica estado', true);

    // --- grace expirado: C cai e não volta -> player-leave após o grace
    C2.destroy();
    await A.waitFor(m => m.t === 'player-leave' && m.pid === 'jogador-c', 6000, 'leave C após grace');
    check('grace expirado gera player-leave', true);

    // --- leave definitivo: imediato, sem esperar grace
    const t0 = Date.now();
    B2.send({ t: 'leave' });
    await A.waitFor(m => m.t === 'player-leave' && m.pid === 'jogador-b', 5000, 'leave B');
    check('leave definitivo gera player-leave imediato', Date.now() - t0 < 900, (Date.now() - t0) + 'ms');

    const health2 = JSON.parse((await httpGet('/')).body);
    check('health final: 1 sala, 1 jogador online, 0 reconectando, versão 18.3.1',
      health2.rooms === 1 && health2.players === 1 && health2.online === 1 &&
      health2.reconnecting === 0 && health2.version === '18.4.0', JSON.stringify(health2));
    A.destroy();

    // --- handshake inválido: método/caminho/upgrade/versão/chave/origem
    const key16 = crypto.randomBytes(16).toString('base64');
    check('handshake POST recusado 405', (await rawHandshake(PORT,
      'POST / HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: ' + key16 + '\r\nSec-WebSocket-Version: 13\r\n\r\n')).includes('405'));
    check('handshake caminho errado recusado 404', (await rawHandshake(PORT,
      hsReq(PORT).replace('GET / ', 'GET /nope '))).includes('404'));
    check('handshake sem Connection: Upgrade recusado 400', (await rawHandshake(PORT,
      'GET / HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nSec-WebSocket-Key: ' + key16 + '\r\nSec-WebSocket-Version: 13\r\n\r\n')).includes('400'));
    check('handshake versão 12 recusado 426', (await rawHandshake(PORT,
      hsReq(PORT).replace('Version: 13', 'Version: 12'))).includes('426'));
    check('handshake chave inválida recusado 400', (await rawHandshake(PORT,
      'GET / HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: abc\r\nSec-WebSocket-Version: 13\r\n\r\n')).includes('400'));
    check('origem não permitida recusada 403', (await rawHandshake(PORT,
      hsReq(PORT, 'Origin: https://evil.example\r\n'))).includes('403'));
    check('origem do jogo (github.io) aceita 101', (await rawHandshake(PORT,
      hsReq(PORT, 'Origin: https://ryanoliveiralages-create.github.io\r\n'))).includes('101'));
    check('origem localhost (qualquer porta) aceita 101', (await rawHandshake(PORT,
      hsReq(PORT, 'Origin: http://localhost:9999\r\n'))).includes('101'));
    check('caminho /ws aceito 101', (await rawHandshake(PORT,
      hsReq(PORT).replace('GET / ', 'GET /ws '))).includes('101'));

    // --- frames inválidos: máscara/RSV/binário/UTF-8/controle fragmentado/close
    const frameCase = async (label, sendFn, expectCode) => {
      const c = new WsClient(); await c.connect();
      sendFn(c);
      check(label, (await c.waitClosed()) === expectCode);
      c.destroy();
    };
    await frameCase('frame sem máscara rejeitado 1002',
      c => c.rawFrame(0x1, Buffer.from('{"t":"ping"}'), { masked: false }), 1002);
    await frameCase('frame com RSV rejeitado 1002',
      c => c.rawFrame(0x1, Buffer.from('{"t":"ping"}'), { rsv: 0x40 }), 1002);
    await frameCase('frame binário rejeitado 1003',
      c => c.rawFrame(0x2, Buffer.from([1, 2, 3])), 1003);
    await frameCase('UTF-8 inválido rejeitado 1007',
      c => c.rawFrame(0x1, Buffer.from([0xff, 0xfe, 0x41])), 1007);
    await frameCase('ping fragmentado (controle) rejeitado 1002',
      c => c.rawFrame(0x9, Buffer.from('oi'), { fin: false }), 1002);
    await frameCase('fragmentado total >256KB encerrado 1009', c => {
      c._frame(0x1, Buffer.from('x'.repeat(150000)), false);
      c._frame(0x0, Buffer.from('y'.repeat(150000)), true);
    }, 1009);
    const closeC = new WsClient(); await closeC.connect();
    closeC.closeFrame(1000);
    check('close do cliente respondido com close 1000', (await closeC.waitClosed()) === 1000);
    closeC.destroy();

    // --- segundo servidor de DIA: totem recusado (not-night)
    const PORT2 = PORT + 5000;
    const server2 = spawnTracked(process.execPath, [path.join(__dirname, '..', 'server.js')], {
      env: { ...process.env, PORT: String(PORT2), OO_START_TOD: '10',
             OO_ALLOW_TEST_EVENTS: '1', OO_MAX_PLAYERS_PER_ROOM: '2',
             OO_HELLO_TIMEOUT_SEC: '1', ALLOWED_ORIGINS: 'https://jogo.example.com' },
      stdio: ['ignore', 'ignore', 'pipe'],
    });
    try {
      for (let i = 0; i < 50; i++) { try { await httpGet('/', PORT2); break; } catch (e) { await sleep(100); } }
      const E = new WsClient(); await E.connect(PORT2);
      E.send({ t: 'hello', pid: 'jogador-e', sessionId: 'sessao-e', name: 'Eva', room: 'sala-dia', level: 5,
               appearance: { o: '', sk: '', ha: '', ht: '', hs: '' }, rod: '', boat: null });
      const welE = await E.waitFor(m => m.t === 'welcome', 5000, 'welcome E');
      check('servidor de dia começa ~10h sem Aurora', welE.world.tod >= 10 && welE.world.tod < 11 && welE.world.aurora === 0);
      E.send({ t: 'aurora-totem' });
      const dayErr = await E.waitFor(m => m.t === 'error' && m.code === 'not-night', 5000, 'not-night');
      check('aurora-totem de dia recusado (not-night)', !!dayErr);
      // origem customizada substitui o padrão
      check('ALLOWED_ORIGINS custom: origem antiga recusada 403', (await rawHandshake(PORT2,
        hsReq(PORT2, 'Origin: https://ryanoliveiralages-create.github.io\r\n'))).includes('403'));
      check('ALLOWED_ORIGINS custom: origem configurada aceita 101', (await rawHandshake(PORT2,
        hsReq(PORT2, 'Origin: https://jogo.example.com\r\n'))).includes('101'));
      // sala cheia (teto 2): F entra, G é recusado com clareza
      const F = new WsClient(); await F.connect(PORT2);
      F.send({ t: 'hello', pid: 'jogador-f', sessionId: 'sessao-f', name: 'Fabio', room: 'sala-dia', level: 5, rod: '', boat: null });
      await F.waitFor(m => m.t === 'welcome', 5000, 'welcome F');
      const G = new WsClient(); await G.connect(PORT2);
      G.send({ t: 'hello', pid: 'jogador-g', sessionId: 'sessao-g', name: 'Gabi', room: 'sala-dia', level: 5, rod: '', boat: null });
      const fullErr = await G.waitFor(m => m.t === 'error' && m.code === 'room-full', 5000, 'room-full');
      check('sala cheia recusada com room-full', !!fullErr && /cheia/i.test(fullErr.message));
      G.destroy();
      // reconexão de quem já está não é barrada pela sala cheia
      const E2 = new WsClient(); await E2.connect(PORT2);
      E2.send({ t: 'hello', pid: 'jogador-e', sessionId: 'sessao-e', name: 'Eva', room: 'sala-dia', level: 5, rod: '', boat: null });
      await E2.waitFor(m => m.t === 'welcome', 5000, 'welcome E2 sala cheia');
      check('reconexão entra mesmo com sala cheia', true);
      // botão de teste em modo dev: servidor cria p/ sala toda
      E2.send({ t: 'state', seq: 1, x: 0, y: 35, vx: 0, vy: 0, dir: 'down', state: 'pe',
                vertigo: 0, inBoat: 0, angle: 0, boatSpeed: 0, rod: '', lastRod: '',
                rodState: 'idle', bobber: null, moving: 0, diving: 0, teleport: 0, suit: '', mask: 1, tank: 1 });
      E2.send({ t: 'whirlpool-test' });
      const wpTest = await F.waitFor(m => m.t === 'world' && m.whirlpool && m.whirlpool.active, 5000, 'redemoinho de teste');
      check('dev: redemoinho de teste criado pelo servidor p/ sala', wpTest.whirlpool.radius === 78);
      E2.send({ t: 'whirlpool-test' });
      const wpErr = await E2.waitFor(m => m.t === 'error' && m.code === 'whirlpool-active', 5000, 'whirlpool-active');
      check('dev: segundo redemoinho de teste recusado (já ativo)', !!wpErr);
      E2.send({ t: 'test-event' });
      await F.waitFor(m => m.t === 'world' && m.ev, 5000, 'evento de teste');
      check('dev: evento oceânico de teste criado pelo servidor', true);
      E2.send({ t: 'test-event' });
      const evErr = await E2.waitFor(m => m.t === 'error' && m.code === 'event-active', 5000, 'event-active');
      check('dev: segundo evento de teste recusado (já ativo)', !!evErr);
      // hello timeout: conectou e nunca entrou -> encerrado
      const H = new WsClient(); await H.connect(PORT2);
      check('sem hello no prazo: encerrado 1008', (await H.waitClosed(6000)) === 1008);
      H.destroy();
      // takeover ping-pong: 1 entrada + 5 takeovers ok, o próximo é recusado
      const trocas = [];
      let lastWelcome = 0, refused = null;
      for (let i = 0; i < 7; i++) {
        const c = new WsClient(); await c.connect(PORT2); trocas.push(c);
        c.send({ t: 'hello', pid: 'jogador-t', sessionId: 'sessao-t', name: 'Troca', room: 'sala-troca', level: 1, rod: '', boat: null });
        const res = await Promise.race([
          c.waitFor(m => m.t === 'welcome', 4000, 'welcome troca').then(() => 'welcome'),
          c.waitFor(m => m.t === 'error' && m.code === 'session-in-use', 4000, 'session-in-use').then(() => 'refused'),
        ]);
        if (res === 'welcome') lastWelcome++; else refused = res;
        await sleep(60);
      }
      check('takeover repetido demais recusado (session-in-use), identidade única',
        lastWelcome === 6 && refused === 'refused', 'welcomes=' + lastWelcome);
      trocas.forEach(c => c.destroy());
      E.destroy(); E2.destroy(); F.destroy();
    } finally { server2.kill('SIGTERM'); }

    // --- meta coletiva paginada: 25 participantes, snapshots de até 24
    const PORT3 = PORT + 6000;
    const server3 = spawnTracked(process.execPath, [path.join(__dirname, '..', 'server.js')], {
      env: { ...process.env, PORT: String(PORT3) },
      stdio: ['ignore', 'ignore', 'pipe'],
    });
    try {
      for (let i = 0; i < 50; i++) { try { await httpGet('/', PORT3); break; } catch (e) { await sleep(100); } }
      const crowd = [];
      for (let i = 1; i <= 25; i++) {
        const c = new WsClient(); await c.connect(PORT3); crowd.push(c);
        c.send({ t: 'hello', pid: 'jogador-m' + i, sessionId: 'sessao-m' + i, name: 'Meta' + i,
                 room: 'sala-meta', level: 1, rod: '', boat: null });
        await c.waitFor(m => m.t === 'welcome', 5000, 'welcome meta ' + i);
      }
      for (let i = 1; i <= 25; i++) {
        crowd[i - 1].send({ t: 'event', kind: 'catch', eid: 'meta-' + i, fish: 'Sardinha Azul', rarity: 'Comum', copies: 1, kg: 1 });
      }
      const page2 = await crowd[24].waitFor(m => m.t === 'event' && m.kind === 'goal-state' &&
        m.goal.catches === 25 && m.goal.page === 2, 8000, 'goal página 2');
      const page1 = crowd[24].messages.find(m => m.t === 'event' && m.kind === 'goal-state' &&
        m.goal.catches === 25 && m.goal.page === 1);
      check('meta paginada: página 1 com 24, página 2 com 1, total 25',
        !!page1 && page1.goal.parts.length === 24 && page1.goal.pages === 2 &&
        page2.goal.parts.length === 1 &&
        page1.goal.parts.reduce((a, x) => a + x.c, 0) + page2.goal.parts[0].c === 25);
      crowd.forEach(c => c.destroy());
    } finally { server3.kill('SIGTERM'); }

    // ================= v16: unit (agenda Bolsa + filtro) =================
    {
      let bad = 0; const chambersSeen = new Set();
      for (let c = 0; c < 5000; c++) {
        const g = srv.ghostBagScheduleAt(c * 1800000 + 1000);   // dentro da janela
        chambersSeen.add(g.chamber);
        if (!g.active || [1, 3, 21].includes(g.chamber) || g.r < 105 || g.r > 130 ||
            g.endsAt - g.startsAt !== 600000 || g.nextAt - g.startsAt !== 1800000) bad++;
        const off = srv.ghostBagScheduleAt(c * 1800000 + 700000); // fora da janela
        if (off.active || off.cycle !== c) bad++;
      }
      check('Bolsa unit: 5000 ciclos, nunca câmara 1/3/21, janela 10/30min exata',
        bad === 0 && chambersSeen.size === 21, 'bad=' + bad + ' câmaras=' + chambersSeen.size);
      const blocked = ['seu puta', 'p u t a', 'p.u.t.a', 'c4r4lh0', 'puuuta',
        'filho da puta', 'fuck you', 'que merda', 'v14do', 'b1ch4'];
      const allowed = ['meu computador novo', 'escuta isso', 'sem disputa',
        'reputação boa', 'canal de análise', 'peguei uma piranha',
        'pelada de domingo', 'oi, tudo bem?', 'classico demais'];
      check('filtro unit: variantes barradas (leet/espaços/repetição/PT/EN)',
        blocked.every(t => srv.isFilteredText(t)),
        blocked.filter(t => !srv.isFilteredText(t)).join(','));
      check('filtro unit: palavras comuns liberadas (whitelist)',
        allowed.every(t => !srv.isFilteredText(t)),
        allowed.filter(t => srv.isFilteredText(t)).join(','));
      check('espécies unit: tabela com 218 espécies', srv.SPECIES.length === 218);
      // v18.2: segredos do oceano global + materiais 11x + reparo
      const sc = srv.SECRET_CONDITIONS || {};
      check('v18.2 segredos: 16 ilhas com condições distintas',
        Object.keys(sc).length === 16 &&
        new Set(Object.values(sc).map(c => [c.season, c.weather, c.period, !!c.aurora].join('|'))).size === 16);
      check('v18.2 segredo vulcânico = Verão + Limpo + dia',
        sc.vulcanica && sc.vulcanica.season === 'Verão' &&
        sc.vulcanica.weather === 'Ensolarado' && sc.vulcanica.period === 'dia' && !sc.vulcanica.aurora);
      check('v18.2 segredos: 2 exigem Aurora, recompensas >> 2500',
        Object.values(sc).filter(c => c.aurora).length === 2 &&
        Object.values(sc).every(c => c.coins >= 7500 && c.knowledge >= 30 && c.mat && c.mat[1] > 0));
      const cand = srv.secretCandidates(srv.CAT.regions.vulcanica, 'vulcanica');
      check('v18.2 segredo: posição determinística no anel da ilha',
        cand.length === 40 && cand.every(c => {
          const d = Math.hypot(c.x - 4390, c.y - 2190);
          return d > 465 * 0.5 && d < 465 * 1.0;
        }));
      const matPrices = Object.values(srv.CAT.merchant).flat()
        .filter(e => e[0] === 'mat').map(e => e[3]);
      check('v18.2 materiais das lojas +1000% (11x: 90->990, 24000->264000)',
        matPrices.length === 22 && matPrices.includes(990) && matPrices.includes(264000) &&
        !matPrices.includes(90) && !matPrices.includes(24000));
      const fakeRoom = { ev: null, lastEv: null };
      const fakePlayer = { hasState: false, vertigo: 0, lastCatchAt: 0, rate: { catch: [] } };
      check('catch unit: espécie inventada rejeitada',
        srv.validateCatch({ fish: 'Peixe Inventado', rarity: 'Secreto', kg: 1 },
          fakeRoom, fakePlayer, Date.now()).reason === 'unknown-species');
      check('catch unit: kg impossível rejeitado',
        srv.validateCatch({ fish: 'Sardinha Azul', rarity: 'Comum', kg: 9999 },
          fakeRoom, fakePlayer, Date.now()).reason === 'kg-out-of-range');
      const rod = srv.sanitizeTradeItems([{ kind: 'rod', id: 'vara_x' }]);
      check('troca unit: vara rejeitada no saneamento (trade-item-forbidden)',
        rod.error === 'trade-item-forbidden');
    }

    // ================= v16 servidor 4: Bolsa INATIVA forçada (env) =================
    // OO_GHOSTBAG_ACTIVE_SEC=0 => janela nunca abre (só p/ teste; produção
    // usa 1800/600, idêntico ao cliente).
    const PORT4 = PORT + 7000;
    const server4 = spawnTracked(process.execPath, [path.join(__dirname, '..', 'server.js')], {
      env: { ...process.env, PORT: String(PORT4), OO_GRACE_SEC: '1',
             OO_GHOSTBAG_ACTIVE_SEC: '0' },
      stdio: ['ignore', 'ignore', 'pipe'],
    });
    try {
      for (let i = 0; i < 50; i++) { try { await httpGet('/', PORT4); break; } catch (e) { await sleep(100); } }
      const hello4 = (pid, name, extra) => ({ t: 'hello', protocol: 19, pid, sessionId: 'sessao-' + pid.slice(-2),
        name, room: 'sala-v16', level: 20, rod: '', boat: null, ...(extra || {}) });
      const A4 = new WsClient(); await A4.connect(PORT4);
      A4.send(hello4('jogador-a4', 'Alice', {
        lantern: 'lamp_fantasma',
        appearance: { o: '#112233', sk: 'morena', ha: 'preto', ht: 'cap', hs: 'coque',
                      g: 'fem', fc: 'sardas', om: 'jaqueta', pm: 'cargo',
                      pc: '#445566', bm: 'tenis', ac: 'oculos' } }));
      const welA4 = await A4.waitFor(m => m.t === 'welcome', 5000, 'welcome A4');
      const meA4 = welA4.players.find(pl => pl.pid === 'jogador-a4');
      check('v16 aparência nova no snapshot (g/fc/om/pm/pc/bm/ac)',
        meA4.appearance.g === 'fem' && meA4.appearance.fc === 'sardas' &&
        meA4.appearance.om === 'jaqueta' && meA4.appearance.pm === 'cargo' &&
        meA4.appearance.pc === '#445566' && meA4.appearance.bm === 'tenis' &&
        meA4.appearance.ac === 'oculos', JSON.stringify(meA4.appearance));
      check('v16 lamparina no snapshot (lantern + lt)',
        meA4.lantern === 'lamp_fantasma' && meA4.lt === 'lamp_fantasma');
      check('v16 ghostBag no welcome (inativa forçada, câmara permitida, nextAt futuro)',
        welA4.world.ghostBag && welA4.world.ghostBag.active === false &&
        ![1, 3, 21].includes(welA4.world.ghostBag.chamber) &&
        welA4.world.ghostBag.nextAt > Date.now() &&
        typeof welA4.world.ghostBag.x === 'number' && welA4.world.ghostBag.r >= 105,
        JSON.stringify(welA4.world.ghostBag));

      const B4 = new WsClient(); await B4.connect(PORT4);
      B4.send(hello4('jogador-b4', 'Bruno'));
      await B4.waitFor(m => m.t === 'welcome', 5000, 'welcome B4');
      const stateB4 = (seq, extra) => ({ t: 'state', seq, x: 10, y: 10, vx: 0, vy: 0,
        dir: 'down', state: 'pe', vertigo: 0, inBoat: 0, angle: 0, boatSpeed: 0,
        rod: '', lastRod: '', rodState: 'idle', bobber: null, moving: 0, diving: 0,
        teleport: 0, suit: '', mask: 1, tank: 1, level: 20, name: 'Bruno', ...(extra || {}) });
      B4.send(stateB4(1, { lantern: 'lamp_coracao',
        appearance: { o: '#aabbcc', sk: 'clara', ha: 'loiro', ht: '', hs: 'tranca',
                      g: 'masc', fc: 'serio', om: 'casaco', pm: 'bermuda',
                      pc: '#101010', bm: 'galocha', ac: 'cachecol' } }));
      const stB4 = (await A4.waitFor(m => m.t === 'player-state' &&
        m.player.pid === 'jogador-b4' && m.player.seq === 1, 5000, 'state B4 v16')).player;
      check('v16 state: aparência nova + lamparina retransmitidas exatas',
        stB4.appearance.g === 'masc' && stB4.appearance.fc === 'serio' &&
        stB4.appearance.om === 'casaco' && stB4.appearance.pm === 'bermuda' &&
        stB4.appearance.pc === '#101010' && stB4.appearance.bm === 'galocha' &&
        stB4.appearance.ac === 'cachecol' && stB4.lantern === 'lamp_coracao');
      B4.send(stateB4(2, { lantern: 'lamp fantasma!',
        appearance: { g: 'hack', fc: 'x', om: 'y', pm: 'z', pc: 'red', bm: 'w', ac: 'v' } }));
      const stB4inv = (await A4.waitFor(m => m.t === 'player-state' &&
        m.player.pid === 'jogador-b4' && m.player.seq === 2, 5000, 'state B4 inválido')).player;
      check('v16 valores inválidos preservam o anterior (sem inventar)',
        stB4inv.appearance.g === 'masc' && stB4inv.appearance.pc === '#101010' &&
        stB4inv.appearance.ac === 'cachecol' && stB4inv.lantern === 'lamp_coracao');

      // --- filtro de chat: barrado não retransmite; liberado passa
      A4.send({ t: 'chat', mid: 'f-1', text: 'seu puta' });
      A4.send({ t: 'chat', mid: 'f-2', text: 'p u t a' });
      A4.send({ t: 'chat', mid: 'f-3', text: 'c4r4lh0' });
      await sleep(400);
      check('filtro chat: 3 variantes barradas com chat-filtered p/ o remetente',
        A4.count(m => m.t === 'error' && m.code === 'chat-filtered') === 3);
      check('filtro chat: nada barrado chegou ao outro jogador',
        B4.count(m => m.t === 'chat' && String(m.mid).startsWith('f-')) === 0);
      B4.send({ t: 'chat', mid: 'ok-1', text: 'meu computador e a escuta' });
      B4.send({ t: 'chat', mid: 'ok-2', text: 'sem disputa, reputação boa' });
      await A4.waitFor(m => m.t === 'chat' && m.mid === 'ok-2', 5000, 'chat liberado');
      check('filtro chat: palavras comuns (computador/escuta/disputa/reputação) passam',
        A4.count(m => m.t === 'chat' && String(m.mid).startsWith('ok-')) === 2);

      // --- nome filtrado: vira Pescador + aviso 1x por nome tentado
      const C4 = new WsClient(); await C4.connect(PORT4);
      C4.send(hello4('jogador-c4', 'PutaMaster'));
      const welC4 = await C4.waitFor(m => m.t === 'welcome', 5000, 'welcome C4');
      check('nome filtrado vira Pescador no snapshot',
        welC4.players.find(pl => pl.pid === 'jogador-c4').name === 'Pescador');
      await C4.waitFor(m => m.t === 'error' && m.code === 'name-filtered', 5000, 'name-filtered');
      check('nome filtrado avisa o dono (name-filtered)', true);
      const stateC4 = (seq, name) => ({ t: 'state', seq, x: 20, y: 20, vx: 0, vy: 0,
        dir: 'down', state: 'pe', vertigo: 0, inBoat: 0, angle: 0, boatSpeed: 0,
        rod: '', lastRod: '', rodState: 'idle', bobber: null, moving: 0, diving: 0,
        teleport: 0, suit: '', mask: 1, tank: 1, level: 20, name });
      C4.send(stateC4(1, 'PutaMaster'));   // mesmo nome: sem novo aviso
      await sleep(300);
      check('mesmo nome filtrado repetido não spamma aviso',
        C4.count(m => m.t === 'error' && m.code === 'name-filtered') === 1);
      C4.send(stateC4(2, 'Caralho'));
      await sleep(300);
      check('outro nome filtrado avisa de novo e continua Pescador',
        C4.count(m => m.t === 'error' && m.code === 'name-filtered') === 2 &&
        A4.messages.filter(m => m.t === 'player-state' && m.player.pid === 'jogador-c4')
          .every(m => m.player.name === 'Pescador'));
      C4.destroy();

      // --- Serpente fora da janela: recusada, não conta; peixe normal conta
      A4.send({ t: 'event', kind: 'catch', eid: 'serp-1', fish: 'Serpente Anciã de Vertigo',
                fishId: 'serpente_ancia', rarity: 'Secreto', copies: 1, kg: 500, v: 1 });
      const serpErr = await A4.waitFor(m => m.t === 'error' &&
        m.code === 'catch-rejected' && m.reason === 'serpente-invalid',
        5000, 'serpente-invalid');
      check('Serpente fora da Bolsa recusada (catch-rejected/serpente-invalid)', !!serpErr);
      A4.send({ t: 'event', kind: 'catch', eid: 'normal-1', fish: 'Serpente dos Raios',
                rarity: 'Lendario', copies: 1, kg: 700 });
      await B4.waitFor(m => m.t === 'event' && m.kind === 'catch' && m.eid === 'normal-1',
        5000, 'catch normal');
      const goal4 = await B4.waitFor(m => m.t === 'event' && m.kind === 'goal-state' &&
        m.goal.catches === 1, 5000, 'goal v16');
      check('Serpente recusada não contou nem retransmitiu (meta=1, só o normal)',
        !!goal4 && B4.count(m => m.t === 'event' && m.kind === 'catch') === 1);

      // --- troca feliz completa (v18.1: só autoritativa, com conta+perfil)
      const ev4 = (c, kind, eid, extra) => c.send({ t: 'event', kind, eid, ...(extra || {}) });
      for (const [c, pid, prof] of [
        [A4, 'jogador-a4', { coins: 10000, level: 30, xp: 0,
          stats: { totalCaught: 500 },
          fishBag: [{ uid: 'fish-uid-1', fishId: 'evento_cardume',
            name: 'Peixe-Rei do Cardume', rarity: 'Lendario', mutation: 'dourado',
            weight: 12.34, value: 5000, region: 'porto' }],
          materials: { escama_cristalina: 5 }, baits: { minhoca: 5 },
          ownedRods: ['improvisada'], equippedRod: 'improvisada',
          ownedBoats: ['jangada'], equippedBoat: 'jangada' }],
        [B4, 'jogador-b4', { coins: 9000, level: 30, xp: 0,
          stats: { totalCaught: 501 }, fishBag: [], materials: {},
          baits: { minhoca: 5 }, potions: { luck_1: 5 },
          ownedRods: ['improvisada'], equippedRod: 'improvisada',
          ownedBoats: ['jangada'], equippedBoat: 'jangada' }],
      ]) {
        c.send({ t: 'auth-register', opId: 'reg-' + pid });
        await c.waitFor(m => m.t === 'auth-ok', 5000, 'reg ' + pid);
        c.send({ t: 'profile-import', opId: 'imp-' + pid, slotId: 'slot1', profile: prof });
        const imp = await c.waitFor(m => m.t === 'profile-import-result' && m.ok,
          5000, 'imp ' + pid);
        if (!imp.ok) throw new Error('import A4/B4 falhou: ' + JSON.stringify(imp));
      }
      ev4(A4, 'trade-req', 'tr1-req', { to: 'sessao-b4', tid: 'troca-1' });
      await B4.waitFor(m => m.t === 'event' && m.kind === 'trade-req' && m.tid === 'troca-1',
        5000, 'trade-req B4');
      ev4(B4, 'trade-accept', 'tr1-acc', { to: 'sessao-a4', tid: 'troca-1' });
      const ts0 = await A4.waitFor(m => m.t === 'event' && m.kind === 'trade-state' &&
        m.tid === 'troca-1' && m.version === 0, 5000, 'trade-state v0');
      check('troca aceita: trade-state active v0 p/ os dois',
        ts0.status === 'active' && ts0.offers['jogador-a4'].length === 0 &&
        ts0.confirmed['jogador-a4'] === false);
      ev4(A4, 'trade-offer', 'tr1-off-a', { to: 'sessao-b4', tid: 'troca-1', items: [
        { kind: 'fish', id: 'evento_cardume', uid: 'fish-uid-1', qty: 1, label: 'texto livre',
          data: { fishId: 'evento_cardume', name: 'Peixe-Rei do Cardume', rarity: 'Lendario',
                  mutation: 'Dourada', weight: 12.34, value: 5000 } },
        { kind: 'material', id: 'escama_cristalina', qty: 5, label: 'Escama Cristalina' } ] });
      const ts1 = await B4.waitFor(m => m.t === 'event' && m.kind === 'trade-state' &&
        m.tid === 'troca-1' && m.version === 1, 5000, 'trade-state v1');
      check('oferta guardada no servidor, label do peixe regenerado dos dados',
        ts1.offers['jogador-a4'].length === 2 &&
        ts1.offers['jogador-a4'][0].label === 'Dourado Peixe-Rei do Cardume 12.34kg' &&
        ts1.offers['jogador-a4'][1].qty === 5);
      ev4(B4, 'trade-offer', 'tr1-off-b', { to: 'sessao-a4', tid: 'troca-1', items: [
        { kind: 'potion', id: 'luck_1', qty: 2, label: 'Poção de Sorte' } ] });
      const ts2 = await A4.waitFor(m => m.t === 'event' && m.kind === 'trade-state' &&
        m.tid === 'troca-1' && m.version === 2, 5000, 'trade-state v2');
      ev4(A4, 'trade-confirm', 'tr1-conf-a', { to: 'sessao-b4', tid: 'troca-1', version: 2, offerHash: ts2.offerHash });
      const tsConf = await B4.waitFor(m => m.t === 'event' && m.kind === 'trade-state' &&
        m.tid === 'troca-1' && m.version === 2 && m.confirmed['jogador-a4'] === true,
        5000, 'confirm A');
      check('confirm de um lado aparece no trade-state', !!tsConf);
      // mudar a oferta invalida as confirmações
      ev4(B4, 'trade-offer', 'tr1-off-b2', { to: 'sessao-a4', tid: 'troca-1', items: [
        { kind: 'potion', id: 'luck_1', qty: 3, label: 'Poção de Sorte' } ] });
      const ts3 = await A4.waitFor(m => m.t === 'event' && m.kind === 'trade-state' &&
        m.tid === 'troca-1' && m.version === 3, 5000, 'trade-state v3');
      check('mudar oferta zera confirmações dos dois (v3)',
        ts3.confirmed['jogador-a4'] === false && ts3.confirmed['jogador-b4'] === false);
      ev4(A4, 'trade-confirm', 'tr1-conf-stale', { to: 'sessao-b4', tid: 'troca-1', version: 2, offerHash: ts3.offerHash });
      const verErr = await A4.waitFor(m => m.t === 'error' &&
        m.code === 'trade-version-mismatch', 5000, 'version mismatch');
      check('confirm de versão velha recusado', !!verErr);
      ev4(A4, 'trade-confirm', 'tr1-conf-a3', { to: 'sessao-b4', tid: 'troca-1', version: 3, offerHash: ts3.offerHash });
      ev4(B4, 'trade-confirm', 'tr1-conf-b3', { to: 'sessao-a4', tid: 'troca-1', version: 3, offerHash: ts3.offerHash });
      const commitA = await A4.waitFor(m => m.t === 'event' && m.kind === 'trade-commit' &&
        m.tid === 'troca-1', 5000, 'commit A');
      const commitB = await B4.waitFor(m => m.t === 'event' && m.kind === 'trade-commit' &&
        m.tid === 'troca-1', 5000, 'commit B');
      check('commit atômico: mesmo commitId, give/get invertidos',
        commitA.commitId === commitB.commitId && !!commitA.commitId &&
        commitA.give.length === 2 && commitA.get.length === 1 && commitA.get[0].qty === 3 &&
        commitB.give.length === 1 && commitB.get.length === 2 &&
        commitB.get[0].uid === 'fish-uid-1');
      ev4(A4, 'trade-confirm', 'tr1-conf-dup', { to: 'sessao-b4', tid: 'troca-1', version: 3, offerHash: ts3.offerHash });
      await sleep(400);
      const commitsA = A4.messages.filter(m => m.t === 'event' &&
        m.kind === 'trade-commit' && m.tid === 'troca-1');
      check('confirm duplicado devolve o MESMO commit (idempotente)',
        commitsA.length === 2 && commitsA[1].commitId === commitA.commitId);

      // --- vara na oferta: rejeitada pelo servidor; cancelar aborta
      ev4(A4, 'trade-req', 'tr2-req', { to: 'sessao-b4', tid: 'troca-2' });
      await B4.waitFor(m => m.t === 'event' && m.kind === 'trade-req' && m.tid === 'troca-2',
        5000, 'trade-req 2');
      ev4(B4, 'trade-accept', 'tr2-acc', { to: 'sessao-a4', tid: 'troca-2' });
      await A4.waitFor(m => m.t === 'event' && m.kind === 'trade-state' &&
        m.tid === 'troca-2' && m.version === 0, 5000, 'trade-state troca-2');
      ev4(A4, 'trade-offer', 'tr2-rod', { to: 'sessao-b4', tid: 'troca-2', items: [
        { kind: 'rod', id: 'vara_tridente', qty: 1, label: 'Tridente' } ] });
      const rodErr = await A4.waitFor(m => m.t === 'error' &&
        m.code === 'trade-item-forbidden', 5000, 'rod forbidden');
      check('vara na oferta rejeitada pelo servidor (trade-item-forbidden)', !!rodErr);
      ev4(B4, 'trade-cancel', 'tr2-cancel', { to: 'sessao-a4', tid: 'troca-2' });
      const abort2 = await A4.waitFor(m => m.t === 'event' && m.kind === 'trade-abort' &&
        m.tid === 'troca-2', 5000, 'abort troca-2');
      check('cancelar aborta p/ os dois (reason cancelled)', abort2.reason === 'cancelled');

      // --- desconexão cancela a troca
      ev4(A4, 'trade-req', 'tr3-req', { to: 'sessao-b4', tid: 'troca-3' });
      await B4.waitFor(m => m.t === 'event' && m.kind === 'trade-req' && m.tid === 'troca-3',
        5000, 'trade-req 3');
      ev4(B4, 'trade-accept', 'tr3-acc', { to: 'sessao-a4', tid: 'troca-3' });
      await A4.waitFor(m => m.t === 'event' && m.kind === 'trade-state' &&
        m.tid === 'troca-3', 5000, 'trade-state troca-3');
      B4.destroy();
      const abort3 = await A4.waitFor(m => m.t === 'event' && m.kind === 'trade-abort' &&
        m.tid === 'troca-3', 5000, 'abort disconnect');
      check('desconexão cancela a troca (reason disconnect)', abort3.reason === 'disconnect');
      A4.destroy();
    } finally { server4.kill('SIGTERM'); }

    // ================= v16 servidor 5: Bolsa SEMPRE ativa (env de teste) =================
    const PORT5 = PORT + 8000;
    const server5 = spawnTracked(process.execPath, [path.join(__dirname, '..', 'server.js')], {
      env: { ...process.env, PORT: String(PORT5), OO_GRACE_SEC: '1',
             OO_GHOSTBAG_CYCLE_SEC: '3600', OO_GHOSTBAG_ACTIVE_SEC: '3600' },
      stdio: ['ignore', 'ignore', 'pipe'],
    });
    try {
      for (let i = 0; i < 50; i++) { try { await httpGet('/', PORT5); break; } catch (e) { await sleep(100); } }
      const hello5 = (pid, name) => ({ t: 'hello', pid, sessionId: 'sessao-' + pid.slice(-2),
        name, room: 'sala-bolsa', level: 30, rod: '', boat: null });
      const D5 = new WsClient(); await D5.connect(PORT5);
      D5.send(hello5('jogador-d5', 'Davi'));
      const welD5 = await D5.waitFor(m => m.t === 'welcome', 5000, 'welcome D5');
      const gb5 = welD5.world.ghostBag;
      check('Bolsa ativa no welcome (câmara permitida, poça com x/y/r)',
        gb5.active === true && ![1, 3, 21].includes(gb5.chamber) &&
        gb5.r >= 105 && gb5.r <= 130 && gb5.endsAt > Date.now(), JSON.stringify(gb5));
      const E5 = new WsClient(); await E5.connect(PORT5);
      E5.send(hello5('jogador-e5', 'Eva'));
      await E5.waitFor(m => m.t === 'welcome', 5000, 'welcome E5');
      D5.send({ t: 'event', kind: 'catch', eid: 'serp-ok', fish: 'Serpente Anciã de Vertigo',
                fishId: 'serpente_ancia', rarity: 'Secreto', copies: 1, kg: 640, v: 1 });
      const serpOk = await E5.waitFor(m => m.t === 'event' && m.kind === 'catch' &&
        m.eid === 'serp-ok', 5000, 'serpente aceita');
      check('Serpente com Bolsa ativa é aceita e retransmitida', !!serpOk);
      // morte neon: parado dentro da poça em Vertigo por >1,5s
      let seq5 = 0;
      const stateD5 = (x, y) => ({ t: 'state', seq: ++seq5, x, y, vx: 0, vy: 0,
        dir: 'down', state: 'pe', vertigo: 1, inBoat: 0, angle: 0, boatSpeed: 0,
        rod: '', lastRod: '', rodState: 'idle', bobber: null, moving: 0, diving: 0,
        teleport: 1, suit: '', mask: 1, tank: 1, level: 30, name: 'Davi' });
      D5.send(stateD5(gb5.x, gb5.y));
      const neon1 = await D5.waitFor(m => m.t === 'event' && m.kind === 'neon-death',
        6000, 'neon-death');
      check('neon-death após >1,5s dentro da poça ativa', !!neon1);
      D5.send(stateD5(gb5.x, gb5.y));   // continua dentro: não repete
      await sleep(2000);
      check('neon-death 1x por entrada (continuar dentro não repete)',
        D5.count(m => m.t === 'event' && m.kind === 'neon-death') === 1);
      D5.send(stateD5(gb5.x + 2000, gb5.y));   // sai da poça (rearma)
      await sleep(1400); // tick de 1s precisa ver a saída
      D5.send(stateD5(gb5.x, gb5.y));          // entra de novo
      const neonDeadline = Date.now() + 6000;
      while (D5.count(m => m.t === 'event' && m.kind === 'neon-death') < 2 &&
             Date.now() < neonDeadline) await sleep(200);
      check('neon-death de novo ao reentrar na poça',
        D5.count(m => m.t === 'event' && m.kind === 'neon-death') === 2);
      D5.destroy(); E5.destroy();
    } finally { server5.kill('SIGTERM'); }

    // ================= v16 servidor 6: transição da Bolsa avisa na hora =================
    const PORT6 = PORT + 9000;
    const server6 = spawnTracked(process.execPath, [path.join(__dirname, '..', 'server.js')], {
      env: { ...process.env, PORT: String(PORT6),
             OO_GHOSTBAG_CYCLE_SEC: '4', OO_GHOSTBAG_ACTIVE_SEC: '2' },
      stdio: ['ignore', 'ignore', 'pipe'],
    });
    try {
      for (let i = 0; i < 50; i++) { try { await httpGet('/', PORT6); break; } catch (e) { await sleep(100); } }
      const F6 = new WsClient(); await F6.connect(PORT6);
      F6.send({ t: 'hello', pid: 'jogador-f6', sessionId: 'sessao-f6', name: 'Fabio',
                room: 'sala-transicao', level: 1, rod: '', boat: null });
      const welF6 = await F6.waitFor(m => m.t === 'welcome', 5000, 'welcome F6');
      const seenActive = new Set([welF6.world.ghostBag.active]);
      const deadline6 = Date.now() + 7000;
      while (seenActive.size < 2 && Date.now() < deadline6) {
        await sleep(250);
        for (const m of F6.messages) {
          if (m.t === 'world' && m.ghostBag) seenActive.add(m.ghostBag.active);
        }
      }
      check('transição ativa/inativa da Bolsa chega via world broadcast',
        seenActive.has(true) && seenActive.has(false));
      F6.destroy();
    } finally { server6.kill('SIGTERM'); }

    // ================= v17.1: criatura compartilhada + coop validado =================
    const PORT7 = PORT + 10000;
    const server7 = spawnTracked(process.execPath, [path.join(__dirname, '..', 'server.js')], {
      env: { ...process.env, PORT: String(PORT7), OO_START_TOD: '21' },
      stdio: ['ignore', 'ignore', 'pipe'],
    });
    try {
      for (let i = 0; i < 50; i++) { try { await httpGet('/', PORT7); break; } catch (e) { await sleep(100); } }
      const health7 = JSON.parse((await httpGet('/', PORT7)).body);
      check('servidor v18.3.1 no health', health7.version === '18.4.0');
      const A7 = new WsClient(); await A7.connect(PORT7);
      const B7 = new WsClient(); await B7.connect(PORT7);
      A7.send({ t: 'hello', pid: 'jogador-a7', sessionId: 'sessao-a7', name: 'Ana', room: 'sala-criatura', level: 60, rod: '', boat: null });
      B7.send({ t: 'hello', pid: 'jogador-b7', sessionId: 'sessao-b7', name: 'Beto', room: 'sala-criatura', level: 60, rod: '', boat: null });
      const welA7 = await A7.waitFor(m => m.t === 'welcome', 5000, 'welcome A7');
      const welB7 = await B7.waitFor(m => m.t === 'welcome', 5000, 'welcome B7');
      check('welcome traz criatura autoritativa', !!(welA7.world && welA7.world.creature && welA7.world.creature.id));
      check('mesma criatura p/ os dois (id/ciclo)', welA7.world.creature.id === welB7.world.creature.id &&
        welA7.world.creature.cycle === welB7.world.creature.cycle);
      // world broadcast: mesma posição/estado p/ os dois
      await sleep(2600);
      const worldsA = A7.messages.filter(m => m.t === 'world' && m.creature);
      const worldsB = B7.messages.filter(m => m.t === 'world' && m.creature);
      const lastA = worldsA[worldsA.length - 1], lastB = worldsB[worldsB.length - 1];
      check('world broadcast com criatura p/ os dois', !!lastA && !!lastB);
      check('criatura mesma posição/estado no broadcast', lastA.creature.id === lastB.creature.id &&
        lastA.creature.x === lastB.creature.x && lastA.creature.y === lastB.creature.y &&
        lastA.creature.state === lastB.creature.state);
      // coop: mecanismos do Santuário (réplica da fórmula do cliente)
      const anchor = { x: 5030, y: -1390, radius: 495 }, ang = -1.2;
      const cx = anchor.x + Math.cos(ang) * (anchor.radius + 300);
      const cy = anchor.y + Math.sin(ang) * (anchor.radius + 300);
      const mechPos = (mech) => { const a = ang + 0.6 + mech * (Math.PI * 2 / 3);
        return { x: Math.round(cx + Math.cos(a) * 95), y: Math.round(cy + Math.sin(a) * 95) }; };
      let seqA = 0, seqB = 0;
      const stateA = (x, y) => ({ t: 'state', seq: ++seqA, x, y, vx: 0, vy: 0, dir: 'down', state: 'barco',
        vertigo: 0, inBoat: 1, angle: 0, boatSpeed: 0, rod: '', lastRod: '', rodState: 'idle',
        bobber: null, moving: 0, diving: 0, teleport: 1, suit: '', mask: 1, tank: 1, level: 60, name: 'Ana' });
      const stateB = (x, y) => ({ ...stateA(x, y), seq: ++seqB, name: 'Beto' });
      // longe do mecanismo: servidor recusa
      A7.send(stateA(0, 0)); await sleep(300);
      A7.send({ t: 'event', kind: 'coop-mech', eid: 'coop-longe-1', siteId: 'disc_santuario', mech: 0 });
      const farErr = await A7.waitFor(m => m.t === 'error' && m.code === 'coop-too-far', 5000, 'coop-too-far');
      check('coop longe do mecanismo é recusado pelo servidor', !!farErr);
      // os dois nos mecanismos: ack + unlock p/ ambos, mesmo unlockId, 1x
      const m0 = mechPos(0), m1 = mechPos(1);
      A7.send(stateA(m0.x, m0.y)); B7.send(stateB(m1.x, m1.y)); await sleep(400);
      A7.send({ t: 'event', kind: 'coop-mech', eid: 'coop-a-1', siteId: 'disc_santuario', mech: 0 });
      const ack = await A7.waitFor(m => m.t === 'event' && m.kind === 'coop-mech-ack', 5000, 'coop ack');
      check('primeiro mecanismo confirmado (ack)', !!ack);
      B7.send({ t: 'event', kind: 'coop-mech', eid: 'coop-b-1', siteId: 'disc_santuario', mech: 1 });
      const unlockA = await A7.waitFor(m => m.t === 'event' && m.kind === 'coop-unlock', 5000, 'unlock A');
      const unlockB = await B7.waitFor(m => m.t === 'event' && m.kind === 'coop-unlock', 5000, 'unlock B');
      check('coop-unlock p/ os dois com mesmo unlockId', unlockA.unlockId === unlockB.unlockId && !!unlockA.unlockId);
      await sleep(600);
      check('coop-unlock 1x por jogador', A7.count(m => m.kind === 'coop-unlock') === 1 &&
        B7.count(m => m.kind === 'coop-unlock') === 1);
      // mesmo jogador nos dois mecanismos não desbloqueia sozinho
      A7.send(stateA(m0.x, m0.y)); await sleep(300);
      A7.send({ t: 'event', kind: 'coop-mech', eid: 'coop-a-2', siteId: 'disc_santuario', mech: 0 });
      await sleep(300);
      A7.send(stateA(m1.x, m1.y)); await sleep(300);
      A7.send({ t: 'event', kind: 'coop-mech', eid: 'coop-a-3', siteId: 'disc_santuario', mech: 1 });
      await sleep(700);
      check('um jogador sozinho não desbloqueia coop', A7.count(m => m.kind === 'coop-unlock') === 1);
      A7.destroy(); B7.destroy();
    } finally { server7.kill('SIGTERM'); }
    // ================= v17.2: token, captura validada, persistência =================
    const spawnSrv = (port, envExtra) => {
      const proc = spawnTracked(process.execPath,
        [path.join(__dirname, '..', 'server.js')], {
          env: { ...process.env, PORT: String(port), ...(envExtra || {}) },
          stdio: ['ignore', 'ignore', 'pipe'],
        });
      proc._stderr = '';
      proc.stderr.on('data', d => { proc._stderr += d; });
      spawnSrv.last = proc;
      return proc;
    };
    const waitHealth = async (port) => {
      for (let i = 0; i < 150; i++) {
        try { return JSON.parse((await httpGet('/', port)).body); }
        catch (e) { await sleep(100); }
      }
      throw new Error('health não respondeu na porta ' + port +
        ' stderr: ' + ((spawnSrv.last && spawnSrv.last._stderr) || '').slice(-500));
    };
    const killWait = (proc) => killProc(proc, 2500);
    const stateDir = fs.mkdtempSync(path.join(os.tmpdir(), 'oo-state-'));
    const stateFile = path.join(stateDir, 'oo-state.json');
    const PORT8 = PORT + 11000;
    const env8 = { OO_STATE_FILE: stateFile, OO_STATE_SAVE_SEC: '1',
                   OO_GRACE_SEC: '1', OO_CATCH_MIN_INTERVAL_MS: '1200',
                   OO_START_TOD: '20' };
    let commitId8 = null, unlockId8 = null;
    const server8a = spawnSrv(PORT8, env8);
    try {
      const health8 = await waitHealth(PORT8);
      check('v17.2 health: versão + persistence {enabled,restored:false,pathConfigured}',
        health8.version === '18.4.0' && health8.persistence.enabled === true &&
        health8.persistence.restored === false &&
        health8.persistence.pathConfigured === true &&
        health8.persistence.lastSaveAt === null, JSON.stringify(health8.persistence));
      const hello8 = (pid, name, extra) => ({ t: 'hello', protocol: 19, pid,
        sessionId: 'sessao-' + pid.slice(-2), name, room: 'sala-persist',
        level: 30, rod: '', boat: null, ...(extra || {}) });
      const A8 = new WsClient(); await A8.connect(PORT8);
      A8.send(hello8('jogador-p8', 'Paula'));
      const welA8 = await A8.waitFor(m => m.t === 'welcome', 5000, 'welcome A8');
      check('v17.2 primeiro hello emite sessionToken',
        typeof welA8.sessionToken === 'string' && welA8.sessionToken.length >= 40);
      const B8 = new WsClient(); await B8.connect(PORT8);
      B8.send(hello8('jogador-q8', 'Quim'));
      await B8.waitFor(m => m.t === 'welcome', 5000, 'welcome B8');

      // impersonação: pid conhecido sem token / token errado = 4003, sem
      // derrubar a sessão legítima
      const X8 = new WsClient(); await X8.connect(PORT8);
      X8.send(hello8('jogador-p8', 'Impostor', { stok: null }));
      const impErr = await X8.waitFor(m => m.t === 'error' &&
        m.code === 'session-token-invalid', 5000, 'session-token-invalid sem stok');
      check('impersonação sem stok recusada (session-token-invalid + close 4003)',
        !!impErr && (await X8.waitClosed()) === 4003);
      const Y8 = new WsClient(); await Y8.connect(PORT8);
      Y8.send(hello8('jogador-p8', 'Impostor', { stok: 'token-errado-0123456789abcdef' }));
      await Y8.waitFor(m => m.t === 'error' && m.code === 'session-token-invalid',
        5000, 'session-token-invalid stok errado');
      check('impersonação com stok errado recusada (close 4003)',
        (await Y8.waitClosed()) === 4003);
      A8.send({ t: 'ping', ts: 777 });
      await A8.waitFor(m => m.t === 'pong' && m.ts === 777, 5000, 'A8 segue viva');
      check('sessão legítima não cai com tentativa de impersonação', true);
      X8.destroy(); Y8.destroy();

      // captura válida conta; impossíveis são catch-rejected e não contam
      const catch8 = (eid, extra) => ({ t: 'event', kind: 'catch', eid,
        fish: 'Sardinha Azul', rarity: 'Comum', kg: 1, copies: 1, mut: '', v: 0,
        ...(extra || {}) });
      A8.send(catch8('persist-catch-1', { copies: 2 }));
      await B8.waitFor(m => m.t === 'event' && m.kind === 'catch' &&
        m.eid === 'persist-catch-1', 5000, 'catch válido B8');
      await A8.waitFor(m => m.t === 'event' && m.kind === 'goal-state' &&
        m.goal.catches === 2, 5000, 'goal=2');
      A8.send(catch8('bad-1', { fish: 'Peixe Inventado', rarity: 'Secreto' }));
      A8.send(catch8('bad-2', { rarity: 'Secreto' }));
      A8.send(catch8('bad-3', { kg: 9999 }));
      A8.send(catch8('bad-4', { value: 999999 }));
      A8.send(catch8('bad-5', { fish: 'Peixe-Lanterna Abissal', rarity: 'Comum', kg: 3 }));
      A8.send(catch8('bad-6'));   // válida, mas rápida demais após a aceita
      await sleep(600);
      const reasons = A8.messages.filter(m => m.code === 'catch-rejected')
        .map(m => m.reason);
      check('catch-rejected: espécie/raridade/kg/valor/região/ritmo impossíveis',
        reasons.includes('unknown-species') && reasons.includes('rarity-mismatch') &&
        reasons.includes('kg-out-of-range') && reasons.includes('value-out-of-range') &&
        reasons.includes('region-mismatch') && reasons.includes('catch-too-fast'),
        reasons.join(','));
      check('catch rejeitado não retransmite p/ sala',
        B8.count(m => m.t === 'event' && m.kind === 'catch') === 1);
      A8.send({ t: 'event', kind: 'goal-sync-req', eid: 'gs-p8' });
      const goal8 = await A8.waitFor(m => m.t === 'event' && m.kind === 'goal-state' &&
        m.goal.catches === 2, 5000, 'goal segue 2');
      check('catch rejeitado não conta na meta (segue 2)', !!goal8);
      await sleep(1300);
      A8.send(catch8('persist-catch-2'));
      await A8.waitFor(m => m.t === 'event' && m.kind === 'goal-state' &&
        m.goal.catches === 3, 5000, 'goal=3');
      check('captura válida após o intervalo conta (meta=3)', true);

      // troca completa autoritativa (commit precisa sobreviver ao restart)
      const ev8 = (c, kind, eid, extra) => c.send({ t: 'event', kind, eid, ...(extra || {}) });
      for (const [c, pid, prof] of [
        [A8, 'jogador-p8', { coins: 1111, level: 30, xp: 0,
          stats: { totalCaught: 500 },
          fishBag: [{ uid: 'fish-uid-8', fishId: 'fish_3', name: 'Sardinha Azul',
            rarity: 'Comum', mutation: 'none', weight: 1.2, value: 40, region: 'porto' }],
          materials: { escama_cristalina: 2 }, baits: { minhoca: 5 },
          ownedRods: ['improvisada'], equippedRod: 'improvisada',
          ownedBoats: ['jangada'], equippedBoat: 'jangada' }],
        [B8, 'jogador-q8', { coins: 2222, level: 30, xp: 0,
          stats: { totalCaught: 502 }, fishBag: [], materials: { perola: 5 },
          baits: { minhoca: 5 }, potions: { luck_1: 2 },
          ownedRods: ['improvisada'], equippedRod: 'improvisada',
          ownedBoats: ['jangada'], equippedBoat: 'jangada' }],
      ]) {
        c.send({ t: 'auth-register', opId: 'reg-' + pid });
        await c.waitFor(m => m.t === 'auth-ok', 5000, 'reg ' + pid);
        c.send({ t: 'profile-import', opId: 'imp-' + pid, slotId: 'slot1', profile: prof });
        await c.waitFor(m => m.t === 'profile-import-result' && m.ok, 5000, 'imp ' + pid);
      }
      ev8(A8, 'trade-req', 'tr8-req', { to: 'sessao-q8', tid: 'troca-persist' });
      await B8.waitFor(m => m.t === 'event' && m.kind === 'trade-req', 5000, 'trade-req 8');
      ev8(B8, 'trade-accept', 'tr8-acc', { to: 'sessao-p8', tid: 'troca-persist' });
      await A8.waitFor(m => m.t === 'event' && m.kind === 'trade-state' &&
        m.version === 0, 5000, 'trade-state 8 v0');
      ev8(A8, 'trade-offer', 'tr8-off-a', { to: 'sessao-q8', tid: 'troca-persist',
        items: [{ kind: 'material', id: 'escama_cristalina', qty: 2, label: 'Escama' },
                { kind: 'fish', id: 'fish_3', uid: 'fish-uid-8', qty: 1,
                  data: { fishId: 'fish_3', name: 'Sardinha Azul', rarity: 'Comum',
                          mutation: '', weight: 1.2, value: 40 } }] });
      await B8.waitFor(m => m.t === 'event' && m.kind === 'trade-state' &&
        m.version === 1, 5000, 'trade-state 8 v1');
      ev8(B8, 'trade-offer', 'tr8-off-bad', { to: 'sessao-p8', tid: 'troca-persist',
        items: [{ kind: 'fish', id: 'fish_3', uid: 'fish-uid-9', qty: 2,
                  data: { fishId: 'fish_3', name: 'Sardinha Azul', rarity: 'Comum',
                          weight: 1, value: 40 } }] });
      const qtyErr = await B8.waitFor(m => m.t === 'error' && m.code === 'invalid-event',
        5000, 'qty peixe recusado');
      check('troca: peixe (não empilhável) com qty=2 recusado', !!qtyErr);
      ev8(B8, 'trade-offer', 'tr8-off-b', { to: 'sessao-p8', tid: 'troca-persist',
        items: [{ kind: 'potion', id: 'luck_1', qty: 1, label: 'Poção' }] });
      const ts8 = await A8.waitFor(m => m.t === 'event' && m.kind === 'trade-state' &&
        m.version === 2, 5000, 'trade-state 8 v2');
      ev8(A8, 'trade-confirm', 'tr8-conf-a', { to: 'sessao-q8', tid: 'troca-persist', version: 2, offerHash: ts8.offerHash });
      ev8(B8, 'trade-confirm', 'tr8-conf-b', { to: 'sessao-p8', tid: 'troca-persist', version: 2, offerHash: ts8.offerHash });
      const commit8 = await A8.waitFor(m => m.t === 'event' &&
        m.kind === 'trade-commit' && m.tid === 'troca-persist', 5000, 'commit 8');
      commitId8 = commit8.commitId;
      check('troca commit antes do restart', !!commitId8);

      // coop unlock (também persistido)
      const anchor8 = { x: 5030, y: -1390, radius: 495 }, ang8 = -1.2;
      const cx8 = anchor8.x + Math.cos(ang8) * (anchor8.radius + 300);
      const cy8 = anchor8.y + Math.sin(ang8) * (anchor8.radius + 300);
      const mech8 = (mech) => { const a = ang8 + 0.6 + mech * (Math.PI * 2 / 3);
        return { x: Math.round(cx8 + Math.cos(a) * 95),
                 y: Math.round(cy8 + Math.sin(a) * 95) }; };
      const state8 = (name, pos) => ({ t: 'state', seq: 1, x: pos.x, y: pos.y,
        vx: 0, vy: 0, dir: 'down', state: 'barco', vertigo: 0, inBoat: 1,
        angle: 0, boatSpeed: 0, rod: '', lastRod: '', rodState: 'idle',
        bobber: null, moving: 0, diving: 0, teleport: 1, suit: '', mask: 1,
        tank: 1, level: 30, name });
      A8.send(state8('Paula', mech8(0))); B8.send(state8('Quim', mech8(1)));
      await sleep(400);
      ev8(A8, 'coop-mech', 'coop-p8-1', { siteId: 'disc_santuario', mech: 0 });
      await A8.waitFor(m => m.kind === 'coop-mech-ack', 5000, 'coop ack 8');
      ev8(B8, 'coop-mech', 'coop-q8-1', { siteId: 'disc_santuario', mech: 1 });
      const unlock8 = await A8.waitFor(m => m.kind === 'coop-unlock', 5000, 'unlock 8');
      unlockId8 = unlock8.unlockId;
      check('coop-unlock antes do restart', !!unlockId8);
      A8.destroy(); B8.destroy();
    } finally { await killWait(server8a); }

    // snapshot em disco: meta/auditoria/hash — nunca o token em texto puro
    const stateText = fs.readFileSync(stateFile, 'utf8');
    const stateJson = JSON.parse(stateText);
    const roomSaved = stateJson.payload.rooms.find(r => r.id === 'sala-persist');
    check('snapshot: sala com meta=3, auditoria de troca e unlock coop',
      !!roomSaved && roomSaved.goal.catches === 3 &&
      roomSaved.tradeAudit.length === 1 &&
      roomSaved.tradeAudit[0].commitId === commitId8 &&
      roomSaved.coopUnlocks.some(e => e[1] === unlockId8));
    check('snapshot: só hash do token (texto puro não está no arquivo)',
      /^[0-9a-f]{64}$/.test(stateJson.payload.sessionTokens['jogador-p8'].hash) &&
      !stateText.includes(TOKENS.get('jogador-p8')));

    // restart: restaura mundo/meta/token/troca/coop sem duplicar nada
    const server8b = spawnSrv(PORT8, env8);
    try {
      const health8b = await waitHealth(PORT8);
      check('restart: health persistence.restored=true, sala restaurada',
        health8b.persistence.restored === true && health8b.rooms === 1,
        JSON.stringify(health8b.persistence));
      const hello8b = (pid, name, extra) => ({ t: 'hello', protocol: 19, pid,
        sessionId: 'sessao-' + pid.slice(-2), name, room: 'sala-persist',
        level: 30, rod: '', boat: null, ...(extra || {}) });
      const Z8 = new WsClient(); await Z8.connect(PORT8);
      Z8.send(hello8b('jogador-p8', 'Impostor', { stok: null }));
      await Z8.waitFor(m => m.t === 'error' && m.code === 'session-token-invalid',
        5000, 'token persistido exige stok');
      check('restart: pid restaurado sem stok continua recusado (4003)',
        (await Z8.waitClosed()) === 4003);
      Z8.destroy();
      const tokenBefore = TOKENS.get('jogador-p8');
      const A8b = new WsClient(); await A8b.connect(PORT8);
      A8b.send(hello8b('jogador-p8', 'Paula'));   // stok injetado pelo harness
      const welA8b = await A8b.waitFor(m => m.t === 'welcome', 5000, 'welcome A8b');
      check('restart: welcome com meta restaurada (catches=3) e mundo',
        welA8b.goal.catches === 3 && welA8b.goal.parts.length === 1 &&
        typeof welA8b.world.tod === 'number' && !!welA8b.world.ghostBag);
      check('rotação: welcome traz sessionToken novo != anterior',
        !!welA8b.sessionToken && welA8b.sessionToken !== tokenBefore);
      // graça: token anterior ainda vale por 60s (corrida de abas)
      const A8old = new WsClient(); await A8old.connect(PORT8);
      A8old.send(hello8b('jogador-p8', 'Paula', { stok: tokenBefore }));
      const welOld = await A8old.waitFor(m => m.t === 'welcome', 5000, 'welcome graça');
      check('rotação: token anterior aceito dentro da graça de 60s',
        !!welOld.sessionToken && welOld.sessionToken !== welA8b.sessionToken);
      const A8c = new WsClient(); await A8c.connect(PORT8);
      A8c.send(hello8b('jogador-p8', 'Paula'));
      await A8c.waitFor(m => m.t === 'welcome', 5000, 'welcome A8c');
      const B8b = new WsClient(); await B8b.connect(PORT8);
      B8b.send(hello8b('jogador-q8', 'Quim'));
      const welB8b = await B8b.waitFor(m => m.t === 'welcome', 5000, 'welcome B8b');
      check('restart: os dois de volta, meta segue 3, sem duplicar jogador',
        welB8b.players.length === 2 && welB8b.goal.catches === 3);
      // catch duplicado pré-restart (mesmo eid) não conta de novo
      A8c.send({ t: 'event', kind: 'catch', eid: 'persist-catch-1',
        fish: 'Sardinha Azul', rarity: 'Comum', kg: 1, copies: 2, mut: '', v: 0 });
      await sleep(400);
      A8c.send({ t: 'event', kind: 'goal-sync-req', eid: 'gs-p8b' });
      await A8c.waitFor(m => m.t === 'event' && m.kind === 'goal-state' &&
        m.goal.catches === 3, 5000, 'goal segue 3 pós-duplicado');
      check('restart: catch duplicado (eid antigo) não conta de novo',
        B8b.count(m => m.t === 'event' && m.kind === 'catch') === 0);
      // troca idempotente após restart: confirm duplicado = mesmo commit
      A8c.send({ t: 'event', kind: 'trade-confirm', eid: 'tr8-conf-dup',
        to: 'jogador-q8', tid: 'troca-persist', version: 2 });
      const commit8b = await A8c.waitFor(m => m.t === 'event' &&
        m.kind === 'trade-commit' && m.tid === 'troca-persist', 5000, 'commit pós-restart');
      check('restart: trade-confirm duplicado devolve o MESMO commitId',
        commit8b.commitId === commitId8 && commit8b.get.length === 1 &&
        commit8b.give.length === 2);
      // coop: mesmo eid pré-restart não gera unlock novo
      const anchor8 = { x: 5030, y: -1390, radius: 495 }, ang8 = -1.2;
      const cx8 = anchor8.x + Math.cos(ang8) * (anchor8.radius + 300);
      const cy8 = anchor8.y + Math.sin(ang8) * (anchor8.radius + 300);
      const mech8 = (mech) => { const a = ang8 + 0.6 + mech * (Math.PI * 2 / 3);
        return { x: Math.round(cx8 + Math.cos(a) * 95),
                 y: Math.round(cy8 + Math.sin(a) * 95) }; };
      const state8b = (name, pos) => ({ t: 'state', seq: 1, x: pos.x, y: pos.y,
        vx: 0, vy: 0, dir: 'down', state: 'barco', vertigo: 0, inBoat: 1,
        angle: 0, boatSpeed: 0, rod: '', lastRod: '', rodState: 'idle',
        bobber: null, moving: 0, diving: 0, teleport: 1, suit: '', mask: 1,
        tank: 1, level: 30, name });
      A8c.send(state8b('Paula', mech8(0))); B8b.send(state8b('Quim', mech8(1)));
      await sleep(400);
      B8b.send({ t: 'event', kind: 'coop-mech', eid: 'coop-q8-1',
        siteId: 'disc_santuario', mech: 1 });
      await sleep(600);
      check('restart: coop-mech duplicado (eid antigo) não desbloqueia de novo',
        A8c.count(m => m.kind === 'coop-unlock') === 0 &&
        B8b.count(m => m.kind === 'coop-unlock') === 0);
      A8b.destroy(); A8old.destroy(); A8c.destroy(); B8b.destroy();
    } finally { await killWait(server8b); }
    fs.rmSync(stateDir, { recursive: true, force: true });

    // arquivo de estado corrompido: sobe limpo e preserva o original
    const corruptDir = fs.mkdtempSync(path.join(os.tmpdir(), 'oo-corrupt-'));
    const corruptFile = path.join(corruptDir, 'oo-state.json');
    fs.writeFileSync(corruptFile, 'isso não é json {{{');
    const PORT8c = PORT + 12000;
    const server8c = spawnSrv(PORT8c, { OO_STATE_FILE: corruptFile });
    try {
      const health8c = await waitHealth(PORT8c);
      const backups = fs.readdirSync(corruptDir)
        .filter(f => f.startsWith('oo-state.json.corrupt-'));
      check('estado corrompido: servidor sobe, restored=false, original preservado',
        health8c.ok === true && health8c.persistence.restored === false &&
        backups.length === 1);
    } finally { await killWait(server8c); }
    fs.rmSync(corruptDir, { recursive: true, force: true });

    // webhook de estado (opcional): recebe o snapshot, sem token puro
    let webhookBody = null;
    const webhookSrv = http.createServer((req, res) => {
      let body = '';
      req.on('data', d => body += d);
      req.on('end', () => { webhookBody = body; res.writeHead(200); res.end('ok'); });
    });
    await new Promise(r => webhookSrv.listen(0, '127.0.0.1', r));
    const PORT8d = PORT + 13000;
    const hookDir = fs.mkdtempSync(path.join(os.tmpdir(), 'oo-hook-'));
    const server8d = spawnSrv(PORT8d, {
      OO_STATE_FILE: path.join(hookDir, 'oo-state.json'),
      OO_STATE_WEBHOOK_URL: 'http://127.0.0.1:' + webhookSrv.address().port + '/state',
      OO_STATE_SAVE_SEC: '1',
    });
    try {
      await waitHealth(PORT8d);
      const H8 = new WsClient(); await H8.connect(PORT8d);
      H8.send({ t: 'hello', pid: 'jogador-h8', sessionId: 'sessao-h8', name: 'Hugo',
        room: 'sala-hook', level: 1, rod: '', boat: null });
      await H8.waitFor(m => m.t === 'welcome', 5000, 'welcome H8');
      const deadlineHook = Date.now() + 5000;
      while (!webhookBody && Date.now() < deadlineHook) await sleep(100);
      const hookJson = webhookBody ? JSON.parse(webhookBody) : null;
      check('webhook recebe snapshot com hash de token (sem texto puro)',
        !!hookJson && hookJson.schema === 2 &&
        /^[0-9a-f]{64}$/.test(hookJson.payload.sessionTokens['jogador-h8'].hash) &&
        !webhookBody.includes(TOKENS.get('jogador-h8')));
      H8.destroy();
    } finally { await killWait(server8d); webhookSrv.close(); }
    fs.rmSync(hookDir, { recursive: true, force: true });

    // ================= v17.2: carga simulada 2/10/20/32 =================
    const PORT9 = PORT + 14000;
    const server9 = spawnSrv(PORT9, {});
    try {
      await waitHealth(PORT9);
      for (const n of [2, 10, 20, 32]) {
        const tLoad = Date.now();
        const clients = [];
        for (let i = 0; i < n; i++) { const c = new WsClient(); await c.connect(PORT9); clients.push(c); }
        clients.forEach((c, i) => c.send({ t: 'hello', pid: 'carga-' + n + '-' + i,
          sessionId: 'sessao-carga-' + n + '-' + i, name: 'Carga' + i,
          room: 'carga-' + n, level: 10, rod: '', boat: null }));
        const welcomes = await Promise.all(clients.map((c, i) =>
          c.waitFor(m => m.t === 'welcome', 10000, 'welcome carga ' + n + '/' + i)));
        clients.forEach((c, i) => c.send({ t: 'state', seq: 1, x: i * 10, y: 0,
          vx: 0, vy: 0, dir: 'right', state: 'pe', vertigo: 0, inBoat: 0,
          angle: 0, boatSpeed: 0, rod: '', lastRod: '', rodState: 'idle',
          bobber: null, moving: 0, diving: 0, teleport: 1, suit: '', mask: 1,
          tank: 1, level: 10, name: 'Carga' + i }));
        await sleep(700);
        const healthLoad = JSON.parse((await httpGet('/', PORT9)).body);
        const statesSeen = clients[0].count(m => m.t === 'player-state');
        const maxWelcome = Math.max(...welcomes.map(w => w.players.length));
        const joinsSeen = clients[0].count(m => m.t === 'player-join');
        check('carga ' + n + ' clientes: welcomes, presença e health (' +
            (Date.now() - tLoad) + 'ms)',
          welcomes.every(w => w.players.length >= 1) &&
          (maxWelcome === n || joinsSeen >= n - 1) &&
          healthLoad.players === n && healthLoad.online === n &&
          statesSeen >= n - 1,
          'players=' + healthLoad.players + ' states=' + statesSeen +
          ' maxWelcome=' + maxWelcome + ' joins=' + joinsSeen);
        clients.forEach(c => c.send({ t: 'leave' }));
        await sleep(400);
        clients.forEach(c => c.destroy());
      }
    } finally { await killWait(server9); }

    // ================= v18: contas/economia/catch/atividades/guildas =================
    {
      const v18Dir = fs.mkdtempSync(path.join(os.tmpdir(), 'oo-v18-'));
      const v18File = path.join(v18Dir, 'oo-state.json');
      const PORT18 = PORT + 15000;
      const env18 = { OO_STATE_FILE: v18File, OO_STATE_SAVE_SEC: '1',
        OO_START_TOD: '21', OO_GRACE_SEC: '1', OO_CATCH_MIN_INTERVAL_MS: '0',
        OO_AUTH_REGISTER_PER_HOUR: '1000', OO_TOURNAMENT_SEC: '8',
        OO_MISSIONS_TARGET_DIV: '100', OO_BOSS_SHOT_COOLDOWN_MS: '0',
        OO_BOSS_DAMAGE_MULT: '200', OO_EXPEDITION_SEC: '1',
        OO_EXPEDITION_COOLDOWN_SEC: '2', OO_TICKET_TTL_SEC: '120',
        OO_CATCH_SESSION_RATE_MULT: '6' }; // só teste: sessão rápida
      let opSeq = 0;
      const op = () => 'op-' + (++opSeq) + '-' + Math.random().toString(36).slice(2, 8);
      const baseProfile = (extra) => ({
        coins: 2000000, xp: 0, level: 70,
        fishBag: [
          { uid: 'fish-a1', fishId: 'fish_3', name: 'Sardinha Azul', rarity: 'Comum',
            mutation: 'none', weight: 1, value: 32, region: 'porto' },
          { uid: 'fish-a2', fishId: 'fish_9', name: 'Garoupa do Cais', rarity: 'Raro',
            mutation: 'none', weight: 10, value: 210, region: 'porto', fav: true },
          { uid: 'fish-a3', fishId: 'relic_encantada', name: 'Relíquia Encantada',
            rarity: 'Reliquia', mutation: 'none', weight: 21, value: 50000, region: 'porto' },
        ],
        aquarium: [], materials: { madeira_flutuante: 10, perola: 5, coral_arcano: 5 },
        baits: { minhoca: 60, larva: 10 }, potions: { luck_1: 2 },
        auroraTotems: 1, treasureMaps: [{ uid: 'map-a1', state: 'sealed', x: 0, y: 0,
          regionId: 'porto', tier: 2, seed: 7 }],
        ownedRods: ['improvisada', 'madeira'], equippedRod: 'madeira',
        rodEnchants: {}, rodDurability: { madeira: 90 },
        ownedBoats: ['jangada'], equippedBoat: 'jangada',
        diveGear: { mask: 1, tank: 1, fins: 1 }, vertigoLanterns: [],
        equippedLantern: '', equippedSuit: '', coldSuitOwned: false,
        craftedUpgrades: {}, companions: { owned: [], active: '' },
        bestiary: {}, unlockedRegions: ['porto'], openedChests: [],
        quests: { q1: { prog: 3, done: false } }, defeatedBosses: {},
        rebirth: { discoveries: ['disc_vulcanica', 'disc_atlantida'],
          mysteriesDone: [], creaturesSeen: [], knowledge: 0 },
        stats: { totalCaught: 3000 }, achievements: [], titles: ['novato'],
        equippedBait: 'minhoca', ...(extra || {}),
      });
      const hello18 = (pid, name, extra) => ({ t: 'hello', protocol: 19,
        slotId: 'slot1', pid, sessionId: 'sessao-' + pid, name,
        room: 'sala-v18', level: 70, rod: 'madeira', boat: null, ...(extra || {}) });
      const sendState = (client, pid, name, x, y, seqRef, extra) => {
        seqRef.n++;
        client.send({ t: 'state', seq: seqRef.n, x, y, vx: 0, vy: 0, dir: 'down',
          state: 'pe', vertigo: 0, inBoat: 0, angle: 0, boatSpeed: 0,
          rod: 'madeira', lastRod: 'madeira', rodState: 'idle', bobber: null,
          moving: 0, diving: 0, teleport: 1, suit: '', mask: 1, tank: 1,
          level: 70, name, ...(extra || {}) });
      };
      const econ = async (client, kind, payload, extra) => {
        const opId = op();
        client.send({ t: 'econ', opId, kind, payload, ...(extra || {}) });
        return client.waitFor(m => m.t === 'econ-result' && m.opId === opId,
          6000, 'econ ' + kind);
      };
      const makeAccount = async (pid, name, profileExtra, room) => {
        const client = new WsClient(); await client.connect(PORT18);
        client.send(hello18(pid, name, room ? { room } : {}));
        const welcome = await client.waitFor(m => m.t === 'welcome', 6000, 'welcome ' + pid);
        const regOp = op();
        client.send({ t: 'auth-register', opId: regOp });
        const auth = await client.waitFor(m => m.t === 'auth-ok' && m.opId === regOp,
          6000, 'auth-register ' + pid);
        const impOp = op();
        const rawProfile = baseProfile(profileExtra);
        // save distinto por conta (fingerprint v18.1 é do conteúdo)
        rawProfile.stats = { totalCaught: 3000 +
          [...pid].reduce((a, ch) => a + ch.charCodeAt(0), 0) };
        // uids de peixe únicos por conta (save real: timestamp+aleatório);
        // compartilhar uids é near-duplicate e o servidor recusa (v18.1.1)
        if (pid !== 'v18-alice') {
          rawProfile.fishBag = rawProfile.fishBag.map(f =>
            ({ ...f, uid: f.uid + '-' + pid }));
        }
        client.send({ t: 'profile-import', opId: impOp, slotId: 'slot1',
          profile: rawProfile });
        const imported = await client.waitFor(
          m => m.t === 'profile-import-result' && m.opId === impOp, 6000, 'import ' + pid);
        return { client, welcome, auth, imported, rawProfile, pid, name, seq: { n: 0 } };
      };
      // v18.1: joga a sessão transmitindo catch-progress e simulando a
      // mesma física do replay (mola/alvos/cortes) p/ saber quando claimar
      const streamSession = async (client, ticket, mode) => {
        const s = ticket.session;
        const st = ticket._st || (ticket._st = { t0: Date.now(), seq: 0,
          fishPos: s.initialFishPos, fishVel: 0, progress: s.initialProgress,
          barPos: 0.5, stunUntil: -1, cuts: new Set(), lastElapsed: 0 });
        const t0 = st.t0;
        let seq = st.seq, fishPos = st.fishPos, fishVel = st.fishVel;
        let progress = st.progress, barPos = st.barPos, stunUntil = st.stunUntil;
        const cuts = st.cuts;
        for (;;) {
          mergeCatchWindows(client, ticket);
          const elapsed = Date.now() - t0;
          let idx = 0;
          while (idx < s.schedule.length - 1 && s.schedule[idx + 1].atMs <= elapsed) idx++;
          const entry = s.schedule[idx];
          if (entry.cut && !cuts.has(idx) && elapsed >= entry.atMs) {
            cuts.add(idx); progress = Math.min(1, progress + 0.06);
            fishVel = 0; stunUntil = elapsed + 350;
          }
          if (elapsed >= stunUntil) {
            const dt = 0.04;
            const acc = s.springK * (entry.target - fishPos) - s.damping * fishVel;
            fishVel = Math.max(-s.maxVel, Math.min(s.maxVel, fishVel + acc * dt));
            fishPos = Math.max(0, Math.min(1, fishPos + fishVel * dt));
          }
          const want = mode === 'escape' && elapsed > 0
            ? (fishPos > 0.5 ? 0 : 1) : fishPos;
          const maxStep = 3.0 * 0.04;
          barPos += Math.max(-maxStep, Math.min(maxStep, want - barPos));
          const inZone = Math.abs(barPos - fishPos) <= s.barWidth / 2;
          progress += (inZone ? s.progRate : -s.decayRate) * 0.04;
          progress = Math.max(0, Math.min(1, progress));
          client.send({ t: 'catch-progress', ticketId: ticket.ticketId,
            seq: ++seq, elapsedMs: elapsed, barPos,
            challengeId: ticket._challenge && ticket._challenge.id });
          if (mode === 'escape' && progress <= 0 && elapsed > 400) break;
          if (mode !== 'escape' && progress >= 1 &&
              elapsed >= s.minDurationMs + 180) break;
          if (ticket.lineBreak && elapsed >= s.minDurationMs + 80) break;
          if (elapsed > 45000) break;
          await sleep(40);
        }
        Object.assign(st, { seq, fishPos, fishVel, progress, barPos, stunUntil });
      };
      const doCatch = async (acct, bobber) => {
        const tOp = op();
        acct.client.send({ t: 'catch-ticket', opId: tOp, rodId: 'madeira',
          baitId: 'minhoca', enchantId: acct.enchantId || '',
          bobber: bobber || [0, 220], vertigo: false });
        const ticket = await acct.client.waitFor(
          m => m.t === 'catch-ticket-result' && m.opId === tOp, 6000, 'catch-ticket');
        if (!ticket.ok) return { ticket, claim: null };
        let claim = null;
        for (let attempt = 0; attempt < 4; attempt++) {
          await streamSession(acct.client, ticket, 'catch');
          const cOp = op();
          acct.client.send({ t: 'catch-claim', opId: cOp, ticketId: ticket.ticketId });
          claim = await acct.client.waitFor(
            m => m.t === 'catch-result' && m.opId === cOp, 6000, 'catch-claim');
          if (claim.ok || claim.error !== 'catch-incomplete') break;
          if (ticket._st) ticket._st.progress = 0.5; // continua jogando
        }
        return { ticket, claim };
      };

      let server18 = spawnSrv(PORT18, env18);
      try {
        const health18 = await waitHealth(PORT18);
        check('v18 health: versão 18.3.1 + protocol/caps/econLocked=false',
          health18.version === '18.4.0' && health18.protocol === 19 &&
          health18.caps.includes('catch-ticket') && health18.econLocked === false);

        // --- auth + importação saneada
        const A = await makeAccount('v18-alice', 'Alice');
        check('v18.3 welcome: protocol/caps/conta automática sem perfil/act/guild null',
          A.welcome.protocol === 19 && A.welcome.caps.includes('guilds') &&
          A.welcome.caps.includes('auto-identity') &&
          A.welcome.caps.includes('profile-auto-sync') &&
          A.welcome.account.exists === true && A.welcome.account.auto === true &&
          A.welcome.account.profile === null &&
          !!A.welcome.act.tournament && A.welcome.guild === null);
        check('v18.3 auth-register em conta automática: ok SEM secret/recovery',
          /^acc_/.test(A.auth.accountId) && A.auth.ok === true &&
          A.auth.auto === true && !('secret' in A.auth) &&
          !('recoveryCode' in A.auth));
        check('v18 profile-import: ok, rev=1, perfil saneado (moedas/nível/peixes)',
          A.imported.ok === true && A.imported.rev === 1 &&
          A.imported.profile.coins === 2000000 && A.imported.profile.level === 70 &&
          A.imported.profile.fishBag.length === 3);
        sendState(A.client, A.pid, 'Alice', 0, 100, A.seq);
        await sleep(250);

        // importação de novo / clone de fingerprint
        const imp2Op = op();
        A.client.send({ t: 'profile-import', opId: imp2Op, slotId: 'slot1',
          fingerprint: 'fp-outra-0123456789abcdef', profile: baseProfile() });
        const imp2 = await A.client.waitFor(
          m => m.t === 'profile-import-result' && m.opId === imp2Op, 6000, 'import 2x');
        check('v18 profile-import 2x no mesmo slot recusado', imp2.ok === false &&
          imp2.error === 'already-imported');
        const B = await makeAccount('v18-beto', 'Beto');
        sendState(B.client, B.pid, 'Beto', 60, 100, B.seq);
        const cloneOp = op();
        // Beto já importou; usa slot2 com o fingerprint da Alice = clone
        B.client.send({ t: 'profile-import', opId: cloneOp, slotId: 'slot2',
          profile: A.rawProfile });
        const clone = await B.client.waitFor(
          m => m.t === 'profile-import-result' && m.opId === cloneOp, 6000, 'clone');
        check('v18.1 mesmo save em outra conta recusado (migration-reused)',
          clone.ok === false && clone.error === 'migration-reused');
        await sleep(200);

        // --- economia: preço do servidor, replay, seq velho
        const coinsBefore = 2000000;
        const buy1 = await econ(A.client, 'buy',
          { cat: 'bait', id: 'minhoca', qty: 10, price: 1, coins: 999999999 });
        check('v18 econ buy: preço do servidor (10x8=80, amount do cliente ignorado)',
          buy1.ok && buy1.result.price === 80 &&
          buy1.profile.coins === coinsBefore - 80 && buy1.profile.baits.minhoca === 70);
        const replayOp = op();
        A.client.send({ t: 'econ', opId: replayOp, kind: 'buy',
          payload: { cat: 'bait', id: 'larva', qty: 1 } });
        const buyReplay1 = await A.client.waitFor(
          m => m.t === 'econ-result' && m.opId === replayOp, 6000, 'buy replay 1');
        A.client.send({ t: 'econ', opId: replayOp, kind: 'buy',
          payload: { cat: 'bait', id: 'larva', qty: 1 } });
        await sleep(400);
        const replayResults = A.client.messages.filter(
          m => m.t === 'econ-result' && m.opId === replayOp);
        check('v18 econ opId replay: mesmo resultado, sem debitar 2x',
          replayResults.length === 2 && replayResults[1].replayed === true &&
          replayResults[1].profile.coins === buyReplay1.profile.coins);
        const seqOp1 = op(), seqOp2 = op();
        A.client.send({ t: 'econ', opId: seqOp1, seq: 100, kind: 'fav',
          payload: { uid: 'fish-a1' } });
        await A.client.waitFor(m => m.t === 'econ-result' && m.opId === seqOp1, 6000, 'seq 100');
        A.client.send({ t: 'econ', opId: seqOp2, seq: 50, kind: 'fav',
          payload: { uid: 'fish-a1' } });
        const staleSeq = await A.client.waitFor(
          m => m.t === 'econ-result' && m.opId === seqOp2, 6000, 'seq velho');
        check('v18 econ seq velho recusado (anti-replay)',
          staleSeq.ok === false && staleSeq.error === 'stale-seq');
        await econ(A.client, 'fav', { uid: 'fish-a1' }); // desfavorita de volta

        const sellFav = await econ(A.client, 'sell-fish', { uid: 'fish-a2' });
        check('v18 sell-fish favorito protegido', sellFav.ok === false &&
          sellFav.error === 'favorite-protected');
        const sell1 = await econ(A.client, 'sell-fish', { uid: 'fish-a1' });
        check('v18 sell-fish credita valor do perfil', sell1.ok &&
          sell1.result.coins === 32);
        // v18.2.1 regressão: Relíquia VERMELHA (keepRarities) nunca vende
        // no sell-bulk, mesmo se vier em rarities; favorito também fica.
        const sellBulkRed = await econ(A.client, 'sell-bulk',
          { rarities: ['Raro', 'Reliquia'], keepRarities: ['Reliquia'] });
        check('v18.2.1 sell-bulk respeita vermelho: Relíquia e favorito ficam',
          sellBulkRed.ok && sellBulkRed.result.sold === 0 &&
          sellBulkRed.profile.fishBag.some(f => f.uid === 'fish-a3') &&
          sellBulkRed.profile.fishBag.some(f => f.uid === 'fish-a2'),
          JSON.stringify(sellBulkRed.result || sellBulkRed.error));
        // v18.2.1: poção só com Merlin — Irmão recusa, compra longe recusa
        const merchPot = await econ(A.client, 'buy',
          { cat: 'merchant', id: 'naufragios:potion:luck_1', qty: 1 });
        check('v18.2.1 Irmao nao vende pocao (servidor recusa)',
          merchPot.ok === false && merchPot.error === 'wrong-place',
          JSON.stringify(merchPot.error || merchPot.result));
        const potFar = await econ(A.client, 'buy', { cat: 'potion', id: 'luck_1', qty: 1 });
        check('v18.2.1 buy-potion longe do Merlin recusado',
          potFar.ok === false && potFar.error === 'wrong-place',
          JSON.stringify(potFar.error || potFar.result));
        const craftOnly = await econ(A.client, 'buy', { cat: 'rod', id: 'atlantida_rod' });
        check('v18 buy vara craft-only recusado', craftOnly.ok === false &&
          craftOnly.error === 'craft-only');
        const buyBoat = await econ(A.client, 'buy', { cat: 'boat', id: 'canoa' });
        check('v18 buy barco pelo catálogo (350)', buyBoat.ok && buyBoat.result.price === 350);
        const equipBoat = await econ(A.client, 'equip', { cat: 'boat', id: 'canoa' });
        check('v18 equip barco possuído', equipBoat.ok &&
          equipBoat.profile.equippedBoat === 'canoa');
        const usePot = await econ(A.client, 'use-potion', { id: 'luck_1' });
        check('v18 use-potion ativa no perfil (until futuro)',
          usePot.ok && usePot.result.until > Date.now() &&
          usePot.profile.potions.luck_1 === 1);
        const repair = await econ(A.client, 'repair', { rodId: 'madeira' });
        check('v18 repair: custo (100-90)*tier1*2=20, durabilidade cheia',
          repair.ok && repair.result.price === 20 && repair.result.durability === 100);
        const ench = await econ(A.client, 'enchant', { rodId: 'madeira' });
        check('v18 enchant à noite consome relíquia e sorteia encantamento',
          ench.ok && !!ench.result.enchantId &&
          !ench.profile.fishBag.some(f => f.fishId === 'relic_encantada'));
        A.enchantId = ench.result.enchantId;
        const craft = await econ(A.client, 'craft', { recipeId: 'craft_bait_ignea' });
        check('v18 craft sem material recusado', craft.ok === false &&
          craft.error === 'insufficient-materials');
        const craft2 = await econ(A.client, 'craft', { recipeId: 'craft_lantern_abyss' });
        check('v18 craft com materiais+moedas (lanterna abissal)',
          craft2.ok && craft2.profile.craftedUpgrades.abyssLantern === true);

        // --- claims
        const questClaim = await econ(A.client, 'claim', { source: 'quest', id: 'q1' });
        check('v18 claim quest completa credita moedas/xp/isca',
          questClaim.ok && questClaim.result.reward.coins === 200 &&
          questClaim.profile.baits.camarao === 5);
        const questAgain = await econ(A.client, 'claim', { source: 'quest', id: 'q1' });
        check('v18 claim quest 2x recusado', questAgain.ok === false &&
          questAgain.error === 'already-claimed');
        const chestClaim = await econ(A.client, 'claim', { source: 'chest', id: 'porto' });
        check('v18 claim baú do Porto (moedas+material, 1x)',
          chestClaim.ok && chestClaim.result.reward.coins > 0);
        const matQuest = await econ(A.client, 'claim',
          { source: 'material-quest', id: 'mq_porto' });
        check('v18 claim missão de material consome e recompensa',
          matQuest.ok && matQuest.profile.materials.madeira_flutuante >= 6 &&
          matQuest.result.reward.materials.concha_ressonante === 2);
        const sitePosPorto = srv.sitePos('disc_porto');
        sendState(A.client, A.pid, 'Alice', Math.round(sitePosPorto.x),
          Math.round(sitePosPorto.y), A.seq);
        await sleep(250);
        const siteClaim = await econ(A.client, 'claim', { source: 'site', id: 'disc_porto' });
        check('v18.2.1 claim site só nas condições do oceano (ok ou wrong-conditions)',
          (siteClaim.ok && siteClaim.profile.rebirth.discoveries.includes('disc_porto')) ||
          siteClaim.error === 'wrong-conditions',
          JSON.stringify(siteClaim.error || siteClaim.result));
        const mysteryClaim = await econ(A.client, 'claim',
          { source: 'mystery', id: 'mist_tres_arcos' });
        check('v18 claim mistério com pistas completas (ou falta pista se site dormindo)',
          (mysteryClaim.ok && mysteryClaim.result.reward.coins === 60000) ||
          mysteryClaim.error === 'not-complete',
          JSON.stringify(mysteryClaim.error || mysteryClaim.result));
        const today = new Date().toISOString().slice(0, 10);
        const dailySite = srv.dailySiteId(today);
        const dailyPos = srv.sitePos(dailySite);
        sendState(A.client, A.pid, 'Alice', Math.round(dailyPos.x),
          Math.round(dailyPos.y), A.seq);
        await sleep(250);
        const dailyClaim = await econ(A.client, 'claim', { source: 'daily', id: 'daily' });
        check('v18 claim investigação diária no local do dia', dailyClaim.ok &&
          dailyClaim.result.reward.coins === 2500);
        sendState(A.client, A.pid, 'Alice', 0, 100, A.seq);
        await sleep(250);

        // --- totem de Aurora debitado + morte + expedição
        const totem = await econ(A.client, 'aurora-totem', {});
        check('v18 aurora-totem debita 1 e ativa Aurora da sala',
          totem.ok && totem.profile.auroraTotems === 0);
        const worldAurora = await B.client.waitFor(
          m => m.t === 'world' && m.aurora === 1, 6000, 'world aurora');
        check('v18 Aurora visível p/ sala via world', !!worldAurora);
        const coinsPreDeath = totem.profile.coins;
        const death = await econ(A.client, 'death-penalty', {});
        check('v18 death-penalty = 1% das moedas',
          death.ok && death.result.loss === Math.round(coinsPreDeath * 0.01));
        const death2 = await econ(A.client, 'death-penalty', {});
        check('v18 death-penalty com cooldown anti-spam', death2.ok === false &&
          death2.error === 'cooldown');
        const expStart = await econ(A.client, 'expedition-start', { id: 'exp_wreck' });
        check('v18 expedition-start debita custo (12000)',
          expStart.ok && expStart.result.price === 12000);
        const expEarly = await econ(A.client, 'expedition-claim', { id: 'exp_wreck' });
        check('v18 expedition-claim antes do fim recusado', expEarly.ok === false &&
          expEarly.error === 'not-finished');
        await sleep(1300);
        const expClaim = await econ(A.client, 'expedition-claim', { id: 'exp_wreck' });
        check('v18 expedition-claim resolve com sorteio do servidor',
          expClaim.ok && typeof expClaim.result.success === 'boolean');

        // --- catch-ticket
        const badRodOp = op();
        A.client.send({ t: 'catch-ticket', opId: badRodOp, rodId: 'primordial',
          baitId: 'minhoca', bobber: [0, 220], vertigo: false });
        const badRod = await A.client.waitFor(
          m => m.t === 'catch-ticket-result' && m.opId === badRodOp, 6000, 'ticket vara');
        check('v18 catch-ticket vara não possuída recusado',
          badRod.ok === false && badRod.error === 'rod-not-owned');
        const farOp = op();
        A.client.send({ t: 'catch-ticket', opId: farOp, rodId: 'madeira',
          baitId: 'minhoca', enchantId: A.enchantId, bobber: [5000, 5000], vertigo: false });
        const farTicket = await A.client.waitFor(
          m => m.t === 'catch-ticket-result' && m.opId === farOp, 6000, 'ticket longe');
        check('v18 catch-ticket boia longe da presença recusado',
          farTicket.ok === false && farTicket.error === 'invalid-bobber');
        const baitBefore = 70;
        let catch1 = await doCatch(A);
        for (let i = 0; i < 10 && catch1.ticket.lineBreak; i++) {
          catch1 = await doCatch(A);
        }
        check('v18 catch-ticket retorna raridade/shape/lineBreak sem revelar espécie',
          catch1.ticket.ok && !!catch1.ticket.rarity && !!catch1.ticket.shape &&
          catch1.ticket.fishId === undefined);
        check('v18 catch-claim cunha peixe no perfil + XP + bestiário + isca consumida',
          catch1.claim.ok && catch1.claim.fish && catch1.claim.xpGain > 0 &&
          catch1.claim.profile.bestiary[catch1.claim.fish.fishId].count >= 1 &&
          (catch1.claim.profile.baits.minhoca === baitBefore - 1 ||
           catch1.claim.profile.baits.minhoca === baitBefore)); // scrapper pode poupar
        const reuseOp = op();
        A.client.send({ t: 'catch-claim', opId: reuseOp,
          ticketId: catch1.ticket.ticketId, outcome: 'caught' });
        const reuse = await A.client.waitFor(
          m => m.t === 'catch-result' && m.opId === reuseOp, 6000, 'ticket reuso');
        check('v18 catch-claim ticket reusado recusado (uso único)',
          reuse.ok === false && reuse.error === 'ticket-used');
        // evento catch legado recusado p/ protocol 18 com perfil
        A.client.send({ t: 'event', kind: 'catch', eid: 'legado-v18',
          fish: 'Sardinha Azul', rarity: 'Comum', kg: 1, copies: 1 });
        const legacyCatch = await A.client.waitFor(
          m => m.code === 'catch-rejected' && m.reason === 'use-catch-ticket',
          6000, 'catch legado v18');
        check('v18 evento catch legado recusado (use-catch-ticket)', !!legacyCatch);
        // 1 ticket ativo por conta
        const t1Op = op();
        A.client.send({ t: 'catch-ticket', opId: t1Op, rodId: 'madeira',
          baitId: 'minhoca', enchantId: A.enchantId, bobber: [0, 220], vertigo: false });
        const t1 = await A.client.waitFor(
          m => m.t === 'catch-ticket-result' && m.opId === t1Op, 6000, 'ticket ativo 1');
        const t2Op = op();
        A.client.send({ t: 'catch-ticket', opId: t2Op, rodId: 'madeira',
          baitId: 'minhoca', enchantId: A.enchantId, bobber: [0, 220], vertigo: false });
        const t2 = await A.client.waitFor(
          m => m.t === 'catch-ticket-result' && m.opId === t2Op, 6000, 'ticket ativo 2');
        check('v18 1 ticket ativo por conta', t1.ok && t2.ok === false &&
          t2.error === 'ticket-active');
        let escaped = null;
        for (let i = 0; i < 4; i++) {
          await streamSession(A.client, t1, 'escape');
          const escOp = op();
          A.client.send({ t: 'catch-claim', opId: escOp, ticketId: t1.ticketId });
          escaped = await A.client.waitFor(
            m => m.t === 'catch-result' && m.opId === escOp, 6000, 'fuga');
          if (escaped.ok || escaped.error !== 'catch-incomplete') break;
          if (t1._st) t1._st.progress = 0.9;
        }
        check('v18 catch-claim fuga não cunha peixe', escaped.ok &&
          (escaped.outcome === 'escaped' || escaped.outcome === 'line-break') &&
          escaped.fish === null, JSON.stringify(escaped));

        // --- torneio/missões/medidor via capturas validadas (Aurora ativa)
        let meterTierClaim = null, missionDone = false, tournamentScored = false;
        for (let i = 0; i < 25 && (!meterTierClaim || !missionDone); i++) {
          const c = await doCatch(A);
          if (!c.claim || !c.claim.ok) {
            console.log('  [debug] doCatch falhou:', JSON.stringify(c.ticket),
              JSON.stringify(c.claim));
            break;
          }
          const syncOp = op();
          A.client.send({ t: 'profile-sync', opId: syncOp });
          const sync = await A.client.waitFor(
            m => m.t === 'profile-sync-result' && m.opId === syncOp, 6000, 'sync');
          meterTierClaim = sync.pendingClaims.find(x => x.source === 'event-meter') ||
            meterTierClaim;
          const actOp = op();
          A.client.send({ t: 'act', kind: 'state', opId: actOp });
          const actRes = await A.client.waitFor(
            m => m.t === 'act-result' && m.opId === actOp, 6000, 'act state');
          missionDone = actRes.act.missions.items.some(m => m.done) || missionDone;
          tournamentScored = tournamentScored ||
            actRes.act.tournament.ranking.some(r => r.name === 'Alice' && r.points > 0);
        }
        check('v18 torneio pontua captura validada (ranking no act)',
          tournamentScored === true);
        check('v18 medidor de evento/Aurora atinge tier e credita claim',
          !!meterTierClaim && meterTierClaim.credited === true);
        check('v18 missão colaborativa progride/completa com capturas validadas',
          missionDone === true);
        // ack de claim idempotente
        if (meterTierClaim) {
          const ackOp = op();
          A.client.send({ t: 'claim-ack', opId: ackOp, claimId: meterTierClaim.claimId });
          const ack = await A.client.waitFor(
            m => m.t === 'claim-ack-result' && m.opId === ackOp, 6000, 'claim ack');
          check('v18 claim-ack remove pendente', ack.ok && ack.removed === 1);
        }

        // --- claim de criatura itinerante (se presente no ciclo)
        {
          A.client.send({ t: 'event', kind: 'world-sync-req', eid: 'ws-criatura' });
          const worldNow = await A.client.waitFor(
            m => m.t === 'world' && m.world === undefined && m.creature !== undefined,
            6000, 'world creature');
          if (worldNow.creature) {
            let creatureClaim = null;
            for (let i = 0; i < 6; i++) {
              A.client.send({ t: 'event', kind: 'world-sync-req',
                eid: 'ws-criatura-' + i });
              const w2 = await A.client.waitFor(
                m => m.t === 'world' && m.creature !== undefined &&
                  m.creature && m.creature.id === worldNow.creature.id,
                6000, 'world creature retry');
              sendState(A.client, A.pid, 'Alice', w2.creature.x, w2.creature.y, A.seq);
              await sleep(150);
              creatureClaim = await econ(A.client, 'claim',
                { source: 'creature', id: worldNow.creature.id });
              if (creatureClaim.ok) break;
              await sleep(300);
            }
            check('v18 claim criatura observada de perto credita',
              creatureClaim.ok && creatureClaim.result.reward.coins === 3000,
              JSON.stringify(creatureClaim));
            sendState(A.client, A.pid, 'Alice', 0, 100, A.seq);
            await sleep(250);
          } else {
            const creatureClaim = await econ(A.client, 'claim',
              { source: 'creature', id: 'cri_tartaruga_ancia' });
            check('v18 claim criatura ausente recusado',
              creatureClaim.ok === false && creatureClaim.error === 'creature-absent');
          }
        }

        // --- guilda
        const guildOp = op();
        A.client.send({ t: 'guild', kind: 'create', opId: guildOp,
          name: 'Pescadores do Amanhecer', tag: 'PDA' });
        const guildCreated = await A.client.waitFor(
          m => m.t === 'guild-result' && m.opId === guildOp, 6000, 'guild create');
        check('v18 guilda criada com tag/líder', guildCreated.ok &&
          guildCreated.result.guild.tag === 'PDA' &&
          guildCreated.result.guild.myRole === 'leader');
        const guildId = guildCreated.result.guild.id;
        const invOp = op();
        A.client.send({ t: 'guild', kind: 'invite', opId: invOp, toPid: B.pid });
        const invited = await A.client.waitFor(
          m => m.t === 'guild-result' && m.opId === invOp, 6000, 'guild invite');
        const inviteSeen = await B.client.waitFor(
          m => m.t === 'guild-state' && m.invites.some(i => i.guildId === guildId),
          6000, 'convite visto');
        check('v18 convite de guilda entregue ao convidado', invited.ok && !!inviteSeen);
        const accOp = op();
        B.client.send({ t: 'guild', kind: 'accept', opId: accOp, guildId });
        const accepted = await B.client.waitFor(
          m => m.t === 'guild-result' && m.opId === accOp, 6000, 'guild accept');
        check('v18 aceitar convite entra na guilda (2 membros)',
          accepted.ok && accepted.result.guild.memberCount === 2);
        const tagState = await A.client.waitFor(
          m => m.t === 'player-state' && m.player.pid === B.pid &&
            m.player.guildTag === 'PDA', 6000, 'tag no snapshot');
        check('v18 tag da guilda no snapshot de presença', !!tagState);
        B.client.send({ t: 'guild', kind: 'chat', opId: op(), text: 'oi guilda!' });
        const guildChat = await A.client.waitFor(
          m => m.t === 'guild-chat' && m.text === 'oi guilda!', 6000, 'guild chat');
        check('v18 chat de guilda cross-sala p/ membros', !!guildChat);
        const promOp = op();
        A.client.send({ t: 'guild', kind: 'promote', opId: promOp,
          accountId: B.auth.accountId });
        const promoted = await A.client.waitFor(
          m => m.t === 'guild-result' && m.opId === promOp, 6000, 'promote');
        check('v18 promover membro a oficial', promoted.ok &&
          promoted.result.guild.members.find(m => m.accountId === B.auth.accountId).role === 'officer');
        // transferência/kick/leave/disband numa guilda separada
        const C = await makeAccount('v18-caio', 'Caio');
        {
          const D = await makeAccount('v18-duda', 'Duda');
          const g2Op = op();
          C.client.send({ t: 'guild', kind: 'create', opId: g2Op,
            name: 'Clube do Cais', tag: 'CDC' });
          const g2 = await C.client.waitFor(
            m => m.t === 'guild-result' && m.opId === g2Op, 6000, 'guild2 create');
          check('v18 guilda temporária criada', g2.ok, JSON.stringify(g2));
          const g2Id = g2.result.guild.id;
          C.client.send({ t: 'guild', kind: 'invite', opId: op(), toPid: D.pid });
          await D.client.waitFor(m => m.t === 'guild-state' &&
            m.invites.some(i => i.guildId === g2Id), 6000, 'guild2 invite');
          D.client.send({ t: 'guild', kind: 'accept', opId: op(), guildId: g2Id });
          await D.client.waitFor(m => m.t === 'guild-result' && m.ok &&
            m.result.guild && m.result.guild.id === g2Id, 6000, 'guild2 accept');
          const trOp = op();
          C.client.send({ t: 'guild', kind: 'transfer', opId: trOp,
            accountId: D.auth.accountId });
          const transferred = await C.client.waitFor(
            m => m.t === 'guild-result' && m.opId === trOp, 6000, 'guild transfer');
          check('v18 transferir liderança da guilda', transferred.ok &&
            transferred.result.guild.leaderAccountId === D.auth.accountId);
          const kickOp = op();
          D.client.send({ t: 'guild', kind: 'kick', opId: kickOp,
            accountId: C.auth.accountId });
          const kicked = await D.client.waitFor(
            m => m.t === 'guild-result' && m.opId === kickOp, 6000, 'guild kick');
          check('v18 kick remove membro', kicked.ok &&
            kicked.result.guild.memberCount === 1);
          const disOp = op();
          D.client.send({ t: 'guild', kind: 'disband', opId: disOp });
          const disbanded = await D.client.waitFor(
            m => m.t === 'guild-result' && m.opId === disOp, 6000, 'guild disband');
          check('v18 dissolver guilda', disbanded.ok === true);
          D.client.destroy();
        }
        const badGuildOp = op();
        C.client.send({ t: 'guild', kind: 'create', opId: badGuildOp,
          name: 'Pescadores do Amanhecer', tag: 'XYZ' });
        const dupGuild = await C.client.waitFor(
          m => m.t === 'guild-result' && m.opId === badGuildOp, 6000, 'guild dup');
        check('v18 nome de guilda duplicado recusado', dupGuild.ok === false &&
          dupGuild.error === 'name-taken');

        // --- troca autoritativa com holds + offerHash
        const tradeTid = 'troca-v18';
        A.client.send({ t: 'event', kind: 'trade-req', eid: 'tr-v18-1',
          to: B.pid, tid: tradeTid });
        try {
          await B.client.waitFor(m => m.t === 'event' && m.kind === 'trade-req' &&
            m.tid === tradeTid, 6000, 'trade req v18');
        } catch (e) {
          console.log('  [debug] trade-req A erros:',
            JSON.stringify(A.client.messages.filter(m => m.t === 'error').slice(-3)),
            'B fechado=', B.client.closed, 'A fechado=', A.client.closed);
          throw e;
        }
        B.client.send({ t: 'event', kind: 'trade-accept', eid: 'tr-v18-2',
          to: A.pid, tid: tradeTid });
        const tradeActive = await A.client.waitFor(
          m => m.kind === 'trade-state' && m.tid === tradeTid && m.status === 'active',
          6000, 'trade active v18');
        check('v18 troca autoritativa ativa com offerHash',
          tradeActive.authoritative === true && !!tradeActive.offerHash);
        const heldFish = A.imported.profile.fishBag[1]; // favorito: não pode ofertar
        A.client.send({ t: 'event', kind: 'trade-offer', eid: 'tr-v18-3',
          to: B.pid, tid: tradeTid,
          items: [{ kind: 'fish', id: heldFish.fishId, uid: heldFish.uid, qty: 1 }] });
        const favOfferErr = await A.client.waitFor(
          m => m.t === 'error' && m.code === 'favorite-protected', 6000, 'oferta favorito');
        check('v18 oferta de peixe favorito recusada', !!favOfferErr);
        const syncOp2 = op();
        A.client.send({ t: 'profile-sync', opId: syncOp2 });
        const sync2 = await A.client.waitFor(
          m => m.t === 'profile-sync-result' && m.opId === syncOp2, 6000, 'sync 2');
        const offerFish = sync2.profile.fishBag.find(f => !f.fav);
        A.client.send({ t: 'event', kind: 'trade-offer', eid: 'tr-v18-4',
          to: B.pid, tid: tradeTid,
          items: [{ kind: 'fish', id: offerFish.fishId, uid: offerFish.uid, qty: 1 },
                  { kind: 'material', id: 'perola', qty: 2 }] });
        const offerState = await B.client.waitFor(
          m => m.kind === 'trade-state' && m.tid === tradeTid &&
            m.offers[A.pid].length === 2, 6000, 'oferta A');
        const sellHeld = await econ(A.client, 'sell-fish', { uid: offerFish.uid });
        check('v18 hold: peixe ofertado não vende durante a troca',
          sellHeld.ok === false && sellHeld.error === 'item-held');
        B.client.send({ t: 'event', kind: 'trade-offer', eid: 'tr-v18-5',
          to: A.pid, tid: tradeTid,
          items: [{ kind: 'material', id: 'madeira_flutuante', qty: 3 }] });
        const offerState2 = await A.client.waitFor(
          m => m.kind === 'trade-state' && m.tid === tradeTid &&
            m.offers[B.pid].length === 1 && m.version > offerState.version,
          6000, 'oferta B');
        A.client.send({ t: 'event', kind: 'trade-confirm', eid: 'tr-v18-6',
          to: B.pid, tid: tradeTid, version: offerState2.version,
          offerHash: 'hash-errado' });
        const hashErr = await A.client.waitFor(
          m => m.t === 'error' && m.code === 'trade-version-mismatch', 6000, 'hash errado');
        check('v18 confirm com offerHash errado recusado', !!hashErr);
        A.client.send({ t: 'event', kind: 'trade-confirm', eid: 'tr-v18-7',
          to: B.pid, tid: tradeTid, version: offerState2.version,
          offerHash: offerState2.offerHash });
        B.client.send({ t: 'event', kind: 'trade-confirm', eid: 'tr-v18-8',
          to: A.pid, tid: tradeTid, version: offerState2.version,
          offerHash: offerState2.offerHash });
        const commitA = await A.client.waitFor(
          m => m.kind === 'trade-commit' && m.tid === tradeTid, 6000, 'commit A');
        const commitB = await B.client.waitFor(
          m => m.kind === 'trade-commit' && m.tid === tradeTid, 6000, 'commit B');
        check('v18 troca autoritativa commit atômico c/ perfil atualizado',
          commitA.commitId === commitB.commitId && commitA.authoritative === true &&
          !commitA.profile.fishBag.some(f => f.uid === offerFish.uid) &&
          commitB.profile.fishBag.some(f => f.uid === offerFish.uid) &&
          commitA.profile.materials.madeira_flutuante >= 3);

        // abortar troca libera holds
        {
          const tid2 = 'troca-v18-abort';
          A.client.send({ t: 'event', kind: 'trade-req', eid: 'tr-ab-1',
            to: B.pid, tid: tid2 });
          await B.client.waitFor(m => m.t === 'event' && m.kind === 'trade-req' &&
            m.tid === tid2, 6000, 'trade abort req');
          B.client.send({ t: 'event', kind: 'trade-accept', eid: 'tr-ab-2',
            to: A.pid, tid: tid2 });
          await A.client.waitFor(m => m.kind === 'trade-state' && m.tid === tid2 &&
            m.status === 'active', 6000, 'trade abort active');
          const sOp = op();
          A.client.send({ t: 'profile-sync', opId: sOp });
          const syncAbort = await A.client.waitFor(
            m => m.t === 'profile-sync-result' && m.opId === sOp, 6000, 'sync abort');
          const potionQty = syncAbort.profile.potions.luck_1 || 0;
          A.client.send({ t: 'event', kind: 'trade-offer', eid: 'tr-ab-3',
            to: B.pid, tid: tid2,
            items: [{ kind: 'potion', id: 'luck_1', qty: potionQty }] });
          await B.client.waitFor(m => m.kind === 'trade-state' && m.tid === tid2 &&
            m.offers[A.pid].length === 1, 6000, 'oferta abort');
          const useHeld = await econ(A.client, 'use-potion', { id: 'luck_1' });
          check('v18.1 hold: poção ofertada não usa durante a troca',
            potionQty >= 1 && useHeld.ok === false);
          A.client.send({ t: 'event', kind: 'trade-cancel', eid: 'tr-ab-4',
            to: B.pid, tid: tid2 });
          await B.client.waitFor(m => m.t === 'event' && m.kind === 'trade-abort' &&
            m.tid === tid2, 12000, 'trade abort');
          const useAfterAbort = await econ(A.client, 'use-potion', { id: 'luck_1' });
          check('v18 abortar troca libera hold (poção usa depois)',
            useAfterAbort.ok === true);
        }

        // --- chefe cooperativo
        sendState(A.client, A.pid, 'Alice', 5900, -1390, A.seq);
        sendState(B.client, B.pid, 'Beto', 5920, -1360, B.seq);
        await sleep(300);
        const bossJoinA = op(), bossJoinB = op();
        A.client.send({ t: 'act', kind: 'boss-join', opId: bossJoinA, bossId: 'boss_leviata' });
        const joinA = await A.client.waitFor(
          m => m.t === 'act-result' && m.opId === bossJoinA, 6000, 'boss join A');
        const bossStartEarly = op();
        A.client.send({ t: 'act', kind: 'boss-start', opId: bossStartEarly });
        const startEarly = await A.client.waitFor(
          m => m.t === 'act-result' && m.opId === bossStartEarly, 6000, 'boss start cedo');
        check('v18 chefe coop: lobby + mínimo de jogadores p/ iniciar',
          joinA.ok && startEarly.ok === false && startEarly.error === 'need-players');
        B.client.send({ t: 'act', kind: 'boss-join', opId: bossJoinB, bossId: 'boss_leviata' });
        await B.client.waitFor(m => m.t === 'act-result' && m.opId === bossJoinB,
          6000, 'boss join B');
        const bossStart = op();
        A.client.send({ t: 'act', kind: 'boss-start', opId: bossStart });
        const started = await A.client.waitFor(
          m => m.t === 'act-result' && m.opId === bossStart, 6000, 'boss start');
        check('v18 chefe coop HP escala com participantes (1200*1.75=2100)',
          started.ok && started.result.boss.maxHp === 2100 &&
          started.result.boss.status === 'fight');
        const bossPos = started.result.boss;
        const shoot = async (acct, shotId, x, y) => {
          const sOp = op();
          acct.client.send({ t: 'act', kind: 'boss-shoot', opId: sOp, shotId, x, y });
          return acct.client.waitFor(m => m.t === 'act-result' && m.opId === sOp,
            6000, 'boss shoot');
        };
        const miss = await shoot(A, 'shot-miss', bossPos.x + 2000, bossPos.y);
        check('v18 boss-shoot fora do alvo = miss', miss.ok === false &&
          miss.error === 'miss');
        let killed = false, shots = 0;
        while (!killed && shots < 10) {
          const s1 = await shoot(A, 'shot-a-' + shots, bossPos.x, bossPos.y);
          if (s1.ok && s1.result.killed) killed = true;
          if (!killed) {
            const s2 = await shoot(B, 'shot-b-' + shots, bossPos.x, bossPos.y);
            if (s2.ok && s2.result.killed) killed = true;
          }
          shots++;
        }
        check('v18 chefe coop morto com tiros validados', killed === true);
        const syncOp3 = op();
        A.client.send({ t: 'profile-sync', opId: syncOp3 });
        const sync3 = await A.client.waitFor(
          m => m.t === 'profile-sync-result' && m.opId === syncOp3, 6000, 'sync boss');
        check('v18 recompensa do chefe creditada + pendingClaim + defeatedBosses',
          sync3.pendingClaims.some(c => c.source === 'boss-coop' && c.credited) &&
          sync3.profile.defeatedBosses.boss_leviata >= 1);

        // --- expedição em grupo (16 locais, checkpoints, >=2)
        const expSite = 'disc_recife';
        const expPos = srv.sitePos(expSite);
        const expAngle = srv.CAT.discoveries[expSite].angle;
        let expCompleted = false;
        for (let cp = 0; cp < 4; cp++) {
          const ang = expAngle + 0.6 + cp * (Math.PI * 2 / 4);
          const cx = Math.round(expPos.x + Math.cos(ang) * 95);
          const cy = Math.round(expPos.y + Math.sin(ang) * 95);
          const acct = cp % 2 === 0 ? A : B;
          sendState(acct.client, acct.pid, acct.name, cx, cy, acct.seq);
          await sleep(200);
          const cpOp = op();
          acct.client.send({ t: 'act', kind: 'exp-checkpoint', opId: cpOp,
            siteId: expSite, checkpoint: cp });
          const cpRes = await acct.client.waitFor(
            m => m.t === 'act-result' && m.opId === cpOp, 6000, 'checkpoint ' + cp);
          if (cp === 0) {
            check('v18 expedição em grupo checkpoint com presença validada',
              cpRes.ok && cpRes.result.checkpointsDone === 1);
          }
          if (cpRes.ok && cpRes.result.completed) expCompleted = true;
        }
        check('v18 expedição em grupo completa c/ 2 contribuidores e recompensa',
          expCompleted === true);
        sendState(A.client, A.pid, 'Alice', 0, 100, A.seq);
        sendState(B.client, B.pid, 'Beto', 60, 100, B.seq);
        await sleep(250);

        // --- torneio finaliza e credita pódio
        let podiumClaim = null;
        for (let i = 0; i < 20 && !podiumClaim; i++) {
          await sleep(700);
          const sOp = op();
          A.client.send({ t: 'profile-sync', opId: sOp });
          const sync = await A.client.waitFor(
            m => m.t === 'profile-sync-result' && m.opId === sOp, 6000, 'sync torneio');
          podiumClaim = sync.pendingClaims.find(c => c.source === 'tournament');
        }
        check('v18 torneio 10min (8s no teste) finaliza e credita pódio',
          !!podiumClaim && podiumClaim.credited === true);

        // --- v18.3 auth sem fricção: revoke auto é no-op sem segredo;
        // credencial inválida no hello cai p/ identidade automática (não
        // fecha 4003); recover com código errado continua auth-invalid;
        // reconexão é pid+stok (token do aparelho), sem códigos.
        const revokeOp = op();
        A.client.send({ t: 'auth-revoke', opId: revokeOp });
        const revoked = await A.client.waitFor(
          m => m.t === 'auth-ok' && m.opId === revokeOp, 6000, 'revoke auto');
        check('v18.3 auth-revoke em conta automática: ok sem emitir segredo',
          revoked.ok === true && revoked.auto === true &&
          revoked.rotated === false && !('secret' in revoked));
        const badCredClient = new WsClient(); await badCredClient.connect(PORT18);
        badCredClient.send(hello18('v18-alice2', 'Alice2',
          { accountId: A.auth.accountId, secret: 'segredo-errado-velho-0123456789abcdef', stok: null }));
        const badCredWelcome = await badCredClient.waitFor(
          m => m.t === 'welcome', 6000, 'credencial inválida cai p/ auto');
        check('v18.3 secret inválido no hello: welcome auto (sem 4003, conta própria)',
          badCredWelcome.account.exists === true &&
          badCredWelcome.account.auto === true &&
          badCredWelcome.account.accountId !== A.auth.accountId &&
          badCredClient.closed === false);
        badCredClient.destroy();
        const recoverClient = new WsClient(); await recoverClient.connect(PORT18);
        const recOp = op();
        recoverClient.send({ t: 'auth-recover', opId: recOp,
          accountId: A.auth.accountId, recoveryCode: 'XXXX-XXXX-XXXX-XXXX' });
        const recoverErr = await recoverClient.waitFor(
          m => m.t === 'error' && m.code === 'auth-invalid', 6000, 'recover errado');
        check('v18.3 auth-recover com código errado: auth-invalid (legado preservado)',
          !!recoverErr);
        recoverClient.destroy();
        const loginClient = new WsClient(); await loginClient.connect(PORT18);
        loginClient.send(hello18('v18-alice', 'Alice')); // stok do aparelho (harness)
        const loginWelcome = await loginClient.waitFor(
          m => m.t === 'welcome', 6000, 'reconexão pid+stok');
        check('v18.3 reconexão pid+stok traz mesma conta/perfil/guilda no welcome',
          loginWelcome.account.exists === true &&
          loginWelcome.account.accountId === A.auth.accountId &&
          !!loginWelcome.account.profile &&
          loginWelcome.guild && loginWelcome.guild.tag === 'PDA');
        A.client = loginClient; // takeover da identidade
        A.seq = { n: 0 };
        sendState(A.client, A.pid, 'Alice', 0, 100, A.seq);
        await sleep(250);
        const finalCoins = loginWelcome.account.profile.coins;

        // --- estado em disco: sem segredos, ledger encadeado, backups
        await sleep(1300);
        const stateText18 = fs.readFileSync(v18File, 'utf8');
        const stateJson18 = JSON.parse(stateText18);
        check('v18 snapshot schema2 envelope+checksum válido',
          stateJson18.schema === 2 && stateJson18.generation > 0 &&
          typeof stateJson18.checksum === 'string');
        check('v18.3 token/segredos nunca em disco (só hashes; conta auto persiste)',
          !stateText18.includes(loginWelcome.sessionToken) &&
          stateJson18.payload.accounts.some(a => a.id === A.auth.accountId &&
            a.auto === true && a.boundPid === 'v18-alice'));
        check('v18 ledger hash-chain íntegra no snapshot',
          srv.verifyLedgerChain(stateJson18.payload.ledger) &&
          stateJson18.payload.ledger.length > 5);
        const backupFiles = fs.readdirSync(v18Dir)
          .filter(f => f.startsWith('oo-state.json.bak'));
        check('v18 backups rotativos existem (<=9)', backupFiles.length >= 1 &&
          backupFiles.length <= 9, backupFiles.join(','));

        // --- restart: conta/perfil/guilda sobrevivem, replay idempotente
        A.client.destroy(); B.client.destroy(); C.client.destroy();
        await killWait(server18);
        server18 = spawnSrv(PORT18, env18);
        const health18b = await waitHealth(PORT18);
        check('v18 restart restaura contas/guildas',
          health18b.persistence.restored === true && health18b.accounts >= 3 &&
          health18b.guilds >= 1);
        const relogin = new WsClient(); await relogin.connect(PORT18);
        relogin.send(hello18('v18-alice', 'Alice')); // pid+stok pós-restart
        const reloginWelcome = await relogin.waitFor(
          m => m.t === 'welcome', 6000, 'relogin restart');
        check('v18 restart: perfil com mesmas moedas/rev',
          reloginWelcome.account.profile.coins === finalCoins &&
          reloginWelcome.guild.tag === 'PDA',
          JSON.stringify({ coins: reloginWelcome.account.profile.coins, finalCoins }));
        relogin.send({ t: 'econ', opId: replayOp, kind: 'buy',
          payload: { cat: 'bait', id: 'larva', qty: 1 } });
        const replayAfterRestart = await relogin.waitFor(
          m => m.t === 'econ-result' && m.opId === replayOp, 6000, 'replay restart');
        check('v18 opId replay após restart não debita de novo',
          replayAfterRestart.replayed === true &&
          replayAfterRestart.profile.coins === finalCoins,
          JSON.stringify({ replayed: replayAfterRestart.replayed,
            coins: replayAfterRestart.profile && replayAfterRestart.profile.coins, finalCoins }));
        relogin.destroy();
        await killWait(server18);

        // --- corrupção do main: restaura do backup
        fs.writeFileSync(v18File, 'corrompido {{{');
        server18 = spawnSrv(PORT18, env18);
        const health18c = await waitHealth(PORT18);
        check('v18 main corrompido restaura geração anterior (backup)',
          health18c.persistence.restored === true && health18c.accounts >= 3 &&
          health18c.econLocked === false);
        await killWait(server18);

        // --- corrupção total: fail-closed
        for (const f of fs.readdirSync(v18Dir)) {
          if (f.startsWith('oo-state.json')) {
            fs.writeFileSync(path.join(v18Dir, f), 'lixo {{{');
          }
        }
        server18 = spawnSrv(PORT18, env18);
        const health18d = await waitHealth(PORT18);
        check('v18 corrupção total: health econLocked=true, servidor de pé',
          health18d.ok === true && health18d.econLocked === true);
        const lockedClient = new WsClient(); await lockedClient.connect(PORT18);
        lockedClient.send(hello18('v18-locked', 'Locked'));
        await lockedClient.waitFor(m => m.t === 'welcome', 6000, 'welcome locked');
        const lockOp = op();
        lockedClient.send({ t: 'auth-register', opId: lockOp });
        const lockErr = await lockedClient.waitFor(
          m => m.t === 'error' && m.code === 'economy-locked', 6000, 'econ locked');
        check('v18 fail-closed recusa registro/economia sem apagar mundo legado',
          !!lockErr);
        lockedClient.destroy();
        await killWait(server18);
      } finally {
        try { server18.kill('SIGTERM'); } catch (e) {}
        fs.rmSync(v18Dir, { recursive: true, force: true });
      }

      // --- migração schema1 + origem obrigatória + carga v18 2/10/20/32
      const migDir = fs.mkdtempSync(path.join(os.tmpdir(), 'oo-mig-'));
      const migFile = path.join(migDir, 'oo-state.json');
      fs.writeFileSync(migFile, JSON.stringify({ schema: 1, version: '17.2.0',
        savedAt: Date.now(), rooms: [], sessionTokens: {}, bans: [], mutes: [] }));
      const PORTMIG = PORT + 16000;
      const serverMig = spawnSrv(PORTMIG, { OO_STATE_FILE: migFile,
        OO_STATE_SAVE_SEC: '1', OO_REQUIRE_ORIGIN: '1',
        OO_AUTH_REGISTER_PER_HOUR: '1000', OO_START_TOD: '21' });
      try {
        const healthMig = await waitHealth(PORTMIG);
        check('v18 migração schema1->2 restaura sem travar economia',
          healthMig.persistence.restored === true && healthMig.econLocked === false);
        await sleep(1300);
        const migJson = JSON.parse(fs.readFileSync(migFile, 'utf8'));
        check('v18 após migração o arquivo vira envelope schema2',
          migJson.schema === 2 && !!migJson.payload);
        const noOrigin = await rawHandshake(PORTMIG, hsReq(PORTMIG));
        check('v18 OO_REQUIRE_ORIGIN=1 recusa handshake sem Origin (403)',
          noOrigin.includes('403'), noOrigin);
        const withOrigin = await rawHandshake(PORTMIG,
          hsReq(PORTMIG, 'Origin: https://ryanoliveiralages-create.github.io\r\n'));
        check('v18 origem permitida aceita com OO_REQUIRE_ORIGIN=1 (101)',
          withOrigin.includes('101'), withOrigin);
      } finally {
        await killWait(serverMig);
        fs.rmSync(migDir, { recursive: true, force: true });
      }

      const PORTLOAD = PORT + 17000;
      const serverLoad = spawnSrv(PORTLOAD, { OO_STATE_FILE: 'off',
        OO_AUTH_REGISTER_PER_HOUR: '1000', OO_START_TOD: '21',
        OO_CATCH_MIN_INTERVAL_MS: '0' });
      try {
        await waitHealth(PORTLOAD);
        for (const n of [2, 10, 20, 32]) {
          const t0 = Date.now();
          const clients = [];
          for (let i = 0; i < n; i++) {
            const c = new WsClient();
            await c.connect(PORTLOAD, { origin: 'https://ryanoliveiralages-create.github.io' });
            clients.push(c);
          }
          const results = await Promise.all(clients.map(async (c, i) => {
            const pid = 'load18-' + n + '-' + i;
            c.send({ t: 'hello', protocol: 19, slotId: 'slot1', pid,
              sessionId: 'sessao-' + pid, name: 'Load' + i, room: 'load18-' + n,
              level: 70, rod: 'madeira', boat: null });
            await c.waitFor(m => m.t === 'welcome', 10000, 'welcome load ' + pid);
            const rOp = 'reg-' + pid;
            c.send({ t: 'auth-register', opId: rOp });
            await c.waitFor(m => m.t === 'auth-ok' && m.opId === rOp, 10000, 'reg ' + pid);
            const iOp = 'imp-' + pid;
            c.send({ t: 'profile-import', opId: iOp, slotId: 'slot1',
              profile: { ...baseProfile(), coins: 2000000 + n * 1000 + i,
                fishBag: baseProfile().fishBag.map(f =>
                  ({ ...f, uid: f.uid + '-load' + n + '-' + i })),
                stats: { totalCaught: 3000 + n * 100 + i } } });
            const imp = await c.waitFor(
              m => m.t === 'profile-import-result' && m.opId === iOp, 10000, 'imp ' + pid);
            const eOp = 'econ-' + pid;
            c.send({ t: 'econ', opId: eOp, kind: 'buy',
              payload: { cat: 'bait', id: 'minhoca', qty: 1 } });
            const ec = await c.waitFor(
              m => m.t === 'econ-result' && m.opId === eOp, 10000, 'econ ' + pid);
            return imp.ok && ec.ok;
          }));
          const healthLoad = JSON.parse((await httpGet('/', PORTLOAD)).body);
          check('v18 carga ' + n + ' contas: register+import+econ (' +
              (Date.now() - t0) + 'ms)',
            results.every(Boolean) && healthLoad.players === n &&
            healthLoad.accounts >= n,
            'players=' + healthLoad.players + ' accounts=' + healthLoad.accounts);
          clients.forEach(c => c.send({ t: 'leave' }));
          await sleep(400);
          clients.forEach(c => c.destroy());
        }
      } finally { await killWait(serverLoad); }

      const PORTEXP = PORT + 18000;
      const serverExp = spawnSrv(PORTEXP, { OO_STATE_FILE: 'off',
        OO_AUTH_REGISTER_PER_HOUR: '1000', OO_START_TOD: '21',
        OO_TICKET_TTL_SEC: '1' });
      try {
        await waitHealth(PORTEXP);
        const c = new WsClient();
        await c.connect(PORTEXP, { origin: 'https://ryanoliveiralages-create.github.io' });
        c.send({ t: 'hello', protocol: 19, slotId: 'slot1', pid: 'v18-exp',
          sessionId: 'sessao-v18-exp', name: 'Exp', room: 'sala-exp',
          level: 70, rod: 'madeira', boat: null });
        await c.waitFor(m => m.t === 'welcome', 6000, 'welcome exp');
        c.send({ t: 'auth-register', opId: 'reg-exp' });
        await c.waitFor(m => m.t === 'auth-ok', 6000, 'reg exp');
        c.send({ t: 'profile-import', opId: 'imp-exp', slotId: 'slot1',
          fingerprint: 'fp-v18-exp-0123456789abcdef', profile: baseProfile() });
        await c.waitFor(m => m.t === 'profile-import-result' && m.ok, 6000, 'imp exp');
        c.send({ t: 'state', seq: 1, x: 0, y: 100, vx: 0, vy: 0, dir: 'down',
          state: 'pe', vertigo: 0, inBoat: 0, angle: 0, boatSpeed: 0,
          rod: 'madeira', rodState: 'idle', bobber: null, moving: 0, diving: 0,
          teleport: 1, level: 70, name: 'Exp' });
        await sleep(250);
        c.send({ t: 'catch-ticket', opId: 'ticket-exp', rodId: 'madeira',
          baitId: 'minhoca', bobber: [0, 220], vertigo: false });
        const ticketExp = await c.waitFor(
          m => m.t === 'catch-ticket-result' && m.opId === 'ticket-exp', 6000, 'ticket exp');
        await sleep(1300);
        c.send({ t: 'catch-claim', opId: 'claim-exp', ticketId: ticketExp.ticketId,
          outcome: 'caught' });
        const claimExp = await c.waitFor(
          m => m.t === 'catch-result' && m.opId === 'claim-exp', 6000, 'claim exp');
        check('v18 ticket expirado recusado no claim',
          ticketExp.ok && claimExp.ok === false && claimExp.error === 'ticket-expired');
        c.destroy();
      } finally { await killWait(serverExp); }
    }

    // ================= v18.1 =================
    console.log('\n— v18.1: origem/migração, sessão de pesca, trades, restore, anti-cheat —');
    {
      const fs181 = require('fs');
      const os181 = require('os');
      const http181 = require('http');
      const dir181 = fs181.mkdtempSync(path.join(os181.tmpdir(), 'oo181-'));
      let opSeq181 = 0;
      const op181 = () => 'op181-' + (++opSeq181);
      const env181 = extra => Object.assign({
        OO_STATE_FILE: path.join(dir181, 'state.json'),
        OO_CATCH_SESSION_RATE_MULT: '6',
        OO_AUTH_REGISTER_PER_HOUR: '1000', OO_AUTH_HELLO_PER_HOUR: '1000',
        OO_TICKET_PER_MINUTE: '500', OO_ECON_PER_MINUTE: '2000',
        OO_CATCH_MIN_INTERVAL_MS: '0', OO_CATCH_MAX_PER_MINUTE: '500'
      }, extra || {});
      const prof181 = over => Object.assign({
        coins: 5000, level: 30, xp: 0, ownedRods: ['madeira'],
        equippedRod: 'madeira', baits: { minhoca: 50 }, potions: { luck_1: 3 },
        fishBag: [], stats: { totalCaught: 600 }, bestiary: {}
      }, over || {});
      let clientSeq181 = 0;
      const join181 = async (port, pid, room, extra) => {
        const c = new WsClient(); await c.connect(port);
        c.send(Object.assign({ t: 'hello', protocol: 19, pid, room: room || 'sala181', name: pid,
          sessionId: pid + '-s' }, extra || {}));
        const w = await c.waitFor(m => m.t === 'welcome', 6000, 'welcome181');
        c.send({ t: 'state', seq: 1, x: 0, y: 100, vertigo: 0, rod: 'madeira' });
        await sleep(60);
        return { client: c, pid, welcome: w };
      };
      const register181 = async (acct, port) => {
        acct.client.send({ t: 'auth-register', opId: op181() });
        const r = await acct.client.waitFor(m => m.t === 'auth-ok', 6000, 'reg181');
        acct.secret = r.secret; acct.accountId = r.accountId;
        return r;
      };
      const import181 = async (acct, profile, slotId) => {
        const o = op181();
        acct.client.send({ t: 'profile-import', opId: o, slotId: slotId || 'slot1',
          profile, fingerprint: 'forjado-pelo-cliente' });
        return acct.client.waitFor(m => m.t === 'profile-import-result' && m.opId === o,
          6000, 'import181');
      };
      const native181 = async (acct, slotId, opId) => {
        const o = opId || op181();
        acct.client.send({ t: 'profile-create-native', opId: o, slotId: slotId || 'slot1' });
        return acct.client.waitFor(
          m => m.t === 'profile-create-native-result' && m.opId === o, 6000, 'native181');
      };
      const sync181 = async acct => {
        const o = op181();
        acct.client.send({ t: 'profile-sync', opId: o });
        return acct.client.waitFor(m => m.t === 'profile-sync-result' && m.opId === o,
          6000, 'sync181');
      };
      const econ181 = async (acct, kind, payload, opId) => {
        const o = opId || op181();
        acct.client.send({ t: 'econ', opId: o, kind, payload: payload || {} });
        return acct.client.waitFor(m => m.t === 'econ-result' && m.opId === o,
          6000, 'econ181 ' + kind);
      };
      const ticket181 = async (acct, over) => {
        const o = op181();
        acct.client.send(Object.assign({ t: 'catch-ticket', opId: o, rodId: 'madeira',
          baitId: 'minhoca', bobber: [60, 160], x: 0, y: 100, vertigo: 0 }, over || {}));
        return acct.client.waitFor(m => m.t === 'catch-ticket-result' && m.opId === o,
          6000, 'ticket181');
      };
      const stream181 = async (acct, ticket, mode) => {
        const s = ticket.session;
        const st = ticket._st || (ticket._st = { t0: Date.now(), seq: 0,
          fishPos: s.initialFishPos, fishVel: 0, progress: s.initialProgress,
          barPos: 0.5, stunUntil: -1, cuts: new Set() });
        let { seq, fishPos, fishVel, progress, barPos, stunUntil } = st;
        for (;;) {
          mergeCatchWindows(acct.client, ticket);
          const elapsed = Date.now() - st.t0;
          let target = 0.5;
          for (const e of s.schedule) {
            if (e.atMs > elapsed) break;
            target = e.target;
            if (e.cut && !st.cuts.has(e.atMs)) {
              st.cuts.add(e.atMs); progress = Math.min(1, progress + 0.06);
              stunUntil = elapsed + 350; fishVel = 0;
            }
          }
          const dt = 0.04;
          if (elapsed >= stunUntil) {
            fishVel += (s.springK * (target - fishPos) - s.damping * fishVel) * dt;
            fishVel = Math.max(-s.maxVel, Math.min(s.maxVel, fishVel));
            fishPos = Math.max(0.02, Math.min(0.98, fishPos + fishVel * dt));
          }
          const goal = mode === 'escape' && elapsed > 0
            ? (fishPos > 0.5 ? 0.02 : 0.98) : fishPos;
          const step = 3.0 * dt;
          barPos += Math.max(-step, Math.min(step, goal - barPos));
          if (Math.abs(barPos - fishPos) <= s.barWidth / 2) {
            progress = Math.min(1, progress + s.progRate * dt);
          } else progress = Math.max(0, progress - s.decayRate * dt);
          seq++;
          acct.client.send({ t: 'catch-progress', ticketId: ticket.ticketId, seq,
            elapsedMs: elapsed, barPos,
            challengeId: ticket._challenge && ticket._challenge.id });
          if (mode !== 'escape' && progress >= 1 &&
              elapsed >= s.minDurationMs + 180) break;
          if (mode === 'escape' && elapsed > 1000 && progress <= 0.01) break;
          if (elapsed > 45000) break;
          await sleep(40);
        }
        Object.assign(st, { seq, fishPos, fishVel, progress, barPos, stunUntil });
      };
      const claim181 = async (acct, ticketId, over, opId) => {
        const o = opId || op181();
        acct.client.send(Object.assign({ t: 'catch-claim', opId: o, ticketId }, over || {}));
        return acct.client.waitFor(m => m.t === 'catch-result' && m.opId === o,
          6000, 'claim181');
      };
      const waitNew181 = async (acct, fromIdx, pred, label) => {
        const t0 = Date.now();
        for (;;) {
          const m = acct.client.messages.slice(fromIdx).find(pred);
          if (m) return m;
          if (Date.now() - t0 > 6000) throw new Error('timeout esperando: ' + label);
          await sleep(30);
        }
      };
      const catch181 = async (acct, over) => {
        const tk = await ticket181(acct, over);
        if (!tk.ok) return { ticket: tk, claim: null };
        let claim = null;
        for (let i = 0; i < 4; i++) {
          await stream181(acct, tk, 'catch');
          claim = await claim181(acct, tk.ticketId);
          if (claim.ok || claim.error !== 'catch-incomplete') break;
          if (tk._st) tk._st.progress = 0.5;
        }
        return { ticket: tk, claim };
      };

      const srv181 = spawnSrv(18751, env181());
      try {
        await waitHealth(18751);
        const h181 = JSON.parse((await httpGet('/', 18751)).body);
        check('v18.1 health: versão 18.3.1 + caps novas',
          h181.version === '18.4.0' && h181.protocol === 19 &&
          h181.caps.includes('profile-native') && h181.caps.includes('catch-session') &&
          h181.caps.includes('external-restore') &&
          h181.caps.includes('single-instance-lock'));

        // ---- import: legítimo passa quase intacto
        const legit = await join181(18751, 'v181-legit');
        await register181(legit);
        const legitProfile = prof181({ coins: 25000000, level: 100, xp: 100,
          ownedRods: ['madeira', 'primordial'], equippedRod: 'primordial',
          stats: { totalCaught: 5000 }, materials: { perola: 100 } });
        const impLegit = await import181(legit, legitProfile);
        check('v18.1 import legítimo nv100: origem migrada, moedas/vara intactas',
          impLegit.ok === true && impLegit.origin === 'migrated' &&
          impLegit.profile.coins === 25000000 &&
          impLegit.profile.ownedRods.includes('primordial') &&
          impLegit.migration.status === 'migrated' &&
          typeof impLegit.migration.fingerprint === 'string' &&
          impLegit.migration.fingerprint !== 'forjado-pelo-cliente');
        const syncLegit = await sync181(legit);
        check('v18.1 profileView expõe origin+migration',
          syncLegit.profile.origin === 'migrated' &&
          syncLegit.profile.migration.fingerprint === impLegit.migration.fingerprint);

        // ---- import: moedas adulteradas -> teto + heldCoins
        const tamper = await join181(18751, 'v181-tamper');
        await register181(tamper);
        const impTamper = await import181(tamper, prof181({ coins: 999999999,
          level: 10, stats: { totalCaught: 200 } }));
        check('v18.1 moedas adulteradas: teto por nível + excesso em heldCoins',
          impTamper.ok && impTamper.profile.coins === 20000 + 2998 * 100 &&
          impTamper.profile.heldCoins === 999999999 - (20000 + 2998 * 100) &&
          impTamper.migration.heldCoins === impTamper.profile.heldCoins &&
          impTamper.migration.report.some(r => r.field === 'coins' && r.action === 'held'));

        // ---- import: nível/XP implausíveis
        const lvl = await join181(18751, 'v181-lvl');
        await register181(lvl);
        const impLvl = await import181(lvl, prof181({ level: 100, xp: 999999,
          stats: { totalCaught: 2 }, coins: 999999999 }));
        check('v18.1 nível 100 com 2 capturas: nível clampado + relatório',
          impLvl.ok && impLvl.profile.level < 20 &&
          impLvl.migration.report.some(r => r.field === 'level') &&
          impLvl.profile.coins <= 20000 + 2998 * impLvl.profile.level ** 2);

        // ---- import: itens falsos/acima do nível/pilhas
        const fake = await join181(18751, 'v181-fake');
        await register181(fake);
        const manyFish = [];
        for (let i = 0; i < 350; i++) {
          manyFish.push({ uid: 'fake-fish-' + i, fishId: 'fish_3', weight: 1, value: 10 });
        }
        const manyMaps = [];
        for (let i = 0; i < 30; i++) manyMaps.push({ uid: 'fake-map-' + i, tier: 1 });
        const impFake = await import181(fake, prof181({ level: 5,
          stats: { totalCaught: 100 },
          ownedRods: ['madeira', 'primordial', 'vara_inventada'],
          equippedRod: 'primordial', ownedBoats: ['leviata_ship'],
          materials: { perola: 5000 }, baits: { minhoca: 5000 },
          potions: { luck_1: 5000 }, auroraTotems: 999, treasureMaps: manyMaps,
          fishBag: manyFish,
          companions: { owned: ['comp_mergulhador'], active: 'comp_mergulhador' },
          vertigoLanterns: ['lamp_coracao'], equippedLantern: 'lamp_coracao',
          diveGear: { mask: 9, tank: 9, fins: 9 }, coldSuitOwned: true,
          craftedUpgrades: { omniSuit: true }, vertigoMapOwned: true,
          quests: { vq8: { prog: 1, done: true } },
          defeatedBosses: { boss_atlantida: 3 },
          achievements: ['ach_nv100', 'ach_1000'],
          bestiary: { fish_3: 99999 } }));
        const fp = impFake.profile;
        check('v18.1 import fake: vara/barco/companion/lamparina removidos',
          impFake.ok && !fp.ownedRods.includes('primordial') &&
          !fp.ownedRods.includes('vara_inventada') &&
          !fp.ownedBoats.includes('leviata_ship') &&
          fp.companions.owned.length === 0 && fp.vertigoLanterns.length === 0 &&
          fp.ownedRods.includes(fp.equippedRod), JSON.stringify({ rods: fp.ownedRods, boats: fp.ownedBoats, comp: fp.companions, lant: fp.vertigoLanterns, eq: fp.equippedRod }));
        check('v18.1 import fake: pilhas 999, totem 50, mapas 20, bolsa 300',
          fp.materials.perola === 999 && fp.baits.minhoca === 999 &&
          fp.potions.luck_1 === 999 && fp.auroraTotems === 50 &&
          fp.treasureMaps.length === 20 && fp.fishBag.length === 300);
        check('v18.1 import fake: quest/chefe/conquista/mapa Vertigo/trajes barrados',
          fp.quests.vq8.done === false &&
          Object.keys(fp.defeatedBosses).length === 0 &&
          fp.achievements.length === 0 &&
          fp.vertigoMapOwned === false && fp.coldSuitOwned === false &&
          fp.craftedUpgrades.omniSuit === false &&
          fp.diveGear.mask <= 2 && (fp.bestiary.fish_3 || 0) <= 200 &&
          impFake.migration.report.length >= 10, JSON.stringify({ q: fp.quests, bosses: fp.defeatedBosses, ach: fp.achievements, vm: fp.vertigoMapOwned, cold: fp.coldSuitOwned, cu: fp.craftedUpgrades, dg: fp.diveGear, best: fp.bestiary, rep: impFake.migration.report.length }));

        // ---- import: reuso do mesmo save em outra conta + reimport mesmo slot
        const clone = await join181(18751, 'v181-clone');
        await register181(clone);
        const impClone = await import181(clone, legitProfile);
        check('v18.1 mesmo save em outra conta: migration-reused',
          impClone.ok === false && impClone.error === 'migration-reused');
        const impAgain = await import181(legit, legitProfile);
        check('v18.1 reimport no mesmo slot: already-imported',
          impAgain.ok === false && impAgain.error === 'already-imported');

        // ---- perfil nativo
        const nat = await join181(18751, 'v181-native');
        await register181(nat);
        const natOp = op181();
        const nat1 = await native181(nat, 'slot1', natOp);
        check('v18.1 profile-create-native: starter nativo',
          nat1.ok === true && nat1.origin === 'native' &&
          nat1.profile.origin === 'native' && nat1.profile.level === 1 &&
          nat1.migration.status === 'native' && nat1.migration.fingerprint === null);
        const natIdx = nat.client.messages.length;
        nat.client.send({ t: 'profile-create-native', opId: natOp, slotId: 'slot1' });
        const natReplay = await waitNew181(nat, natIdx,
          m => m.t === 'profile-create-native-result' && m.opId === natOp, 'native replay');
        check('v18.1 profile-create-native replay idempotente',
          natReplay.ok === true && natReplay.replayed === true);
        const nat2 = await native181(nat, 'slot1');
        check('v18.1 profile-create-native em slot ocupado: erro',
          nat2.ok === false && nat2.error === 'already-exists');
        const impOnNative = await import181(nat, prof181({ stats: { totalCaught: 601 } }));
        check('v18.1 import sobre perfil nativo: already-imported',
          impOnNative.ok === false && impOnNative.error === 'already-imported');

        // ---- fishing: sem sessão / claim inventado / perfect artificial
        const fisher = await join181(18751, 'v181-fisher');
        await register181(fisher);
        await import181(fisher, prof181({ stats: { totalCaught: 602 } }));
        const claimNoTicket = await claim181(fisher, 'ticket-inexistente',
          { outcome: 'caught', perfect: true });
        check('v18.1 claim sem ticket: recusado, sem recompensa',
          claimNoTicket.ok === false && claimNoTicket.error === 'ticket-invalid');
        fisher.client.send({ t: 'catch-progress', ticketId: 'ticket-inexistente',
          seq: 1, elapsedMs: 0, barPos: 0.5 });
        const progNoTicket = await fisher.client.waitFor(
          m => m.t === 'catch-progress-result', 6000, 'prog sem ticket');
        check('v18.1 progress sem ticket: recusado',
          progNoTicket.ok === false && progNoTicket.error === 'ticket-invalid');

        const tkImm = await ticket181(fisher);
        check('v18.1.1 ticket traz session em janela (sem seed/agenda inteira)',
          tkImm.ok && tkImm.state === 'created' && tkImm.session &&
          tkImm.session.sessionId === tkImm.ticketId &&
          tkImm.session.seed === undefined &&
          tkImm.session.minDurationMs > 0 && tkImm.session.maxDurationMs >= 45000 &&
          tkImm.session.barWidth > 0 && tkImm.session.progRate > 0 &&
          tkImm.session.decayRate > 0 && Array.isArray(tkImm.session.schedule) &&
          tkImm.session.schedule.length >= 1 &&
          tkImm.session.schedule.length < 15 &&
          tkImm.session.schedule[0].atMs === 0 &&
          tkImm.session.schedule.every(e => e.atMs <= 3500) &&
          tkImm.session.scheduleWindow &&
          tkImm.session.scheduleWindow.toMs === 3500 &&
          tkImm.session.challenge && !!tkImm.session.challenge.id &&
          typeof tkImm.session.serpente === 'boolean');
        const claimImm = await claim181(fisher, tkImm.ticketId,
          { outcome: 'caught', perfect: true });
        check('v18.1 claim imediato/perfect inventado: catch-incomplete',
          claimImm.ok === false && claimImm.error === 'catch-incomplete');
        await sleep(tkImm.session.minDurationMs + 100);
        const claimNoStream = await claim181(fisher, tkImm.ticketId,
          { outcome: 'caught', perfect: true, escaped: false });
        check('v18.1 claim sem stream após minDuration: catch-incomplete',
          claimNoStream.ok === false && claimNoStream.error === 'catch-incomplete');
        // ticket não foi consumido: joga de verdade e captura
        let claimReal = null;
        for (let i = 0; i < 4; i++) {
          await stream181(fisher, tkImm, 'catch');
          claimReal = await claim181(fisher, tkImm.ticketId);
          if (claimReal.ok || claimReal.error !== 'catch-incomplete') break;
          if (tkImm._st) tkImm._st.progress = 0.5;
        }
        check('v18.1 ticket incompleto não consumido; stream real captura',
          claimReal.ok === true && claimReal.outcome === 'caught' &&
          claimReal.fish && typeof claimReal.perfect === 'boolean' &&
          claimReal.replay && claimReal.replay.progress >= 0.985);
        const fishCount1 = (await sync181(fisher)).profile.fishBag.length;
        const claimReuse = await claim181(fisher, tkImm.ticketId);
        check('v18.1 ticket reusado (novo opId): ticket-used, sem 2ª recompensa',
          claimReuse.ok === false && claimReuse.error === 'ticket-used' &&
          (await sync181(fisher)).profile.fishBag.length === fishCount1);

        // repeat reward: mesmo opId devolve o mesmo peixe, sem duplicar
        const c2 = await catch181(fisher);
        const c2op = op181();
        // c2 já claimou com op próprio; repete o claim do ticket com novo op
        const c2again = await claim181(fisher, c2.ticket.ticketId, {}, c2op);
        check('v18.1 segunda recompensa do mesmo ticket: bloqueada',
          c2.claim.ok === true && c2again.ok === false &&
          (await sync181(fisher)).profile.fishBag.length === fishCount1 + 1,
          JSON.stringify({ c2: c2.claim, again: c2again, fishCount1 }));

        // ---- fishing: teleporte da barra / seq / barPos / relógio
        const tkTp = await ticket181(fisher);
        fisher.client.send({ t: 'catch-progress', ticketId: tkTp.ticketId, seq: 1,
          elapsedMs: 0, barPos: 0 });
        await sleep(50);
        fisher.client.send({ t: 'catch-progress', ticketId: tkTp.ticketId, seq: 2,
          elapsedMs: 40, barPos: 1 });
        const tpRes = await fisher.client.waitFor(
          m => m.t === 'catch-progress-result' && m.error === 'bar-velocity',
          6000, 'teleporte barra');
        fisher.client.send({ t: 'catch-progress', ticketId: tkTp.ticketId, seq: 3,
          elapsedMs: 80, barPos: 1.5 });
        const bpRes = await fisher.client.waitFor(
          m => m.t === 'catch-progress-result' && m.error === 'invalid-sample',
          6000, 'barPos fora');
        fisher.client.send({ t: 'catch-progress', ticketId: tkTp.ticketId, seq: 1,
          elapsedMs: 90, barPos: 0.1 });
        const seqRes = await fisher.client.waitFor(
          m => m.t === 'catch-progress-result' && m.error === 'seq-conflict',
          6000, 'seq nao monotono');
        // amostra recusada NÃO consome seq: o esperado continua 2 (seq-gap)
        fisher.client.send({ t: 'catch-progress', ticketId: tkTp.ticketId, seq: 4,
          elapsedMs: 999999, barPos: 0.1 });
        // v18.3.1: gap de seq não trava mais; elapsed absurdo continua recusado
        const gapRes = await fisher.client.waitFor(
          m => m.t === 'catch-progress-result' &&
            (m.error === 'elapsed-out-of-range' || m.error === 'elapsed-ahead-of-server') &&
            m.ticketId === tkTp.ticketId,
          6000, 'seq gap');
        fisher.client.send({ t: 'catch-progress', ticketId: tkTp.ticketId, seq: 2,
          elapsedMs: 999999, barPos: 0.1 });
        const clockRes = await fisher.client.waitFor(
          m => m.t === 'catch-progress-result' &&
            (m.error === 'elapsed-out-of-range' || m.error === 'elapsed-ahead-of-server'),
          6000, 'elapsed futuro');
        check('v18.1.1 stream inválido: velocidade/barPos/duplicado/gap/relógio recusados c/ state+resume',
          tpRes.ok === false && bpRes.ok === false && seqRes.ok === false &&
          gapRes.ok === false && gapRes.state === 'active' &&
          gapRes.resume && gapRes.resume.nextSeq === 2 &&
          clockRes.ok === false);
        tkTp._st = { t0: Date.now() - 100, seq: 1, fishPos: 0.5, fishVel: 0,
          progress: 0.2, barPos: 0, stunUntil: -1, cuts: new Set() };
        let claimEsc = null;
        for (let i = 0; i < 4; i++) {
          await stream181(fisher, tkTp, 'escape');
          claimEsc = await claim181(fisher, tkTp.ticketId, { outcome: 'caught' });
          if (claimEsc.ok || claimEsc.error !== 'catch-incomplete') break;
          if (tkTp._st) tkTp._st.progress = 0.9;
        }
        check('v18.1 replay decide fuga (outcome do cliente ignorado)',
          claimEsc.ok === true && claimEsc.outcome === 'escaped' && !claimEsc.fish);

        // ---- fishing: vara não possuída / coordenadas falsas / sem presença
        const tkRod = await ticket181(fisher, { rodId: 'primordial' });
        check('v18.1 ticket com vara não possuída: rod-not-owned',
          tkRod.ok === false && tkRod.error === 'rod-not-owned');
        const tkFar = await ticket181(fisher, { bobber: [8000, 8000] });
        check('v18.1 boia longe da presença: invalid-bobber',
          tkFar.ok === false && tkFar.error === 'invalid-bobber');
        const tkFalse = await ticket181(fisher, { x: 8000, y: 8000 });
        check('v18.1 coordenada declarada falsa: false-position',
          tkFalse.ok === false && tkFalse.error === 'false-position');
        const noPres = new WsClient(); await noPres.connect(18751);
        noPres.send({ t: 'hello', protocol: 19, pid: 'v181-nopres', room: 'sala181',
          name: 'nopres', sessionId: 'v181-nopres-s' });
        await noPres.waitFor(m => m.t === 'welcome', 6000, 'welcome nopres');
        noPres.send({ t: 'auth-register', opId: op181() });
        await noPres.waitFor(m => m.t === 'auth-ok', 6000, 'reg nopres');
        noPres.send({ t: 'profile-create-native', opId: op181(), slotId: 'slot1' });
        await noPres.waitFor(m => m.t === 'profile-create-native-result', 6000, 'nat nopres');
        const tkNoPresOp = op181();
        noPres.send({ t: 'catch-ticket', opId: tkNoPresOp, rodId: 'improvisada',
          baitId: 'minhoca', bobber: [60, 160] });
        const tkNoPres = await noPres.waitFor(
          m => m.t === 'catch-ticket-result' && m.opId === tkNoPresOp, 6000, 'ticket nopres');
        check('v18.1 ticket sem presença: no-presence',
          tkNoPres.ok === false && tkNoPres.error === 'no-presence');
        noPres.destroy();

        // ---- trades
        const traderA = await join181(18751, 'v181-trade-a');
        await register181(traderA);
        const impTA = await import181(traderA, prof181({ stats: { totalCaught: 603 },
          fishBag: [{ uid: 'trade-fish-a', fishId: 'fish_3', weight: 2, value: 50 }],
          materials: { perola: 5 } }));
        const traderB = await join181(18751, 'v181-trade-b');
        await register181(traderB);
        const impTB = await import181(traderB, prof181({ stats: { totalCaught: 604 },
          fishBag: [{ uid: 'trade-fish-b', fishId: 'fish_3', weight: 3, value: 60 }] }));
        const legacy = await join181(18751, 'v181-legacy');
        traderA.client.send({ t: 'event', kind: 'trade-req', eid: 't181-req-leg',
          to: legacy.pid, tid: 't181-leg' });
        const legErr = await traderA.client.waitFor(m => m.t === 'error' &&
          m.code === 'trade-requires-profile', 6000, 'trade legado');
        check('v18.1 troca com legado: trade-requires-profile',
          legErr.code === 'trade-requires-profile' && /perfil/.test(legErr.message));
        legacy.client.destroy();

        traderA.client.send({ t: 'event', kind: 'trade-req', eid: 't181-req-1',
          to: traderB.pid, tid: 't181-1' });
        await traderB.client.waitFor(m => m.kind === 'trade-req', 6000, 'req trade181');
        traderB.client.send({ t: 'event', kind: 'trade-accept', eid: 't181-acc-1',
          to: traderA.pid, tid: 't181-1' });
        await traderA.client.waitFor(m => m.kind === 'trade-state' &&
          m.tid === 't181-1' && m.status === 'active', 6000, 'trade ativa181');
        // item inexistente e item do outro
        traderA.client.send({ t: 'event', kind: 'trade-offer', eid: 't181-off-x',
          to: traderB.pid, tid: 't181-1',
          items: [{ kind: 'fish', id: 'fish_3', uid: 'nao-existe', qty: 1 }] });
        const offX = await traderA.client.waitFor(m => m.t === 'error' &&
          m.code === 'item-not-owned', 6000, 'oferta inexistente');
        traderA.client.send({ t: 'event', kind: 'trade-offer', eid: 't181-off-y',
          to: traderB.pid, tid: 't181-1',
          items: [{ kind: 'fish', id: 'fish_3', uid: 'trade-fish-b', qty: 1 }] });
        await sleep(300);
        check('v18.1 oferta de item inexistente/do outro: item-not-owned',
          offX.code === 'item-not-owned');
        // oferta válida + hold + concorrente
        traderA.client.send({ t: 'event', kind: 'trade-offer', eid: 't181-off-1',
          to: traderB.pid, tid: 't181-1',
          items: [{ kind: 'fish', id: 'fish_3', uid: 'trade-fish-a', qty: 1 }] });
        const stOffer = await traderB.client.waitFor(m => m.kind === 'trade-state' &&
          m.tid === 't181-1' && m.offers[traderA.pid].length === 1, 6000, 'oferta181');
        const sellHeld = await econ181(traderA, 'sell-fish', { uid: 'trade-fish-a' });
        check('v18.1 item reservado não vende via econ (hold)',
          sellHeld.ok === false && sellHeld.error === 'item-held');
        const traderC = await join181(18751, 'v181-trade-c');
        await register181(traderC);
        await import181(traderC, prof181({ stats: { totalCaught: 605 } }));
        traderC.client.send({ t: 'event', kind: 'trade-req', eid: 't181-req-c',
          to: traderA.pid, tid: 't181-c' });
        const busyErr = await traderC.client.waitFor(m => m.t === 'error' &&
          m.code === 'trade-busy', 6000, 'trade concorrente');
        check('v18.1 troca concorrente com quem já troca: trade-busy',
          busyErr.code === 'trade-busy');
        // confirmar, modificar oferta (zera), hash velho recusado, commit 1x
        traderA.client.send({ t: 'event', kind: 'trade-confirm', eid: 't181-conf-a1',
          to: traderB.pid, tid: 't181-1', version: stOffer.version,
          offerHash: stOffer.offerHash });
        await sleep(200);
        traderB.client.send({ t: 'event', kind: 'trade-offer', eid: 't181-off-b1',
          to: traderA.pid, tid: 't181-1',
          items: [{ kind: 'material', id: 'perola', qty: 1 }] });
        // B não tem pérola: oferta recusada; usa poção que ele tem
        await sleep(200);
        traderB.client.send({ t: 'event', kind: 'trade-offer', eid: 't181-off-b2',
          to: traderA.pid, tid: 't181-1',
          items: [{ kind: 'potion', id: 'luck_1', qty: 1 }] });
        const stOffer2 = await traderA.client.waitFor(m => m.kind === 'trade-state' &&
          m.tid === 't181-1' && m.offers[traderB.pid].length === 1 &&
          m.version > stOffer.version, 6000, 'oferta modificada181');
        check('v18.1 modificar oferta zera confirmações',
          stOffer2.confirmed[traderA.pid] === false);
        traderA.client.send({ t: 'event', kind: 'trade-confirm', eid: 't181-conf-old',
          to: traderB.pid, tid: 't181-1', version: stOffer.version,
          offerHash: stOffer.offerHash });
        const oldErr = await traderA.client.waitFor(m => m.t === 'error' &&
          m.code === 'trade-version-mismatch', 6000, 'confirm velho181');
        traderA.client.send({ t: 'event', kind: 'trade-confirm', eid: 't181-conf-a2',
          to: traderB.pid, tid: 't181-1', version: stOffer2.version,
          offerHash: stOffer2.offerHash });
        traderB.client.send({ t: 'event', kind: 'trade-confirm', eid: 't181-conf-b2',
          to: traderA.pid, tid: 't181-1', version: stOffer2.version,
          offerHash: stOffer2.offerHash });
        const commitA = await traderA.client.waitFor(m => m.kind === 'trade-commit' &&
          m.tid === 't181-1', 6000, 'commit181');
        await traderB.client.waitFor(m => m.kind === 'trade-commit' &&
          m.tid === 't181-1', 6000, 'commit181 B');
        const commitIdx = traderA.client.messages.length;
        traderA.client.send({ t: 'event', kind: 'trade-confirm', eid: 't181-conf-a3',
          to: traderB.pid, tid: 't181-1', version: stOffer2.version,
          offerHash: stOffer2.offerHash });
        const commitAgain = await waitNew181(traderA, commitIdx,
          m => m.kind === 'trade-commit' && m.tid === 't181-1', 'commit repetido181');
        const profA2 = (await sync181(traderA)).profile;
        const profB2 = (await sync181(traderB)).profile;
        check('v18.1 commit único: peixe mudou 1x, confirm repetido idempotente',
          oldErr.code === 'trade-version-mismatch' &&
          commitAgain.commitId === commitA.commitId &&
          !profA2.fishBag.some(f => f.uid === 'trade-fish-a') &&
          profB2.fishBag.filter(f => f.uid === 'trade-fish-a').length === 1);
        // disconnect mid-trade
        traderA.client.send({ t: 'event', kind: 'trade-req', eid: 't181-req-2',
          to: traderB.pid, tid: 't181-2' });
        await traderB.client.waitFor(m => m.kind === 'trade-req' && m.tid === 't181-2',
          6000, 'req2 181');
        traderB.client.send({ t: 'event', kind: 'trade-accept', eid: 't181-acc-2',
          to: traderA.pid, tid: 't181-2' });
        await traderA.client.waitFor(m => m.kind === 'trade-state' &&
          m.tid === 't181-2' && m.status === 'active', 6000, 'trade2 ativa');
        traderB.client.send({ t: 'event', kind: 'trade-offer', eid: 't181-off-2',
          to: traderA.pid, tid: 't181-2',
          items: [{ kind: 'fish', id: 'fish_3', uid: 'trade-fish-a', qty: 1 }] });
        await traderA.client.waitFor(m => m.kind === 'trade-state' &&
          m.tid === 't181-2' && m.offers[traderB.pid].length === 1, 6000, 'oferta2 181');
        traderB.client.destroy();
        const abortDisc = await traderA.client.waitFor(m => m.kind === 'trade-abort' &&
          m.tid === 't181-2', 8000, 'abort disconnect181');
        check('v18.1 disconnect mid-trade aborta sem duplicar',
          abortDisc.reason === 'disconnect');
        traderC.client.destroy();

        // ---- anti-cheat: sem auth / schema inválido / flood / manipulação
        const anon = await join181(18751, 'v181-anon');
        const econAnon = await econ181(anon, 'sell-fish', { uid: 'x' });
        const tkAnon = await ticket181(anon);
        const natAnon = await native181(anon);
        // v18.3: hello já cria conta automática; sem PERFIL econ/catch
        // recusam (no-profile) e o native cria o perfil na conta auto.
        check('v18.3 conta automática sem perfil: econ/catch recusados, native cria',
          anon.welcome.account.auto === true &&
          econAnon.ok === false && econAnon.error === 'no-profile' &&
          tkAnon.ok === false && tkAnon.error === 'no-profile' &&
          natAnon.ok === true && natAnon.class === 'native-verified',
          JSON.stringify({ econ: econAnon.error, tk: tkAnon.error,
            nat: natAnon.error || natAnon.class }));
        anon.client.sendRaw('[]');
        anon.client.sendRaw('{"t":123}');
        anon.client.sendRaw('{"t":"mensagem-inventada"}');
        const unk = await anon.client.waitFor(m => m.t === 'error' &&
          m.code === 'unknown-message', 6000, 'schema invalido181');
        anon.client.send({ t: 'ping', ts: 42 });
        const pong = await anon.client.waitFor(m => m.t === 'pong' && m.ts === 42,
          6000, 'pong apos schema invalido');
        check('v18.1 schema inválido recusado e conexão segue viva',
          unk.code === 'unknown-message' && pong.ts === 42);
        const pongsBefore = anon.client.messages.filter(m => m.t === 'pong').length;
        for (let i = 0; i < 150; i++) anon.client.send({ t: 'ping', ts: i });
        await sleep(700);
        const pongs = anon.client.messages.filter(m => m.t === 'pong').length - pongsBefore;
        check('v18.1 flood de mensagens é limitado (rate) e servidor segue',
          pongs > 0 && pongs < 150);
        anon.client.destroy();
        const buyOp = op181();
        const coinsBefore = (await sync181(fisher)).profile.coins;
        const buy1 = await econ181(fisher, 'buy',
          { cat: 'bait', id: 'minhoca', qty: 1, price: 0, coins: 999999999 }, buyOp);
        const buyIdx = fisher.client.messages.length;
        fisher.client.send({ t: 'econ', opId: buyOp, kind: 'buy',
          payload: { cat: 'bait', id: 'minhoca', qty: 1, price: 0 } });
        const buy2 = await waitNew181(fisher, buyIdx,
          m => m.t === 'econ-result' && m.opId === buyOp, 'buy replay');
        const coinsAfter = (await sync181(fisher)).profile.coins;
        check('v18.1 preço/moedas do cliente ignorados; tx repetida não debita 2x',
          buy1.ok === true && buy2.replayed === true &&
          coinsAfter === coinsBefore - buy1.result.price && buy1.result.price > 0);
        const questFake = await econ181(fisher, 'claim', { source: 'quest', id: 'q6' });
        check('v18.1 claim de quest não concluída: recusado',
          questFake.ok === false);
        [legit, tamper, lvl, fake, clone, nat, fisher, traderA].forEach(a => a.client.destroy());
      } finally { await killWait(srv181); }

      // ---- ranking nativo separado (servidor próprio, torneio curto)
      {
        const dirRank = fs181.mkdtempSync(path.join(os181.tmpdir(), 'oo181-rank-'));
        const srvRank = spawnSrv(18752, env181({
          OO_STATE_FILE: path.join(dirRank, 'state.json'), OO_TOURNAMENT_SEC: '120' }));
        try {
          await waitHealth(18752);
          const mig = await join181(18752, 'v181-rank-mig');
          await register181(mig);
          await import181(mig, prof181({ stats: { totalCaught: 700 },
            bestiary: { fish_3: { count: 400 }, fish_5: { count: 280 } } }));
          const natR = await join181(18752, 'v181-rank-nat');
          await register181(natR);
          await native181(natR);
          // nativo ganha isca p/ pescar (starter já tem minhoca)
          const cMig = await catch181(mig);
          const cNat = await catch181(natR, { rodId: 'improvisada' });
          check('v18.1 ranking: migrado e nativo capturam p/ pontuar',
            cMig.claim && cMig.claim.ok && cNat.claim && cNat.claim.ok);
          mig.client.send({ t: 'act', opId: op181(), kind: 'state', payload: {} });
          const actSt = await mig.client.waitFor(m => m.t === 'act-result' &&
            m.kind === 'state', 6000, 'act state181');
          const ranking = actSt.act.tournament.ranking || [];
          const nativeRanking = actSt.act.tournament.nativeRanking || [];
          check('v18.1 ranking geral tem selo de origem; nativo exclui migrado',
            ranking.some(e => e.origin === 'migrated') &&
            ranking.some(e => e.origin === 'native') &&
            nativeRanking.length > 0 &&
            nativeRanking.every(e => e.origin === 'native'));
          mig.client.destroy(); natR.client.destroy();
        } finally { await killWait(srvRank); }
      }

      // ---- ticket expirado (sessão)
      {
        const dirExp = fs181.mkdtempSync(path.join(os181.tmpdir(), 'oo181-exp-'));
        const srvExp = spawnSrv(18753, env181({
          OO_STATE_FILE: path.join(dirExp, 'state.json'), OO_TICKET_TTL_SEC: '1' }));
        try {
          await waitHealth(18753);
          const a = await join181(18753, 'v181-exp');
          await register181(a);
          await native181(a);
          const tk = await ticket181(a, { rodId: 'improvisada' });
          await sleep(1300);
          const cl = await claim181(a, tk.ticketId, { outcome: 'caught' });
          check('v18.1 sessão expirada: sem recompensa',
            tk.ok && cl.ok === false && cl.error === 'ticket-expired' &&
            (await sync181(a)).profile.fishBag.length === 0);
          a.client.destroy();
        } finally { await killWait(srvExp); }
      }

      // ---- persistência: restart + restore externo + lock + falhas
      {
        const dirP = fs181.mkdtempSync(path.join(os181.tmpdir(), 'oo181-persist-'));
        const stateP = path.join(dirP, 'state.json');
        // 1) cria conta/perfil nativo e desliga (restart)
        let srvP = spawnSrv(18754, env181({ OO_STATE_FILE: stateP }));
        await waitHealth(18754);
        const aP = await join181(18754, 'v181-persist');
        await register181(aP);
        await native181(aP);
        const secretP = aP.secret; const accountP = aP.accountId;
        aP.client.destroy();
        await killWait(srvP);
        const snapshotBody = fs181.readFileSync(stateP, 'utf8');
        const snapshotGen = JSON.parse(snapshotBody).generation;
        check('v18.1 snapshot local gravado com geração', snapshotGen >= 1);
        // servidor de snapshot externo
        let servedBody = snapshotBody;
        let sawAuth = null;
        const snapSrv = http181.createServer((req, res) => {
          sawAuth = req.headers.authorization || null;
          res.writeHead(200, { 'content-type': 'application/json' });
          res.end(servedBody);
        });
        await new Promise(r => snapSrv.listen(18760, '127.0.0.1', r));
        const restoreEnv = {
          OO_STATE_RESTORE_URL: 'http://127.0.0.1:18760/oo-state',
          OO_STATE_WEBHOOK_SECRET: 'segredo-teste-181' };
        // 2) restore externo válido em estado local novo
        const dirP2 = fs181.mkdtempSync(path.join(os181.tmpdir(), 'oo181-restore-'));
        srvP = spawnSrv(18754, env181(Object.assign(
          { OO_STATE_FILE: path.join(dirP2, 'state.json') }, restoreEnv)));
        await waitHealth(18754);
        let hP = JSON.parse((await httpGet('/', 18754)).body);
        check('v18.1 restore externo válido no boot',
          hP.persistence.restoredFrom === 'externo' &&
          /^ok-geracao-/.test(hP.persistence.externalRestore) && hP.accounts >= 1 &&
          sawAuth === 'Bearer segredo-teste-181');
        const bP = await join181(18754, 'v181-persist', 'sala181',
          { accountId: accountP, secret: secretP });
        const syncP = await sync181(bP);
        check('v18.1 conta/perfil nativo restaurados do externo',
          bP.welcome.account && bP.welcome.account.exists === true &&
          syncP.profile.origin === 'native',
          JSON.stringify(bP.welcome.account));
        bP.client.destroy();
        await killWait(srvP);
        // 3) externo velho não sobrescreve local mais novo
        srvP = spawnSrv(18754, env181(Object.assign(
          { OO_STATE_FILE: path.join(dirP2, 'state.json') }, restoreEnv)));
        await waitHealth(18754);
        hP = JSON.parse((await httpGet('/', 18754)).body);
        check('v18.1 snapshot externo velho não sobrescreve local novo',
          hP.persistence.restoredFrom === 'local' &&
          /^ok-geracao-/.test(hP.persistence.externalRestore) &&
          hP.persistence.generation > snapshotGen);
        await killWait(srvP);
        // 4) local corrompido + externo válido -> externo, corrompido preservado
        fs181.writeFileSync(path.join(dirP2, 'state.json'), '{"quebrado":');
        fs181.readdirSync(dirP2).filter(f => f.includes('.bak'))
          .forEach(f => fs181.writeFileSync(path.join(dirP2, f), '{"quebrado":'));
        srvP = spawnSrv(18754, env181(Object.assign(
          { OO_STATE_FILE: path.join(dirP2, 'state.json') }, restoreEnv)));
        await waitHealth(18754);
        hP = JSON.parse((await httpGet('/', 18754)).body);
        const corruptKept = fs181.readdirSync(dirP2)
          .some(f => f.includes('.corrupt-'));
        check('v18.1 local corrompido + externo válido: usa externo, preserva corrompido',
          hP.persistence.restoredFrom === 'externo' && corruptKept &&
          hP.persistence.econLocked === false);
        await killWait(srvP);
        // 5) externo adulterado + sem local válido -> fail-closed
        const tampered = JSON.parse(snapshotBody);
        tampered.payload.accounts = {};
        servedBody = JSON.stringify(tampered);
        const dirP3 = fs181.mkdtempSync(path.join(os181.tmpdir(), 'oo181-tamper-'));
        srvP = spawnSrv(18754, env181(Object.assign(
          { OO_STATE_FILE: path.join(dirP3, 'state.json') }, restoreEnv)));
        await waitHealth(18754);
        hP = JSON.parse((await httpGet('/', 18754)).body);
        check('v18.1 externo adulterado sem local: rejeitado + fail-closed',
          hP.persistence.externalRestore === 'rejeitado' &&
          hP.persistence.econLocked === true);
        await killWait(srvP);
        // 6) externo indisponível + local válido -> local
        srvP = spawnSrv(18754, env181({
          OO_STATE_FILE: stateP,
          OO_STATE_RESTORE_URL: 'http://127.0.0.1:18999/oo-state',
          OO_STATE_RESTORE_TIMEOUT_MS: '1500' }));
        await waitHealth(18754);
        hP = JSON.parse((await httpGet('/', 18754)).body);
        check('v18.1 externo indisponível: logado, local usado (restart ok)',
          hP.persistence.restoredFrom === 'local' &&
          hP.persistence.externalRestore === 'indisponivel' &&
          hP.accounts >= 1);
        // 7) lock: segunda instância no mesmo estado é recusada
        const srvDup = spawnSrv(18755, env181({ OO_STATE_FILE: stateP }));
        const dupExit = await new Promise(resolve => {
          const to = setTimeout(() => resolve(null), 6000);
          srvDup.once('exit', code => { clearTimeout(to); resolve(code); });
        });
        check('v18.1 lock: segunda instância recusada',
          dupExit === 1 && /lock|instância/i.test(srvDup._stderr || ''));
        if (dupExit === null) await killWait(srvDup);
        await killWait(srvP);
        // após shutdown o lock libera
        srvP = spawnSrv(18754, env181({ OO_STATE_FILE: stateP }));
        await waitHealth(18754);
        check('v18.1 lock liberado após shutdown', true);
        await killWait(srvP);
        // 8) lock stale (pid morto + heartbeat velho) é assumido
        fs181.writeFileSync(stateP + '.lock', JSON.stringify({
          pid: 999999, heartbeat: Date.now() - 3600e3, startedAt: Date.now() - 3600e3 }));
        srvP = spawnSrv(18754, env181({ OO_STATE_FILE: stateP }));
        await waitHealth(18754);
        hP = JSON.parse((await httpGet('/', 18754)).body);
        check('v18.1 lock stale assumido', hP.persistence.lockHeld === true);
        await killWait(srvP);
        snapSrv.close();
        // 9) falha de escrita: servidor segue, erro exposto, sem perda silenciosa
        const dirW = fs181.mkdtempSync(path.join(os181.tmpdir(), 'oo181-write-'));
        const stateW = path.join(dirW, 'state.json');
        srvP = spawnSrv(18754, env181({ OO_STATE_FILE: stateW }));
        await waitHealth(18754);
        const aW = await join181(18754, 'v181-write');
        await register181(aW);
        await native181(aW);
        // troca o diretório do estado por um arquivo: save falha mesmo
        // rodando como root (chmod não bloquearia)
        fs181.renameSync(dirW, dirW + '-movido');
        fs181.writeFileSync(dirW, 'bloqueio');
        await native181(aW, 'slot2');
        await sleep(300);
        hP = JSON.parse((await httpGet('/', 18754)).body);
        check('v18.1 falha de escrita: servidor de pé + lastError exposto',
          hP.ok === true && typeof hP.persistence.lastError === 'string' &&
          hP.persistence.lastError.length > 0,
          JSON.stringify(hP.persistence));
        aW.client.destroy();
        await killWait(srvP);
      }
    }

    // ================= v18.1.1 =================
    console.log('\n— v18.1.1: classes de migração, quarentena, revalidação, estados de ticket, janela/desafio —');
    await withTimeout('v18.1.1', 90000, async () => {
      const dir11 = fs.mkdtempSync(path.join(os.tmpdir(), 'oo1811-'));
      const state11 = path.join(dir11, 'state.json');
      const PORT11 = 18761;
      const env11 = extra => Object.assign({
        OO_STATE_FILE: state11, OO_CATCH_SESSION_RATE_MULT: '6',
        OO_AUTH_REGISTER_PER_HOUR: '1000', OO_AUTH_HELLO_PER_HOUR: '1000',
        OO_TICKET_PER_MINUTE: '5000', OO_ECON_PER_MINUTE: '2000',
        OO_CATCH_MIN_INTERVAL_MS: '0', OO_CATCH_MAX_PER_MINUTE: '500',
        OO_LINEBREAK_MIN_MS: '800',
      }, extra || {});
      let opSeq11 = 0;
      const op11 = () => 'op1811-' + (++opSeq11);
      const prof11 = over => Object.assign({
        coins: 5000, level: 30, xp: 0, ownedRods: ['madeira'],
        equippedRod: 'madeira', baits: { minhoca: 200 }, potions: { luck_1: 3 },
        fishBag: [], stats: { totalCaught: 600 },
        bestiary: { fish_3: { count: 300 }, fish_5: { count: 280 } },
      }, over || {});
      const join11 = async (port, pid, extra) => {
        const c = new WsClient(); await c.connect(port);
        c.send(Object.assign({ t: 'hello', protocol: 19, pid, room: 'sala1811', name: pid,
          sessionId: pid + '-s', protocol: 19, slotId: 'slot1' }, extra || {}));
        const w = await c.waitFor(m => m.t === 'welcome', 6000, 'welcome1811');
        c.send({ t: 'state', seq: 1, x: 0, y: 100, vertigo: 0, rod: 'madeira' });
        await sleep(60);
        return { client: c, pid, welcome: w };
      };
      const register11 = async acct => {
        const o = op11();
        acct.client.send({ t: 'auth-register', opId: o });
        const r = await acct.client.waitFor(
          m => m.t === 'auth-ok' && m.opId === o, 6000, 'reg1811');
        acct.secret = r.secret; acct.accountId = r.accountId;
        return r;
      };
      const import11 = async (acct, profile, slotId) => {
        const o = op11();
        acct.client.send({ t: 'profile-import', opId: o,
          slotId: slotId || 'slot1', profile });
        return acct.client.waitFor(
          m => m.t === 'profile-import-result' && m.opId === o, 6000, 'import1811');
      };
      const native11 = async acct => {
        const o = op11();
        acct.client.send({ t: 'profile-create-native', opId: o, slotId: 'slot1' });
        return acct.client.waitFor(
          m => m.t === 'profile-create-native-result' && m.opId === o,
          6000, 'native1811');
      };
      const sync11 = async acct => {
        const o = op11();
        acct.client.send({ t: 'profile-sync', opId: o });
        return acct.client.waitFor(
          m => m.t === 'profile-sync-result' && m.opId === o, 6000, 'sync1811');
      };
      const econ11 = async (acct, kind, payload) => {
        const o = op11();
        acct.client.send({ t: 'econ', opId: o, kind, payload: payload || {} });
        return acct.client.waitFor(
          m => m.t === 'econ-result' && m.opId === o, 6000, 'econ1811 ' + kind);
      };
      const revalidate11 = async (acct, profile, opId) => {
        const o = opId || op11();
        const fromIdx = acct.client.messages.length;
        acct.client.send({ t: 'profile-revalidate', opId: o, slotId: 'slot1',
          profile });
        const t0 = Date.now();
        for (;;) {
          const m = acct.client.messages.slice(fromIdx).find(x =>
            x.t === 'profile-revalidate-result' && x.opId === o);
          if (m) return m;
          if (Date.now() - t0 > 6000) throw new Error('timeout revalidate1811');
          await sleep(25);
        }
      };
      const ticket11 = async (acct, over) => {
        const o = op11();
        acct.client.send(Object.assign({ t: 'catch-ticket', opId: o,
          rodId: 'madeira', baitId: 'minhoca', bobber: [60, 160],
          x: 0, y: 100, vertigo: 0 }, over || {}));
        try {
          return await acct.client.waitFor(
            m => m.t === 'catch-ticket-result' && m.opId === o, 6000, 'ticket1811');
        } catch (e) {
          console.log('  [debug] ticket1811 timeout', acct.pid,
            'fechado=', acct.client.closed,
            'erros=', JSON.stringify(
              acct.client.messages.filter(m => m.t === 'error').slice(-3)));
          throw e;
        }
      };
      const claim11 = async (acct, ticketId, over) => {
        const o = op11();
        acct.client.send(Object.assign(
          { t: 'catch-claim', opId: o, ticketId }, over || {}));
        return acct.client.waitFor(
          m => m.t === 'catch-result' && m.opId === o, 6000, 'claim1811');
      };
      const cancel11 = async (acct, ticketId) => {
        const o = op11();
        acct.client.send({ t: 'catch-cancel', opId: o, ticketId });
        return acct.client.waitFor(
          m => m.t === 'catch-cancel-result' && m.opId === o, 6000, 'cancel1811');
      };
      const status11 = async (acct, ticketId) => {
        const o = op11();
        acct.client.send({ t: 'catch-status', opId: o, ticketId });
        return acct.client.waitFor(
          m => m.t === 'catch-status-result' && m.opId === o, 6000, 'status1811');
      };
      const stream11 = async (acct, ticket, opts) => {
        const o = opts || {};
        const s = ticket.session;
        const st = ticket._st || (ticket._st = { t0: Date.now(), seq: 0,
          fishPos: s.initialFishPos, fishVel: 0, progress: s.initialProgress,
          barPos: 0.5, stunUntil: -1, cuts: new Set() });
        let { seq, fishPos, fishVel, progress, barPos, stunUntil } = st;
        for (;;) {
          mergeCatchWindows(acct.client, ticket);
          const elapsed = Date.now() - st.t0;
          let target = 0.5;
          for (const e of s.schedule) {
            if (e.atMs > elapsed) break;
            target = e.target;
            if (e.cut && !st.cuts.has(e.atMs)) {
              st.cuts.add(e.atMs); progress = Math.min(1, progress + 0.06);
              stunUntil = elapsed + 350; fishVel = 0;
            }
          }
          const dt = 0.04;
          if (elapsed >= stunUntil) {
            fishVel += (s.springK * (target - fishPos) - s.damping * fishVel) * dt;
            fishVel = Math.max(-s.maxVel, Math.min(s.maxVel, fishVel));
            fishPos = Math.max(0.02, Math.min(0.98, fishPos + fishVel * dt));
          }
          const goal = o.mode === 'escape' && elapsed > 0
            ? (fishPos > 0.5 ? 0.02 : 0.98) : fishPos;
          const step = 3.0 * dt;
          barPos += Math.max(-step, Math.min(step, goal - barPos));
          if (Math.abs(barPos - fishPos) <= s.barWidth / 2) {
            progress = Math.min(1, progress + s.progRate * dt);
          } else progress = Math.max(0, progress - s.decayRate * dt);
          seq++;
          acct.client.send({ t: 'catch-progress', ticketId: ticket.ticketId,
            seq, elapsedMs: elapsed, barPos,
            challengeId: o.noChallenge ? undefined
              : (ticket._challenge && ticket._challenge.id) });
          if (o.stopAfterMs && elapsed >= o.stopAfterMs) break;
          if (o.mode !== 'escape' && progress >= 1 &&
              elapsed >= s.minDurationMs + 180 &&
              elapsed >= (o.minElapsedMs || 0)) break;
          if (o.mode === 'escape' && elapsed > 1000 && progress <= 0.01) break;
          if (elapsed > 45000) break;
          await sleep(40);
        }
        Object.assign(st, { seq, fishPos, fishVel, progress, barPos, stunUntil });
      };
      const catch11 = async (acct, over) => {
        const tk = await ticket11(acct, over);
        if (!tk.ok) return { ticket: tk, claim: null };
        if (tk.lineBreak) {
          await sleep(900);
          return { ticket: tk, claim: await claim11(acct, tk.ticketId) };
        }
        let claim = null;
        for (let i = 0; i < 4; i++) {
          await stream11(acct, tk);
          claim = await claim11(acct, tk.ticketId);
          if (claim.ok || claim.error !== 'catch-incomplete') break;
          if (tk._st) tk._st.progress = 0.5;
        }
        return { ticket: tk, claim };
      };

      let srv11 = spawnSrv(PORT11, env11());
      try {
        const h11 = await waitHealth(PORT11);
        check('v18.1.1 health: versão 18.3.1 + caps novas',
          h11.version === '18.4.0' &&
          h11.caps.includes('migration-classes') &&
          h11.caps.includes('profile-revalidate') &&
          h11.caps.includes('catch-cancel') &&
          h11.caps.includes('catch-status') &&
          h11.caps.includes('catch-schedule-window') &&
          h11.caps.includes('catch-challenge'));

        // ---- migração 1: nativo verificado
        const nat11 = await join11(PORT11, 'v1811-native');
        await register11(nat11);
        const natRes = await native11(nat11);
        check('v18.1.1 migração 1: native-verified elegível',
          natRes.ok && natRes.class === 'native-verified' &&
          natRes.competitiveEligible === true &&
          natRes.profile.migration.class === 'native-verified');

        // ---- migração 2: legítimo coerente nv100 mantém progressão
        const legit11 = await join11(PORT11, 'v1811-legit');
        await register11(legit11);
        const legitImp = await import11(legit11, prof11({
          coins: 25000000, level: 100,
          ownedRods: ['madeira', 'primordial'], equippedRod: 'primordial',
          stats: { totalCaught: 5000 },
          bestiary: { fish_3: { count: 2500 }, fish_5: { count: 2400 } },
          quests: { q1: { prog: 3, done: true } },
        }));
        check('v18.1.1 migração 2: migrated-evidence nv100 intacto',
          legitImp.ok && legitImp.class === 'migrated-evidence' &&
          legitImp.competitiveEligible === true &&
          legitImp.profile.level === 100 &&
          legitImp.profile.coins === 25000000 &&
          legitImp.profile.heldCoins === 0 &&
          legitImp.profile.ownedRods.includes('primordial'));

        // ---- migração 3: sem evidência nv100 (bug v18.1) -> unverified
        const noEv = await join11(PORT11, 'v1811-noev');
        await register11(noEv);
        const noEvImp = await import11(noEv, {
          coins: 99999999, level: 100, xp: 0,
          ownedRods: ['madeira', 'primordial'], equippedRod: 'primordial',
          baits: { minhoca: 50 }, fishBag: [],
        });
        check('v18.1.1 migração 3: sem evidência nv100 -> unverified nv6 + quarentena',
          noEvImp.ok && noEvImp.class === 'migrated-unverified' &&
          noEvImp.competitiveEligible === false &&
          noEvImp.profile.level === 6 &&
          noEvImp.profile.heldCoins > 90000000 &&
          !noEvImp.profile.ownedRods.includes('primordial') &&
          noEvImp.profile.heldUnlocks.rods.includes('primordial') &&
          noEvImp.profile.migration.original.level === 100 &&
          noEvImp.migration.report.some(r => r.field === 'level' &&
            r.action === 'clamped'),
          JSON.stringify({ level: noEvImp.profile.level,
            class: noEvImp.class, held: noEvImp.profile.heldCoins }));
        // heldCoins não é gastável
        const buyHeld = await econ11(noEv, 'buy',
          { cat: 'rod', id: 'primordial', qty: 1 });
        check('v18.1.1 migração 3b: heldCoins/vara em quarentena não gastam/equipam',
          buyHeld.ok === false);

        // ---- migração 4: só stats, nível plausível -> evidence
        const statsOnly = await join11(PORT11, 'v1811-stats');
        await register11(statsOnly);
        const statsImp = await import11(statsOnly, prof11({
          bestiary: {}, stats: { totalCaught: 600 } }));
        check('v18.1.1 migração 4: stats plausível -> migrated-evidence',
          statsImp.ok && statsImp.class === 'migrated-evidence' &&
          statsImp.profile.level === 30);

        // ---- migração 5: incoerência grave -> unverified
        const incoh = await join11(PORT11, 'v1811-incoh');
        await register11(incoh);
        const incohImp = await import11(incoh, prof11({
          level: 80, coins: 9999999,
          stats: { totalCaught: 5000, perfectCatches: 9000 },
          bestiary: { fish_3: { count: 10 } } }));
        check('v18.1.1 migração 5: stats/bestiário incoerentes -> unverified clampado',
          incohImp.ok && incohImp.class === 'migrated-unverified' &&
          incohImp.profile.level < 80 &&
          incohImp.migration.evidence.issues.length > 0);

        // ---- migração 6: XP incoerente sem evidência
        const xpBad = await join11(PORT11, 'v1811-xp');
        await register11(xpBad);
        const xpImp = await import11(xpBad, {
          coins: 1000, level: 1, xp: 99999999,
          ownedRods: ['madeira'], baits: { minhoca: 10 }, fishBag: [] });
        check('v18.1.1 migração 6: XP gigante sem evidência não vira nível alto',
          xpImp.ok && xpImp.class === 'migrated-unverified' &&
          xpImp.profile.level <= 6);

        // ---- migração 7: excesso de itens em quarentena (não some)
        const excess = await join11(PORT11, 'v1811-excess');
        await register11(excess);
        const manyFish11 = [];
        for (let i = 0; i < 150; i++) {
          manyFish11.push({ uid: 'excess-fish-' + i, fishId: 'fish_3',
            weight: 1, value: 10 });
        }
        const manyMaps11 = [];
        for (let i = 0; i < 30; i++) {
          manyMaps11.push({ uid: 'excess-map-' + i, tier: 1 });
        }
        const excessImp = await import11(excess, {
          coins: 1000, level: 100, xp: 0, ownedRods: ['madeira'],
          baits: { minhoca: 500 }, materials: { perola: 500 },
          potions: { luck_1: 500 }, auroraTotems: 20,
          treasureMaps: manyMaps11, fishBag: manyFish11 });
        const ep = excessImp.profile;
        check('v18.1.1 migração 7: excesso unverified em heldItems (caps apertados)',
          excessImp.ok && ep.migration.class === 'migrated-unverified' &&
          ep.fishBag.length === 100 && ep.heldItems.fish.length === 50 &&
          ep.materials.perola === 99 && ep.heldItems.materials.perola === 401 &&
          ep.baits.minhoca === 99 && ep.heldItems.baits.minhoca === 401 &&
          ep.auroraTotems === 5 && ep.heldItems.auroraTotems === 15 &&
          ep.treasureMaps.length === 5 &&
          ep.heldItems.treasureMaps.length === 25,
          JSON.stringify({ fish: ep.fishBag.length,
            heldFish: ep.heldItems.fish.length, mat: ep.materials,
            heldMat: ep.heldItems.materials }));
        const sellHeldFish = await econ11(excess, 'sell-fish',
          { uid: ep.heldItems.fish[0].uid });
        check('v18.1.1 migração 7b: peixe em quarentena não vende',
          sellHeldFish.ok === false);

        // ---- migração 8: fingerprint editado (1 moeda) não burla anti-clone
        const cloneSrc = await join11(PORT11, 'v1811-clone-src');
        await register11(cloneSrc);
        const cloneProfile = prof11({ coins: 12345,
          stats: { totalCaught: 610 },
          fishBag: [1, 2, 3].map(i => ({ uid: 'clone-fish-' + i,
            fishId: 'fish_3', weight: 1, value: 10 })) });
        const cloneImp1 = await import11(cloneSrc, cloneProfile);
        const cloneDst = await join11(PORT11, 'v1811-clone-dst');
        await register11(cloneDst);
        const cloneImp2 = await import11(cloneDst,
          { ...cloneProfile, coins: 12346 });
        check('v18.1.1 migração 8: near-duplicate (1 moeda editada) recusado',
          cloneImp1.ok && cloneImp2.ok === false &&
          cloneImp2.error === 'migration-reused');

        // ---- migração 9: revalidação sobe classe e libera quarentena
        const revalOp = op11();
        const reval = await revalidate11(noEv, prof11({
          coins: 99999999, level: 100,
          ownedRods: ['madeira', 'primordial'], equippedRod: 'primordial',
          stats: { totalCaught: 5000 },
          bestiary: { fish_3: { count: 2500 }, fish_5: { count: 2400 } },
        }), revalOp);
        check('v18.1.1 migração 9: revalidate -> evidence, nível/moedas/vara liberados',
          reval.ok && reval.class === 'migrated-evidence' &&
          reval.competitiveEligible === true &&
          reval.profile.level === 100 &&
          reval.released.levelFrom === 6 && reval.released.levelTo === 100 &&
          reval.released.coins > 0 &&
          reval.profile.coins <= 30000000 &&
          reval.profile.ownedRods.includes('primordial'),
          JSON.stringify(reval.released));
        const coinsAfterReval = reval.profile.coins;
        const revalReplay = await revalidate11(noEv, prof11({ level: 100 }),
          revalOp);
        const revalAgain = await revalidate11(noEv, prof11({
          level: 100, stats: { totalCaught: 5000 },
          bestiary: { fish_3: { count: 2500 }, fish_5: { count: 2400 } } }));
        check('v18.1.1 migração 9b: revalidate idempotente (opId + repetição)',
          revalReplay.replayed === true &&
          revalAgain.ok && revalAgain.profile.coins === coinsAfterReval &&
          revalAgain.released.coins === 0,
          JSON.stringify({ replayed: revalReplay.replayed,
            coinsAfterReval, againCoins: revalAgain.profile &&
              revalAgain.profile.coins, released: revalAgain.released }));

        // ---- migração 10: revalidação parcial proporcional
        const partial = await join11(PORT11, 'v1811-partial');
        await register11(partial);
        await import11(partial, { coins: 5000000, level: 100, xp: 0,
          ownedRods: ['madeira'], baits: { minhoca: 50 }, fishBag: [] });
        const partialReval = await revalidate11(partial, prof11({
          level: 30, stats: { totalCaught: 600 }, bestiary: {} }));
        check('v18.1.1 migração 10: revalidate parcial libera proporcional (nv30)',
          partialReval.ok && partialReval.profile.level === 30 &&
          partialReval.released.levelTo === 30 &&
          partialReval.profile.heldCoins > 0);

        // migração 11 (unit): restore de perfil v18.1 sem classe deriva
        // unverified sem punir nível já autoritativo
        const restoredOld = srv.sanitizeProfile({
          origin: 'migrated', level: 100, coins: 12345,
          ownedRods: ['madeira'], baits: { minhoca: 10 }, fishBag: [],
          migration: { status: 'migrated', fingerprint: 'abc',
            report: [], heldCoins: 0 } }, { restore: true }).profile;
        check('v18.1.1 migração 11: restore antigo deriva classe sem re-clampar',
          restoredOld.level === 100 &&
          restoredOld.migration.class === 'migrated-unverified' &&
          restoredOld.migration.competitiveEligible === false);

        // ---- pesca: conta evidência p/ cenários
        const fisher11 = await join11(PORT11, 'v1811-fisher');
        await register11(fisher11);
        await import11(fisher11, prof11({ stats: { totalCaught: 620 } }));

        // pesca 1: normal + janela + desafio
        const cNormal = await catch11(fisher11);
        const windowsSeen = fisher11.client.messages
          .filter(m => m.t === 'catch-session-window' &&
            m.ticketId === cNormal.ticket.ticketId).length;
        check('v18.1.1 pesca 1: normal created->caught c/ janela+desafio',
          cNormal.ticket.state === 'created' && cNormal.claim.ok &&
          cNormal.claim.outcome === 'caught' &&
          cNormal.claim.state === 'caught' &&
          !!cNormal.ticket.session.challenge &&
          cNormal.ticket.session.scheduleWindow.toMs === 3500,
          JSON.stringify({ windowsSeen, claim: cNormal.claim.outcome,
            state: cNormal.claim.state }));

        // pesca 2: perfect (unit replay)
        const sessPerfect = srv.makeCatchSession('ticket-perfect',
          { fish: { id: 'fish_3', rarity: 'Comum' } }, 'madeira',
          Date.now(), Date.now() + 120000);
        const perfectSamples = [];
        {
          let fishPos = sessPerfect.initialFishPos, fishVel = 0, seqP = 0;
          for (let ms = 0; ms <= 20000; ms += 50) {
            let entry = sessPerfect.schedule[0];
            for (const e of sessPerfect.schedule) {
              if (e.atMs <= ms) entry = e; else break;
            }
            const accP = sessPerfect.springK * (entry.target - fishPos) -
              sessPerfect.damping * fishVel;
            fishVel = Math.max(-sessPerfect.maxVel,
              Math.min(sessPerfect.maxVel, fishVel + accP * 0.05));
            fishPos = Math.max(0, Math.min(1, fishPos + fishVel * 0.05));
            perfectSamples.push({ seq: seqP++, elapsedMs: ms, barPos: fishPos });
          }
        }
        const perfectReplay = srv.replayCatchSession(sessPerfect, perfectSamples);
        check('v18.1.1 pesca 2: perfect decidido pelo replay',
          perfectReplay.outcome === 'caught' && perfectReplay.perfect === true,
          JSON.stringify(perfectReplay));

        // pesca 3: fuga
        const tkEsc = await ticket11(fisher11);
        let escClaim = null;
        if (!tkEsc.lineBreak) {
          for (let i = 0; i < 4; i++) {
            await stream11(fisher11, tkEsc, { mode: 'escape' });
            escClaim = await claim11(fisher11, tkEsc.ticketId,
              { outcome: 'caught', perfect: true });
            if (escClaim.ok || escClaim.error !== 'catch-incomplete') break;
            if (tkEsc._st) tkEsc._st.progress = 0.9;
          }
        } else {
          await sleep(900);
          escClaim = await claim11(fisher11, tkEsc.ticketId);
        }
        check('v18.1.1 pesca 3: fuga (outcome do cliente ignorado)',
          escClaim.ok && ['escaped','line_break'].includes(escClaim.state) &&
          (escClaim.outcome === 'escaped' || escClaim.outcome === 'line-break') &&
          !escClaim.fish);

        // pesca 4: line-break imediato sem stream (correção)
        let lbTicket = null;
        for (let i = 0; i < 1500 && !lbTicket; i++) {
          const tk = await ticket11(nat11, { rodId: 'improvisada',
            baitId: '' });
          if (!tk.ok) break;
          if (tk.lineBreak) lbTicket = tk;
          else { await cancel11(nat11, tk.ticketId); await sleep(35); }
        }
        let lbEarly = null, lbClaim = null;
        if (lbTicket) {
          lbEarly = await claim11(nat11, lbTicket.ticketId,
            { outcome: 'caught' });
          await sleep(900);
          lbClaim = await claim11(nat11, lbTicket.ticketId,
            { outcome: 'caught' });
        }
        check('v18.1.1 pesca 4: line-break pré-determinado sem stream/minDuration',
          !!lbTicket && lbEarly.ok === false &&
          lbEarly.error === 'catch-incomplete' &&
          lbEarly.state === 'incomplete' &&
          lbClaim.ok && lbClaim.outcome === 'line-break' &&
          lbClaim.state === 'line_break' && !lbClaim.fish,
          JSON.stringify({ lb: !!lbTicket, early: lbEarly, claim: lbClaim }));

        // pesca 5: claim cedo -> incomplete c/ resume -> retry captura
        const tkEarly = await ticket11(fisher11);
        const earlyClaim = tkEarly.lineBreak
          ? await claim11(fisher11, tkEarly.ticketId)
          : await claim11(fisher11, tkEarly.ticketId, { outcome: 'caught' });
        let earlyRetry = null;
        if (tkEarly.lineBreak) {
          await sleep(900);
          earlyRetry = await claim11(fisher11, tkEarly.ticketId);
        } else {
          for (let i = 0; i < 4; i++) {
            await stream11(fisher11, tkEarly);
            earlyRetry = await claim11(fisher11, tkEarly.ticketId);
            if (earlyRetry.ok || earlyRetry.error !== 'catch-incomplete') break;
            if (tkEarly._st) tkEarly._st.progress = 0.5;
          }
        }
        check('v18.1.1 pesca 5: early claim incomplete+resume, retry finaliza',
          earlyClaim.ok === false && earlyClaim.error === 'catch-incomplete' &&
          earlyClaim.state === 'incomplete' && !!earlyClaim.resume &&
          earlyRetry.ok && ['caught','line_break'].includes(earlyRetry.state));

        // pesca 6: simultâneo recusado c/ ticket ativo
        const tkSim = await ticket11(fisher11);
        const tkSim2 = await ticket11(fisher11);
        check('v18.1.1 pesca 6: segunda captura simultânea recusada c/ estado',
          tkSim.ok && tkSim2.ok === false && tkSim2.error === 'ticket-active' &&
          tkSim2.activeTicket && tkSim2.activeTicket.ticketId === tkSim.ticketId &&
          !!tkSim2.activeTicket.resume);

        // pesca 7: seq gap aceito (v18.3.1, não trava a pesca);
        // duplicado/fora de ordem continua recusado
        fisher11.client.send({ t: 'catch-progress', ticketId: tkSim.ticketId,
          seq: 5, elapsedMs: 0, barPos: 0.5,
          challengeId: tkSim.session.challenge.id });
        await sleep(120);
        fisher11.client.send({ t: 'catch-progress', ticketId: tkSim.ticketId,
          seq: 5, elapsedMs: 50, barPos: 0.5 });
        const dup11 = await fisher11.client.waitFor(
          m => m.t === 'catch-progress-result' &&
            m.detailKind === 'duplicate-sample' &&
            m.ticketId === tkSim.ticketId, 6000, 'dup1811');
        const stSim = await status11(fisher11, tkSim.ticketId);
        check('v18.3.1 pesca 7: seq-gap aceito, duplicado recusado, status resume nextSeq',
          dup11.ok === false &&
          stSim.ok && stSim.state === 'active' &&
          stSim.resume.nextSeq === 6 && stSim.resume.samples === 1 &&
          !!stSim.session && !!stSim.session.challenge);

        // pesca 8: cancel idempotente + claim depois + ticket novo
        const fishBeforeCancel = (await sync11(fisher11)).profile.fishBag.length;
        const cancel1 = await cancel11(fisher11, tkSim.ticketId);
        const cancel2 = await cancel11(fisher11, tkSim.ticketId);
        const claimCancelled = await claim11(fisher11, tkSim.ticketId);
        const tkAfterCancel = await ticket11(fisher11);
        check('v18.1.1 pesca 8: cancel idempotente sem recompensa, libera conta',
          cancel1.ok && cancel1.state === 'cancelled' &&
          cancel2.ok && cancel2.state === 'cancelled' &&
          cancel2.alreadyCancelled === true &&
          claimCancelled.ok === false && claimCancelled.state === 'cancelled' &&
          tkAfterCancel.ok &&
          (await sync11(fisher11)).profile.fishBag.length === fishBeforeCancel);
        await cancel11(fisher11, tkAfterCancel.ticketId);

        // pesca 9: atraso de rede (rajada dentro da folga) aceito
        const tkDelay = await ticket11(fisher11);
        await sleep(700);
        for (let i = 0; i < 6; i++) {
          fisher11.client.send({ t: 'catch-progress',
            ticketId: tkDelay.ticketId, seq: i, elapsedMs: i * 100,
            barPos: 0.5, challengeId: tkDelay.session.challenge.id });
        }
        await sleep(200);
        const stDelay = await status11(fisher11, tkDelay.ticketId);
        check('v18.1.1 pesca 9: amostras atrasadas em rajada aceitas (folga 8s)',
          stDelay.ok && stDelay.state === 'active' &&
          stDelay.resume.samples === 6 && stDelay.resume.nextSeq === 6);
        await cancel11(fisher11, tkDelay.ticketId);

        // pesca 10: pausa/minimizar (gap) -> incomplete stream-gap -> cancel
        const tkPause = await ticket11(fisher11);
        fisher11.client.send({ t: 'catch-progress', ticketId: tkPause.ticketId,
          seq: 0, elapsedMs: 0, barPos: 0.5,
          challengeId: tkPause.session.challenge.id });
        await sleep(1000);
        fisher11.client.send({ t: 'catch-progress', ticketId: tkPause.ticketId,
          seq: 1, elapsedMs: 1000, barPos: 0.5,
          challengeId: tkPause.session.challenge.id });
        fisher11.client.send({ t: 'catch-progress', ticketId: tkPause.ticketId,
          seq: 2, elapsedMs: 1050, barPos: 0.5,
          challengeId: tkPause.session.challenge.id });
        fisher11.client.send({ t: 'catch-progress', ticketId: tkPause.ticketId,
          seq: 3, elapsedMs: 1100, barPos: 0.5,
          challengeId: tkPause.session.challenge.id });
        await sleep(150);
        const pauseClaim = tkPause.lineBreak
          ? await claim11(fisher11, tkPause.ticketId)
          : await claim11(fisher11, tkPause.ticketId);
        check('v18.4 pesca 10: pausa longa -> rejected terminal (stream-gap, sem loop)',
          tkPause.lineBreak
            ? pauseClaim.ok && pauseClaim.outcome === 'line-break'
            : pauseClaim.ok === false &&
              pauseClaim.error === 'catch-rejected' &&
              pauseClaim.state === 'rejected' &&
              pauseClaim.recoverable === false &&
              pauseClaim.reason === 'stream-gap',
          JSON.stringify(pauseClaim));
        if (!pauseClaim.ok && pauseClaim.state !== 'rejected') await cancel11(fisher11, tkPause.ticketId);

        // pesca 11: reconexão retoma ticket
        const tkRec = await ticket11(fisher11);
        let recClaim = null, recStatus = null;
        if (tkRec.lineBreak) {
          await sleep(900);
          recClaim = await claim11(fisher11, tkRec.ticketId);
          recStatus = { ok: true, state: 'line_break', resume: recClaim.resume };
        } else {
          await stream11(fisher11, tkRec, { stopAfterMs: 300 });
          const seqBeforeDrop = tkRec._st.seq;
          fisher11.client.destroy();
          await sleep(300);
          const fisher11b = await join11(PORT11, fisher11.pid,
            { accountId: fisher11.accountId, secret: fisher11.secret });
          fisher11.client = fisher11b.client;
          recStatus = await status11(fisher11, tkRec.ticketId);
          for (let i = 0; i < 4; i++) {
            await stream11(fisher11, tkRec);
            recClaim = await claim11(fisher11, tkRec.ticketId);
            if (recClaim.ok || recClaim.error !== 'catch-incomplete') break;
            if (tkRec._st) tkRec._st.progress = 0.5;
          }
          recStatus._seqBeforeDrop = seqBeforeDrop;
        }
        check('v18.1.1 pesca 11: desconexão não cancela; status+resume+claim',
          recStatus.ok && recClaim.ok && ['caught','line_break'].includes(recClaim.state),
          JSON.stringify({ status: recStatus.state, claim: recClaim.outcome }));

        // pesca 12: desafio não ecoado -> incomplete challenge-missing
        const tkNoCh = await ticket11(fisher11);
        let noChClaim = null;
        if (tkNoCh.lineBreak) {
          await sleep(900);
          noChClaim = await claim11(fisher11, tkNoCh.ticketId);
        } else {
          await stream11(fisher11, tkNoCh, { noChallenge: true, minElapsedMs: 1300 });
          noChClaim = await claim11(fisher11, tkNoCh.ticketId);
        }
        check('v18.4 pesca 12: sem eco de desafio -> rejected challenge-missing',
          tkNoCh.lineBreak
            ? noChClaim.ok && noChClaim.outcome === 'line-break'
            : noChClaim.ok === false &&
              noChClaim.error === 'catch-rejected' &&
              noChClaim.reason === 'challenge-missing' &&
              noChClaim.state === 'rejected',
          JSON.stringify(noChClaim));
        if (!noChClaim.ok && noChClaim.state !== 'rejected') await cancel11(fisher11, tkNoCh.ticketId);

        // pesca 13: posse (outra conta não vê/cancela/claim)
        const tkOwn = await ticket11(fisher11);
        const ownStatus = await status11(nat11, tkOwn.ticketId);
        const ownCancel = await cancel11(nat11, tkOwn.ticketId);
        const ownClaim = await claim11(nat11, tkOwn.ticketId);
        check('v18.1.1 pesca 13: ticket de outra conta = ticket-invalid/unknown',
          ownStatus.ok === false && ownStatus.error === 'ticket-invalid' &&
          ownStatus.state === 'unknown' && ownCancel.ok === false &&
          ownClaim.ok === false);
        await cancel11(fisher11, tkOwn.ticketId);

        // pesca 14: reuso/cancel após completed
        const cReuse = await catch11(fisher11);
        const reuseClaim = await claim11(fisher11, cReuse.ticket.ticketId);
        const reuseCancel = await cancel11(fisher11, cReuse.ticket.ticketId);
        const reuseStatus = await status11(fisher11, cReuse.ticket.ticketId);
        check('v18.4 pesca 14: terminal é terminal (reuso/cancel/status)',
          cReuse.claim.ok && reuseClaim.ok === false &&
          reuseClaim.state === cReuse.claim.state &&
          reuseCancel.ok === false && reuseCancel.state === cReuse.claim.state &&
          reuseStatus.ok && reuseStatus.state === cReuse.claim.state &&
          reuseStatus.active === false);

        // pesca 15: anti-bot unit (intervalos regulares/rajada = flag)
        const regularSamples = [];
        for (let i = 0; i < 30; i++) {
          regularSamples.push({ seq: i, elapsedMs: i * 100, barPos: 0.5,
            receivedAt: 1000000 + i * 100 });
        }
        const analysis11 = srv.analyzeCatchSamples({
          samples: regularSamples, session: { checkpoints: [] },
          challengeEchoes: {} });
        check('v18.1.1 pesca 15: padrão perfeitamente regular sinalizado (auditoria)',
          analysis11.flags.includes('perfectly-regular-intervals'));

        // ranking: unverified fora do geral, no quadro separado
        const unvFisher = await join11(PORT11, 'v1811-unv-fisher');
        await register11(unvFisher);
        await import11(unvFisher, { coins: 1000, level: 100, xp: 0,
          ownedRods: ['madeira'], equippedRod: 'madeira',
          baits: { minhoca: 50 }, fishBag: [] });
        const cUnv = await catch11(unvFisher);
        const actOp11 = op11();
        fisher11.client.send({ t: 'act', opId: actOp11, kind: 'state',
          payload: {} });
        const act11 = await fisher11.client.waitFor(
          m => m.t === 'act-result' && m.opId === actOp11, 6000, 'act1811');
        const tour11 = act11.act.tournament;
        check('v18.1.1 ranking: unverified só no unverifiedRanking',
          cUnv.claim.ok &&
          !tour11.ranking.some(e => e.name === 'v1811-unv-fisher') &&
          tour11.unverifiedRanking.some(e =>
            e.name === 'v1811-unv-fisher' &&
            e.class === 'migrated-unverified' &&
            e.competitiveEligible === false) &&
          tour11.ranking.every(e => e.competitiveEligible === true),
          JSON.stringify(tour11));

        // persistência: snapshot guarda classe/quarentena; restart restaura
        await sleep(300);
        const snap11 = JSON.parse(fs.readFileSync(state11, 'utf8'));
        const snapText = JSON.stringify(snap11.payload.accounts);
        check('v18.1.1 persistência: snapshot c/ classe+heldItems+original',
          snap11.schema === 2 &&
          snapText.includes('migrated-unverified') &&
          snapText.includes('heldItems') &&
          snapText.includes('migrated-evidence'));
        const noEvSecret = noEv.secret, noEvAccount = noEv.accountId;
        const excessSecret = excess.secret, excessAccount = excess.accountId;
        [nat11, legit11, noEv, statsOnly, incoh, xpBad, excess, cloneSrc,
         cloneDst, partial, fisher11, unvFisher]
          .forEach(a => a.client.destroy());
        await killWait(srv11);
        srv11 = spawnSrv(PORT11, env11());
        await waitHealth(PORT11);
        const back11 = await join11(PORT11, 'v1811-noev',
          { accountId: noEvAccount, secret: noEvSecret });
        const backSync = await sync11(back11);
        const backExcess = await join11(PORT11, 'v1811-excess',
          { accountId: excessAccount, secret: excessSecret });
        const backExcessSync = await sync11(backExcess);
        check('v18.1.1 persistência: restart restaura classe/nível/quarentena',
          backSync.profile.migration.class === 'migrated-evidence' &&
          backSync.profile.level === 100 &&
          backExcessSync.profile.migration.class === 'migrated-unverified' &&
          backExcessSync.profile.heldItems.fish.length === 50 &&
          backExcessSync.profile.heldItems.materials.perola === 401);
        back11.client.destroy(); backExcess.client.destroy();
      } finally { await killWait(srv11); }

      // pesca 16: expiração (TTL curto) -> expired, libera conta
      const dirExp11 = fs.mkdtempSync(path.join(os.tmpdir(), 'oo1811-exp-'));
      const srvExp11 = spawnSrv(18762, env11({
        OO_STATE_FILE: path.join(dirExp11, 'state.json'),
        OO_TICKET_TTL_SEC: '1' }));
      try {
        await waitHealth(18762);
        const exp11 = await join11(18762, 'v1811-exp');
        await register11(exp11);
        await native11(exp11);
        const tkExp11 = await ticket11(exp11, { rodId: 'improvisada' });
        await sleep(1400);
        const stExp11 = await status11(exp11, tkExp11.ticketId);
        const claimExp11 = await claim11(exp11, tkExp11.ticketId);
        const cancelExp11 = await cancel11(exp11, tkExp11.ticketId);
        const tkNew11 = await ticket11(exp11, { rodId: 'improvisada' });
        check('v18.1.1 pesca 16: expirado vira expired e libera novo ticket',
          tkExp11.ok && stExp11.ok && stExp11.state === 'expired' &&
          stExp11.active === false &&
          claimExp11.ok === false && claimExp11.state === 'expired' &&
          cancelExp11.ok === false && cancelExp11.state === 'expired' &&
          tkNew11.ok && tkNew11.state === 'created');
        if (tkNew11.ok) await cancel11(exp11, tkNew11.ticketId);
        exp11.client.destroy();
      } finally { await killWait(srvExp11); }
    });



  } finally {
    await killProc(server, 2500);
  }
  clearTimeout(watchdog);
  await cleanupHarness();
  const secs = ((Date.now() - TEST_STARTED_AT) / 1000).toFixed(1);
  console.log(`\n${passed} passaram, ${failed} falharam, 0 pulados (${secs}s)`);
  process.exit(failed ? 1 : 0);
}
main().catch(async e => {
  console.error('ERRO NO TESTE:', e.message, '| último check:', lastCheck);
  clearTimeout(watchdog);
  await cleanupHarness();
  process.exit(1);
});
