'use strict';
/*
 * Teste automatizado do servidor Ocean Odyssey (sem dependências).
 * Sobe o server.js de verdade num processo filho, com relógios curtos via env,
 * e conversa com ele por um cliente WebSocket mínimo próprio (frames mascarados).
 * Rodar: npm test   (ou: node test/server.test.js)
 */
const net = require('net');
const http = require('http');
const crypto = require('crypto');
const { spawn } = require('child_process');
const path = require('path');
const srv = require('../server.js');   // unit: agenda da Bolsa + filtro (sem escutar)

const PORT = 18000 + Math.floor(Math.random() * 2000);
let passed = 0, failed = 0;
function check(name, cond, extra) {
  if (cond) { passed++; console.log('  ok  ' + name); }
  else { failed++; console.log('FALHA ' + name + (extra ? ' — ' + extra : '')); }
}
const sleep = ms => new Promise(r => setTimeout(r, ms));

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
  send(obj) { this._frame(0x1, Buffer.from(JSON.stringify(obj), 'utf8')); }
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
  const server = spawn(process.execPath, [path.join(__dirname, '..', 'server.js')], {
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
    A.send({ t: 'event', kind: 'catch', eid: 'catch-1', fish: 'Peixe-Rei', rarity: 'Lendario', n2: 2, kg: 10.5 });
    const catchB = await B.waitFor(m => m.t === 'event' && m.kind === 'catch' && m.eid === 'catch-1', 5000, 'catch em B');
    check('catch retransmitido com from/name e extras preservados (fish/rarity/kg/n2/eid)',
      catchB.from === 'jogador-a' && catchB.name === 'Alice' && catchB.fish === 'Peixe-Rei' &&
      catchB.rarity === 'Lendario' && catchB.kg === 10.5 && catchB.n2 === 2 && catchB.copies === 2);
    const goalA = await A.waitFor(m => m.t === 'event' && m.kind === 'goal-state' && m.goal.catches === 2, 5000, 'goal-state em A');
    check('goal-state: catches=2, parts=[{pid,n,c}]',
      goalA.goal.parts.length === 1 && goalA.goal.parts[0].pid === 'jogador-a' &&
      goalA.goal.parts[0].n === 'Alice' && goalA.goal.parts[0].c === 2, JSON.stringify(goalA.goal));
    A.send({ t: 'event', kind: 'catch', eid: 'catch-1', fish: 'Peixe-Rei', rarity: 'Lendario', copies: 2 }); // duplicado
    await sleep(300);
    check('catch duplicado (mesmo eid) não retransmite nem conta de novo',
      B.count(m => m.t === 'event' && m.kind === 'catch') === 1);
    B.send({ t: 'event', kind: 'goal-sync-req', eid: 'gs-1' });
    const goalSync = await B.waitFor(m => m.t === 'event' && m.kind === 'goal-state' && m.from === 'server' && m.goal.catches === 2, 5000, 'goal-sync');
    check('goal-sync-req responde snapshot da meta', goalSync.goal.parts[0].c === 2);

    // --- trade direcionado
    A.send({ t: 'event', kind: 'trade-req', eid: 'trade-1', to: 'sessao-b', tid: 't1' });
    const tradeB = await B.waitFor(m => m.t === 'event' && m.kind === 'trade-req', 5000, 'trade em B');
    check('trade-req entregue pelo sessionId, to/tid preservados',
      tradeB.from === 'jogador-a' && tradeB.to === 'sessao-b' && tradeB.tid === 't1');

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
      A.count(m => m.t === 'error' && m.code === 'invalid-event') >= 2);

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
    big.sendRaw(JSON.stringify({ t: 'chat', mid: 'grande', text: 'x'.repeat(70000) }));
    check('mensagem >64KB encerra com 1009', (await big.waitClosed()) === 1009);
    check('chat >64KB não foi entregue', B.count(m => m.t === 'chat' && m.mid === 'grande') === 0);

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
    check('health final: 1 sala, 1 jogador online, 0 reconectando, versão 17.1.0',
      health2.rooms === 1 && health2.players === 1 && health2.online === 1 &&
      health2.reconnecting === 0 && health2.version === '17.1.0', JSON.stringify(health2));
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
    await frameCase('fragmentado total >64KB encerrado 1009', c => {
      c._frame(0x1, Buffer.from('x'.repeat(40000)), false);
      c._frame(0x0, Buffer.from('y'.repeat(40000)), true);
    }, 1009);
    const closeC = new WsClient(); await closeC.connect();
    closeC.closeFrame(1000);
    check('close do cliente respondido com close 1000', (await closeC.waitClosed()) === 1000);
    closeC.destroy();

    // --- segundo servidor de DIA: totem recusado (not-night)
    const PORT2 = PORT + 5000;
    const server2 = spawn(process.execPath, [path.join(__dirname, '..', 'server.js')], {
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
    const server3 = spawn(process.execPath, [path.join(__dirname, '..', 'server.js')], {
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
        crowd[i - 1].send({ t: 'event', kind: 'catch', eid: 'meta-' + i, fish: 'Peixe', rarity: 'Comum', copies: 1, kg: 1 });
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
      const rod = srv.sanitizeTradeItems([{ kind: 'rod', id: 'vara_x' }]);
      check('troca unit: vara rejeitada no saneamento (trade-item-forbidden)',
        rod.error === 'trade-item-forbidden');
    }

    // ================= v16 servidor 4: Bolsa INATIVA forçada (env) =================
    // OO_GHOSTBAG_ACTIVE_SEC=0 => janela nunca abre (só p/ teste; produção
    // usa 1800/600, idêntico ao cliente).
    const PORT4 = PORT + 7000;
    const server4 = spawn(process.execPath, [path.join(__dirname, '..', 'server.js')], {
      env: { ...process.env, PORT: String(PORT4), OO_GRACE_SEC: '1',
             OO_GHOSTBAG_ACTIVE_SEC: '0' },
      stdio: ['ignore', 'ignore', 'pipe'],
    });
    try {
      for (let i = 0; i < 50; i++) { try { await httpGet('/', PORT4); break; } catch (e) { await sleep(100); } }
      const hello4 = (pid, name, extra) => ({ t: 'hello', pid, sessionId: 'sessao-' + pid.slice(-2),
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
      const serpErr = await A4.waitFor(m => m.t === 'error' && m.code === 'serpente-invalid',
        5000, 'serpente-invalid');
      check('Serpente fora da Bolsa recusada (serpente-invalid)', !!serpErr);
      A4.send({ t: 'event', kind: 'catch', eid: 'normal-1', fish: 'Serpente dos Raios',
                rarity: 'Lendario', copies: 1, kg: 700 });
      await B4.waitFor(m => m.t === 'event' && m.kind === 'catch' && m.eid === 'normal-1',
        5000, 'catch normal');
      const goal4 = await B4.waitFor(m => m.t === 'event' && m.kind === 'goal-state' &&
        m.goal.catches === 1, 5000, 'goal v16');
      check('Serpente recusada não contou nem retransmitiu (meta=1, só o normal)',
        !!goal4 && B4.count(m => m.t === 'event' && m.kind === 'catch') === 1);

      // --- troca feliz completa (escrow)
      const ev4 = (c, kind, eid, extra) => c.send({ t: 'event', kind, eid, ...(extra || {}) });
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
        { kind: 'fish', id: 'peixe_rei', uid: 'fish-uid-1', qty: 1, label: 'texto livre',
          data: { fishId: 'peixe_rei', name: 'Peixe-Rei', rarity: 'Lendario',
                  mutation: 'Dourada', weight: 12.34, value: 5000 } },
        { kind: 'material', id: 'escama_cristalina', qty: 5, label: 'Escama Cristalina' } ] });
      const ts1 = await B4.waitFor(m => m.t === 'event' && m.kind === 'trade-state' &&
        m.tid === 'troca-1' && m.version === 1, 5000, 'trade-state v1');
      check('oferta guardada no servidor, label do peixe regenerado dos dados',
        ts1.offers['jogador-a4'].length === 2 &&
        ts1.offers['jogador-a4'][0].label === 'Dourada Peixe-Rei 12.3kg' &&
        ts1.offers['jogador-a4'][1].qty === 5);
      ev4(B4, 'trade-offer', 'tr1-off-b', { to: 'sessao-a4', tid: 'troca-1', items: [
        { kind: 'potion', id: 'pocao_sorte', qty: 2, label: 'Poção de Sorte' } ] });
      await A4.waitFor(m => m.t === 'event' && m.kind === 'trade-state' &&
        m.tid === 'troca-1' && m.version === 2, 5000, 'trade-state v2');
      ev4(A4, 'trade-confirm', 'tr1-conf-a', { to: 'sessao-b4', tid: 'troca-1', version: 2 });
      const tsConf = await B4.waitFor(m => m.t === 'event' && m.kind === 'trade-state' &&
        m.tid === 'troca-1' && m.version === 2 && m.confirmed['jogador-a4'] === true,
        5000, 'confirm A');
      check('confirm de um lado aparece no trade-state', !!tsConf);
      // mudar a oferta invalida as confirmações
      ev4(B4, 'trade-offer', 'tr1-off-b2', { to: 'sessao-a4', tid: 'troca-1', items: [
        { kind: 'potion', id: 'pocao_sorte', qty: 3, label: 'Poção de Sorte' } ] });
      const ts3 = await A4.waitFor(m => m.t === 'event' && m.kind === 'trade-state' &&
        m.tid === 'troca-1' && m.version === 3, 5000, 'trade-state v3');
      check('mudar oferta zera confirmações dos dois (v3)',
        ts3.confirmed['jogador-a4'] === false && ts3.confirmed['jogador-b4'] === false);
      ev4(A4, 'trade-confirm', 'tr1-conf-stale', { to: 'sessao-b4', tid: 'troca-1', version: 2 });
      const verErr = await A4.waitFor(m => m.t === 'error' &&
        m.code === 'trade-version-mismatch', 5000, 'version mismatch');
      check('confirm de versão velha recusado', !!verErr);
      ev4(A4, 'trade-confirm', 'tr1-conf-a3', { to: 'sessao-b4', tid: 'troca-1', version: 3 });
      ev4(B4, 'trade-confirm', 'tr1-conf-b3', { to: 'sessao-a4', tid: 'troca-1', version: 3 });
      const commitA = await A4.waitFor(m => m.t === 'event' && m.kind === 'trade-commit' &&
        m.tid === 'troca-1', 5000, 'commit A');
      const commitB = await B4.waitFor(m => m.t === 'event' && m.kind === 'trade-commit' &&
        m.tid === 'troca-1', 5000, 'commit B');
      check('commit atômico: mesmo commitId, give/get invertidos',
        commitA.commitId === commitB.commitId && !!commitA.commitId &&
        commitA.give.length === 2 && commitA.get.length === 1 && commitA.get[0].qty === 3 &&
        commitB.give.length === 1 && commitB.get.length === 2 &&
        commitB.get[0].uid === 'fish-uid-1');
      ev4(A4, 'trade-confirm', 'tr1-conf-dup', { to: 'sessao-b4', tid: 'troca-1', version: 3 });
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
    const server5 = spawn(process.execPath, [path.join(__dirname, '..', 'server.js')], {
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
      await sleep(400);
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
    const server6 = spawn(process.execPath, [path.join(__dirname, '..', 'server.js')], {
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
    const server7 = spawn(process.execPath, [path.join(__dirname, '..', 'server.js')], {
      env: { ...process.env, PORT: String(PORT7), OO_START_TOD: '21' },
      stdio: ['ignore', 'ignore', 'pipe'],
    });
    try {
      for (let i = 0; i < 50; i++) { try { await httpGet('/', PORT7); break; } catch (e) { await sleep(100); } }
      const health7 = JSON.parse((await httpGet('/', PORT7)).body);
      check('servidor v17.1.0 no health', health7.version === '17.1.0');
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
  } finally {
    server.kill('SIGTERM');
  }
  console.log(`\n${passed} passaram, ${failed} falharam`);
  process.exit(failed ? 1 : 0);
}
main().catch(e => { console.error('ERRO NO TESTE:', e.message); process.exit(1); });
