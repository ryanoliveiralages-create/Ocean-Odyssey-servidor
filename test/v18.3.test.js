'use strict';
/*
 * Teste v18.3.0 — identidade automática do aparelho (sem códigos),
 * profile-auto-sync sem fricção e auditoria de Vertigo online.
 * Standalone: node test/v18.3.test.js   (ou npm run test:v18.3)
 * Sobe o server.js real em processos filhos e conversa por WebSocket.
 */
const net = require('net');
const fs = require('fs');
const os = require('os');
const http = require('http');
const crypto = require('crypto');
const { spawn } = require('child_process');
const path = require('path');

let passed = 0, failed = 0;
const START = Date.now();
function check(name, cond, extra) {
  if (cond) { passed++; console.log('  ok  ' + name); }
  else { failed++; console.log('FALHA ' + name + (extra ? ' — ' + extra : '')); }
}
const sleep = ms => new Promise(r => setTimeout(r, ms));
const sha256 = s => crypto.createHash('sha256').update(String(s)).digest('hex');
const TOKENS = new Map(); // pid -> sessionToken mais recente
let opSeq = 0;
const op = () => 'op183-' + (++opSeq) + '-' + Math.random().toString(36).slice(2, 8);

// ------------------------------------------------ cliente WS mínimo
class WsClient {
  constructor() {
    this.buf = Buffer.alloc(0); this.messages = []; this.waiters = [];
    this.closed = false; this.closeCode = null; this._closeWaiters = [];
  }
  connect(port) {
    return new Promise((resolve, reject) => {
      const key = crypto.randomBytes(16).toString('base64');
      this.sock = net.connect(port, '127.0.0.1', () => {
        this.sock.write('GET / HTTP/1.1\r\nHost: 127.0.0.1:' + port +
          '\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: ' +
          key + '\r\nSec-WebSocket-Version: 13\r\n\r\n');
      });
      let hs = false;
      this.sock.on('data', d => {
        if (!hs) {
          const idx = d.indexOf('\r\n\r\n');
          if (!d.slice(0, idx).toString().includes('101')) {
            return reject(new Error('handshake falhou'));
          }
          hs = true; resolve(); d = d.slice(idx + 4);
          if (!d.length) return;
        }
        this.buf = Buffer.concat([this.buf, d]); this._parse();
      });
      this.sock.on('close', () => {
        this.closed = true;
        this._closeWaiters.splice(0).forEach(f => f(this.closeCode));
      });
      this.sock.on('error', e => { if (!hs) reject(e); });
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
  _frame(opcode, payload) {
    const mask = crypto.randomBytes(4);
    const len = payload.length;
    let head;
    if (len < 126) { head = Buffer.alloc(2); head[1] = 0x80 | len; }
    else if (len < 65536) { head = Buffer.alloc(4); head[1] = 0x80 | 126; head.writeUInt16BE(len, 2); }
    else { head = Buffer.alloc(10); head[1] = 0x80 | 127; head.writeBigUInt64BE(BigInt(len), 2); }
    head[0] = 0x80 | opcode;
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
  waitFor(pred, timeoutMs, label) {
    const found = this.messages.find(pred);
    if (found) return Promise.resolve(found);
    return new Promise((resolve, reject) => {
      const to = setTimeout(() => reject(new Error('timeout: ' + label)), timeoutMs || 6000);
      this.waiters.push(msg => {
        if (pred(msg)) { clearTimeout(to); resolve(msg); return true; }
        return false;
      });
    });
  }
  waitClosed(timeoutMs) {
    if (this.closed && this.closeCode !== null) return Promise.resolve(this.closeCode);
    return new Promise((resolve, reject) => {
      const to = setTimeout(() => reject(new Error('timeout close')), timeoutMs || 4000);
      this._closeWaiters.push(code => { clearTimeout(to); resolve(code); });
    });
  }
  count(pred) { return this.messages.filter(pred).length; }
  destroy() { try { this.sock.destroy(); } catch (e) {} }
}

function httpGet(port) {
  return new Promise((resolve, reject) => {
    http.get({ host: '127.0.0.1', port, path: '/' }, res => {
      let body = '';
      res.on('data', d => body += d);
      res.on('end', () => resolve(JSON.parse(body)));
    }).on('error', reject);
  });
}
async function waitHealth(port) {
  for (let i = 0; i < 60; i++) {
    try { return await httpGet(port); } catch (e) { await sleep(100); }
  }
  throw new Error('health não respondeu na porta ' + port);
}
const CHILDREN = new Set();
function spawnSrv(port, envExtra) {
  const proc = spawn(process.execPath, [path.join(__dirname, '..', 'server.js')], {
    env: { ...process.env, PORT: String(port), OO_GRACE_SEC: '1',
      OO_CATCH_MIN_INTERVAL_MS: '0', OO_TICKET_PER_MINUTE: '100000',
      OO_ECON_PER_MINUTE: '100000', OO_AUTH_REGISTER_PER_HOUR: '1000',
      OO_AUTH_RECOVER_PER_HOUR: '1000', OO_AUTH_HELLO_PER_HOUR: '1000',
      OO_AUTO_IDENTITY_PER_HOUR: '1000', OO_PROFILE_AUTO_SYNC_PER_HOUR: '1000',
      ...(envExtra || {}) },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  proc.stderr.on('data', d => process.stderr.write('[server183] ' + d));
  CHILDREN.add(proc);
  proc.once('exit', () => CHILDREN.delete(proc));
  return proc;
}
async function killWait(proc) {
  if (!proc || proc.exitCode !== null) return;
  await new Promise(resolve => {
    proc.once('exit', resolve);
    try { proc.kill('SIGTERM'); } catch (e) { resolve(); }
    setTimeout(() => { try { proc.kill('SIGKILL'); } catch (e) {} }, 2500).unref();
  });
}

const hello = (pid, name, extra) => ({ t: 'hello', protocol: 19, slotId: 'slot1',
  pid, sessionId: 'sessao-' + pid, name, room: 'sala183', level: 85,
  rod: 'madeira', boat: null, ...(extra || {}) });
function sendState(client, seqRef, x, y, vertigo, extra) {
  seqRef.n++;
  client.send({ t: 'state', seq: seqRef.n, x, y, vx: 0, vy: 0, dir: 'down',
    state: 'pe', vertigo: vertigo ? 1 : 0, inBoat: 0, angle: 0, boatSpeed: 0,
    rod: 'madeira', lastRod: 'madeira', rodState: 'idle', bobber: null,
    moving: 0, diving: 0, teleport: 1, suit: '', mask: 1, tank: 1,
    level: 85, ...(extra || {}) });
}
async function econ(client, kind, payload) {
  const opId = op();
  client.send({ t: 'econ', opId, kind, payload });
  return client.waitFor(m => m.t === 'econ-result' && m.opId === opId, 6000, 'econ ' + kind);
}
async function autoSync(client, profile, slotId) {
  const opId = op();
  client.send({ t: 'profile-auto-sync', opId, slotId: slotId || 'slot1',
    profile, fingerprint: 'fp-cliente-ignorado' });
  return client.waitFor(m => m.t === 'profile-auto-sync-result' && m.opId === opId,
    6000, 'profile-auto-sync');
}
async function ticket(client, extra) {
  const opId = op();
  client.send({ t: 'catch-ticket', opId, rodId: 'madeira', baitId: 'minhoca',
    enchantId: '', ...(extra || {}) });
  return client.waitFor(m => m.t === 'catch-ticket-result' && m.opId === opId,
    6000, 'catch-ticket');
}
async function cancelTicket(client, ticketId) {
  const opId = op();
  client.send({ t: 'catch-cancel', opId, ticketId });
  return client.waitFor(m => m.t === 'catch-cancel-result' && m.opId === opId,
    6000, 'catch-cancel');
}
function richProfile() {
  const bestiary = {};
  for (let i = 157; i <= 172; i++) bestiary['fish_' + i] = { count: 100 };
  for (let i = 1; i <= 4; i++) bestiary['fish_' + i] = { count: 100 };
  return {
    coins: 5000000, xp: 0, level: 85,
    fishBag: [{ uid: 'sell-183', fishId: 'fish_9', name: 'Garoupa do Cais',
      rarity: 'Raro', mutation: 'none', weight: 10, value: 210, region: 'porto' }],
    aquarium: [], materials: { escama_cristalina: 5, perola: 5 },
    baits: { minhoca: 500 }, potions: {}, auroraTotems: 0, treasureMaps: [],
    ownedRods: ['improvisada', 'madeira'], equippedRod: 'madeira',
    rodEnchants: {}, rodDurability: {}, ownedBoats: ['jangada'],
    equippedBoat: 'jangada', diveGear: { mask: 1, tank: 1, fins: 1 },
    vertigoLanterns: [], equippedLantern: '', equippedSuit: '',
    coldSuitOwned: false, craftedUpgrades: {},
    companions: { owned: [], active: '' }, bestiary,
    unlockedRegions: ['porto'], quests: {}, defeatedBosses: {},
    rebirth: { discoveries: [], mysteriesDone: [], creaturesSeen: [], knowledge: 0 },
    stats: { totalCaught: 3000 }, achievements: [], titles: ['novato'],
    equippedBait: 'minhoca',
  };
}

async function main() {
  const basePort = 19000 + Math.floor(Math.random() * 1500);
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'oo-v183-'));
  const stateFile = path.join(dir, 'oo-state.json');
  // conta legada pré-existente (seed schema2) p/ compatibilidade
  const legacySecret = 'segredo-legado-183-0123456789abcdefXYZ';
  const legacyRecovery = 'ABCD-EFGH-JKMN-PQRS';
  const legacyProfile = { ...richProfile(), coins: 123456, level: 70 };
  const payload = {
    rooms: [], sessionTokens: {}, bans: [], mutes: [],
    accounts: [{ id: 'acc_legacy183test', secretHash: sha256(legacySecret),
      recoveryHash: sha256(legacyRecovery.replace(/[^A-Z0-9]/g, '')),
      createdAt: Date.now(), boundPid: 'legado-pid',
      slots: { slot1: legacyProfile }, pendingClaims: [], guildId: null,
      lastSeq: 0, name: 'Legado' }],
    fingerprints: [], opRegistry: [], ledger: [], ledgerSeq: 0,
    ledgerHead: '0'.repeat(64), audit: [], guilds: [],
    actGlobal: { tournament: null, seasonRanks: {}, missions: null, meter: null },
  };
  fs.writeFileSync(stateFile, JSON.stringify({ schema: 2, version: '18.2.1',
    generation: 1, savedAt: Date.now(),
    checksum: sha256(JSON.stringify(payload)), payload }));

  const PORT = basePort;
  let srv = spawnSrv(PORT, { OO_STATE_FILE: stateFile, OO_STATE_SAVE_SEC: '1',
    OO_START_TOD: '21', OO_GHOSTBAG_CYCLE_SEC: '1800', OO_GHOSTBAG_ACTIVE_SEC: '0' });
  try {
    const health = await waitHealth(PORT);
    check('health 18.3.1 + caps auto-identity/profile-auto-sync',
      health.version === '18.4.4' && health.caps.includes('auto-identity') &&
      health.caps.includes('profile-auto-sync') && health.econLocked === false);

    // ---------- legado: hello válido dispensa stok, perfil preservado
    const leg = new WsClient(); await leg.connect(PORT);
    leg.send(hello('legado-pid', 'Legado',
      { accountId: 'acc_legacy183test', secret: legacySecret, stok: null }));
    const legWel = await leg.waitFor(m => m.t === 'welcome', 6000, 'welcome legado');
    check('legado: hello accountId+secret usa conta/perfil existentes (sem wipe)',
      legWel.account.exists === true && legWel.account.auto === false &&
      legWel.account.accountId === 'acc_legacy183test' &&
      legWel.account.profile && legWel.account.profile.coins === 123456);
    // recover legado continua emitindo códigos novos
    const rec = new WsClient(); await rec.connect(PORT);
    const recOp = op();
    rec.send({ t: 'auth-recover', opId: recOp, accountId: 'acc_legacy183test',
      recoveryCode: legacyRecovery });
    const recovered = await rec.waitFor(m => m.t === 'auth-ok' && m.opId === recOp,
      6000, 'auth-recover legado');
    check('legado: auth-recover emite secret+recovery novos',
      !!recovered.secret && recovered.secret !== legacySecret &&
      !!recovered.recoveryCode && recovered.recoveryCode !== legacyRecovery);
    rec.destroy();
    const leg2 = new WsClient(); await leg2.connect(PORT);
    leg2.send(hello('legado-pid', 'Legado',
      { accountId: 'acc_legacy183test', secret: recovered.secret, stok: null }));
    const leg2Wel = await leg2.waitFor(m => m.t === 'welcome', 6000, 'login segredo novo');
    check('legado: segredo recuperado loga na mesma conta',
      leg2Wel.account.accountId === 'acc_legacy183test' &&
      leg2Wel.account.profile.coins === 123456);
    leg.destroy(); leg2.destroy();
    // segredo velho (pré-recover) em pid novo: cai p/ auto, não fecha
    const oldSec = new WsClient(); await oldSec.connect(PORT);
    oldSec.send(hello('pid-segredo-velho', 'Velho',
      { accountId: 'acc_legacy183test', secret: legacySecret, stok: null }));
    const oldSecWel = await oldSec.waitFor(m => m.t === 'welcome', 6000, 'segredo velho auto');
    check('secret inválido/velho: fallthrough auto (welcome, sem 4003, conta própria)',
      oldSecWel.account.auto === true &&
      oldSecWel.account.accountId !== 'acc_legacy183test' && !oldSec.closed);
    oldSec.destroy();
    // pid legado vinculado sem stok e sem segredo: impersonação recusada
    const impLeg = new WsClient(); await impLeg.connect(PORT);
    impLeg.send(hello('legado-pid', 'Impostor', { stok: null }));
    const impLegErr = await impLeg.waitFor(
      m => m.t === 'error' && m.code === 'session-token-invalid', 6000, 'imp legado');
    check('pid vinculado sem stok: session-token-invalid + close 4003',
      !!impLegErr && (await impLeg.waitClosed()) === 4003);
    impLeg.destroy();

    // ---------- identidade automática + auto-sync + pesca/econ
    const A = new WsClient(); await A.connect(PORT);
    A.send(hello('auto-alice', 'Alice'));
    const welA = await A.waitFor(m => m.t === 'welcome', 6000, 'welcome auto A');
    check('auto: hello sem conta cria conta automática (exists/auto/sem perfil/token)',
      welA.account.exists === true && welA.account.auto === true &&
      welA.account.identity === 'auto' && welA.account.profile === null &&
      typeof welA.sessionToken === 'string' && welA.sessionToken.length >= 40);
    check('auto: nenhum secret/recovery no welcome',
      !('secret' in welA.account) && !('recoveryCode' in welA.account) &&
      !JSON.stringify(welA).includes('recoveryCode'));
    const regOp = op();
    A.send({ t: 'auth-register', opId: regOp });
    const reg = await A.waitFor(m => m.t === 'auth-ok' && m.opId === regOp, 6000, 'register auto');
    check('auto: auth-register ok SEM secret/recovery (cliente antigo não quebra)',
      reg.ok === true && reg.auto === true && !('secret' in reg) &&
      !('recoveryCode' in reg) && reg.account.accountId === welA.account.accountId);
    const revOp = op();
    A.send({ t: 'auth-revoke', opId: revOp });
    const rev = await A.waitFor(m => m.t === 'auth-ok' && m.opId === revOp, 6000, 'revoke auto');
    check('auto: auth-revoke no-op ok sem emitir segredo',
      rev.ok === true && rev.rotated === false && !('secret' in rev));

    const seqA = { n: 0 };
    sendState(A, seqA, 0, 100, 0);
    const raw = richProfile();
    const syncA = await autoSync(A, raw);
    check('auto-sync: importa saneado (ok/rev1/classe/perfil)',
      syncA.ok === true && syncA.rev === 1 && !!syncA.class &&
      syncA.profile.level === 85 && syncA.profile.coins === 5000000,
      JSON.stringify({ ok: syncA.ok, err: syncA.error, cls: syncA.class,
        lvl: syncA.profile && syncA.profile.level }));
    const syncReplay = await autoSync(A, { ...raw, coins: 1 });
    check('auto-sync: slot ocupado devolve perfil do servidor (already, sem sobrescrever)',
      syncReplay.ok === true && syncReplay.already === true &&
      syncReplay.profile.coins === 5000000);
    // idempotência por opId
    const idemOp = op();
    A.send({ t: 'profile-auto-sync', opId: idemOp, slotId: 'slot1', profile: raw });
    const idem1 = await A.waitFor(m => m.t === 'profile-auto-sync-result' &&
      m.opId === idemOp, 6000, 'auto-sync idem 1');
    A.send({ t: 'profile-auto-sync', opId: idemOp, slotId: 'slot1', profile: raw });
    await sleep(300);
    const idemMsgs = A.messages.filter(m => m.t === 'profile-auto-sync-result' &&
      m.opId === idemOp);
    check('auto-sync: opId idempotente (replay, mesmo rev)',
      idem1.ok === true && idemMsgs.length === 2 &&
      idemMsgs[1].replayed === true && idemMsgs[1].rev === idem1.rev);

    // ticket de pesca na superfície com perfil auto-sincronizado
    const tkSurface = await ticket(A, { bobber: [0, 220], vertigo: false });
    check('auto-sync + pesca: catch-ticket superfície ok (região porto)',
      tkSurface.ok === true && tkSurface.region === 'porto' && !!tkSurface.ticketId,
      JSON.stringify(tkSurface.error || tkSurface.region));
    if (tkSurface.ok) await cancelTicket(A, tkSurface.ticketId);

    // econ sell/buy com perfil auto
    const coinsBefore = syncA.profile.coins;
    const sell = await econ(A, 'sell-fish', { uid: 'sell-183' });
    check('econ auto: sell-fish credita valor do peixe',
      sell.ok === true && sell.profile.coins > coinsBefore,
      JSON.stringify(sell.error || sell.profile.coins));
    const baitsBefore = sell.profile.baits.minhoca;
    const buyBait = await econ(A, 'buy', { cat: 'bait', id: 'minhoca', qty: 1 });
    check('econ auto: buy isca debita e entrega',
      buyBait.ok === true && buyBait.profile.baits.minhoca === baitsBefore + 1 &&
      buyBait.profile.coins < sell.profile.coins);

    // ---------- fingerprint reuse: auto-sync não bloqueia, import estrito bloqueia
    const B = new WsClient(); await B.connect(PORT);
    B.send(hello('auto-beto', 'Beto'));
    const welB = await B.waitFor(m => m.t === 'welcome', 6000, 'welcome auto B');
    const seqB = { n: 0 };
    sendState(B, seqB, 60, 100, 0);
    const syncB = await autoSync(B, richProfile()); // MESMO save da Alice
    check('fingerprint reuse: auto-sync de outra conta NÃO bloqueia',
      syncB.ok === true && !syncB.already && syncB.profile.level === 85,
      JSON.stringify(syncB.error || syncB.class));
    const C = new WsClient(); await C.connect(PORT);
    C.send(hello('auto-caio', 'Caio'));
    await C.waitFor(m => m.t === 'welcome', 6000, 'welcome auto C');
    const impOp = op();
    C.send({ t: 'profile-import', opId: impOp, slotId: 'slot1', profile: richProfile() });
    const impStrict = await C.waitFor(m => m.t === 'profile-import-result' &&
      m.opId === impOp, 6000, 'import estrito clone');
    check('fingerprint reuse: profile-import legado continua estrito (migration-reused)',
      impStrict.ok === false && impStrict.error === 'migration-reused');
    const syncC = await autoSync(C, richProfile());
    check('fingerprint reuse: auto-sync do Caio importa mesmo assim',
      syncC.ok === true && syncC.profile.level === 85);
    // quarentena/classe no auto-sync sem evidência
    const E = new WsClient(); await E.connect(PORT);
    E.send(hello('auto-eva', 'Eva'));
    await E.waitFor(m => m.t === 'welcome', 6000, 'welcome auto E');
    const syncE = await autoSync(E, { level: 100, coins: 999999999, xp: 0,
      stats: {}, bestiary: {}, fishBag: [], ownedRods: ['improvisada'],
      equippedRod: 'improvisada', baits: { minhoca: 5 } });
    check('auto-sync sem evidência: unverified + nível/moedas clampados + quarentena',
      syncE.ok === true && syncE.class === 'migrated-unverified' &&
      syncE.profile.level <= 10 && syncE.profile.heldCoins > 0 &&
      syncE.profile.coins < 999999999,
      JSON.stringify({ cls: syncE.class, lvl: syncE.profile && syncE.profile.level,
        held: syncE.profile && syncE.profile.heldCoins }));
    E.destroy();

    // ---------- troca autoritativa entre perfis auto
    const ev = (c, kind, eid, extra) => c.send({ t: 'event', kind, eid, ...(extra || {}) });
    ev(A, 'trade-req', 'tr183-req', { to: 'sessao-auto-beto', tid: 'troca183' });
    await B.waitFor(m => m.t === 'event' && m.kind === 'trade-req' &&
      m.tid === 'troca183', 6000, 'trade-req auto');
    ev(B, 'trade-accept', 'tr183-acc', { to: 'sessao-auto-alice', tid: 'troca183' });
    await A.waitFor(m => m.t === 'event' && m.kind === 'trade-state' &&
      m.tid === 'troca183' && m.version === 0, 6000, 'trade-state v0 auto');
    ev(A, 'trade-offer', 'tr183-off-a', { to: 'sessao-auto-beto', tid: 'troca183',
      items: [{ kind: 'material', id: 'escama_cristalina', qty: 2 }] });
    await B.waitFor(m => m.t === 'event' && m.kind === 'trade-state' &&
      m.tid === 'troca183' && m.version === 1, 6000, 'trade-state v1 auto');
    ev(B, 'trade-offer', 'tr183-off-b', { to: 'sessao-auto-alice', tid: 'troca183',
      items: [{ kind: 'material', id: 'perola', qty: 2 }] });
    const ts2 = await A.waitFor(m => m.t === 'event' && m.kind === 'trade-state' &&
      m.tid === 'troca183' && m.version === 2, 6000, 'trade-state v2 auto');
    ev(A, 'trade-confirm', 'tr183-conf-a', { to: 'sessao-auto-beto',
      tid: 'troca183', version: 2, offerHash: ts2.offerHash });
    ev(B, 'trade-confirm', 'tr183-conf-b', { to: 'sessao-auto-alice',
      tid: 'troca183', version: 2, offerHash: ts2.offerHash });
    const commitA = await A.waitFor(m => m.t === 'event' &&
      m.kind === 'trade-commit' && m.tid === 'troca183', 6000, 'trade-commit auto');
    check('trade auto: commit atômico entre contas automáticas',
      !!commitA.commitId && commitA.give.length === 1 && commitA.get.length === 1);
    const syncOpA = op();
    A.send({ t: 'profile-sync', opId: syncOpA });
    const profA = await A.waitFor(m => m.t === 'profile-sync-result' &&
      m.opId === syncOpA, 6000, 'profile-sync A pós-troca');
    check('trade auto: materiais transferidos no perfil (escama 5->3, pérola 5->7)',
      profA.profile.materials.escama_cristalina === 3 &&
      profA.profile.materials.perola === 7,
      JSON.stringify(profA.profile.materials));

    // ---------- impersonação + reconexão pid+stok
    const imp1 = new WsClient(); await imp1.connect(PORT);
    imp1.send(hello('auto-alice', 'Impostor', { stok: 'token-errado-0123456789abcdefXYZ' }));
    const imp1Err = await imp1.waitFor(m => m.t === 'error' &&
      m.code === 'session-token-invalid', 6000, 'imp stok errado');
    check('impersonação mesmo pid stok errado: recusada 4003',
      !!imp1Err && (await imp1.waitClosed()) === 4003);
    imp1.destroy();
    const imp2 = new WsClient(); await imp2.connect(PORT);
    imp2.send(hello('auto-alice', 'Impostor', { stok: null }));
    await imp2.waitFor(m => m.t === 'error' &&
      m.code === 'session-token-invalid', 6000, 'imp sem stok');
    check('impersonação mesmo pid sem stok: recusada 4003 (pid sozinho não entra)',
      (await imp2.waitClosed()) === 4003);
    imp2.destroy();
    // Alice legítima continua conectada
    const pingOp = op();
    A.send({ t: 'profile-sync', opId: pingOp });
    const stillA = await A.waitFor(m => m.t === 'profile-sync-result' &&
      m.opId === pingOp, 6000, 'Alice segue conectada');
    check('impersonação não derruba a sessão legítima', stillA.ok !== false && !!stillA.profile);
    const coinsA = stillA.profile.coins;
    const A2 = new WsClient(); await A2.connect(PORT);
    A2.send(hello('auto-alice', 'Alice')); // stok do aparelho
    const welA2 = await A2.waitFor(m => m.t === 'welcome', 6000, 'reconexão A');
    check('reconexão mesmo pid+stok: mesma conta e perfil',
      welA2.account.accountId === welA.account.accountId &&
      welA2.account.profile.coins === coinsA);
    A.destroy();
    // credencial inválida + stok válido do pid vinculado: cai p/ conta do aparelho
    const B2 = new WsClient(); await B2.connect(PORT);
    B2.send(hello('auto-beto', 'Beto',
      { accountId: 'acc_inexistente', secret: 'segredo-invalido-0123456789abcdef' }));
    const welB2 = await B2.waitFor(m => m.t === 'welcome', 6000, 'inválido+stok B');
    check('secret inválido + stok válido: welcome na conta vinculada ao pid',
      welB2.account.accountId === welB.account.accountId && !B2.closed);
    B.destroy();

    // ---------- Vertigo: presença dois clientes + world/Bolsa/Aurora/clima
    const alice = A2, beto = B2;
    const seqAlice = { n: 100 }, seqBeto = { n: 100 };
    sendState(alice, seqAlice, 100, 200, 1, { lantern: 'lamp_brasa', name: 'Alice' });
    await sleep(200);
    sendState(beto, seqBeto, 130, 240, 1, { lantern: 'lamp_coral', name: 'Beto' });
    const stBeto = await alice.waitFor(m => m.t === 'player-state' &&
      m.player.pid === 'auto-beto' && m.player.vertigo === 1, 6000, 'presença Beto Vertigo');
    check('Vertigo presença: Beto vertigo=1 posição/lanterna p/ Alice',
      stBeto.player.x === 130 && stBeto.player.y === 240 &&
      stBeto.player.lantern === 'lamp_coral');
    const stAlice = await beto.waitFor(m => m.t === 'player-state' &&
      m.player.pid === 'auto-alice' && m.player.vertigo === 1, 6000, 'presença Alice Vertigo');
    check('Vertigo presença: Alice vertigo=1 posição/lanterna p/ Beto',
      stAlice.player.x === 100 && stAlice.player.y === 200 &&
      stAlice.player.lantern === 'lamp_brasa');
    check('world snapshot: ghostBag (inativa forçada) + weather + aurora 0/1 + tod',
      welA2.world.ghostBag && welA2.world.ghostBag.active === false &&
      ![1, 3, 21].includes(welA2.world.ghostBag.chamber) &&
      typeof welA2.world.weather === 'string' &&
      (welA2.world.aurora === 0 || welA2.world.aurora === 1) &&
      typeof welA2.world.tod === 'number' &&
      welB2.world.ghostBag.cycle === welA2.world.ghostBag.cycle &&
      welB2.world.ghostBag.chamber === welA2.world.ghostBag.chamber);

    // ticket em Vertigo: só espécies de Vertigo; mismatch de superfície recusado
    const tkV = await ticket(alice, { bobber: [110, 210], vertigo: true });
    check('Vertigo ticket: ok, região vertigo, Serpente não (Bolsa inativa)',
      tkV.ok === true && tkV.region === 'vertigo' &&
      tkV.session && tkV.session.serpente === false,
      JSON.stringify(tkV.error || tkV.region));
    if (tkV.ok) await cancelTicket(alice, tkV.ticketId);
    let serpenteInactive = 0;
    for (let i = 0; i < 30; i++) {
      const tk = await ticket(alice, { bobber: [110, 210], vertigo: true });
      if (!tk.ok) break;
      if (tk.session && tk.session.serpente) serpenteInactive++;
      await cancelTicket(alice, tk.ticketId);
      await sleep(40); // teto geral 60 msg/s da conexão
    }
    check('Bolsa inativa: 30 tickets em Vertigo, zero Serpente sorteada',
      serpenteInactive === 0);
    const tkMismatch1 = await ticket(alice, { bobber: [110, 210], vertigo: false });
    check('ticket superfície com presença em Vertigo: vertigo-mismatch',
      tkMismatch1.ok === false && tkMismatch1.error === 'vertigo-mismatch');
    sendState(beto, seqBeto, 60, 100, 0, { name: 'Beto' });
    await sleep(200);
    const tkMismatch2 = await ticket(beto, { bobber: [60, 220], vertigo: true });
    check('ticket Vertigo com presença na superfície: vertigo-mismatch',
      tkMismatch2.ok === false && tkMismatch2.error === 'vertigo-mismatch');
    const tkSurfB = await ticket(beto, { bobber: [60, 220], vertigo: false });
    check('ticket superfície do Beto: região não-Vertigo',
      tkSurfB.ok === true && tkSurfB.region !== 'vertigo');
    if (tkSurfB.ok) await cancelTicket(beto, tkSurfB.ticketId);

    // legado catch: Serpente fora da Bolsa + presença contradiz espécie
    const D = new WsClient(); await D.connect(PORT);
    D.send({ t: 'hello', pid: 'legado-davi', sessionId: 'sessao-davi',
      name: 'Davi', room: 'sala183', level: 30, rod: '', boat: null });
    await D.waitFor(m => m.t === 'welcome', 6000, 'welcome D legado');
    const seqD = { n: 0 };
    sendState(D, seqD, 0, 100, 0, { name: 'Davi', level: 30 });
    await sleep(200);
    D.send({ t: 'event', kind: 'catch', eid: 'serp183-off',
      fish: 'Serpente Anciã de Vertigo', fishId: 'serpente_ancia',
      rarity: 'Secreto', copies: 1, kg: 500, v: 1 });
    const serpOff = await D.waitFor(m => m.t === 'error' &&
      m.code === 'catch-rejected' && m.reason === 'serpente-invalid',
      6000, 'serpente fora da Bolsa');
    check('Serpente legado fora da Bolsa: serpente-invalid', !!serpOff);
    D.send({ t: 'event', kind: 'catch', eid: 'vert183-surf',
      fish: 'Peixe-Lanterna Abissal', fishId: 'fish_157', rarity: 'Comum',
      copies: 1, kg: 3 });
    const vertSurf = await D.waitFor(m => m.t === 'error' &&
      m.code === 'catch-rejected' && m.reason === 'region-mismatch',
      6000, 'peixe Vertigo na superfície');
    check('peixe de Vertigo com presença na superfície (sem v): region-mismatch',
      !!vertSurf);
    sendState(D, seqD, 100, 200, 1, { name: 'Davi', level: 30 });
    await sleep(200);
    D.send({ t: 'event', kind: 'catch', eid: 'surf183-vert',
      fish: 'Sardinha Azul', fishId: 'fish_3', rarity: 'Comum', copies: 1, kg: 1 });
    await sleep(400);
    check('peixe de superfície com presença em Vertigo (sem v): region-mismatch',
      D.count(m => m.t === 'error' && m.code === 'catch-rejected' &&
        m.reason === 'region-mismatch') >= 2);
    D.destroy();

    // ---------- econ NPC Vertigo: gates de lugar
    sendState(beto, seqBeto, 60, 100, 0, { name: 'Beto' }); // superfície
    await sleep(200);
    const lampSurf = await econ(beto, 'buy', { cat: 'lantern', id: 'lamp_brasa' });
    check('lantern buy na superfície: wrong-place',
      lampSurf.ok === false && lampSurf.error === 'wrong-place');
    const mapSurf = await econ(beto, 'buy', { cat: 'vertigo-map' });
    check('vertigo-map na superfície: wrong-place',
      mapSurf.ok === false && mapSurf.error === 'wrong-place');
    const rodSurf = await econ(beto, 'buy', { cat: 'rod', id: 'vertigem' });
    check('vertigem rod na superfície: wrong-place',
      rodSurf.ok === false && rodSurf.error === 'wrong-place');
    const totemSurf = await econ(beto, 'buy', { cat: 'totem', qty: 1 });
    check('totem buy na superfície: wrong-place',
      totemSurf.ok === false && totemSurf.error === 'wrong-place');
    // sem presença nenhuma também não fura o gate
    const noState = new WsClient(); await noState.connect(PORT);
    noState.send(hello('auto-sem-state', 'SemState'));
    await noState.waitFor(m => m.t === 'welcome', 6000, 'welcome sem state');
    await autoSync(noState, richProfile());
    const lampNoState = await econ(noState, 'buy', { cat: 'lantern', id: 'lamp_brasa' });
    check('lantern buy sem presença (hasState=false): wrong-place',
      lampNoState.ok === false && lampNoState.error === 'wrong-place');
    const siteNoState = await econ(noState, 'claim', { source: 'site', id: 'disc_porto' });
    check('claim site sem presença: recusado (wrong-place ou wrong-conditions)',
      siteNoState.ok === false &&
      ['wrong-place', 'wrong-conditions'].includes(siteNoState.error),
      JSON.stringify(siteNoState.error));
    const secretNoState = await econ(noState, 'claim', { source: 'secret', id: 'porto' });
    check('claim secret sem presença: recusado (wrong-place ou wrong-conditions)',
      secretNoState.ok === false &&
      ['wrong-place', 'wrong-conditions'].includes(secretNoState.error),
      JSON.stringify(secretNoState.error));
    noState.destroy();
    // em Vertigo (noite tod=21): compras passam
    sendState(beto, seqBeto, 130, 240, 1, { name: 'Beto' });
    await sleep(200);
    const lampV = await econ(beto, 'buy', { cat: 'lantern', id: 'lamp_brasa' });
    check('lantern buy em Vertigo: ok e entra no perfil',
      lampV.ok === true && lampV.profile.vertigoLanterns.includes('lamp_brasa'),
      JSON.stringify(lampV.error || lampV.profile.vertigoLanterns));
    const mapV = await econ(beto, 'buy', { cat: 'vertigo-map' });
    check('vertigo-map em Vertigo: ok', mapV.ok === true &&
      mapV.profile.vertigoMapOwned === true, JSON.stringify(mapV.error));
    const rodV = await econ(beto, 'buy', { cat: 'rod', id: 'vertigem' });
    check('vertigem rod em Vertigo (nv85 + bestiário 100%): ok',
      rodV.ok === true && rodV.profile.ownedRods.includes('vertigem'),
      JSON.stringify(rodV.error || rodV.profile.ownedRods));
    const totemV = await econ(beto, 'buy', { cat: 'totem', qty: 1 });
    check('totem buy em Vertigo à noite: ok',
      totemV.ok === true && totemV.profile.auroraTotems >= 1,
      JSON.stringify(totemV.error));
    const lampAgain = await econ(beto, 'buy', { cat: 'lantern', id: 'lamp_brasa' });
    check('lantern buy repetida em Vertigo: already-owned',
      lampAgain.ok === false && lampAgain.error === 'already-owned');

    // ---------- restart: conta auto + perfil persistem (pid+stok)
    const coinsBeto = totemV.profile.coins;
    alice.destroy(); beto.destroy(); C.destroy();
    await sleep(1300); // save periódico
    await killWait(srv);
    srv = spawnSrv(PORT, { OO_STATE_FILE: stateFile, OO_STATE_SAVE_SEC: '1',
      OO_START_TOD: '21', OO_GHOSTBAG_ACTIVE_SEC: '0' });
    const health2 = await waitHealth(PORT);
    check('restart: estado restaurado com contas', health2.persistence.restored === true &&
      health2.accounts >= 5, JSON.stringify(health2.accounts));
    const B3 = new WsClient(); await B3.connect(PORT);
    B3.send(hello('auto-beto', 'Beto'));
    const welB3 = await B3.waitFor(m => m.t === 'welcome', 6000, 'welcome pós-restart');
    check('restart: mesma conta auto/perfil/moedas via pid+stok',
      welB3.account.accountId === welB.account.accountId &&
      welB3.account.auto === true &&
      welB3.account.profile.coins === coinsBeto &&
      welB3.account.profile.ownedRods.includes('vertigem'));
    B3.destroy();
    await killWait(srv); srv = null;
  } finally {
    if (srv) await killWait(srv);
  }

  // ---------- Bolsa ativa: Serpente só na poça + neon-death
  const PORT2 = basePort + 1;
  const srv2 = spawnSrv(PORT2, { OO_STATE_FILE: 'off', OO_START_TOD: '21',
    OO_GHOSTBAG_CYCLE_SEC: '3600', OO_GHOSTBAG_ACTIVE_SEC: '3600' });
  try {
    await waitHealth(PORT2);
    const F = new WsClient(); await F.connect(PORT2);
    F.send(hello('auto-fabio', 'Fabio', { room: 'sala183-bolsa' }));
    const welF = await F.waitFor(m => m.t === 'welcome', 6000, 'welcome Bolsa ativa');
    const gb = welF.world.ghostBag;
    check('Bolsa ativa no welcome (câmara permitida, poça x/y/r, janela futura)',
      gb.active === true && ![1, 3, 21].includes(gb.chamber) &&
      typeof gb.x === 'number' && gb.r >= 105 && gb.endsAt > Date.now(),
      JSON.stringify(gb));
    await autoSync(F, richProfile());
    const seqF = { n: 0 };
    // fora da poça: Serpente nunca sorteia
    sendState(F, seqF, gb.x + gb.r + 400, gb.y, 1, { name: 'Fabio' });
    await sleep(200);
    let serpOutside = 0, outsideOk = 0;
    for (let i = 0; i < 60; i++) {
      const tk = await ticket(F, { bobber: [gb.x + gb.r + 350, gb.y], vertigo: true });
      if (!tk.ok) break;
      outsideOk++;
      if (tk.session && tk.session.serpente) serpOutside++;
      await cancelTicket(F, tk.ticketId);
      await sleep(40); // teto geral 60 msg/s da conexão
    }
    check('Bolsa ativa, boia FORA da poça: 60 tickets, zero Serpente',
      outsideOk === 60 && serpOutside === 0, outsideOk + '/' + serpOutside);
    // boia dentro da poça, jogador na borda segura: Serpente 2,5%/mordida
    sendState(F, seqF, gb.x + gb.r + 50, gb.y, 1, { name: 'Fabio' });
    await sleep(200);
    let serpInside = 0, insideOk = 0;
    for (let i = 0; i < 400 && serpInside === 0; i++) {
      const tk = await ticket(F, { bobber: [gb.x, gb.y], vertigo: true });
      if (!tk.ok) break;
      insideOk++;
      if (tk.session && tk.session.serpente) serpInside++;
      await cancelTicket(F, tk.ticketId);
      await sleep(40); // teto geral 60 msg/s da conexão
    }
    check('Bolsa ativa, boia NA poça neon: Serpente sorteia (2,5%/mordida)',
      serpInside >= 1, 'tentativas=' + insideOk);
    // legado: Serpente aceita com Bolsa ativa
    const G = new WsClient(); await G.connect(PORT2);
    G.send({ t: 'hello', pid: 'legado-gabi', sessionId: 'sessao-gabi',
      name: 'Gabi', room: 'sala183-bolsa', level: 70, rod: '', boat: null });
    await G.waitFor(m => m.t === 'welcome', 6000, 'welcome G');
    const seqG = { n: 0 };
    sendState(G, seqG, gb.x + gb.r + 60, gb.y, 1, { name: 'Gabi', level: 70 });
    await sleep(200);
    G.send({ t: 'event', kind: 'catch', eid: 'serp183-ok',
      fish: 'Serpente Anciã de Vertigo', fishId: 'serpente_ancia',
      rarity: 'Secreto', copies: 1, kg: 640, v: 1 });
    const serpOk = await F.waitFor(m => m.t === 'event' && m.kind === 'catch' &&
      m.eid === 'serp183-ok', 6000, 'serpente aceita Bolsa ativa');
    check('Serpente legado com Bolsa ativa: aceita e retransmitida', !!serpOk);
    // morte neon: parado dentro da poça >1,5s
    sendState(G, seqG, gb.x, gb.y, 1, { name: 'Gabi', level: 70 });
    const neon = await G.waitFor(m => m.t === 'event' && m.kind === 'neon-death',
      7000, 'neon-death');
    check('neon-death após >1,5s dentro da poça ativa', !!neon &&
      neon.ghostBag && neon.ghostBag.chamber === gb.chamber);
    F.destroy(); G.destroy();
  } finally {
    await killWait(srv2);
  }

  // ---------- econLocked: nenhuma conta automática é criada
  const lockDir = fs.mkdtempSync(path.join(os.tmpdir(), 'oo-v183-lock-'));
  const lockFile = path.join(lockDir, 'oo-state.json');
  fs.writeFileSync(lockFile, 'lixo {{{');
  for (let i = 1; i <= 9; i++) fs.writeFileSync(lockFile + '.bak' + i, 'lixo {{{');
  const PORT3 = basePort + 2;
  const srv3 = spawnSrv(PORT3, { OO_STATE_FILE: lockFile, OO_START_TOD: '21' });
  try {
    const health3 = await waitHealth(PORT3);
    check('econLocked: health fail-closed', health3.econLocked === true);
    const L = new WsClient(); await L.connect(PORT3);
    L.send(hello('auto-locked', 'Locked', { room: 'sala183-lock' }));
    const welL = await L.waitFor(m => m.t === 'welcome', 6000, 'welcome locked');
    check('econLocked: hello entra no mundo SEM criar conta automática',
      welL.account.exists === false && welL.account.profile === null);
    const syncL = await autoSync(L, richProfile());
    check('econLocked: profile-auto-sync recusado (sem identidade/economia)',
      syncL.ok === false &&
      ['not-authenticated', 'economy-locked'].includes(syncL.error),
      JSON.stringify(syncL.error));
    const regOpL = op();
    L.send({ t: 'auth-register', opId: regOpL });
    const regErrL = await L.waitFor(m => m.t === 'error' &&
      m.code === 'economy-locked', 6000, 'register locked');
    check('econLocked: auth-register recusado economy-locked', !!regErrL);
    L.destroy();
  } finally {
    await killWait(srv3);
    fs.rmSync(lockDir, { recursive: true, force: true });
    fs.rmSync(dir, { recursive: true, force: true });
  }

  console.log('\n' + passed + ' passaram, ' + failed + ' falharam (' +
    ((Date.now() - START) / 1000).toFixed(1) + 's)');
  process.exit(failed ? 1 : 0);
}

const watchdog = setTimeout(() => {
  console.error('TIMEOUT GLOBAL v18.3 (' + passed + ' ok, ' + failed + ' falhas)');
  for (const p of CHILDREN) { try { p.kill('SIGKILL'); } catch (e) {} }
  process.exit(2);
}, 120000);
watchdog.unref();

main().catch(async e => {
  console.error('ERRO v18.3:', e && e.stack || e);
  for (const p of CHILDREN) { try { p.kill('SIGKILL'); } catch (err) {} }
  console.log('\n' + passed + ' passaram, ' + (failed + 1) + ' falharam (erro fatal)');
  process.exit(1);
});
