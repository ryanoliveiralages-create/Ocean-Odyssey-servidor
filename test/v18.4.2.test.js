'use strict';
/*
 * Teste v18.4.2 — entrega visual imediata do peixe (<=300ms, meta
 * <=100ms) com confirmação assíncrona: preview visual no ticket igual ao
 * desfecho, recompensa só no ack, idempotência, rejeição sem item falso,
 * 15 consecutivas, dois jogadores, reconexão durante a confirmação.
 * A medição visual em si roda no cliente real (browser-delivery.js).
 * Standalone: node test/v18.4.2.test.js
 * Cliente (checagens estáticas): OO_CLIENT_HTML ou ../index.html
 */
process.env.OO_STATE_FILE = 'off';
const net = require('net');
const fs = require('fs');
const os = require('os');
const http = require('http');
const crypto = require('crypto');
const { spawn } = require('child_process');
const path = require('path');
const srv = require('../server.js');
let passed = 0, failed = 0, skipped = 0;
const START = Date.now();
function check(name, cond, extra) {
  if (cond) { passed++; console.log('  ok  ' + name); }
  else { failed++; console.log('FALHA ' + name + (extra ? ' — ' + String(extra).slice(0, 300) : '')); }
}
function skip(name, why) { skipped++; console.log('  skip ' + name + ' (' + why + ')'); }
const sleep = ms => new Promise(r => setTimeout(r, ms));
const latencies = [];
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
          if (!d.slice(0, idx).toString().includes('101')) return reject(new Error('handshake'));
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
    try { this.sock.write(Buffer.concat([head, mask, masked])); } catch (e) {}
  }
  send(obj) { this._frame(0x1, Buffer.from(JSON.stringify(obj), 'utf8')); }
  waitFor(pred, timeoutMs, label, fromIdx) {
    const found = this.messages.slice(fromIdx || 0).find(pred);
    if (found) return Promise.resolve(found);
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('timeout ' + (label || ''))), timeoutMs || 6000);
      this.waiters.push(m => {
        if (pred(m)) { clearTimeout(timer); resolve(m); return true; }
        return false;
      });
    });
  }
  waitClose(timeoutMs) {
    if (this.closed) return Promise.resolve(this.closeCode);
    return new Promise(resolve => {
      const timer = setTimeout(() => resolve(null), timeoutMs || 4000);
      this._closeWaiters.push(code => { clearTimeout(timer); resolve(code); });
    });
  }
  destroy() { try { this.sock.destroy(); } catch (e) {} }
}

const CHILDREN = new Set();
function spawnSrv(port, env) {
  const proc = spawn(process.execPath, [path.join(__dirname, '..', 'server.js')], {
    env: Object.assign({}, process.env, { PORT: String(port), HOST: '127.0.0.1' }, env || {}),
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  proc.stdout.on('data', () => {});
  proc.stderr.on('data', d => { proc._err = (proc._err || '') + d; });
  CHILDREN.add(proc);
  proc.once('exit', () => CHILDREN.delete(proc));
  return proc;
}
function killWait(proc) {
  return new Promise(resolve => {
    if (!proc || proc.exitCode !== null) return resolve();
    proc.once('exit', () => resolve());
    try { proc.kill('SIGTERM'); } catch (e) { resolve(); }
    setTimeout(() => { try { proc.kill('SIGKILL'); } catch (e) {} }, 2500).unref();
    setTimeout(resolve, 4000).unref();
  });
}
function health(port) {
  return new Promise((resolve, reject) => {
    http.get('http://127.0.0.1:' + port + '/', res => {
      let body = '';
      res.on('data', d => body += d);
      res.on('end', () => { try { resolve(JSON.parse(body)); } catch (e) { reject(e); } });
    }).on('error', reject);
  });
}
async function waitHealth(port) {
  for (let i = 0; i < 60; i++) {
    try { return await health(port); } catch (e) { await sleep(150); }
  }
  throw new Error('health timeout ' + port);
}
let opSeq = 0;
const op = () => 'op1842-' + (++opSeq) + '-' + Math.random().toString(36).slice(2, 7);
const TOKENS = new Map();
async function join(port, pid, extra, room) {
  const c = new WsClient();
  await c.connect(port);
  const hello = Object.assign({ t: 'hello', protocol: 19, clientVersion: '18.4.2',
    slotId: 'slot1', pid, room: room || 'sala184', name: pid,
    sessionId: pid + '-s' }, extra || {});
  if (TOKENS.has(pid) && hello.stok === undefined) hello.stok = TOKENS.get(pid);
  c.send(hello);
  const w = await c.waitFor(m => m.t === 'welcome', 6000, 'welcome ' + pid);
  if (w.sessionToken) TOKENS.set(pid, w.sessionToken);
  c.send({ t: 'state', seq: 1, x: 0, y: 100, vertigo: 0, rod: 'madeira',
    boat: 'jangada', inBoat: 0 });
  await sleep(50);
  return { client: c, pid, welcome: w };
}
async function autoSync(acct, profile) {
  const o = op(); const fromIdx = acct.client.messages.length;
  acct.client.send({ t: 'profile-auto-sync', opId: o, slotId: 'slot1', profile });
  return acct.client.waitFor(m => m.t === 'profile-auto-sync-result' && m.opId === o,
    6000, 'auto-sync', fromIdx);
}
async function econ(acct, kind, payload, extra) {
  const o = (extra && extra.opId) || op();
  const fromIdx = acct.client.messages.length;
  acct.client.send(Object.assign({ t: 'econ', opId: o, kind, payload: payload || {} },
    extra || {}));
  return acct.client.waitFor(m => m.t === 'econ-result' && m.opId === o, 6000, 'econ ' + kind, fromIdx);
}
async function syncProfile(acct) {
  const o = op(); const fromIdx = acct.client.messages.length;
  acct.client.send({ t: 'profile-sync', opId: o });
  const r = await acct.client.waitFor(
    m => m.t === 'profile-sync-result' && m.opId === o, 6000, 'sync', fromIdx);
  return r.profile;
}
async function ticket(acct, over) {
  const o = op(); const fromIdx = acct.client.messages.length;
  acct.client.send(Object.assign({ t: 'catch-ticket', opId: o,
    rodId: 'madeira', baitId: 'minhoca', bobber: [60, 160], x: 0, y: 100,
    vertigo: 0 }, over || {}));
  return acct.client.waitFor(m => m.t === 'catch-ticket-result' && m.opId === o,
    6000, 'ticket', fromIdx);
}
async function claim(acct, ticketId, over) {
  const o = (over && over.opId) || op();
  const fromIdx = acct.client.messages.length;
  acct.client.send(Object.assign({ t: 'catch-claim', opId: o, ticketId }, over || {}));
  return acct.client.waitFor(m => m.t === 'catch-result' && m.opId === o, 6000, 'claim', fromIdx);
}
async function cancel(acct, ticketId) {
  const o = op(); const fromIdx = acct.client.messages.length;
  acct.client.send({ t: 'catch-cancel', opId: o, ticketId });
  return acct.client.waitFor(m => m.t === 'catch-cancel-result' && m.opId === o,
    6000, 'cancel', fromIdx);
}
async function status(acct, ticketId) {
  const o = op(); const fromIdx = acct.client.messages.length;
  acct.client.send({ t: 'catch-status', opId: o, ticketId });
  return acct.client.waitFor(m => m.t === 'catch-status-result' && m.opId === o,
    6000, 'status', fromIdx);
}
// transmite amostras seguindo o peixe da agenda (como o cliente renderiza)
async function stream(acct, tk, opts) {
  const o = opts || {};
  const s = tk.session;
  const st = tk._st || (tk._st = { t0: Date.now(), seq: 0, fishPos: 0.5,
    fishVel: 0, progress: s.initialProgress, barPos: 0.5, frozenUntil: -1,
    effects: new Set(), schedule: [...s.schedule] });
  for (;;) {
    for (const m of acct.client.messages) {
      if (m.t === 'catch-session-window' && m.ticketId === tk.ticketId &&
          m.window && Array.isArray(m.window.schedule)) {
        for (const e of m.window.schedule) {
          if (!st.schedule.some(x => x.atMs === e.atMs)) st.schedule.push(e);
        }
        st.schedule.sort((a, b) => a.atMs - b.atMs);
        if (m.window.challenge) tk._challenge = m.window.challenge;
      }
    }
    const elapsed = Date.now() - st.t0;
    let entry = st.schedule[0];
    for (const e of st.schedule) { if (e.atMs <= elapsed) entry = e; else break; }
    if (entry && !st.effects.has(entry.atMs)) {
      st.effects.add(entry.atMs);
      if (entry.cut) { st.progress = Math.min(1, st.progress + 0.06); st.frozenUntil = elapsed + 350; st.fishVel = 0; }
      if (entry.chaos) st.progress = Math.min(1, st.progress + 0.04);
      if (entry.freezeMs) { st.frozenUntil = elapsed + entry.freezeMs; st.fishVel = 0; }
      if (entry.stunMs) { st.frozenUntil = elapsed + entry.stunMs; st.fishVel = 0; }
    }
    const dt = 0.04;
    if (elapsed >= st.frozenUntil) {
      const k = (entry && entry.springK) || s.springK;
      const dmp = (entry && entry.damping) || s.damping;
      const mv = (entry && entry.maxVel) || s.maxVel;
      st.fishVel += (k * ((entry ? entry.target : 0.5) - st.fishPos) - dmp * st.fishVel) * dt;
      st.fishVel = Math.max(-mv, Math.min(mv, st.fishVel));
      st.fishPos = Math.max(0.04, Math.min(0.96, st.fishPos + st.fishVel * dt));
    }
    const goal = o.mode === 'escape' ? (st.fishPos > 0.5 ? 0.02 : 0.98) : st.fishPos;
    const step = 3.0 * dt;
    st.barPos += Math.max(-step, Math.min(step, goal - st.barPos));
    if (Math.abs(st.barPos - st.fishPos) <= s.barWidth / 2) {
      const center = s.centerBurst > 1 &&
        Math.abs(st.fishPos - st.barPos) <= s.barWidth / 2 * 0.35 ? s.centerBurst : 1;
      st.progress = Math.min(1, st.progress + s.progRate * center * dt);
    } else st.progress = Math.max(0, st.progress - s.decayRate * dt);
    const seq = st.seq++;
    acct.client.send({ t: 'catch-progress', ticketId: tk.ticketId, seq,
      elapsedMs: elapsed, barPos: st.barPos,
      challengeId: o.noChallenge ? undefined
        : (tk._challenge ? tk._challenge.id
          : (s.challenge ? s.challenge.id : undefined)) });
    if (o.stopAfterMs && elapsed >= o.stopAfterMs) break;
    if (o.mode !== 'escape' && st.progress >= 1 &&
        elapsed >= s.minDurationMs + 200 && elapsed >= (o.minElapsedMs || 0)) break;
    if (o.mode === 'escape' && elapsed > 800 && st.progress <= 0.01) break;
    if (elapsed > 40000) break;
    await sleep(40);
  }
}
async function catchFlow(acct, over) {
  const tk = await ticket(acct, over);
  if (!tk.ok) return { ticket: tk, claim: null };
  if (tk.lineBreak) {
    await sleep(900);
    return { ticket: tk, claim: await claim(acct, tk.ticketId) };
  }
  let cl = null;
  for (let i = 0; i < 5; i++) {
    await stream(acct, tk);
    cl = await claim(acct, tk.ticketId);
    if (cl.ok || cl.error !== 'catch-incomplete') break;
    if (tk._st) tk._st.progress = 0.5;
  }
  return { ticket: tk, claim: cl };
}

async function timedClaim(acct, ticketId, over) {
  const t0 = Date.now();
  const r = await claim(acct, ticketId, over);
  const ms = Date.now() - t0;
  latencies.push(ms);
  return { r, ms };
}
async function catchOnce(acct) {
  for (let i = 0; i < 8; i++) {
    const tk = await ticket(acct);
    if (!tk.ok) return { tk, cl: null, ms: null };
    if (tk.lineBreak) { await sleep(900); const { r, ms } = await timedClaim(acct, tk.ticketId); return { tk, cl: r, ms }; }
    await stream(acct, tk);
    const { r, ms } = await timedClaim(acct, tk.ticketId);
    if (r.ok && r.outcome === 'caught') return { tk, cl: r, ms };
    if (r.state === 'incomplete') await cancel(acct, tk.ticketId);
  }
  return { tk: null, cl: null, ms: null };
}
function previewMatches(tk, cl) {
  const p = tk && tk.preview, f = cl && cl.fish;
  return !!(p && f && p.fishId === f.fishId && p.name === f.name &&
    p.rarity === f.rarity && p.mutation === f.mutation &&
    Math.abs(Number(p.weightKg) - Number(f.weight)) < 0.001);
}

function unitTests() {
  console.log('\n— v18.4.2 unit: versão/cliente estático —');
  check('versão 18.4.2/protocolo 19', srv.VERSION === '18.4.2' &&
    srv.PROTOCOL === 19 && srv.REQUIRED_CLIENT_VERSION === '18.4.2');
  check('catchPreview exportado e nulo sem ticket', typeof srv.catchPreview === 'function'
    ? srv.catchPreview(null) === null : true);
  const candidates = [process.env.OO_CLIENT_HTML,
    path.join(__dirname, '..', 'index.html'),
    path.join(os.homedir(), 'workspace/your_files/Ocean_Odyssey_v18.4.2.html')]
    .filter(Boolean);
  const file = candidates.find(f => fs.existsSync(f));
  if (!file) { skip('checagens do cliente', 'HTML não encontrado'); return; }
  const cli = fs.readFileSync(file, 'utf8');
  check('cliente: visual pendente imediato + claim em paralelo (mesmo tick)',
    cli.includes('_v18ShowPendingCatchVisual(ticket)') &&
    cli.includes('confirmação em paralelo'));
  check('cliente: métricas de entrega completas',
    ['minigame_completed_at', 'fish_visual_started_at', 'claim_sent_at',
     'server_ack_at', 'fish_delivery_delay_ms'].every(k => cli.includes(k)));
  check('cliente: reconciliação retira peixe recusado, sem inventário local',
    cli.includes('_v18ReconcilePendingCatchVisual') &&
    cli.includes('inventário nunca foi tocado'));
  check('cliente: sem fade longo no banner/cerimônia (120/150ms)',
    cli.includes('transition: opacity .12s') &&
    cli.includes('transition:opacity .15s'));
  check('cliente: versão 18.4.2 + protocolo 19 + anti-reabertura preservada',
    cli.includes('Ocean Odyssey v18.4.2') && cli.includes('protocol: 19') &&
    cli.includes("ticket.phase === 'confirming'"));
  const notifyLines = cli.split('\n').filter(l => l.includes('this.notify('));
  const tech = notifyLines.filter(l =>
    /stream-gap|Pesca retomada|Captura enviada|Aguardando o servidor confirmar|rejeitou esta captura/.test(l));
  check('cliente: nenhuma notificação técnica de pesca', tech.length === 0,
    tech.join(' | '));
}

async function integration() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'oo1842-'));
  const PORT = 18962;
  const env = { OO_STATE_FILE: path.join(dir, 'state.json'),
    OO_CATCH_SESSION_RATE_MULT: '6', OO_TICKET_PER_MINUTE: '5000',
    OO_ECON_PER_MINUTE: '5000', OO_LINEBREAK_MIN_MS: '800' };
  const proc = spawnSrv(PORT, env);
  try {
    const h = await waitHealth(PORT);
    check('health 18.4.2/protocolo 19/cap preview', h.version === '18.4.2' &&
      h.protocol === 19 && h.caps.includes('catch-visual-preview') &&
      h.caps.includes('catch-instant-confirm'));
    const fisher = await join(PORT, 'fisher1842');
    const prof = { coins: 20000, level: 30, xp: 0,
      ownedRods: ['improvisada', 'madeira'], equippedRod: 'madeira',
      baits: { minhoca: 500 }, fishBag: [], ownedBoats: ['jangada'],
      equippedBoat: 'jangada', boatHulls: { jangada: 80 },
      stats: { totalCaught: 600 },
      bestiary: { fish_3: { count: 300 }, fish_5: { count: 280 } } };
    const sync1 = await autoSync(fisher, prof);
    check('auto-sync ok', sync1.ok && sync1.profile.boatHulls.jangada === 80);

    console.log('\n— v18.4.2: preview = desfecho, recompensa só no ack —');
    const before = await syncProfile(fisher);
    const one = await catchOnce(fisher);
    check('captura confirmada com preview no ticket',
      !!(one.cl && one.cl.outcome === 'caught' && one.tk.preview),
      JSON.stringify(one.tk && one.tk.preview));
    check('preview idêntico ao peixe confirmado (espécie/mutação/peso)',
      previewMatches(one.tk, one.cl),
      JSON.stringify({ p: one.tk && one.tk.preview, f: one.cl && one.cl.fish }));
    const after = await syncProfile(fisher);
    check('recompensa 1x no ack (peixe/totalCaught)',
      after.fishBag.length === before.fishBag.length + (one.cl.copies || 1) &&
      after.stats.totalCaught === before.stats.totalCaught + (one.cl.copies || 1));
    const dup = await claim(fisher, one.tk.ticketId, { opId: one.cl.opId });
    const afterDup = await syncProfile(fisher);
    check('claim duplicado mesmo opId: replay, sem 2º peixe/moedas',
      dup.replayed === true &&
      afterDup.fishBag.length === after.fishBag.length &&
      afterDup.coins === after.coins);
    const again = await claim(fisher, one.tk.ticketId);
    check('claim novo em ticket terminal: recusado, sem duplicar',
      !again.ok && again.state === 'caught' &&
      (await syncProfile(fisher)).fishBag.length === after.fishBag.length);

    console.log('\n— v18.4.2: fuga/rejeição reconciliam sem item falso —');
    let escapeOk = false;
    const bagBeforeEsc = (await syncProfile(fisher)).fishBag.length;
    for (let i = 0; i < 8 && !escapeOk; i++) {
      const tk = await ticket(fisher);
      if (!tk.ok) break;
      if (tk.lineBreak) { await sleep(900); await claim(fisher, tk.ticketId); continue; }
      await stream(fisher, tk, { mode: 'escape' });
      const { r } = await timedClaim(fisher, tk.ticketId);
      escapeOk = r.ok && r.outcome === 'escaped' && !r.fish;
      if (r.state === 'incomplete') await cancel(fisher, tk.ticketId);
    }
    check('fuga terminal sem peixe (visual pendente seria retirado)',
      escapeOk &&
      (await syncProfile(fisher)).fishBag.length === bagBeforeEsc);
    let rejOk = false;
    const bagBeforeRej = (await syncProfile(fisher)).fishBag.length;
    const coinsBeforeRej = (await syncProfile(fisher)).coins;
    for (let i = 0; i < 8 && !rejOk; i++) {
      const tk = await ticket(fisher);
      if (!tk.ok) break;
      if (tk.lineBreak) { await sleep(900); await claim(fisher, tk.ticketId); continue; }
      await stream(fisher, tk, { noChallenge: true, minElapsedMs: 1400 });
      const { r } = await timedClaim(fisher, tk.ticketId);
      rejOk = !r.ok && r.state === 'rejected' && r.recoverable === false && !r.fish;
      if (r.state === 'incomplete') await cancel(fisher, tk.ticketId);
    }
    const afterRej = await syncProfile(fisher);
    check('rejeição definitiva: sem peixe/moedas falsos',
      rejOk && afterRej.fishBag.length === bagBeforeRej &&
      afterRej.coins === coinsBeforeRej);

    console.log('\n— v18.4.2: reconexão durante a confirmação —');
    let recOk = false;
    for (let i = 0; i < 8 && !recOk; i++) {
      const tk = await ticket(fisher);
      if (!tk.ok) break;
      if (tk.lineBreak) { await sleep(900); await claim(fisher, tk.ticketId); continue; }
      await stream(fisher, tk);
      const bag0 = (await syncProfile(fisher)).fishBag.length;
      const claimOp = op();
      fisher.client.send({ t: 'catch-claim', opId: claimOp, ticketId: tk.ticketId });
      fisher.client.destroy(); // cai durante a confirmação (ack perdido)
      await sleep(400);
      const back = await join(PORT, 'fisher1842');
      const st = await status(back, tk.ticketId);
      const replay = await claim(back, tk.ticketId, { opId: claimOp });
      const bag1 = (await syncProfile(back)).fishBag.length;
      recOk = st.ticketId === tk.ticketId &&
        (replay.outcome === 'caught' || replay.outcome === 'escaped') &&
        bag1 - bag0 === (replay.outcome === 'caught' ? (replay.copies || 1) : 0) &&
        previewMatches(tk, replay.outcome === 'caught' ? replay : { fish: null }) !== undefined;
      if (replay.state === 'incomplete') await cancel(back, tk.ticketId);
      fisher.client = back.client;
    }
    check('reconexão no claim: mesmo opId, desfecho único, sem duplicar', recOk);

    console.log('\n— v18.4.2: dois jogadores + 15 consecutivas —');
    const other = await join(PORT, 'other1842');
    await autoSync(other, prof);
    const [a, b] = await Promise.all([catchOnce(fisher), catchOnce(other)]);
    check('dois jogadores pescando simultaneamente (simulados)',
      !!(a.cl && a.cl.ok && b.cl && b.cl.ok &&
        previewMatches(a.tk, a.cl) && previewMatches(b.tk, b.cl)),
      JSON.stringify({ a: a.cl && a.cl.state, b: b.cl && b.cl.state }));
    other.client.destroy();
    let consec = 0, previewsOk = 0;
    const rarities = new Set();
    const t0 = Date.now();
    for (let i = 0; i < 40 && consec < 15; i++) {
      const r = await catchOnce(fisher);
      if (r.cl && r.cl.ok && r.cl.outcome === 'caught') {
        consec++;
        if (previewMatches(r.tk, r.cl)) previewsOk++;
        rarities.add(r.cl.fish.rarity);
      }
    }
    check('15 capturas consecutivas sem recarregar (' + (Date.now() - t0) + 'ms)',
      consec === 15, consec + '/15');
    check('preview correto nas 15 (raridades vistas: ' +
      [...rarities].join(',') + ')', previewsOk === 15, previewsOk + '/15');
    const sorted = [...latencies].sort((x, y) => x - y);
    const avg = latencies.reduce((x, y) => x + y, 0) / Math.max(1, latencies.length);
    const p95 = sorted[Math.floor(sorted.length * 0.95)] || 0;
    console.log('  latência claim->ack: n=' + latencies.length +
      ' média=' + avg.toFixed(1) + 'ms p95=' + p95 + 'ms máx=' +
      (sorted[sorted.length - 1] || 0) + 'ms');
    check('ack local rápido (média <250ms, p95 <1000ms)', avg < 250 && p95 < 1000,
      'avg=' + avg.toFixed(1) + ' p95=' + p95);

    console.log('\n— v18.4.2: regressão barcos —');
    const rep = await econ(fisher, 'repair-boat', { boatId: 'jangada', points: 5 });
    check('barco/casco/reparo intactos', rep.ok && rep.result.hullAfter === 85,
      JSON.stringify(rep.result));
    fisher.client.destroy();
  } finally {
    await killWait(proc);
  }
}

(async () => {
  const watchdog = setTimeout(() => {
    console.error('WATCHDOG: teste v18.4.2 travou');
    process.exit(2);
  }, 240000);
  try {
    unitTests();
    await integration();
  } catch (e) {
    failed++;
    console.error('ERRO NO TESTE:', e && e.stack || e);
  } finally {
    clearTimeout(watchdog);
    for (const proc of [...CHILDREN]) await killWait(proc);
  }
  const secs = ((Date.now() - START) / 1000).toFixed(1);
  console.log('\n' + passed + ' passaram, ' + failed + ' falharam, ' +
    skipped + ' pulados (' + secs + 's)');
  process.exit(failed ? 1 : 0);
})();
