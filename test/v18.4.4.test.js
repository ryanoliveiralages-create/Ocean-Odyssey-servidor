'use strict';
/*
 * Teste v18.4.4 — confirmação em segundo plano: novo ticket com claim
 * anterior pendente (incomplete+claimAttempted), peixe creditado 1x,
 * reserva de isca, ticket ativo sem claim continua bloqueando.
 * Cliente real: tests/browser-background.js. Standalone: node test/v18.4.4.test.js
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
const op = () => 'op1844-' + (++opSeq) + '-' + Math.random().toString(36).slice(2, 7);
const TOKENS = new Map();
async function join(port, pid, extra, room) {
  const c = new WsClient();
  await c.connect(port);
  const hello = Object.assign({ t: 'hello', protocol: 19, clientVersion: '18.4.4',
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
  console.log('\n— v18.4.4 unit: versão/cliente estático —');
  check('versão 18.4.4/protocolo 19', srv.VERSION === '18.4.4' &&
    srv.PROTOCOL === 19 && srv.REQUIRED_CLIENT_VERSION === '18.4.4');
  check('cap catch-rapid-recast', srv.CAPS.includes('catch-rapid-recast'));
  const candidates = [process.env.OO_CLIENT_HTML,
    path.join(__dirname, '..', 'index.html'),
    path.join(os.homedir(), 'workspace/ocean-odyssey-v18.4.4/work/index.html'),
    path.join(os.homedir(), 'workspace/your_files/Ocean_Odyssey_v18.4.4.html')]
    .filter(Boolean);
  const file = candidates.find(f => fs.existsSync(f));
  if (!file) { skip('checagens do cliente', 'HTML não encontrado'); return; }
  const cli = fs.readFileSync(file, 'utf8');
  check('cliente: retry silencioso de ticket transitório (mesmo opId)',
    cli.includes('_v18ScheduleCatchTicketRetry') &&
    cli.includes('_v18SendCatchTicketRequest') &&
    cli.includes("'ticket-active', 'bait-not-owned'"));
  check('cliente: presença fresca antes do ticket (superfície e Vertigo)',
    cli.includes('this._mpPublishPresence(true); } catch {}'));
  check('cliente: isca reservada segue sem isca, sem perder o peixe',
    cli.includes("this.fishing.pendingBait = '';") &&
    cli.includes('baitDowngraded'));
  check('cliente: versão 18.4.4 + protocolo 19 + fundo/visual preservados',
    cli.includes('Ocean Odyssey v18.4.4') && cli.includes('protocol: 19') &&
    cli.includes('pendingCatches') && cli.includes('_v18ShowPendingCatchVisual(ticket)'));
  const notifyLines = cli.split('\n').filter(l => l.includes('this.notify('));
  const tech = notifyLines.filter(l =>
    /stream-gap|Pesca retomada|Captura enviada|Aguardando o servidor confirmar|rejeitou esta captura|ticket-active|bait-not-owned/.test(l));
  check('cliente: nenhuma notificação técnica de pesca', tech.length === 0,
    tech.join(' | '));
}

async function integration() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'oo1844-'));
  const PORT = 18973;
  const env = { OO_STATE_FILE: path.join(dir, 'state.json'),
    OO_CATCH_SESSION_RATE_MULT: '6', OO_TICKET_PER_MINUTE: '5000',
    OO_ECON_PER_MINUTE: '5000', OO_LINEBREAK_MIN_MS: '800' };
  const proc = spawnSrv(PORT, env);
  try {
    const h = await waitHealth(PORT);
    check('health 18.4.4/protocolo 19/cap rapid-recast', h.version === '18.4.4' &&
      h.protocol === 19 && h.caps.includes('catch-rapid-recast') &&
      h.caps.includes('catch-background-confirm'));

    console.log('\n— v18.4.4: recast rápido com 1 isca (reservada) não perde o peixe —');
    const fisher = await join(PORT, 'fisher1844');
    const prof = { coins: 20000, level: 30, xp: 0,
      ownedRods: ['improvisada', 'madeira'], equippedRod: 'madeira',
      baits: { minhoca: 1 }, fishBag: [], ownedBoats: ['jangada'],
      equippedBoat: 'jangada', boatHulls: { jangada: 80 },
      stats: { totalCaught: 600 },
      bestiary: { fish_3: { count: 300 }, fish_5: { count: 280 } } };
    const sync1 = await autoSync(fisher, prof);
    check('auto-sync ok (1 isca)', sync1.ok);
    let tk1 = null;
    for (let i = 0; i < 8 && !tk1; i++) {
      const tk = await ticket(fisher);
      if (!tk.ok) break;
      if (tk.lineBreak) { await sleep(900); await claim(fisher, tk.ticketId); continue; }
      tk1 = tk;
    }
    check('ticket 1 com a única isca aceito', !!tk1 && tk1.baitId === 'minhoca',
      JSON.stringify(tk1 && tk1.baitId));
    // claim cedo -> incomplete (fundo, isca reservada); recast imediato
    await stream(fisher, tk1, { stopAfterMs: 300 });
    const early = await claim(fisher, tk1.ticketId);
    check('claim cedo: incomplete (confirmação em fundo)', !early.ok &&
      early.state === 'incomplete');
    const tk2 = await ticket(fisher);
    check('recast com isca reservada: ACEITO sem isca (não perde o peixe)',
      tk2.ok === true && tk2.baitId === '' && tk2.baitDowngraded === true,
      JSON.stringify({ ok: tk2.ok, error: tk2.error, baitId: tk2.baitId }));
    // termina os dois; bolsa = capturas confirmadas, sem duplicar
    let caught = 0;
    for (const tk of [tk1, tk2]) {
      let cl = null;
      for (let i = 0; i < 5; i++) {
        await stream(fisher, tk);
        cl = await claim(fisher, tk.ticketId);
        if (cl.ok || cl.error !== 'catch-incomplete') break;
        if (tk._st) tk._st.progress = 0.5;
      }
      if (cl && cl.ok && cl.outcome === 'caught') caught += (cl.copies || 1);
    }
    const bag1 = (await syncProfile(fisher)).fishBag.length;
    check('bolsa = peixes confirmados (sem perda/duplicação)', bag1 === caught,
      'bag=' + bag1 + ' caught=' + caught);
    fisher.client.destroy();

    console.log('\n— v18.4.4: Vertigo recast rápido (presença + ticket) —');
    const diver = await join(PORT, 'diver1844', { x: 0, y: 0, vertigo: 1 });
    const profV = { coins: 50000, level: 100, xp: 0,
      ownedRods: ['improvisada', 'madeira'], equippedRod: 'madeira',
      baits: { minhoca: 1 }, fishBag: [], ownedBoats: ['jangada'],
      equippedBoat: 'jangada', boatHulls: { jangada: 100 },
      stats: { totalCaught: 5000 },
      bestiary: { fish_3: { count: 2500 }, fish_5: { count: 2400 } } };
    const syncV = await autoSync(diver, profV);
    check('auto-sync Vertigo ok', syncV.ok,
      JSON.stringify(syncV.error || ''));
    diver.client.send({ t: 'state', seq: 2, x: 0, y: 0, vertigo: 1,
      rod: 'madeira', boat: 'jangada', inBoat: 0 });
    await sleep(80);
    const vOver = { vertigo: 1, region: 'vertigo', bobber: [60, 60], x: 0, y: 0 };
    let vtk1 = null;
    for (let i = 0; i < 8 && !vtk1; i++) {
      const tk = await ticket(diver, vOver);
      if (!tk.ok) { check('ticket Vertigo aceito', false, tk.error); break; }
      if (tk.lineBreak) { await sleep(900); await claim(diver, tk.ticketId); continue; }
      vtk1 = tk;
    }
    check('ticket Vertigo 1 aceito (região vertigo)', !!vtk1 &&
      vtk1.region === 'vertigo', JSON.stringify(vtk1 && vtk1.region));
    await stream(diver, vtk1, { stopAfterMs: 300 });
    const vEarly = await claim(diver, vtk1.ticketId);
    check('Vertigo claim cedo: incomplete em fundo', !vEarly.ok &&
      vEarly.state === 'incomplete');
    const vtk2 = await ticket(diver, vOver);
    check('Vertigo recast rápido: ACEITO sem isca reservada travar',
      vtk2.ok === true && vtk2.region === 'vertigo' && vtk2.baitId === '',
      JSON.stringify({ ok: vtk2.ok, error: vtk2.error, region: vtk2.region }));
    let vCaught = 0;
    for (const tk of [vtk1, vtk2]) {
      let cl = null;
      for (let i = 0; i < 5; i++) {
        await stream(diver, tk);
        cl = await claim(diver, tk.ticketId);
        if (cl.ok || cl.error !== 'catch-incomplete') break;
        if (tk._st) tk._st.progress = 0.5;
      }
      if (cl && cl.ok && cl.outcome === 'caught') vCaught += (cl.copies || 1);
    }
    const vBag = (await syncProfile(diver)).fishBag.length;
    check('Vertigo bolsa = confirmados', vBag === vCaught,
      'bag=' + vBag + ' caught=' + vCaught);
    diver.client.destroy();

    console.log('\n— v18.4.4: persistência assíncrona grava sem travar —');
    await sleep(1200);
    const stateFile = path.join(dir, 'state.json');
    let persisted = false;
    try {
      const env2 = JSON.parse(fs.readFileSync(stateFile, 'utf8'));
      persisted = env2.schema === 2 && env2.version === '18.4.4' &&
        Array.isArray(env2.payload.accounts) && env2.payload.accounts.length >= 2;
    } catch (e) {}
    check('snapshot assíncrono gravado (schema 2, contas)', persisted);
  } finally {
    await killWait(proc);
  }
}

(async () => {
  const watchdog = setTimeout(() => {
    console.error('WATCHDOG: teste v18.4.4 travou');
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
