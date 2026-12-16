'use strict';
/*
 * Ocean Odyssey — servidor autoritativo multiplayer (v17.1.0)
 * Node.js >= 18, SOMENTE biblioteca padrão (http, crypto). Zero dependências.
 *
 * O servidor é a autoridade do MUNDO de cada sala: relógio (tod), clima,
 * Aurora Borealis, eventos oceânicos, redemoinho de Vertigo, Bolsa
 * Fantasma (agenda determinística idêntica à do cliente), meta coletiva,
 * a criatura itinerante compartilhada (identidade/posição/direção/
 * velocidade/estado simulados aqui, reagindo aos jogadores da sala) e a
 * validação dos mecanismos cooperativos (dois jogadores, dois mecanismos,
 * ao mesmo tempo — posição conferida na presença validada).
 * Também impõe o filtro de chat/nomes, valida a captura da Serpente Anciã
 * (só na janela da Bolsa), avisa a morte neon e escrow-a as trocas entre
 * jogadores (varas NUNCA são negociáveis — imposto aqui, no servidor).
 * Presença/estado dos jogadores é retransmitida com validação (clamp,
 * rate limit, seq, anti-salto). Save/inventário continuam no cliente:
 * o servidor NÃO prova posse de itens (sem prova criptográfica); o escrow
 * é um protocolo de mensagens atômico (ofertas guardadas, confirmações na
 * mesma versão, commit idempotente + auditoria), não um cofre de itens.
 *
 * Protocolo completo documentado no README.md.
 */
const http = require('http');
const crypto = require('crypto');
const VERSION = '17.1.0';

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
  // Bolsa Fantasma: padrão = agenda real do cliente (ciclo 30min alinhado
  // ao epoch, ativa nos primeiros 10min). Os overrides existem SÓ p/ testes
  // automatizados — em produção NÃO defina, senão o servidor diverge do
  // cliente solo/broker (que usa sempre 30/10).
  ghostBagCycleSec: envNum('OO_GHOSTBAG_CYCLE_SEC', 1800),
  ghostBagActiveSec: envNum('OO_GHOSTBAG_ACTIVE_SEC', 600),
  tradeReqTimeoutSec: envNum('OO_TRADE_REQ_TIMEOUT_SEC', 60),
  tradeTimeoutSec: envNum('OO_TRADE_TIMEOUT_SEC', 180),
  tradeCommitKeepSec: envNum('OO_TRADE_COMMIT_KEEP_SEC', 600),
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

const WORLD_HALF = 8800; // v17.0: mesma escala do cliente (mapa ampliado na v16.1)
const COORD_LIMIT = 9000;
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
  'coop-mech',
]);

// Âncoras reais das regiões do jogo (x, y, raio da ilha). O evento oceânico
// nasce num anel ao redor de uma âncora sorteada. Sobrescreva com
// OO_ANCHORS_JSON='[{"id":"porto","name":"Porto Inicial","x":0,"y":0,"radius":260}]'
const DEFAULT_ANCHORS = [
  { id: 'porto', name: 'Porto Inicial', x: 0, y: 0, radius: 405 },
  { id: 'palmeiras', name: 'Ilha das Palmeiras', x: 2360, y: -1280, radius: 435 },
  { id: 'recife', name: 'Recife Colorido', x: 2070, y: 2070, radius: 370 },
  { id: 'naufragios', name: 'Baía dos Naufrágios', x: -2260, y: 1870, radius: 420 },
  { id: 'vulcanica', name: 'Ilha Vulcânica', x: 4390, y: 2190, radius: 465 },
  { id: 'glacial', name: 'Arquipélago Glacial', x: -4280, y: -2430, radius: 480 },
  { id: 'submersa', name: 'Floresta Submersa', x: -2190, y: -2260, radius: 390 },
  { id: 'cristalina', name: 'Caverna Cristalina', x: 3230, y: -3810, radius: 410 },
  { id: 'tempestades', name: 'Mar das Tempestades', x: -4570, y: 2430, radius: 440 },
  { id: 'abismo', name: 'Abismo Oceânico', x: 460, y: 4570, radius: 450 },
  { id: 'fantasma', name: 'Ilha Fantasma', x: -820, y: -4570, radius: 405 },
  { id: 'santuario', name: 'Santuário do Leviatã', x: 5030, y: -1390, radius: 495 },
  { id: 'atlantida', name: 'Cidade Submersa de Atlântida', x: -6490, y: -5340, radius: 525 },
  { id: 'celestial', name: 'Arquipélago Celestial', x: 6800, y: -6220, radius: 510 },
  { id: 'fenda_vulc', name: 'Fenda Vulcânica', x: 6990, y: 5640, radius: 520 },
  { id: 'cemiterio', name: 'Cemitério dos Navios', x: -6700, y: 5730, radius: 535 },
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

// ------------------------------------------------- criatura itinerante
// v17.1: UMA criatura compartilhada por sala, simulada pelo servidor
// (identidade, posição, direção, velocidade, estado, comportamento,
// aparecimento e desaparecimento). Ciclo de 150s alinhado ao epoch —
// o mesmo relógio do cliente solo/broker, então a espécie do ciclo é a
// mesma em todos os modos; conectado, a POSIÇÃO é a daqui (autoridade),
// reagindo ao jogador mais perto da sala. Todos veem a mesma criatura,
// no mesmo lugar e estado; reconexão recebe o snapshot atual no welcome.
const CREATURE_DEFS = [
  { id: 'cri_tartaruga_ancia', behavior: 'atravessa', homes: ['porto', 'palmeiras', 'submersa'] },
  { id: 'cri_cardume_prata', behavior: 'circula_estrutura', homes: ['recife', 'naufragios', 'santuario'] },
  { id: 'cri_raia_lua', behavior: 'investiga', homes: ['fantasma', 'abismo', 'celestial'], nightOnly: true },
  { id: 'cri_tubarao_timido', behavior: 'esconde', homes: ['tempestades', 'naufragios', 'abismo'] },
  { id: 'cri_guardiao_recife', behavior: 'guarda', homes: ['recife', 'santuario', 'atlantida'] },
  { id: 'cri_lula_aurora', behavior: 'acompanha', homes: ['cristalina', 'fantasma', 'celestial'] },
];
const CREATURE_CYCLE_MS = 150000;
function creatureScheduleAt(nowMs) {
  const cycle = Math.floor(nowMs / CREATURE_CYCLE_MS);
  const def = CREATURE_DEFS[cycle % CREATURE_DEFS.length];
  const homeId = def.homes[cycle % def.homes.length];
  const anchor = ANCHORS.find(a => a.id === homeId) || ANCHORS[0];
  const ang = ((cycle * 137) % 628) / 100;
  const dist = anchor.radius + 420;
  return { def, cycle, anchor,
    homeX: Math.round(anchor.x + Math.cos(ang) * dist),
    homeY: Math.round(anchor.y + Math.sin(ang) * dist),
    spawnAt: cycle * CREATURE_CYCLE_MS, despawnAt: (cycle + 1) * CREATURE_CYCLE_MS };
}
function tickCreature(room, t, dtSec) {
  const sch = creatureScheduleAt(t);
  const nightOk = !sch.def.nightOnly || isNightTod(room.tod) || room.aurora;
  if (!nightOk) { room.creature = null; return; }
  if (!room.creature || room.creature.cycle !== sch.cycle) {
    room.creature = { id: sch.def.id, behavior: sch.def.behavior, cycle: sch.cycle,
      x: sch.homeX, y: sch.homeY, vx: 0, vy: 0, state: 'nada',
      homeX: sch.homeX, homeY: sch.homeY,
      spawnAt: sch.spawnAt, despawnAt: sch.despawnAt, accompanyPid: null, accompanyUntil: 0 };
    if (room.players.size > 0) room.broadcastWorld();
  }
  const c = room.creature;
  // jogador mais perto (presença validada, fora de Vertigo)
  let near = null, nd = Infinity;
  for (const pl of room.players.values()) {
    if (!pl.hasState || pl.vertigo === 1 || pl.stale) continue;
    const d = Math.hypot(pl.x - c.x, pl.y - c.y);
    if (d < nd) { nd = d; near = pl; }
  }
  const px = near ? near.x : c.homeX, py = near ? near.y : c.homeY;
  const dx = px - c.x, dy = py - c.y;
  const dist = Math.hypot(dx, dy) || 1;
  const ux = dx / dist, uy = dy / dist;
  const boatSpeed = near && near.inBoat ? Math.abs(near.boatSpeed || 0) : 0;
  let tx = 0, ty = 0;
  const b = c.behavior;
  if (b === 'atravessa') {
    if (near && dist < 260 && boatSpeed < 60) { c.state = 'observa'; tx = ux * 6; ty = uy * 6; }
    else { c.state = 'atravessa'; const a = c.cycle * 2.399; tx = Math.cos(a) * 26; ty = Math.sin(a) * 26; }
  } else if (b === 'circula_estrutura') {
    c.state = 'circula';
    const hx = c.homeX - c.x, hy = c.homeY - c.y, hd = Math.hypot(hx, hy) || 1;
    tx = (-hy / hd) * 58 + hx * 0.22; ty = (hx / hd) * 58 + hy * 0.22;
  } else if (b === 'investiga') {
    if (near && dist > 170) { c.state = 'aproxima'; tx = ux * 46; ty = uy * 46; }
    else if (near) { c.state = 'observa'; tx = -uy * 14; ty = ux * 14; }
    else { c.state = 'nada'; tx = Math.cos(t / 4000) * 18; ty = Math.sin(t / 4000) * 18; }
  } else if (b === 'esconde') {
    if (near && dist < 380) { c.state = 'escondido'; tx = -ux * 105; ty = -uy * 105; }
    else { c.state = 'nada'; tx = Math.cos(t / 5000) * 20; ty = Math.sin(t / 5000) * 20; }
  } else if (b === 'guarda') {
    const hx = c.homeX - c.x, hy = c.homeY - c.y, hd = Math.hypot(hx, hy) || 1;
    if (near && dist < 220) { c.state = 'encara'; tx = ux * 26 + hx * 0.1; ty = uy * 26 + hy * 0.1; }
    else { c.state = 'patrulha'; tx = (-hy / hd) * 40 + hx * 0.18; ty = (hx / hd) * 40 + hy * 0.18; }
  } else if (b === 'acompanha') {
    if (near && dist < 230 && !c.accompanyPid) { c.accompanyPid = near.pid; c.accompanyUntil = t + 90000; }
    const target = (c.accompanyPid && t < c.accompanyUntil)
      ? [...room.players.values()].find(pl => pl.pid === c.accompanyPid && pl.hasState) : null;
    if (target) {
      c.state = 'acompanha';
      tx = (target.x - 90 - c.x) * 0.9; ty = (target.y + 60 - c.y) * 0.9;
      const sp = Math.hypot(tx, ty);
      if (sp > 150) { tx = tx / sp * 150; ty = ty / sp * 150; }
    } else if (near && dist > 200) { c.state = 'aproxima'; tx = ux * 52; ty = uy * 52; }
    else if (near) { c.state = 'danca'; tx = -uy * 44 + ux * (dist - 180) * 0.3; ty = ux * 44 + uy * (dist - 180) * 0.3; }
    else { c.state = 'nada'; tx = Math.cos(t / 4500) * 20; ty = Math.sin(t / 4500) * 20; }
    if (t >= c.accompanyUntil) c.accompanyPid = null;
  }
  const k = Math.min(1, dtSec * 1.4);
  c.vx += (tx - c.vx) * k; c.vy += (ty - c.vy) * k;
  c.x = clamp(c.x + c.vx * dtSec, -WORLD_HALF + 90, WORLD_HALF - 90);
  c.y = clamp(c.y + c.vy * dtSec, -WORLD_HALF + 90, WORLD_HALF - 90);
}
function creatureSnapshot(room) {
  const c = room.creature;
  if (!c) return null;
  return { id: c.id, cycle: c.cycle, behavior: c.behavior, state: c.state,
    x: Math.round(c.x), y: Math.round(c.y),
    vx: Math.round(c.vx), vy: Math.round(c.vy),
    dir: Math.round(Math.atan2(c.vy, c.vx) * 1000) / 1000,
    speed: Math.round(Math.hypot(c.vx, c.vy)),
    spawnAt: c.spawnAt, despawnAt: c.despawnAt };
}

// ------------------------------------------- mecanismos cooperativos
// Locais cooperativos do cliente (REBIRTH_DISCOVERIES coop:true): posição
// determinística a partir da âncora da região — réplica exata da fórmula
// do cliente (_discoveryPos + _sitePoints). O servidor valida a posição
// REAL (presença) de cada jogador junto ao mecanismo; recompensa só com
// os dois mecanismos ativados por dois jogadores distintos em até 20s.
const COOP_SITES = [
  { id: 'disc_santuario', region: 'santuario', angle: -1.2 },
  { id: 'disc_atlantida', region: 'atlantida', angle: 0.2 },
  { id: 'disc_cemiterio', region: 'cemiterio', angle: -0.95 },
];
function coopMechPos(site, mech) {
  const anchor = ANCHORS.find(a => a.id === site.region);
  if (!anchor) return null;
  const dist = anchor.radius + 300;
  const cx = anchor.x + Math.cos(site.angle) * dist;
  const cy = anchor.y + Math.sin(site.angle) * dist;
  const a = site.angle + 0.6 + mech * (Math.PI * 2 / 3);
  return { x: cx + Math.cos(a) * 95, y: cy + Math.sin(a) * 95, cx, cy };
}

// ------------------------------------------------------- Bolsa Fantasma
// Réplica EXATA da agenda determinística do cliente (ghostBagScheduleAt em
// work.html): ciclo de 30min alinhado ao epoch, ativa nos primeiros 10min,
// câmara = hash do ciclo entre as permitidas — nunca a sala do meio (1),
// nunca a mini cidade do Oráculo (3), nunca o spawn/plataforma (21). A poça
// neon é um círculo dentro da câmara, deslocado do centro e do lado oposto
// da Bolsa de Ar quando a câmara tem uma. Câmaras/Bolsas de Ar copiadas do
// VERTIGO_MAP do cliente (24 câmaras) — se o mapa mudar lá, mudar aqui.
// Solo/broker calculam o mesmo resultado sem servidor; conectado, este
// campo (ghostBag no world) é a autoridade e o cliente adota o servidor.
const VERTIGO_CHAMBERS = [
  { x: 0, y: 530, r: 405 }, { x: 0, y: -412, r: 356 },
  { x: -1001, y: -648, r: 389 }, { x: 1030, y: -589, r: 397 },
  { x: -1590, y: 559, r: 373 }, { x: 1531, y: 648, r: 381 },
  { x: 0, y: -1649, r: 437 }, { x: -1060, y: -1826, r: 340 },
  { x: 1060, y: -1797, r: 348 }, { x: -2550, y: 1050, r: 330 },
  { x: -2750, y: -350, r: 350 }, { x: -2250, y: -1650, r: 340 },
  { x: -1250, y: -2650, r: 360 }, { x: 350, y: -2850, r: 380 },
  { x: 1750, y: -2450, r: 350 }, { x: 2700, y: -1150, r: 360 },
  { x: 2550, y: 650, r: 340 }, { x: 1650, y: 1650, r: 360 },
  { x: 150, y: 2250, r: 380 }, { x: -1450, y: 1900, r: 350 },
  { x: 3000, y: 2050, r: 320 }, { x: -3100, y: 2050, r: 310 },
  { x: -300, y: -3400, r: 340 }, { x: 3150, y: 2850, r: 300 },
];
const VERTIGO_AIR_POCKETS = [
  { id: 'ap_central', x: -3100, y: 2050, rockR: 54 },
  { id: 'ap_oracle', x: 1045, y: -633, rockR: 185 },
  { id: 'ap_heart', x: 0, y: -1693, rockR: 66 },
];
const GHOST_BAG_EXCLUDED = [1, 3, 21];   // meio, mini cidade, spawn
function ghostBagScheduleAt(nowMs) {
  const cycleMs = Math.max(1000, CFG.ghostBagCycleSec * 1000);
  const activeMs = Math.min(cycleMs, Math.max(0, CFG.ghostBagActiveSec * 1000));
  const cycle = Math.floor(nowMs / cycleMs);
  const startsAt = cycle * cycleMs;
  const endsAt = startsAt + activeMs;
  const active = nowMs >= startsAt && nowMs < endsAt;
  let h = (cycle ^ 0x9e3779b9) >>> 0;
  h = Math.imul(h ^ (h >>> 16), 0x45d9f3b) >>> 0;
  h = Math.imul(h ^ (h >>> 16), 0x45d9f3b) >>> 0;
  h = (h ^ (h >>> 16)) >>> 0;
  const allowed = VERTIGO_CHAMBERS.map((ch, i) => i)
    .filter(i => !GHOST_BAG_EXCLUDED.includes(i));
  const chamber = allowed[h % allowed.length];
  const ch = VERTIGO_CHAMBERS[chamber];
  const r = Math.max(105, Math.min(130, Math.round(ch.r * 0.34)));
  let ang = ((h >>> 8) % 628) / 100;
  let dist = ch.r * 0.38;
  const pocket = VERTIGO_AIR_POCKETS.find(ap =>
    Math.hypot(ap.x - ch.x, ap.y - ch.y) < ch.r);
  if (pocket) {
    const away = Math.atan2(ch.y - pocket.y, ch.x - pocket.x);
    ang = away + (((h >>> 16) % 209) - 104) / 100;
    dist = Math.max(dist, pocket.rockR * 1.07 + r + 8);
  }
  dist = Math.min(dist, ch.r * 0.82 - r);
  return {
    active, cycle, chamber, startsAt, endsAt,
    x: Math.round(ch.x + Math.cos(ang) * dist),
    y: Math.round(ch.y + Math.sin(ang) * dist),
    r,
    nextAt: startsAt + cycleMs,   // início do próximo ciclo/janela
  };
}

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

// ------------------------------------------------------- filtro chat/nomes
// Lista PT+EN (palavrões, insultos, termos sexuais e discriminatórios) com
// normalização anti-bypass: acentos removidos, leetspeak (0/1/3/4/5/7/@/$),
// letras repetidas colapsadas e separadores (espaços/símbolos entre letras)
// ignorados na checagem "juntada". Palavras comuns que CONTÊM um termo
// banido como substring (computador, escuta, disputa, reputação, canal,
// análise, peacock...) estão na whitelist e nunca bloqueiam. Termos curtos
// (cu, ass, fag...) só casam como palavra inteira, nunca como substring.
// Limite honesto: filtro por lista nunca pega tudo nem é infalível — ele
// barra o óbvio e as variantes comuns; não substitui moderação humana.
const FILTER_WHITELIST = new Set([
  'computador', 'computadores', 'escuta', 'escutar', 'escutando', 'disputa',
  'disputar', 'disputando', 'reputacao', 'canal', 'canais', 'analise',
  'analisar', 'analisando', 'banal', 'peacock', 'scunthorpe', 'class',
  'classe', 'classic', 'classico', 'passar', 'passando', 'massa', 'cucumber',
  'assassino', 'assassinato', 'coco', 'pau', 'rola', 'piranha', 'pelada',
  'galinha', 'macaco', 'burro', 'chupar', 'oral', 'canaleta',
  'canaletas', 'sexualidade',
]);
const FILTER_WORDS = [
  // PT — palavrões/sexuais
  'puta', 'putaria', 'caralho', 'porra', 'merda', 'bosta', 'foda', 'foder',
  'fodase', 'buceta', 'boceta', 'xoxota', 'xana', 'pica', 'piroca', 'cuzao',
  'cuzinho', 'arrombado', 'arrombada', 'desgraca', 'desgracado', 'desgracada',
  'vagabunda', 'cadela', 'cachorra', 'safado', 'safada', 'tarado', 'tarada',
  'punheta', 'siririca', 'tesao', 'erecao', 'ejacular', 'esperma', 'semen',
  'orgasmo', 'vibrador', 'dildo', 'nudes', 'sexo', 'sexual', 'transar',
  'transando', 'gozar', 'masturbar', 'masturbacao', 'pornografia', 'porno',
  'hentai', 'pedofilo', 'pedofilia', 'estuprador', 'estupro', 'mijar',
  'cagar', 'cagao', 'escroto', 'escrota',
  // PT — insultos/discriminatórios
  'viado', 'viada', 'bicha', 'traveco', 'sapatao', 'baitola', 'boiola',
  'corno', 'corna', 'chifrudo', 'otario', 'idiota', 'imbecil', 'retardado',
  'retardada', 'mongoloide', 'estupido', 'estupida', 'babaca', 'trouxa',
  'canalha', 'cretino', 'cretina', 'tapado', 'tapada', 'nojento', 'nojenta',
  'crioulo', 'nazista', 'suicidio', 'suicida',
  // EN
  'fuck', 'fucking', 'fucker', 'motherfucker', 'shit', 'bullshit', 'asshole',
  'bitch', 'whore', 'slut', 'cunt', 'bastard', 'dick', 'cock', 'pussy',
  'penis', 'vagina', 'porn', 'blowjob', 'handjob', 'boobs', 'tits', 'cum',
  'jizz', 'wank', 'wanker', 'prick', 'douchebag', 'jackass', 'dumbass',
  'piss', 'anal', 'nigger', 'nigga', 'faggot', 'retard', 'retarded', 'kike',
  'spic', 'chink', 'wetback', 'tranny', 'dyke', 'nude',
];
// Só palavra inteira (curtos demais p/ substring sem falso positivo).
const FILTER_EXACT_ONLY = new Set(['cu', 'ass', 'fag', 'pauzinho']);
const LEET_MAP = { '0': 'o', '1': 'i', '3': 'e', '4': 'a', '5': 's', '7': 't',
                   '@': 'a', '$': 's', '!': 'i', '|': 'i', '+': 't', '€': 'e' };
function normalizeForFilter(text) {
  return String(text || '').toLowerCase()
    .normalize('NFD').replace(/[\u0300-\u036f]/g, '')
    .split('').map(ch => LEET_MAP[ch] || ch).join('');
}
const collapseRepeats = w => w.replace(/(.)\1+/g, '$1');
const FILTER_SET = new Set(FILTER_WORDS.map(collapseRepeats));
const FILTER_SUBSTR = [...FILTER_SET].filter(w => w.length >= 4);
function isFilteredText(text) {
  const norm = normalizeForFilter(text);
  const tokens = norm.split(/[^a-z]+/).filter(Boolean);
  for (const tok of tokens) {
    if (FILTER_WHITELIST.has(tok)) continue;
    const collapsed = collapseRepeats(tok);
    const singular = collapsed.endsWith('s') ? collapsed.slice(0, -1) : collapsed;
    if (FILTER_SET.has(collapsed) || FILTER_SET.has(singular) ||
        FILTER_EXACT_ONLY.has(collapsed) || FILTER_EXACT_ONLY.has(singular)) return true;
    // composto colado (filhodaputa, putamaster): substring de termo >= 4
    for (const bad of FILTER_SUBSTR) if (collapsed.includes(bad)) return true;
  }
  // separadores entre letras (p u t a, p.u.t.a, p-u-t-a): junta tudo,
  // removendo antes as palavras da whitelist p/ não criar falso positivo
  // (computador contém "puta"; escuta/disputa/reputacao idem).
  let joined = tokens.join('');
  for (const ok of FILTER_WHITELIST) {
    if (ok.length >= 4 && joined.includes(ok)) joined = joined.split(ok).join('');
  }
  const joinedCollapsed = collapseRepeats(joined);
  for (const bad of FILTER_SUBSTR) if (joinedCollapsed.includes(bad)) return true;
  return false;
}

// Aparência: só valores no formato que o cliente usa (cor #rrggbb + ids).
// Campo ausente/inválido NÃO inventa equipamento: mantém o anterior (ou ''
// = ausente, e quem renderiza decide o padrão visual).
// v16: campos curtos novos da presença do cliente — g (gênero), fc (rosto),
// om (modelo da roupa), pm (calça), pc (cor da calça #rrggbb), bm (calçado),
// ac (acessório). Whitelists = APPEARANCE_OPTS do cliente. Ausente/inválido
// mantém o anterior (cliente antigo continua funcionando, sem inventar).
const APPEARANCE_WHITELISTS = {
  g: new Set(['neutro', 'masc', 'fem']),
  fc: new Set(['padrao', 'alegre', 'serio', 'determinado', 'sonolento', 'sardas']),
  om: new Set(['explorador', 'jaqueta', 'camiseta', 'casaco', 'mergulhador_civil']),
  pm: new Set(['classica', 'cargo', 'bermuda', 'mergulho']),
  bm: new Set(['bota', 'tenis', 'sandalia', 'galocha']),
  ac: new Set(['nenhum', 'oculos', 'brinco', 'cachecol', 'luvas', 'colar']),
};
function cleanAppearance(a, prev) {
  const out = prev ? { ...prev }
    : { o: '', sk: '', ha: '', ht: '', hs: '', g: '', fc: '', om: '', pm: '', pc: '', bm: '', ac: '' };
  for (const k of ['g', 'fc', 'om', 'pm', 'pc', 'bm', 'ac']) {
    if (out[k] === undefined) out[k] = '';   // snapshot antigo sem os campos
  }
  if (a && typeof a === 'object' && !Array.isArray(a)) {
    if (typeof a.o === 'string' && /^#[0-9a-fA-F]{6}$/.test(a.o)) out.o = a.o;
    else if (a.o === '') out.o = '';
    if (typeof a.pc === 'string' && /^#[0-9a-fA-F]{6}$/.test(a.pc)) out.pc = a.pc;
    else if (a.pc === '') out.pc = '';
    for (const k of ['sk', 'ha', 'ht', 'hs']) {
      const v = cleanIdStr(a[k], 32);
      if (v !== null) out[k] = v;
    }
    for (const k of Object.keys(APPEARANCE_WHITELISTS)) {
      if (typeof a[k] === 'string' && APPEARANCE_WHITELISTS[k].has(a[k])) out[k] = a[k];
      else if (a[k] === '') out[k] = '';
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
    this.trades = new Map();       // tid -> troca escrow (pending/active/committed/aborted)
    this.tradeAudit = [];          // commits p/ auditoria em memória (teto 500)
    const gb0 = ghostBagScheduleAt(now());
    this.ghostBagKey = gb0.cycle + ':' + (gb0.active ? 1 : 0);
    this.nextWorldBroadcastAt = now() + CFG.worldBroadcastSec * 1000;
    this.lastTickAt = now();
    this.creature = null;              // criatura itinerante autoritativa (v17.1)
    this.coopMechs = new Map();        // siteId -> Map(mech -> {pid, at})
    this.coopUnlocks = new Map();      // siteId -> último unlockId (anti-duplicado)
    tickCreature(this, now(), 0);      // criatura já existe p/ o welcome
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
      // Bolsa Fantasma (autoridade): mesma agenda determinística do cliente;
      // presente no welcome e em todo world, ativa ou não.
      ghostBag: ghostBagScheduleAt(now()),
      creature: creatureSnapshot(this), // v17.1: criatura compartilhada autoritativa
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
      x = Math.round(clamp(near.x + Math.cos(ang) * 260, -(WORLD_HALF - 400), WORLD_HALF - 400));
      y = Math.round(clamp(near.y + Math.sin(ang) * 260, -(WORLD_HALF - 400), WORLD_HALF - 400));
      ok = ANCHORS.every(a => Math.hypot(x - a.x, y - a.y) > a.radius + 170);
    }
  }
  for (let i = 0; i < 60 && !ok; i++) {
    const ang = Math.random() * Math.PI * 2;
    const dist = rand(800, 4600);
    x = Math.round(clamp(Math.cos(ang) * dist, -(WORLD_HALF - 400), WORLD_HALF - 400));
    y = Math.round(clamp(Math.sin(ang) * dist, -(WORLD_HALF - 400), WORLD_HALF - 400));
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
  // Bolsa Fantasma: transição ativa/inativa (ou troca de ciclo) avisa já,
  // sem esperar o world periódico de 2s.
  const gb = ghostBagScheduleAt(t);
  const gbKey = gb.cycle + ':' + (gb.active ? 1 : 0);
  if (gbKey !== room.ghostBagKey) {
    room.ghostBagKey = gbKey;
    if (room.players.size > 0) room.broadcastWorld();
  }
  // Morte neon (validação do servidor): jogador em Vertigo dentro da poça
  // ativa por >1,5s seguidos recebe neon-death — 1x por entrada na poça
  // (sair da poça rearma). O cliente já mata local na hora; isto é a
  // confirmação da autoridade p/ quem o cliente não matou (ex.: dessync).
  for (const p of room.players.values()) {
    const inside = gb.active && p.vertigo === 1 && p.hasState && !p.stale &&
      Math.hypot(p.x - gb.x, p.y - gb.y) < gb.r;
    if (!inside) { p.neonSince = 0; p.neonSent = false; continue; }
    if (!p.neonSince) p.neonSince = t;
    else if (!p.neonSent && t - p.neonSince > 1500) {
      p.neonSent = true;
      if (p.conn && !p.conn.closed) {
        p.conn.send({ t: 'event', kind: 'neon-death',
                      eid: 'srv-' + crypto.randomBytes(6).toString('hex'),
                      from: 'server', serverTs: t,
                      ghostBag: { cycle: gb.cycle, chamber: gb.chamber } });
      }
    }
  }
  tickCreature(room, t, dtSec); // v17.1: criatura compartilhada da sala
  tickTrades(room, t);   // timeouts de troca + limpeza de registros velhos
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
//   visual:     appearance {o,sk,ha,ht,hs,g,fc,om,pm,pc,bm,ac}, lantern/lt,
 //               rod, lastRod, rodState,
//               bobber [x,y]|null, boat, moving 0/1, diving 0/1,
//               suit (''|cold|thermal|omni), mask/tank (1..9|null)
//   sessão:     seq, stale, presence ('online'|'reconnecting'), graceUntil,
//               joinedAt, lastSeen
function playerSnapshot(p) {
  return {
    pid: p.pid, sessionId: p.sessionId, cid: p.cid, name: p.name, level: p.level,
    appearance: { ...p.appearance },
    rod: p.rod, lastRod: p.lastRod, boat: p.boat,
    lantern: p.lantern, lt: p.lantern,   // lt = nome curto da presença do cliente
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
  if (typeof msg.name === 'string' && msg.name.trim()) {
    const wanted = cleanStr(msg.name, 24, p.name);
    if (isFilteredText(wanted)) {
      // nome barrado pelo filtro: vira 'Pescador' p/ todo mundo e o dono é
      // avisado (name-filtered) 1x por nome tentado — state repete o nome
      // toda hora e não pode virar spam de erro.
      p.name = 'Pescador';
      if (p.filteredName !== wanted) {
        p.filteredName = wanted;
        p.nameErrorPending = true;
      }
    } else {
      p.name = wanted;
      p.filteredName = null;
    }
  }
  const lv = cleanLevel(msg.level); if (lv !== null) p.level = lv;
  if (msg.appearance) p.appearance = cleanAppearance(msg.appearance, p.appearance);
  const rod = cleanIdStr(msg.rod, 32); if (rod !== null) p.rod = rod;
  const lrod = cleanIdStr(msg.lastRod, 32); if (lrod !== null) p.lastRod = lrod;
  if (msg.boat === null || msg.boat === '') p.boat = null;
  else { const bt = cleanIdStr(msg.boat, 32); if (bt) p.boat = bt; }
  if (typeof msg.suit === 'string') p.suit = SUITS.has(msg.suit) ? msg.suit : '';
  const mk = cleanGear(msg.mask); if (mk !== null) p.mask = mk;
  const tk = cleanGear(msg.tank); if (tk !== null) p.tank = tk;
  // lamparina segurada em Vertigo: cliente manda `lantern` no state (e `lt`
  // na presença broker); aceita os dois, id validado (lamp_*), '' limpa.
  const ltRaw = msg.lantern !== undefined ? msg.lantern : msg.lt;
  const lt = cleanIdStr(ltRaw, 32);
  if (lt !== null) p.lantern = lt;
}
// Entrega o aviso de nome filtrado quando há conexão (hello/state).
function flushNameError(conn, p) {
  if (!p.nameErrorPending || !conn || conn.closed) return;
  p.nameErrorPending = false;
  conn.sendError('name-filtered',
    'Esse nome não é permitido aqui; você aparece como "Pescador" até trocar o nome.');
}
function newPlayer(pid, msg, conn) {
  const p = {
    pid,
    sessionId: cleanSessionId(msg.sessionId, pid),
    cid: conn ? conn.cid : '',
    name: '', level: null,
    appearance: cleanAppearance(null),
    rod: '', lastRod: '', boat: null, lantern: '',
    filteredName: null, nameErrorPending: false,
    neonSince: 0, neonSent: false,
    x: 0, y: 0, vx: 0, vy: 0, dir: '', state: '',
    vertigo: 0, inBoat: 0, angle: 0, boatSpeed: 0, rodState: '', bobber: null,
    moving: 0, diving: 0, teleport: 0, suit: '', mask: null, tank: null,
    seq: -1, hasState: false, jumpFree: true, lastStateAt: 0,
    stale: false, graceUntil: null, conn: null,
    joinedAt: now(), lastSeen: now(),
    takeoverStamps: [],
    rate: { state: [], chat: [], event: [], aurora: [], test: [], tradeReq: [] },
  };
  applyIdentityFields(p, msg);
  return p;
}
function removePlayer(room, p, announce) {
  if (!room.players.has(p.pid)) return;
  abortTradeOf(room, p.pid, 'disconnect');   // troca não sobrevive à saída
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
  abortTradeOf(room, p.pid, 'disconnect');        // troca cancela na queda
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
    flushNameError(conn, existing);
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
  flushNameError(conn, p);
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
  flushNameError(conn, p);
}

function handleChat(conn, msg) {
  const p = conn.player, room = conn.room, t = now();
  const text = typeof msg.text === 'string'
    ? msg.text.replace(/[\u0000-\u001f\u007f]/g, '').trim().slice(0, 120) : '';
  if (!text) return;
  if (!rateOk(p.rate.chat, 3, 3000, t)) {
    return conn.sendError('rate-limited', 'Chat: no máximo 3 mensagens a cada 3 segundos.');
  }
  if (isFilteredText(text)) {
    // barrada pelo filtro: NÃO retransmite; só o remetente recebe o aviso.
    return conn.sendError('chat-filtered',
      'Mensagem bloqueada pelo filtro de linguagem da sala.');
  }
  const mid = typeof msg.mid === 'string' && /^[A-Za-z0-9_-]{1,64}$/.test(msg.mid)
    ? msg.mid : 'm-' + crypto.randomBytes(6).toString('hex');
  // Eco para TODOS, inclusive o remetente (confirmação; deduplique por mid).
  room.broadcast({ t: 'chat', from: p.pid, sessionId: p.sessionId, name: p.name, text, mid, serverTs: t });
}


// ------------------------------------------------------- trocas (escrow)
// Protocolo de troca com o SERVIDOR guardando o estado (escrow de mensagens):
//   trade-req (to, tid)      cria pending (60s); entregue ao destinatário
//   trade-accept             destinatário aceita -> active (180s), trade-state p/ os dois
//   trade-decline            destinatário recusa pending -> trade-abort
//   trade-offer (items)      oferta validada guardada, version++, confirmações
//                            dos DOIS zeradas, trade-state p/ os dois
//   trade-confirm (version)  confirma a versão atual; os dois na mesma
//                            versão -> commit atômico (trade-commit p/ cada
//                            um com give/get invertidos, commitId estável)
//   trade-cancel             qualquer lado cancela -> trade-abort
// Desconexão/saída/timeout abortam. Uma troca (pending/active) por jogador.
// VARAS NUNCA são negociáveis: kind 'rod' (ou desconhecido) rejeita a oferta
// inteira aqui no servidor, não importa o que o cliente mostre.
// Limite honesto: save/inventário vivem no cliente, então o servidor valida
// FORMATO/limites e garante atomicidade/idempotência/auditoria das
// mensagens — ele não prova criptograficamente que o jogador possui o item.
// Quem aplica remoção/adição no inventário é o cliente, só no trade-commit
// (e deve deduplicar pelo commitId).
const TRADE_KINDS = new Set(['fish', 'material', 'lantern', 'potion', 'bait', 'treasureMap']);
const TRADE_MAX_ITEMS = 8;
function sanitizeTradeItems(rawItems) {
  // retorna {items} saneados ou {error: code, message}
  if (!Array.isArray(rawItems)) {
    return { error: 'invalid-event', message: 'trade-offer: items deve ser uma lista.' };
  }
  if (rawItems.length > TRADE_MAX_ITEMS) {
    return { error: 'invalid-event', message: `trade-offer: no máximo ${TRADE_MAX_ITEMS} itens por oferta.` };
  }
  const items = [];
  const seenUids = new Set();
  const stackAt = new Map();   // kind:id -> item empilhável (material/poção/isca)
  for (const raw of rawItems) {
    if (!raw || typeof raw !== 'object' || Array.isArray(raw)) {
      return { error: 'invalid-event', message: 'trade-offer: item inválido.' };
    }
    const kind = typeof raw.kind === 'string' ? raw.kind : '';
    if (!TRADE_KINDS.has(kind)) {
      // inclui kind 'rod': vara nunca entra em troca (imposto no servidor)
      return { error: 'trade-item-forbidden',
               message: `Item do tipo '${kind || '(sem kind)'}' não é negociável. Varas nunca podem ser trocadas.` };
    }
    const id = cleanIdStr(raw.id, 48);
    if (!id) return { error: 'invalid-event', message: 'trade-offer: item sem id válido.' };
    let uid = null;
    if (raw.uid !== undefined && raw.uid !== null && raw.uid !== '') {
      if (typeof raw.uid !== 'string' || !/^[A-Za-z0-9_-]{1,64}$/.test(raw.uid)) {
        return { error: 'invalid-event', message: 'trade-offer: uid inválido.' };
      }
      uid = raw.uid;
      if (seenUids.has(uid)) {
        return { error: 'invalid-event', message: 'trade-offer: mesmo item (uid) duas vezes na oferta.' };
      }
      seenUids.add(uid);
    }
    const dataIn = (raw.data && typeof raw.data === 'object' && !Array.isArray(raw.data))
      ? raw.data : {};
    const stackable = kind === 'material' || kind === 'potion' || kind === 'bait';
    let qty = 1;
    if (stackable) {
      qty = Number(raw.qty === undefined ? 1 : raw.qty);
      if (!Number.isInteger(qty) || qty < 1 || qty > 999) {
        return { error: 'invalid-event', message: 'trade-offer: qty deve ser inteiro de 1 a 999.' };
      }
    }
    const item = { kind, id, qty };
    if (uid) item.uid = uid;
    if (kind === 'fish') {
      const fishId = cleanIdStr(dataIn.fishId, 48) || id;
      const name = cleanStr(typeof dataIn.name === 'string' ? dataIn.name : '', 80, '');
      const rarity = cleanIdStr(dataIn.rarity, 32) || '';
      const mutation = cleanStr(typeof dataIn.mutation === 'string' ? dataIn.mutation : '', 48, '');
      const weight = Number(dataIn.weight);
      const value = Number(dataIn.value);
      item.data = { fishId, name, rarity, mutation,
        weight: Number.isFinite(weight) ? Math.round(clamp(weight, 0, 100000) * 10) / 10 : 0,
        value: Number.isFinite(value) ? Math.round(clamp(value, 0, 100000000)) : 0 };
      if (uid) item.data.uid = uid;
      // label regenerado dos dados saneados (nunca o texto livre do cliente)
      item.label = ((mutation ? mutation + ' ' : '') + (name || fishId) +
        (item.data.weight ? ' ' + item.data.weight + 'kg' : '')).slice(0, 120);
    } else if (kind === 'lantern') {
      if (!/^lamp_[a-z0-9_]{1,40}$/.test(id)) {
        return { error: 'invalid-event', message: 'trade-offer: lamparina inválida.' };
      }
      item.label = cleanLabel(raw.label, id);
    } else if (kind === 'treasureMap') {
      const tierRaw = dataIn.tier !== undefined ? dataIn.tier : raw.tier;
      const tier = Math.floor(Number(tierRaw));
      if (!Number.isInteger(tier) || tier < 1 || tier > 5) {
        return { error: 'invalid-event', message: 'trade-offer: mapa do tesouro precisa de tier 1-5.' };
      }
      item.data = { tier };
      item.label = 'Mapa do Tesouro Nv' + tier;
    } else {
      item.label = cleanLabel(raw.label, id);
    }
    if (stackable) {
      const key = kind + ':' + id;
      const prev = stackAt.get(key);
      if (prev) {
        prev.qty += qty;
        if (prev.qty > 999) {
          return { error: 'invalid-event', message: 'trade-offer: qty total acima de 999.' };
        }
        continue;
      }
      stackAt.set(key, item);
    }
    items.push(item);
  }
  return { items };
}
function cleanLabel(label, fallback) {
  const s = cleanStr(typeof label === 'string' ? label : '', 80, '');
  return (s && !isFilteredText(s)) ? s : fallback;
}
function tradeOfPid(room, pid) {
  for (const tr of room.trades.values()) {
    if ((tr.status === 'pending' || tr.status === 'active') &&
        (tr.a === pid || tr.b === pid)) return tr;
  }
  return null;
}
function sendToPid(room, pid, obj) {
  const pl = room.players.get(pid);
  if (pl && pl.conn && !pl.conn.closed) pl.conn.send(obj);
}
function tradeStateMsg(tr, forPid) {
  return { t: 'event', kind: 'trade-state',
           eid: 'srv-' + crypto.randomBytes(6).toString('hex'),
           from: 'server', serverTs: now(), tid: tr.tid, status: tr.status,
           a: tr.a, b: tr.b, peer: forPid === tr.a ? tr.b : tr.a,
           offers: { [tr.a]: tr.offers[tr.a], [tr.b]: tr.offers[tr.b] },
           confirmed: { [tr.a]: !!tr.confirmed[tr.a], [tr.b]: !!tr.confirmed[tr.b] },
           version: tr.version, expiresAt: tr.expiresAt };
}
function broadcastTradeState(room, tr) {
  sendToPid(room, tr.a, tradeStateMsg(tr, tr.a));
  sendToPid(room, tr.b, tradeStateMsg(tr, tr.b));
}
function abortTrade(room, tr, reason) {
  if (tr.status !== 'pending' && tr.status !== 'active') return;
  tr.status = 'aborted';
  tr.abortReason = reason;
  tr.closedAt = now();
  const msg = { t: 'event', kind: 'trade-abort',
                eid: 'srv-' + crypto.randomBytes(6).toString('hex'),
                from: 'server', serverTs: now(), tid: tr.tid, reason };
  sendToPid(room, tr.a, msg);
  sendToPid(room, tr.b, msg);
}
function abortTradeOf(room, pid, reason) {
  const tr = tradeOfPid(room, pid);
  if (tr) abortTrade(room, tr, reason);
}
function commitTrade(room, tr) {
  tr.status = 'committed';
  tr.committedAt = now();
  // commitId estável derivado de tid+versão+par: duplicar o confirm depois
  // devolve o MESMO commit (idempotência), nunca um segundo.
  tr.commitId = tr.tid + '-' + tr.version + '-' +
    crypto.createHash('sha256')
      .update(tr.tid + ':' + tr.version + ':' + tr.a + ':' + tr.b)
      .digest('hex').slice(0, 16);
  room.tradeAudit.push({ tid: tr.tid, commitId: tr.commitId, a: tr.a, b: tr.b,
                         version: tr.version, at: tr.committedAt,
                         giveA: tr.offers[tr.a], giveB: tr.offers[tr.b] });
  if (room.tradeAudit.length > 500) {
    room.tradeAudit.splice(0, room.tradeAudit.length - 500);
  }
  console.log(`[sala ${room.id}] troca commit ${tr.commitId} ` +
    `${tr.a}(${tr.offers[tr.a].length} itens) <-> ${tr.b}(${tr.offers[tr.b].length} itens) v${tr.version}`);
  sendTradeCommit(room, tr, tr.a);
  sendTradeCommit(room, tr, tr.b);
}
function sendTradeCommit(room, tr, forPid) {
  const other = forPid === tr.a ? tr.b : tr.a;
  sendToPid(room, forPid, {
    t: 'event', kind: 'trade-commit',
    eid: 'srv-' + crypto.randomBytes(6).toString('hex'),
    from: 'server', serverTs: now(), tid: tr.tid, commitId: tr.commitId,
    version: tr.version, peer: other,
    give: tr.offers[forPid], get: tr.offers[other],
  });
}
function tickTrades(room, t) {
  for (const tr of [...room.trades.values()]) {
    if ((tr.status === 'pending' || tr.status === 'active') && t >= tr.expiresAt) {
      abortTrade(room, tr, 'timeout');
    } else if (tr.status === 'committed' &&
               t - tr.committedAt >= CFG.tradeCommitKeepSec * 1000) {
      room.trades.delete(tr.tid);   // janela de idempotência encerrada
    } else if (tr.status === 'aborted' && t - (tr.closedAt || 0) >= 60000) {
      room.trades.delete(tr.tid);
    }
  }
}
function handleTradeEvent(conn, msg, kind, eid) {
  const p = conn.player, room = conn.room, t = now();
  const to = typeof msg.to === 'string' ? msg.to : '';
  const tid = typeof msg.tid === 'string' ? msg.tid : '';
  if (!PID_RE.test(to) || !/^[A-Za-z0-9_-]{1,64}$/.test(tid)) {
    return conn.sendError('invalid-event', 'trade-*: precisa de `to` (pid/sessionId do destinatário) e `tid` válidos.');
  }
  const target = room.players.get(to) ||
    [...room.players.values()].find(pl => pl.sessionId === to);
  if (!target) return conn.sendError('player-not-found', 'Destinatário da troca não está na sala.');
  if (target.pid === p.pid) return conn.sendError('invalid-event', 'trade-*: destinatário é você mesmo.');
  const forward = () => {   // compat: evento direcionado como nas versões anteriores
    if (target.conn && !target.conn.closed) {
      target.conn.send({ t: 'event', kind, eid, from: p.pid,
                         fromSessionId: p.sessionId, name: p.name,
                         serverTs: t, to, tid });
    }
  };
  let tr = room.trades.get(tid);

  if (kind === 'trade-req') {
    if (tr && (tr.status === 'pending' || tr.status === 'active')) {
      if (tr.a === p.pid && tr.b === target.pid) {
        forward();   // req duplicado (retry): reentrega, sem criar outra
        if (tr.status === 'active') conn.send(tradeStateMsg(tr, p.pid));
        return;
      }
      return conn.sendError('trade-busy', 'Esse tid já está em uso numa outra troca.');
    }
    if (!rateOk(p.rate.tradeReq, 10, 60000, t)) {
      return conn.sendError('rate-limited', 'Trocas: pedidos demais seguidos; aguarde um pouco.');
    }
    if (tradeOfPid(room, p.pid) || tradeOfPid(room, target.pid)) {
      return conn.sendError('trade-busy', 'Você ou o outro jogador já está numa troca.');
    }
    if (!target.conn || target.conn.closed || target.stale) {
      return conn.sendError('player-unavailable', 'Destinatário está reconectando; tente a troca de novo quando ele voltar.');
    }
    tr = { tid, a: p.pid, b: target.pid, status: 'pending',
           offers: { [p.pid]: [], [target.pid]: [] },
           confirmed: { [p.pid]: false, [target.pid]: false },
           version: 0, createdAt: t,
           expiresAt: t + CFG.tradeReqTimeoutSec * 1000,
           commitId: null, committedAt: 0, closedAt: 0 };
    room.trades.set(tid, tr);   // substitui registro abortado/commitado velho
    forward();
    return;
  }

  // demais kinds exigem a troca existente entre exatamente este par
  if (!tr || !((tr.a === p.pid && tr.b === target.pid) ||
               (tr.b === p.pid && tr.a === target.pid))) {
    return conn.sendError('trade-not-found', 'Troca não encontrada (tid/par não batem).');
  }
  if (tr.status === 'committed') {
    if (kind === 'trade-confirm') { sendTradeCommit(room, tr, p.pid); return; }
    return conn.sendError('trade-closed', 'Essa troca já foi concluída.');
  }
  if (tr.status === 'aborted') {
    return conn.sendError('trade-closed', 'Essa troca foi cancelada.');
  }

  if (kind === 'trade-accept') {
    if (tr.status !== 'pending' || tr.b !== p.pid) {
      return conn.sendError('trade-not-active', 'Só o destinatário aceita um pedido pendente.');
    }
    tr.status = 'active';
    tr.expiresAt = t + CFG.tradeTimeoutSec * 1000;
    forward();
    broadcastTradeState(room, tr);
    return;
  }
  if (kind === 'trade-decline') {
    if (tr.status !== 'pending' || tr.b !== p.pid) {
      return conn.sendError('trade-not-active', 'Só o destinatário recusa um pedido pendente.');
    }
    forward();
    abortTrade(room, tr, 'declined');
    return;
  }
  if (kind === 'trade-cancel') {
    forward();
    abortTrade(room, tr, 'cancelled');
    return;
  }
  if (tr.status !== 'active') {
    return conn.sendError('trade-not-active', 'A troca ainda não foi aceita.');
  }
  if (kind === 'trade-offer') {
    // itens em msg.items (protocolo v16); aceita também offer como lista,
    // offer.items, e o formato antigo de 1 peixe {uid, fishId, label}.
    let rawItems = null;
    if (Array.isArray(msg.items)) rawItems = msg.items;
    else if (Array.isArray(msg.offer)) rawItems = msg.offer;
    else if (msg.offer && Array.isArray(msg.offer.items)) rawItems = msg.offer.items;
    else if (msg.offer && typeof msg.offer === 'object') {
      rawItems = [{ kind: 'fish', id: msg.offer.fishId, uid: msg.offer.uid,
                    label: msg.offer.label,
                    data: { fishId: msg.offer.fishId, name: msg.offer.label } }];
    }
    const res = sanitizeTradeItems(rawItems);
    if (res.error) return conn.sendError(res.error, res.message);
    tr.offers[p.pid] = res.items;
    tr.version++;
    tr.confirmed[tr.a] = false;   // oferta mudou: ninguém confirmou ISTO
    tr.confirmed[tr.b] = false;
    broadcastTradeState(room, tr);
    return;
  }
  if (kind === 'trade-confirm') {
    if (msg.version !== undefined && Number(msg.version) !== tr.version) {
      conn.sendError('trade-version-mismatch',
        'A oferta mudou desde a sua confirmação; confira a oferta atual e confirme de novo.');
      conn.send(tradeStateMsg(tr, p.pid));
      return;
    }
    tr.confirmed[p.pid] = true;
    if (tr.confirmed[tr.a] && tr.confirmed[tr.b]) commitTrade(room, tr);
    else broadcastTradeState(room, tr);
    return;
  }
  return conn.sendError('unknown-event', `Evento desconhecido: ${kind}`);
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
  // Trocas têm idempotência própria (tid/versão/commit): não passam pelo
  // dedupe genérico por eid — um confirm repetido após o commit precisa
  // receber o mesmo trade-commit de volta, não silêncio.
  if (kind.startsWith('trade-')) return handleTradeEvent(conn, msg, kind, eid);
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
  if (kind === 'coop-mech') {
    const site = COOP_SITES.find(x => x.id === msg.siteId);
    const mech = Number(msg.mech);
    if (!site || (mech !== 0 && mech !== 1)) {
      return conn.sendError('invalid-event', 'coop-mech: siteId cooperativo e mech 0/1 obrigatórios.');
    }
    const pos = coopMechPos(site, mech);
    if (!pos || !p.hasState || p.vertigo === 1 || p.stale ||
        Math.hypot(p.x - pos.x, p.y - pos.y) > 280) {
      return conn.sendError('coop-too-far',
        'Mecanismo cooperativo: aproxime-se dele de verdade para ativar (posição conferida pelo servidor).');
    }
    room.markSeen(dedupeKey);
    if (!room.coopMechs.has(site.id)) room.coopMechs.set(site.id, new Map());
    const mechs = room.coopMechs.get(site.id);
    mechs.set(mech, { pid: p.pid, at: t });
    const other = mechs.get(1 - mech);
    if (other && other.pid !== p.pid && t - other.at <= 20000) {
      mechs.clear();
      const unlockId = 'coop-' + site.id + '-' + crypto.randomBytes(6).toString('hex');
      room.coopUnlocks.set(site.id, unlockId);
      room.broadcast({ t: 'event', kind: 'coop-unlock',
        eid: 'srv-' + crypto.randomBytes(6).toString('hex'),
        from: 'server', serverTs: t, siteId: site.id, unlockId,
        players: [other.pid, p.pid] });
      console.log(`[sala ${room.id}] coop desbloqueado ${site.id} por ${other.pid} + ${p.pid}`);
    } else {
      conn.send({ t: 'event', kind: 'coop-mech-ack',
        eid: 'srv-' + crypto.randomBytes(6).toString('hex'),
        from: 'server', serverTs: t, siteId: site.id, mech, windowMs: 20000 });
    }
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
    const fid = cleanIdStr(msg.fishId, 48); if (fid) data.fishId = fid;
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
    // Serpente Anciã de Vertigo: só existe na água neon da Bolsa Fantasma.
    // O cliente anuncia pelo nome (fish) e/ou fishId; fora da janela ativa
    // o servidor recusa — não retransmite e NÃO conta na meta.
    const fishNorm = normalizeForFilter(data.fish || '');
    const isSerpente = data.fishId === 'serpente_ancia' ||
      fishNorm.includes('serpente ancia');
    if (isSerpente && !ghostBagScheduleAt(t).active) {
      return conn.sendError('serpente-invalid',
        'A Serpente Anciã só pode ser capturada com a Bolsa Fantasma ativa.');
    }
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
  return conn.sendError('unknown-event', `Evento desconhecido: ${kind}`);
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

module.exports = { createServer, rooms, CFG, VERSION, originAllowed, ALLOWED_ORIGINS,
                   ghostBagScheduleAt, isFilteredText, sanitizeTradeItems,
                   creatureScheduleAt, creatureSnapshot, coopMechPos, COOP_SITES, CREATURE_DEFS };
