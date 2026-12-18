'use strict';
/*
 * Ocean Odyssey — servidor autoritativo multiplayer (v18.4.4)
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
const https = require('https');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const VERSION = '18.4.4';
const REQUIRED_CLIENT_VERSION = '18.4.4';

// ------------------------------------------------------------------ config
function envNum(name, def) {
  const v = Number(process.env[name]);
  return Number.isFinite(v) && process.env[name] !== undefined && process.env[name] !== '' ? v : def;
}
const CFG = {
  port: envNum('PORT', 8080),
  host: process.env.HOST || '0.0.0.0',
  maxPayload: envNum('OO_MAX_PAYLOAD_KB', 256) * 1024, // v18: import de perfil pode passar de 64KB
  graceSec: envNum('OO_GRACE_SEC', 20),        // reconexão sem player-leave
  roomTtlSec: envNum('OO_ROOM_TTL_SEC', 60),   // sala vazia removida após isso
  maxPlayersPerRoom: envNum('OO_MAX_PLAYERS_PER_ROOM', 32),
  startTod: envNum('OO_START_TOD', 8.0),       // hora inicial do mundo (0–24)
  todRate: envNum('OO_TOD_RATE', 0.045),       // horas de jogo por segundo real (24h ≈ 533s)
  weatherMinSec: envNum('OO_WEATHER_MIN_SEC', 110),
  startWeather: process.env.OO_START_WEATHER || '', // testes/ops: clima inicial da sala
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
  // v17.2 segurança/persistência
  tokenGraceSec: envNum('OO_TOKEN_GRACE_SEC', 60),
  catchMinIntervalMs: envNum('OO_CATCH_MIN_INTERVAL_MS', 1500),
  catchMaxPerMinute: envNum('OO_CATCH_MAX_PER_MINUTE', 20),
  stateSaveSec: envNum('OO_STATE_SAVE_SEC', 15),
  stateWebhookUrl: process.env.OO_STATE_WEBHOOK_URL || '',
  stateWebhookSecret: process.env.OO_STATE_WEBHOOK_SECRET || '',
  // v18.1: restore externo (GET) no boot + lock de instância única
  stateRestoreUrl: process.env.OO_STATE_RESTORE_URL || '',
  stateRestoreTimeoutMs: envNum('OO_STATE_RESTORE_TIMEOUT_MS', 8000),
  allowMulti: process.env.OO_ALLOW_MULTI === '1',
  lockStaleSec: envNum('OO_LOCK_STALE_SEC', 30),
  // SOMENTE TESTES (nunca produção): acelera o progresso da sessão de pesca
  catchSessionRateMult: Math.max(1, envNum('OO_CATCH_SESSION_RATE_MULT', 1)),
  // v18.1.1: janela da agenda de pesca revelada ao cliente (lookahead),
  // checkpoint de desafio, mínimo p/ line-break pré-determinado e retenção
  // de tickets terminais p/ catch-status/cancel idempotentes.
  catchScheduleWindowMs: Math.max(1500, envNum('OO_CATCH_SCHEDULE_WINDOW_MS', 3500)),
  catchChallengeEveryMs: Math.max(1000, envNum('OO_CATCH_CHALLENGE_EVERY_MS', 2000)),
  catchChallengeEchoMs: Math.max(1000, envNum('OO_CATCH_CHALLENGE_ECHO_MS', 3000)),
  lineBreakMinMs: Math.max(0, envNum('OO_LINEBREAK_MIN_MS', 300)),
  ticketKeepSec: Math.max(60, envNum('OO_TICKET_KEEP_SEC', 600)),
  restoredRoomTtlSec: envNum('OO_RESTORED_ROOM_TTL_SEC', 7 * 86400),
};
// OO_STATE_FILE: caminho do snapshot (padrão ./oo-state.json, relativo ao
// diretório de trabalho); 'off'/'0'/'false' desliga a persistência.
CFG.stateEnabled = !['off', '0', 'false'].includes(
  String(process.env.OO_STATE_FILE || '').toLowerCase());
CFG.statePathConfigured = CFG.stateEnabled &&
  process.env.OO_STATE_FILE !== undefined && process.env.OO_STATE_FILE !== '';
CFG.stateFile = path.resolve(CFG.statePathConfigured
  ? process.env.OO_STATE_FILE : './oo-state.json');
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

// ------------------------------------------- espécies (validação de captura)
// v17.2: tabela mínima das 218 espécies do cliente v17.1.2
// [id, nome, raridade, região, minKg, maxKg, valorBase, evento|null].
// Serve p/ validar captura/troca no servidor (espécie existe, raridade
// bate, kg/valor plausíveis, região/Vertigo/evento plausíveis).
// Se o cliente ganhar espécies novas, esta tabela precisa acompanhar —
// espécie desconhecida é REJEITADA (catch-rejected/unknown-species),
// nunca aceita em silêncio. Limite honesto: isto valida plausibilidade,
// não prova que a pescaria aconteceu (o minigame roda no cliente).
const SPECIES_ROWS = [
  ["fish_1","Bota Velha","Lixo","porto",1.0,3.0,14,null],["fish_2","Lata Enferrujada","Lixo","porto",0.5,2.0,12,null],
  ["fish_3","Sardinha Azul","Comum","porto",0.3,1.8,32,null],["fish_4","Manjuba Prateada","Comum","porto",0.2,1.2,28,null],
  ["fish_5","Robalo Costeiro","Comum","porto",1.5,8.5,50,null],["fish_6","Tainha Saltadora","Comum","porto",1.0,5.2,42,null],
  ["fish_7","Pargo Rosado","Incomum","porto",2.0,12.0,95,null],["fish_8","Linguado da Areia","Incomum","porto",1.2,7.5,86,null],
  ["fish_9","Garoupa do Cais","Raro","porto",5.0,28.0,210,null],["fish_10","Dourado do Porto","MuitoRaro","porto",8.0,36.0,410,null],
  ["fish_11","Peixe-Galo Real","Epico","porto",6.0,24.0,760,null],["fish_12","Guardião do Farol","Lendario","porto",35.0,140.0,1950,null],
  ["fish_13","Soberano da Baía Inicial","Mitico","porto",90.0,320.0,4500,null],["fish_14","Coco Flutuante","Lixo","palmeiras",1.0,3.0,16,null],
  ["fish_15","Peixe-Palhaço","Comum","palmeiras",0.2,0.9,38,null],["fish_16","Donzela Azul","Comum","palmeiras",0.1,0.7,34,null],
  ["fish_17","Peixe-Borboleta","Comum","palmeiras",0.3,1.4,40,null],["fish_18","Cirurgião-Patela","Incomum","palmeiras",0.6,2.8,100,null],
  ["fish_19","Peixe-Papagaio","Incomum","palmeiras",2.0,11.0,115,null],["fish_20","Barracuda Tropical","Raro","palmeiras",6.0,32.0,240,null],
  ["fish_21","Atum Dourado","Raro","palmeiras",18.0,95.0,280,null],["fish_22","Peixe-Espada","MuitoRaro","palmeiras",45.0,210.0,520,null],
  ["fish_23","Manta Tropical","Epico","palmeiras",120.0,480.0,940,null],["fish_24","Marlim Azul Imperial","Lendario","palmeiras",180.0,650.0,2250,null],
  ["fish_25","Fênix das Marés","Mitico","palmeiras",110.0,390.0,5100,null],["fish_26","Espírito do Coqueiral","Exotico","palmeiras",85.0,290.0,8600,null],
  ["fish_27","Concha Quebrada","Lixo","recife",0.2,1.0,16,null],["fish_28","Góbio Neon","Comum","recife",0.1,0.5,38,null],
  ["fish_29","Peixe-Mandarim","Comum","recife",0.2,0.8,45,null],["fish_30","Bodião Arco-Íris","Comum","recife",0.5,2.4,44,null],
  ["fish_31","Cavalo-Marinho Dourado","Incomum","recife",0.1,0.6,125,null],["fish_32","Peixe-Leão Listado","Incomum","recife",0.8,3.5,135,null],
  ["fish_33","Polvo Mímico","Raro","recife",2.5,14.0,265,null],["fish_34","Tubarão de Recife","Raro","recife",25.0,110.0,310,null],
  ["fish_35","Moreia Esmeralda","MuitoRaro","recife",8.0,34.0,550,null],["fish_36","Dragão-Folha Rubi","Epico","recife",1.5,6.0,1020,null],
  ["fish_37","Tartaruga Prismática","Lendario","recife",140.0,420.0,2450,null],["fish_38","Serpente de Coral Divina","Mitico","recife",95.0,310.0,5400,null],
  ["fish_39","Avatar dos Corais","Secreto","recife",220.0,780.0,15200,null],["fish_40","Tábua Podre","Lixo","naufragios",2.0,8.0,18,null],
  ["fish_41","Âncora Enferrujada","Lixo","naufragios",15.0,45.0,38,null],["fish_42","Caranguejo de Casco","Comum","naufragios",0.8,4.0,48,null],
  ["fish_43","Peixe-Pedra","Comum","naufragios",1.2,5.5,52,null],["fish_44","Congro Sombrio","Incomum","naufragios",4.0,22.0,118,null],
  ["fish_45","Baiacu Espinhoso","Incomum","naufragios",1.5,7.0,126,null],["fish_46","Tubarão-Martelo","Raro","naufragios",65.0,260.0,330,null],
  ["fish_47","Lula Corsária","MuitoRaro","naufragios",18.0,75.0,590,null],["fish_48","Enguia Elétrica do Porão","Epico","naufragios",22.0,88.0,1120,null],
  ["fish_49","Kraken Jovem","Lendario","naufragios",320.0,1200.0,2750,null],["fish_50","Galeão Vivo","Mitico","naufragios",800.0,2500.0,5900,null],
  ["fish_51","Capitão Amaldiçoado","Exotico","naufragios",140.0,460.0,9800,null],["fish_52","Tesouro Vivo de Barba-Negra","Secreto","naufragios",450.0,1500.0,16800,null],
  ["fish_53","Pedra-Pomes","Lixo","vulcanica",0.5,2.5,22,null],["fish_54","Sardinha de Cinzas","Comum","vulcanica",0.4,2.0,62,null],
  ["fish_55","Caranguejo de Basalto","Comum","vulcanica",1.5,6.5,68,null],["fish_56","Peixe-Brasa","Incomum","vulcanica",1.2,5.8,155,null],
  ["fish_57","Carpa Vulcânica","Incomum","vulcanica",3.0,14.0,170,null],["fish_58","Enguia Incandescente","Raro","vulcanica",9.0,42.0,380,null],
  ["fish_59","Peixe de Magma","MuitoRaro","vulcanica",25.0,110.0,720,null],["fish_60","Salamandra de Lava","Epico","vulcanica",40.0,165.0,1350,null],
  ["fish_61","Tubarão Obsidiana","Lendario","vulcanica",210.0,820.0,3100,null],["fish_62","Serpente Magmática","Mitico","vulcanica",480.0,1650.0,6700,null],
  ["fish_63","Fênix Abissal de Fogo","Exotico","vulcanica",350.0,1200.0,11200,null],["fish_64","Colosso de Magma","Exotico","vulcanica",950.0,3200.0,12500,null],
  ["fish_65","Coração do Vulcão","Secreto","vulcanica",1500.0,4800.0,19200,null],["fish_66","Bloco de Gelo Sujo","Lixo","glacial",3.0,10.0,22,null],
  ["fish_67","Arenque Ártico","Comum","glacial",0.4,2.2,60,null],["fish_68","Bacalhau Polar","Comum","glacial",3.0,18.0,68,null],
  ["fish_69","Truta Congelada","Incomum","glacial",2.2,11.0,155,null],["fish_70","Salmão Boreal","Incomum","glacial",4.5,22.0,170,null],
  ["fish_71","Peixe-Lobo Glacial","Raro","glacial",12.0,48.0,370,null],["fish_72","Peixe de Cristal Polar","MuitoRaro","glacial",8.0,34.0,710,null],
  ["fish_73","Narval Ártico","Epico","glacial",180.0,680.0,1390,null],["fish_74","Tubarão Branco Polar","Lendario","glacial",420.0,1550.0,3250,null],
  ["fish_75","Baleia Beluga Ancestral","Mitico","glacial",850.0,2800.0,6900,null],["fish_76","Serpente da Aurora Boreal","Exotico","glacial",520.0,1800.0,11600,null],
  ["fish_77","Titã de Permafrost","Exotico","glacial",1200.0,4100.0,12900,null],["fish_78","Imperador do Zero Absoluto","Secreto","glacial",1800.0,5500.0,19800,null],
  ["fish_79","Raiz Subaquática","Lixo","submersa",1.0,4.5,20,null],["fish_80","Tetra Esmeralda","Comum","submersa",0.1,0.6,56,null],
  ["fish_81","Bagre de Musgo","Comum","submersa",2.5,14.0,64,null],["fish_82","Acará Bandeira Selvagem","Incomum","submersa",0.4,2.0,142,null],
  ["fish_83","Piranha das Ruínas","Incomum","submersa",1.0,4.8,150,null],["fish_84","Pirarucu Esmeralda","Raro","submersa",45.0,190.0,360,null],
  ["fish_85","Peixe-Folha Ancião","MuitoRaro","submersa",4.0,16.0,640,null],["fish_86","Enguia das Raízes","Epico","submersa",28.0,115.0,1250,null],
  ["fish_87","Guardião Silvestre","Lendario","submersa",260.0,940.0,2950,null],["fish_88","Dragão Verde das Águas","Mitico","submersa",540.0,1850.0,6400,null],
  ["fish_89","Ninfa da Floresta Submersa","Exotico","submersa",95.0,320.0,10600,null],["fish_90","Hidra Botânica","Exotico","submersa",780.0,2600.0,12000,null],
  ["fish_91","Semente Primordial Viva","Secreto","submersa",600.0,2100.0,18200,null],["fish_92","Fragmento Opaco","Lixo","cristalina",0.5,2.0,24,null],
  ["fish_93","Tetra de Quartzo","Comum","cristalina",0.2,0.9,72,null],["fish_94","Peixe-Cego Albino","Comum","cristalina",0.5,2.5,68,null],
  ["fish_95","Carpa Ametista","Incomum","cristalina",2.5,12.0,180,null],["fish_96","Bagre Prismático","Incomum","cristalina",4.0,19.0,190,null],
  ["fish_97","Salamandra de Safira","Raro","cristalina",6.0,28.0,410,null],["fish_98","Peixe-Espelho Arcano","MuitoRaro","cristalina",14.0,58.0,780,null],
  ["fish_99","Enguia de Diamante","Epico","cristalina",32.0,130.0,1480,null],["fish_100","Golem Marinho de Cristal","Lendario","cristalina",380.0,1350.0,3400,null],
  ["fish_101","Dragão de Quartzo","Mitico","cristalina",620.0,2100.0,7200,null],["fish_102","Entidade Geométrica","Exotico","cristalina",280.0,950.0,12200,null],
  ["fish_103","Prisma Vivo","Exotico","cristalina",410.0,1400.0,12900,null],["fish_104","Núcleo Astral da Caverna","Secreto","cristalina",990.0,3400.0,21000,null],
  ["fish_105","Vela Rasgada","Lixo","tempestades",1.5,6.0,26,null],["fish_106","Cavala Tempestuosa","Comum","tempestades",1.0,4.5,76,null],
  ["fish_107","Peixe-Voador Elétrico","Comum","tempestades",0.8,3.5,80,null],["fish_108","Atum Trovão","Incomum","tempestades",22.0,105.0,195,null],
  ["fish_109","Arraia Voltaica","Incomum","tempestades",18.0,82.0,205,null],["fish_110","Tubarão-Tigre das Ondas","Raro","tempestades",140.0,520.0,440,null],
  ["fish_111","Peixe-Espada Relâmpago","MuitoRaro","tempestades",95.0,360.0,820,null],["fish_112","Leviatã da Tormenta","Epico","tempestades",450.0,1600.0,1620,null],
  ["fish_113","Serpente dos Raios","Lendario","tempestades",680.0,2300.0,3650,null],["fish_114","Pássaro-Trovão Marinho","Mitico","tempestades",520.0,1750.0,7500,null],
  ["fish_115","Ciclone Vivo","Exotico","tempestades",890.0,2900.0,13200,null],["fish_116","Senhor dos Furacões","Exotico","tempestades",1350.0,4400.0,14400,null],
  ["fish_117","Ira Primordial dos Céus","Secreto","tempestades",2100.0,6800.0,22500,null],["fish_118","Detrito Abissal","Lixo","abismo",1.0,4.0,28,null],
  ["fish_119","Peixe-Víbora","Comum","abismo",1.2,5.5,86,null],["fish_120","Peixe-Lanterna","Comum","abismo",0.8,3.8,90,null],
  ["fish_121","Peixe-Ogro","Incomum","abismo",3.5,16.0,220,null],["fish_122","Tubarão-Duende","Incomum","abismo",45.0,190.0,235,null],
  ["fish_123","Enguia das Sombras","Raro","abismo",28.0,120.0,480,null],["fish_124","Lula Vampira","MuitoRaro","abismo",35.0,145.0,900,null],
  ["fish_125","Peixe-Remo Gigante","Epico","abismo",240.0,880.0,1750,null],["fish_126","Leviatã Jovem","Lendario","abismo",820.0,2800.0,4000,null],
  ["fish_127","Serpente Abissal","Mitico","abismo",1250.0,4200.0,8100,null],["fish_128","Guardião do Vazio","Exotico","abismo",1650.0,5400.0,14000,null],
  ["fish_129","Lula Colossal do Abismo","Exotico","abismo",2200.0,7200.0,15400,null],["fish_130","Devorador do Abismo Eterno","Secreto","abismo",3200.0,9800.0,25000,null],
  ["fish_131","Ectoplasma Frio","Lixo","fantasma",0.2,1.0,30,null],["fish_132","Peixe-Esqueleto","Comum","fantasma",1.0,4.5,88,null],
  ["fish_133","Água-Viva Fantasma","Comum","fantasma",0.6,3.0,92,null],["fish_134","Carpa Espectral","Incomum","fantasma",3.0,14.0,225,null],
  ["fish_135","Raia Etérea","Incomum","fantasma",15.0,65.0,240,null],["fish_136","Tubarão Espectral","Raro","fantasma",120.0,450.0,500,null],
  ["fish_137","Banshee das Marés","MuitoRaro","fantasma",45.0,175.0,950,null],["fish_138","Dragão Ósseo Marinho","Epico","fantasma",360.0,1280.0,1820,null],
  ["fish_139","Fantasma das Marés","Lendario","fantasma",490.0,1680.0,4300,null],["fish_140","Baleia Fantasma Astral","Mitico","fantasma",1400.0,4600.0,8500,null],
  ["fish_141","Ceifador dos Mares","Exotico","fantasma",750.0,2500.0,14800,null],["fish_142","Espectro do Eclipse","Exotico","fantasma",920.0,3100.0,15900,null],
  ["fish_143","Alma Eterna do Oceano","Secreto","fantasma",1900.0,6200.0,26500,null],["fish_144","Relíquia Quebrada","Lixo","santuario",1.0,5.0,34,null],
  ["fish_145","Peixe-Sacerdote","Comum","santuario",1.5,7.0,100,null],["fish_146","Carpa Imperial Dourada","Comum","santuario",3.0,15.0,110,null],
  ["fish_147","Esturjão Real","Incomum","santuario",35.0,150.0,260,null],["fish_148","Peixe-Sol Divino","Incomum","santuario",60.0,240.0,280,null],
  ["fish_149","Quimera do Templo","Raro","santuario",55.0,210.0,560,null],["fish_150","Dragão Marinho","MuitoRaro","santuario",180.0,690.0,1100,null],
  ["fish_151","Guardião do Santuário","Epico","santuario",520.0,1850.0,2050,null],["fish_152","Baleia Celestial","Lendario","santuario",1800.0,5900.0,4800,null],
  ["fish_153","Kraken Ancestral","Mitico","santuario",2400.0,7800.0,9200,null],["fish_154","Devorador de Estrelas","Exotico","santuario",2900.0,9200.0,17200,null],
  ["fish_155","Leviatã Primordial","Exotico","santuario",3800.0,12000.0,19000,null],["fish_156","Deus dos Oceanos — Thalassor","Secreto","santuario",5000.0,16000.0,32000,null],
  ["fish_157","Peixe-Lanterna Abissal","Comum","vertigo",1.4,6.2,240,null],["fish_158","Peixe das Fendas","Comum","vertigo",2.0,9.5,260,null],
  ["fish_159","Caranguejo Espectral","Incomum","vertigo",3.5,16.0,520,null],["fish_160","Peixe-Fantasma","Incomum","vertigo",1.8,8.4,560,null],
  ["fish_161","Enguia de Cristal","Raro","vertigo",14.0,58.0,1150,null],["fish_162","Lula das Profundezas","Raro","vertigo",22.0,88.0,1280,null],
  ["fish_163","Medusa Prismática","MuitoRaro","vertigo",8.0,32.0,2450,null],["fish_164","Tubarão Cego","MuitoRaro","vertigo",165.0,620.0,2750,null],
  ["fish_165","Peixe-Rúnico","Epico","vertigo",28.0,115.0,5100,null],["fish_166","Raia do Abismo","Epico","vertigo",240.0,890.0,5600,null],
  ["fish_167","Serpente Submersa","Lendario","vertigo",640.0,2100.0,11800,null],["fish_168","Polvo de Vertigo","Lendario","vertigo",480.0,1650.0,12600,null],
  ["fish_169","Leviatã Juvenil","Mitico","vertigo",1450.0,4600.0,24500,null],["fish_170","Guardião das Profundezas","Exotico","vertigo",2200.0,7200.0,42000,null],
  ["fish_171","Eco Primordial de Vertigo","Exotico","vertigo",1850.0,5900.0,46000,null],["fish_172","Coração do Abismo","Secreto","vertigo",3600.0,11500.0,78000,null],
  ["serpente_ancia","Serpente Anciã de Vertigo","Secreto","vertigo",180.0,900.0,95000,null],["fish_174","Moeda de Oricalco","Lixo","atlantida",0.4,1.5,85,null],
  ["fish_175","Peixe-Coluna Dourado","Comum","atlantida",1.5,7.0,320,null],["fish_176","Carpa de Oricalco","Incomum","atlantida",4.0,18.0,680,null],
  ["fish_177","Tartaruga do Templo","Raro","atlantida",85.0,310.0,1550,null],["fish_178","Sentinela de Cristal Azul","MuitoRaro","atlantida",65.0,240.0,3200,null],
  ["fish_179","Serpente Real de Atlântida","Epico","atlantida",380.0,1350.0,6800,null],["fish_180","Celacanto Ancestral","Lendario","atlantida",190.0,680.0,15200,null],
  ["fish_181","Dunkleosteus Blindado","Mitico","atlantida",1600.0,4900.0,31000,null],["fish_182","Titã de Poseidon","Exotico","atlantida",2900.0,8800.0,54000,null],
  ["fish_183","Relíquia Viva de Atlântida","Reliquia","atlantida",4200.0,12500.0,115000,null],["fish_184","Pena de Nuvem","Lixo","celestial",0.1,0.5,95,null],
  ["fish_185","Andorinha das Nuvens","Comum","celestial",0.5,2.5,360,null],["fish_186","Koi Celestial","Incomum","celestial",3.0,13.0,780,null],
  ["fish_187","Arraia Solar Alada","Raro","celestial",55.0,210.0,1780,null],["fish_188","Peixe-Remo Astral","MuitoRaro","celestial",310.0,1100.0,3650,null],
  ["fish_189","Grifo Marinho","Epico","celestial",420.0,1480.0,7600,null],["fish_190","Plesiossauro Celeste","Lendario","celestial",1450.0,4600.0,16800,null],
  ["fish_191","Baleia das Estrelas","Mitico","celestial",2600.0,8200.0,34500,null],["fish_192","Serafim Oceânico","Exotico","celestial",1900.0,6100.0,59000,null],
  ["fish_193","Coroa Astral dos Céus","Reliquia","celestial",3800.0,11800.0,128000,null],["fish_194","Escória de Obsidiana","Lixo","fenda_vulc",1.2,4.5,90,null],
  ["fish_195","Peixe-Brasa Abissal","Comum","fenda_vulc",1.0,4.8,350,null],["fish_196","Caranguejo Hidrotermal","Incomum","fenda_vulc",4.5,19.0,740,null],
  ["fish_197","Enguia de Magma","Raro","fenda_vulc",24.0,96.0,1690,null],["fish_198","Tubarão-Cinza Vulcânico","MuitoRaro","fenda_vulc",280.0,980.0,3500,null],
  ["fish_199","Hidra de Basalto","Epico","fenda_vulc",620.0,2100.0,7300,null],["fish_200","Megalodonte Ígneo","Lendario","fenda_vulc",2800.0,9200.0,17500,null],
  ["fish_201","Leviatã da Fenda","Mitico","fenda_vulc",3600.0,11400.0,35500,null],["fish_202","Fênix do Manto Terrestre","Exotico","fenda_vulc",2400.0,7600.0,61000,null],
  ["fish_203","Núcleo Primordial de Magma","Reliquia","fenda_vulc",4800.0,14500.0,132000,null],["fish_204","Corrente Enferrujada","Lixo","cemiterio",3.0,12.0,80,null],
  ["fish_205","Peixe-Lanterna Espectral","Comum","cemiterio",0.9,4.0,310,null],["fish_206","Polvo dos Destroços","Incomum","cemiterio",6.0,26.0,660,null],
  ["fish_207","Tubarão-Fantasma das Âncoras","Raro","cemiterio",160.0,580.0,1520,null],["fish_208","Arraia Amaldiçoada","MuitoRaro","cemiterio",110.0,410.0,3150,null],
  ["fish_209","Mosasaurus das Sombras","Epico","cemiterio",1900.0,6400.0,6900,null],["fish_210","Kraken dos Naufrágios","Lendario","cemiterio",2500.0,8100.0,15800,null],
  ["fish_211","Leviatã Espectral","Mitico","cemiterio",3300.0,10500.0,32500,null],["fish_212","Capitão do Holandês Voador","Exotico","cemiterio",1500.0,4900.0,56000,null],
  ["fish_213","Bússola Eterna do Abismo","Reliquia","cemiterio",2900.0,9200.0,120000,null],["evento_cardume","Peixe-Rei do Cardume","Lendario","eventos",35.0,160.0,2400,"cardume"],
  ["evento_isonade","Isonade","Mitico","eventos",220.0,980.0,6800,"redemoinho"],["evento_bioluminescente","Lula Neon Abissal","Lendario","eventos",12.0,68.0,2900,"bioluminescente"],
  ["evento_criatura_rara","Leviatã Errante","Exotico","eventos",420.0,1650.0,11800,"criatura_rara"],["relic_encantada","Relíquia Encantada","Reliquia","porto",21.0,21.0,50000,null],
];
const RARITIES = new Set(['Lixo', 'Comum', 'Incomum', 'Raro', 'MuitoRaro',
  'Epico', 'Lendario', 'Mitico', 'Exotico', 'Secreto', 'Reliquia']);
const SPECIES = SPECIES_ROWS.map(r => ({ id: r[0], name: r[1], rarity: r[2],
  region: r[3], minKg: r[4], maxKg: r[5], baseValue: r[6], eventId: r[7] }));
const SPECIES_BY_ID = new Map(SPECIES.map(s => [s.id, s]));
const normSpeciesName = n => String(n || '').toLowerCase()
  .normalize('NFD').replace(/[\u0300-\u036f]/g, '').trim();
const SPECIES_BY_NAME = new Map(SPECIES.map(s => [normSpeciesName(s.name), s]));
// nome da mutação (como o cliente anuncia em `mut`) -> multiplicador de valor
const MUTATION_MULT = { '': 1, Normal: 1, Brilhante: 1.5, Shiny: 1.8,
  Sparkling: 2.4, Dourado: 2.2, Albino: 2.0, Darkened: 2.6, Cristalino: 2.6,
  Electric: 3.0, Congelado: 3.2, Translucent: 3.4, Flamejante: 3.5,
  Purified: 3.8, Espectral: 4.2, Chaotic: 4.5, Sombrio: 4.8, Perolado: 5.4,
  Sanguine: 5.5, Celestial: 6.2, Atlante: 6.5, 'Cósmico': 7.5, Estelar: 8.2,
  Abyssal: 9.0, Ancestral: 12.0, Hexed: 3.0 };
const KNOWN_REGIONS = new Set([...ANCHORS.map(a => a.id), 'vertigo', 'eventos']);
function lookupSpecies(fishId, fishName) {
  if (fishId) return SPECIES_BY_ID.get(fishId) || null;
  if (fishName) return SPECIES_BY_NAME.get(normSpeciesName(fishName)) || null;
  return null;
}
// Valida um evento catch. Retorna {data} saneado ou {reason, message}.
// NÃO registra taxa nem marca dedupe: quem chama só registra se aceitar.
function validateCatch(msg, room, player, t) {
  const reject = (reason, message) => ({ reason, message });
  const rawCopies = msg.copies !== undefined ? msg.copies : msg.n2;
  const copies = rawCopies === undefined ? 1 : Number(rawCopies);
  if (!Number.isInteger(copies) || copies < 1 || copies > 4) {
    return reject('invalid-copies', 'catch: copies/n2 deve ser inteiro de 1 a 4.');
  }
  const fishId = cleanIdStr(msg.fishId, 48);
  if (msg.fishId !== undefined && msg.fishId !== null && msg.fishId !== '' && !fishId) {
    return reject('unknown-species', 'catch: fishId inválido.');
  }
  let fishName = '';
  if (msg.fish !== undefined && msg.fish !== null && msg.fish !== '') {
    if (typeof msg.fish !== 'string' || !msg.fish.trim()) {
      return reject('unknown-species', 'catch: fish deve ser o nome da espécie.');
    }
    fishName = cleanStr(msg.fish, 80, '');
  }
  if (!fishId && !fishName) {
    return reject('missing-species', 'catch: informe fish (nome) e/ou fishId da espécie.');
  }
  const sp = lookupSpecies(fishId, fishName);
  if (!sp) return reject('unknown-species', 'catch: espécie desconhecida do servidor.');
  if (fishName && normSpeciesName(fishName) !== normSpeciesName(sp.name)) {
    return reject('species-mismatch', 'catch: fish e fishId não são a mesma espécie.');
  }
  if (msg.rarity !== undefined && msg.rarity !== null && msg.rarity !== '') {
    if (!RARITIES.has(msg.rarity)) {
      return reject('invalid-rarity', 'catch: raridade desconhecida.');
    }
    if (msg.rarity !== sp.rarity) {
      return reject('rarity-mismatch', 'catch: raridade não bate com a espécie.');
    }
  }
  // mutação: nome conhecido ou vazio (cliente anuncia mut.name ou '')
  let mut = '';
  const mutPresent = msg.mut !== undefined || msg.mutation !== undefined;
  const mutRaw = msg.mut !== undefined ? msg.mut : msg.mutation;
  if (mutPresent && mutRaw !== null && mutRaw !== '') {
    if (typeof mutRaw !== 'string' ||
        !Object.prototype.hasOwnProperty.call(MUTATION_MULT, mutRaw.trim())) {
      return reject('invalid-mutation', 'catch: mutação desconhecida.');
    }
    mut = mutRaw.trim();
  }
  const kg = Number(msg.kg);
  if (msg.kg === undefined || msg.kg === null || !Number.isFinite(kg) || kg <= 0) {
    return reject('invalid-kg', 'catch: kg deve ser número positivo.');
  }
  if (sp.id === 'relic_encantada') {
    if (Math.abs(kg - 21) > 0.15) {
      return reject('kg-out-of-range', 'catch: Relíquia Encantada pesa 21kg sempre.');
    }
    if (copies !== 1) {
      return reject('invalid-copies', 'catch: Relíquia Encantada nunca duplica (copies=1).');
    }
  } else if (kg > sp.maxKg * 3 + 0.1) {
    // teto do cliente é maxKg*3 (mutações/encantamentos de peso); o piso é
    // frouxo de propósito: vara com maxKg baixo corta o peso p/ baixo.
    return reject('kg-out-of-range', 'catch: kg acima do plausível p/ a espécie.');
  }
  let value;
  const rawValue = msg.value !== undefined ? msg.value : msg.val;
  if (rawValue !== undefined && rawValue !== null) {
    value = Number(rawValue);
    if (!Number.isFinite(value) || value < 0) {
      return reject('invalid-value', 'catch: value deve ser número >= 0.');
    }
    // valor = base * mutação * bônus de tamanho (<=~2.9) * vara/moedas;
    // com mutação declarada o teto aperta; sem campo mut, teto geral 64x.
    const cap = (mutPresent
      ? sp.baseValue * (MUTATION_MULT[mut] || 1) * 4.6
      : sp.baseValue * 64) * copies + 10;   // value pode vir por peixe ou total
    if (value > cap) {
      return reject('value-out-of-range', 'catch: value acima do plausível p/ a espécie/mutação.');
    }
    value = Math.round(value);
  }
  const v = msg.v === undefined ? undefined : bool01(msg.v);
  const regionRaw = msg.region !== undefined ? msg.region : msg.regionId;
  let region;
  if (regionRaw !== undefined && regionRaw !== null && regionRaw !== '') {
    region = cleanIdStr(regionRaw, 32);
    if (!region || !KNOWN_REGIONS.has(region)) {
      return reject('invalid-region', 'catch: região desconhecida.');
    }
    // Plausibilidade (não igualdade estrita): Wormhole traz peixe de outra
    // região da superfície, mas Vertigo/evento são mundos separados.
    if (sp.id !== 'relic_encantada') {
      if ((region === 'vertigo') !== (sp.region === 'vertigo')) {
        return reject('region-mismatch', 'catch: espécie de Vertigo só em Vertigo (e vice-versa).');
      }
      // 'eventos' x região da superfície não rejeita: o evento acontece
      // perto de uma ilha e o cliente pode rotular dos dois jeitos; quem
      // barra espécie exclusiva sem evento é a checagem de evento abaixo.
    }
  }
  if (v !== undefined && sp.id !== 'relic_encantada') {
    if ((v === 1) !== (sp.region === 'vertigo')) {
      return reject('region-mismatch', 'catch: flag v (Vertigo) não bate com a espécie.');
    }
  }
  // Serpente Anciã: só na janela ativa da Bolsa Fantasma (regra v16).
  if (sp.id === 'serpente_ancia' && !ghostBagScheduleAt(t).active) {
    return reject('serpente-invalid',
      'A Serpente Anciã só pode ser capturada com a Bolsa Fantasma ativa.');
  }
  // Espécies exclusivas de evento oceânico: evento correspondente ativo
  // (ou encerrado há <=120s — o minigame pode terminar depois do evento).
  if (sp.region === 'eventos') {
    const activeOk = room.ev && room.ev.defId === sp.eventId;
    const recentOk = room.lastEv && room.lastEv.defId === sp.eventId &&
      t - room.lastEv.endedAt <= 120000;
    if (!activeOk && !recentOk) {
      return reject('event-species-invalid',
        'catch: espécie exclusiva de evento sem o evento correspondente ativo.');
    }
    if (activeOk && Number.isFinite(Number(msg.x)) && Number.isFinite(Number(msg.y)) &&
        msg.x !== undefined && msg.y !== undefined &&
        Math.hypot(Number(msg.x) - room.ev.x, Number(msg.y) - room.ev.y) > 1200) {
      return reject('position-mismatch', 'catch: posição longe demais do evento.');
    }
  }
  let x, y;
  if (msg.x !== undefined && msg.x !== null) {
    if (!Number.isFinite(Number(msg.x))) return reject('invalid-position', 'catch: x inválido.');
    x = clamp(Math.round(Number(msg.x)), -COORD_LIMIT, COORD_LIMIT);
  }
  if (msg.y !== undefined && msg.y !== null) {
    if (!Number.isFinite(Number(msg.y))) return reject('invalid-position', 'catch: y inválido.');
    y = clamp(Math.round(Number(msg.y)), -COORD_LIMIT, COORD_LIMIT);
  }
  if (x !== undefined && y !== undefined && player.hasState &&
      (v === undefined || v === player.vertigo) &&
      Math.hypot(x - player.x, y - player.y) > 1500) {
    return reject('position-mismatch',
      'catch: posição da captura longe demais da presença validada.');
  }
  // Presença validada contradiz a espécie: peixe de Vertigo com presença
  // na superfície (ou vice-versa) é recusado mesmo se v/region forem
  // omitidos. Relíquia Encantada pode em qualquer lugar. Sem presença
  // ainda (legado), vale o v/region declarado acima.
  if (player && player.hasState && sp.id !== 'relic_encantada' &&
      (player.vertigo === 1) !== (sp.region === 'vertigo')) {
    return reject('region-mismatch',
      'catch: presença (Vertigo/superfície) não bate com a espécie.');
  }
  // Taxa: intervalo mínimo entre capturas aceitas + teto por minuto.
  // (Pescar de verdade leva cast+espera+minigame; isto barra spam/injeção.)
  if (CFG.catchMinIntervalMs > 0 && player.lastCatchAt &&
      t - player.lastCatchAt < CFG.catchMinIntervalMs) {
    return reject('catch-too-fast', 'catch: capturas rápidas demais seguidas.');
  }
  const stamps = player.rate.catch.filter(ts => t - ts < 60000);
  if (stamps.length >= CFG.catchMaxPerMinute) {
    return reject('catch-rate-limited', 'catch: capturas demais no último minuto.');
  }
  const data = { copies, n2: copies, fish: sp.name, fishId: sp.id,
                 rarity: sp.rarity, region: sp.region, mut,
                 kg: sp.id === 'relic_encantada' ? RELIC_FIXED_KG
                   : Math.round(kg * 100) / 100 };
  if (value !== undefined) data.value = value;
  if (x !== undefined) data.x = x;
  if (y !== undefined) data.y = y;
  if (v !== undefined) data.v = v;
  return { data };
}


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
    this.ip = '';
    this.accountId = null;        // v18: conta autenticada (hello/auth-register)
    this.slotId = 'slot1';
    this.protocol = 0;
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
    if (!msg || typeof msg !== 'object' || Array.isArray(msg) ||
        typeof msg.t !== 'string') return;  // schema inválido: ignora
    if (this.replaced) return;                             // conexão antiga: sem voz
    try { handleMessage(this, msg); }
    catch (e) { console.error('[erro] handleMessage:', e && e.message); }
  }
}

// ------------------------------------------------------------------ salas
const rooms = new Map();   // roomId -> Room
const sessionTokens = new Map();  // pid -> {hash, prevHash, prevUntil, ...} (v17.2)
const bans = new Set();    // reservado: persistido, ainda sem sistema de ban
const mutes = new Set();   // reservado: persistido, ainda sem sistema de mute
const startedAt = now();

class Room {
  constructor(id) {
    this.id = id;
    this.worldId = 'w-' + now().toString(36) + '-' + crypto.randomBytes(4).toString('hex');
    this.createdAt = now();
    this.players = new Map();          // pid -> player
    this.rev = 0;
    this.tod = ((CFG.startTod % 24) + 24) % 24;
    this.weather = WEATHERS.some(w => w[0] === CFG.startWeather)
      ? CFG.startWeather : pickWeather(null);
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
    this.lastEv = null;                // último evento encerrado {defId, endedAt}
    this.restored = false;             // veio do snapshot (TTL de vazia maior)
    this.actBoss = null;               // v18: chefe cooperativo da sala
    this.actExp = {};                  // v18: expedições em grupo por local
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
      act: actSummary(this), // v18: torneio/missões/medidor/chefe/expedições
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


// ------------------------------------------- tokens de sessão + persistência
// v17.2 — token de sessão: o 1º hello de um pid desconhecido recebe um
// token (32 bytes aleatórios, base64url) no welcome.sessionToken; o
// servidor guarda SÓ o SHA-256. Hello seguinte precisa trazer stok =
// token atual (ou o anterior, dentro da graça de 60s pós-rotação); sem
// isso: error session-token-invalid + close 4003, sem admitir e sem
// derrubar quem já está conectado. Cada hello aceito ROTACIONA o token
// (welcome traz o novo; o antigo vale só na graça — corrida de abas).
// Limite honesto: quem reivindica um pid primeiro (servidor sem estado)
// fica dono dele; perder o token = perder o pid neste servidor (o cliente
// deve gerar outro pid). Token vazado = identidade vazada até rotacionar.
function hashToken(token) {
  return crypto.createHash('sha256').update(String(token)).digest('hex');
}
function hashEquals(a, b) {
  if (typeof a !== 'string' || typeof b !== 'string' || a.length !== b.length) return false;
  return crypto.timingSafeEqual(Buffer.from(a), Buffer.from(b));
}
function tokenMatches(rec, stok, t) {
  if (!rec) return true;
  if (typeof stok !== 'string' || stok.length < 20 || stok.length > 128) return false;
  const h = hashToken(stok);
  if (hashEquals(h, rec.hash)) return true;
  if (rec.prevHash && t < (rec.prevUntil || 0) && hashEquals(h, rec.prevHash)) return true;
  return false;
}
function issueOrRotateToken(pid, t) {
  const token = crypto.randomBytes(32).toString('base64url');
  const prev = sessionTokens.get(pid);
  sessionTokens.set(pid, {
    hash: hashToken(token),
    prevHash: prev ? prev.hash : null,
    prevUntil: prev ? t + CFG.tokenGraceSec * 1000 : 0,
    createdAt: prev ? prev.createdAt : t,
    updatedAt: t,
  });
  // Grava JÁ: se o processo cair antes do save periódico e o cliente já
  // guardou o token novo, ele ficaria trancado fora do próprio pid.
  saveStateNow('token');
  return token;
}

// Persistência: snapshot JSON atômico (tmp + fsync + rename) em
// OO_STATE_FILE (padrão ./oo-state.json; 'off' desliga), a cada
// OO_STATE_SAVE_SEC (padrão 15s), no SIGTERM/SIGINT e em eventos críticos
// (token, commit de troca, coop-unlock). Restaura no boot: salas/mundo,
// meta, coop, auditoria+commits de troca, hashes de token, bans/mutes
// (estruturas reservadas — ainda não há sistema de ban/mute).
// Render free: o disco é EFÊMERO — o arquivo some em deploy/restart do
// serviço; ele protege contra queda do processo, não contra troca de
// instância. P/ durar de verdade: disco persistente (plano pago) com
// OO_STATE_FILE apontando p/ ele, ou OO_STATE_WEBHOOK_URL (POST do
// snapshot, fire-and-forget — quem recebe precisa guardar; o servidor
// NÃO busca o snapshot de volta no boot).
const persistence = { restored: false, lastSaveAt: null, lastError: null, timer: null };
function persistenceInfo() {
  // Honesto sobre durabilidade (v18.4): caminho padrão ./oo-state.json em
  // disco efêmero (Render free) NÃO é durável; durável = caminho
  // configurado (disco persistente) ou webhook+restore externos.
  const external = !!(CFG.stateWebhookUrl && CFG.stateRestoreUrl);
  const mode = !CFG.stateEnabled ? 'disabled'
    : external ? 'external-webhook-restore'
    : CFG.statePathConfigured ? 'configured-file' : 'ephemeral-default';
  return { enabled: CFG.stateEnabled, mode,
           durable: mode === 'configured-file' ||
             mode === 'external-webhook-restore',
           warning: mode === 'ephemeral-default'
             ? 'OO_STATE_FILE nao configurado: ./oo-state.json pode sumir em deploy/restart (disco efemero). Configure disco persistente ou webhook+restore.'
             : mode === 'disabled'
             ? 'Persistencia desligada: contas/perfis/tickets somem no restart.'
             : null,
           lastSaveAt: persistence.lastSaveAt,
           restored: persistence.restored,
           restoredFrom: persistence.restoredFrom || null,
           externalRestore: persistence.externalRestore || null,
           lockHeld: !!stateLock.held, lastError: persistence.lastError || null,
           pathConfigured: CFG.statePathConfigured,
           schema: 2, generation: stateGeneration, econLocked,
           accounts: accounts.size, guilds: guilds.size,
           catchTickets: catchTickets.size };
}
function serializeRoom(room) {
  return {
    id: room.id, worldId: room.worldId, createdAt: room.createdAt,
    rev: room.rev, tod: room.tod, weather: room.weather,
    weatherNextAt: room.weatherNextAt, aurora: room.aurora ? 1 : 0,
    ev: room.ev, lastEv: room.lastEv, eventIdx: room.eventIdx,
    eventCounter: room.eventCounter,
    lastEventStartedAt: room.lastEventStartedAt,
    nextEventAt: room.nextEventAt, whirlpool: room.whirlpool,
    goal: { catches: room.goal.catches,
            parts: [...room.goal.parts.values()] },
    seenEvents: room.seenOrder.slice(-2000),
    coopUnlocks: [...room.coopUnlocks.entries()],
    coopMechs: [...room.coopMechs.entries()]
      .map(([site, mechs]) => [site, [...mechs.entries()]]),
    creature: room.creature,
    tradeAudit: room.tradeAudit.slice(-500),
    // só commits: troca pendente/ativa não sobrevive a restart (nenhum
    // item se move sem commit; os jogadores refazem a troca).
    trades: [...room.trades.values()]
      .filter(tr => tr.status === 'committed')
      .map(tr => ({ tid: tr.tid, a: tr.a, b: tr.b, status: 'committed',
                    offers: tr.offers, version: tr.version,
                    authoritative: !!tr.authoritative, sideInfo: tr.sideInfo || null,
                    commitId: tr.commitId, committedAt: tr.committedAt,
                    createdAt: tr.createdAt })),
  };
}
function snapshotStateLegacy() {
  const t = now();
  // poda: tokens parados há >180 dias e teto de 20000 (mais recentes)
  const cutoff = t - 180 * 86400000;
  let entries = [...sessionTokens.entries()]
    .filter(([, rec]) => (rec.updatedAt || 0) >= cutoff);
  if (entries.length > 20000) {
    entries = entries.sort((a, b) => b[1].updatedAt - a[1].updatedAt).slice(0, 20000);
  }
  return {
    schema: 1, version: VERSION, savedAt: t,
    rooms: [...rooms.values()].slice(-200).map(serializeRoom),
    sessionTokens: Object.fromEntries(entries),
    bans: [...bans].slice(-1000), mutes: [...mutes].slice(-1000),
  };
}
function postStateWebhook(body) {
  let u;
  try { u = new URL(CFG.stateWebhookUrl); } catch (e) { return; }
  if (u.protocol !== 'http:' && u.protocol !== 'https:') return;
  const lib = u.protocol === 'https:' ? https : http;
  const headers = { 'Content-Type': 'application/json',
                    'Content-Length': Buffer.byteLength(body) };
  if (CFG.stateWebhookSecret) headers['x-oo-state-secret'] = CFG.stateWebhookSecret;
  try {
    const req = lib.request(u, { method: 'POST', headers, timeout: 5000 }, res => {
      res.resume();
    });
    req.on('timeout', () => req.destroy());
    req.on('error', e => console.error('[persistência] webhook falhou:', e.message));
    req.end(body);
  } catch (e) { console.error('[persistência] webhook falhou:', e.message); }
}
function saveStateNowLegacy(reason) {
  if (!CFG.stateEnabled) return false;
  try {
    const body = JSON.stringify(snapshotState());
    const dir = path.dirname(CFG.stateFile);
    fs.mkdirSync(dir, { recursive: true });
    const tmp = CFG.stateFile + '.tmp-' + process.pid + '-' +
      crypto.randomBytes(4).toString('hex');
    const fd = fs.openSync(tmp, 'w', 0o600);
    try { fs.writeSync(fd, body); fs.fsyncSync(fd); }
    finally { fs.closeSync(fd); }
    fs.renameSync(tmp, CFG.stateFile);          // atômico no mesmo disco
    try { const dfd = fs.openSync(dir, 'r'); fs.fsyncSync(dfd); fs.closeSync(dfd); }
    catch (e) { /* fsync de diretório nem sempre é suportado */ }
    persistence.lastSaveAt = now();
    persistence.lastError = null;
    if (CFG.stateWebhookUrl) postStateWebhook(body);
    return true;
  } catch (e) {
    persistence.lastError = e.message;
    console.error('[persistência] falha ao salvar (' + reason + '):', e.message);
    return false;
  }
}
function snapshotState() {
  // v18: envelope schema 2 (payload + checksum); ver snapshotPayloadV18
  const payload = snapshotPayloadV18();
  return { schema: 2, version: VERSION, generation: stateGeneration,
    savedAt: now(), checksum: sha256(JSON.stringify(payload)), payload };
}
function saveStateNow(reason) { return saveStateV18(reason); }
// v18.4.1 confirmação instantânea: a resposta da pesca NUNCA espera o
// fsync/rotação de backups. A persistência é agendada e coalescida
// (200ms) DEPOIS do envio; shutdown e o salvamento periódico cobrem o
// restante. O estado em memória já é o autoritativo no ato da resposta.
let _saveSoonTimer = null;
let _saveAsyncRunning = false;
let _saveAsyncDirty = false;
let _saveAsyncReason = 'soon';
// v18.4.4: a persistência pós-ticket/claim é ASSÍNCRONA e coalescida.
// Antes, cada captura disparava (200ms depois) serialização + checksum
// + rotação de 9 backups + fsync SÍNCRONOS do estado inteiro: no Render
// isso travava o event loop bem na hora do recast rápido, atrasando o
// ticket/claim seguinte ("até carregar alguma coisa"). Agora a escrita
// roda fora do caminho da pesca; saves são serializados (um por vez,
// geração mais nova sempre por último) e o shutdown continua síncrono.
async function saveStateAsync(reason) {
  if (!CFG.stateEnabled) return false;
  if (_saveAsyncRunning) { _saveAsyncDirty = true; _saveAsyncReason = reason || _saveAsyncReason; return true; }
  _saveAsyncRunning = true;
  try {
    do {
      _saveAsyncDirty = false;
      stateGeneration++;
      const payload = snapshotPayloadV18();
      const payloadJson = JSON.stringify(payload);
      const body = '{"schema":2,"version":' + JSON.stringify(VERSION) +
        ',"generation":' + stateGeneration + ',"savedAt":' + now() +
        ',"checksum":"' + sha256(payloadJson) + '","payload":' +
        payloadJson + '}';
      const dir = path.dirname(CFG.stateFile);
      await fs.promises.mkdir(dir, { recursive: true });
      const keep = Math.max(1, envNum('OO_BACKUP_KEEP', 10));
      for (let i = keep - 1; i >= 1; i--) {
        const src = i === 1 ? CFG.stateFile : CFG.stateFile + '.bak' + (i - 1);
        const dst = CFG.stateFile + '.bak' + i;
        try { await fs.promises.rename(src, dst); } catch (e) { /* best-effort */ }
      }
      const tmp = CFG.stateFile + '.tmp-' + process.pid + '-' +
        crypto.randomBytes(4).toString('hex');
      const fh = await fs.promises.open(tmp, 'w', 0o600);
      try { await fh.writeFile(body); await fh.sync(); }
      finally { await fh.close(); }
      await fs.promises.rename(tmp, CFG.stateFile);
      persistence.lastSaveAt = now();
      persistence.lastError = null;
      if (CFG.stateWebhookUrl) postStateWebhook(body);
    } while (_saveAsyncDirty);
    return true;
  } catch (e) {
    persistence.lastError = e.message;
    console.error('[persistência] falha ao salvar (' + reason + '):', e.message);
    return false;
  } finally {
    _saveAsyncRunning = false;
  }
}
function saveStateSoon(reason) {
  if (_saveSoonTimer) { _saveAsyncReason = reason || _saveAsyncReason; return; }
  _saveAsyncReason = reason || 'soon';
  _saveSoonTimer = setTimeout(() => {
    _saveSoonTimer = null;
    saveStateAsync(_saveAsyncReason).catch(() => {});
  }, 200);
  if (_saveSoonTimer.unref) _saveSoonTimer.unref();
}
const numOr = (v, def) => Number.isFinite(Number(v)) ? Number(v) : def;
function restoreRoom(raw, savedAt, t) {
  if (!raw || typeof raw !== 'object' || !ROOM_RE.test(raw.id || '')) return;
  const room = new Room(raw.id);
  room.restored = true;
  room.emptySince = t;
  if (typeof raw.worldId === 'string' && raw.worldId.length <= 64) room.worldId = raw.worldId;
  room.createdAt = numOr(raw.createdAt, room.createdAt);
  room.rev = Math.max(0, Math.floor(numOr(raw.rev, 0)));
  // relógio continua de onde parou, avançando pelo tempo desligado
  const elapsedSec = Math.max(0, (t - savedAt) / 1000);
  room.tod = ((numOr(raw.tod, room.tod) + elapsedSec * CFG.todRate) % 24 + 24) % 24;
  if (WEATHERS.some(([name]) => name === raw.weather)) room.weather = raw.weather;
  room.weatherNextAt = numOr(raw.weatherNextAt, 0);
  if (room.weatherNextAt <= t) {
    if (elapsedSec > CFG.weatherMaxSec) room.weather = pickWeather(room.weather);
    room.weatherNextAt = t + rand(CFG.weatherMinSec, CFG.weatherMaxSec) * 1000;
  }
  room.aurora = raw.aurora === 1 && isNightTod(room.tod);
  room.eventIdx = Math.abs(Math.floor(numOr(raw.eventIdx, 0))) % EVENT_DEFS.length;
  room.eventCounter = Math.max(0, Math.floor(numOr(raw.eventCounter, 0)));
  room.lastEventStartedAt = numOr(raw.lastEventStartedAt, 0);
  room.lastEv = (raw.lastEv && typeof raw.lastEv.defId === 'string')
    ? { defId: raw.lastEv.defId, endedAt: numOr(raw.lastEv.endedAt, 0) } : null;
  if (raw.ev && typeof raw.ev === 'object' && numOr(raw.ev.endsAt, 0) > t &&
      EVENT_DEFS.some(d => d.id === raw.ev.defId)) {
    room.ev = raw.ev;                            // evento ainda vivo: continua
    room.nextEventAt = null;
  } else {
    if (raw.ev && typeof raw.ev.defId === 'string') {
      room.lastEv = { defId: raw.ev.defId, endedAt: numOr(raw.ev.endsAt, savedAt) };
    }
    room.ev = null;                              // expirado: recalcula, sem repetir
    const nxt = numOr(raw.nextEventAt, 0);
    room.nextEventAt = nxt > t ? nxt : t + rand(CFG.eventGapMinSec, CFG.eventGapMaxSec) * 1000;
  }
  const wp = raw.whirlpool && typeof raw.whirlpool === 'object' ? raw.whirlpool : null;
  if (wp && wp.active && numOr(wp.endsAt, 0) > t) {
    room.whirlpool = { active: true, x: numOr(wp.x, 0), y: numOr(wp.y, 0),
      radius: 78, startedAt: numOr(wp.startedAt, t),
      endsAt: numOr(wp.endsAt, t), nextAt: null };
  } else if (wp && !wp.active && numOr(wp.nextAt, 0) > t) {
    room.whirlpool = { active: false, x: numOr(wp.x, 0), y: numOr(wp.y, 0),
      radius: 78, startedAt: null, endsAt: null, nextAt: numOr(wp.nextAt, 0) };
  } else {
    room.whirlpool = { active: false, x: 0, y: 0, radius: 78,
      startedAt: null, endsAt: null,
      nextAt: t + CFG.whirlpoolCooldownSec * 1000 };
  }
  if (raw.goal && typeof raw.goal === 'object') {
    room.goal.catches = Math.max(0, Math.floor(numOr(raw.goal.catches, 0)));
    room.goal.parts = new Map();
    for (const part of (Array.isArray(raw.goal.parts) ? raw.goal.parts : []).slice(0, 5000)) {
      if (part && PID_RE.test(part.pid || '')) {
        room.goal.parts.set(part.pid, { pid: part.pid,
          n: cleanStr(part.n, 24, 'Pescador'),
          c: Math.max(0, Math.floor(numOr(part.c, 0))) });
      }
    }
  }
  room.seenOrder = (Array.isArray(raw.seenEvents) ? raw.seenEvents : [])
    .filter(k => typeof k === 'string' && k.length <= 160).slice(-2000);
  room.seenEvents = new Set(room.seenOrder);
  room.coopUnlocks = new Map((Array.isArray(raw.coopUnlocks) ? raw.coopUnlocks : [])
    .filter(e => Array.isArray(e) && COOP_SITES.some(s => s.id === e[0]) &&
                 typeof e[1] === 'string'));
  room.coopMechs = new Map();
  for (const entry of (Array.isArray(raw.coopMechs) ? raw.coopMechs : [])) {
    if (!Array.isArray(entry) || !COOP_SITES.some(s => s.id === entry[0])) continue;
    const mechs = new Map((Array.isArray(entry[1]) ? entry[1] : [])
      .filter(e => Array.isArray(e) && (e[0] === 0 || e[0] === 1) && e[1] &&
                   PID_RE.test(e[1].pid || '') && t - numOr(e[1].at, 0) <= 20000)
      .map(e => [e[0], { pid: e[1].pid, at: numOr(e[1].at, 0) }]));
    if (mechs.size) room.coopMechs.set(entry[0], mechs);
  }
  room.tradeAudit = (Array.isArray(raw.tradeAudit) ? raw.tradeAudit : [])
    .filter(a => a && typeof a.commitId === 'string').slice(-500);
  room.trades = new Map();
  for (const tr of (Array.isArray(raw.trades) ? raw.trades : [])) {
    if (!tr || typeof tr.tid !== 'string' || !PID_RE.test(tr.a || '') ||
        !PID_RE.test(tr.b || '') || typeof tr.commitId !== 'string') continue;
    if (t - numOr(tr.committedAt, 0) >= CFG.tradeCommitKeepSec * 1000) continue;
    room.trades.set(tr.tid, { tid: tr.tid, a: tr.a, b: tr.b,
      status: 'committed',
      offers: { [tr.a]: Array.isArray(tr.offers && tr.offers[tr.a]) ? tr.offers[tr.a] : [],
                [tr.b]: Array.isArray(tr.offers && tr.offers[tr.b]) ? tr.offers[tr.b] : [] },
      confirmed: { [tr.a]: true, [tr.b]: true },
      authoritative: !!tr.authoritative, sideInfo: tr.sideInfo || null,
      version: Math.max(0, Math.floor(numOr(tr.version, 0))),
      createdAt: numOr(tr.createdAt, 0), expiresAt: 0,
      commitId: tr.commitId, committedAt: numOr(tr.committedAt, 0), closedAt: 0 });
  }
  // criatura: só restaura se ainda é o ciclo atual; senão a agenda recria
  const sch = creatureScheduleAt(t);
  if (raw.creature && raw.creature.cycle === sch.cycle &&
      raw.creature.id === sch.def.id && Number.isFinite(raw.creature.x)) {
    room.creature = raw.creature;
  } else room.creature = null;
  const gb = ghostBagScheduleAt(t);
  room.ghostBagKey = gb.cycle + ':' + (gb.active ? 1 : 0);
  room.lastTickAt = t;
  room.nextWorldBroadcastAt = t + CFG.worldBroadcastSec * 1000;
  tickCreature(room, t, 0);
  rooms.set(room.id, room);
}
function restoreStateLegacy() {
  if (!CFG.stateEnabled) return;
  let text;
  try { text = fs.readFileSync(CFG.stateFile, 'utf8'); }
  catch (e) {
    if (e.code !== 'ENOENT') {
      console.error('[persistência] não consegui ler o estado:', e.message);
    }
    return;
  }
  try {
    const data = JSON.parse(text);
    if (!data || data.schema !== 1 || !Array.isArray(data.rooms) ||
        !data.sessionTokens || typeof data.sessionTokens !== 'object') {
      throw new Error('schema desconhecido');
    }
    const t = now();
    const savedAt = numOr(data.savedAt, t);
    for (const [pid, rec] of Object.entries(data.sessionTokens)) {
      if (!PID_RE.test(pid) || !rec || !/^[0-9a-f]{64}$/.test(rec.hash || '')) continue;
      sessionTokens.set(pid, {
        hash: rec.hash,
        prevHash: /^[0-9a-f]{64}$/.test(rec.prevHash || '') ? rec.prevHash : null,
        prevUntil: numOr(rec.prevUntil, 0),
        createdAt: numOr(rec.createdAt, savedAt),
        updatedAt: numOr(rec.updatedAt, savedAt),
      });
    }
    for (const b of (Array.isArray(data.bans) ? data.bans : []).slice(0, 1000)) {
      if (typeof b === 'string') bans.add(b);
    }
    for (const m of (Array.isArray(data.mutes) ? data.mutes : []).slice(0, 1000)) {
      if (typeof m === 'string') mutes.add(m);
    }
    for (const raw of data.rooms.slice(0, 200)) restoreRoom(raw, savedAt, t);
    persistence.restored = true;
    console.log(`[persistência] estado restaurado: ${rooms.size} sala(s), ` +
      `${sessionTokens.size} token(s) (salvo há ${Math.max(0, Math.round((t - savedAt) / 1000))}s)`);
  } catch (e) {
    // arquivo corrompido/schema novo: preserva cópia e começa limpo,
    // nunca sobrescreve o original sem deixar rastro.
    const backup = CFG.stateFile + '.corrupt-' + Date.now();
    try { fs.renameSync(CFG.stateFile, backup); } catch (err) {}
    console.error('[persistência] estado inválido (' + e.message +
      '); original preservado em ' + backup + ', começando limpo');
  }
}
async function initPersistence() {
  validateConfig();
  acquireStateLock();       // recusa 2ª instância no mesmo estado
  await restoreStateV18();  // local + externo, ANTES de escutar
  if (CFG.stateEnabled && CFG.stateSaveSec > 0 && !persistence.timer) {
    persistence.timer = setInterval(() => saveStateNow('periodico'),
      Math.max(1, CFG.stateSaveSec) * 1000);
    persistence.timer.unref();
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
    room.lastEv = { defId: room.ev.defId, endedAt: room.ev.endsAt };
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
  // Casco autoritativo (v18.4): desgaste pelo clima GLOBAL do servidor,
  // tempo do servidor e presença validada a bordo (chuva -1/s, tempestade
  // -5/s, sem regeneração, fora de Vertigo). Quebra é estado confirmado
  // pelo servidor (boat-broken + snapshot inBoat=0 até reparar).
  {
    const rate = room.weather === 'Tempestade' ? 5
      : room.weather === 'Chuvoso' ? 1 : 0;
    const worn = new Set();
    for (const p of room.players.values()) {
      if (!p.conn || p.conn.closed || p.stale || !p.hasState) continue;
      const profile = getProfile(p.conn);
      if (!profile) continue;
      const boatId = profile.equippedBoat;
      if (!boatId || !profile.ownedBoats.includes(boatId)) continue;
      const hull = boatHullOf(profile, boatId);
      p.boatHull = hull;
      p.boatBroken = hull <= 0 ? boatId : null;
      if (!rate || dtSec <= 0 || p.inBoat !== 1 || p.vertigo === 1 ||
          hull <= 0) continue;
      if (p.boat && p.boat !== boatId) continue; // presença em outro barco
      const key = p.conn.accountId + ':' + p.conn.slotId + ':' + boatId;
      if (worn.has(key)) continue; // mesma conta/slot: desgasta 1x por tick
      worn.add(key);
      if (!profile.boatHulls) profile.boatHulls = {};
      const after = Math.round(clamp(hull - rate * dtSec, 0, 100) * 100) / 100;
      profile.boatHulls[boatId] = after;
      p.boatHull = after;
      metricInc('boatWearTicks');
      const intChanged = Math.ceil(after) !== Math.ceil(hull);
      if (after <= 0) {
        p.boatBroken = boatId;
        profile.rev++;
        metricInc('boatBroken');
        const eventId = newId('boat_', 10);
        p.conn.send({ t: 'boat-broken', boatId, hull: 0, broken: true,
          eventId, weather: room.weather, serverNow: t,
          profile: profileView(profile), rev: profile.rev });
        audit('warn', 'boat-broken', p.conn.accountId, p.pid,
          boatId + ' ' + eventId);
        saveStateNow('boat-broken');
        room.broadcast({ t: 'player-state', player: playerSnapshot(p),
          serverTs: t });
      } else if (intChanged) {
        metricInc('hullSyncSent');
        p.conn.send({ t: 'boat-hull', boatId, hull: after, broken: false,
          ratePerSec: rate, weather: room.weather, serverNow: t });
        if (!p._hullBroadcastAt || t - p._hullBroadcastAt >= 1000) {
          p._hullBroadcastAt = t;
          room.broadcast({ t: 'player-state', player: playerSnapshot(p),
            serverTs: t }, p.pid);
        }
      }
    }
  }
  tickCreature(room, t, dtSec); // v17.1: criatura compartilhada da sala
  tickActivities(room, t);      // v18: chefe coop/expedições
  tickGlobalActivities(t);      // v18: torneio/missões/medidor (1x/s)
  tickTrades(room, t);   // timeouts de troca + limpeza de registros velhos
  // grace expirado -> saída de verdade
  for (const p of [...room.players.values()]) {
    if (p.stale && p.graceUntil && t >= p.graceUntil) removePlayer(room, p, true);
  }
  // sala vazia -> removida após o TTL (mundo/meta zeram)
  if (room.players.size === 0) {
    if (!room.emptySince) room.emptySince = t;
    else if (t - room.emptySince >=
        (room.restored ? CFG.restoredRoomTtlSec : CFG.roomTtlSec) * 1000) {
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
    vertigo: p.vertigo,
    inBoat: p.boatBroken ? 0 : p.inBoat,
    boatHull: (p.boatHull === undefined || p.boatHull === null)
      ? null : Math.round(p.boatHull * 100) / 100,
    boatBroken: !!p.boatBroken,
    angle: p.angle, boatSpeed: p.boatBroken ? 0 : p.boatSpeed,
    rodState: p.rodState, bobber: p.bobber ? [p.bobber[0], p.bobber[1]] : null,
    moving: p.moving, diving: p.diving, teleport: p.teleport,
    suit: p.suit, mask: p.mask, tank: p.tank,
    seq: p.seq, hasState: p.hasState, stale: p.stale,
    presence: p.stale ? 'reconnecting' : 'online',
    graceUntil: p.stale ? p.graceUntil : null,
    joinedAt: p.joinedAt, lastSeen: p.lastSeen,
    guildTag: p.guildTag || '', guildName: p.guildName || '',
    companion: p.companion || '',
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
  const comp = cleanIdStr(msg.companion !== undefined ? msg.companion : msg.comp, 32);
  if (comp !== null) p.companion = comp;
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
    neonSince: 0, neonSent: false, boatHull: null, boatBroken: null,
    x: 0, y: 0, vx: 0, vy: 0, dir: '', state: '',
    vertigo: bool01(msg.vertigo), inBoat: 0, angle: 0, boatSpeed: 0, rodState: '', bobber: null,
    moving: 0, diving: 0, teleport: 0, suit: '', mask: null, tank: null,
    seq: -1, hasState: false, jumpFree: true, lastStateAt: 0,
    stale: false, graceUntil: null, conn: null,
    joinedAt: now(), lastSeen: now(),
    takeoverStamps: [],
    rate: { state: [], chat: [], event: [], aurora: [], test: [], tradeReq: [], catch: [], econ: [], catchTicket: [], guildChat: [] },
    accountId: null, guildTag: '', guildName: '', companion: '', sessionGen: 1,
    lastCatchAt: 0,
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
  // ticket de pesca NÃO cancela na queda: fica retomável (catch-status)
  // até expirar; o sweeper expira e limpa (sem fantasma travando a conta)
  if (conn.accountId) {
    const activeId = activeTicketByAccount.get(conn.accountId);
    const ticket = activeId ? catchTickets.get(activeId) : null;
    if (ticket && TICKET_ACTIVE_STATES.has(ticket.state) &&
        !ticket.disconnectedAt) {
      ticket.disconnectedAt = now();
      audit('info', 'catch-ticket-disconnected', conn.accountId, p.pid,
        ticket.ticketId + ' state=' + ticket.state);
    }
  }
  p.stale = true;                                 // grace: continua na lista, sem player-leave
  p.graceUntil = now() + CFG.graceSec * 1000;
  room.broadcast({ t: 'player-state', player: playerSnapshot(p), serverTs: now() });
}

// ---------------------------------------------------------------- mensagens
const ROOM_RE = /^[a-z0-9][a-z0-9_-]{2,23}$/;
const PID_RE = /^[A-Za-z0-9_-]{4,64}$/;

function clientVersionOk(v) {
  if (v === undefined || v === null || v === '') return true;
  const parts = String(v).split('.').map(x => parseInt(x, 10));
  const req = REQUIRED_CLIENT_VERSION.split('.').map(x => parseInt(x, 10));
  if (parts.some(x => !Number.isFinite(x))) return false;
  for (let i = 0; i < 3; i++) {
    if ((parts[i] || 0) > req[i]) return true;
    if ((parts[i] || 0) < req[i]) return false;
  }
  return true;
}
function handleHello(conn, msg) {
  const roomId = typeof msg.room === 'string' ? msg.room : '';
  const pid = typeof msg.pid === 'string' ? msg.pid : '';
  // v18.4 compatibilidade: cliente que declara protocolo/versão antigos
  // recebe erro CLARO e fecha (nunca entra fingindo que sincronizou).
  // Sem campo protocol = cliente legado de presença (sem economia).
  if ((msg.protocol !== undefined && Number(msg.protocol) !== PROTOCOL) ||
      !clientVersionOk(msg.clientVersion)) {
    metricInc('protocolRejected');
    audit('warn', 'protocol-outdated', null, pid || null,
      'protocol=' + String(msg.protocol) + ' clientVersion=' +
      String(msg.clientVersion || '-'));
    conn.send({ t: 'error', code: 'protocol-outdated',
      type: 'protocol-outdated',
      message: 'Cliente desatualizado: este servidor exige Ocean Odyssey v' +
        REQUIRED_CLIENT_VERSION + ' (protocol ' + PROTOCOL + '). ' +
        'Atualize o jogo e reconecte; seu save local não foi alterado.',
      requiredProtocol: PROTOCOL,
      requiredClientVersion: REQUIRED_CLIENT_VERSION,
      gotProtocol: msg.protocol === undefined ? null : Number(msg.protocol) || null,
      gotClientVersion: msg.clientVersion || null,
      serverVersion: VERSION, serverNow: now() });
    conn.close(4002, 'protocol-outdated');
    return;
  }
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
  // v18.3 identidade sem fricção: credencial legada VÁLIDA (accountId+
  // secret) autentica e dispensa o stok (compatibilidade, sem wipe);
  // credencial inválida/velha NÃO fecha mais 4003 — é ignorada (auditoria)
  // e o hello cai p/ a identidade automática do aparelho (pid+stok).
  helloAccountAuth(conn, msg);
  // Conta vinculada ao pid exige stok válido (pid sozinho não toma conta
  // de ninguém); pid novo/sem conta cria conta interna automática só
  // depois da admissão na sala (finalizeAutoIdentity), p/ sala cheia não
  // deixar conta órfã sem token entregue. Impersonação: 4003, sem admitir
  // e sem derrubar quem já está conectado.
  if (!resolveDeviceIdentity(conn, msg, pid)) return;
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
    if (msg.vertigo !== undefined) existing.vertigo = bool01(msg.vertigo);
    applyIdentityFields(existing, msg);
    existing.sessionGen = (existing.sessionGen || 0) + 1;
    existing.seq = -1;              // seq pode recomeçar na reconexão
    existing.jumpFree = true;       // 1º state pós-reconexão não sofre anti-salto
    existing.lastSeen = t;
    conn.player = existing; conn.room = room;
    finalizeAutoIdentity(conn, msg, pid);
    existing.accountId = conn.accountId;
    syncGuildTag(conn);
    conn._sessionToken = issueOrRotateToken(pid, t);   // rotaciona a cada hello aceito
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
  finalizeAutoIdentity(conn, msg, pid);
  p.accountId = conn.accountId;
  syncGuildTag(conn);
  conn._sessionToken = issueOrRotateToken(pid, now());
  sendWelcome(conn);
  flushNameError(conn, p);
  room.broadcast({ t: 'player-join', player: playerSnapshot(p) }, pid);
  console.log(`[sala ${roomId}] ${pid} entrou (${room.players.size} na sala)`);
}

function sendWelcome(conn) {
  const room = conn.room;
  const sessionToken = conn._sessionToken || undefined;
  conn._sessionToken = null;   // token só vai no welcome da emissão/rotação
  conn.send({
    t: 'welcome', pid: conn.player.pid, room: room.id, worldId: room.worldId,
    ...(sessionToken ? { sessionToken } : {}),
    serverTs: now(), serverNow: now(), rev: room.rev,
    version: VERSION, requiredClientVersion: REQUIRED_CLIENT_VERSION,
    sessionGen: conn.player.sessionGen || 1,
    protocol: PROTOCOL, caps: CAPS,
    account: accountView(conn),
    act: actSummary(room),
    guild: guildSnapshot(guildOf(conn.accountId), conn.accountId),
    guildInvites: conn.accountId ? [...guilds.values()]
      .filter(g => g.invites[conn.accountId])
      .map(g => ({ guildId: g.id, name: g.name, tag: g.tag,
        by: g.invites[conn.accountId].by })) : [],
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
  p.boatSpeed = Number.isFinite(bs) ? Math.round(clamp(bs, -900, 900)) : 0;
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
// v18.1: caminho legado NÃO-autoritativo DESLIGADO — trade-req exige os
// dois lados com conta+perfil autoritativo (trade-requires-profile); sem
// isso nenhum commit acontece. Ofertas validam posse e ficam em hold
// (não vendem/consomem/ofertam de novo), confirm revalida posse+holds e
// o commit transfere entre perfis atomicamente, com auditoria.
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
    if (!stackable && raw.qty !== undefined && Number(raw.qty) !== 1) {
      return { error: 'invalid-event', message: 'trade-offer: item não empilhável tem qty=1.' };
    }
    if (stackable) {
      qty = Number(raw.qty === undefined ? 1 : raw.qty);
      if (!Number.isInteger(qty) || qty < 1 || qty > 999) {
        return { error: 'invalid-event', message: 'trade-offer: qty deve ser inteiro de 1 a 999.' };
      }
    }
    const item = { kind, id, qty };
    if (uid) item.uid = uid;
    if (kind === 'fish') {
      // v17.2: peixe da oferta validado contra a tabela de espécies
      // (id ou nome precisa existir; raridade/kg/valor plausíveis).
      const fishIdIn = cleanIdStr(dataIn.fishId, 48) || id;
      const nameIn = cleanStr(typeof dataIn.name === 'string' ? dataIn.name : '', 80, '');
      const sp = SPECIES_BY_ID.get(fishIdIn) ||
        (nameIn ? SPECIES_BY_NAME.get(normSpeciesName(nameIn)) : null);
      if (!sp) {
        return { error: 'trade-item-invalid',
                 message: 'trade-offer: espécie do peixe desconhecida do servidor.' };
      }
      if (dataIn.rarity !== undefined && dataIn.rarity !== '' &&
          dataIn.rarity !== sp.rarity) {
        return { error: 'trade-item-invalid',
                 message: 'trade-offer: raridade do peixe não bate com a espécie.' };
      }
      const mutation = cleanStr(typeof dataIn.mutation === 'string' ? dataIn.mutation : '', 48, '');
      const weight = Number(dataIn.weight);
      const value = Number(dataIn.value);
      if (dataIn.weight !== undefined &&
          (!Number.isFinite(weight) || weight <= 0 || weight > sp.maxKg * 3 + 0.1)) {
        return { error: 'trade-item-invalid',
                 message: 'trade-offer: peso do peixe fora do plausível p/ a espécie.' };
      }
      if (dataIn.value !== undefined &&
          (!Number.isFinite(value) || value < 0 || value > sp.baseValue * 64 + 10)) {
        return { error: 'trade-item-invalid',
                 message: 'trade-offer: valor do peixe fora do plausível p/ a espécie.' };
      }
      const name = sp.name;
      item.data = { fishId: sp.id, name, rarity: sp.rarity, mutation,
        weight: Number.isFinite(weight) ? Math.round(weight * 10) / 10 : 0,
        value: Number.isFinite(value) ? Math.round(value) : 0 };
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
           version: tr.version, offerHash: offerHashOf(tr),
           authoritative: !!tr.authoritative, expiresAt: tr.expiresAt };
}
function broadcastTradeState(room, tr) {
  sendToPid(room, tr.a, tradeStateMsg(tr, tr.a));
  sendToPid(room, tr.b, tradeStateMsg(tr, tr.b));
}
function abortTrade(room, tr, reason) {
  if (tr.status !== 'pending' && tr.status !== 'active') return;
  tr.status = 'aborted';
  audit(reason === 'commit-failed' ? 'high' : 'info', 'trade-abort', null,
    null, `${tr.tid} reason=${reason} a=${tr.a} b=${tr.b}`);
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
  // v18.1: NENHUM caminho commita sem perfil autoritativo dos dois lados.
  if (!tr.authoritative) {
    audit('high', 'trade-commit-non-authoritative', null, null, tr.tid);
    abortTrade(room, tr, 'trade-requires-profile');
    return;
  }
  {
    try {
      const infoA = tr.sideInfo[tr.a], infoB = tr.sideInfo[tr.b];
      const accA = accounts.get(infoA.accountId), accB = accounts.get(infoB.accountId);
      const profA = accA && accA.slots[infoA.slotId];
      const profB = accB && accB.slots[infoB.slotId];
      if (!profA || !profB) throw new Error('perfil ausente no commit');
      // revalida holds de OUTRAS trocas (item reservado não commita aqui)
      const otherHoldsA = tradeHoldsFor(infoA.accountId, infoA.slotId, tr.tid);
      const otherHoldsB = tradeHoldsFor(infoB.accountId, infoB.slotId, tr.tid);
      const heldElsewhere = (holds, items) => items.some(item =>
        (item.uid && holds.uids.has(item.uid)) ||
        (item.kind === 'lantern' && holds.uids.has('lantern:' + item.id)) ||
        ((item.kind === 'material' || item.kind === 'potion' || item.kind === 'bait') &&
          (holds.stacks[item.kind + ':' + item.id] || 0) > 0));
      if (heldElsewhere(otherHoldsA, tr.offers[tr.a]) ||
          heldElsewhere(otherHoldsB, tr.offers[tr.b])) {
        throw new Error('item reservado em outra troca');
      }
      // valida os dois lados antes de mover qualquer item
      const checkSide = (profile, items) => {
        for (const item of items) {
          if (item.kind === 'fish' && !profile.fishBag.some(f => f.uid === item.uid)) return false;
          if ((item.kind === 'material' || item.kind === 'potion' || item.kind === 'bait')) {
            const bag = item.kind === 'material' ? profile.materials
              : item.kind === 'potion' ? profile.potions : profile.baits;
            if ((bag[item.id] || 0) < item.qty) return false;
          }
          if (item.kind === 'lantern' && !profile.vertigoLanterns.includes(item.id)) return false;
          if (item.kind === 'treasureMap' &&
              !profile.treasureMaps.some(m => m.uid === item.uid)) return false;
        }
        return true;
      };
      if (!checkSide(profA, tr.offers[tr.a]) || !checkSide(profB, tr.offers[tr.b])) {
        throw new Error('item ausente no commit');
      }
      transferTradeItems(profA, profB, tr.offers[tr.a]);
      transferTradeItems(profB, profA, tr.offers[tr.b]);
      profA.rev++; profB.rev++;
      ledgerAppend(infoA.accountId, infoA.slotId, null, 'trade-commit', {},
        { tid: tr.tid, peer: infoB.accountId, offerHash: offerHashOf(tr) });
      ledgerAppend(infoB.accountId, infoB.slotId, null, 'trade-commit', {},
        { tid: tr.tid, peer: infoA.accountId, offerHash: offerHashOf(tr) });
    } catch (e) {
      audit('high', 'trade-commit-failed', null, null, tr.tid + ': ' + e.message);
      abortTrade(room, tr, 'commit-failed');
      return;
    }
  }
  tr.status = 'committed';
  tr.committedAt = now();
  // commitId estável derivado de tid+versão+par+offerHash: duplicar o
  // confirm depois devolve o MESMO commit (idempotência), nunca um segundo.
  tr.commitId = tr.tid + '-' + tr.version + '-' +
    crypto.createHash('sha256')
      .update(tr.tid + ':' + tr.version + ':' + tr.a + ':' + tr.b + ':' + offerHashOf(tr))
      .digest('hex').slice(0, 16);
  room.tradeAudit.push({ tid: tr.tid, commitId: tr.commitId, a: tr.a, b: tr.b,
                         version: tr.version, at: tr.committedAt,
                         giveA: tr.offers[tr.a], giveB: tr.offers[tr.b] });
  if (room.tradeAudit.length > 500) {
    room.tradeAudit.splice(0, room.tradeAudit.length - 500);
  }
  audit('info', 'trade-commit', null, null,
    `${tr.tid} commit=${tr.commitId} v${tr.version}`);
  saveStateNow('trade-commit');   // idempotência/auditoria sobrevivem a restart
  console.log(`[sala ${room.id}] troca commit ${tr.commitId} ` +
    `${tr.a}(${tr.offers[tr.a].length} itens) <-> ${tr.b}(${tr.offers[tr.b].length} itens) v${tr.version}`);
  sendTradeCommit(room, tr, tr.a);
  sendTradeCommit(room, tr, tr.b);
}
function sendTradeCommit(room, tr, forPid) {
  const other = forPid === tr.a ? tr.b : tr.a;
  const msg = {
    t: 'event', kind: 'trade-commit',
    eid: 'srv-' + crypto.randomBytes(6).toString('hex'),
    from: 'server', serverTs: now(), tid: tr.tid, commitId: tr.commitId,
    version: tr.version, offerHash: offerHashOf(tr),
    authoritative: !!tr.authoritative, peer: other,
    give: tr.offers[forPid], get: tr.offers[other],
  };
  if (tr.authoritative && tr.sideInfo && tr.sideInfo[forPid]) {
    const info = tr.sideInfo[forPid];
    const acc = accounts.get(info.accountId);
    const profile = acc && acc.slots[info.slotId];
    if (profile) { msg.profile = profileView(profile); msg.rev = profile.rev; }
  }
  sendToPid(room, forPid, msg);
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
  if (!target) {
    // v17.2: confirm duplicado de troca já commitada (inclusive após
    // restart, com o par offline) devolve o MESMO commit pelo tid.
    const done = room.trades.get(tid);
    if (done && done.status === 'committed' && kind === 'trade-confirm' &&
        (done.a === p.pid || done.b === p.pid) &&
        (to === (done.a === p.pid ? done.b : done.a))) {
      sendTradeCommit(room, done, p.pid);
      return;
    }
    return conn.sendError('player-not-found', 'Destinatário da troca não está na sala.');
  }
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
    if (tr && tr.status === 'committed') {
      // tid de troca concluída não é reciclado dentro da janela de
      // idempotência — senão o commit antigo sumia e podia duplicar.
      if ((tr.a === p.pid && tr.b === target.pid) ||
          (tr.b === p.pid && tr.a === target.pid)) sendTradeCommit(room, tr, p.pid);
      return conn.sendError('trade-closed', 'Esse tid já foi concluído; use um tid novo p/ outra troca.');
    }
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
    const aAuth = !!(conn.accountId && getProfile(conn));
    const bConn = target.conn;
    const bAuth = !!(bConn && bConn.accountId &&
      accounts.get(bConn.accountId) && accounts.get(bConn.accountId).slots[bConn.slotId]);
    if (!aAuth || !bAuth) {
      audit('warn', 'trade-requires-profile', conn.accountId, p.pid,
        `aAuth=${aAuth} bAuth=${bAuth} peer=${target.pid}`);
      return conn.sendError('trade-requires-profile',
        'Troca exige conta + perfil autoritativo dos DOIS jogadores (crie/importe o perfil no servidor). Troca legada sem perfil foi desligada.');
    }
    if (econLocked) {
      return conn.sendError('economy-locked', 'Economia travada (fail-closed).');
    }
    tr = { tid, a: p.pid, b: target.pid, status: 'pending',
           authoritative: aAuth && bAuth,
           sideInfo: { [p.pid]: { accountId: conn.accountId, slotId: conn.slotId },
                       [target.pid]: { accountId: bConn ? bConn.accountId : null,
                                       slotId: bConn ? bConn.slotId : null } },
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

  if (!tr.authoritative && kind !== 'trade-decline' && kind !== 'trade-cancel') {
    audit('high', 'trade-non-authoritative-blocked', conn.accountId, p.pid,
      `${tr.tid} kind=${kind}`);
    abortTrade(room, tr, 'trade-requires-profile');
    return conn.sendError('trade-requires-profile',
      'Troca sem perfil autoritativo dos dois lados foi desligada.');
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
    let offerItems = res.items;
    if (tr.authoritative) {
      const v = validateAuthoritativeOffer(conn, res.items, tr.tid);
      if (v.error) return conn.sendError(v.error, v.message);
      offerItems = v.items; // holds: itens ficam travados enquanto a oferta vale
    }
    tr.offers[p.pid] = offerItems;
    tr.version++;
    tr.confirmed[tr.a] = false;   // oferta mudou: ninguém confirmou ISTO
    tr.confirmed[tr.b] = false;
    broadcastTradeState(room, tr);
    return;
  }
  if (kind === 'trade-confirm') {
    if (tr.authoritative && msg.offerHash !== offerHashOf(tr)) {
      conn.sendError('trade-version-mismatch',
        'Confirme com o offerHash atual da oferta (troca autoritativa).');
      conn.send(tradeStateMsg(tr, p.pid));
      return;
    }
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
      // v18: registra o unlock nas contas dos dois (claim do local coop)
      for (const pid2 of [other.pid, p.pid]) {
        const pl2 = room.players.get(pid2);
        const acc2 = pl2 && pl2.accountId ? accounts.get(pl2.accountId) : null;
        const prof2 = acc2 && pl2.conn ? acc2.slots[pl2.conn.slotId] : null;
        if (prof2) {
          const list = prof2.progressFlags.coopUnlockedSites || [];
          if (!list.includes(site.id)) list.push(site.id);
          prof2.progressFlags.coopUnlockedSites = list;
          if (!prof2.rebirth.coopUnlocks.includes(unlockId)) {
            prof2.rebirth.coopUnlocks.push(unlockId);
          }
          prof2.rev++;
        }
      }
      saveStateNow('coop-unlock');   // unlock não duplica após restart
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
    // v18: cliente protocol 18 com perfil NÃO anuncia captura: o peixe é
    // sorteado no servidor via catch-ticket/catch-claim. Legado (sem
    // conta/perfil) mantém a validação de plausibilidade da v17.2.
    if (conn.protocol === PROTOCOL && getProfile(conn)) {
      conn.send({ t: 'error', code: 'catch-rejected', kind: 'catch-rejected',
                  eid, reason: 'use-catch-ticket',
                  message: 'Protocolo ' + PROTOCOL + ': use catch-ticket (mordida) + catch-claim; o servidor sorteia o peixe.',
                  serverTs: t });
      return;
    }
    // v17.2: validação de plausibilidade contra a tabela de espécies
    // (espécie/raridade/kg/valor/região/evento/Serpente/taxa). Rejeitada:
    // catch-rejected só p/ quem enviou, NÃO retransmite, NÃO conta na
    // meta, NÃO marca dedupe (pode corrigir e reenviar com o mesmo eid).
    const res = validateCatch(msg, room, p, t);
    if (res.reason) {
      conn.send({ t: 'error', code: 'catch-rejected', kind: 'catch-rejected',
                  eid, reason: res.reason, message: res.message, serverTs: t });
      return;
    }
    const data = res.data;
    room.markSeen(dedupeKey);
    p.lastCatchAt = t;
    p.rate.catch = p.rate.catch.filter(ts => t - ts < 60000);
    p.rate.catch.push(t);
    // meta coletiva autoritativa: conta UMA vez por (pid, eid)
    room.goal.catches += data.copies;
    const part = room.goal.parts.get(p.pid) || { pid: p.pid, n: p.name || 'Pescador', c: 0 };
    part.n = p.name || part.n; part.c += data.copies;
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

function handleAuroraTotem(conn, msg) {
  const room = conn.room;
  // v18: com perfil, o totem é debitado do inventário autoritativo
  // (atômico com a ativação); protocol 18 sem perfil é recusado.
  if (getProfile(conn)) {
    const opId = msg && validOpId(msg.opId) ? msg.opId
      : 'aurora-' + crypto.randomBytes(6).toString('hex');
    return handleEcon(conn, { t: 'econ', opId, kind: 'aurora-totem', payload: {} });
  }
  if (conn.protocol === PROTOCOL) {
    return conn.sendError('no-profile',
      'Protocolo 18: Totem de Aurora exige conta+perfil (débito autoritativo).');
  }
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
  if (t === 'auth-recover') return handleAuthRecover(conn, msg);
  if (!conn.player) return conn.sendError('not-joined', 'Envie {t:"hello",...} antes de qualquer outra mensagem.');
  // Recursos autoritativos exigem protocol 19 (cliente v18.4.0): legado de
  // presença não mexe em economia/pesca/perfil — erro claro, sem simular.
  const AUTHORITATIVE = new Set(['auth-register', 'auth-revoke',
    'profile-import', 'profile-auto-sync', 'profile-revalidate',
    'profile-create-native', 'catch-cancel', 'catch-status',
    'catch-progress', 'profile-sync', 'claim-ack', 'econ', 'catch-ticket',
    'catch-claim', 'act', 'guild']); // aurora-totem legado tem regra própria
  if (AUTHORITATIVE.has(t) && conn.protocol !== PROTOCOL) {
    metricInc('protocolRejected');
    return conn.send({ t: 'error', code: 'protocol-outdated',
      type: 'protocol-outdated',
      message: 'Este recurso exige Ocean Odyssey v' + REQUIRED_CLIENT_VERSION +
        ' (protocol ' + PROTOCOL + '). Atualize o jogo.',
      requiredProtocol: PROTOCOL,
      requiredClientVersion: REQUIRED_CLIENT_VERSION,
      serverVersion: VERSION, serverNow: now() });
  }
  switch (t) {
    case 'state': return handleState(conn, msg);
    case 'chat': return handleChat(conn, msg);
    case 'event': return handleEvent(conn, msg);
    case 'aurora-totem': return handleAuroraTotem(conn, msg);
    case 'auth-register': return handleAuthRegister(conn, msg);
    case 'auth-revoke': return handleAuthRevoke(conn, msg);
    case 'profile-import': return handleProfileImport(conn, msg);
    case 'profile-auto-sync': return handleProfileAutoSync(conn, msg);
    case 'profile-revalidate': return handleProfileRevalidate(conn, msg);
    case 'profile-create-native': return handleProfileCreateNative(conn, msg);
    case 'catch-cancel': return handleCatchCancel(conn, msg);
    case 'catch-status': return handleCatchStatus(conn, msg);
    case 'catch-progress': return handleCatchProgress(conn, msg);
    case 'profile-sync': return handleProfileSync(conn, msg);
    case 'claim-ack': return handleClaimAck(conn, msg);
    case 'econ': return handleEcon(conn, msg);
    case 'catch-ticket': return handleCatchTicket(conn, msg);
    case 'catch-claim': return handleCatchClaim(conn, msg);
    case 'act': return handleAct(conn, msg);
    case 'guild': return handleGuild(conn, msg);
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


// ============================================================ v18.1.0
// Contas autoritativas, economia, catch-ticket, atividades e guildas.
// Catálogo abaixo GERADO a partir do cliente v17.2 (RODS_DATA, BAITS_DATA,
// BOATS_DATA, POTIONS_DATA, VERTIGO_LANTERNS, MATERIALS_DATA,
// CRAFTING_RECIPES, COMPANIONS_DATA, BOSSES_DATA, REBIRTH_DISCOVERIES,
// REBIRTH_MYSTERIES, QUESTS_DATA, MATERIAL_QUESTS, MERCHANT_BROTHERS,
// REGION_MATERIAL_DROPS, MUTATIONS, ENCHANTMENTS, REGIONS, TITLES_DATA,
// ACHIEVEMENTS_DATA, FISH_DATABASE favBait/prefs/shape, ROD_WORLD).
// Preço/recompensa é SEMPRE calculado aqui; valor vindo do cliente é
// ignorado (ou só aceito como teto saneado na importação).
const CAT = {"rods":{"improvisada":{"price":0,"luck":0,"maxKg":20,"tier":1,"req":1,"place":"porto","lure":8,"ctrl":16,"res":10,"prog":0,"dist":85,"cat":"Inicial"},"madeira":{"price":150,"luck":3,"maxKg":45,"tier":1,"req":1,"place":"porto","lure":14,"ctrl":18,"res":16,"prog":0,"dist":92,"cat":"Básica"},"bambu":{"price":360,"luck":5,"maxKg":70,"tier":1,"req":1,"place":"palmeiras","lure":26,"ctrl":19,"res":14,"prog":2,"dist":98,"cat":"Básica"},"pescador":{"price":750,"luck":8,"maxKg":130,"tier":1,"req":1,"place":"porto","lure":22,"ctrl":22,"res":24,"prog":3,"dist":108,"cat":"Básica"},"reforcada":{"price":1450,"luck":10,"maxKg":320,"tier":2,"req":10,"place":"naufragios","lure":28,"ctrl":23,"res":42,"prog":0,"dist":112,"cat":"Intermediária"},"carbono":{"price":2700,"luck":12,"maxKg":420,"tier":2,"req":10,"place":"porto","lure":42,"ctrl":24,"res":30,"prog":0,"dist":126,"cat":"Intermediária"},"marinha":{"price":4400,"luck":19,"maxKg":650,"tier":2,"req":10,"place":"recife","lure":40,"ctrl":26,"res":36,"prog":4,"dist":120,"cat":"Intermediária"},"mares":{"price":6900,"luck":21,"maxKg":950,"tier":3,"req":25,"place":"submersa","lure":52,"ctrl":28,"res":44,"prog":0,"dist":132,"cat":"Avançada"},"cristal":{"price":10500,"luck":29,"maxKg":1300,"tier":3,"req":25,"place":"cristalina","lure":46,"ctrl":29,"res":42,"prog":2,"dist":126,"cat":"Avançada"},"glacial":{"price":15500,"luck":30,"maxKg":1800,"tier":3,"req":25,"place":"glacial","lure":50,"ctrl":34,"res":72,"prog":0,"dist":130,"cat":"Avançada"},"vulcanica":{"price":21800,"luck":35,"maxKg":2600,"tier":3,"req":25,"place":"vulcanica","lure":54,"ctrl":27,"res":78,"prog":0,"dist":134,"cat":"Especial"},"eletrica":{"price":29200,"luck":37,"maxKg":3200,"tier":3,"req":25,"place":"tempestades","lure":68,"ctrl":31,"res":52,"prog":0,"dist":142,"cat":"Especial"},"fantasma":{"price":39800,"luck":50,"maxKg":4100,"tier":3,"req":25,"place":"fantasma","lure":58,"ctrl":34,"res":58,"prog":3,"dist":148,"cat":"Especial"},"tempestades":{"price":53500,"luck":50,"maxKg":5600,"tier":4,"req":45,"place":"tempestades","lure":72,"ctrl":35,"res":66,"prog":8,"dist":150,"cat":"Épica"},"guardiao":{"price":67500,"luck":53,"maxKg":8200,"tier":4,"req":45,"place":"submersa","lure":64,"ctrl":42,"res":104,"prog":0,"dist":146,"cat":"Épica"},"profundezas":{"price":89000,"luck":55,"maxKg":12500,"tier":4,"req":45,"place":"vertigo","lure":60,"ctrl":36,"res":96,"prog":6,"dist":158,"cat":"Vertigo"},"lunar":{"price":114000,"luck":70,"maxKg":15000,"tier":4,"req":45,"place":"fantasma","lure":76,"ctrl":40,"res":84,"prog":5,"dist":156,"cat":"Lendária"},"solar":{"price":121000,"luck":67,"maxKg":16500,"tier":4,"req":45,"place":"vulcanica","lure":78,"ctrl":38,"res":88,"prog":7,"dist":158,"cat":"Lendária"},"eclipse":{"price":158000,"luck":83,"maxKg":22000,"tier":4,"req":45,"place":"santuario","lure":82,"ctrl":42,"res":96,"prog":6,"dist":164,"cat":"Lendária"},"abissal":{"price":208000,"luck":86,"maxKg":36000,"tier":4,"req":45,"place":"vertigo","lure":66,"ctrl":30,"res":138,"prog":4,"dist":170,"cat":"Vertigo"},"espectral":{"price":262000,"luck":99,"maxKg":42000,"tier":5,"req":65,"place":"fantasma","lure":88,"ctrl":44,"res":104,"prog":5,"dist":168,"cat":"Mítica"},"draconica":{"price":335000,"luck":110,"maxKg":58000,"tier":5,"req":65,"place":"vulcanica","lure":90,"ctrl":43,"res":132,"prog":4,"dist":172,"cat":"Mítica"},"prismatica":{"price":382000,"luck":101,"maxKg":64000,"tier":5,"req":65,"place":"vertigo","lure":80,"ctrl":46,"res":118,"prog":5,"dist":176,"cat":"Vertigo"},"celestial":{"price":422000,"luck":132,"maxKg":68000,"tier":5,"req":65,"place":"cristalina","lure":96,"ctrl":47,"res":116,"prog":7,"dist":178,"cat":"Mítica"},"leviata":{"price":532000,"luck":142,"maxKg":98000,"tier":5,"req":65,"place":"santuario","lure":100,"ctrl":45,"res":152,"prog":3,"dist":182,"cat":"Ancestral"},"vertigem":{"price":650000,"luck":76,"maxKg":150000,"tier":6,"req":85,"place":"vertigo","lure":64,"ctrl":45,"res":176,"prog":0,"dist":190,"cat":"Relíquia Vertigo"},"oceano":{"price":668000,"luck":159,"maxKg":125000,"tier":5,"req":65,"place":"santuario","lure":108,"ctrl":50,"res":140,"prog":0,"dist":186,"cat":"Ancestral"},"estrelas":{"price":845000,"luck":185,"maxKg":170000,"tier":5,"req":65,"place":"cristalina","lure":104,"ctrl":49,"res":146,"prog":6,"dist":190,"cat":"Ancestral"},"abismo_et":{"price":1100000,"luck":208,"maxKg":260000,"tier":6,"req":85,"place":"abismo","lure":112,"ctrl":51,"res":176,"prog":7,"dist":196,"cat":"Secreta"},"rei_mares":{"price":1430000,"luck":219,"maxKg":390000,"tier":6,"req":85,"place":"santuario","lure":116,"ctrl":52,"res":168,"prog":5,"dist":198,"cat":"Secreta"},"cronos":{"price":1860000,"luck":232,"maxKg":560000,"tier":6,"req":85,"place":"fantasma","lure":128,"ctrl":50,"res":184,"prog":0,"dist":202,"cat":"Secreta"},"primordial":{"price":2380000,"luck":272,"maxKg":900000,"tier":6,"req":85,"place":"santuario","lure":132,"ctrl":54,"res":214,"prog":8,"dist":208,"cat":"Secreta"},"atlantida_rod":{"price":2820000,"luck":316,"maxKg":1200000,"tier":7,"req":90,"place":"crafting","lure":138,"ctrl":52,"res":226,"prog":0,"dist":212,"cat":"Relíquia"},"celestial_rod":{"price":3300000,"luck":294,"maxKg":1450000,"tier":7,"req":95,"place":"crafting","lure":146,"ctrl":55,"res":218,"prog":0,"dist":218,"cat":"Relíquia"},"magma_rod":{"price":3060000,"luck":297,"maxKg":1750000,"tier":7,"req":92,"place":"crafting","lure":134,"ctrl":50,"res":252,"prog":0,"dist":214,"cat":"Relíquia"},"espectro_nav":{"price":2670000,"luck":280,"maxKg":1100000,"tier":7,"req":88,"place":"crafting","lure":130,"ctrl":53,"res":210,"prog":0,"dist":210,"cat":"Relíquia"},"relampago_preso":{"price":480000,"luck":96,"maxKg":52000,"tier":5,"req":55,"place":"crafting","lure":84,"ctrl":42,"res":110,"prog":4,"dist":168,"cat":"Especial"},"espelho_calmo":{"price":520000,"luck":104,"maxKg":60000,"tier":5,"req":58,"place":"crafting","lure":78,"ctrl":46,"res":118,"prog":0,"dist":166,"cat":"Especial"},"mare_faminta":{"price":450000,"luck":88,"maxKg":48000,"tier":5,"req":52,"place":"crafting","lure":92,"ctrl":40,"res":100,"prog":5,"dist":170,"cat":"Especial"},"farol":{"price":760000,"luck":128,"maxKg":90000,"tier":6,"req":68,"place":"crafting","lure":88,"ctrl":47,"res":126,"prog":6,"dist":178,"cat":"Especial"}},"boats":{"jangada":0,"canoa":350,"madeira":900,"pesca":2200,"veleiro":4500,"lancha":8500,"exploracao":15000,"alta_vel":26000,"glacial":42000,"blindado":68000,"vulcanico":105000,"fantasma":165000,"abissal":250000,"celestial":380000,"leviata_ship":600000},"lanterns":{"lamp_brasa":{"price":25000,"craft":false},"lamp_coral":{"price":55000,"craft":false},"lamp_cristal":{"price":115000,"craft":false},"lamp_abissal":{"price":220000,"craft":false},"lamp_oraculo":{"price":380000,"craft":false},"lamp_coracao":{"price":568000,"craft":false},"lamp_fantasma":{"price":0,"craft":true}},"baits":{"minhoca":{"price":8,"luck":6,"mut":0,"lure":14,"ctrl":3,"res":2},"larva":{"price":14,"luck":12,"mut":1,"lure":20,"ctrl":4,"res":3},"alga":{"price":18,"luck":14,"mut":2,"lure":16,"ctrl":8,"res":5},"camarao":{"price":28,"luck":24,"mut":3,"lure":25,"ctrl":6,"res":7},"sardinha":{"price":42,"luck":32,"mut":3,"lure":28,"ctrl":6,"res":10},"peixe_peq":{"price":55,"luck":38,"mut":4,"lure":32,"ctrl":8,"res":12},"lula":{"price":75,"luck":50,"mut":6,"lure":36,"ctrl":10,"res":16},"luminosa":{"price":110,"luck":65,"mut":12,"lure":44,"ctrl":12,"res":15},"magnetica":{"price":140,"luck":72,"mut":14,"lure":40,"ctrl":14,"res":18},"cristalina":{"price":190,"luck":90,"mut":24,"lure":46,"ctrl":16,"res":20},"vulcanica":{"price":320,"luck":88,"mut":20,"lure":54,"ctrl":27,"res":78},"glacial":{"price":280,"luck":76,"mut":20,"lure":50,"ctrl":34,"res":72},"abissal":{"price":900,"luck":214,"mut":28,"lure":66,"ctrl":30,"res":138},"espectral":{"price":1400,"luck":248,"mut":35,"lure":88,"ctrl":44,"res":104},"lendaria":{"price":2200,"luck":260,"mut":45,"lure":82,"ctrl":30,"res":45}},"potions":{"luck_1":{"cost":5000,"cat":"luck","tier":1,"bonus":0.25,"dur":300},"luck_2":{"cost":10000,"cat":"luck","tier":2,"bonus":0.5,"dur":300},"luck_3":{"cost":15000,"cat":"luck","tier":3,"bonus":0.75,"dur":300},"xp_1":{"cost":5000,"cat":"xp","tier":1,"bonus":0.25,"dur":300},"xp_2":{"cost":10000,"cat":"xp","tier":2,"bonus":0.5,"dur":300},"xp_3":{"cost":15000,"cat":"xp","tier":3,"bonus":0.75,"dur":300},"lure_1":{"cost":5000,"cat":"lure","tier":1,"bonus":0.25,"dur":300},"lure_2":{"cost":10000,"cat":"lure","tier":2,"bonus":0.5,"dur":300},"lure_3":{"cost":15000,"cat":"lure","tier":3,"bonus":0.75,"dur":300}},"materials":["perola","coral_arcano","minerio_magma","oricalco","fragmento_est","essencia_fant","escama_chefe","madeira_flutuante","fibra_palmeira","areia_dourada","concha_ressonante","minerio_gelido","cinza_vulcanica","escama_cristalina","fio_espectral","ambar_abissal","nucleo_tempestade","osso_leviata"],"recipes":{"craft_suit_thermal":{"coins":12000,"req":20,"mats":{"minerio_magma":3,"perola":2},"effect":"thermalSuit","rod":null,"lantern":null,"bait":null,"potion":null},"craft_suit_omni":{"coins":455000,"req":50,"mats":{"minerio_magma":8,"perola":6,"fragmento_est":4,"escama_chefe":1},"effect":"omniSuit","rod":null,"lantern":null,"bait":null,"potion":null},"craft_lantern_abyss":{"coins":8500,"req":15,"mats":{"perola":3,"coral_arcano":2},"effect":"abyssLantern","rod":null,"lantern":null,"bait":null,"potion":null},"craft_sonar_boat":{"coins":18000,"req":25,"mats":{"oricalco":2,"fragmento_est":2},"effect":"boatRadar","rod":null,"lantern":null,"bait":null,"potion":null},"craft_bait_astral":{"coins":2200,"req":10,"mats":{"fragmento_est":1,"perola":1},"effect":null,"rod":null,"lantern":null,"bait":["lendaria",5],"potion":null},"craft_bait_ignea":{"coins":1400,"req":15,"mats":{"minerio_magma":1},"effect":null,"rod":null,"lantern":null,"bait":["vulcanica",8],"potion":null},"craft_rod_atlantis":{"coins":450000,"req":90,"mats":{"oricalco":5,"perola":5,"escama_chefe":1},"effect":null,"rod":"atlantida_rod","lantern":null,"bait":null,"potion":null},"craft_rod_magma":{"coins":480000,"req":92,"mats":{"minerio_magma":6,"escama_chefe":1},"effect":null,"rod":"magma_rod","lantern":null,"bait":null,"potion":null},"craft_rod_leme":{"coins":420000,"req":88,"mats":{"essencia_fant":6,"escama_chefe":1},"effect":null,"rod":"espectro_nav","lantern":null,"bait":null,"potion":null},"craft_rod_lira":{"coins":520000,"req":95,"mats":{"fragmento_est":8,"perola":4,"escama_chefe":1},"effect":null,"rod":"celestial_rod","lantern":null,"bait":null,"potion":null},"craft_rod_relampago":{"coins":120000,"req":55,"mats":{"nucleo_tempestade":4,"fio_espectral":2,"madeira_flutuante":6},"effect":null,"rod":"relampago_preso","lantern":null,"bait":null,"potion":null},"craft_rod_espelho":{"coins":140000,"req":58,"mats":{"escama_cristalina":6,"ambar_abissal":2,"concha_ressonante":4},"effect":null,"rod":"espelho_calmo","lantern":null,"bait":null,"potion":null},"craft_rod_mare":{"coins":90000,"req":52,"mats":{"concha_ressonante":6,"areia_dourada":8,"coral_arcano":3},"effect":null,"rod":"mare_faminta","lantern":null,"bait":null,"potion":null},"craft_rod_farol":{"coins":260000,"req":68,"mats":{"fragmento_est":4,"escama_cristalina":4,"ambar_abissal":2},"effect":null,"rod":"farol","lantern":null,"bait":null,"potion":null},"craft_lamp_fantasma":{"coins":300000,"req":70,"mats":{"fio_espectral":6,"ambar_abissal":4,"fragmento_est":3,"escama_chefe":1},"effect":null,"rod":null,"lantern":"lamp_fantasma","bait":null,"potion":null},"craft_bait_espectral":{"coins":6000,"req":40,"mats":{"fio_espectral":1,"essencia_fant":1},"effect":null,"rod":null,"lantern":null,"bait":["espectral",6],"potion":null},"craft_potion_luck":{"coins":9000,"req":35,"mats":{"escama_cristalina":2,"areia_dourada":4},"effect":null,"rod":null,"lantern":null,"bait":null,"potion":["luck_3",2]},"craft_potion_xp":{"coins":9000,"req":35,"mats":{"concha_ressonante":3,"fibra_palmeira":4},"effect":null,"rod":null,"lantern":null,"bait":null,"potion":["xp_3",2]}},"companions":{"comp_explorador":{"cost":45000,"req":8,"bonus":"treasure"},"comp_biologa":{"cost":65000,"req":12,"bonus":"xp"},"comp_navegador":{"cost":90000,"req":18,"bonus":"speed"},"comp_engenheiro":{"cost":140000,"req":25,"bonus":"boss"},"comp_mergulhador":{"cost":180000,"req":30,"bonus":"oxygen"}},"bosses":{"boss_leviata":{"region":"santuario","minLevel":45,"maxHp":1200,"coins":35000,"xp":12000,"relics":4,"damage":[14,19]},"boss_kraken":{"region":"tempestades","minLevel":35,"maxHp":950,"coins":24000,"xp":8500,"relics":3,"damage":[12,16]},"boss_abissal":{"region":"abismo","minLevel":40,"maxHp":1050,"coins":28000,"xp":9800,"relics":3,"damage":[18,24]},"boss_fantasma":{"region":"cemiterio","minLevel":50,"maxHp":1350,"coins":42000,"xp":14500,"relics":5,"damage":[13,18]},"boss_atlantida":{"region":"atlantida","minLevel":55,"maxHp":1500,"coins":52000,"xp":18000,"relics":6,"damage":[20,27]}},"discoveries":{"disc_porto":{"region":"porto","angle":2.35,"coins":900,"mat":["madeira_flutuante",3],"coop":false},"disc_palmeiras":{"region":"palmeiras","angle":-0.7,"coins":1400,"mat":["concha_ressonante",2],"coop":false},"disc_recife":{"region":"recife","angle":1.15,"coins":2200,"mat":["coral_arcano",2],"coop":false},"disc_naufragios":{"region":"naufragios","angle":0.45,"coins":3200,"mat":["perola",1],"coop":false},"disc_vulcanica":{"region":"vulcanica","angle":2.9,"coins":5200,"mat":["cinza_vulcanica",3],"coop":false},"disc_glacial":{"region":"glacial","angle":-1.9,"coins":6800,"mat":["minerio_gelido",3],"coop":false},"disc_submersa":{"region":"submersa","angle":0.9,"coins":8400,"mat":["coral_arcano",3],"coop":false},"disc_cristalina":{"region":"cristalina","angle":-2.6,"coins":11000,"mat":["escama_cristalina",2],"coop":false},"disc_tempestades":{"region":"tempestades","angle":1.8,"coins":14000,"mat":["nucleo_tempestade",1],"coop":false},"disc_abismo":{"region":"abismo","angle":-0.25,"coins":18000,"mat":["ambar_abissal",1],"coop":false},"disc_fantasma":{"region":"fantasma","angle":2.1,"coins":22000,"mat":["fio_espectral",1],"coop":false},"disc_santuario":{"region":"santuario","angle":-1.2,"coins":30000,"mat":["osso_leviata",1],"coop":true},"disc_atlantida":{"region":"atlantida","angle":0.2,"coins":42000,"mat":["oricalco",1],"coop":true},"disc_celestial":{"region":"celestial","angle":-2.2,"coins":52000,"mat":["fragmento_est",2],"coop":false},"disc_fenda":{"region":"fenda_vulc","angle":1.45,"coins":48000,"mat":["minerio_magma",2],"coop":false},"disc_cemiterio":{"region":"cemiterio","angle":-0.95,"coins":36000,"mat":["essencia_fant",2],"coop":true}},"mysteries":{"mist_tres_arcos":{"clues":["disc_porto","disc_vulcanica","disc_atlantida"],"coins":60000,"mat":["oricalco",2]},"mist_mesa":{"clues":["disc_glacial","disc_cemiterio","disc_santuario"],"coins":80000,"mat":["perola",3]},"mist_mare":{"clues":["disc_palmeiras","disc_recife","disc_abismo"],"coins":50000,"mat":["concha_ressonante",4]},"mist_carta":{"clues":["disc_naufragios","disc_celestial","disc_cristalina"],"coins":70000,"mat":["fragmento_est",3]}},"quests":{"q1":{"type":"catch_any","target":3,"coins":200,"xp":150,"bait":["camarao",5]},"q2":{"type":"regions","target":3,"coins":500,"xp":350,"bait":["sardinha",6]},"q3":{"type":"catch_rare","target":2,"coins":1400,"xp":800,"bait":null},"q4":{"type":"species","target":15,"coins":3200,"xp":1600,"bait":null},"q5":{"type":"mutation","target":1,"coins":4000,"xp":2100,"bait":["cristalina",5]},"q6":{"type":"legendary","target":1,"coins":14000,"xp":6000,"bait":null},"vq1":{"type":"vertigo_enter","target":1,"coins":18000,"xp":7500,"bait":["abissal",8]},"vq2":{"type":"vertigo_catch","target":1,"coins":24000,"xp":9500,"bait":null},"vq3":{"type":"vertigo_pockets","target":2,"coins":30000,"xp":11000,"bait":["espectral",6]},"vq4":{"type":"vertigo_catch","target":8,"coins":45000,"xp":16000,"bait":null},"vq5":{"type":"vertigo_rare","target":3,"coins":65000,"xp":22000,"bait":["lendaria",5]},"vq6":{"type":"vertigo_species","target":10,"coins":95000,"xp":32000,"bait":null},"vq7":{"type":"vertigo_legend","target":1,"coins":145000,"xp":48000,"bait":null},"vq8":{"type":"vertigo_species","target":16,"coins":220000,"xp":75000,"bait":null}},"matQuests":{"mq_tempestade":{"region":"tempestades","kind":"fishRarity","rarity":"Raro","mat":null,"qty":3,"rewardMat":"nucleo_tempestade","rewardQty":1,"cooldownMs":21600000},"mq_santuario":{"region":"santuario","kind":"material","rarity":null,"mat":"areia_dourada","qty":5,"rewardMat":"osso_leviata","rewardQty":1,"cooldownMs":43200000},"mq_abismo":{"region":"abismo","kind":"fishRarity","rarity":"Epico","mat":null,"qty":2,"rewardMat":"ambar_abissal","rewardQty":1,"cooldownMs":21600000},"mq_fantasma":{"region":"fantasma","kind":"material","rarity":null,"mat":"concha_ressonante","qty":4,"rewardMat":"fio_espectral","rewardQty":1,"cooldownMs":21600000},"mq_cristalina":{"region":"cristalina","kind":"fishRarity","rarity":"Raro","mat":null,"qty":3,"rewardMat":"escama_cristalina","rewardQty":2,"cooldownMs":14400000},"mq_porto":{"region":"porto","kind":"material","rarity":null,"mat":"madeira_flutuante","qty":4,"rewardMat":"concha_ressonante","rewardQty":2,"cooldownMs":7200000}},"merchant":{"porto":[["bait","minhoca",5,32],["bait","larva",5,56],["mat","madeira_flutuante",1,990],["mat","fibra_palmeira",1,880]],"palmeiras":[["bait","larva",5,60],["bait","alga",5,120],["mat","fibra_palmeira",1,770],["mat","concha_ressonante",1,2860]],"recife":[["bait","camarao",5,180],["mat","concha_ressonante",1,2640],["mat","coral_arcano",1,9900]],"naufragios":[["bait","sardinha",5,260],["mat","madeira_flutuante",1,770],["potion","luck_1",1,450]],"vulcanica":[["bait","vulcanica",5,900],["mat","cinza_vulcanica",1,3520],["potion","lure_1",1,450]],"glacial":[["bait","glacial",5,900],["mat","minerio_gelido",1,3740],["potion","xp_1",1,450]],"submersa":[["bait","alga",5,110],["mat","coral_arcano",1,9350],["mat","fibra_palmeira",1,825]],"cristalina":[["bait","cristalina",5,1100],["mat","escama_cristalina",1,15400],["potion","luck_2",1,1400]],"tempestades":[["bait","magnetica",5,700],["mat","madeira_flutuante",1,935],["potion","lure_2",1,1400]],"abismo":[["bait","abissal",5,1600],["mat","ambar_abissal",1,57200],["potion","luck_2",1,1500]],"fantasma":[["bait","espectral",5,1800],["bait","luminosa",5,800],["mat","fio_espectral",1,52800]],"santuario":[["bait","lendaria",3,6000],["mat","osso_leviata",1,264000],["potion","luck_3",1,4200]],"atlantida":[["bait","abissal",5,1500],["mat","oricalco",1,198000],["potion","xp_3",1,4200]],"celestial":[["bait","luminosa",5,750],["mat","fragmento_est",1,71500],["potion","lure_3",1,4200]],"fenda_vulc":[["bait","vulcanica",5,850],["mat","cinza_vulcanica",1,3300],["mat","minerio_magma",1,57200]],"cemiterio":[["bait","espectral",5,1700],["mat","fio_espectral",1,50600],["mat","essencia_fant",1,57200]]},"regionDrops":{"porto":[["madeira_flutuante",5],["fibra_palmeira",4],["areia_dourada",3]],"palmeiras":[["fibra_palmeira",5],["concha_ressonante",3],["areia_dourada",4]],"recife":[["concha_ressonante",4],["coral_arcano",3],["areia_dourada",3]],"naufragios":[["madeira_flutuante",6],["perola",2]],"vulcanica":[["cinza_vulcanica",5],["minerio_magma",2]],"glacial":[["minerio_gelido",6],["perola",2]],"submersa":[["coral_arcano",4],["fibra_palmeira",3],["madeira_flutuante",3]],"cristalina":[["escama_cristalina",5],["fragmento_est",2]],"tempestades":[["nucleo_tempestade",3],["madeira_flutuante",4]],"abismo":[["ambar_abissal",3],["perola",3]],"fantasma":[["fio_espectral",3],["essencia_fant",3]],"santuario":[["osso_leviata",2],["areia_dourada",3],["perola",2]],"atlantida":[["oricalco",2],["perola",3],["escama_cristalina",2]],"celestial":[["fragmento_est",3],["escama_cristalina",3]],"fenda_vulc":[["cinza_vulcanica",4],["minerio_magma",3]],"cemiterio":[["fio_espectral",3],["essencia_fant",3],["madeira_flutuante",3]],"vertigo":[["fio_espectral",3],["ambar_abissal",3],["perola",2]],"ocean":[["madeira_flutuante",4],["concha_ressonante",2],["areia_dourada",2]]},"mutations":[{"id":"none","name":"Normal","mult":1,"chance":0,"weightMult":1},{"id":"brilhante","name":"Brilhante","mult":1.5,"chance":0.09,"weightMult":1},{"id":"shiny","name":"Shiny","mult":1.8,"chance":0.02,"weightMult":1},{"id":"sparkling","name":"Sparkling","mult":2.4,"chance":0.012,"weightMult":1},{"id":"dourado","name":"Dourado","mult":2.2,"chance":0.055,"weightMult":1},{"id":"albino","name":"Albino","mult":2,"chance":0.045,"weightMult":1},{"id":"darkened","name":"Darkened","mult":2.6,"chance":0.01,"weightMult":1.1},{"id":"cristalino","name":"Cristalino","mult":2.6,"chance":0.038,"weightMult":1},{"id":"eletrico","name":"Electric","mult":3,"chance":0.028,"weightMult":1},{"id":"congelado","name":"Congelado","mult":3.2,"chance":0.022,"weightMult":1},{"id":"translucent","name":"Translucent","mult":3.4,"chance":0.004,"weightMult":0.9},{"id":"flamejante","name":"Flamejante","mult":3.5,"chance":0.018,"weightMult":1},{"id":"purified","name":"Purified","mult":3.8,"chance":0.003,"weightMult":0.95},{"id":"espectral","name":"Espectral","mult":4.2,"chance":0.012,"weightMult":1},{"id":"chaotic","name":"Chaotic","mult":4.5,"chance":0,"weightMult":1},{"id":"sombrio","name":"Sombrio","mult":4.8,"chance":0.008,"weightMult":1},{"id":"perolado","name":"Perolado","mult":5.4,"chance":0.006,"weightMult":1},{"id":"sanguine","name":"Sanguine","mult":5.5,"chance":0,"weightMult":1.15},{"id":"celestial","name":"Celestial","mult":6.2,"chance":0.004,"weightMult":1},{"id":"atlante","name":"Atlante","mult":6.5,"chance":0,"weightMult":1},{"id":"cosmico","name":"Cósmico","mult":7.5,"chance":0.0025,"weightMult":1},{"id":"estelar","name":"Estelar","mult":8.2,"chance":0.002,"weightMult":1},{"id":"abissal","name":"Abyssal","mult":9,"chance":0.0015,"weightMult":1},{"id":"ancestral","name":"Ancestral","mult":12,"chance":0.0008,"weightMult":1},{"id":"hexed","name":"Hexed","mult":3,"chance":0.005,"weightMult":1}],"enchants":{"abyssal":{"luckPct":0,"mutRel":0,"xpMult":1,"weightMult":1,"dupAdd":0,"maxKgAdd":0,"durabilityAdd":0,"special":"abyssal","lurePct":0,"progPct":0,"ctrlAdd":0,"resPct":0,"distAdd":0,"baitEff":0},"blessed":{"luckPct":0,"mutRel":0,"xpMult":1,"weightMult":1,"dupAdd":0,"maxKgAdd":0,"durabilityAdd":0,"special":"blessed","lurePct":0.05,"progPct":0.05,"ctrlAdd":0,"resPct":0,"distAdd":0,"baitEff":0},"breezed":{"luckPct":0.5,"mutRel":0,"xpMult":1,"weightMult":1,"dupAdd":0,"maxKgAdd":0,"durabilityAdd":0,"special":"breezed","lurePct":0.2,"progPct":0.1,"ctrlAdd":0,"resPct":0,"distAdd":0,"baitEff":0},"chaotic":{"luckPct":0,"mutRel":0,"xpMult":1,"weightMult":1,"dupAdd":0,"maxKgAdd":0,"durabilityAdd":0,"special":"chaotic","lurePct":0,"progPct":0,"ctrlAdd":0,"resPct":0,"distAdd":0,"baitEff":0},"chronos":{"luckPct":0,"mutRel":0,"xpMult":1,"weightMult":1,"dupAdd":0,"maxKgAdd":0,"durabilityAdd":0,"special":"chronos","lurePct":0,"progPct":0,"ctrlAdd":0,"resPct":0,"distAdd":0,"baitEff":0},"clever":{"luckPct":0,"mutRel":0,"xpMult":2.25,"weightMult":1,"dupAdd":0,"maxKgAdd":0,"durabilityAdd":0,"special":null,"lurePct":0,"progPct":0,"ctrlAdd":0,"resPct":0,"distAdd":0,"baitEff":0},"controlled":{"luckPct":0,"mutRel":0,"xpMult":1,"weightMult":1,"dupAdd":0,"maxKgAdd":0,"durabilityAdd":0,"special":null,"lurePct":0,"progPct":0,"ctrlAdd":0.15,"resPct":0,"distAdd":0,"baitEff":0},"divine":{"luckPct":0.5,"mutRel":0,"xpMult":1,"weightMult":1,"dupAdd":0,"maxKgAdd":0,"durabilityAdd":0,"special":null,"lurePct":0.25,"progPct":0,"ctrlAdd":0,"resPct":0.2,"distAdd":0,"baitEff":0},"flashline":{"luckPct":0,"mutRel":0,"xpMult":1,"weightMult":1,"dupAdd":0,"maxKgAdd":0,"durabilityAdd":0,"special":"flashline","lurePct":0,"progPct":0,"ctrlAdd":0,"resPct":0,"distAdd":0,"baitEff":0},"ghastly":{"luckPct":0,"mutRel":0,"xpMult":1,"weightMult":1,"dupAdd":0.1,"maxKgAdd":0,"durabilityAdd":0,"special":"ghastly","lurePct":0,"progPct":0,"ctrlAdd":0,"resPct":0,"distAdd":0,"baitEff":0},"hasty":{"luckPct":0,"mutRel":0,"xpMult":1,"weightMult":1,"dupAdd":0,"maxKgAdd":0,"durabilityAdd":0,"special":null,"lurePct":0.55,"progPct":0,"ctrlAdd":0,"resPct":0,"distAdd":0,"baitEff":0},"hunter":{"luckPct":0,"mutRel":0,"xpMult":1,"weightMult":1,"dupAdd":0,"maxKgAdd":0,"durabilityAdd":0,"special":null,"lurePct":0,"progPct":0,"ctrlAdd":0,"resPct":0,"distAdd":0,"baitEff":0},"insight":{"luckPct":0,"mutRel":0,"xpMult":1.5,"weightMult":1,"dupAdd":0,"maxKgAdd":0,"durabilityAdd":0,"special":"insight","lurePct":0.3,"progPct":0,"ctrlAdd":0,"resPct":0,"distAdd":0,"baitEff":0},"long":{"luckPct":0,"mutRel":0,"xpMult":1,"weightMult":1,"dupAdd":0,"maxKgAdd":0,"durabilityAdd":0,"special":null,"lurePct":0,"progPct":0.15,"ctrlAdd":0,"resPct":0.35,"distAdd":150,"baitEff":0},"lucky":{"luckPct":0.25,"mutRel":0.5,"xpMult":1,"weightMult":1,"dupAdd":0,"maxKgAdd":0,"durabilityAdd":0,"special":null,"lurePct":0.15,"progPct":0,"ctrlAdd":0,"resPct":0,"distAdd":0,"baitEff":0},"momentum":{"luckPct":0,"mutRel":0,"xpMult":1,"weightMult":1,"dupAdd":0,"maxKgAdd":0,"durabilityAdd":0,"special":"momentum","lurePct":0,"progPct":0,"ctrlAdd":0,"resPct":0,"distAdd":0,"baitEff":0},"mutated":{"luckPct":0,"mutRel":0.9,"xpMult":1,"weightMult":1,"dupAdd":0,"maxKgAdd":0,"durabilityAdd":0,"special":null,"lurePct":0,"progPct":0,"ctrlAdd":0,"resPct":0,"distAdd":0,"baitEff":0},"noir":{"luckPct":0,"mutRel":0,"xpMult":1,"weightMult":1.2,"dupAdd":0,"maxKgAdd":0,"durabilityAdd":0,"special":"noir","lurePct":0,"progPct":0,"ctrlAdd":0,"resPct":0,"distAdd":0,"baitEff":0},"quality":{"luckPct":0.2,"mutRel":0,"xpMult":1,"weightMult":1,"dupAdd":0,"maxKgAdd":0,"durabilityAdd":0,"special":null,"lurePct":0.2,"progPct":0.05,"ctrlAdd":0,"resPct":0.1,"distAdd":0,"baitEff":0},"resilient":{"luckPct":0,"mutRel":0,"xpMult":1,"weightMult":1.1,"dupAdd":0,"maxKgAdd":0,"durabilityAdd":0,"special":null,"lurePct":0,"progPct":0,"ctrlAdd":0,"resPct":0.35,"distAdd":0,"baitEff":0},"sacrificial":{"luckPct":0,"mutRel":0,"xpMult":1,"weightMult":1,"dupAdd":0,"maxKgAdd":0,"durabilityAdd":0,"special":"sacrificial","lurePct":0,"progPct":0,"ctrlAdd":0,"resPct":0,"distAdd":0,"baitEff":0},"scavenger":{"luckPct":0,"mutRel":0,"xpMult":1,"weightMult":1,"dupAdd":0,"maxKgAdd":0,"durabilityAdd":0,"special":"scavenger","lurePct":0,"progPct":0,"ctrlAdd":0,"resPct":0,"distAdd":0,"baitEff":0},"scrapper":{"luckPct":0,"mutRel":0,"xpMult":1,"weightMult":1,"dupAdd":0,"maxKgAdd":0,"durabilityAdd":0,"special":"scrapper","lurePct":0,"progPct":0,"ctrlAdd":0,"resPct":0,"distAdd":0,"baitEff":0.25},"sea_king":{"luckPct":0,"mutRel":0,"xpMult":1,"weightMult":1.3,"dupAdd":0,"maxKgAdd":0,"durabilityAdd":0,"special":null,"lurePct":0,"progPct":0,"ctrlAdd":0,"resPct":0,"distAdd":0,"baitEff":0},"steady":{"luckPct":0,"mutRel":0,"xpMult":1,"weightMult":1,"dupAdd":0,"maxKgAdd":0,"durabilityAdd":0,"special":null,"lurePct":0,"progPct":0.2,"ctrlAdd":0.05,"resPct":0,"distAdd":0,"baitEff":0},"storming":{"luckPct":0.5,"mutRel":0,"xpMult":1,"weightMult":1,"dupAdd":0,"maxKgAdd":0,"durabilityAdd":0,"special":"storming","lurePct":0.25,"progPct":0,"ctrlAdd":0,"resPct":0,"distAdd":0,"baitEff":0},"swift":{"luckPct":0,"mutRel":0,"xpMult":1,"weightMult":1,"dupAdd":0,"maxKgAdd":0,"durabilityAdd":0,"special":null,"lurePct":0.3,"progPct":0.1,"ctrlAdd":0,"resPct":0,"distAdd":0,"baitEff":0},"unbreakable":{"luckPct":0,"mutRel":0,"xpMult":1,"weightMult":1,"dupAdd":0,"maxKgAdd":10000,"durabilityAdd":50,"special":null,"lurePct":0,"progPct":0,"ctrlAdd":0.1,"resPct":0,"distAdd":0,"baitEff":0},"wormhole":{"luckPct":0,"mutRel":0,"xpMult":1,"weightMult":1,"dupAdd":0,"maxKgAdd":0,"durabilityAdd":0,"special":"wormhole","lurePct":0,"progPct":0,"ctrlAdd":0,"resPct":0,"distAdd":0,"baitEff":0}},"regions":{"porto":{"req":1,"x":0,"y":0,"radius":405},"palmeiras":{"req":5,"x":2360,"y":-1280,"radius":435},"recife":{"req":10,"x":2070,"y":2070,"radius":370},"naufragios":{"req":15,"x":-2260,"y":1870,"radius":420},"vulcanica":{"req":20,"x":4390,"y":2190,"radius":465},"glacial":{"req":25,"x":-4280,"y":-2430,"radius":480},"submersa":{"req":30,"x":-2190,"y":-2260,"radius":390},"cristalina":{"req":35,"x":3230,"y":-3810,"radius":410},"tempestades":{"req":40,"x":-4570,"y":2430,"radius":440},"abismo":{"req":45,"x":460,"y":4570,"radius":450},"fantasma":{"req":50,"x":-820,"y":-4570,"radius":405},"santuario":{"req":60,"x":5030,"y":-1390,"radius":495},"atlantida":{"req":68,"x":-6490,"y":-5340,"radius":525},"celestial":{"req":75,"x":6800,"y":-6220,"radius":510},"fenda_vulc":{"req":72,"x":6990,"y":5640,"radius":520},"cemiterio":{"req":62,"x":-6700,"y":5730,"radius":535}},"titles":["novato","rei_pesca","cacador_lendas","explorador_ab","guardiao_atl","domador_prof","mestre_oceanos","guardiao_arcos","quarto_convidado","ouvinte_mare","leitor_carta"],"achievements":["ach_primeiro","ach_50","ach_250","ach_1000","ach_esp10","ach_esp50","ach_esp100","ach_esp200","ach_raro","ach_epico","ach_lendario","ach_mitico","ach_exotico","ach_secreto","ach_reliquia","ach_mutacao","ach_perfeito10","ach_venda10k","ach_venda100k","ach_venda1m","ach_nv10","ach_nv25","ach_nv50","ach_nv75","ach_nv100","ach_reg4","ach_reg8","ach_reg16","ach_chefe1","ach_chefe5","ach_vertigo1","ach_vertigo25","ach_aurora","ach_evento","ach_evento10","ach_contrato1","ach_contrato10","ach_fav1","ach_fav5","ach_peso100","ach_peso500","ach_disc1","ach_disc8","ach_disc16","ach_mist1","ach_mist3","ach_cri6","ach_coop1","ach_mist4","ach_obs6","ach_bestiario218"],"fishExtra":{"fish_1":["minhoca","Qualquer","Qualquer","Qualquer","dart"],"fish_2":["minhoca","Qualquer","Qualquer","Qualquer","dart"],"fish_3":["minhoca","Dia","Ensolarado","Primavera","school"],"fish_4":["minhoca","Manhã","Qualquer","Qualquer","dart"],"fish_5":["camarao","Dia","Qualquer","Verão","predator"],"fish_6":["alga","Tarde","Ensolarado","Qualquer","dart"],"fish_7":["camarao","Dia","Qualquer","Primavera","school"],"fish_8":["larva","Manhã","Nublado","Outono","serpent"],"fish_9":["sardinha","Tarde","Qualquer","Verão","predator"],"fish_10":["peixe_peq","Amanhecer","Ensolarado","Verão","dart"],"fish_11":["camarao","Pôr do sol","Ensolarado","Primavera","dart"],"fish_12":["luminosa","Noite","Neblina","Outono","predator"],"fish_13":["lendaria","Amanhecer","Ensolarado","Primavera","leviathan"],"fish_14":["alga","Qualquer","Qualquer","Qualquer","dart"],"fish_15":["alga","Dia","Ensolarado","Verão","school"],"fish_16":["larva","Dia","Ensolarado","Qualquer","school"],"fish_17":["alga","Manhã","Ensolarado","Primavera","school"],"fish_18":["alga","Dia","Ensolarado","Verão","dart"],"fish_19":["camarao","Dia","Ensolarado","Verão","school"],"fish_20":["sardinha","Tarde","Ensolarado","Verão","predator"],"fish_21":["sardinha","Manhã","Ensolarado","Verão","dart"],"fish_22":["lula","Tarde","Ventania","Verão","predator"],"fish_23":["camarao","Pôr do sol","Ensolarado","Primavera","ray"],"fish_24":["peixe_peq","Meio-dia","Ensolarado","Verão","predator"],"fish_25":["lendaria","Pôr do sol","Ensolarado","Verão","leviathan"],"fish_26":["espectral","Amanhecer","Ensolarado","Primavera","jelly"],"fish_27":["alga","Qualquer","Qualquer","Qualquer","dart"],"fish_28":["larva","Dia","Ensolarado","Qualquer","school"],"fish_29":["larva","Manhã","Ensolarado","Primavera","school"],"fish_30":["alga","Dia","Ensolarado","Verão","dart"],"fish_31":["larva","Manhã","Ensolarado","Primavera","seahorse"],"fish_32":["camarao","Pôr do sol","Qualquer","Verão","predator"],"fish_33":["camarao","Tarde","Nublado","Outono","octopus"],"fish_34":["sardinha","Tarde","Qualquer","Verão","predator"],"fish_35":["peixe_peq","Noite","Qualquer","Verão","serpent"],"fish_36":["luminosa","Amanhecer","Ensolarado","Primavera","serpent"],"fish_37":["alga","Meio-dia","Ensolarado","Verão","turtle"],"fish_38":["cristalina","Pôr do sol","Ensolarado","Primavera","serpent"],"fish_39":["lendaria","Meio-dia","Ensolarado","Verão","leviathan"],"fish_40":["minhoca","Qualquer","Qualquer","Qualquer","dart"],"fish_41":["magnetica","Qualquer","Qualquer","Qualquer","dart"],"fish_42":["minhoca","Qualquer","Nublado","Qualquer","crab"],"fish_43":["camarao","Tarde","Nublado","Outono","dart"],"fish_44":["sardinha","Noite","Nublado","Qualquer","serpent"],"fish_45":["camarao","Dia","Qualquer","Outono","puffer"],"fish_46":["sardinha","Tarde","Ventania","Verão","predator"],"fish_47":["luminosa","Noite","Neblina","Outono","octopus"],"fish_48":["magnetica","Noite","Chuvoso","Outono","serpent"],"fish_49":["lula","Noite","Tempestade","Outono","octopus"],"fish_50":["magnetica","Madrugada","Neblina","Outono","leviathan"],"fish_51":["espectral","Noite","Neblina","Inverno","serpent"],"fish_52":["lendaria","Madrugada","Tempestade","Outono","crab"],"fish_53":["minhoca","Qualquer","Qualquer","Qualquer","dart"],"fish_54":["larva","Dia","Ensolarado","Verão","school"],"fish_55":["camarao","Qualquer","Qualquer","Verão","crab"],"fish_56":["vulcanica","Meio-dia","Ensolarado","Verão","dart"],"fish_57":["vulcanica","Dia","Ensolarado","Verão","school"],"fish_58":["vulcanica","Tarde","Ensolarado","Verão","serpent"],"fish_59":["vulcanica","Meio-dia","Ensolarado","Verão","predator"],"fish_60":["vulcanica","Pôr do sol","Ensolarado","Verão","serpent"],"fish_61":["sardinha","Meio-dia","Ensolarado","Verão","predator"],"fish_62":["lendaria","Tarde","Ensolarado","Verão","serpent"],"fish_63":["lendaria","Meio-dia","Ensolarado","Verão","ray"],"fish_64":["vulcanica","Pôr do sol","Ventania","Verão","leviathan"],"fish_65":["lendaria","Meio-dia","Ensolarado","Verão","leviathan"],"fish_66":["minhoca","Qualquer","Nevasca","Inverno","dart"],"fish_67":["minhoca","Manhã","Nublado","Inverno","school"],"fish_68":["camarao","Dia","Nublado","Inverno","school"],"fish_69":["glacial","Manhã","Nevasca","Inverno","dart"],"fish_70":["camarao","Amanhecer","Nublado","Outono","dart"],"fish_71":["sardinha","Tarde","Nevasca","Inverno","predator"],"fish_72":["cristalina","Noite","Nevasca","Inverno","dart"],"fish_73":["lula","Amanhecer","Nevasca","Inverno","predator"],"fish_74":["sardinha","Dia","Nevasca","Inverno","predator"],"fish_75":["glacial","Noite","Nevasca","Inverno","leviathan"],"fish_76":["espectral","Madrugada","Nevasca","Inverno","serpent"],"fish_77":["glacial","Noite","Nevasca","Inverno","leviathan"],"fish_78":["lendaria","Madrugada","Nevasca","Inverno","leviathan"],"fish_79":["alga","Qualquer","Qualquer","Qualquer","dart"],"fish_80":["alga","Dia","Chuvoso","Primavera","school"],"fish_81":["minhoca","Tarde","Chuvoso","Primavera","dart"],"fish_82":["larva","Manhã","Chuvoso","Primavera","school"],"fish_83":["camarao","Tarde","Nublado","Verão","predator"],"fish_84":["peixe_peq","Dia","Chuvoso","Primavera","predator"],"fish_85":["alga","Amanhecer","Neblina","Primavera","dart"],"fish_86":["luminosa","Noite","Chuvoso","Outono","serpent"],"fish_87":["alga","Amanhecer","Chuvoso","Primavera","leviathan"],"fish_88":["lendaria","Dia","Chuvoso","Primavera","serpent"],"fish_89":["espectral","Amanhecer","Neblina","Primavera","jelly"],"fish_90":["alga","Tarde","Chuvoso","Primavera","octopus"],"fish_91":["lendaria","Amanhecer","Chuvoso","Primavera","jelly"],"fish_92":["minhoca","Qualquer","Qualquer","Qualquer","dart"],"fish_93":["cristalina","Qualquer","Qualquer","Qualquer","school"],"fish_94":["larva","Qualquer","Qualquer","Qualquer","dart"],"fish_95":["cristalina","Noite","Qualquer","Qualquer","school"],"fish_96":["luminosa","Qualquer","Qualquer","Outono","dart"],"fish_97":["cristalina","Noite","Qualquer","Inverno","serpent"],"fish_98":["cristalina","Madrugada","Qualquer","Qualquer","ray"],"fish_99":["cristalina","Noite","Qualquer","Inverno","serpent"],"fish_100":["magnetica","Qualquer","Qualquer","Qualquer","crab"],"fish_101":["cristalina","Noite","Qualquer","Inverno","leviathan"],"fish_102":["espectral","Madrugada","Qualquer","Qualquer","jelly"],"fish_103":["cristalina","Meio-dia","Ensolarado","Primavera","ray"],"fish_104":["lendaria","Madrugada","Qualquer","Inverno","leviathan"],"fish_105":["minhoca","Qualquer","Tempestade","Qualquer","dart"],"fish_106":["minhoca","Tarde","Ventania","Outono","school"],"fish_107":["larva","Dia","Ventania","Verão","ray"],"fish_108":["sardinha","Tarde","Chuvoso","Outono","dart"],"fish_109":["magnetica","Noite","Tempestade","Outono","ray"],"fish_110":["sardinha","Tarde","Tempestade","Outono","predator"],"fish_111":["peixe_peq","Noite","Tempestade","Outono","predator"],"fish_112":["lula","Noite","Tempestade","Outono","leviathan"],"fish_113":["magnetica","Noite","Tempestade","Inverno","serpent"],"fish_114":["lendaria","Tarde","Tempestade","Outono","ray"],"fish_115":["espectral","Noite","Tempestade","Outono","jelly"],"fish_116":["lendaria","Madrugada","Tempestade","Inverno","leviathan"],"fish_117":["lendaria","Noite","Tempestade","Outono","leviathan"],"fish_118":["minhoca","Qualquer","Qualquer","Qualquer","dart"],"fish_119":["luminosa","Noite","Qualquer","Qualquer","predator"],"fish_120":["luminosa","Noite","Qualquer","Qualquer","lantern"],"fish_121":["lula","Noite","Qualquer","Inverno","predator"],"fish_122":["peixe_peq","Madrugada","Qualquer","Qualquer","predator"],"fish_123":["abissal","Noite","Qualquer","Outono","serpent"],"fish_124":["abissal","Madrugada","Qualquer","Inverno","octopus"],"fish_125":["luminosa","Noite","Neblina","Inverno","serpent"],"fish_126":["abissal","Madrugada","Qualquer","Inverno","leviathan"],"fish_127":["abissal","Noite","Tempestade","Inverno","serpent"],"fish_128":["abissal","Madrugada","Qualquer","Inverno","leviathan"],"fish_129":["lula","Noite","Qualquer","Inverno","octopus"],"fish_130":["lendaria","Madrugada","Tempestade","Inverno","leviathan"],"fish_131":["minhoca","Noite","Neblina","Qualquer","jelly"],"fish_132":["espectral","Noite","Neblina","Outono","dart"],"fish_133":["luminosa","Noite","Neblina","Qualquer","jelly"],"fish_134":["espectral","Noite","Neblina","Outono","school"],"fish_135":["espectral","Madrugada","Neblina","Outono","ray"],"fish_136":["espectral","Noite","Neblina","Outono","predator"],"fish_137":["espectral","Madrugada","Neblina","Outono","jelly"],"fish_138":["espectral","Noite","Neblina","Inverno","serpent"],"fish_139":["espectral","Madrugada","Neblina","Outono","leviathan"],"fish_140":["espectral","Noite","Neblina","Inverno","leviathan"],"fish_141":["espectral","Madrugada","Neblina","Outono","predator"],"fish_142":["lendaria","Noite","Neblina","Outono","ray"],"fish_143":["lendaria","Madrugada","Neblina","Inverno","leviathan"],"fish_144":["magnetica","Qualquer","Qualquer","Qualquer","dart"],"fish_145":["alga","Dia","Ensolarado","Primavera","school"],"fish_146":["camarao","Manhã","Ensolarado","Primavera","school"],"fish_147":["peixe_peq","Dia","Ensolarado","Verão","predator"],"fish_148":["luminosa","Meio-dia","Ensolarado","Verão","ray"],"fish_149":["cristalina","Amanhecer","Ensolarado","Primavera","ray"],"fish_150":["lendaria","Pôr do sol","Ensolarado","Verão","serpent"],"fish_151":["lendaria","Meio-dia","Ensolarado","Verão","leviathan"],"fish_152":["lendaria","Noite","Ensolarado","Primavera","leviathan"],"fish_153":["lula","Noite","Tempestade","Outono","octopus"],"fish_154":["lendaria","Madrugada","Ensolarado","Inverno","leviathan"],"fish_155":["lendaria","Pôr do sol","Tempestade","Verão","leviathan"],"fish_156":["lendaria","Amanhecer","Ensolarado","Primavera","leviathan"],"fish_157":["luminosa","Qualquer","Qualquer","Qualquer","lantern"],"fish_158":["abissal","Qualquer","Qualquer","Qualquer","dart"],"fish_159":["espectral","Qualquer","Qualquer","Qualquer","crab"],"fish_160":["espectral","Qualquer","Qualquer","Qualquer","dart"],"fish_161":["cristalina","Qualquer","Qualquer","Qualquer","serpent"],"fish_162":["abissal","Qualquer","Qualquer","Qualquer","octopus"],"fish_163":["cristalina","Qualquer","Qualquer","Qualquer","jelly"],"fish_164":["abissal","Qualquer","Qualquer","Qualquer","predator"],"fish_165":["cristalina","Qualquer","Qualquer","Qualquer","rune"],"fish_166":["abissal","Qualquer","Qualquer","Qualquer","ray"],"fish_167":["abissal","Qualquer","Qualquer","Qualquer","serpent"],"fish_168":["espectral","Qualquer","Qualquer","Qualquer","octopus"],"fish_169":["abissal","Qualquer","Qualquer","Qualquer","leviathan"],"fish_170":["lendaria","Qualquer","Qualquer","Qualquer","leviathan"],"fish_171":["espectral","Qualquer","Qualquer","Qualquer","rune"],"fish_172":["lendaria","Qualquer","Qualquer","Qualquer","abyss_heart"],"serpente_ancia":["espectral","Qualquer","Qualquer","Qualquer","serpente_ancia"],"fish_174":["magnetica","Qualquer","Qualquer","Qualquer","dart"],"fish_175":["alga","Dia","Ensolarado","Primavera","school"],"fish_176":["cristalina","Manhã","Ensolarado","Verão","school"],"fish_177":["alga","Dia","Ensolarado","Primavera","turtle"],"fish_178":["cristalina","Tarde","Qualquer","Verão","crab"],"fish_179":["lendaria","Amanhecer","Ensolarado","Primavera","serpent"],"fish_180":["abissal","Noite","Qualquer","Inverno","predator"],"fish_181":["lendaria","Tarde","Tempestade","Outono","predator"],"fish_182":["lendaria","Meio-dia","Ensolarado","Verão","leviathan"],"fish_183":["lendaria","Amanhecer","Ensolarado","Primavera","relic_stone"],"fish_184":["larva","Qualquer","Qualquer","Qualquer","jelly"],"fish_185":["larva","Dia","Ensolarado","Primavera","ray"],"fish_186":["cristalina","Amanhecer","Ensolarado","Primavera","school"],"fish_187":["luminosa","Meio-dia","Ensolarado","Verão","ray"],"fish_188":["cristalina","Noite","Ensolarado","Inverno","serpent"],"fish_189":["lendaria","Amanhecer","Ventania","Primavera","leviathan"],"fish_190":["lendaria","Tarde","Ensolarado","Verão","serpent"],"fish_191":["espectral","Noite","Ensolarado","Inverno","leviathan"],"fish_192":["lendaria","Amanhecer","Ensolarado","Primavera","ray"],"fish_193":["lendaria","Meio-dia","Ensolarado","Verão","relic_stone"],"fish_194":["minhoca","Qualquer","Qualquer","Qualquer","dart"],"fish_195":["vulcanica","Qualquer","Qualquer","Verão","dart"],"fish_196":["vulcanica","Qualquer","Qualquer","Verão","crab"],"fish_197":["vulcanica","Tarde","Ensolarado","Verão","serpent"],"fish_198":["sardinha","Meio-dia","Ensolarado","Verão","predator"],"fish_199":["vulcanica","Pôr do sol","Ventania","Verão","octopus"],"fish_200":["lendaria","Meio-dia","Ensolarado","Verão","predator"],"fish_201":["lendaria","Noite","Tempestade","Verão","leviathan"],"fish_202":["lendaria","Meio-dia","Ensolarado","Verão","ray"],"fish_203":["lendaria","Pôr do sol","Ensolarado","Verão","relic_stone"],"fish_204":["magnetica","Qualquer","Neblina","Qualquer","serpent"],"fish_205":["espectral","Noite","Neblina","Outono","lantern"],"fish_206":["camarao","Tarde","Neblina","Outono","octopus"],"fish_207":["espectral","Noite","Neblina","Outono","predator"],"fish_208":["espectral","Madrugada","Neblina","Inverno","ray"],"fish_209":["abissal","Noite","Tempestade","Outono","leviathan"],"fish_210":["lula","Noite","Tempestade","Outono","octopus"],"fish_211":["espectral","Madrugada","Neblina","Inverno","leviathan"],"fish_212":["espectral","Noite","Neblina","Outono","serpent"],"fish_213":["lendaria","Madrugada","Tempestade","Outono","relic_stone"],"evento_cardume":["sardinha","Qualquer","Qualquer","Qualquer","predator"],"evento_isonade":["lula","Qualquer","Qualquer","Qualquer","predator"],"evento_bioluminescente":["luminosa","Noite","Qualquer","Qualquer","octopus"],"evento_criatura_rara":["lendaria","Qualquer","Qualquer","Qualquer","leviathan"],"relic_encantada":["lendaria","Qualquer","Qualquer","Qualquer","relic_stone"]}};
const PROTOCOL = 19; // v18.4: cliente v18.4.0 (protocol 18 = erro claro)
const CAPS = ['auth', 'profile-import', 'econ', 'catch-ticket', 'trade-authoritative',
  'coop-boss', 'group-expedition', 'tournament', 'collab-missions',
  'world-event-meter', 'guilds', 'pending-claims',
  // v18.1
  'profile-native', 'migration-report', 'catch-session', 'catch-progress',
  'catch-replay', 'trade-authoritative-only', 'external-restore',
  'single-instance-lock', 'origin-boards',
  // v18.1.1
  'migration-classes', 'migration-quarantine', 'profile-revalidate',
  'catch-ticket-states', 'catch-cancel', 'catch-status',
  'catch-schedule-window', 'catch-challenge',
  'catch-instant-confirm', 'catch-gap-conservative', 'catch-visual-preview', 'catch-background-confirm', 'catch-rapid-recast', 'competitive-eligibility',
  // v18.3: identidade automática do aparelho (sem códigos) + sync sem fricção
  'auto-identity', 'profile-auto-sync',
  // v18.4: modelo matemático único, máquina de estados, casco autoritativo,
  // recuperação determinística de amostras, tickets persistidos
  'single-math-model', 'catch-state-machine', 'sample-recovery',
  'canonical-weight', 'boat-hull-authoritative', 'ticket-persistence',
  'protocol-19'];
const RARITY_ORDER = ['Lixo', 'Comum', 'Incomum', 'Raro', 'MuitoRaro', 'Epico',
  'Lendario', 'Mitico', 'Exotico', 'Secreto', 'Reliquia'];
const RARITY_RANK = Object.fromEntries(RARITY_ORDER.map((r, i) => [r, i]));
const RARITY_WEIGHT = { Lixo: 22, Comum: 40, Incomum: 21, Raro: 10, MuitoRaro: 4.5,
  Epico: 2.4, Lendario: 1.1, Mitico: 0.5, Exotico: 0.2, Secreto: 0.08, Reliquia: 0.03 };
const RARITY_XP = { Lixo: 15.8, Comum: 39.6, Incomum: 85, Raro: 190, MuitoRaro: 410,
  Epico: 880, Lendario: 2150, Mitico: 4900, Exotico: 10500, Secreto: 24000, Reliquia: 3000 };
const REGION_XP_IDX = { porto: 0, palmeiras: 1, recife: 2, naufragios: 3, vulcanica: 4,
  glacial: 5, submersa: 6, cristalina: 7, tempestades: 8, abismo: 9, fantasma: 10,
  santuario: 11, atlantida: 12, celestial: 13, fenda_vulc: 14, cemiterio: 15, vertigo: 12 };
const OCEAN_FISH_IDS = new Set(['fish_3', 'fish_5', 'fish_9', 'fish_10', 'fish_20',
  'fish_21', 'fish_22', 'fish_23', 'fish_34', 'fish_46', 'fish_61', 'fish_74',
  'fish_98', 'fish_101', 'fish_103', 'fish_113', 'fish_153']);
const EVENT_FX = { // OCEAN_EVENT_DEFS do cliente
  cardume: { radius: 150, exclusive: 'evento_cardume', exclusiveChance: 0.04,
    rarityMult: { Lixo: 0.35, Raro: 2.2, MuitoRaro: 2.2, Epico: 2.2, Lendario: 1.35, Mitico: 1.35, Exotico: 1.35, Secreto: 1.35 } },
  redemoinho: { radius: 110, exclusive: 'evento_isonade', exclusiveChance: 0.025,
    mutationRelBonus: 0.25, catchMaterial: { id: 'coral_arcano', chance: 0.15 },
    rarityMult: { MuitoRaro: 1.8, Epico: 1.8, Lendario: 1.8, Mitico: 1.25, Exotico: 1.25, Secreto: 1.25 } },
  bioluminescente: { radius: 190, exclusive: 'evento_bioluminescente', exclusiveChance: 0.035,
    mutationRelBonus: 0.40, nightFishMult: 2.0,
    rarityMult: { Lendario: 1.2, Mitico: 1.2, Exotico: 1.2, Secreto: 1.2 } },
  criatura_rara: { radius: 140, exclusive: 'evento_criatura_rara', exclusiveChance: 0.018,
    firstCatchMaterial: 'perola',
    rarityMult: { Epico: 2.0, Lendario: 1.6, Mitico: 1.6, Exotico: 1.3, Secreto: 1.3, Reliquia: 1.15 } },
};
const EXPEDITIONS = { // _expeditionDefinitions do cliente (cost = baseCost*2)
  exp_wreck: { reqLvl: 12, cost: 12000, mat: 'perola' },
  exp_atlantis: { reqLvl: 45, cost: 70000, mat: 'oricalco' },
  exp_rift: { reqLvl: 35, cost: 48000, mat: 'minerio_magma' },
  exp_celestial: { reqLvl: 60, cost: 64000, mat: 'fragmento_est' },
};
const CHEST_MATS = [['perola', 1], ['coral_arcano', 2], ['fragmento_est', 2],
  ['minerio_magma', 2], ['madeira_flutuante', 3], ['concha_ressonante', 2],
  ['areia_dourada', 3], ['escama_cristalina', 1], ['minerio_gelido', 2], ['cinza_vulcanica', 2]];
const MUT_BY_ID = new Map(CAT.mutations.map(m => [m.id, m]));
const MUT_BY_NAME = new Map(CAT.mutations.map(m => [m.name, m]));
// Passivas de vara: réplica COMPLETA de getEffectiveStats do cliente
// (v18.4 modelo matemático único — nada de tabela simplificada: progresso,
// controle, movimento do peixe, espera/lure, sorte, mutação, XP, moedas,
// duplicação, peso máximo e pesos raros saem da MESMA tabela do solo).
// ctx: {night, region (id da região da boia), weather, vertigo, aurora}.
// Cliente testa nome da região (marinha: /recife|palmeira|tropical/;
// vulcânica/magma: /magma|vulc/): os ids equivalentes são recife/palmeiras
// e vulcanica/fenda_vulc (Ilha Vulcânica e Fenda Vulcânica).
function rodPassive(rodId, ctx) {
  const rod = CAT.rods[rodId] || {};
  const p = { luckMult: 1, lureMult: 1, controlMult: 1, resilienceAdd: 0,
    progressMult: 1, mutationAdd: 0, xpMult: 1, coinMult: 1,
    fishMotionMult: 1, waitMult: 1, duplicateAdd: 0, maxKgMult: 1,
    distMult: 1, rareWeights: {}, specialValueMult: 1 };
  const night = ctx.night, region = ctx.region, weather = ctx.weather || '';
  const id = rodId;
  if (id === 'madeira') p.coinMult = 1.05;
  if (id === 'bambu') p.waitMult = 0.82;
  if (id === 'pescador') p.xpMult = 1.10;
  if (id === 'reforcada') p.progressMult = 1.05;
  if (id === 'carbono') p.progressMult = 1.10;
  if (id === 'marinha' && (region === 'recife' || region === 'palmeiras')) p.luckMult = 1.18;
  if (id === 'mares') { p.progressMult = 1.08; p.lureMult = 1.06; }
  if (id === 'cristal') p.mutationAdd = 0.20;
  if (id === 'glacial') p.fishMotionMult = 0.78;
  if ((id === 'vulcanica' || id === 'magma_rod') &&
      (region === 'vulcanica' || region === 'fenda_vulc')) {
    p.luckMult = 1.22; if (id === 'vulcanica') p.progressMult = 1.10;
  }
  if (id === 'eletrica') p.progressMult = 1.10;
  if (id === 'fantasma' && night) p.luckMult = 1.22;
  if (id === 'tempestades' && /tempestade|trovoada/i.test(weather)) p.luckMult = 1.20;
  if (id === 'guardiao') p.progressMult = 1.05;
  if (id === 'profundezas' && ctx.vertigo) p.luckMult = 1.20;
  if (id === 'lunar' && night) { p.luckMult = 1.25; p.mutationAdd = 0.04; }
  if (id === 'solar') p.mutationAdd = 0.08;
  if (id === 'eclipse') { p.rareWeights.Mitico = 1.18; p.rareWeights.Lendario = 1.12; }
  if (id === 'abissal' && ctx.vertigo) p.luckMult = 1.16;
  if (id === 'espectral') p.duplicateAdd = 0.18;
  if (id === 'draconica') p.maxKgMult = 1.12;
  if (id === 'prismatica') p.mutationAdd = 0.28;
  if (id === 'celestial') p.rareWeights.Mitico = 1.28;
  if (id === 'leviata') { p.maxKgMult = 1.18; p.rareWeights.Lendario = 1.12; }
  if (id === 'vertigem' && ctx.vertigo) p.controlMult = 1.08;
  if (id === 'oceano') { p.lureMult = 1.10; p.progressMult = 1.05; }
  if (id === 'estrelas') p.mutationAdd = 0.10;
  if (id === 'abismo_et' && ctx.vertigo) p.rareWeights.Secreto = 1.25;
  if (id === 'rei_mares') p.specialValueMult = 1.40;
  if (id === 'cronos') { p.waitMult = 0.86; p.progressMult = 1.06; }
  if (id === 'primordial') { p.xpMult = 1.12; p.rareWeights.Exotico = 1.12; }
  if (id === 'espectro_nav' && region === 'cemiterio') p.luckMult = 1.22;
  if (id === 'relampago_preso' && (weather === 'Tempestade' || weather === 'Chuvoso')) p.controlMult = 1.12;
  if (id === 'espelho_calmo') { p.fishMotionMult = 0.65; p.progressMult = 0.90; }
  if (id === 'farol') {
    if (night || ctx.aurora) {
      p.rareWeights.Lendario = 1.25; p.rareWeights.Mitico = 1.25;
      p.rareWeights.Exotico = 1.25; p.rareWeights.Secreto = 1.25;
    }
    if (ctx.vertigo) p.controlMult = 1.10;
  }
  // Varas com passiva morta: +10% de progresso, mais nas mais valiosas (tier)
  if (['madeira', 'reforcada', 'carbono', 'mares', 'vulcanica', 'eletrica',
       'guardiao', 'oceano', 'cronos'].includes(id)) {
    p.progressMult = Math.max(p.progressMult, 1.10 + ((rod.tier || 1) - 1) * 0.04);
  }
  // Varas tipo Relíquia: +40% de velocidade de progresso
  if ((rod.cat || '').includes('Relíquia')) p.progressMult *= 1.40;
  return p;
}
// Atributos finais: MESMA fórmula de getEffectiveStats do cliente solo.
// profile fornece nível, durabilidade, momentum, Hunt, poções ativas e
// companheiro; ctx fornece noite/região/clima/Vertigo/Aurora do servidor.
function effectiveStats(profile, rodId, baitId, enchantId, ctx) {
  const rod = CAT.rods[rodId];
  if (!rod) return null;
  const rawBait = CAT.baits[baitId] || { luck: 0, lure: 0, ctrl: 0, res: 0, mut: 0 };
  const ench = enchantId ? CAT.enchants[enchantId] : null;
  const baitEffMult = 1 + ((ench && ench.baitEff) || 0);
  const bait = { ...rawBait, luck: rawBait.luck * baitEffMult,
    lure: rawBait.lure * baitEffMult, res: rawBait.res * baitEffMult,
    mut: rawBait.mut * baitEffMult };
  const rawCtrl = rod.ctrl + ((ench && ench.ctrlAdd) || 0) * 100;
  const passive = rodPassive(rodId, ctx);
  const weather = ctx.weather || '';
  let eLuck = (ench && ench.luckPct) || 0, eLure = (ench && ench.lurePct) || 0;
  let eProg = (ench && ench.progPct) || 0;
  const eRes = (ench && ench.resPct) || 0;
  if (ench && ench.special === 'breezed' && weather === 'Ventania') {
    eLuck *= 2; eLure *= 2; eProg *= 2;
  }
  if (ench && ench.special === 'storming' &&
      (weather === 'Chuvoso' || weather === 'Tempestade')) {
    eLuck *= 1.5; eLure *= 1.5; // cliente NÃO multiplica eProg (storming)
  }
  const momentumPct = (ench && ench.special === 'momentum')
    ? Math.min(0.40, (profile.momentumStacks || 0) * 0.05) : 0;
  const durMax = 100 + ((ench && ench.durabilityAdd) || 0);
  const durability = profile.rodDurability && profile.rodDurability[rodId] !== undefined
    ? profile.rodDurability[rodId] : durMax;
  const wornMult = durability <= 0 ? 0.75 : 1;
  const t = ctx.nowMs || now();
  const huntMult = profile.huntUntil > t ? 1.5 : 1;
  const luckPotionMult = 1 + (profile.activePotions.luck &&
    profile.activePotions.luck.until > t ? profile.activePotions.luck.bonus : 0);
  const lurePotionMult = 1 + (profile.activePotions.lure &&
    profile.activePotions.lure.until > t ? profile.activePotions.lure.bonus : 0);
  const luckUniversal = (rod.luck + profile.level * 1.5) * passive.luckMult *
    (1 + eLuck) * luckPotionMult * huntMult;
  const luckPreferred = bait.luck || 0;
  const baseLure = (rod.lure + bait.lure) * passive.lureMult;
  const lureRaw = baseLure * (1 + eLure + momentumPct) * lurePotionMult * wornMult;
  const lure = 100 - (100 - lureRaw) * (passive.waitMult || 1);
  return {
    rod, bait, ench, passive,
    luck: luckUniversal + luckPreferred, luckUniversal, luckPreferred,
    lure, lureRaw, lureEffective: Math.min(100, lure),
    control: Math.min(0.92, (rawCtrl * passive.controlMult) / 100),
    resilience: Math.max(5, (rod.res || 0) +
      bait.res * (profile.companions && profile.companions.active === 'comp_engenheiro' ? 1.15 : 1) +
      (eRes + momentumPct) * 40),
    progSpeed: 0.165 * (1 + (rod.prog || 0) / 100) * passive.progressMult *
      (1 + eProg + momentumPct) * wornMult,
    rodProgressPct: Math.round(((1 + (rod.prog || 0) / 100) * passive.progressMult - 1) * 100),
    mutChance: bait.mut / 100 + passive.mutationAdd,
    mutRel: (ench && ench.mutRel) || 0,
    maxKg: rod.maxKg * passive.maxKgMult + ((ench && ench.maxKgAdd) || 0),
    dist: rod.dist * passive.distMult + ((ench && ench.distAdd) || 0),
    weightMult: (ench && ench.weightMult) || 1,
    durability, durabilityMax: durMax, momentumPct,
    dupChance: Math.min(0.75, ((ench && ench.dupAdd) || 0) + passive.duplicateAdd),
    fishMotionMult: passive.fishMotionMult,
    xpMult: passive.xpMult * ((ench && ench.xpMult) || 1),
    coinMult: passive.coinMult, specialValueMult: passive.specialValueMult,
    rareWeights: passive.rareWeights,
  };
}
// Comportamento por família (FISH_BEHAVIOR do cliente, idêntico).
const FISH_BEHAVIOR = {
  school: { timer: 0.62, swing: 0.62, spring: 1.25, vel: 0.95 },
  dart: { timer: 0.8, swing: 1.25, spring: 1.5, vel: 1.2 },
  predator: { timer: 1.15, swing: 1.45, spring: 1.35, vel: 1.1 },
  serpent: { timer: 0.55, swing: 0.85, spring: 1.1, vel: 1.0 },
  jelly: { timer: 1.7, swing: 0.55, spring: 0.6, vel: 0.6 },
  ray: { timer: 1.5, swing: 1.3, spring: 0.55, vel: 0.75 },
  octopus: { timer: 1.9, swing: 1.5, spring: 1.7, vel: 1.25 },
  crab: { timer: 0.7, swing: 0.5, spring: 1.9, vel: 0.85 },
  leviathan: { timer: 1.6, swing: 1.55, spring: 0.7, vel: 0.9 },
  turtle: { timer: 1.6, swing: 0.8, spring: 0.6, vel: 0.65 },
  seahorse: { timer: 1.1, swing: 0.6, spring: 0.9, vel: 0.7 },
  puffer: { timer: 1.2, swing: 0.7, spring: 1.0, vel: 0.75 },
  lantern: { timer: 0.9, swing: 1.0, spring: 1.3, vel: 1.05 },
  rune: { timer: 1.2, swing: 1.2, spring: 1.45, vel: 1.0 },
  abyss_heart: { timer: 1.0, swing: 0.9, spring: 1.2, vel: 1.0 },
  relic_stone: { timer: 1.8, swing: 0.7, spring: 0.8, vel: 0.7 },
  serpente_ancia: { timer: 1, swing: 1, spring: 1, vel: 1 },
};
function fishBehavior(fish) {
  if (fish && fish.rarity === 'Lixo') {
    return { timer: 1.8, swing: 0.45, spring: 0.55, vel: 0.5 };
  }
  const shape = (CAT.fishExtra[fish && fish.id] || [])[4] || 'dart';
  return FISH_BEHAVIOR[shape] || FISH_BEHAVIOR.dart;
}
// Peso canônico ÚNICO (v18.4): um só número finito, 2 casas, usado em
// ticket, peixe mintado, bestiário, stats, broadcast e venda. Relíquia
// Encantada pesa 21 kg sempre (mutação/encantamento não mudam).
const RELIC_FIXED_KG = 21, RELIC_FIXED_VALUE = 50000;
function canonicalWeight(fish, mutation, enchWeightMult, abyssalWeightMult, ratio) {
  if (fish.id === 'relic_encantada') return RELIC_FIXED_KG;
  const r = Number.isFinite(ratio) ? clamp(ratio, 0, 1) : 0;
  const base = fish.minKg + (fish.maxKg - fish.minKg) * Math.pow(r, 1.35);
  const mult = ((mutation && mutation.weightMult) || 1) *
    (Number.isFinite(enchWeightMult) && enchWeightMult > 0 ? enchWeightMult : 1) *
    (Number.isFinite(abyssalWeightMult) && abyssalWeightMult > 0 ? abyssalWeightMult : 1);
  const w = Number((base * mult).toFixed(2));
  return Number.isFinite(w) && w > 0 ? w : Number(fish.minKg.toFixed(2));
}
function canonicalFishValue(fish, mutation, weight, coinMult, specialValueMult) {
  if (fish.id === 'relic_encantada') {
    return Math.round(RELIC_FIXED_VALUE * ((mutation && mutation.mult) || 1));
  }
  const sizeBonus = 0.8 + (weight / Math.max(1, fish.maxKg)) * 0.7;
  const v = Math.max(4, Math.round(fish.baseValue * ((mutation && mutation.mult) || 1) *
    sizeBonus * (specialValueMult || 1) * (coinMult || 1)));
  return Number.isFinite(v) ? v : 4;
}
// Métricas operacionais (sem segredos): contadores por desfecho/motivo.
const metrics = { startedAt: Date.now(), samplesAccepted: 0,
  samplesRejected: {}, duplicateSamples: 0, seqGaps: 0, ticketsCreated: 0,
  ticketsTerminal: {}, econOps: 0, econRejected: {}, protocolRejected: 0,
  boatWearTicks: 0, boatBroken: 0, boatRepaired: 0, hullSyncSent: 0,
  ticketsRestored: 0, ticketsExpiredOnRestore: 0 };
function metricInc(bucket, key) {
  if (key === undefined) { metrics[bucket] = (metrics[bucket] || 0) + 1; return; }
  metrics[bucket][key] = (metrics[bucket][key] || 0) + 1;
}

// ------------------------------------------------------- estado v18
const accounts = new Map();       // accountId -> conta
const accountsByPid = new Map();  // pid -> accountId (vínculo do registro)
const fingerprints = new Map();   // fingerprint -> accountId:slotId
const opRegistry = new Map();     // accountId:opId -> resultado (idempotência)
const ledger = [];                // cauda persistida, encadeada por hash
let ledgerSeq = 0, ledgerHead = '0'.repeat(64);
const auditLog = [];              // {at,severity,code,accountId,pid,detail}
const guilds = new Map();         // guildId -> guilda
const catchTickets = new Map();   // ticketId -> ticket (memória; expira 120s)
const activeTicketByAccount = new Map();
const ipRate = new Map();         // ip:bucket -> stamps[]
let econLocked = false;           // fail-closed: estado existia e corrompeu
let stateGeneration = 0;
const actGlobal = {               // atividades globais (persistidas)
  tournament: null,               // {id,startsAt,endsAt,scores:{},podium:[]}
  seasonRanks: {},                // season -> {accountId:{name,points,wins}}
  missions: null,                 // {windowId,endsAt,items:[...]}
  meter: null,                    // {windowId,endsAt,points,contributors:{},tiersDone:[]}
};
function audit(severity, code, accountId, pid, detail) {
  auditLog.push({ at: now(), severity, code, accountId: accountId || null,
    pid: pid || null, detail: String(detail || '').slice(0, 200) });
  if (auditLog.length > 1000) auditLog.splice(0, auditLog.length - 1000);
  if (severity !== 'info') {
    console.log(`[auditoria ${severity}] ${code} conta=${accountId || '-'} pid=${pid || '-'} ${String(detail || '').slice(0, 120)}`);
  }
}
function ipRateOk(ip, bucket, limit, windowMs) {
  const key = (ip || '?') + ':' + bucket;
  let stamps = ipRate.get(key);
  if (!stamps) { stamps = []; ipRate.set(key, stamps); }
  const ok = rateOk(stamps, limit, windowMs, now());
  if (ipRate.size > 5000) { // poda simples
    for (const [k, v] of ipRate) if (!v.length || now() - v[v.length - 1] > 3600000) ipRate.delete(k);
  }
  return ok;
}
const sha256 = s => crypto.createHash('sha256').update(String(s)).digest('hex');
const newId = (prefix, bytes) => prefix + crypto.randomBytes(bytes || 12).toString('hex');
function canonical(v) {
  if (Array.isArray(v)) return '[' + v.map(canonical).join(',') + ']';
  if (v && typeof v === 'object') {
    return '{' + Object.keys(v).sort()
      .map(k => JSON.stringify(k) + ':' + canonical(v[k])).join(',') + '}';
  }
  return JSON.stringify(v === undefined ? null : v);
}
const validOpId = v => typeof v === 'string' && /^[A-Za-z0-9_-]{4,80}$/.test(v);
const validSlotId = v => typeof v === 'string' && /^[A-Za-z0-9_-]{1,32}$/.test(v);
const clampInt = (v, lo, hi, def) => {
  const n = Math.floor(Number(v));
  return Number.isFinite(n) ? clamp(n, lo, hi) : def;
};
function ledgerAppend(accountId, slotId, opId, kind, delta, detail) {
  const entry = { seq: ++ledgerSeq, at: now(), accountId, slotId, opId: opId || null,
    kind, delta: delta || {}, detail: detail || {}, prevHash: ledgerHead };
  entry.hash = sha256(canonical(entry));
  ledgerHead = entry.hash;
  ledger.push(entry);
  if (ledger.length > 5000) ledger.splice(0, ledger.length - 5000);
  return entry;
}
function verifyLedgerChain(entries) {
  let prev = null;
  for (const e of entries) {
    if (!e || typeof e.hash !== 'string') return false;
    const { hash, ...rest } = e;
    if (sha256(canonical(rest)) !== hash) return false;
    if (prev !== null && e.prevHash !== prev) return false;
    prev = hash;
  }
  return true;
}
// Idempotência: resultado guardado SEM o perfil (grande); no replay o
// perfil atual é anexado. Retorna null se opId é novo.
function opReplay(accountId, opId) {
  const rec = opRegistry.get(accountId + ':' + opId);
  return rec ? JSON.parse(JSON.stringify(rec)) : null;
}
function opStore(accountId, opId, result) {
  const { profile, ...rest } = result;
  opRegistry.set(accountId + ':' + opId, { ...rest, storedAt: now() });
  if (opRegistry.size > 10000) {
    const keys = [...opRegistry.keys()].slice(0, opRegistry.size - 10000);
    for (const k of keys) opRegistry.delete(k);
  }
}
function checkSeq(account, msg) {
  if (msg.seq === undefined) return true;
  const seq = Number(msg.seq);
  if (!Number.isInteger(seq) || seq < 0) return false;
  if (seq <= (account.lastSeq || 0)) return false;
  account.lastSeq = seq;
  return true;
}

// ------------------------------------------------------- perfil
function defaultProfile() {
  return {
    rev: 0, coins: 0, xp: 0, level: 1, fishBag: [], aquarium: [],
    materials: {}, baits: { minhoca: 15, larva: 4 }, potions: {},
    auroraTotems: 0, treasureMaps: [], vertigoMapOwned: false,
    ownedRods: ['improvisada'], equippedRod: 'improvisada', rodEnchants: {},
    rodDurability: {}, ownedBoats: ['jangada'], equippedBoat: 'jangada',
    boatHulls: {}, // v18.4 casco autoritativo por barco (ausente = 100)
    diveGear: { mask: 1, tank: 1, fins: 1 }, vertigoLanterns: [],
    equippedLantern: '', equippedSuit: '', coldSuitOwned: false,
    craftedUpgrades: { thermalSuit: false, omniSuit: false, abyssLantern: false, boatRadar: false },
    companions: { owned: [], active: '' }, bestiary: {},
    unlockedRegions: ['porto'], openedChests: [], quests: {},
    defeatedBosses: {}, rebirth: { discoveries: [], mysteriesDone: [],
      creaturesSeen: [], knowledge: 0, coopDone: 0, sites: {}, creaturesObserved: [],
      coopUnlocks: [], dailyInv: { date: '', siteId: '', done: false }, secrets: [] },
    stats: { totalCaught: 0, perfectCatches: 0, maxWeight: 0, vertigoCaught: 0,
      bossesDefeated: 0, treasuresFound: 0, rareFinds: 0, hunts: 0, rareFindsTotal: 0 },
    achievements: [], titles: ['novato'], progressFlags: {}, cooldowns: {},
    importedAt: null, origin: 'native', heldCoins: 0,
    // v18.1.1 quarentena: excesso de migração NÃO some nem é usável —
    // heldItems/heldUnlocks só voltam via profile-revalidate proporcional.
    heldItems: { fish: [], materials: {}, baits: {}, potions: {},
      auroraTotems: 0, treasureMaps: [] },
    heldUnlocks: { rods: [], boats: [], companions: [], lanterns: [],
      regions: [], quests: [], bosses: {}, discoveries: [], mysteries: [],
      achievements: [], vertigoMapOwned: false, coldSuitOwned: false,
      craftedUpgrades: {}, openedChests: [] },
    migration: { status: 'native', class: 'native-verified',
      competitiveEligible: true, fingerprint: null, importedAt: null,
      report: [], heldCoins: 0, evidence: null, original: null,
      revalidations: [] },
    // extras nomeados como no save do cliente:
    equippedBait: 'minhoca', activePotions: { luck: null, xp: null, lure: null },
    playerHp: 100, dailyContracts: { date: '', items: [] }, materialQuests: {},
    expeditionRuns: {}, bossCooldownUntil: 0, achStats: { totalSoldCoins: 0,
      rarestRank: -1, contractsDone: 0, favoritesMade: 0, auroraSeen: 0, eventCatches: 0 },
    momentumStacks: 0, huntUntil: 0,
  };
}
function xpNeeded(level) { return Math.round(120 * Math.pow(level, 1.32)); }
function addXp(profile, amount) {
  let gain = Number(amount);
  if (!Number.isFinite(gain) || gain <= 0) return 0;
  if (profile.level >= 100) { profile.level = 100; profile.xp = 0; return gain; }
  profile.xp += gain;
  while (profile.level < 100 && profile.xp >= xpNeeded(profile.level)) {
    profile.xp -= xpNeeded(profile.level);
    profile.level++;
  }
  if (profile.level >= 100) { profile.level = 100; profile.xp = 0; }
  profile.xp = Math.round(profile.xp * 10) / 10;
  syncUnlocks(profile);
  return gain;
}
function syncUnlocks(profile) {
  const set = new Set(profile.unlockedRegions);
  for (const [id, r] of Object.entries(CAT.regions)) {
    if (profile.level >= r.req) set.add(id);
  }
  profile.unlockedRegions = [...set];
}
function sanitizeStack(obj, knownIds, cap) {
  const out = {};
  if (!obj || typeof obj !== 'object' || Array.isArray(obj)) return out;
  for (const id of knownIds) {
    const n = clampInt(obj[id], 0, cap || 9999, 0);
    if (n > 0) out[id] = n;
  }
  return out;
}
function sanitizeFish(raw, seenUids) {
  if (!raw || typeof raw !== 'object') return null;
  const sp = SPECIES_BY_ID.get(raw.fishId || raw.id) ||
    (raw.name ? SPECIES_BY_NAME.get(normSpeciesName(raw.name)) : null);
  if (!sp) return null;
  let mut = MUT_BY_ID.get(raw.mutation) || MUT_BY_NAME.get(raw.mutationName || raw.mutation) ||
    MUT_BY_ID.get('none');
  let weight = Number(raw.weight !== undefined ? raw.weight : raw.kg);
  if (!Number.isFinite(weight) || weight <= 0) weight = sp.minKg;
  weight = Math.round(clamp(weight, 0.01, sp.maxKg * 3) * 100) / 100;
  if (sp.id === 'relic_encantada') weight = RELIC_FIXED_KG;
  const fairValue = canonicalFishValue(sp, mut, weight, 1, 1);
  let value = Math.floor(Number(raw.value));
  if (!Number.isFinite(value) || value < 0) value = fairValue;
  value = Math.min(value, Math.round(fairValue * 1.6) + 10); // teto anti-inflação
  let uid = typeof raw.uid === 'string' && /^[A-Za-z0-9_-]{1,64}$/.test(raw.uid)
    ? raw.uid : newId('fish_', 8);
  if (seenUids.has(uid)) uid = newId('fish_', 8);
  seenUids.add(uid);
  return { uid, fishId: sp.id, name: sp.name, rarity: sp.rarity, mutation: mut.id,
    mutationName: mut.name, weight, value,
    region: KNOWN_REGIONS.has(raw.region) ? raw.region : sp.region,
    shape: (CAT.fishExtra[sp.id] || [])[4] || 'dart', fav: raw.fav === true };
}
// ------------------------------------------------------- v18.1 importação
// Caps de migração (documentados no README §8.3). Fórmula de moedas:
// cap(level) = 20.000 + 2.998*level^2  (nv1≈23k, nv25≈1,89M, nv50≈7,52M,
// nv70≈14,71M, nv100=30.000.000). Excesso NÃO some: vai p/ heldCoins
// (quarentena, não gastável) e entra no relatório de migração.
function coinsCapForLevel(level) {
  const l = clamp(Math.floor(Number(level) || 1), 1, 100);
  return Math.round(20000 + 2998 * l * l);
}
function boatReqApprox(price) { // barco não tem req no catálogo: gate por preço
  return clamp(Math.round(Math.sqrt(Math.max(0, price || 0)) / 10), 1, 85);
}
function profileFingerprint(raw) {
  // Hash de campos centrais do save bruto (ignora fingerprint do cliente:
  // quem declara é o servidor). Mudar 1 moeda muda o hash — limite honesto
  // documentado; o anti-clone pega reuso do MESMO save, não edição.
  const r = (raw && typeof raw === 'object') ? raw : {};
  const core = {
    coins: r.coins, level: r.level, xp: r.xp,
    fishBag: (Array.isArray(r.fishBag) ? r.fishBag : []).map(f => f && [f.uid, f.fishId || f.id, f.weight, f.value]),
    materials: r.materials, baits: r.baits, potions: r.potions,
    auroraTotems: r.auroraTotems,
    treasureMaps: (Array.isArray(r.treasureMaps) ? r.treasureMaps : []).map(m => m && [m.uid, m.tier, m.regionId]),
    ownedRods: r.ownedRods, ownedBoats: r.ownedBoats,
    companions: r.companions, bestiary: r.bestiary, quests: r.quests,
    defeatedBosses: r.defeatedBosses, stats: r.stats,
    achievements: r.achievements,
  };
  return sha256(canonical(core));
}

// ------------------------------------------------------- v18.1.1 classes
// Três classes de migração (o servidor declara, nunca o cliente):
//  - native-verified: perfil criado no servidor (profile-create-native);
//  - migrated-evidence: save importado com evidência coerente p/ o nível
//    (stats/bestiário/quests/chefes/descobertas sustentam o plausível);
//  - migrated-unverified: sem evidência, evidência fraca ou incoerente —
//    nível limitado ao plausível proporcional, caps mais apertados,
//    excesso em quarentena (heldCoins/heldItems/heldUnlocks, não usável),
//    fora dos rankings competitivos (quadro separado) até revalidar.
// Caps derivam da EVIDÊNCIA, não do fingerprint: editar 1 moeda muda o
// hash mas não muda classe/teto. Near-duplicate forte (uids de peixe /
// bestiário quase idêntico) também é recusado em outra conta/slot.
function migrationEvidence(raw) {
  const r = (raw && typeof raw === 'object' && !Array.isArray(raw)) ? raw : {};
  const rawStats = (r.stats && typeof r.stats === 'object') ? r.stats : null;
  let bestiarySum = 0, bestiarySpecies = 0;
  if (r.bestiary && typeof r.bestiary === 'object') {
    for (const e of Object.values(r.bestiary)) {
      if (e && typeof e === 'object' && Number(e.count) > 0) {
        bestiarySum += Math.floor(Number(e.count)); bestiarySpecies++;
      }
    }
  }
  const questsDone = (r.quests && typeof r.quests === 'object')
    ? Object.values(r.quests).filter(q => q && q.done === true).length : 0;
  const bossKills = (r.defeatedBosses && typeof r.defeatedBosses === 'object')
    ? Object.values(r.defeatedBosses).reduce((a, v) =>
        a + (v === true ? 1 : Math.max(0, Math.floor(Number(v) || 0))), 0) : 0;
  const discoveries = (r.rebirth && Array.isArray(r.rebirth.discoveries))
    ? r.rebirth.discoveries.length : 0;
  const achievements = Array.isArray(r.achievements) ? r.achievements.length : 0;
  const totalCaught = rawStats
    ? Math.max(0, Math.floor(Number(rawStats.totalCaught) || 0)) : null;
  // totalCaught que o bestiário não sustenta é clampado antes de virar evidência
  let coherentTotal = totalCaught;
  if (coherentTotal !== null && bestiarySpecies > 0 &&
      bestiarySum < coherentTotal * 0.5) {
    coherentTotal = Math.min(coherentTotal, Math.floor(bestiarySum * 1.5) + 50);
  }
  const evidence = Math.max(coherentTotal || 0, bestiarySum) +
    questsDone * 40 + bossKills * 120 + discoveries * 25 +
    Math.min(achievements, 20) * 10;
  const plausibleLevel = Math.min(100,
    Math.floor(1 + 2 * Math.sqrt(evidence)) + 5);
  const sources = [];
  if (totalCaught > 0) sources.push('stats');
  if (bestiarySum > 0) sources.push('bestiary');
  if (questsDone > 0) sources.push('quests');
  if (bossKills > 0) sources.push('bosses');
  if (discoveries > 0) sources.push('discoveries');
  if (achievements >= 3) sources.push('achievements');
  const issues = [];
  let severe = false;
  if (!sources.length) issues.push('sem-evidencia');
  if (totalCaught > 100 && bestiarySpecies > 0 &&
      (bestiarySum < totalCaught * 0.25 || bestiarySum > totalCaught * 2 + 100)) {
    issues.push('stats-bestiario-incoerente'); severe = true;
  }
  if (totalCaught !== null && totalCaught > 0 &&
      bestiarySpecies > totalCaught + 5) {
    issues.push('especies-acima-do-total'); severe = true;
  }
  if (rawStats && totalCaught !== null &&
      (Number(rawStats.perfectCatches) > totalCaught ||
       Number(rawStats.vertigoCaught) > totalCaught)) {
    issues.push('stats-internamente-incoerentes'); severe = true;
  }
  if (rawStats && Number(rawStats.bossesDefeated) > bossKills + 5 &&
      Number(rawStats.bossesDefeated) > bossKills * 2 + 5) {
    issues.push('chefes-stats-incoerentes');
  }
  const rawLevel = clampInt(r.level, 1, 100, 1);
  if (rawLevel < 100 && Number(r.xp) > xpNeeded(rawLevel) * 4) {
    issues.push('xp-incoerente-com-nivel');
  }
  if (questsDone > 0 && !totalCaught && bestiarySum === 0) {
    issues.push('quests-sem-capturas');
  }
  return { totalCaught, coherentTotal, bestiarySum, bestiarySpecies,
    questsDone, bossKills, discoveries, achievements, evidence,
    plausibleLevel, sources, issues, severe,
    hasStats: !!rawStats };
}
function classifyMigration(ev, claimedLevel) {
  const reasons = [...ev.issues];
  const strong = ev.sources.includes('stats') || ev.sources.includes('bestiary');
  if (!ev.sources.length || ev.evidence < 20) reasons.push('evidencia-insuficiente');
  else if (ev.severe) reasons.push('incoerencia-grave');
  else if (claimedLevel > 15 && !strong) reasons.push('sem-fonte-forte');
  else if (claimedLevel > ev.plausibleLevel + 10 &&
           claimedLevel > ev.plausibleLevel * 1.25 + 5) {
    reasons.push('nivel-muito-acima-da-evidencia');
  }
  const unverified = reasons.some(x =>
    ['sem-evidencia', 'evidencia-insuficiente', 'incoerencia-grave',
     'sem-fonte-forte', 'nivel-muito-acima-da-evidencia'].includes(x));
  return { class: unverified ? 'migrated-unverified' : 'migrated-evidence',
    competitiveEligible: !unverified, reasons };
}
function migrationOriginalSummary(raw, ev) {
  const r = (raw && typeof raw === 'object') ? raw : {};
  const list = v => (Array.isArray(v) ? v.filter(x => typeof x === 'string').slice(0, 80) : []);
  return {
    level: clampInt(r.level, 1, 100, 1),
    xp: clamp(Number(r.xp) || 0, 0, 1e12),
    coins: clampInt(r.coins, 0, 1e12, 0),
    totalCaught: ev.totalCaught, bestiarySum: ev.bestiarySum,
    bestiarySpecies: ev.bestiarySpecies, questsDone: ev.questsDone,
    bossKills: ev.bossKills,
    fishCount: Array.isArray(r.fishBag) ? r.fishBag.length : 0,
    ownedRods: list(r.ownedRods), ownedBoats: list(r.ownedBoats),
    companions: list(r.companions && r.companions.owned),
    vertigoLanterns: list(r.vertigoLanterns),
    unlockedRegions: list(r.unlockedRegions),
    achievements: list(r.achievements),
  };
}
function migrationIdentityOfRaw(raw) {
  const r = (raw && typeof raw === 'object') ? raw : {};
  const ev = migrationEvidence(r);
  return {
    fishUids: new Set((Array.isArray(r.fishBag) ? r.fishBag : [])
      .map(f => f && f.uid).filter(u => typeof u === 'string')),
    species: new Set(r.bestiary && typeof r.bestiary === 'object'
      ? Object.entries(r.bestiary).filter(([, e]) => e && Number(e.count) > 0)
          .map(([id]) => id) : []),
    level: clampInt(r.level, 1, 100, 1), totalCaught: ev.totalCaught || 0,
    bestiarySum: ev.bestiarySum,
  };
}
function migrationIdentityOfProfile(profile) {
  const held = profile.heldItems || {};
  const unlocks = profile.heldUnlocks || {};
  return {
    fishUids: new Set([...(profile.fishBag || []), ...(held.fish || [])]
      .map(f => f && f.uid).filter(u => typeof u === 'string')),
    species: new Set(Object.entries(profile.bestiary || {})
      .filter(([, e]) => e && Number(e.count) > 0).map(([id]) => id)),
    level: (profile.migration && profile.migration.original &&
      profile.migration.original.level) || profile.level,
    totalCaught: (profile.stats && profile.stats.totalCaught) || 0,
    bestiarySum: Object.values(profile.bestiary || {})
      .reduce((a, e) => a + (Number(e && e.count) || 0), 0),
    rods: new Set([...(profile.ownedRods || []), ...(unlocks.rods || [])]),
  };
}
// Mesmo save editado de leve (fingerprint muda) em outra conta/slot:
// só recusa com identidade forte — uids de peixe são únicos por save;
// bestiário grande quase idêntico + nível/total próximos também.
function nearDuplicateMigration(raw, excludeOwner) {
  const id = migrationIdentityOfRaw(raw);
  for (const acc of accounts.values()) {
    for (const [slotId, profile] of Object.entries(acc.slots || {})) {
      if (!profile || profile.origin !== 'migrated') continue;
      if (excludeOwner === acc.id + ':' + slotId) continue;
      const other = migrationIdentityOfProfile(profile);
      const fishOverlap = [...id.fishUids].filter(u => other.fishUids.has(u)).length;
      const fishMin = Math.min(id.fishUids.size, other.fishUids.size);
      if (fishOverlap >= 3 && fishMin > 0 && fishOverlap >= fishMin * 0.8) {
        return { owner: acc.id + ':' + slotId, reason: 'fish-uids' };
      }
      const spUnion = new Set([...id.species, ...other.species]).size;
      const spOverlap = [...id.species].filter(x => other.species.has(x)).length;
      const jaccard = spUnion ? spOverlap / spUnion : 0;
      const totalClose = Math.abs(id.totalCaught - other.totalCaught) <=
        Math.max(10, other.totalCaught * 0.05);
      if (id.species.size >= 15 && other.species.size >= 15 &&
          jaccard >= 0.9 && id.level === other.level && totalClose &&
          Math.abs(id.bestiarySum - other.bestiarySum) <=
            Math.max(10, other.bestiarySum * 0.05)) {
        return { owner: acc.id + ':' + slotId, reason: 'bestiary' };
      }
    }
  }
  return null;
}
// Saneia um perfil importado contra os catálogos. Retorna {profile, report}
// (v18.1): report = [{field, action, detail}] de tudo que foi clampado/
// removido/retido/sinalizado — o save LOCAL do cliente nunca é tocado.
// opts.restore=true: perfil já autoritativo restaurado do snapshot; caps de
// migração NÃO reaplicam (progresso ganho no servidor não é punido).
function sanitizeProfile(raw, opts) {
  const restore = !!(opts && opts.restore);
  const report = [];
  const rep = (field, action, detail) => {
    if (!restore) report.push({ field, action, detail: String(detail).slice(0, 200) });
  };
  const p = defaultProfile();
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) {
    rep('profile', 'flagged', 'perfil vazio/inválido: perfil inicial gerado');
    if (!restore) {
      const ev0 = migrationEvidence({});
      p.origin = 'migrated';
      p.migration = { status: 'migrated', class: 'migrated-unverified',
        competitiveEligible: false, fingerprint: null, importedAt: null,
        report, heldCoins: 0, evidence: ev0,
        original: migrationOriginalSummary({}, ev0), revalidations: [] };
    }
    return { profile: p, report };
  }
  // --- evidência de progresso + classe de migração (v18.1.1)
  const ev = migrationEvidence(raw);
  const rawStats = (raw.stats && typeof raw.stats === 'object') ? raw.stats : null;
  const bestiarySum = ev.bestiarySum, bestiarySpecies = ev.bestiarySpecies;
  const questsDoneRaw = ev.questsDone;
  const totalCaughtRaw = ev.coherentTotal;
  if (!restore && ev.totalCaught !== null && totalCaughtRaw !== null &&
      totalCaughtRaw < ev.totalCaught) {
    rep('stats.totalCaught', 'clamped',
      `totalCaught ${ev.totalCaught} incompatível com bestiário (${bestiarySum}); teto ${totalCaughtRaw}`);
  }
  for (const issue of ev.issues) {
    rep('migration.evidence', 'flagged', 'coerência: ' + issue);
  }
  // --- nível / XP
  const rawLevel = clampInt(raw.level, 1, 100, 1);
  p.level = rawLevel;
  p.xp = clamp(Number(raw.xp) || 0, 0, 1e12);
  let guard = 0;
  while (p.level < 100 && p.xp >= xpNeeded(p.level) && guard++ < 200) {
    p.xp -= xpNeeded(p.level); p.level++;
  }
  if (p.level !== rawLevel) {
    rep('level', 'adjusted', `XP acumulado sobe nível ${rawLevel} -> ${p.level} (consistência XP/nível)`);
  }
  if (p.level >= 100) { p.level = 100; p.xp = 0; }
  const claimedLevel = p.level;
  const classification = classifyMigration(ev, claimedLevel);
  const migClass = classification.class;
  const unverified = !restore && migClass === 'migrated-unverified';
  if (!restore) {
    // plausível generoso: nível <= 1 + 2*sqrt(evidência) + 5
    // (nv100 pede ~2.450 capturas-equivalentes; nv70 ~1.024; nv25 ~90;
    // sem evidência nenhuma o teto é 6 — nunca nv100 sem evidência)
    if (p.level > ev.plausibleLevel) {
      rep('level', 'clamped',
        `nível ${p.level} implausível p/ evidência ${ev.evidence} ` +
        `(fontes: ${ev.sources.join(',') || 'nenhuma'}); teto proporcional ` +
        `${ev.plausibleLevel}; classe ${migClass}; original preservado ` +
        'em migration.original (revalidável)');
      p.level = ev.plausibleLevel;
      p.xp = Math.min(p.xp, Math.max(0, xpNeeded(p.level) - 1));
    }
    rep('migration.class', 'classified',
      `${migClass} (evidência ${ev.evidence}, plausível ${ev.plausibleLevel}, ` +
      `fontes ${ev.sources.join(',') || 'nenhuma'}` +
      `${classification.reasons.length ? ', motivos ' + classification.reasons.join(',') : ''}); ` +
      (classification.competitiveEligible
        ? 'elegível p/ rankings competitivos'
        : 'FORA dos rankings competitivos (quadro separado) até revalidar'));
  }
  const L = p.level;
  // --- moedas (excesso -> heldCoins em quarentena)
  const rawCoins = clampInt(raw.coins, 0, 1e12, 0);
  if (restore) {
    p.coins = rawCoins;
    p.heldCoins = clampInt(raw.heldCoins, 0, 1e12, 0);
  } else {
    const cap = Math.floor(coinsCapForLevel(L) * (unverified ? 0.5 : 1));
    p.coins = Math.min(rawCoins, cap);
    p.heldCoins = Math.max(0, rawCoins - cap);
    if (p.heldCoins > 0) rep('coins', 'held',
      `${rawCoins} moedas acima do teto do nível ${L} (${cap}${unverified ? ', classe não verificada: metade' : ''}); ${p.heldCoins} retidas em quarentena (heldCoins, não gastáveis)`);
  }
  // --- peixes
  const seenUids = new Set();
  p.fishBag = (Array.isArray(raw.fishBag) ? raw.fishBag : []).slice(0, restore ? 2000 : 600)
    .map(f => sanitizeFish(f, seenUids)).filter(Boolean);
  p.aquarium = [];
  for (const a of (Array.isArray(raw.aquarium) ? raw.aquarium : []).slice(0, 16)) {
    if (a && typeof a === 'object') {
      const fish = sanitizeFish(a, seenUids);
      if (fish) { p.fishBag.push(fish); p.aquarium.push(fish.uid); }
    } else if (typeof a === 'string' && p.fishBag.some(f => f.uid === a)) {
      p.aquarium.push(a);
    }
  }
  if (!restore) {
    const bagCap = unverified ? 100 : 300;
    const valueCap = Math.floor(coinsCapForLevel(L) * (unverified ? 0.5 : 1));
    if (p.fishBag.length > bagCap ||
        p.fishBag.reduce((a, f) => a + f.value, 0) > valueCap) {
      const keepScore = f => (f.fav ? 1e15 : 0) +
        (p.aquarium.includes(f.uid) ? 1e14 : 0) + f.value;
      const ranked = [...p.fishBag].sort((a, b) => keepScore(b) - keepScore(a));
      const kept = new Set(); let total = 0;
      for (const f of ranked) {
        if (kept.size >= bagCap) break;
        if (!f.fav && total + f.value > valueCap && kept.size > 0) continue;
        kept.add(f.uid); total += f.value;
      }
      const heldFish = p.fishBag.filter(f => !kept.has(f.uid));
      p.fishBag = p.fishBag.filter(f => kept.has(f.uid));
      p.aquarium = p.aquarium.filter(u => kept.has(u));
      if (heldFish.length > 0) {
        p.heldItems.fish = heldFish.slice(0, 600);
        rep('fishBag', 'held',
          `${heldFish.length} peixe(s) em quarentena heldItems.fish (teto ${bagCap} peixes / valor total ${valueCap} no nível ${L}; favoritos/aquário/maior valor preservados; não vendáveis até revalidar)`);
      }
    }
  }
  // --- pilhas
  const stackCap = restore ? 9999 : (unverified ? 99 : 999);
  const checkStack = (field, obj, knownIds) => {
    if (restore || !obj || typeof obj !== 'object') return;
    const over = Object.entries(obj)
      .filter(([k, v]) => knownIds.includes(k) && Number(v) > stackCap);
    for (const [k, v] of over) {
      p.heldItems[field][k] = Math.min(99999, Math.floor(Number(v)) - stackCap);
    }
    if (over.length) rep(field, 'held',
      `excesso acima de ${stackCap} em quarentena heldItems.${field} (não usável): ${over.map(([k, v]) => k + '=' + v).join(', ')}`);
  };
  checkStack('materials', raw.materials, CAT.materials);
  checkStack('baits', raw.baits, Object.keys(CAT.baits));
  checkStack('potions', raw.potions, Object.keys(CAT.potions));
  p.materials = sanitizeStack(raw.materials, CAT.materials, stackCap);
  p.baits = sanitizeStack(raw.baits, Object.keys(CAT.baits), stackCap);
  p.potions = sanitizeStack(raw.potions, Object.keys(CAT.potions), stackCap);
  const totemCap = restore ? 999 : (unverified ? 5 : 50);
  p.auroraTotems = clampInt(raw.auroraTotems, 0, totemCap, 0);
  if (!restore && Number(raw.auroraTotems) > totemCap) {
    p.heldItems.auroraTotems = Math.min(99999,
      Math.floor(Number(raw.auroraTotems)) - totemCap);
    rep('auroraTotems', 'held',
      `${raw.auroraTotems} -> ${totemCap} ativos, ${p.heldItems.auroraTotems} em quarentena`);
  }
  let maps = (Array.isArray(raw.treasureMaps) ? raw.treasureMaps : []).slice(0, 60)
    .filter(m => m && typeof m === 'object')
    .map((m, i) => ({ uid: typeof m.uid === 'string' ? m.uid.slice(0, 64) : 'map_' + i,
      state: ['sealed', 'active', 'done'].includes(m.state) ? m.state : 'sealed',
      x: clamp(Number(m.x) || 0, -8500, 8500), y: clamp(Number(m.y) || 0, -8500, 8500),
      regionId: CAT.regions[m.regionId] ? m.regionId : 'porto',
      tier: clampInt(m.tier, 1, 5, 1), seed: Math.floor(Number(m.seed) || 0) }));
  const mapCap = restore ? 60 : (unverified ? 5 : 20);
  if (!restore && maps.length > mapCap) {
    const rankedMaps = maps.map((m, i) => [m, i])
      .sort((a, b) => b[0].tier - a[0].tier || a[1] - b[1]);
    p.heldItems.treasureMaps = rankedMaps.slice(mapCap).map(x => x[0]);
    maps = rankedMaps.slice(0, mapCap).sort((a, b) => a[1] - b[1]).map(x => x[0]);
    rep('treasureMaps', 'held',
      `${maps.length + p.heldItems.treasureMaps.length} -> ${mapCap} mapas ativos (maiores tiers), ${p.heldItems.treasureMaps.length} em quarentena`);
  }
  p.treasureMaps = maps;
  p.vertigoMapOwned = raw.vertigoMapOwned === true;
  if (!restore && p.vertigoMapOwned && L < 40) {
    p.vertigoMapOwned = false;
    p.heldUnlocks.vertigoMapOwned = true;
    rep('vertigoMapOwned', 'held', `mapa de Vertigo (250.000) implausível no nível ${L} (<40): quarentena heldUnlocks`);
  }
  // --- varas (req de nível do catálogo)
  const ownedRods = new Set(['improvisada']);
  for (const id of (Array.isArray(raw.ownedRods) ? raw.ownedRods : [])) {
    if (!CAT.rods[id]) continue;
    if (!restore && CAT.rods[id].req > L) {
      if (!p.heldUnlocks.rods.includes(id)) p.heldUnlocks.rods.push(id);
      rep('ownedRods', 'held', `vara ${id} exige nível ${CAT.rods[id].req} > ${L}: quarentena heldUnlocks.rods (não equipável)`);
      continue;
    }
    ownedRods.add(id);
  }
  p.ownedRods = [...ownedRods];
  p.equippedRod = ownedRods.has(raw.equippedRod) ? raw.equippedRod : p.ownedRods[0];
  p.rodEnchants = {};
  if (raw.rodEnchants && typeof raw.rodEnchants === 'object') {
    for (const rodId of p.ownedRods) {
      const e = raw.rodEnchants[rodId];
      if (CAT.enchants[e]) p.rodEnchants[rodId] = e;
    }
  }
  p.rodDurability = {};
  if (raw.rodDurability && typeof raw.rodDurability === 'object') {
    for (const rodId of p.ownedRods) {
      if (raw.rodDurability[rodId] !== undefined) {
        p.rodDurability[rodId] = clampInt(raw.rodDurability[rodId], 0, 150, 100);
      }
    }
  }
  // --- barcos (gate aproximado por preço)
  const ownedBoats = new Set(['jangada']);
  for (const id of (Array.isArray(raw.ownedBoats) ? raw.ownedBoats : [])) {
    if (CAT.boats[id] === undefined) continue;
    if (!restore && boatReqApprox(CAT.boats[id]) > L) {
      if (!p.heldUnlocks.boats.includes(id)) p.heldUnlocks.boats.push(id);
      rep('ownedBoats', 'held',
        `barco ${id} (${CAT.boats[id]} moedas) implausível no nível ${L}: quarentena heldUnlocks.boats`);
      continue;
    }
    ownedBoats.add(id);
  }
  p.ownedBoats = [...ownedBoats];
  p.equippedBoat = ownedBoats.has(raw.equippedBoat) ? raw.equippedBoat : 'jangada';
  // casco autoritativo: só barcos possuídos, finito, clamp [0,100], 2 casas;
  // ausente = 100 (não materializa); valor inválido vira 100 (nunca NaN).
  p.boatHulls = {};
  if (raw.boatHulls && typeof raw.boatHulls === 'object' &&
      !Array.isArray(raw.boatHulls)) {
    for (const boatId of p.ownedBoats) {
      const v = raw.boatHulls[boatId];
      if (v === undefined) continue;
      const n = Number(v);
      p.boatHulls[boatId] = Number.isFinite(n)
        ? Math.round(clamp(n, 0, 100) * 100) / 100 : 100;
    }
  }
  // --- mergulho / lamparinas / trajes
  const dg = (raw.diveGear && typeof raw.diveGear === 'object') ? raw.diveGear : {};
  const gearCap = restore ? 9 : (L >= 60 ? 9 : L >= 45 ? 7 : L >= 30 ? 5 : L >= 15 ? 3 : L >= 5 ? 2 : 1);
  p.diveGear = { mask: clampInt(dg.mask, 1, gearCap, 1),
    tank: clampInt(dg.tank, 1, gearCap, 1), fins: clampInt(dg.fins, 1, gearCap, 1) };
  if (!restore && [dg.mask, dg.tank, dg.fins].some(v => Number(v) > gearCap)) {
    rep('diveGear', 'clamped', `equipamento de mergulho acima do teto ${gearCap} do nível ${L}`);
  }
  p.vertigoLanterns = [...new Set((Array.isArray(raw.vertigoLanterns) ? raw.vertigoLanterns : [])
    .filter(id => CAT.lanterns[id]))].filter(id => {
      const req = id === 'lamp_fantasma' ? 70 : 65; // Vertigo exige 65
      if (!restore && L < req) {
        if (!p.heldUnlocks.lanterns.includes(id)) p.heldUnlocks.lanterns.push(id);
        rep('vertigoLanterns', 'held', `lamparina ${id} exige nível ~${req} > ${L}: quarentena`);
        return false;
      }
      return true;
    });
  p.equippedLantern = p.vertigoLanterns.includes(raw.equippedLantern) ? raw.equippedLantern : '';
  p.coldSuitOwned = raw.coldSuitOwned === true;
  if (!restore && p.coldSuitOwned && L < 35) {
    p.coldSuitOwned = false;
    p.heldUnlocks.coldSuitOwned = true;
    rep('coldSuitOwned', 'held', `Traje de Frio (150.000) implausível no nível ${L} (<35): quarentena`);
  }
  const cu = (raw.craftedUpgrades && typeof raw.craftedUpgrades === 'object')
    ? raw.craftedUpgrades : {};
  const upgradeReq = { thermalSuit: 20, omniSuit: 50, abyssLantern: 15, boatRadar: 25 };
  for (const k of Object.keys(p.craftedUpgrades)) {
    p.craftedUpgrades[k] = cu[k] === true;
    if (!restore && p.craftedUpgrades[k] && L < (upgradeReq[k] || 1)) {
      p.craftedUpgrades[k] = false;
      p.heldUnlocks.craftedUpgrades[k] = true;
      rep('craftedUpgrades.' + k, 'held', `exige nível ${upgradeReq[k]} > ${L}: quarentena`);
    }
  }
  const suitOwned = { cold: p.coldSuitOwned, thermal: p.craftedUpgrades.thermalSuit,
    omni: p.craftedUpgrades.omniSuit };
  p.equippedSuit = suitOwned[raw.equippedSuit] ? raw.equippedSuit : '';
  // --- companheiros (req do catálogo)
  const compRaw = raw.companions && typeof raw.companions === 'object' ? raw.companions : {};
  const compOwned = [...new Set((Array.isArray(compRaw.owned) ? compRaw.owned
    : Array.isArray(raw.companions) ? raw.companions : []).filter(id => CAT.companions[id]))]
    .filter(id => {
      if (!restore && CAT.companions[id].req > L) {
        if (!p.heldUnlocks.companions.includes(id)) p.heldUnlocks.companions.push(id);
        rep('companions', 'held',
          `companheiro ${id} exige nível ${CAT.companions[id].req} > ${L}: quarentena`);
        return false;
      }
      return true;
    });
  p.companions = { owned: compOwned,
    active: compOwned.includes(compRaw.active) ? compRaw.active : '' };
  // --- bestiário
  p.bestiary = {};
  if (raw.bestiary && typeof raw.bestiary === 'object') {
    for (const [fid, entry] of Object.entries(raw.bestiary).slice(0, 300)) {
      const sp = SPECIES_BY_ID.get(fid);
      if (!sp || !entry || typeof entry !== 'object') continue;
      p.bestiary[fid] = { count: clampInt(entry.count, 0, restore ? 1e6 : 500 + L * 500, 0),
        maxKg: Math.round(clamp(Number(entry.maxKg) || 0, 0, sp.maxKg * 3) * 100) / 100,
        mutations: [...new Set((Array.isArray(entry.mutations) ? entry.mutations : [])
          .filter(id => MUT_BY_ID.has(id)))] };
    }
  }
  if (!restore && totalCaughtRaw !== null) {
    const sum = Object.values(p.bestiary).reduce((a, e) => a + e.count, 0);
    const capSum = Math.floor(totalCaughtRaw * 1.5) + 50;
    if (sum > capSum && sum > 0) {
      const scale = capSum / sum;
      for (const e of Object.values(p.bestiary)) e.count = Math.floor(e.count * scale);
      rep('bestiary', 'clamped',
        `contagens do bestiário (${sum}) acima do total capturado (${totalCaughtRaw}); escaladas p/ ${capSum}`);
    }
  }
  // --- regiões / baús
  p.unlockedRegions = [...new Set((Array.isArray(raw.unlockedRegions) ? raw.unlockedRegions : [])
    .filter(id => CAT.regions[id]))].filter(id => {
      if (!restore && CAT.regions[id].req > L) {
        if (!p.heldUnlocks.regions.includes(id)) p.heldUnlocks.regions.push(id);
        rep('unlockedRegions', 'held', `região ${id} exige nível ${CAT.regions[id].req} > ${L}: quarentena`);
        return false;
      }
      return true;
    });
  if (!p.unlockedRegions.includes('porto')) p.unlockedRegions.push('porto');
  syncUnlocks(p);
  p.openedChests = [...new Set((Array.isArray(raw.openedChests) ? raw.openedChests : [])
    .filter(id => typeof id === 'string' && id.length <= 48))].slice(0, 32)
    .filter(id => {
      if (!restore && CAT.regions[id] && CAT.regions[id].req > L) {
        if (!p.heldUnlocks.openedChests.includes(id)) p.heldUnlocks.openedChests.push(id);
        rep('openedChests', 'held', `baú de ${id} exige nível ${CAT.regions[id].req} > ${L}: quarentena`);
        return false;
      }
      return true;
    });
  // --- quests (done exige nível aproximado da região/etapa)
  const questReq = { q1: 1, q2: 5, q3: 10, q4: 15, q5: 10, q6: 25,
    vq1: 65, vq2: 65, vq3: 65, vq4: 65, vq5: 65, vq6: 65, vq7: 65, vq8: 65 };
  p.quests = {};
  if (raw.quests && typeof raw.quests === 'object') {
    for (const [qid, q] of Object.entries(raw.quests)) {
      if (!CAT.quests[qid] || !q || typeof q !== 'object') continue;
      let prog = clampInt(q.prog, 0, CAT.quests[qid].target, 0);
      let done = q.done === true;
      if (!restore && done && L < (questReq[qid] || 1)) {
        done = false; prog = Math.min(prog, CAT.quests[qid].target - 1);
        if (!p.heldUnlocks.quests.includes(qid)) p.heldUnlocks.quests.push(qid);
        rep('quests.' + qid, 'held',
          `quest concluída implausível no nível ${L} (exige ~${questReq[qid]}); reaberta, conclusão em quarentena`);
      }
      p.quests[qid] = { prog, done };
    }
  }
  // --- chefes
  p.defeatedBosses = {};
  if (raw.defeatedBosses && typeof raw.defeatedBosses === 'object') {
    for (const bid of Object.keys(CAT.bosses)) {
      const v = raw.defeatedBosses[bid];
      const n = v === true ? 1 : clampInt(v, 0, restore ? 100000 : 20 + L * 2, 0);
      if (n <= 0) continue;
      if (!restore && L < CAT.bosses[bid].minLevel) {
        p.heldUnlocks.bosses[bid] = n;
        rep('defeatedBosses.' + bid, 'held',
          `chefe exige nível ${CAT.bosses[bid].minLevel} > ${L}: ${n} vitória(s) em quarentena`);
        continue;
      }
      p.defeatedBosses[bid] = n;
    }
  }
  // --- rebirth / descobertas
  const rb = (raw.rebirth && typeof raw.rebirth === 'object') ? raw.rebirth : {};
  p.rebirth.discoveries = [...new Set((Array.isArray(rb.discoveries) ? rb.discoveries : [])
    .filter(id => CAT.discoveries[id]))].filter(id => {
      const req = CAT.regions[CAT.discoveries[id].region]
        ? CAT.regions[CAT.discoveries[id].region].req : 1;
      if (!restore && L < req) {
        if (!p.heldUnlocks.discoveries.includes(id)) p.heldUnlocks.discoveries.push(id);
        rep('rebirth.discoveries', 'held', `descoberta ${id} exige nível ~${req} > ${L}: quarentena`);
        return false;
      }
      return true;
    });
  p.rebirth.mysteriesDone = [...new Set((Array.isArray(rb.mysteriesDone) ? rb.mysteriesDone : [])
    .filter(id => CAT.mysteries[id]))].filter(id => {
      if (!restore && !CAT.mysteries[id].clues.every(c => p.rebirth.discoveries.includes(c))) {
        if (!p.heldUnlocks.mysteries.includes(id)) p.heldUnlocks.mysteries.push(id);
        rep('rebirth.mysteriesDone', 'held', `mistério ${id} sem as descobertas-pista ativas: quarentena`);
        return false;
      }
      return true;
    });
  p.rebirth.creaturesSeen = [...new Set((Array.isArray(rb.creaturesSeen) ? rb.creaturesSeen : [])
    .filter(id => CREATURE_DEFS.some(c => c.id === id)))];
  p.rebirth.creaturesObserved = [...new Set(
    (Array.isArray(rb.creaturesObserved) ? rb.creaturesObserved : [])
      .filter(id => CREATURE_DEFS.some(c => c.id === id)))];
  p.rebirth.knowledge = clampInt(rb.knowledge, 0, restore ? 100000 : 1000 + L * 20, 0);
  p.rebirth.secrets = [...new Set((Array.isArray(rb.secrets) ? rb.secrets : [])
    .filter(id => CAT.regions[id]))];
  p.rebirth.coopDone = clampInt(rb.coopDone, 0, restore ? 100000 : 10 + L * 2, 0);
  p.rebirth.coopUnlocks = [...new Set((Array.isArray(rb.coopUnlocks) ? rb.coopUnlocks : [])
    .filter(id => typeof id === 'string' && id.length <= 64))].slice(-64);
  if (rb.sites && typeof rb.sites === 'object') {
    for (const [sid, v] of Object.entries(rb.sites).slice(0, 32)) {
      if (CAT.discoveries[sid] && v && typeof v === 'object') {
        p.rebirth.sites[sid] = { points: clampInt(v.points, 0, 4, 0), done: v.done === true };
      }
    }
  }
  if (rb.dailyInv && typeof rb.dailyInv === 'object') {
    p.rebirth.dailyInv = { date: String(rb.dailyInv.date || '').slice(0, 10),
      siteId: CAT.discoveries[rb.dailyInv.siteId] ? rb.dailyInv.siteId : '',
      done: rb.dailyInv.done === true };
  }
  // --- stats (tetos por nível)
  if (rawStats) {
    for (const k of Object.keys(p.stats)) {
      p.stats[k] = clamp(Number(rawStats[k]) || 0, 0, 1e9);
    }
    p.stats.totalCaught = Math.floor(p.stats.totalCaught);
    if (!restore) {
      if (totalCaughtRaw !== null) p.stats.totalCaught = Math.min(p.stats.totalCaught, totalCaughtRaw);
      const caughtCap = Math.max(1000, L * L * 4);
      if (p.stats.totalCaught > caughtCap) {
        rep('stats.totalCaught', 'clamped', `${p.stats.totalCaught} -> ${caughtCap} (teto do nível ${L})`);
        p.stats.totalCaught = caughtCap;
      }
      const statCaps = { perfectCatches: p.stats.totalCaught,
        vertigoCaught: p.stats.totalCaught, bossesDefeated: 20 + L * 2,
        treasuresFound: 100 + L * 20, rareFinds: 100 + L * 20,
        rareFindsTotal: 100 + L * 20, hunts: 100 + L * 20, maxWeight: 20000 };
      for (const [k, cap] of Object.entries(statCaps)) {
        if (p.stats[k] > cap) {
          rep('stats.' + k, 'clamped', `${p.stats[k]} -> ${cap}`);
          p.stats[k] = cap;
        }
      }
    }
  }
  // --- conquistas: valida as mapeáveis, sinaliza as demais
  if (raw.achStats && typeof raw.achStats === 'object') {
    for (const k of Object.keys(p.achStats)) {
      if (Number.isFinite(Number(raw.achStats[k]))) p.achStats[k] = Number(raw.achStats[k]);
    }
  }
  const speciesCount = Object.values(p.bestiary).filter(e => e.count > 0).length;
  const bossTotal = Object.values(p.defeatedBosses).reduce((a, v) => a + v, 0);
  const raritySeen = rank => Object.entries(p.bestiary).some(([fid, e]) =>
    e.count > 0 && SPECIES_BY_ID.get(fid) &&
    RARITY_RANK[SPECIES_BY_ID.get(fid).rarity] >= rank);
  const achCheck = {
    ach_primeiro: p.stats.totalCaught >= 1, ach_50: p.stats.totalCaught >= 50,
    ach_250: p.stats.totalCaught >= 250, ach_1000: p.stats.totalCaught >= 1000,
    ach_esp10: speciesCount >= 10, ach_esp50: speciesCount >= 50,
    ach_esp100: speciesCount >= 100, ach_esp200: speciesCount >= 200,
    ach_raro: raritySeen(3), ach_epico: raritySeen(5), ach_lendario: raritySeen(6),
    ach_mitico: raritySeen(7), ach_exotico: raritySeen(8), ach_secreto: raritySeen(9),
    ach_reliquia: !!(p.bestiary.relic_encantada && p.bestiary.relic_encantada.count > 0),
    ach_mutacao: Object.values(p.bestiary).some(e => e.mutations.some(m => m !== 'none')),
    ach_perfeito10: p.stats.perfectCatches >= 10,
    ach_venda10k: p.achStats.totalSoldCoins >= 10000,
    ach_venda100k: p.achStats.totalSoldCoins >= 100000,
    ach_venda1m: p.achStats.totalSoldCoins >= 1000000,
    ach_nv10: L >= 10, ach_nv25: L >= 25, ach_nv50: L >= 50,
    ach_nv75: L >= 75, ach_nv100: L >= 100,
    ach_reg4: p.unlockedRegions.length >= 4, ach_reg8: p.unlockedRegions.length >= 8,
    ach_reg16: p.unlockedRegions.length >= 16,
    ach_chefe1: bossTotal >= 1, ach_chefe5: bossTotal >= 5,
    ach_vertigo1: p.stats.vertigoCaught >= 1, ach_vertigo25: p.stats.vertigoCaught >= 25,
    ach_aurora: p.achStats.auroraSeen >= 1, ach_evento: p.achStats.eventCatches >= 1,
    ach_evento10: p.achStats.eventCatches >= 10,
    ach_contrato1: p.achStats.contractsDone >= 1, ach_contrato10: p.achStats.contractsDone >= 10,
    ach_fav1: p.achStats.favoritesMade >= 1, ach_fav5: p.achStats.favoritesMade >= 5,
    ach_peso100: p.stats.maxWeight >= 100, ach_peso500: p.stats.maxWeight >= 500,
    ach_disc1: p.rebirth.discoveries.length >= 1,
    ach_disc8: p.rebirth.discoveries.length >= 8,
    ach_disc16: p.rebirth.discoveries.length >= 16,
    ach_mist1: p.rebirth.mysteriesDone.length >= 1,
    ach_mist3: p.rebirth.mysteriesDone.length >= 3,
    ach_mist4: p.rebirth.mysteriesDone.length >= 4,
    ach_cri6: p.rebirth.creaturesSeen.length >= 6,
    ach_coop1: p.rebirth.coopDone >= 1,
    ach_obs6: p.rebirth.creaturesObserved.length >= 6,
    ach_bestiario218: speciesCount >= 218,
  };
  p.achievements = [...new Set((Array.isArray(raw.achievements) ? raw.achievements : [])
    .filter(id => CAT.achievements.includes(id)))].filter(id => {
      if (restore) return true;
      if (id in achCheck) {
        if (!achCheck[id]) {
          if (!p.heldUnlocks.achievements.includes(id)) {
            p.heldUnlocks.achievements.push(id);
          }
          rep('achievements', 'held', `conquista ${id} incompatível com stats/bestiário: quarentena`);
          return false;
        }
        return true;
      }
      rep('achievements', 'flagged', `conquista ${id} sem validação mapeável: mantida, sinalizada`);
      return true;
    });
  p.titles = [...new Set(['novato',
    ...(Array.isArray(raw.titles) ? raw.titles : []).filter(id => CAT.titles.includes(id))])];
  p.equippedBait = CAT.baits[raw.equippedBait] ? raw.equippedBait : '';
  p.playerHp = clampInt(raw.playerHp, 1, 100, 100);
  if (raw.materialQuests && typeof raw.materialQuests === 'object') {
    for (const qid of Object.keys(CAT.matQuests)) {
      const v = raw.materialQuests[qid];
      if (v && typeof v === 'object') {
        p.materialQuests[qid] = { done: clampInt(v.done, 0, restore ? 100000 : 10 + L * 2, 0),
          lastAt: clamp(Number(v.lastAt) || 0, 0, now()) };
      }
    }
  }
  p.bossCooldownUntil = clamp(Number(raw.bossCooldownUntil) || 0, 0, now() + 15 * 60000);
  // origem/classe/quarentena (v18.1.1): restore preserva o que o servidor
  // já tinha (progresso ganho aqui nunca é re-clampado; classe antiga sem
  // campo é derivada da evidência, sem punir nível/itens já autoritativos);
  // importação NUNCA vira nativa, mesmo se o save declarar origin native.
  if (restore) {
    p.origin = raw.origin === 'native' ? 'native' : 'migrated';
    const mig = (raw.migration && typeof raw.migration === 'object') ? raw.migration : {};
    const held = (raw.heldItems && typeof raw.heldItems === 'object') ? raw.heldItems : {};
    p.heldItems = {
      fish: (Array.isArray(held.fish) ? held.fish : []).slice(0, 600)
        .map(f => sanitizeFish(f, seenUids)).filter(Boolean),
      materials: sanitizeStack(held.materials, CAT.materials, 99999),
      baits: sanitizeStack(held.baits, Object.keys(CAT.baits), 99999),
      potions: sanitizeStack(held.potions, Object.keys(CAT.potions), 99999),
      auroraTotems: clampInt(held.auroraTotems, 0, 99999, 0),
      treasureMaps: (Array.isArray(held.treasureMaps) ? held.treasureMaps : [])
        .slice(0, 60).filter(m => m && typeof m === 'object')
        .map((m, i) => ({ uid: typeof m.uid === 'string' ? m.uid.slice(0, 64) : 'held-map-' + i,
          state: ['sealed', 'active', 'done'].includes(m.state) ? m.state : 'sealed',
          x: clamp(Number(m.x) || 0, -8500, 8500),
          y: clamp(Number(m.y) || 0, -8500, 8500),
          regionId: CAT.regions[m.regionId] ? m.regionId : 'porto',
          tier: clampInt(m.tier, 1, 5, 1),
          seed: Math.floor(Number(m.seed) || 0) })),
    };
    const hu = (raw.heldUnlocks && typeof raw.heldUnlocks === 'object')
      ? raw.heldUnlocks : {};
    const heldList = (v, known) => [...new Set((Array.isArray(v) ? v : [])
      .filter(id => typeof id === 'string' && known(id)))].slice(0, 80);
    p.heldUnlocks = {
      rods: heldList(hu.rods, id => !!CAT.rods[id]),
      boats: heldList(hu.boats, id => CAT.boats[id] !== undefined),
      companions: heldList(hu.companions, id => !!CAT.companions[id]),
      lanterns: heldList(hu.lanterns, id => !!CAT.lanterns[id]),
      regions: heldList(hu.regions, id => !!CAT.regions[id]),
      quests: heldList(hu.quests, id => !!CAT.quests[id]),
      bosses: {}, discoveries: heldList(hu.discoveries, id => !!CAT.discoveries[id]),
      mysteries: heldList(hu.mysteries, id => !!CAT.mysteries[id]),
      achievements: heldList(hu.achievements, id => CAT.achievements.includes(id)),
      vertigoMapOwned: hu.vertigoMapOwned === true,
      coldSuitOwned: hu.coldSuitOwned === true,
      craftedUpgrades: {},
      openedChests: heldList(hu.openedChests, id => id.length <= 48),
    };
    if (hu.bosses && typeof hu.bosses === 'object') {
      for (const bid of Object.keys(CAT.bosses)) {
        const n = clampInt(hu.bosses[bid], 0, 100000, 0);
        if (n > 0) p.heldUnlocks.bosses[bid] = n;
      }
    }
    if (hu.craftedUpgrades && typeof hu.craftedUpgrades === 'object') {
      for (const k of Object.keys(p.craftedUpgrades)) {
        if (hu.craftedUpgrades[k] === true) p.heldUnlocks.craftedUpgrades[k] = true;
      }
    }
    const validClasses = ['native-verified', 'migrated-evidence',
      'migrated-unverified'];
    let restoredClass = validClasses.includes(mig.class) ? mig.class : null;
    if (p.origin === 'native') restoredClass = 'native-verified';
    else if (!restoredClass || restoredClass === 'native-verified') {
      restoredClass = classifyMigration(ev,
        (mig.original && mig.original.level) || p.level).class;
    }
    p.migration = {
      status: p.origin, class: restoredClass,
      competitiveEligible: restoredClass !== 'migrated-unverified',
      fingerprint: typeof mig.fingerprint === 'string' ? mig.fingerprint : null,
      importedAt: mig.importedAt || raw.importedAt || null,
      report: Array.isArray(mig.report) ? mig.report.slice(0, 100) : [],
      heldCoins: p.heldCoins,
      evidence: (mig.evidence && typeof mig.evidence === 'object') ? mig.evidence : ev,
      original: (mig.original && typeof mig.original === 'object')
        ? mig.original : migrationOriginalSummary(raw, ev),
      revalidations: Array.isArray(mig.revalidations)
        ? mig.revalidations.slice(-20) : [],
    };
    p.importedAt = raw.importedAt || p.migration.importedAt || null;
  } else {
    if (raw.origin === 'native') {
      rep('origin', 'flagged',
        'save declarou origin native: ignorado (importação é sempre migrada)');
    }
    p.origin = 'migrated';
    p.migration = { status: 'migrated', class: migClass,
      competitiveEligible: classification.competitiveEligible,
      fingerprint: null, importedAt: null, report, heldCoins: p.heldCoins,
      evidence: ev, original: migrationOriginalSummary(raw, ev),
      revalidations: [] };
  }
  return { profile: p, report };
}
function getAccount(conn) { return conn.accountId ? accounts.get(conn.accountId) : null; }
function getProfile(conn) {
  const acc = getAccount(conn);
  return acc && conn.slotId ? acc.slots[conn.slotId] || null : null;
}
function profileView(profile) {
  if (!profile) return null;
  const view = JSON.parse(JSON.stringify(profile));
  // poções ativas: remaining em segundos (formato do cliente) + until
  for (const cat of Object.keys(view.activePotions || {})) {
    const ap = view.activePotions[cat];
    if (ap) ap.remaining = Math.max(0, Math.round((ap.until - now()) / 1000));
  }
  return view;
}
function accountView(conn) {
  const acc = getAccount(conn);
  if (!acc) return { exists: false, auto: false, identity: null, rev: 0,
    profile: null, pendingClaims: [] };
  const profile = getProfile(conn);
  return { exists: true, accountId: acc.id, auto: !!acc.auto,
    identity: acc.auto ? 'auto' : 'legacy', slotId: conn.slotId,
    rev: profile ? profile.rev : 0, profile: profileView(profile),
    pendingClaims: acc.pendingClaims.filter(c => !c.slotId || c.slotId === conn.slotId) };
}
// Credita recompensa direto no perfil (se existir) + pendingClaim p/ ack;
// sem perfil, fica pendente não-creditado até a importação/criação.
function creditClaim(accountId, slotId, source, id, reward, detail) {
  const acc = accounts.get(accountId);
  if (!acc) return null;
  const claim = { claimId: newId('claim_', 8), source, id, slotId: slotId || null,
    reward, at: now(), credited: false };
  const profile = slotId ? acc.slots[slotId] : null;
  if (profile) {
    applyReward(profile, reward);
    profile.rev++;
    claim.credited = true;
    ledgerAppend(accountId, slotId, null, 'claim:' + source,
      { coins: reward.coins || 0, xp: reward.xp || 0 }, { id, ...(detail || {}) });
  }
  acc.pendingClaims.push(claim);
  if (acc.pendingClaims.length > 200) acc.pendingClaims.splice(0, acc.pendingClaims.length - 200);
  // avisa conexões online da conta
  for (const conn of conns) {
    if (conn.accountId === accountId && !conn.closed) {
      conn.send({ t: 'act-reward', claim,
        profile: profile && conn.slotId === slotId ? profileView(profile) : undefined,
        rev: profile ? profile.rev : undefined });
    }
  }
  saveStateNow('claim');
  return claim;
}
function applyReward(profile, reward) {
  if (!reward) return;
  if (reward.coins) profile.coins = clamp(profile.coins + Math.round(reward.coins), 0, 1e12);
  if (reward.xp) addXp(profile, reward.xp);
  if (reward.materials) {
    for (const [mid, qty] of Object.entries(reward.materials)) {
      if (CAT.materials.includes(mid)) {
        profile.materials[mid] = clamp((profile.materials[mid] || 0) + qty, 0, 9999);
      }
    }
  }
  if (reward.baits) {
    for (const [bid, qty] of Object.entries(reward.baits)) {
      if (CAT.baits[bid]) profile.baits[bid] = clamp((profile.baits[bid] || 0) + qty, 0, 9999);
    }
  }
  if (reward.potions) {
    for (const [pid2, qty] of Object.entries(reward.potions)) {
      if (CAT.potions[pid2]) profile.potions[pid2] = clamp((profile.potions[pid2] || 0) + qty, 0, 9999);
    }
  }
  if (reward.relics) {
    for (let i = 0; i < Math.min(20, reward.relics); i++) {
      profile.fishBag.push(sanitizeFish({ fishId: 'relic_encantada', weight: 21,
        value: 50000, mutation: 'none' }, new Set(profile.fishBag.map(f => f.uid))));
    }
  }
  if (reward.knowledge) profile.rebirth.knowledge += reward.knowledge;
  if (reward.auroraTotems) profile.auroraTotems += reward.auroraTotems;
}

// ------------------------------------------------------- contas/auth
function genSecret() { return crypto.randomBytes(32).toString('base64url'); }
function genRecoveryCode() {
  const alphabet = 'ABCDEFGHJKMNPQRSTUVWXYZ23456789';
  const bytes = crypto.randomBytes(16);
  const chars = [...bytes].map(b => alphabet[b % alphabet.length]).join('');
  return chars.match(/.{4}/g).join('-');
}
const normRecovery = code => String(code || '').toUpperCase().replace(/[^A-Z0-9]/g, '');
function secretMatches(hash, secret) {
  if (typeof secret !== 'string' || secret.length < 20 || secret.length > 128) return false;
  return hashEquals(sha256(secret), hash);
}
function handleAuthRegister(conn, msg) {
  const opId = validOpId(msg.opId) ? msg.opId : null;
  if (!opId) return conn.sendError('invalid-op', 'auth-register precisa de opId válido.');
  if (conn._authCache && conn._authCache.opId === opId) {
    return conn.send(conn._authCache.response); // replay na mesma conexão
  }
  if (econLocked) return conn.sendError('economy-locked',
    'Economia travada: o estado persistido corrompeu e o servidor está em modo fail-closed. Contate o dono do servidor.');
  if (conn.accountId) {
    const bound = getAccount(conn);
    // v18.3: cliente antigo chama auth-register depois do hello, mas a
    // identidade automática já existe — responde ok SEM secret/recovery
    // (nenhum código é mostrado/emitido no fluxo automático).
    if (bound && bound.auto) {
      const response = { t: 'auth-ok', opId, ok: true, auto: true,
        accountId: bound.id, account: accountView(conn) };
      conn._authCache = { opId, response };
      return conn.send(response);
    }
    return conn.sendError('already-authenticated',
      'Esta conexão já está autenticada numa conta.');
  }
  const pid = conn.player.pid;
  if (accountsByPid.has(pid)) return conn.sendError('already-registered',
    'Este pid já tem uma conta. Entre com accountId+secret ou use auth-recover com o código de recuperação.');
  if (!ipRateOk(conn.ip, 'auth-register', envNum('OO_AUTH_REGISTER_PER_HOUR', 30), 3600000)) {
    audit('warn', 'auth-register-rate', null, pid, conn.ip);
    return conn.sendError('rate-limited', 'Registros demais deste endereço; aguarde.');
  }
  const secret = genSecret(), recoveryCode = genRecoveryCode();
  const acc = { id: newId('acc_', 12), secretHash: sha256(secret),
    recoveryHash: sha256(normRecovery(recoveryCode)), createdAt: now(),
    boundPid: pid, slots: {}, pendingClaims: [], guildId: null, lastSeq: 0,
    name: conn.player.name || '' };
  accounts.set(acc.id, acc);
  accountsByPid.set(pid, acc.id);
  conn.accountId = acc.id;
  conn.player.accountId = acc.id;
  ledgerAppend(acc.id, conn.slotId, opId, 'auth-register', {}, { pid });
  saveStateNow('auth-register'); // segredo só existe no retorno: persiste já
  const response = { t: 'auth-ok', opId, ok: true, auto: false,
    accountId: acc.id, secret, recoveryCode, account: accountView(conn) };
  conn._authCache = { opId, response };
  conn.send(response);
  console.log(`[conta] registrada ${acc.id} (pid ${pid})`);
}
function handleAuthRevoke(conn, msg) {
  const opId = validOpId(msg.opId) ? msg.opId : null;
  if (!opId) return conn.sendError('invalid-op', 'auth-revoke precisa de opId válido.');
  const acc = getAccount(conn);
  if (!acc) return conn.sendError('not-authenticated', 'auth-revoke exige conta autenticada.');
  if (acc.auto) {
    // conta automática não tem segredo conhecido p/ rotacionar nem emite
    // um: a identidade é pid+stok do aparelho. No-op ok p/ cliente antigo.
    audit('info', 'auth-revoke-auto-noop', acc.id, conn.player.pid, '');
    return conn.send({ t: 'auth-ok', opId, ok: true, auto: true,
      rotated: false, accountId: acc.id, account: accountView(conn) });
  }
  if (!ipRateOk(conn.ip, 'auth-revoke', 20, 3600000)) {
    return conn.sendError('rate-limited', 'Rotações demais; aguarde.');
  }
  const secret = genSecret();
  acc.secretHash = sha256(secret); // segredo antigo morre na hora
  ledgerAppend(acc.id, conn.slotId, opId, 'auth-revoke', {}, {});
  audit('info', 'auth-revoke', acc.id, conn.player.pid, '');
  saveStateNow('auth-revoke');
  conn.send({ t: 'auth-ok', opId, accountId: acc.id, secret, rotated: true });
}
function handleAuthRecover(conn, msg) {
  const opId = validOpId(msg.opId) ? msg.opId : null;
  if (!opId) return conn.sendError('invalid-op', 'auth-recover precisa de opId válido.');
  if (econLocked) return conn.sendError('economy-locked',
    'Economia travada (fail-closed): recuperação indisponível até o dono restaurar o estado.');
  if (!ipRateOk(conn.ip, 'auth-recover', envNum('OO_AUTH_RECOVER_PER_HOUR', 10), 3600000)) {
    audit('warn', 'auth-recover-rate', null, null, conn.ip);
    return conn.sendError('rate-limited', 'Tentativas de recuperação demais; aguarde.');
  }
  const acc = typeof msg.accountId === 'string' ? accounts.get(msg.accountId) : null;
  const code = normRecovery(msg.recoveryCode);
  if (!acc || code.length < 12 || !hashEquals(sha256(code), acc.recoveryHash)) {
    audit('warn', 'auth-recover-failed', acc ? acc.id : null, null, conn.ip);
    return conn.sendError('auth-invalid', 'accountId ou código de recuperação inválido.');
  }
  const secret = genSecret(), recoveryCode = genRecoveryCode();
  acc.secretHash = sha256(secret);
  acc.recoveryHash = sha256(normRecovery(recoveryCode));
  ledgerAppend(acc.id, null, opId, 'auth-recover', {}, {});
  audit('info', 'auth-recover', acc.id, null, '');
  saveStateNow('auth-recover');
  // código de recuperação prova a conta: vincula esta conexão (se já entrou)
  conn.accountId = acc.id;
  if (conn.player) { conn.player.accountId = acc.id; syncGuildTag(conn); }
  conn.send({ t: 'auth-ok', opId, accountId: acc.id, secret, recoveryCode, recovered: true,
    account: conn.player ? accountView(conn) : undefined,
    guild: guildSnapshot(guildOf(acc.id), acc.id) });
}
// v18.3 — identidade automática do aparelho (sem fricção, sem códigos):
//  - credencial legada válida no hello => conta legada (compatibilidade);
//  - credencial inválida/velha => ignorada com auditoria, SEM fechar 4003,
//    cai p/ a identidade automática;
//  - pid com conta vinculada => exige stok válido (token do aparelho);
//    pid sozinho NUNCA toma a conta (impersonação = 4003);
//  - pid sem conta => cria conta interna auto:true (secret/recovery
//    aleatórios DESCONHECIDOS, só hashes, nunca enviados), vincula o pid
//    e persiste. econLocked (fail-closed) nunca cria conta automática.
// Trade-off honesto: o token do aparelho É a identidade — perder o
// aparelho/token = identidade nova (o save local fica intacto e re-sincroniza
// saneado via profile-auto-sync); quem só sabe o pid não entra na conta.
function helloAccountAuth(conn, msg) {
  conn.protocol = Number(msg.protocol) === PROTOCOL ? PROTOCOL : 0;
  conn.slotId = validSlotId(msg.slotId) ? msg.slotId : 'slot1';
  const hasAcc = msg.accountId !== undefined && msg.accountId !== null && msg.accountId !== '';
  const hasSecret = msg.secret !== undefined && msg.secret !== null && msg.secret !== '';
  if (!hasAcc && !hasSecret) return;
  if (!ipRateOk(conn.ip, 'auth-hello', envNum('OO_AUTH_HELLO_PER_HOUR', 120), 3600000)) {
    // tentativas demais: nem valida a credencial (anti-brute-force), mas
    // também não fecha — cai p/ a identidade automática do aparelho.
    audit('warn', 'auth-hello-rate-fallthrough', null, msg.pid, conn.ip);
    return;
  }
  const acc = hasAcc && typeof msg.accountId === 'string' ? accounts.get(msg.accountId) : null;
  if (!acc || !hasSecret || !secretMatches(acc.secretHash, msg.secret)) {
    audit('warn', 'auth-hello-failed', acc ? acc.id : null, msg.pid,
      'credencial invalida ignorada; fallthrough p/ identidade automatica ip=' + conn.ip);
    return;
  }
  conn.accountId = acc.id;
  if (conn.player) conn.player.accountId = acc.id;
}
// Decide a identidade do hello. Retorna false só na impersonação (4003).
// A criação da conta automática fica pendente até a admissão na sala.
function resolveDeviceIdentity(conn, msg, pid) {
  if (conn.accountId) return true;   // legada válida dispensa o stok
  const boundId = accountsByPid.get(pid);
  const bound = boundId ? accounts.get(boundId) : null;
  const knownToken = sessionTokens.get(pid);
  const stokOk = !!knownToken && tokenMatches(knownToken, msg.stok, now());
  if ((bound || knownToken) && !stokOk) {
    audit('warn', 'auto-identity-impersonation', bound ? bound.id : null, pid,
      'pid vinculado/conhecido sem stok valido ip=' + conn.ip);
    conn.send({ t: 'error', code: 'session-token-invalid',
      type: 'session-token-invalid',
      message: 'Token de sessão inválido ou ausente para este pid. Use o sessionToken do último welcome (campo stok do hello) ou entre com um pid novo.' });
    conn.close(4003, 'session-token-invalid');
    return false;
  }
  if (bound) { conn.accountId = bound.id; return true; }
  conn._pendingAutoCreate = true;    // pid novo (ou conhecido só por token)
  return true;
}
function finalizeAutoIdentity(conn, msg, pid) {
  if (!conn._pendingAutoCreate) return;
  conn._pendingAutoCreate = false;
  if (conn.accountId) return;
  if (econLocked) {
    audit('warn', 'auto-identity-locked', null, pid,
      'econLocked: nenhuma conta automatica criada (fail-closed)');
    return;
  }
  if (!ipRateOk(conn.ip, 'auto-identity',
      envNum('OO_AUTO_IDENTITY_PER_HOUR', 300), 3600000)) {
    audit('warn', 'auto-identity-rate', null, pid, conn.ip);
    return;   // entra no mundo sem conta; economia pede identidade depois
  }
  const wanted = cleanStr(msg && msg.name, 24, '');
  const acc = { id: newId('acc_', 12), auto: true,
    secretHash: sha256(genSecret()),
    recoveryHash: sha256(normRecovery(genRecoveryCode())),
    createdAt: now(), boundPid: pid, slots: {}, pendingClaims: [],
    guildId: null, lastSeq: 0,
    name: wanted && !isFilteredText(wanted) ? wanted : '' };
  accounts.set(acc.id, acc);
  accountsByPid.set(pid, acc.id);
  conn.accountId = acc.id;
  ledgerAppend(acc.id, conn.slotId, null, 'auto-identity', {}, { pid });
  audit('info', 'auto-identity-created', acc.id, pid, '');
  saveStateNow('auto-identity');   // vínculo pid->conta persiste já
}
// Grava o perfil migrado saneado (classe/quarentena do sanitizeProfile),
// credita claims pendentes e responde. Compartilhado entre o import
// legado estrito e o profile-auto-sync sem fricção (v18.3).
function storeImportedProfile(conn, acc, slotId, rawProfile, opId, opts) {
  const kind = opts.kind, fingerprint = opts.fingerprint;
  const { profile, report } = sanitizeProfile(rawProfile);
  profile.origin = 'migrated';
  profile.importedAt = now();
  profile.migration.fingerprint = fingerprint;
  profile.migration.importedAt = profile.importedAt;
  profile.migration.report = report;
  profile.migration.heldCoins = profile.heldCoins;
  profile.rev = 1;
  acc.slots[slotId] = profile;
  // fingerprint: primeiro dono fica registrado (reuso no auto-sync não
  // rouba o registro anti-clone da conta original)
  if (!fingerprints.has(fingerprint) ||
      fingerprints.get(fingerprint) === acc.id + ':' + slotId) {
    fingerprints.set(fingerprint, acc.id + ':' + slotId);
  }
  // claims pendentes não-creditados deste slot entram agora
  for (const claim of acc.pendingClaims) {
    if (!claim.credited && (!claim.slotId || claim.slotId === slotId)) {
      applyReward(profile, claim.reward);
      claim.credited = true; claim.slotId = slotId;
    }
  }
  ledgerAppend(acc.id, slotId, opId, kind,
    { coins: profile.coins }, { level: profile.level, fish: profile.fishBag.length,
      origin: 'migrated', class: profile.migration.class,
      competitiveEligible: profile.migration.competitiveEligible,
      fingerprint, fingerprintReused: !!opts.fingerprintReused,
      heldCoins: profile.heldCoins,
      heldFish: profile.heldItems.fish.length,
      heldUnlocks: profile.heldUnlocks.rods.length +
        profile.heldUnlocks.boats.length + profile.heldUnlocks.regions.length,
      reportActions: report.length });
  audit(profile.migration.class === 'migrated-unverified' ? 'warn' : 'info',
    kind + '-' + profile.migration.class, acc.id,
    conn.player.pid, `slot=${slotId} nivel=${profile.level} classe=${profile.migration.class} held=${profile.heldCoins} heldFish=${profile.heldItems.fish.length} ajustes=${report.length}`);
  const result = { t: opts.resultType, opId, ok: true, slotId,
    origin: 'migrated', class: profile.migration.class,
    competitiveEligible: profile.migration.competitiveEligible,
    migration: profile.migration, fingerprint,
    rev: profile.rev, profile: profileView(profile) };
  opStore(acc.id, opId, result);
  saveStateNow(kind);
  conn.send(result);
  console.log(`[conta] perfil importado ${acc.id}/${slotId} nível ${profile.level} (${kind})`);
  return result;
}
function handleProfileImport(conn, msg) {
  const opId = validOpId(msg.opId) ? msg.opId : null;
  const fail = (code, message) => conn.send({ t: 'profile-import-result', opId,
    ok: false, error: code, message });
  if (!opId) return fail('invalid-op', 'profile-import precisa de opId válido.');
  const acc = getAccount(conn);
  if (!acc) return fail('not-authenticated', 'Importação exige conta (identidade automática do hello ou conta legada).');
  const replay = opReplay(acc.id, opId);
  if (replay) {
    const profile = acc.slots[replay.slotId || conn.slotId];
    return conn.send({ ...replay, replayed: true, profile: profileView(profile),
      rev: profile ? profile.rev : 0 });
  }
  if (econLocked) return fail('economy-locked', 'Economia travada (fail-closed).');
  const slotId = validSlotId(msg.slotId) ? msg.slotId : conn.slotId;
  if (acc.slots[slotId]) {
    audit('warn', 'profile-import-twice', acc.id, conn.player.pid, slotId);
    return fail('already-imported',
      'Este slot já foi importado/criado; importação é uma única vez por conta+slot.');
  }
  if (!msg.profile || typeof msg.profile !== 'object' || Array.isArray(msg.profile)) {
    return fail('invalid-profile', 'profile deve ser um objeto (save do cliente).');
  }
  // v18.1: fingerprint é calculado AQUI sobre os campos centrais do save
  // bruto (o fingerprint declarado pelo cliente é ignorado p/ anti-clone).
  // Import legado continua ESTRITO: reuso/near-duplicate recusam.
  const fingerprint = profileFingerprint(msg.profile);
  const owner = fingerprints.get(fingerprint);
  if (owner && owner !== acc.id + ':' + slotId) {
    audit('high', 'migration-reused', acc.id, conn.player.pid,
      'mesmo save já migrado por outra conta/slot');
    return fail('migration-reused',
      'Este save já foi migrado para outra conta/slot (anti-clone). O save local não foi alterado.');
  }
  const nearDup = nearDuplicateMigration(msg.profile, acc.id + ':' + slotId);
  if (nearDup) {
    audit('high', 'migration-near-duplicate', acc.id, conn.player.pid,
      'save quase idêntico já migrado (' + nearDup.reason + ')');
    return fail('migration-reused',
      'Este save é quase idêntico a um já migrado para outra conta/slot ' +
      '(anti-clone, mesmo com fingerprint editado). O save local não foi alterado.');
  }
  storeImportedProfile(conn, acc, slotId, msg.profile, opId,
    { kind: 'profile-import', resultType: 'profile-import-result', fingerprint });
}
// v18.3 profile-auto-sync {opId, slotId, profile, fingerprint}: caminho
// sem fricção da identidade automática. Slot já com perfil devolve o
// perfil do servidor (already:true, NUNCA sobrescreve). Slot vazio
// importa saneado igual ao profile-import (classe de migração e
// quarentena valem), mas fingerprint/near-duplicate reusado NÃO bloqueia
// — só auditoria warn — porque perder o aparelho/token gera identidade
// nova e o mesmo save local precisa re-sincronizar. Idempotente por opId.
function handleProfileAutoSync(conn, msg) {
  const opId = validOpId(msg.opId) ? msg.opId : null;
  const fail = (code, message) => conn.send({ t: 'profile-auto-sync-result',
    opId, ok: false, error: code, message });
  if (!opId) return fail('invalid-op', 'profile-auto-sync precisa de opId válido.');
  const acc = getAccount(conn);
  if (!acc) return fail('not-authenticated',
    'profile-auto-sync exige identidade (hello com identidade automática ou conta legada).');
  const replay = opReplay(acc.id, opId);
  if (replay) {
    const profile = acc.slots[replay.slotId || conn.slotId];
    return conn.send({ ...replay, replayed: true, profile: profileView(profile),
      rev: profile ? profile.rev : 0 });
  }
  const slotId = validSlotId(msg.slotId) ? msg.slotId : conn.slotId;
  const existing = acc.slots[slotId];
  if (existing) {
    const mig = existing.migration || {};
    const result = { t: 'profile-auto-sync-result', opId, ok: true,
      already: true, slotId, origin: existing.origin,
      class: mig.class || null,
      competitiveEligible: mig.competitiveEligible,
      migration: existing.migration, fingerprint: mig.fingerprint || null,
      rev: existing.rev, profile: profileView(existing) };
    opStore(acc.id, opId, result);
    return conn.send(result);
  }
  if (econLocked) return fail('economy-locked', 'Economia travada (fail-closed).');
  if (!msg.profile || typeof msg.profile !== 'object' || Array.isArray(msg.profile)) {
    return fail('invalid-profile', 'profile deve ser um objeto (save do cliente).');
  }
  if (!ipRateOk(conn.ip, 'profile-auto-sync',
      envNum('OO_PROFILE_AUTO_SYNC_PER_HOUR', 60), 3600000)) {
    audit('warn', 'profile-auto-sync-rate', acc.id, conn.player.pid, slotId);
    return fail('rate-limited', 'Sincronizações demais; aguarde.');
  }
  const fingerprint = profileFingerprint(msg.profile);
  const owner = fingerprints.get(fingerprint);
  const reused = !!(owner && owner !== acc.id + ':' + slotId);
  if (reused) {
    audit('warn', 'profile-auto-sync-fingerprint-reuse', acc.id,
      conn.player.pid, 'mesmo save ja sincronizado em outra conta/slot; importando saneado mesmo assim');
  }
  const nearDup = nearDuplicateMigration(msg.profile, acc.id + ':' + slotId);
  if (nearDup) {
    audit('warn', 'profile-auto-sync-near-duplicate', acc.id,
      conn.player.pid, 'save quase identico ja sincronizado (' + nearDup.reason + '); importando saneado mesmo assim');
  }
  storeImportedProfile(conn, acc, slotId, msg.profile, opId,
    { kind: 'profile-auto-sync', resultType: 'profile-auto-sync-result',
      fingerprint, fingerprintReused: reused || !!nearDup });
}
function handleProfileCreateNative(conn, msg) {
  const opId = validOpId(msg.opId) ? msg.opId : null;
  const fail = (code, message) => conn.send({ t: 'profile-create-native-result',
    opId, ok: false, error: code, message });
  if (!opId) return fail('invalid-op', 'profile-create-native precisa de opId válido.');
  const acc = getAccount(conn);
  if (!acc) return fail('not-authenticated',
    'Criar perfil nativo exige conta autenticada (hello com accountId+secret ou auth-register).');
  const replay = opReplay(acc.id, opId);
  if (replay) {
    const profile = acc.slots[replay.slotId || conn.slotId];
    return conn.send({ ...replay, replayed: true, profile: profileView(profile),
      rev: profile ? profile.rev : 0 });
  }
  if (econLocked) return fail('economy-locked', 'Economia travada (fail-closed).');
  const slotId = validSlotId(msg.slotId) ? msg.slotId : conn.slotId;
  if (acc.slots[slotId]) {
    audit('warn', 'profile-create-native-exists', acc.id, conn.player.pid, slotId);
    return fail('already-exists',
      'Este slot já tem perfil (migrado ou nativo); criação é uma única vez por conta+slot.');
  }
  const profile = defaultProfile();
  profile.origin = 'native';
  profile.migration = { status: 'native', class: 'native-verified',
    competitiveEligible: true, fingerprint: null,
    importedAt: null, report: [], heldCoins: 0, evidence: null,
    original: null, revalidations: [] };
  profile.rev = 1;
  acc.slots[slotId] = profile;
  for (const claim of acc.pendingClaims) {
    if (!claim.credited && (!claim.slotId || claim.slotId === slotId)) {
      applyReward(profile, claim.reward);
      claim.credited = true; claim.slotId = slotId;
    }
  }
  ledgerAppend(acc.id, slotId, opId, 'profile-create-native', {},
    { origin: 'native', class: 'native-verified' });
  audit('info', 'profile-create-native', acc.id, conn.player.pid, slotId);
  const result = { t: 'profile-create-native-result', opId, ok: true, slotId,
    origin: 'native', class: 'native-verified', competitiveEligible: true,
    migration: profile.migration,
    rev: profile.rev, profile: profileView(profile) };
  opStore(acc.id, opId, result);
  saveStateNow('profile-create-native');
  conn.send(result);
}

// v18.1.1 revalidação: o jogador reenvia um save com evidência (ex.: o
// save completo depois de importar um antigo sem stats). Só libera o que
// já estava em quarentena/original, proporcional ao nível plausível da
// nova evidência — item novo do save reenviado NÃO entra. Idempotente por
// opId; repetir a mesma evidência sem nada a liberar não duplica nada.
function handleProfileRevalidate(conn, msg) {
  const opId = validOpId(msg.opId) ? msg.opId : null;
  const fail = (code, message) => conn.send({ t: 'profile-revalidate-result',
    opId, ok: false, error: code, message });
  if (!opId) return fail('invalid-op', 'profile-revalidate precisa de opId válido.');
  const acc = getAccount(conn);
  if (!acc) return fail('not-authenticated',
    'Revalidação exige conta autenticada.');
  const replay = opReplay(acc.id, opId);
  if (replay) {
    const profile = acc.slots[replay.slotId || conn.slotId];
    return conn.send({ ...replay, replayed: true,
      profile: profileView(profile), rev: profile ? profile.rev : 0 });
  }
  if (econLocked) return fail('economy-locked', 'Economia travada (fail-closed).');
  const slotId = validSlotId(msg.slotId) ? msg.slotId : conn.slotId;
  const profile = acc.slots[slotId];
  if (!profile) return fail('no-profile',
    'Sem perfil neste slot: importe (profile-import) antes de revalidar.');
  if (!msg.profile || typeof msg.profile !== 'object' ||
      Array.isArray(msg.profile)) {
    return fail('invalid-profile', 'profile deve ser um objeto (save com evidência).');
  }
  if (!ipRateOk(conn.ip, 'profile-revalidate', 30, 3600000)) {
    audit('warn', 'profile-revalidate-rate', acc.id, conn.player.pid, slotId);
    return fail('rate-limited', 'Revalidações demais; aguarde.');
  }
  const mig = profile.migration || (profile.migration = {});
  if (profile.origin === 'native' || mig.class === 'native-verified') {
    const result = { t: 'profile-revalidate-result', opId, ok: true, slotId,
      origin: 'native', class: 'native-verified', competitiveEligible: true,
      alreadyVerified: true, released: { coins: 0, fish: 0, items: 0,
        unlocks: 0, levelFrom: profile.level, levelTo: profile.level },
      migration: mig, rev: profile.rev, profile: profileView(profile) };
    opStore(acc.id, opId, result);
    return conn.send(result);
  }
  const ev = migrationEvidence(msg.profile);
  const original = mig.original || {};
  const claimed = Math.max(profile.level,
    Math.min(clampInt(msg.profile.level, 1, 100, 1),
      original.level || profile.level));
  const classification = classifyMigration(ev, claimed);
  const fingerprint = profileFingerprint(msg.profile);
  const levelFrom = profile.level;
  // nível alvo: nunca acima do original importado nem do plausível novo;
  // nunca abaixo do já ganho no servidor
  const targetLevel = Math.max(profile.level,
    Math.min(original.level || claimed, ev.plausibleLevel, claimed));
  const released = { coins: 0, fish: 0, items: 0, unlocks: 0,
    levelFrom, levelTo: targetLevel };
  if (targetLevel > profile.level) {
    profile.level = targetLevel;
    if (original.xp) {
      profile.xp = Math.min(original.xp,
        Math.max(0, xpNeeded(profile.level) - 1));
    }
    syncUnlocks(profile);
  }
  const nowUnverified = classification.class === 'migrated-unverified' &&
    mig.class === 'migrated-unverified';
  const coinCap = Math.floor(coinsCapForLevel(profile.level) *
    (nowUnverified ? 0.5 : 1));
  const coinRelease = Math.max(0, Math.min(profile.heldCoins || 0,
    coinCap - profile.coins));
  if (coinRelease > 0) {
    profile.coins += coinRelease;
    profile.heldCoins -= coinRelease;
    released.coins = coinRelease;
  }
  const held = profile.heldItems || (profile.heldItems =
    { fish: [], materials: {}, baits: {}, potions: {}, auroraTotems: 0,
      treasureMaps: [] });
  const bagCap = nowUnverified ? 100 : 300;
  const valueCap = Math.floor(coinsCapForLevel(profile.level) *
    (nowUnverified ? 0.5 : 1));
  let bagValue = profile.fishBag.reduce((a, f) => a + f.value, 0);
  held.fish = (held.fish || []).filter(fish => {
    if (profile.fishBag.length >= bagCap) return true;
    if (bagValue + fish.value > valueCap && profile.fishBag.length > 0) {
      return true;
    }
    profile.fishBag.push(fish);
    bagValue += fish.value;
    released.fish++;
    return false;
  });
  const stackCap = nowUnverified ? 99 : 999;
  for (const field of ['materials', 'baits', 'potions']) {
    for (const [id, qty] of Object.entries(held[field] || {})) {
      const room = Math.max(0, stackCap - (profile[field][id] || 0));
      const move = Math.min(qty, room);
      if (move > 0) {
        profile[field][id] = (profile[field][id] || 0) + move;
        held[field][id] -= move;
        released.items += move;
      }
      if (held[field][id] <= 0) delete held[field][id];
    }
  }
  const totemRoom = Math.max(0, (nowUnverified ? 5 : 50) - profile.auroraTotems);
  const totemMove = Math.min(held.auroraTotems || 0, totemRoom);
  if (totemMove > 0) {
    profile.auroraTotems += totemMove;
    held.auroraTotems -= totemMove;
    released.items += totemMove;
  }
  const mapRoom = Math.max(0, (nowUnverified ? 5 : 20) -
    profile.treasureMaps.length);
  const mapsMove = (held.treasureMaps || []).splice(0, mapRoom);
  profile.treasureMaps.push(...mapsMove);
  released.items += mapsMove.length;
  // desbloqueios em quarentena voltam se o nível (revalidado) sustenta
  const hu = profile.heldUnlocks || (profile.heldUnlocks = {});
  const releaseList = (list, reqOf, apply) => {
    hu[list] = (hu[list] || []).filter(id => {
      if (profile.level < reqOf(id)) return true;
      apply(id);
      released.unlocks++;
      return false;
    });
  };
  releaseList('rods', id => CAT.rods[id] ? CAT.rods[id].req : 999,
    id => { if (!profile.ownedRods.includes(id)) profile.ownedRods.push(id); });
  releaseList('boats', id => boatReqApprox(CAT.boats[id] || 0),
    id => { if (!profile.ownedBoats.includes(id)) profile.ownedBoats.push(id); });
  releaseList('companions', id => CAT.companions[id] ? CAT.companions[id].req : 999,
    id => { if (!profile.companions.owned.includes(id)) profile.companions.owned.push(id); });
  releaseList('lanterns', id => id === 'lamp_fantasma' ? 70 : 65,
    id => { if (!profile.vertigoLanterns.includes(id)) profile.vertigoLanterns.push(id); });
  releaseList('regions', id => CAT.regions[id] ? CAT.regions[id].req : 999,
    id => { if (!profile.unlockedRegions.includes(id)) profile.unlockedRegions.push(id); });
  const questReq = { q1: 1, q2: 5, q3: 10, q4: 15, q5: 10, q6: 25,
    vq1: 65, vq2: 65, vq3: 65, vq4: 65, vq5: 65, vq6: 65, vq7: 65, vq8: 65 };
  releaseList('quests', id => questReq[id] || 1, id => {
    const q = profile.quests[id] || { prog: 0, done: false };
    q.done = true;
    q.prog = CAT.quests[id] ? CAT.quests[id].target : q.prog;
    profile.quests[id] = q;
  });
  for (const [bid, n] of Object.entries(hu.bosses || {})) {
    if (CAT.bosses[bid] && profile.level >= CAT.bosses[bid].minLevel) {
      profile.defeatedBosses[bid] =
        Math.max(profile.defeatedBosses[bid] || 0, n);
      delete hu.bosses[bid];
      released.unlocks++;
    }
  }
  releaseList('discoveries', id => {
    const d = CAT.discoveries[id];
    return d && CAT.regions[d.region] ? CAT.regions[d.region].req : 999;
  }, id => {
    if (!profile.rebirth.discoveries.includes(id)) {
      profile.rebirth.discoveries.push(id);
    }
  });
  hu.mysteries = (hu.mysteries || []).filter(id => {
    const m = CAT.mysteries[id];
    if (!m || !m.clues.every(c => profile.rebirth.discoveries.includes(c))) {
      return true;
    }
    if (!profile.rebirth.mysteriesDone.includes(id)) {
      profile.rebirth.mysteriesDone.push(id);
    }
    released.unlocks++;
    return false;
  });
  if (hu.vertigoMapOwned && profile.level >= 40) {
    profile.vertigoMapOwned = true;
    hu.vertigoMapOwned = false;
    released.unlocks++;
  }
  if (hu.coldSuitOwned && profile.level >= 35) {
    profile.coldSuitOwned = true;
    hu.coldSuitOwned = false;
    released.unlocks++;
  }
  const upgradeReq = { thermalSuit: 20, omniSuit: 50, abyssLantern: 15,
    boatRadar: 25 };
  for (const k of Object.keys(hu.craftedUpgrades || {})) {
    if (hu.craftedUpgrades[k] && profile.level >= (upgradeReq[k] || 1)) {
      profile.craftedUpgrades[k] = true;
      delete hu.craftedUpgrades[k];
      released.unlocks++;
    }
  }
  hu.openedChests = (hu.openedChests || []).filter(id => {
    if (CAT.regions[id] && profile.level < CAT.regions[id].req) return true;
    if (!profile.openedChests.includes(id)) profile.openedChests.push(id);
    released.unlocks++;
    return false;
  });
  // conquistas em quarentena: só com classe evidência (coerência nova)
  if (classification.class === 'migrated-evidence') {
    const achLevelReq = { ach_nv10: 10, ach_nv25: 25, ach_nv50: 50,
      ach_nv75: 75, ach_nv100: 100 };
    hu.achievements = (hu.achievements || []).filter(id => {
      if (achLevelReq[id] && profile.level < achLevelReq[id]) return true;
      if (!profile.achievements.includes(id)) {
        profile.achievements.push(id);
        released.unlocks++;
      }
      return false;
    });
  }
  syncUnlocks(profile);
  // sobe de classe se a nova evidência sustenta o nível atual/original
  const classFrom = mig.class;
  if (classification.class === 'migrated-evidence' &&
      ev.plausibleLevel >= Math.min(original.level || profile.level,
        profile.level)) {
    mig.class = 'migrated-evidence';
    mig.competitiveEligible = true;
  } else if (!mig.class) {
    mig.class = classification.class;
    mig.competitiveEligible = classification.competitiveEligible;
  }
  mig.evidence = ev;
  mig.heldCoins = profile.heldCoins;
  mig.revalidations = [...(mig.revalidations || []), {
    at: now(), fingerprint, classFrom, classTo: mig.class,
    evidence: ev.evidence, plausibleLevel: ev.plausibleLevel,
    reasons: classification.reasons, released: { ...released },
  }].slice(-20);
  profile.rev++;
  ledgerAppend(acc.id, slotId, opId, 'profile-revalidate',
    { coins: released.coins },
    { classFrom, classTo: mig.class, evidence: ev.evidence,
      plausibleLevel: ev.plausibleLevel, released });
  audit(mig.class === 'migrated-unverified' ? 'warn' : 'info',
    'profile-revalidate-' + mig.class, acc.id, conn.player.pid,
    `slot=${slotId} ${classFrom}->${mig.class} nivel=${levelFrom}->${profile.level} ` +
    `liberado moedas=${released.coins} peixes=${released.fish} itens=${released.items} unlocks=${released.unlocks}`);
  const result = { t: 'profile-revalidate-result', opId, ok: true, slotId,
    origin: profile.origin, class: mig.class,
    competitiveEligible: mig.competitiveEligible === true,
    evidence: ev, reasons: classification.reasons, released,
    migration: mig, rev: profile.rev, profile: profileView(profile) };
  opStore(acc.id, opId, result);
  saveStateNow('profile-revalidate');
  conn.send(result);
}
function handleProfileSync(conn, msg) {
  const acc = getAccount(conn);
  if (!acc) return conn.sendError('not-authenticated', 'profile-sync exige conta autenticada.');
  const profile = getProfile(conn);
  conn.send({ t: 'profile-sync-result', opId: validOpId(msg.opId) ? msg.opId : null,
    ok: !!profile, rev: profile ? profile.rev : 0, profile: profileView(profile),
    pendingClaims: acc.pendingClaims.filter(c => !c.slotId || c.slotId === conn.slotId) });
}
function handleClaimAck(conn, msg) {
  const acc = getAccount(conn);
  if (!acc) return conn.sendError('not-authenticated', 'claim-ack exige conta autenticada.');
  const before = acc.pendingClaims.length;
  // só remove claim JÁ creditado: ack nunca apaga recompensa não paga
  acc.pendingClaims = acc.pendingClaims.filter(c =>
    !(c.claimId === msg.claimId && c.credited));
  conn.send({ t: 'claim-ack-result', opId: validOpId(msg.opId) ? msg.opId : null,
    claimId: typeof msg.claimId === 'string' ? msg.claimId : null,
    ok: true, removed: before - acc.pendingClaims.length });
  if (before !== acc.pendingClaims.length) saveStateNow('claim-ack');
}

// ------------------------------------------------------- economia
function tradeHoldsFor(accountId, slotId, excludeTid) {
  // itens travados por trocas ativas (holds): uids + stacks
  const uids = new Set(), stacks = {};
  for (const room of rooms.values()) {
    for (const tr of room.trades.values()) {
      if (tr.status !== 'active' || !tr.authoritative) continue;
      if (excludeTid && tr.tid === excludeTid) continue;
      for (const side of [tr.a, tr.b]) {
        const info = tr.sideInfo && tr.sideInfo[side];
        if (!info || info.accountId !== accountId || info.slotId !== slotId) continue;
        for (const item of tr.offers[side]) {
          if (item.uid) uids.add(item.uid);
          if (item.kind === 'material' || item.kind === 'potion' || item.kind === 'bait') {
            const k = item.kind + ':' + item.id;
            stacks[k] = (stacks[k] || 0) + item.qty;
          }
          if (item.kind === 'lantern') uids.add('lantern:' + item.id);
        }
      }
    }
  }
  return { uids, stacks };
}
function stackAvailable(profile, holds, kind, id) {
  const bag = kind === 'material' ? profile.materials
    : kind === 'potion' ? profile.potions : profile.baits;
  return (bag[id] || 0) - (holds.stacks[kind + ':' + id] || 0);
}
// NPCs/suportes de Vertigo: exige presença validada EM Vertigo. Sem
// state (hasState=false) NÃO passa — antes, não enviar presença furava
// o gate de lugar das varas de Vertigo (e lamparina/mapa/totem nem gate
// tinham). Cliente real em Vertigo transmite state ~10Hz.
function inVertigoPlace(conn) {
  const p = conn.player;
  return !!(p && p.hasState && p.vertigo === 1);
}
function nearRegion(conn, regionId, slack) {
  const p = conn.player;
  if (!p || !p.hasState) return true; // sem presença: não bloqueia (audita quem chama)
  const anchor = ANCHORS.find(a => a.id === regionId) || CAT.regions[regionId];
  if (!anchor) return true;
  if (p.vertigo === 1) return false;
  return Math.hypot(p.x - anchor.x, p.y - anchor.y) <= anchor.radius + (slack || 900);
}
function ensureDailyContracts(profile) {
  const today = new Date().toISOString().slice(0, 10);
  const dc = profile.dailyContracts;
  if (dc.date === today && dc.items.length === 3) return dc;
  // réplica da geração do cliente (seed pela data), nível do perfil servidor
  let seed = 2166136261;
  for (const ch of (today + '|ocean-odyssey-contratos')) {
    seed ^= ch.charCodeAt(0); seed = Math.imul(seed, 16777619);
  }
  const rng = () => { seed = Math.imul(seed ^ (seed >>> 15), 2246822507);
    seed ^= seed >>> 13; return ((seed >>> 0) % 100000) / 100000; };
  const level = profile.level || 1;
  const mult = 1 + (level - 1) * 0.04;
  const unlocked = Object.entries(CAT.regions)
    .filter(([, r]) => level >= r.req).map(([id]) => id);
  const speciesPool = SPECIES.filter(f => ['Comum', 'Incomum'].includes(f.rarity) &&
    unlocked.includes(f.region));
  const builders = [
    () => { const t = 8 + Math.floor(rng() * 8);
      return { type: 'catch_any', target: t, rewardCoins: Math.round((600 + t * 120) * mult) }; },
    () => { const rar = ['Raro', 'MuitoRaro', 'Epico'][Math.floor(rng() * 3)];
      const t = rar === 'Raro' ? 3 : rar === 'MuitoRaro' ? 2 : 1;
      return { type: 'catch_rarity', target: t, rarity: rar,
        rewardCoins: Math.round((rar === 'Raro' ? 2500 : rar === 'MuitoRaro' ? 4000 : 7000) * mult) }; },
    () => { const rg = unlocked[Math.floor(rng() * unlocked.length)] || 'porto';
      const t = 5 + Math.floor(rng() * 5);
      return { type: 'catch_region', target: t, regionId: rg,
        rewardCoins: Math.round((900 + t * 160) * mult) }; },
    () => { const t = [3000, 6000, 10000, 15000][Math.floor(rng() * 4)];
      return { type: 'sell_coins', target: t, rewardCoins: Math.round(t * 0.4 * mult) }; },
    () => { const f = speciesPool[Math.floor(rng() * speciesPool.length)] || SPECIES[1];
      return { type: 'catch_species', target: 2 + Math.floor(rng() * 2), fishId: f.id,
        rewardCoins: Math.round(1800 * mult) }; },
    () => ({ type: 'catch_mutation', target: 1, rewardCoins: Math.round(3500 * mult) }),
  ];
  const order = builders.map((b, i) => i);
  for (let i = order.length - 1; i > 0; i--) {
    const j = Math.floor(rng() * (i + 1)); [order[i], order[j]] = [order[j], order[i]];
  }
  profile.dailyContracts = { date: today, items: order.slice(0, 3).map((bi, i) => {
    const c = builders[bi]();
    return { id: 'dc' + i, type: c.type, target: c.target, prog: 0, claimed: false,
      rewardCoins: c.rewardCoins, rewardXp: Math.round(c.rewardCoins * 0.35),
      rarity: c.rarity || '', regionId: c.regionId || '', fishId: c.fishId || '' };
  }) };
  return profile.dailyContracts;
}
function sitePos(discoveryId) {
  const d = CAT.discoveries[discoveryId];
  if (!d) return null;
  const anchor = ANCHORS.find(a => a.id === d.region);
  if (!anchor) return null;
  const dist = anchor.radius + 300;
  return { x: anchor.x + Math.cos(d.angle) * dist,
    y: anchor.y + Math.sin(d.angle) * dist, region: d.region };
}
function dailySiteId(dateStr) {
  const ids = Object.keys(CAT.discoveries);
  const h = parseInt(sha256('daily|' + dateStr).slice(0, 8), 16);
  return ids[h % ids.length];
}
class EconError extends Error {
  constructor(code, message) { super(message); this.code = code; }
}
// Casco autoritativo (v18.4): ausente = 100; sempre finito em [0,100].
function boatHullOf(profile, boatId) {
  const v = profile && profile.boatHulls ? profile.boatHulls[boatId] : undefined;
  const n = Number(v);
  return v !== undefined && Number.isFinite(n)
    ? Math.round(clamp(n, 0, 100) * 100) / 100 : 100;
}
function boatRepairCost(boatId, points) {
  const price = CAT.boats[boatId];
  if (price === undefined || !Number.isFinite(points) || points <= 0) return null;
  return Math.ceil(points * (8 + price / 25000));
}
function econApply(conn, profile, kind, payload) {
  const acc = getAccount(conn);
  const holds = tradeHoldsFor(acc.id, conn.slotId);
  const needCoins = price => {
    if (profile.coins < price) {
      throw new EconError('insufficient-coins',
        `Moedas insuficientes: precisa de ${price}, tem ${profile.coins}.`);
    }
  };
  const debit = price => { needCoins(price); profile.coins -= price; return -price; };
  switch (kind) {
    case 'sell-fish': {
      const idx = profile.fishBag.findIndex(f => f.uid === payload.uid);
      if (idx < 0) throw new EconError('item-not-found', 'Peixe não está na bolsa.');
      const fish = profile.fishBag[idx];
      if (fish.fav) throw new EconError('favorite-protected',
        'Peixe favorito é protegido: desfavorite antes de vender.');
      if (holds.uids.has(fish.uid)) throw new EconError('item-held',
        'Peixe travado numa troca ativa.');
      profile.fishBag.splice(idx, 1);
      profile.aquarium = profile.aquarium.filter(u => u !== fish.uid);
      profile.coins = clamp(profile.coins + fish.value, 0, 1e12);
      profile.achStats.totalSoldCoins += fish.value;
      advanceContractsSell(profile, fish.value);
      return { delta: { coins: fish.value }, result: { sold: 1, coins: fish.value, uid: fish.uid } };
    }
    case 'sell-bulk': {
      const rarities = Array.isArray(payload.rarities)
        ? payload.rarities.filter(r => RARITIES.has(r)).slice(0, 11) : [];
      if (!rarities.length) throw new EconError('invalid-payload',
        'sell-bulk precisa de rarities (lista de raridades).');
      // v18.2.1: raridades VERMELHAS (guardar) nunca vendem, mesmo se
      // vierem também em rarities (bug da Relíquia vendida). keepRarities
      // tem prioridade absoluta sobre rarities.
      if (payload.keepRarities !== undefined &&
          (!Array.isArray(payload.keepRarities) ||
           payload.keepRarities.some(r => !RARITIES.has(r))))
        throw new EconError('invalid-payload', 'keepRarities inválido.');
      const keepRarities = new Set(payload.keepRarities || []);
      let coins = 0, count = 0;
      profile.fishBag = profile.fishBag.filter(f => {
        if (rarities.includes(f.rarity) && !keepRarities.has(f.rarity) && !f.fav && !holds.uids.has(f.uid) &&
            !profile.aquarium.includes(f.uid)) {
          coins += f.value; count++; return false;
        }
        return true;
      });
      profile.coins = clamp(profile.coins + coins, 0, 1e12);
      profile.achStats.totalSoldCoins += coins;
      if (coins) advanceContractsSell(profile, coins);
      return { delta: { coins }, result: { sold: count, coins } };
    }
    case 'buy': return econBuy(conn, profile, payload, debit, holds);
    case 'craft': {
      const recipe = CAT.recipes[payload.recipeId];
      if (!recipe) throw new EconError('unknown-recipe', 'Receita desconhecida.');
      if (profile.level < recipe.req) throw new EconError('level-required',
        `Receita exige nível ${recipe.req}.`);
      if (recipe.rod && profile.ownedRods.includes(recipe.rod)) {
        throw new EconError('already-owned', 'Você já tem essa vara.');
      }
      if (recipe.lantern && profile.vertigoLanterns.includes(recipe.lantern)) {
        throw new EconError('already-owned', 'Você já tem essa lamparina.');
      }
      if (recipe.effect && profile.craftedUpgrades[recipe.effect]) {
        throw new EconError('already-owned', 'Esse equipamento já foi fabricado.');
      }
      for (const [mid, qty] of Object.entries(recipe.mats)) {
        if (stackAvailable(profile, holds, 'material', mid) < qty) {
          throw new EconError('insufficient-materials',
            `Material insuficiente: ${mid} x${qty}.`);
        }
      }
      const d = debit(recipe.coins);
      for (const [mid, qty] of Object.entries(recipe.mats)) profile.materials[mid] -= qty;
      if (recipe.rod) profile.ownedRods.push(recipe.rod);
      if (recipe.lantern) profile.vertigoLanterns.push(recipe.lantern);
      if (recipe.effect) profile.craftedUpgrades[recipe.effect] = true;
      if (recipe.bait) profile.baits[recipe.bait[0]] =
        (profile.baits[recipe.bait[0]] || 0) + recipe.bait[1];
      if (recipe.potion) profile.potions[recipe.potion[0]] =
        (profile.potions[recipe.potion[0]] || 0) + recipe.potion[1];
      return { delta: { coins: d }, result: { recipeId: payload.recipeId, price: recipe.coins } };
    }
    case 'use-potion': {
      const pot = CAT.potions[payload.id];
      if (!pot) throw new EconError('unknown-item', 'Poção desconhecida.');
      if (stackAvailable(profile, holds, 'potion', payload.id) < 1) {
        throw new EconError('item-not-found', 'Sem essa poção na mochila.');
      }
      const active = profile.activePotions[pot.cat];
      const t = now();
      if (active && active.until > t && active.tier !== pot.tier) {
        throw new EconError('potion-active',
          'Outra poção dessa categoria (nível diferente) está ativa.');
      }
      profile.potions[payload.id]--;
      if (active && active.until > t) active.until += pot.dur * 1000;
      else profile.activePotions[pot.cat] = { id: payload.id, tier: pot.tier,
        bonus: pot.bonus, until: t + pot.dur * 1000 };
      return { delta: {}, result: { id: payload.id,
        until: profile.activePotions[pot.cat].until } };
    }
    case 'enchant': {
      const rodId = payload.rodId || profile.equippedRod;
      if (!profile.ownedRods.includes(rodId)) {
        throw new EconError('item-not-found', 'Vara não possuída.');
      }
      if (!isNightTod(conn.room.tod)) {
        throw new EconError('not-night',
          'O Altar dos Encantamentos só funciona à noite (19h30–5h do mundo).');
      }
      const idx = profile.fishBag.findIndex(f => f.fishId === 'relic_encantada' &&
        !f.fav && !holds.uids.has(f.uid));
      if (idx < 0) throw new EconError('insufficient-materials',
        'Encantar custa 1 Relíquia Encantada (não-favorita).');
      profile.fishBag.splice(idx, 1);
      const current = profile.rodEnchants[rodId];
      const pool = Object.keys(CAT.enchants).filter(id => id !== current);
      const chosen = pool[Math.floor(Math.random() * pool.length)];
      profile.rodEnchants[rodId] = chosen;
      profile.momentumStacks = 0; // trocar encantamento zera Momentum (cliente)
      return { delta: {}, result: { rodId, enchantId: chosen } };
    }
    case 'repair': {
      const rodId = payload.rodId || profile.equippedRod;
      const rod = CAT.rods[rodId];
      if (!rod || !profile.ownedRods.includes(rodId)) {
        throw new EconError('item-not-found', 'Vara não possuída.');
      }
      const ench = CAT.enchants[profile.rodEnchants[rodId]];
      const durMax = 100 + ((ench && ench.durabilityAdd) || 0);
      const dur = profile.rodDurability[rodId] === undefined
        ? durMax : profile.rodDurability[rodId];
      const cost = Math.ceil((durMax - dur) * (rod.tier || 1) * 2);
      const d = debit(cost);
      profile.rodDurability[rodId] = durMax;
      return { delta: { coins: d }, result: { rodId, price: cost, durability: durMax } };
    }
    case 'equip': {
      const { cat, id } = payload;
      if (cat === 'rod') {
        if (id && !profile.ownedRods.includes(id)) throw new EconError('item-not-found', 'Vara não possuída.');
        profile.equippedRod = id || ''; // guardar a vara (desequipar)
      } else if (cat === 'boat') {
        if (!profile.ownedBoats.includes(id)) throw new EconError('item-not-found', 'Barco não possuído.');
        profile.equippedBoat = id;
      } else if (cat === 'lantern') {
        if (id && holds.uids.has('lantern:' + id)) throw new EconError('item-held', 'Lamparina travada numa troca ativa.');
        if (id && !profile.vertigoLanterns.includes(id)) throw new EconError('item-not-found', 'Lamparina não possuída.');
        profile.equippedLantern = id || '';
      } else if (cat === 'suit') {
        const owned = { cold: profile.coldSuitOwned,
          thermal: profile.craftedUpgrades.thermalSuit, omni: profile.craftedUpgrades.omniSuit };
        if (id && !owned[id]) throw new EconError('item-not-found', 'Traje não possuído.');
        profile.equippedSuit = id || '';
      } else if (cat === 'bait') {
        if (id && !CAT.baits[id]) throw new EconError('unknown-item', 'Isca desconhecida.');
        profile.equippedBait = id || '';
      } else if (cat === 'companion') {
        if (id && !profile.companions.owned.includes(id)) throw new EconError('item-not-found', 'Companheiro não possuído.');
        profile.companions.active = id || '';
      } else throw new EconError('invalid-payload', 'equip: cat inválida.');
      return { delta: {}, result: { cat, id: id || '' } };
    }
    case 'fav': {
      const fish = profile.fishBag.find(f => f.uid === payload.uid);
      if (!fish) throw new EconError('item-not-found', 'Peixe não está na bolsa.');
      if (holds.uids.has(fish.uid)) throw new EconError('item-held', 'Peixe travado numa troca ativa.');
      fish.fav = !fish.fav;
      if (fish.fav) profile.achStats.favoritesMade++;
      return { delta: {}, result: { uid: fish.uid, fav: fish.fav } };
    }
    case 'aquarium': {
      const uid = payload.uid;
      if (payload.dir === 'in') {
        if (holds.uids.has(uid)) throw new EconError('item-held', 'Peixe travado numa troca ativa.');
        if (!profile.fishBag.some(f => f.uid === uid)) throw new EconError('item-not-found', 'Peixe não está na bolsa.');
        if (profile.aquarium.includes(uid)) throw new EconError('already-there', 'Já está no aquário.');
        if (profile.aquarium.length >= 16) throw new EconError('aquarium-full', 'Aquário cheio (16).');
        profile.aquarium.push(uid);
      } else if (payload.dir === 'out') {
        profile.aquarium = profile.aquarium.filter(u => u !== uid);
      } else throw new EconError('invalid-payload', 'aquarium: dir deve ser in/out.');
      return { delta: {}, result: { uid, dir: payload.dir, aquarium: profile.aquarium } };
    }
    case 'claim': return econClaim(conn, profile, payload, holds);
    case 'aurora-totem': {
      const room = conn.room;
      if (!isNightTod(room.tod)) throw new EconError('not-night',
        'O Totem de Aurora só funciona à noite (19h30–5h do mundo).');
      if (room.aurora) throw new EconError('aurora-active', 'A Aurora já está ativa nesta sala.');
      if (profile.auroraTotems < 1) throw new EconError('item-not-found', 'Sem Totem de Aurora.');
      profile.auroraTotems--;
      room.aurora = true;
      console.log(`[sala ${room.id}] Aurora ativada por totem autoritativo (${conn.player.pid})`);
      room.broadcastWorld();
      return { delta: {}, result: { aurora: 1, auroraTotems: profile.auroraTotems } };
    }
    case 'repair-boat': {
      // v18.4: casco é estado AUTORITATIVO do perfil. Validação completa:
      // posse, casco real do servidor, preço do servidor (8 + preço/25000
      // por ponto, igual ao cliente), saldo, sem over-repair (points é
      // teto pedido; aplica só o que falta) e idempotência por opId (econ).
      const boatId = typeof payload.boatId === 'string' ? payload.boatId : profile.equippedBoat;
      const price = CAT.boats[boatId];
      if (price === undefined || !profile.ownedBoats.includes(boatId)) {
        throw new EconError('item-not-found', 'Barco não possuído.');
      }
      const wanted = Number(payload.points);
      if (!Number.isFinite(wanted) || wanted <= 0) {
        throw new EconError('invalid-payload',
          'repair-boat precisa de points finito > 0.');
      }
      if (!profile.boatHulls || typeof profile.boatHulls !== 'object') {
        profile.boatHulls = {};
      }
      const hullBefore = boatHullOf(profile, boatId);
      const missing = Math.round((100 - hullBefore) * 100) / 100;
      if (missing <= 0) {
        throw new EconError('hull-full',
          'Casco já está inteiro (100%); nenhum débito.');
      }
      const points = Math.round(Math.min(wanted, missing) * 100) / 100;
      const cost = Math.ceil(points * (8 + price / 25000));
      const d = debit(cost); // saldo conferido antes de mexer no casco
      const hullAfter = Math.round(clamp(hullBefore + points, 0, 100) * 100) / 100;
      profile.boatHulls[boatId] = hullAfter;
      metricInc('boatRepaired');
      return { delta: { coins: d }, result: { boatId, points,
        requestedPoints: wanted, price: cost, hullBefore, hullAfter,
        broken: hullAfter <= 0 } };
    }
    case 'death-penalty': {
      const t = now();
      if (profile.cooldowns.deathPenaltyUntil && t < profile.cooldowns.deathPenaltyUntil) {
        throw new EconError('cooldown', 'Penalidade de morte já aplicada há pouco.');
      }
      const loss = Math.min(profile.coins, Math.round(profile.coins * 0.01));
      profile.coins -= loss;
      profile.playerHp = 100;
      profile.cooldowns.deathPenaltyUntil = t + 20000;
      return { delta: { coins: -loss }, result: { loss } };
    }
    case 'expedition-start': {
      const ex = EXPEDITIONS[payload.id];
      if (!ex) throw new EconError('unknown-expedition', 'Expedição desconhecida.');
      if (profile.level < ex.reqLvl) throw new EconError('level-required',
        `Expedição exige nível ${ex.reqLvl}.`);
      const t = now();
      const rec = profile.expeditionRuns[payload.id] || {};
      const durMs = envNum('OO_EXPEDITION_SEC', 300) * 1000;
      if (rec.startedAt && !rec.resolved && t < rec.startedAt + durMs) {
        throw new EconError('already-running', 'Esta expedição já está em andamento.');
      }
      if ((rec.cooldownUntil || 0) > t) throw new EconError('cooldown',
        'Expedição em cooldown.');
      const d = debit(ex.cost);
      profile.expeditionRuns[payload.id] = { startedAt: t, resolved: false,
        cooldownUntil: 0, endsAt: t + durMs };
      return { delta: { coins: d },
        result: { id: payload.id, price: ex.cost, endsAt: t + durMs } };
    }
    case 'expedition-claim': {
      const ex = EXPEDITIONS[payload.id];
      if (!ex) throw new EconError('unknown-expedition', 'Expedição desconhecida.');
      const rec = profile.expeditionRuns[payload.id];
      const t = now();
      if (!rec || !rec.startedAt || rec.resolved) {
        throw new EconError('nothing-to-claim', 'Nenhuma expedição aguardando resultado.');
      }
      if (t < rec.endsAt) throw new EconError('not-finished',
        'A expedição ainda não terminou.');
      rec.resolved = true; rec.resolvedAt = t;
      rec.cooldownUntil = rec.endsAt + envNum('OO_EXPEDITION_COOLDOWN_SEC', 1800) * 1000;
      rec.success = Math.random() < 0.5; // sorteio do servidor, como no cliente (50%)
      let reward = {};
      if (rec.success) {
        reward = { coins: Math.round(ex.cost * 1.25), materials: { [ex.mat]: 2 } };
        applyReward(profile, reward);
      }
      rec.rewardCoins = reward.coins || 0;
      return { delta: { coins: reward.coins || 0 },
        result: { id: payload.id, success: rec.success, reward } };
    }
    default:
      throw new EconError('unknown-kind', `econ kind desconhecido: ${kind}`);
  }
}
function econBuy(conn, profile, payload, debit, holds) {
  const cat = payload.cat, id = payload.id;
  const qty = clampInt(payload.qty, 1, 999, 1);
  if (payload.qty !== undefined && (!Number.isInteger(Number(payload.qty)) || qty < 1)) {
    throw new EconError('invalid-payload', 'buy: qty deve ser inteiro >= 1.');
  }
  switch (cat) {
    case 'rod': {
      const rod = CAT.rods[id];
      if (!rod) throw new EconError('unknown-item', 'Vara desconhecida.');
      if (rod.place === 'crafting') throw new EconError('craft-only',
        'Essa vara é só por fabricação na Oficina do Ferreiro Hasty.');
      if (profile.ownedRods.includes(id)) throw new EconError('already-owned', 'Você já tem essa vara.');
      if (profile.level < rod.req) throw new EconError('level-required',
        `Vara exige nível ${rod.req}.`);
      if (rod.place === 'vertigo') {
        if (!inVertigoPlace(conn)) {
          throw new EconError('wrong-place', 'Essa vara fica num suporte em Vertigo.');
        }
        if (id === 'vertigem') {
          const vertigoSpecies = SPECIES.filter(s => s.region === 'vertigo' &&
            s.id !== 'serpente_ancia');
          const have = vertigoSpecies.filter(s => profile.bestiary[s.id] &&
            profile.bestiary[s.id].count > 0).length;
          if (have < vertigoSpecies.length) throw new EconError('requirement',
            `Vertigem exige 100% do Bestiário de Vertigo (${have}/${vertigoSpecies.length}).`);
        }
      } else if (!nearRegion(conn, rod.place)) {
        throw new EconError('wrong-place', 'Essa vara fica num suporte em outra região.');
      }
      const d = debit(rod.price);
      profile.ownedRods.push(id);
      return { delta: { coins: d }, result: { cat, id, price: rod.price } };
    }
    case 'boat': {
      const price = CAT.boats[id];
      if (price === undefined) throw new EconError('unknown-item', 'Barco desconhecido.');
      if (profile.ownedBoats.includes(id)) throw new EconError('already-owned', 'Você já tem esse barco.');
      const d = debit(price);
      profile.ownedBoats.push(id);
      return { delta: { coins: d }, result: { cat, id, price } };
    }
    case 'lantern': {
      const lamp = CAT.lanterns[id];
      if (!lamp) throw new EconError('unknown-item', 'Lamparina desconhecida.');
      if (lamp.craft) throw new EconError('craft-only', 'Essa lamparina é só por fabricação.');
      if (!inVertigoPlace(conn)) throw new EconError('wrong-place',
        'Lamparinas de Vertigo são vendidas em Vertigo.');
      if (profile.vertigoLanterns.includes(id)) throw new EconError('already-owned', 'Você já tem essa lamparina.');
      const d = debit(lamp.price);
      profile.vertigoLanterns.push(id);
      return { delta: { coins: d }, result: { cat, id, price: lamp.price } };
    }
    case 'bait': case 'potion': {
      const item = cat === 'bait' ? CAT.baits[id] : CAT.potions[id];
      if (!item) throw new EconError('unknown-item', 'Item desconhecido.');
      // v18.2.1: poções são exclusivas do Merlin (Caverna Cristalina).
      if (cat === 'potion' && !nearRegion(conn, 'cristalina')) throw new EconError('wrong-place',
        'Poções só com o Merlin, na Caverna Cristalina.');
      const price = (cat === 'bait' ? item.price : item.cost) * qty;
      const d = debit(price);
      const bag = cat === 'bait' ? profile.baits : profile.potions;
      bag[id] = clamp((bag[id] || 0) + qty, 0, 9999);
      return { delta: { coins: d }, result: { cat, id, qty, price } };
    }
    case 'totem': {
      // Totem de Aurora: vendido exclusivamente pelo NPC em Vertigo,
      // só à noite (regra do jogo; antes comprava de qualquer lugar/hora).
      if (!inVertigoPlace(conn)) throw new EconError('wrong-place',
        'O Totem de Aurora é vendido pelo NPC em Vertigo.');
      if (!isNightTod(conn.room.tod)) throw new EconError('not-night',
        'O NPC do Totem de Aurora só vende à noite.');
      const price = 500000 * qty;
      const d = debit(price);
      profile.auroraTotems = clamp(profile.auroraTotems + qty, 0, 999);
      return { delta: { coins: d }, result: { cat, qty, price } };
    }
    case 'suit': {
      if (id !== 'cold') throw new EconError('craft-only',
        'Traje Térmico/Omni é por fabricação; só o Traje de Frio é comprado.');
      if (profile.coldSuitOwned) throw new EconError('already-owned', 'Você já tem o Traje de Frio.');
      const d = debit(150000);
      profile.coldSuitOwned = true;
      return { delta: { coins: d }, result: { cat, id, price: 150000 } };
    }
    case 'companion': {
      const comp = CAT.companions[id];
      if (!comp) throw new EconError('unknown-item', 'Companheiro desconhecido.');
      if (profile.companions.owned.includes(id)) throw new EconError('already-owned', 'Companheiro já contratado.');
      if (profile.level < comp.req) throw new EconError('level-required',
        `Companheiro exige nível ${comp.req}.`);
      const d = debit(comp.cost);
      profile.companions.owned.push(id);
      return { delta: { coins: d }, result: { cat, id, price: comp.cost } };
    }
    case 'vertigo-map': {
      if (!inVertigoPlace(conn)) throw new EconError('wrong-place',
        'O mapa de Vertigo é vendido pelo Escritor Abissal, em Vertigo.');
      if (profile.vertigoMapOwned) throw new EconError('already-owned', 'Você já tem o mapa de Vertigo.');
      const d = debit(250000);
      profile.vertigoMapOwned = true;
      return { delta: { coins: d }, result: { cat, price: 250000 } };
    }
    case 'dive': {
      if (!['mask', 'tank', 'fins'].includes(id)) throw new EconError('unknown-item',
        'dive: id deve ser mask/tank/fins.');
      const cur = profile.diveGear[id];
      if (cur >= 9) throw new EconError('max-level', 'Equipamento de mergulho no nível máximo (9).');
      // preço definido pelo servidor (o cliente não tem tabela única de
      // upgrade de mergulho): nível atual^2 * 2000
      const price = cur * cur * 2000;
      const d = debit(price);
      profile.diveGear[id] = cur + 1;
      return { delta: { coins: d }, result: { cat, id, price, level: cur + 1 } };
    }
    case 'merchant': {
      // id = "<regiao>:<kind>:<itemId>", qty = pacotes do estoque local
      const parts = String(id || '').split(':');
      if (parts.length !== 3) throw new EconError('invalid-payload',
        'buy merchant: id deve ser "<regiao>:<kind>:<itemId>".');
      const [region, itemKind, itemId] = parts;
      // v18.2.1: Irmãos Comerciantes não vendem poções (só o Merlin).
      if (itemKind === 'potion') throw new EconError('wrong-place',
        'Poções só com o Merlin, na Caverna Cristalina.');
      const stock = CAT.merchant[region] || [];
      const entry = stock.find(e => e[0] === itemKind && e[1] === itemId);
      if (!entry) throw new EconError('unknown-item', 'Item fora do estoque desse comerciante.');
      if (!nearRegion(conn, region)) throw new EconError('wrong-place',
        'Esse comerciante fica em outra ilha.');
      const price = entry[3] * qty;
      const d = debit(price);
      const totalQty = entry[2] * qty;
      if (itemKind === 'bait') profile.baits[itemId] = clamp((profile.baits[itemId] || 0) + totalQty, 0, 9999);
      else if (itemKind === 'potion') profile.potions[itemId] = clamp((profile.potions[itemId] || 0) + totalQty, 0, 9999);
      else if (itemKind === 'mat') profile.materials[itemId] = clamp((profile.materials[itemId] || 0) + totalQty, 0, 9999);
      else throw new EconError('unknown-item', 'Tipo de item do comerciante desconhecido.');
      return { delta: { coins: d },
        result: { cat, id, qty, totalQty, price } };
    }
    default:
      throw new EconError('invalid-payload', `buy: cat desconhecida: ${cat}`);
  }
}
function advanceContractsSell(profile, coins) {
  const dc = ensureDailyContracts(profile);
  for (const c of dc.items) {
    if (c.claimed || c.prog >= c.target || c.type !== 'sell_coins') continue;
    c.prog = Math.min(c.target, c.prog + coins);
  }
}
/* v18.2: segredos das 16 ilhas — MESMA tabela do cliente. Só despertam
   nas condições do oceano GLOBAL da sala (estação real de 9h, clima da
   sala, dia/noite do relógio da sala, Aurora da sala); o clima local da
   ilha não existe no servidor e nunca conta. */
const SECRET_CONDITIONS = {
  porto:      { name:'Sino do Primeiro Farol', season:'Primavera', weather:'Ensolarado', period:'dia',   coins:7500,   knowledge:30, mat:['madeira_flutuante',6], relic:0 },
  palmeiras:  { name:'Coco que Canta ao Vento', season:'Verão',    weather:'Ventania',   period:'dia',   coins:13500,  knowledge:32, mat:['fibra_palmeira',6],    relic:0 },
  recife:     { name:'Coral da Chuva Serena',  season:'Primavera', weather:'Chuvoso',    period:'dia',   coins:21000,  knowledge:35, mat:['coral_arcano',4],      relic:0 },
  naufragios: { name:'Carta do Capitão Cinzento', season:'Outono', weather:'Nublado',    period:'dia',   coins:28500,  knowledge:37, mat:['perola',3],            relic:0 },
  vulcanica:  { name:'Coração de Basalto',     season:'Verão',     weather:'Ensolarado', period:'dia',   coins:36000,  knowledge:40, mat:['cinza_vulcanica',8],   relic:0 },
  glacial:    { name:'Flor de Gelo Eterno',    season:'Inverno',   weather:'Nevasca',    period:'dia',   coins:43500,  knowledge:42, mat:['minerio_gelido',8],    relic:0 },
  submersa:   { name:'Raiz que Sonha',         season:'Primavera', weather:'Chuvoso',    period:'noite', coins:51000,  knowledge:45, mat:['coral_arcano',6],      relic:0 },
  cristalina: { name:'Prisma da Aurora',       season:'Inverno',   weather:'Ensolarado', period:'noite', aurora:true, coins:58500, knowledge:47, mat:['escama_cristalina',6], relic:1 },
  tempestades:{ name:'Olho da Tormenta',       season:'Outono',    weather:'Tempestade', period:'noite', coins:66000,  knowledge:50, mat:['nucleo_tempestade',3], relic:0 },
  abismo:     { name:'Sussurro da Fossa',      season:'Inverno',   weather:'Neblina',    period:'noite', coins:73500,  knowledge:52, mat:['ambar_abissal',3],     relic:1 },
  fantasma:   { name:'Vela que Não Apaga',     season:'Outono',    weather:'Neblina',    period:'noite', coins:81000,  knowledge:55, mat:['fio_espectral',4],     relic:1 },
  santuario:  { name:'Escama do Primeiro Leviatã', season:'Verão', weather:'Ensolarado', period:'noite', aurora:true, coins:96000, knowledge:60, mat:['osso_leviata',2], relic:2 },
  atlantida:  { name:'Chave dos Três Arcos',   season:'Primavera', weather:'Neblina',    period:'dia',   coins:108000, knowledge:64, mat:['oricalco',2],          relic:2 },
  celestial:  { name:'Pena da Maré Alta',      season:'Primavera', weather:'Ventania',   period:'dia',   coins:118500, knowledge:67, mat:['fragmento_est',5],     relic:2 },
  fenda_vulc: { name:'Brasa que Não Esfria',   season:'Verão',     weather:'Nublado',    period:'noite', coins:114000, knowledge:66, mat:['minerio_magma',5],     relic:2 },
  cemiterio:  { name:'Âncora do Navio Sem Nome', season:'Outono',  weather:'Tempestade', period:'dia',   coins:99000,  knowledge:61, mat:['essencia_fant',5],     relic:1 }
};
function secretHash(str) {
  let h = 2166136261;
  const t = String(str || '');
  for (let i = 0; i < t.length; i++) h = Math.imul(h ^ t.charCodeAt(i), 16777619) >>> 0;
  return h;
}
function secretCandidates(region, id) {
  // Mesma posição determinística do cliente (o cliente pode pular um
  // candidato em lago; por isso validamos contra todos os candidatos).
  const h = secretHash(`secret:${id}`);
  const out = [];
  for (let k = 0; k < 40; k++) {
    const a = ((h >> (k % 16)) % 628) / 100 + k * 0.7;
    const frac = 0.55 + ((h >> 8) % 40) / 100;
    out.push({ x: region.x + Math.cos(a) * region.radius * frac,
               y: region.y + Math.sin(a) * region.radius * frac });
  }
  return out;
}
function econClaim(conn, profile, payload, holds) {
  const source = payload.source, id = payload.id;
  const give = reward => {
    applyReward(profile, reward);
    return { delta: { coins: reward.coins || 0, xp: reward.xp || 0 },
      result: { source, id, reward } };
  };
  switch (source) {
    case 'quest': {
      const q = CAT.quests[id];
      if (!q) throw new EconError('unknown-quest', 'Missão desconhecida.');
      const st = profile.quests[id] || { prog: 0, done: false };
      if (st.done) throw new EconError('already-claimed', 'Missão já resgatada.');
      // progresso derivável é recalculado do perfil autoritativo
      if (q.type === 'regions') st.prog = Math.min(q.target, profile.unlockedRegions.length);
      if (q.type === 'species') st.prog = Math.min(q.target, Object.keys(profile.bestiary).length);
      if (q.type === 'vertigo_species') {
        const n = SPECIES.filter(s => s.region === 'vertigo' &&
          profile.bestiary[s.id] && profile.bestiary[s.id].count > 0).length;
        st.prog = Math.min(q.target, n);
      }
      profile.quests[id] = st;
      if (st.prog < q.target) throw new EconError('not-complete',
        `Missão incompleta: ${st.prog}/${q.target}.`);
      st.done = true;
      const reward = { coins: q.coins, xp: q.xp };
      if (q.bait) reward.baits = { [q.bait[0]]: q.bait[1] };
      return give(reward);
    }
    case 'contract': {
      const dc = ensureDailyContracts(profile);
      const c = dc.items.find(x => x.id === id);
      if (!c) throw new EconError('unknown-contract', 'Contrato de hoje não encontrado.');
      if (c.claimed) throw new EconError('already-claimed', 'Contrato já entregue.');
      if (c.prog < c.target) throw new EconError('not-complete',
        `Contrato incompleto: ${c.prog}/${c.target}.`);
      c.claimed = true;
      profile.achStats.contractsDone++;
      const reward = { coins: c.rewardCoins, xp: c.rewardXp };
      if (Math.random() < 0.35) { // bônus do cliente, sorteio do servidor
        const pool = ['areia_dourada', 'concha_ressonante', 'madeira_flutuante',
          'fibra_palmeira', 'escama_cristalina'];
        reward.materials = { [pool[Math.floor(Math.random() * pool.length)]]: 1 };
      }
      return give(reward);
    }
    case 'material-quest': {
      const mq = CAT.matQuests[id];
      if (!mq) throw new EconError('unknown-quest', 'Missão de material desconhecida.');
      const rec = profile.materialQuests[id] || { done: 0, lastAt: 0 };
      if (now() - rec.lastAt < mq.cooldownMs && rec.done > 0) {
        throw new EconError('cooldown', 'Missão de material em cooldown.');
      }
      if (!nearRegion(conn, mq.region)) throw new EconError('wrong-place',
        'Entregue para o Irmão Comerciante da ilha certa.');
      if (mq.kind === 'material') {
        if (stackAvailable(profile, holds, 'material', mq.mat) < mq.qty) {
          throw new EconError('insufficient-materials', `Precisa de ${mq.mat} x${mq.qty}.`);
        }
        profile.materials[mq.mat] -= mq.qty;
      } else { // fishRarity: consome os mais baratos não-favoritos
        const minRank = RARITY_RANK[mq.rarity];
        const candidates = profile.fishBag
          .filter(f => !f.fav && !holds.uids.has(f.uid) &&
            RARITY_RANK[f.rarity] >= minRank && f.fishId !== 'relic_encantada')
          .sort((a, b) => a.value - b.value);
        if (candidates.length < mq.qty) throw new EconError('insufficient-materials',
          `Precisa de ${mq.qty} peixes ${mq.rarity}+ não-favoritos.`);
        const take = new Set(candidates.slice(0, mq.qty).map(f => f.uid));
        profile.fishBag = profile.fishBag.filter(f => !take.has(f.uid));
      }
      profile.materialQuests[id] = { done: rec.done + 1, lastAt: now() };
      return give({ materials: { [mq.rewardMat]: mq.rewardQty } });
    }
    case 'boss': {
      // vitória solo/coop é creditada na hora; aqui só resgata vitória
      // registrada e ainda não paga (progressFlags.bossUnclaimed)
      const unclaimed = (profile.progressFlags.bossUnclaimed || {})[id] || 0;
      const boss = CAT.bosses[id];
      if (!boss) throw new EconError('unknown-boss', 'Chefe desconhecido.');
      if (unclaimed < 1) throw new EconError('nothing-to-claim',
        'Nenhuma vitória desse chefe aguardando resgate (coop credita na hora).');
      profile.progressFlags.bossUnclaimed[id] = unclaimed - 1;
      return give({ coins: boss.coins, xp: boss.xp, relics: boss.relics,
        materials: { escama_chefe: 1 } });
    }
    case 'chest': {
      const regionId = String(id || '').replace(/^chest_/, '');
      const region = CAT.regions[regionId];
      if (!region) throw new EconError('unknown-chest', 'Baú desconhecido (id = região).');
      if (profile.level < region.req) throw new EconError('level-required',
        `Baú exige nível ${region.req}.`);
      const chestId = 'chest_' + regionId;
      if (profile.openedChests.includes(chestId) || profile.openedChests.includes(regionId)) {
        throw new EconError('already-claimed', 'Baú já aberto (uma vez por ilha).');
      }
      if (!nearRegion(conn, regionId, 700)) throw new EconError('wrong-place',
        'Você não está perto desse baú.');
      profile.openedChests.push(chestId);
      const coins = Math.round((250 + profile.level * 65) *
        (profile.companions.active === 'comp_explorador' ? 1.2 : 1));
      const [matId, matQty] = CHEST_MATS[Math.floor(Math.random() * CHEST_MATS.length)];
      return give({ coins, materials: { [matId]: matQty } });
    }
    case 'site': {
      const d = CAT.discoveries[id];
      if (!d) throw new EconError('unknown-site', 'Local desconhecido.');
      // v18.2.1: local de desvendar só existe nas condições do oceano
      // global da ilha (mesmas do segredo); fora, servidor recusa.
      {
        const cond = SECRET_CONDITIONS[d.region];
        const room = conn.room;
        const period = isNightTod(room.tod) ? 'noite' : 'dia';
        if (cond && (seasonNow() !== cond.season || room.weather !== cond.weather ||
            period !== cond.period || (cond.aurora && !room.aurora))) {
          const wLabel = cond.weather === 'Ensolarado' ? 'Limpo' : cond.weather;
          throw new EconError('wrong-conditions',
            `Esse local só aparece em: ${cond.season} + ${wLabel} + ${cond.period}${cond.aurora ? ' + Aurora Borealis' : ''} (oceano global).`);
        }
      }
      if (profile.rebirth.discoveries.includes(id)) {
        throw new EconError('already-claimed', 'Descoberta já registrada.');
      }
      const pos = sitePos(id);
      const p = conn.player;
      if (!p.hasState || p.vertigo === 1 || Math.hypot(p.x - pos.x, p.y - pos.y) > 500) {
        throw new EconError('wrong-place', 'Aproxime-se do local para investigar.');
      }
      if (d.coop) {
        const unlocked = (profile.progressFlags.coopUnlockedSites || []).includes(id);
        if (!unlocked) throw new EconError('coop-required',
          'Local cooperativo: ative os dois mecanismos com outro jogador primeiro.');
      }
      profile.rebirth.discoveries.push(id);
      return give({ coins: d.coins, materials: { [d.mat[0]]: d.mat[1] }, knowledge: 3 });
    }
    case 'mystery': {
      const m = CAT.mysteries[id];
      if (!m) throw new EconError('unknown-mystery', 'Mistério desconhecido.');
      if (profile.rebirth.mysteriesDone.includes(id)) {
        throw new EconError('already-claimed', 'Mistério já resolvido.');
      }
      if (!m.clues.every(c => profile.rebirth.discoveries.includes(c))) {
        throw new EconError('not-complete', 'Faltam pistas desse mistério.');
      }
      profile.rebirth.mysteriesDone.push(id);
      return give({ coins: m.coins, materials: { [m.mat[0]]: m.mat[1] }, knowledge: 10 });
    }
    case 'daily': {
      const today = new Date().toISOString().slice(0, 10);
      const siteId = dailySiteId(today);
      if (id && id !== 'daily' && id !== siteId) {
        throw new EconError('wrong-site', 'A investigação de hoje é em outro local.');
      }
      const di = profile.rebirth.dailyInv;
      if (di.date === today && di.done) throw new EconError('already-claimed',
        'Investigação de hoje já feita.');
      const pos = sitePos(siteId);
      const p = conn.player;
      if (!p.hasState || p.vertigo === 1 || Math.hypot(p.x - pos.x, p.y - pos.y) > 500) {
        throw new EconError('wrong-place', 'Aproxime-se do local da investigação de hoje.');
      }
      profile.rebirth.dailyInv = { date: today, siteId, done: true };
      return give({ coins: 2500, knowledge: 5 });
    }
    case 'creature': {
      const creature = conn.room.creature;
      if (!creature || creature.id !== id) {
        throw new EconError('creature-absent', 'Essa criatura não está presente agora.');
      }
      const p = conn.player;
      if (!p.hasState || p.vertigo === 1 ||
          Math.hypot(p.x - creature.x, p.y - creature.y) > 700) {
        throw new EconError('wrong-place', 'Aproxime-se da criatura para observá-la.');
      }
      const claimedCycles = profile.progressFlags.creatureClaimCycles || {};
      if (claimedCycles[id] === creature.cycle) {
        throw new EconError('already-claimed', 'Já observou essa criatura neste ciclo.');
      }
      claimedCycles[id] = creature.cycle;
      profile.progressFlags.creatureClaimCycles = claimedCycles;
      if (!profile.rebirth.creaturesSeen.includes(id)) profile.rebirth.creaturesSeen.push(id);
      if (!profile.rebirth.creaturesObserved.includes(id)) profile.rebirth.creaturesObserved.push(id);
      return give({ coins: 3000, knowledge: 2 });
    }
    case 'expedition': {
      // alias de expedition-claim
      return econApply(conn, profile, 'expedition-claim', { id });
    }
    case 'treasure-open': {
      const map = profile.treasureMaps.find(m => m.uid === id);
      if (!map) throw new EconError('item-not-found', 'Mapa do tesouro não está no perfil.');
      if (holds.uids.has(map.uid)) throw new EconError('item-held', 'Mapa travado numa troca ativa.');
      if (map.state === 'active') return give({});
      const regionId = CAT.regions[payload.regionId] ? payload.regionId : map.regionId;
      const anchor = CAT.regions[regionId];
      const x = clamp(Number(payload.x) || 0, -8500, 8500);
      const y = clamp(Number(payload.y) || 0, -8500, 8500);
      if (anchor && Math.hypot(x - anchor.x, y - anchor.y) > anchor.radius + 400) {
        throw new EconError('wrong-place', 'O X precisa ficar na ilha do mapa.');
      }
      map.state = 'active'; map.x = Math.round(x); map.y = Math.round(y);
      map.regionId = regionId;
      return give({});
    }
    case 'treasure': {
      const idx = profile.treasureMaps.findIndex(m => m.uid === id);
      if (idx < 0) throw new EconError('item-not-found', 'Mapa do tesouro não está no perfil.');
      if (holds.uids.has(id)) throw new EconError('item-held', 'Mapa travado numa troca ativa.');
      const map = profile.treasureMaps[idx];
      if (map.state !== 'active') throw new EconError('not-open', 'Abra o mapa antes de cavar.');
      const p = conn.player;
      if (!p.hasState || p.vertigo === 1 || Math.hypot(p.x - map.x, p.y - map.y) > 220) {
        throw new EconError('wrong-place', 'Você não está no X do mapa.');
      }
      profile.treasureMaps.splice(idx, 1);
      const tier = clampInt(map.tier, 1, 5, 1);
      const coins = Math.round((1500 * tier + Math.random() * 2500 * tier) * (1 + tier * 0.35));
      const pools = {
        1: [['madeira_flutuante', 3], ['fibra_palmeira', 3], ['areia_dourada', 3], ['concha_ressonante', 2]],
        2: [['concha_ressonante', 3], ['minerio_gelido', 2], ['cinza_vulcanica', 2], ['perola', 1]],
        3: [['perola', 2], ['coral_arcano', 2], ['escama_cristalina', 2], ['fragmento_est', 1]],
        4: [['fragmento_est', 2], ['essencia_fant', 2], ['fio_espectral', 2], ['ambar_abissal', 1], ['minerio_magma', 2]],
        5: [['ambar_abissal', 2], ['oricalco', 1], ['nucleo_tempestade', 1], ['osso_leviata', 1], ['escama_chefe', 1]],
      };
      const pool = pools[tier];
      const materials = {};
      for (let i = 0; i < (tier >= 4 ? 2 : 1); i++) {
        const [mid, qty] = pool[Math.floor(Math.random() * pool.length)];
        materials[mid] = (materials[mid] || 0) + qty;
      }
      const reward = { coins, materials };
      if (tier >= 2) reward.baits = { [tier >= 4 ? 'lendaria' : tier >= 3 ? 'espectral' : 'cristalina']: 2 + tier };
      if (tier >= 4 && Math.random() < (tier === 5 ? 0.35 : 0.18)) reward.relics = 1;
      profile.stats.treasuresFound++;
      return give(reward);
    }
    case 'secret': {
      const region = CAT.regions[id];
      const cond = SECRET_CONDITIONS[id];
      if (!region || !cond) throw new EconError('unknown-region', 'Região desconhecida.');
      if (!Array.isArray(profile.rebirth.secrets)) profile.rebirth.secrets = [];
      if (profile.rebirth.secrets.includes(id)) {
        throw new EconError('already-claimed', 'Segredo dessa região já descoberto.');
      }
      // v18.2: condições do oceano GLOBAL da sala, validadas no servidor.
      const room = conn.room;
      const period = isNightTod(room.tod) ? 'noite' : 'dia';
      if (seasonNow() !== cond.season || room.weather !== cond.weather ||
          period !== cond.period || (cond.aurora && !room.aurora)) {
        const wLabel = cond.weather === 'Ensolarado' ? 'Limpo' : cond.weather;
        throw new EconError('wrong-conditions',
          `O segredo dessa ilha só desperta em: ${cond.season} + ${wLabel} + ${cond.period}${cond.aurora ? ' + Aurora Borealis' : ''} (oceano global; o clima local da ilha não conta).`);
      }
      const p = conn.player;
      const nearSecret = p.hasState && secretCandidates(region, id)
        .some(c => Math.hypot(p.x - c.x, p.y - c.y) <= 220);
      if (!nearSecret || p.vertigo === 1) {
        throw new EconError('wrong-place', 'O segredo só brilha de perto.');
      }
      profile.rebirth.secrets.push(id);
      const reward = { coins: cond.coins, knowledge: cond.knowledge,
        materials: { [cond.mat[0]]: cond.mat[1] } };
      if (cond.relic) reward.relics = cond.relic;
      return give(reward);
    }
    case 'weekly': {
      const wk = profile.progressFlags.weekly || { week: '', prog: 0, claimed: false };
      if (!id || wk.week !== id) throw new EconError('wrong-week', 'Contrato semanal de outra semana.');
      if (wk.claimed) throw new EconError('already-claimed', 'Contrato semanal já resgatado.');
      if ((wk.prog || 0) < 40) throw new EconError('not-complete',
        `Contrato semanal incompleto: ${wk.prog || 0}/40 capturas validadas.`);
      wk.claimed = true;
      profile.progressFlags.weekly = wk;
      return give({ coins: 20000 });
    }
    case 'tournament': case 'mission': case 'event-meter': case 'boss-coop':
    case 'group-expedition': {
      // recompensas de atividade são creditadas direto + pendingClaim;
      // aqui só aplica pendente não-creditado desse source/id
      const acc = getAccount(conn);
      const pending = acc.pendingClaims.find(c => !c.credited &&
        c.source === source && String(c.id) === String(id));
      if (!pending) throw new EconError('nothing-to-claim',
        'Nada pendente desse tipo (atividade credita direto; veja pendingClaims).');
      pending.credited = true; pending.slotId = conn.slotId;
      return give(pending.reward);
    }
    default:
      throw new EconError('unknown-source', `claim source desconhecido: ${source}`);
  }
}
function handleEcon(conn, msg) {
  const opId = validOpId(msg.opId) ? msg.opId : null;
  const kind = typeof msg.kind === 'string' ? msg.kind : '';
  const fail = (code, message) => conn.send({ t: 'econ-result', opId, ok: false,
    error: code, message, rev: getProfile(conn) ? getProfile(conn).rev : 0,
    profile: profileView(getProfile(conn)) });
  if (!opId) return fail('invalid-op', 'econ precisa de opId válido (idempotência).');
  const acc = getAccount(conn);
  if (!acc) return fail('not-authenticated',
    'Economia exige identidade (hello com identidade automática ou conta legada).');
  const replay = opReplay(acc.id, opId);
  if (replay) {
    const profile = getProfile(conn);
    return conn.send({ ...replay, replayed: true,
      profile: profileView(profile), rev: profile ? profile.rev : replay.rev });
  }
  if (econLocked) return fail('economy-locked', 'Economia travada (fail-closed).');
  const profile = getProfile(conn);
  if (!profile) return fail('no-profile',
    'Sem perfil neste slot: sincronize o save (profile-auto-sync) primeiro.');
  if (!checkSeq(acc, msg)) {
    audit('warn', 'econ-stale-seq', acc.id, conn.player.pid, kind);
    return fail('stale-seq', 'seq velho/repetido: operação recusada (anti-replay).');
  }
  if (!rateOk(conn.player.rate.econ || (conn.player.rate.econ = []),
      envNum('OO_ECON_PER_MINUTE', 120), 60000, now())) {
    return fail('rate-limited', 'Operações econômicas demais; aguarde.');
  }
  const payload = (msg.payload && typeof msg.payload === 'object' && !Array.isArray(msg.payload))
    ? msg.payload : {};
  // revisão otimista opcional: cliente com rev velha não sobrescreve
  if (msg.expectedRev !== undefined &&
      Number(msg.expectedRev) !== profile.rev) {
    metricInc('econRejected', 'rev-conflict');
    return fail('rev-conflict',
      'Perfil mudou (rev ' + profile.rev + '); sincronize e tente de novo.');
  }
  try {
    // Transação atômica (v18.4): aplica num clone; erro no meio NÃO deixa
    // mutação parcial (débito sem item, item sem débito). Sucesso troca o
    // perfil inteiro e sobe rev exatamente 1x. Handler síncrono = sem
    // interleave de outra operação da mesma conta no meio.
    const working = JSON.parse(JSON.stringify(profile));
    const { delta, result } = econApply(conn, working, kind, payload);
    working.rev = profile.rev + 1;
    acc.slots[conn.slotId] = working;
    metricInc('econOps');
    ledgerAppend(acc.id, conn.slotId, opId, 'econ:' + kind, delta || {},
      { result: result && result.price !== undefined ? { price: result.price } : {} });
    const response = { t: 'econ-result', opId, ok: true, kind,
      rev: working.rev, profile: profileView(working), result,
      serverNow: now() };
    opStore(acc.id, opId, response);
    saveStateNow('econ');
    conn.send(response);
  } catch (e) {
    if (e instanceof EconError) {
      metricInc('econRejected', e.code);
      if (['insufficient-coins', 'item-not-found', 'wrong-place'].includes(e.code)) {
        audit('info', 'econ-rejected', acc.id, conn.player.pid, kind + ':' + e.code);
      }
      return fail(e.code, e.message);
    }
    console.error('[erro] econ:', e && e.message);
    return fail('internal', 'Erro interno ao aplicar a operação.');
  }
}

// ------------------------------------------------------- catch-ticket
// O sorteio acontece AQUI, na mordida (catch-ticket). O cliente só joga o
// minigame com raridade/shape/lineBreak e depois confirma (catch-claim).
// Réplica do _rollFish/_completeCatch do cliente: pesos por raridade,
// sorte universal/preferida, Aurora x7, teto de peso, estação/horário/
// clima, evento oceânico, exclusivo de evento, Relíquia 1/350 fixa,
// Serpente 2,5% na poça neon, mutações (prioridade Noir > encantamento >
// Tridente > natural), peso pow(rng,1.35), valor, XP, cópias, extras.
// Simplificações declaradas: passivas de vara só nos efeitos que mudam o
// sorteio (rodPassive); Hunt é estado do servidor (profile.huntUntil);
// poções são as ativas no perfil (tier do cliente é só conferência).
function timePeriodOf(tod) {
  if (tod >= 5 && tod < 7) return 'Amanhecer';
  if (tod >= 7 && tod < 11) return 'Manhã';
  if (tod >= 11 && tod < 14) return 'Meio-dia';
  if (tod >= 14 && tod < 17) return 'Tarde';
  if (tod >= 17 && tod < 19.5) return 'Pôr do sol';
  if (tod >= 19.5 || tod < 2) return 'Noite';
  return 'Madrugada';
}
function seasonNow() {
  return ['Verão', 'Primavera', 'Inverno', 'Outono'][
    Math.floor(Date.now() / (9 * 3600000)) % 4];
}
function rollCatch(conn, profile, opts) {
  const room = conn.room, t = now();
  const rod = CAT.rods[opts.rodId];
  const bait = opts.baitId ? CAT.baits[opts.baitId] : { luck: 0, mut: 0 };
  const ench = opts.enchantId ? CAT.enchants[opts.enchantId] : null;
  const vertigo = opts.vertigo;
  const bobber = opts.bobber;
  // região pela boia (mesma regra do cliente: zona = raio*1.48)
  let regionId = vertigo ? 'vertigo' : null, inZone = vertigo;
  if (!vertigo) {
    for (const a of ANCHORS) {
      if (Math.hypot(bobber[0] - a.x, bobber[1] - a.y) <= a.radius * 1.48) {
        regionId = a.id; inZone = true; break;
      }
    }
  }
  let pool, wormholeRegion = null;
  if (ench && ench.special === 'wormhole' && !vertigo && Math.random() < 0.80) {
    const unlocked = Object.keys(CAT.regions)
      .filter(id => profile.level >= CAT.regions[id].req);
    if (unlocked.length) {
      wormholeRegion = unlocked[Math.floor(Math.random() * unlocked.length)];
      pool = SPECIES.filter(f => f.region === wormholeRegion);
    }
  }
  if (!pool) {
    if (vertigo) pool = SPECIES.filter(f => f.region === 'vertigo');
    else if (inZone) pool = SPECIES.filter(f => f.region === regionId);
    else pool = SPECIES.filter(f => OCEAN_FISH_IDS.has(f.id));
  }
  pool = pool.filter(f => f.id !== 'relic_encantada' && f.id !== 'serpente_ancia');
  const night = isNightTod(room.tod);
  // v18.4: atributos finais da MESMA fórmula do solo (effectiveStats):
  // sorte universal/preferida (com baitEff do Scrapper), passiva completa,
  // Momentum, vara gasta, Hunt e poções — sem tabela paralela.
  const stats = effectiveStats(profile, opts.rodId, opts.baitId,
    opts.enchantId, { night, region: regionId, weather: room.weather,
      vertigo, aurora: room.aurora, nowMs: t });
  const passive = stats.passive;
  const uniLuck = stats.luckUniversal;
  const prefLuck = stats.luckPreferred;
  const period = timePeriodOf(room.tod);
  const season = seasonNow();
  // evento oceânico: boia dentro do raio do evento ativo da sala
  let oceanEv = null;
  if (!vertigo && room.ev && EVENT_FX[room.ev.defId] &&
      Math.hypot(bobber[0] - room.ev.x, bobber[1] - room.ev.y) <= EVENT_FX[room.ev.defId].radius) {
    oceanEv = { defId: room.ev.defId, fx: EVENT_FX[room.ev.defId], wid: room.ev.wid };
  }
  const TOP = ['Lendario', 'Mitico', 'Exotico', 'Secreto'];
  const weighted = pool.map(fish => {
    const extra = CAT.fishExtra[fish.id] || [];
    let w = RARITY_WEIGHT[fish.rarity] * (passive.rareWeights[fish.rarity] || 1);
    const isFav = extra[0] === opts.baitId && !!opts.baitId;
    const isTop = TOP.includes(fish.rarity);
    if (fish.rarity === 'Lixo' || fish.rarity === 'Comum') {
      w *= uniLuck >= 0 ? 1 / (1 + uniLuck / 10) : 1 + Math.abs(uniLuck) / 10;
      if (uniLuck >= 1000) w = 0;
    } else if (isTop) w *= 1 + Math.max(0, uniLuck) / 100;
    if (room.aurora && isTop) w *= 7;
    if (isFav) { w *= 1.10; if (isTop) w *= 1 + Math.max(0, prefLuck) / 100; }
    w = Math.min(w, RARITY_WEIGHT[fish.rarity] * (isFav ? 6 : 5));
    if (extra[3] === season) w *= 1.20;
    else if (extra[3] !== 'Qualquer') w *= 0.90;
    const timeOk = extra[1] === 'Qualquer' || extra[1] === period ||
      (extra[1] === 'Dia' && room.tod >= 7 && room.tod < 17);
    if (!timeOk) w *= 0.25;
    if (extra[2] === room.weather || extra[2] === 'Qualquer') w *= 1.3;
    if (oceanEv) {
      w *= oceanEv.fx.rarityMult[fish.rarity] || 1;
      if (oceanEv.fx.nightFishMult && (extra[1] === 'Noite' || extra[1] === 'Madrugada')) {
        w *= oceanEv.fx.nightFishMult;
      }
    }
    return { fish, w };
  });
  const total = weighted.reduce((a, it) => a + it.w, 0);
  let r = Math.random() * total;
  let chosen = weighted[0].fish;
  for (const item of weighted) { r -= item.w; if (r <= 0) { chosen = item.fish; break; } }
  if (oceanEv && !wormholeRegion && Math.random() < oceanEv.fx.exclusiveChance) {
    const exclusive = SPECIES_BY_ID.get(oceanEv.fx.exclusive);
    if (exclusive) chosen = exclusive;
  }
  if (Math.random() < 1 / 350) {
    chosen = { ...SPECIES_BY_ID.get('relic_encantada'), region: chosen.region };
  }
  let inGhostPool = false;
  if (vertigo) {
    const gb = ghostBagScheduleAt(t);
    inGhostPool = gb.active &&
      Math.hypot(bobber[0] - gb.x, bobber[1] - gb.y) < gb.r;
    if (inGhostPool && Math.random() < 0.025) {
      chosen = SPECIES_BY_ID.get('serpente_ancia');
    }
  }
  // mutação (prioridade do cliente)
  const mutById = id => MUT_BY_ID.get(id) || MUT_BY_ID.get('none');
  let chosenMut = null, abyssalWeightMult = 1, hpSacrifice = 0;
  const sp = ench && ench.special;
  if (sp === 'noir') chosenMut = mutById(Math.random() < 0.5 ? 'albino' : 'darkened');
  else if (sp === 'abyssal' && Math.random() < 0.20) {
    chosenMut = mutById('abissal');
    abyssalWeightMult = 0.70 + Math.random() * 0.90;
  } else if (sp === 'chaotic' && Math.random() < 0.12) chosenMut = mutById('chaotic');
  else if (sp === 'insight' && Math.random() < 0.30) chosenMut = mutById('purified');
  else if (sp === 'storming' &&
      Math.random() < 0.25 * ((room.weather === 'Chuvoso' || room.weather === 'Tempestade') ? 1.5 : 1)) {
    chosenMut = mutById('eletrico');
  } else if (sp === 'blessed' && Math.random() < 0.05) chosenMut = mutById('shiny');
  else if (sp === 'blessed' && Math.random() < 0.05 / 0.95) chosenMut = mutById('sparkling');
  else if (sp === 'sacrificial') {
    const before = clamp(Math.round(profile.playerHp), 0, 100);
    const after = Math.max(10, before - 5);
    hpSacrifice = before - after;
    const chance = Math.min(0.45, 0.05 + (100 - after) * 0.0045);
    if (Math.random() < chance) chosenMut = mutById('sanguine');
  }
  if (!chosenMut && opts.rodId === 'atlantida_rod' && Math.random() < 0.30) {
    chosenMut = mutById('atlante');
  }
  if (!chosenMut) {
    const relMult = (1 + stats.mutRel) * (1 + Math.max(0, stats.mutChance)) *
      (1 + (oceanEv ? oceanEv.fx.mutationRelBonus || 0 : 0));
    const entries = CAT.mutations.filter(m => m.chance > 0).map(m => {
      let p = Math.min(1, m.chance * relMult);
      if (sp === 'ghastly' && m.id === 'translucent') p = Math.min(1, Math.max(p, 0.10));
      return { m, p };
    });
    const totalP = entries.reduce((a, e) => a + e.p, 0);
    const scale = totalP > 0.95 ? 0.95 / totalP : 1;
    let mr = Math.random();
    chosenMut = mutById('none');
    for (const e of entries) { mr -= e.p * scale; if (mr <= 0) { chosenMut = e.m; break; } }
  }
  // peso canônico único; fronteira exata: peso == maxKg NÃO arrebenta
  // (cliente: weightKg > stats.maxKg), Relíquia nunca arrebenta.
  const weightKg = canonicalWeight(chosen, chosenMut, stats.weightMult,
    abyssalWeightMult, Math.random());
  const maxKg = stats.maxKg;
  const lineBreak = chosen.id !== 'relic_encantada' && weightKg > maxKg;
  return { fish: chosen, mutation: chosenMut, weightKg, maxKg, lineBreak,
    regionId: chosen.region, wormholeRegion, oceanEv, inGhostPool,
    passive, stats, hpSacrifice, uniLuck: Math.round(uniLuck) };
}
// ------------------------------------------------------- v18.1 sessão de pesca
// O servidor sorteia o peixe E o roteiro do minigame (schedule de alvos do
// peixe, semente, largura da barra, taxas). O cliente joga e transmite a
// posição da barra (catch-progress ~100ms); no catch-claim o servidor
// REPLAYA a física (mola do peixe em direção aos alvos) com as amostras e
// decide caught/escaped/perfect — outcome/perfect declarados pelo cliente
// são ignorados (auditoria). Parâmetros são aproximação documentada da
// família do cliente (dificuldade/movimento por raridade, controle por
// tier da vara); o cliente deve renderizar com estes mesmos números.
function mulberry32(seed) {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6D2B79F5) >>> 0;
    let x = a;
    x = Math.imul(x ^ (x >>> 15), x | 1);
    x ^= x + Math.imul(x ^ (x >>> 7), x | 61);
    return ((x ^ (x >>> 14)) >>> 0) / 4294967296;
  };
}
function makeCatchSession(ticketId, roll, rodId, startedAt, ticketExpiresAt, ctx) {
  // v18.4 MODELO MATEMÁTICO ÚNICO: todos os números abaixo são as fórmulas
  // do minigame solo do cliente, sem aproximação por tier:
  //  barWidth   = stats.control (ctrl da vara + ctrlAdd, x controlMult, teto .92)
  //  progRate   = stats.progSpeed x flashMult x 0,82 x rarityTimeFactor
  //               (Maré Faminta: x1,6 no centro, aplicado no replay)
  //  decayRate  = 0,09 + rar.diff x 0,03
  //  motion     = rar.motion x resFactor; resFactor =
  //               max(0,45, 1/(1+resiliência/420)) x fishMotionMult
  //  springK    = (2,2 + motion x 1,6) x behavior.spring; damping 3,8
  //  maxVel     = (0,22 + motion x 0,16) x behavior.vel
  //  movimento  = timer ((0,9+rng*1,1)/(0,45+motion*0,55)) x behavior.timer
  //               swing min(0,5,(0,08+motion*0,09) x behavior.swing) ao redor
  //               da posição simulada do peixe, alvo clamp [0,07;0,93]
  // Efeitos por movimento (graça inicial 1,2s igual ao cliente): corte do
  // Tridente 25% (+6%, atordoa 0,35s), Chronos congela 3s, Chaotic +4%,
  // Relâmpago Preso atordoa 0,4s na virada (chuva/tempestade, recarga 2,5s).
  // Serpente Anciã: fases espreita/bote/espiral do cliente com física por fase.
  const c = ctx || {};
  const stats = roll.stats || effectiveStats(
    { level: 1, rodDurability: {}, momentumStacks: 0, huntUntil: 0,
      activePotions: { luck: null, xp: null, lure: null },
      companions: { active: '' } },
    rodId, '', c.enchantId || '',
    { night: false, region: roll.regionId || null, weather: c.weather || '',
      vertigo: false, aurora: false, nowMs: startedAt });
  const DIFF = [0.55, 0.85, 1.15, 1.48, 1.82, 2.20, 2.65, 3.10, 3.55, 3.95, 4.35];
  const MOTION = [0.35, 0.55, 0.8, 1.05, 1.35, 1.7, 4.0, 5.2, 6.6, 8.4, 10.0];
  const rank = RARITY_RANK[roll.fish.rarity] || 0;
  const diff = DIFF[Math.min(rank, DIFF.length - 1)];
  const mult = CFG.catchSessionRateMult; // SOMENTE testes (env), nunca produção
  const barWidth = Math.round(stats.control * 10000) / 10000;
  const rarityTimeFactor = Math.max(0.18, 1 / (1 + Math.max(0, diff - 0.85) * 0.75));
  const enchSpecial = stats.ench && stats.ench.special;
  // Flashline: rolado na fisgada (25% x2, senão x1,15), revelado na sessão
  const flashMult = enchSpecial === 'flashline'
    ? (Math.random() < 0.25 ? 2 : 1.15) : 1;
  const centerBurst = rodId === 'mare_faminta' ? 1.6 : 1;
  const progRate = Math.round(stats.progSpeed * flashMult * 0.82 *
    rarityTimeFactor * mult * 100000) / 100000;
  const decayRate = Math.round((0.09 + diff * 0.03) * Math.min(mult, 4) * 100000) / 100000;
  const initialProgress = 0.2;
  const maxDurationMs = rank >= 8 ? 60000 : 45000;
  const beh = fishBehavior(roll.fish);
  const shape = (CAT.fishExtra[roll.fish.id] || [])[4] || 'dart';
  const resFactor = Math.max(0.45, 1 / (1 + stats.resilience / 420)) *
    (stats.fishMotionMult || 1);
  const motion = MOTION[Math.min(rank, MOTION.length - 1)] * resFactor;
  const serpente = roll.fish.id === 'serpente_ancia';
  let springK = Math.round((2.2 + motion * 1.6) * beh.spring * 10000) / 10000;
  let damping = 3.8;
  let maxVel = Math.round((0.22 + motion * 0.16) * beh.vel * 10000) / 10000;
  const seed = crypto.randomBytes(4).readUInt32LE(0);
  const rng = mulberry32(seed);
  const schedule = [{ atMs: 0, target: 0.5 }];
  let bonusTotal = 0;
  const rollMovementEffects = (entry, atMs, prevTarget) => {
    if (atMs <= 1200) return; // slashGrace do cliente: nada no início
    if (rodId === 'atlantida_rod' && rng() < 0.25) {
      entry.cut = true; bonusTotal += 0.06;
    }
    if (enchSpecial === 'chronos' && rng() < Math.min(0.95, 0.50 * beh.timer)) {
      entry.freezeMs = 3000;
    }
    if (enchSpecial === 'chaotic' && rng() < Math.min(0.9, 0.30 * beh.timer)) {
      entry.chaos = true; bonusTotal += 0.04;
    }
    if (rodId === 'relampago_preso' &&
        (c.weather === 'Tempestade' || c.weather === 'Chuvoso')) {
      const dir = Math.sign(entry.target - prevTarget);
      if (dir && entry._prevDir && dir !== entry._prevDir &&
          atMs - (entry._boltAt || -99999) >= 2500) {
        entry.stunMs = 400; entry._boltAt = atMs;
      }
      if (dir) entry._prevDir = dir;
    }
  };
  if (serpente) {
    // Fases do cliente: espreita (spring 3,2/damp 3,4/vel 0,34), bote
    // (16/2,0/1,05, alvo no extremo, 35% de finta), espiral (9/1,6/0,8,
    // alvo senoidal amostrado a cada 150ms na agenda determinística).
    springK = 3.2; damping = 3.4; maxVel = 0.34;
    let at = 0, phase = 'espreita', fishPos = 0.5;
    let next = Math.round((0.9 + Math.random() * 0.7) * 1000);
    const fx = { _prevDir: 0, _boltAt: -99999 };
    while (at < maxDurationMs) {
      at += next;
      if (at >= maxDurationMs) break;
      const entry = { atMs: at, target: 0.5, phase: null,
        _prevDir: fx._prevDir, _boltAt: fx._boltAt };
      if (phase === 'espreita') {
        phase = 'bote';
        const dir = (fishPos < 0.5 ? 1 : -1) * (rng() < 0.35 ? -1 : 1);
        entry.target = Math.round((dir > 0 ? 0.90 + rng() * 0.06
          : 0.04 + rng() * 0.06) * 1000) / 1000;
        entry.springK = 16; entry.damping = 2.0; entry.maxVel = 1.05;
        next = Math.round((0.55 + rng() * 0.35) * 1000);
      } else if (phase === 'bote') {
        phase = 'espiral';
        entry.springK = 9; entry.damping = 1.6; entry.maxVel = 0.8;
        const dur = Math.round((1.1 + rng() * 0.8) * 1000);
        // alvo senoidal do cliente amostrado na agenda (determinístico)
        for (let ms = at; ms < at + dur && ms < maxDurationMs; ms += 150) {
          const tSec = ms / 1000;
          const center = 0.5 + Math.sin(tSec * 0.9) * 0.28;
          const tgt = clamp(center + Math.sin(tSec * 6.2) * 0.34, 0.05, 0.95);
          if (ms === at) { entry.target = Math.round(tgt * 1000) / 1000; }
          else schedule.push({ atMs: ms, target: Math.round(tgt * 1000) / 1000,
            springK: 9, damping: 1.6, maxVel: 0.8, phase: 'espiral' });
        }
        next = dur;
      } else {
        phase = 'espreita';
        entry.target = Math.round(clamp(fishPos + (rng() * 2 - 1) * 0.22,
          0.15, 0.85) * 1000) / 1000;
        entry.springK = 3.2; entry.damping = 3.4; entry.maxVel = 0.34;
        next = Math.round((0.8 + rng() * 0.9) * 1000);
      }
      entry.phase = phase;
      fishPos = entry.target;
      rollMovementEffects(entry, at, schedule[schedule.length - 1].target);
      fx._prevDir = entry._prevDir; fx._boltAt = entry._boltAt;
      delete entry._prevDir; delete entry._boltAt;
      schedule.push(entry);
      schedule.sort((a, b) => a.atMs - b.atMs);
    }
  } else {
    let at = Math.round(450); // fishTimer inicial do cliente: 0,45s
    let target = 0.5, fishPos = 0.5, fishVel = 0, lastAt = 0;
    const fx = { _prevDir: 0, _boltAt: -99999 };
    while (at < maxDurationMs) {
      // simula o peixe até este movimento p/ centrar o alvo na posição
      // real (cliente: fishTarget ao redor de fishPos), passo fixo 10ms
      for (let ms = lastAt; ms < at; ms += 10) {
        const acc = springK * (target - fishPos) - damping * fishVel;
        fishVel = clamp(fishVel + acc * 0.01, -maxVel, maxVel);
        fishPos = clamp(fishPos + fishVel * 0.01, 0.04, 0.96);
      }
      lastAt = at;
      const swing = Math.min(0.5, (0.08 + motion * 0.09) * beh.swing);
      const prevTarget = target;
      target = clamp(fishPos + (rng() * 2 - 1) * swing, 0.07, 0.93);
      const entry = { atMs: at, target: Math.round(target * 1000) / 1000,
        _prevDir: fx._prevDir, _boltAt: fx._boltAt };
      rollMovementEffects(entry, at, prevTarget);
      fx._prevDir = entry._prevDir; fx._boltAt = entry._boltAt;
      delete entry._prevDir; delete entry._boltAt;
      schedule.push(entry);
      at += Math.round(((0.9 + rng() * 1.1) / (0.45 + motion * 0.55)) *
        beh.timer * 1000);
    }
  }
  const rateMax = progRate * centerBurst;
  const minDurationMs = Math.ceil(Math.max(0,
    (1 - initialProgress) - Math.min(0.5, bonusTotal)) / rateMax * 1000 * 0.85);
  // desafio dinâmico: checkpoints com nonce revelado só perto da hora
  const checkpoints = [];
  for (let atMs = 0; atMs <= maxDurationMs;
       atMs += CFG.catchChallengeEveryMs) {
    checkpoints.push({ atMs, id: newId('chk_', 9),
      echoByElapsedMs: atMs + CFG.catchChallengeEchoMs });
  }
  return {
    sessionId: ticketId, seed, startedAt, minDurationMs, maxDurationMs,
    expiresAt: Math.min(ticketExpiresAt, startedAt + maxDurationMs + 15000),
    barWidth, progRate, decayRate, schedule, checkpoints,
    serpente, springK, damping, maxVel, initialFishPos: 0.5, initialProgress,
    rarity: roll.fish.rarity, shape, motion: Math.round(motion * 10000) / 10000,
    resFactor: Math.round(resFactor * 10000) / 10000,
    resilience: Math.round(stats.resilience * 100) / 100,
    flashMult, centerBurst,
    progSpeed: Math.round(stats.progSpeed * 100000) / 100000,
    control: barWidth,
  };
}

// ------------------------------------------------- v18.4 máquina de estados
// Estados explícitos e transições PERMITIDAS (qualquer outra é recusada e
// auditada, nunca aplicada): created -> session_started -> active ->
// claim_pending -> caught|escaped|line_break|incomplete|rejected;
// incomplete -> active (retomada) ; qualquer ativo -> cancel_pending ->
// cancelled; qualquer ativo -> expired. Terminais não saem do lugar:
// claim/cancel/status repetidos devolvem o MESMO desfecho (idempotente,
// sem retroagir nem re-decidir).
const TICKET_STATES = ['created', 'session_started', 'active',
  'claim_pending', 'incomplete', 'cancel_pending', 'caught', 'escaped',
  'line_break', 'cancelled', 'expired', 'rejected'];
const TICKET_TERMINAL_STATES = new Set(['caught', 'escaped', 'line_break',
  'cancelled', 'expired', 'rejected']);
const TICKET_ACTIVE_STATES = new Set(['created', 'session_started',
  'active', 'claim_pending', 'incomplete', 'cancel_pending']);
const TICKET_TRANSITIONS = {
  created: ['session_started', 'active', 'claim_pending', 'cancel_pending',
    'expired', 'rejected'],
  session_started: ['active', 'claim_pending', 'cancel_pending', 'expired',
    'rejected', 'incomplete'],
  active: ['claim_pending', 'cancel_pending', 'incomplete', 'expired',
    'rejected'],
  claim_pending: ['caught', 'escaped', 'line_break', 'incomplete',
    'rejected', 'expired'],
  incomplete: ['active', 'session_started', 'claim_pending', 'cancel_pending',
    'expired', 'rejected'],
  cancel_pending: ['cancelled', 'expired', 'rejected'],
  caught: [], escaped: [], line_break: [], cancelled: [], expired: [],
  rejected: [],
};
// nome legado (v18.3) só p/ leitura de snapshot antigo/cliente em transição
const TICKET_LEGACY_STATE = { streaming: 'active', completed: null };
function normalizeTicketState(state, outcome) {
  if (TICKET_STATES.includes(state)) return state;
  if (state === 'streaming') return 'active';
  if (state === 'completed') {
    return outcome === 'escaped' ? 'escaped'
      : outcome === 'line-break' ? 'line_break' : 'caught';
  }
  return 'rejected';
}
function ticketLastSample(ticket) {
  const samples = ticket.samples || [];
  return samples[samples.length - 1] || null;
}
// Resume coerente e determinístico (v18.4): TODA resposta de pesca carrega
// lastSeq/nextSeq/sessionTimeMs/ticketState/reason/recoverable p/ o cliente
// retomar sem adivinhar — sem mudança retroativa do que já foi aceito.
function ticketResume(ticket) {
  const last = ticketLastSample(ticket);
  // v18.4.1: sessionTimeMs é o tempo CONFIRMADO do minigame (última
  // amostra aceita), NÃO o relógio de parede desde o ticket. O cliente
  // nasce o relógio no minigame (após a intro de 1s); devolver o tempo
  // de parede fazia a retomada saltar ~1s e criar um gap contíguo
  // >700ms = stream-gap irrecuperável numa transmissão válida.
  const serverElapsedMs = last ? last.elapsedMs : 0;
  const serverWallElapsedMs = ticket.session
    ? Math.max(0, now() - ticket.session.startedAt) : null;
  const terminal = TICKET_TERMINAL_STATES.has(ticket.state);
  return {
    ticketId: ticket.ticketId,
    state: ticket.state, ticketState: ticket.state,
    outcome: ticket.outcome || null,
    lastSeq: last ? last.seq : null,
    nextSeq: last ? last.seq + 1 : 0,
    samples: (ticket.samples || []).length,
    lastElapsedMs: last ? last.elapsedMs : null,
    sessionTimeMs: serverElapsedMs,
    serverElapsedMs, serverWallElapsedMs,
    serverNow: now(),
    expiresAt: ticket.expiresAt,
    sessionExpiresAt: ticket.session ? ticket.session.expiresAt : null,
    canCancel: TICKET_ACTIVE_STATES.has(ticket.state) &&
      ticket.state !== 'claim_pending',
    recoverable: !terminal,
    reason: ticket.stateReason || null,
    eventId: ticket.eventId || null,
  };
}
function setTicketState(ticket, state, reason) {
  if (ticket.state === state) { if (reason) ticket.stateReason = reason; return true; }
  const from = ticket.state;
  const allowed = TICKET_TRANSITIONS[from] || [];
  if (from && !allowed.includes(state)) {
    audit('high', 'catch-ticket-illegal-transition', ticket.accountId,
      ticket.pid, `${ticket.ticketId} ${from}->${state} recusada`);
    return false;
  }
  ticket.state = state;
  ticket.stateReason = reason || null;
  ticket.stateChangedAt = now();
  ticket.stateHistory = ticket.stateHistory || [];
  ticket.stateHistory.push({ from: from || null, to: state,
    at: ticket.stateChangedAt, reason: reason || null });
  if (ticket.stateHistory.length > 32) {
    ticket.stateHistory.splice(0, ticket.stateHistory.length - 32);
  }
  if (TICKET_TERMINAL_STATES.has(state)) {
    ticket.used = true;
    ticket.terminalAt = now();
    metricInc('ticketsTerminal', state);
    if (activeTicketByAccount.get(ticket.accountId) === ticket.ticketId) {
      activeTicketByAccount.delete(ticket.accountId);
    }
  }
  audit('info', 'catch-ticket-state', ticket.accountId, ticket.pid,
    `${ticket.ticketId} ${from || '-'}->${state}${reason ? ' ' + reason : ''}`);
  return true;
}
function expireTicketIfDue(ticket, t) {
  if (!ticket || !TICKET_ACTIVE_STATES.has(ticket.state)) return false;
  if (ticket.state === 'claim_pending' || ticket.state === 'cancel_pending') {
    return false; // finalização síncrona em curso decide o desfecho
  }
  const sessionExpired = ticket.session && t > ticket.session.expiresAt;
  if (t > ticket.expiresAt || sessionExpired) {
    ticket.outcome = 'expired';
    setTicketState(ticket, 'expired', sessionExpired ? 'session-expired' : 'ticket-ttl');
    saveStateSoon('catch-expired');
    return true;
  }
  return false;
}
// Agenda revelada em janela: só entradas até elapsed+lookahead. O seed e
// o restante da agenda/checkpoints NUNCA vão ao cliente (v18.1 mandava a
// agenda inteira + seed: dava p/ pré-computar o minigame offline).
function catchWindowEntries(session, fromMs, toMs) {
  return session.schedule.filter(e => e.atMs > fromMs && e.atMs <= toMs);
}
function currentChallenge(session, elapsedMs) {
  let cur = null;
  for (const cp of session.checkpoints || []) {
    if (cp.atMs <= elapsedMs + 1000) cur = cp;
    else break;
  }
  return cur ? { id: cur.id, atMs: cur.atMs,
    echoByElapsedMs: cur.echoByElapsedMs } : null;
}
function publicCatchSession(ticket, elapsedMs) {
  const session = ticket.session;
  const elapsed = Math.max(0, Math.floor(elapsedMs || 0));
  const toMs = elapsed + CFG.catchScheduleWindowMs;
  // inclui a última entrada já vigente (alvo atual) + a janela futura
  let current = session.schedule[0];
  for (const e of session.schedule) {
    if (e.atMs <= elapsed) current = e; else break;
  }
  const windowEntries = session.schedule
    .filter(e => e.atMs > elapsed && e.atMs <= toMs);
  const schedule = current && current.atMs <= elapsed
    ? [current, ...windowEntries] : windowEntries;
  ticket.revealedUntilMs = Math.max(ticket.revealedUntilMs || 0, toMs);
  return {
    sessionId: session.sessionId, startedAt: session.startedAt,
    minDurationMs: session.minDurationMs,
    maxDurationMs: session.maxDurationMs, expiresAt: session.expiresAt,
    barWidth: session.barWidth, progRate: session.progRate,
    decayRate: session.decayRate, schedule,
    scheduleWindow: { fromMs: elapsed, toMs,
      lookaheadMs: CFG.catchScheduleWindowMs,
      complete: toMs >= session.maxDurationMs },
    challenge: currentChallenge(session, elapsed),
    serpente: session.serpente, springK: session.springK,
    damping: session.damping, maxVel: session.maxVel,
    initialFishPos: session.initialFishPos,
    initialProgress: session.initialProgress, rarity: session.rarity,
    shape: session.shape, motion: session.motion,
    resFactor: session.resFactor, resilience: session.resilience,
    flashMult: session.flashMult, centerBurst: session.centerBurst,
    progSpeed: session.progSpeed, control: session.control,
    sessionTimeMs: ticketLastSample(ticket)
      ? ticketLastSample(ticket).elapsedMs : 0,
    lastSeq: ticketLastSample(ticket) ? ticketLastSample(ticket).seq : null,
    nextSeq: ticketLastSample(ticket) ? ticketLastSample(ticket).seq + 1 : 0,
    serverNow: now(),
  };
}
// v18.4.2: preview VISUAL da captura sorteada (espécie/mutação/peso
// canônico). Vai no ticket p/ o cliente mostrar o peixe no instante em
// que vence o minigame, sem esperar o ack. NÃO é recompensa: inventário,
// XP, moedas, cópias e desfecho continuam decididos só no catch-claim
// (replay); cliente não ganha nada com o preview além da apresentação.
function catchPreview(ticket) {
  if (!ticket || !ticket.fishId) return null;
  const sp = SPECIES_BY_ID.get(ticket.fishId);
  if (!sp) return null;
  const mut = ticket.mutation || {};
  const weightKg = sp.id === 'relic_encantada' ? RELIC_FIXED_KG
    : Math.round(Math.min(ticket.weightKg, ticket.maxKg) * 100) / 100;
  return { fishId: sp.id, name: sp.name, rarity: sp.rarity,
    shape: (CAT.fishExtra[sp.id] || [])[4] || 'dart',
    mutation: mut.id || 'none', weightKg };
}
function ticketView(ticket, includeSession) {
  const elapsed = ticket.session
    ? Math.max(0, now() - ticket.session.startedAt) : 0;
  const resume = ticketResume(ticket);
  const view = { ticketId: ticket.ticketId, state: ticket.state,
    ticketState: ticket.state, outcome: ticket.outcome || null,
    rarity: ticket.rarity, lineBreak: ticket.lineBreak === true,
    createdAt: ticket.createdAt, expiresAt: ticket.expiresAt,
    lastSeq: resume.lastSeq, nextSeq: resume.nextSeq,
    sessionTimeMs: resume.sessionTimeMs, reason: resume.reason,
    recoverable: resume.recoverable, eventId: ticket.eventId || null,
    preview: catchPreview(ticket),
    resume };
  if (includeSession && ticket.session &&
      TICKET_ACTIVE_STATES.has(ticket.state)) {
    view.session = publicCatchSession(ticket, elapsed);
  }
  return view;
}
function pushCatchWindow(ticket, force) {
  if (!ticket.session || !TICKET_ACTIVE_STATES.has(ticket.state)) return;
  // v18.4.1: janela/desafio pelo tempo confirmado do minigame (amostras),
  // não pelo relógio de parede do ticket (intro+latência revelavam cedo).
  const _lastSm = ticketLastSample(ticket);
  const elapsed = _lastSm ? _lastSm.elapsedMs : 0;
  const toMs = elapsed + CFG.catchScheduleWindowMs;
  const prev = ticket.revealedUntilMs || 0;
  const challenge = currentChallenge(ticket.session, elapsed);
  const challengeNew = challenge &&
    ticket.lastChallengeSentId !== challenge.id;
  if (!force && toMs <= prev + 250 && !challengeNew) return;
  const entries = catchWindowEntries(ticket.session, prev, toMs);
  ticket.revealedUntilMs = Math.max(prev, toMs);
  if (challenge) ticket.lastChallengeSentId = challenge.id;
  if (!entries.length && !challengeNew && !force) return;
  const resume = ticketResume(ticket);
  const msg = { t: 'catch-session-window', ticketId: ticket.ticketId,
    state: ticket.state, ticketState: ticket.state,
    lastSeq: resume.lastSeq, nextSeq: resume.nextSeq,
    sessionTimeMs: resume.sessionTimeMs, reason: resume.reason,
    recoverable: resume.recoverable, resume, serverNow: now(),
    window: { fromMs: prev, toMs,
      lookaheadMs: CFG.catchScheduleWindowMs,
      complete: toMs >= ticket.session.maxDurationMs,
      schedule: entries, challenge } };
  for (const conn of conns) {
    if (!conn.closed && conn.accountId === ticket.accountId &&
        conn.slotId === ticket.slotId && conn.player) {
      conn.send(msg);
    }
  }
}
function sweepCatchTickets(t) {
  for (const ticket of [...catchTickets.values()]) {
    expireTicketIfDue(ticket, t);
    if (TICKET_ACTIVE_STATES.has(ticket.state)) {
      pushCatchWindow(ticket, false);
    } else if (ticket.terminalAt &&
        t - ticket.terminalAt > CFG.ticketKeepSec * 1000) {
      catchTickets.delete(ticket.ticketId);
      if (activeTicketByAccount.get(ticket.accountId) === ticket.ticketId) {
        activeTicketByAccount.delete(ticket.accountId);
      }
    }
  }
}
// Análise anti-bot das amostras. Sinais fracos (intervalos regulares,
// rajada de chegada, barra colada) viram flag/auditoria, NÃO punição
// sozinhos: o cliente real amostra a cada ~100ms (regular) e rede pode
// entregar em rajada. Duro mesmo: seq/tempo/velocidade impossíveis e
// checkpoint de desafio não ecoado na janela.
function analyzeCatchSamples(ticket) {
  const samples = ticket.samples || [];
  const flags = [];
  const session = ticket.session;
  const lastElapsed = samples.length
    ? samples[samples.length - 1].elapsedMs : 0;
  const echoes = ticket.challengeEchoes || {};
  const missingChallenges = [];
  for (const cp of (session && session.checkpoints) || []) {
    if (cp.atMs + 1000 > lastElapsed) continue;
    if (ticket.challengeForgivenBeforeMs &&
        cp.atMs < ticket.challengeForgivenBeforeMs) continue;
    const echo = echoes[cp.id];
    if (!echo || echo.elapsedMs > cp.echoByElapsedMs + 1500) {
      missingChallenges.push(cp.atMs);
    }
  }
  if (missingChallenges.length) flags.push('challenge-missing');
  // gaps de tempo/seq: gap de tempo COM seq faltando é recuperável por
  // reenvio do buffer; gap com seq contígua é pausa real (não recuperável).
  const gaps = [];
  for (let i = 1; i < samples.length; i++) {
    const dtMs = samples[i].elapsedMs - samples[i - 1].elapsedMs;
    const missingSeqs = samples[i].seq - samples[i - 1].seq - 1;
    if (dtMs > 700 || missingSeqs > 0) {
      gaps.push({ fromSeq: samples[i - 1].seq, toSeq: samples[i].seq,
        fromMs: samples[i - 1].elapsedMs, toMs: samples[i].elapsedMs,
        dtMs, missingSeqs, recoverable: missingSeqs > 0 });
    }
  }
  if (samples.length >= 20) {
    const intervals = [];
    for (let i = 1; i < samples.length; i++) {
      intervals.push(samples[i].elapsedMs - samples[i - 1].elapsedMs);
    }
    const mean = intervals.reduce((a, b) => a + b, 0) / intervals.length;
    const variance = intervals.reduce((a, b) =>
      a + (b - mean) * (b - mean), 0) / intervals.length;
    if (Math.sqrt(variance) < 2 && mean >= 20 && mean <= 250) {
      flags.push('perfectly-regular-intervals');
    }
    let batch = 0;
    for (let i = 1; i < samples.length; i++) {
      if (samples[i].receivedAt && samples[i - 1].receivedAt &&
          samples[i].receivedAt - samples[i - 1].receivedAt <= 2 &&
          samples[i].elapsedMs - samples[i - 1].elapsedMs >= 50) batch++;
    }
    if (batch >= Math.max(5, samples.length * 0.5)) {
      flags.push('batch-arrival');
    }
    let reversals = 0, prevDir = 0;
    for (let i = 1; i < samples.length; i++) {
      const dt = Math.max(1, samples[i].elapsedMs - samples[i - 1].elapsedMs);
      const vel = (samples[i].barPos - samples[i - 1].barPos) / dt * 1000;
      const dir = Math.abs(vel) > 2 ? Math.sign(vel) : 0;
      if (dir && prevDir && dir !== prevDir) reversals++;
      if (dir) prevDir = dir;
    }
    if (reversals >= samples.length * 0.6) flags.push('bar-jitter');
  }
  return { flags, missingChallenges, gaps,
    samples: samples.length, lastElapsedMs: lastElapsed };
}
// Replay determinístico (v18.4): passo fixo de 5ms sobre a trajetória da
// barra interpolada linearmente entre amostras aceitas — o desfecho NÃO
// depende do FPS/amostragem do aparelho (30/45/60/90/120/variável com a
// mesma trajetória decidem igual), só das amostras aceitas (imutáveis).
// Física = cliente solo: spring-damper, clamp do peixe [0,04;0,96] com
// quique -0,35, progresso/decay da sessão, centro da Maré Faminta x1,6,
// corte/chaos/freeze/stun da agenda. Tolerância declarada: captura a
// 98,5% (discretização tela x replay), nunca acima de 100% inventado.
function replayCatchSession(session, samples) {
  const out = { outcome: 'incomplete', perfect: false,
    progress: session.initialProgress, durationMs: 0, reason: null,
    recoverable: true };
  if (!Array.isArray(samples) || samples.length < 3) {
    out.reason = 'no-progress-stream'; return out;
  }
  const sorted = [...samples].sort((a, b) => a.seq - b.seq);
  // v18.4.1 stream-gap: lacuna com seq FALTANDO continua incompleta
  // recuperável (reenvio do buffer preenche). Lacuna com seq CONTÍGUA
  // (pausa/jank/minimizar/relógio) NÃO rejeita mais: é um intervalo sem
  // trajetória conhecida, tratado de forma conservadora e determinística
  // no replay — sem ganho de progresso, com decay, perfect perdido. O
  // jogador nunca ganha pelo trecho que o servidor não viu.
  out.gaps = [];
  out.streamComplete = true;
  if (sorted[0].elapsedMs > 700) {
    out.gaps.push({ fromSeq: null, toSeq: sorted[0].seq, fromMs: 0,
      toMs: sorted[0].elapsedMs, dtMs: sorted[0].elapsedMs,
      missingSeqs: 0, lateStart: true });
  }
  for (let i = 1; i < sorted.length; i++) {
    const dtMs = sorted[i].elapsedMs - sorted[i - 1].elapsedMs;
    const missingSeqs = sorted[i].seq - sorted[i - 1].seq - 1;
    if (missingSeqs > 0 && dtMs > 700) {
      out.reason = 'stream-gap';
      out.gap = { fromSeq: sorted[i - 1].seq, toSeq: sorted[i].seq,
        fromMs: sorted[i - 1].elapsedMs, toMs: sorted[i].elapsedMs, dtMs,
        missingSeqs };
      out.recoverable = true;
      out.streamComplete = false;
      return out;
    }
    if (missingSeqs > 0) out.streamComplete = false;
    if (dtMs > 700) {
      out.gaps.push({ fromSeq: sorted[i - 1].seq, toSeq: sorted[i].seq,
        fromMs: sorted[i - 1].elapsedMs, toMs: sorted[i].elapsedMs, dtMs,
        missingSeqs: 0 });
    }
  }
  const untilMs = Math.min(sorted[sorted.length - 1].elapsedMs,
    session.maxDurationMs + 15000);
  let fishPos = session.initialFishPos, fishVel = 0;
  let progress = session.initialProgress;
  let perfect = true, frozenUntil = -1;
  let schedIdx = 0, sampleIdx = 0;
  const effectsDone = new Set();
  const barAt = ms => {
    while (sampleIdx < sorted.length - 2 &&
           sorted[sampleIdx + 1].elapsedMs <= ms) sampleIdx++;
    const a = sorted[sampleIdx], b = sorted[sampleIdx + 1];
    if (!b || ms <= a.elapsedMs) return a.barPos;
    if (ms >= b.elapsedMs) return b.barPos;
    const f = (ms - a.elapsedMs) / Math.max(1, b.elapsedMs - a.elapsedMs);
    return a.barPos + (b.barPos - a.barPos) * f;
  };
  const stepMs = 5;
  const startMs = 0;
  const inGap = ms => out.gaps.some(g => ms > g.fromMs && ms < g.toMs);
  for (let ms = startMs; ms <= untilMs; ms += stepMs) {
    while (schedIdx < session.schedule.length - 1 &&
           session.schedule[schedIdx + 1].atMs <= ms) schedIdx++;
    const entry = session.schedule[schedIdx];
    if (!effectsDone.has(schedIdx) && ms >= entry.atMs) {
      effectsDone.add(schedIdx);
      if (entry.cut) {
        progress = Math.min(1, progress + 0.06);
        fishVel = 0; frozenUntil = Math.max(frozenUntil, ms + 350);
      }
      if (entry.chaos) progress = Math.min(1, progress + 0.04);
      if (entry.freezeMs) {
        fishVel = 0; frozenUntil = Math.max(frozenUntil, ms + entry.freezeMs);
      }
      if (entry.stunMs) {
        fishVel = 0; frozenUntil = Math.max(frozenUntil, ms + entry.stunMs);
      }
    }
    const springK = entry.springK || session.springK;
    const damping = entry.damping || session.damping;
    const maxVel = entry.maxVel || session.maxVel;
    if (ms >= frozenUntil) {
      const dt = stepMs / 1000;
      const acc = springK * (entry.target - fishPos) - damping * fishVel;
      fishVel = clamp(fishVel + acc * dt, -maxVel, maxVel);
      fishPos += fishVel * dt;
      if (fishPos < 0.04) { fishPos = 0.04; fishVel *= -0.35; }
      if (fishPos > 0.96) { fishPos = 0.96; fishVel *= -0.35; }
    } else fishVel = 0;
    const barPos = barAt(ms);
    const halfW = session.barWidth / 2;
    const gapNow = inGap(ms);
    if (gapNow) perfect = false;
    const inZone = !gapNow && Math.abs(barPos - fishPos) <= halfW;
    if (!inZone) perfect = false;
    if (inZone) {
      const center = session.centerBurst > 1 &&
        Math.abs(fishPos - barPos) <= halfW * 0.35 ? session.centerBurst : 1;
      progress += session.progRate * center * stepMs / 1000;
    } else {
      progress -= session.decayRate * stepMs / 1000;
    }
    progress = clamp(progress, 0, 1);
    out.progress = Math.round(progress * 1000) / 1000;
    out.durationMs = ms;
    out.fishPos = Math.round(fishPos * 10000) / 10000;
    if (progress >= 0.985) {
      out.outcome = 'caught'; out.perfect = perfect;
      out.recoverable = false; return out;
    }
    if (progress <= 0 && ms > startMs) {
      out.outcome = 'escaped'; out.reason = 'progress-empty';
      out.recoverable = false; return out;
    }
    if (ms >= session.maxDurationMs) {
      out.outcome = 'escaped'; out.reason = 'max-duration';
      out.recoverable = false; return out;
    }
  }
  out.reason = 'progress-incomplete';
  return out;
}
function handleCatchProgress(conn, msg) {
  // Recuperação determinística de amostras (v18.4): TODA resposta (ack ou
  // recusa) carrega lastSeq/nextSeq/sessionTimeMs/ticketState/reason/
  // recoverable. Amostra aceita é IMUTÁVEL: duplicado idêntico = ack
  // idempotente (não conta 2x); mesmo seq com outro conteúdo = conflito
  // recusado (sem mudança retroativa); seq faltando pode ser reenviado do
  // buffer e é inserido na ordem (gap-fill) se coerente com os vizinhos.
  const acc = getAccount(conn);
  const ticket = acc ? catchTickets.get(msg.ticketId) : null;
  const owned = ticket && acc && ticket.accountId === acc.id &&
    ticket.slotId === conn.slotId;
  const respond = (ok, code, message, extra) => {
    const resume = owned ? ticketResume(ticket) : null;
    return conn.send({ t: 'catch-progress-result', ok,
      ...(ok ? {} : { error: code, reason: code }),
      message: message || undefined,
      ticketId: msg.ticketId || null,
      state: owned ? ticket.state : 'unknown',
      ticketState: owned ? ticket.state : 'unknown',
      lastSeq: resume ? resume.lastSeq : null,
      nextSeq: resume ? resume.nextSeq : null,
      sessionTimeMs: resume ? resume.sessionTimeMs : null,
      recoverable: resume ? resume.recoverable : false,
      resume, serverNow: now(), ...(extra || {}) });
  };
  if (!acc) return respond(false, 'not-authenticated',
    'catch-progress exige conta autenticada.');
  if (!owned) {
    audit('warn', 'catch-progress-bad-ticket', acc.id, conn.player.pid,
      String(msg.ticketId));
    return respond(false, 'ticket-invalid',
      'Ticket inexistente ou de outra conta/slot.');
  }
  expireTicketIfDue(ticket, now());
  if (TICKET_TERMINAL_STATES.has(ticket.state)) {
    return respond(false,
      ticket.state === 'expired' ? 'ticket-expired' : 'ticket-used',
      'Ticket em estado terminal (' + ticket.state + '); sem amostras novas.');
  }
  if (ticket.state === 'claim_pending' || ticket.state === 'cancel_pending') {
    return respond(false, ticket.state.replace('_', '-'),
      'Finalização/cancelamento em andamento.');
  }
  const session = ticket.session;
  const seq = Number(msg.seq), elapsedMs = Number(msg.elapsedMs);
  const barPos = Number(msg.barPos);
  const reject = (code, detail, extra) => {
    ticket.invalidSamples = (ticket.invalidSamples || 0) + 1;
    metricInc('samplesRejected', code);
    ticket._auditFlags = ticket._auditFlags || {};
    if (!ticket._auditFlags[code]) {
      ticket._auditFlags[code] = 1;
      audit('warn', 'catch-progress-' + code, acc.id, conn.player.pid, detail);
    }
    return respond(false, code, 'Amostra de progresso recusada: ' + detail, extra);
  };
  if (!Number.isInteger(seq) || seq < 0 || !Number.isFinite(elapsedMs) ||
      elapsedMs < 0 || !Number.isFinite(barPos) || barPos < 0 || barPos > 1) {
    return reject('invalid-sample', 'seq/elapsedMs/barPos inválidos');
  }
  const elapsed = Math.round(elapsedMs);
  const samples = ticket.samples || (ticket.samples = []);
  // duplicado: idêntico = ack idempotente; divergente = conflito
  const existingIdx = samples.findIndex(sm => sm.seq === seq);
  if (existingIdx >= 0) {
    const ex = samples[existingIdx];
    if (ex.elapsedMs === elapsed && Math.abs(ex.barPos - barPos) < 1e-9) {
      metricInc('duplicateSamples');
      return respond(true, null, 'Amostra duplicada idêntica (idempotente).',
        { duplicate: true, seq });
    }
    return reject('seq-conflict',
      'seq ' + seq + ' já aceita com outro conteúdo (sem retroagir)',
      { detailKind: 'duplicate-sample', seq });
  }
  // rate limit por ticket (token bucket: rajada de reenvio cabe, flood não)
  const tNow = now();
  const bucket = ticket._sampleBucket ||
    (ticket._sampleBucket = { tokens: 200, at: tNow });
  bucket.tokens = Math.min(200, bucket.tokens + (tNow - bucket.at) / 1000 * 40);
  bucket.at = tNow;
  if (bucket.tokens < 1) {
    return reject('rate-limited', 'amostras demais; aguarde e reenvie do nextSeq',
      { retryAfterMs: 100 });
  }
  // vizinhos p/ inserção ordenada (gap-fill) ou append
  let insertAt = samples.length;
  while (insertAt > 0 && samples[insertAt - 1].seq > seq) insertAt--;
  const prev = samples[insertAt - 1] || null;
  const next = samples[insertAt] || null;
  const last = samples[samples.length - 1] || null;
  if (prev && elapsed < prev.elapsedMs) {
    return reject('elapsed-not-monotonic',
      'elapsedMs fora de ordem ' + elapsed, { detailKind: 'out-of-order-sample' });
  }
  if (next && elapsed > next.elapsedMs) {
    return reject('elapsed-not-monotonic',
      'elapsedMs ' + elapsed + ' passa da amostra seguinte seq ' + next.seq,
      { detailKind: 'out-of-order-sample' });
  }
  if (elapsed > session.maxDurationMs + 15000) {
    return reject('elapsed-out-of-range', 'elapsedMs ' + elapsed);
  }
  // relógio do servidor manda na expiração; elapsedMs é DURAÇÃO do minigame
  // (relógio do cliente não decide nada): só não pode estar no futuro.
  const serverElapsed = tNow - session.startedAt;
  if (elapsed > serverElapsed + 2000) {
    return reject('elapsed-ahead-of-server',
      `elapsedMs ${elapsed} > servidor ${serverElapsed}`);
  }
  if (elapsed < serverElapsed - (session.maxDurationMs + 30000)) {
    return reject('elapsed-behind-server',
      `elapsedMs ${elapsed} << servidor ${serverElapsed}`);
  }
  for (const nb of [prev, next]) {
    if (!nb) continue;
    const dtSec = Math.abs(elapsed - nb.elapsedMs) / 1000;
    const vel = Math.abs(barPos - nb.barPos) / Math.max(dtSec, 0.001);
    if (vel > 3.5 + 0.08 / Math.max(dtSec, 0.001)) {
      return reject('bar-velocity', `velocidade da barra ${vel.toFixed(2)}/s`);
    }
  }
  if (last && seq > last.seq + 1) {
    ticket.seqGaps = (ticket.seqGaps || 0) + 1;
    metricInc('seqGaps');
  }
  if (prev && elapsed - prev.elapsedMs > 700 && seq === prev.seq + 1) {
    ticket.gapDetected = true;
    if (!ticket._gapAudited) {
      ticket._gapAudited = true;
      audit('warn', 'catch-progress-stream-gap', acc.id, conn.player.pid,
        `gap ${elapsed - prev.elapsedMs}ms em ${ticket.ticketId}`);
    }
  }
  // desafio dinâmico: eco válido registrado; id desconhecido recusa
  let challengeId = null;
  if (msg.challengeId !== undefined && msg.challengeId !== null &&
      msg.challengeId !== '') {
    challengeId = String(msg.challengeId);
    const cp = (session.checkpoints || []).find(c => c.id === challengeId);
    if (!cp) {
      return reject('challenge-unknown',
        'challengeId não pertence a esta sessão');
    }
    ticket.challengeEchoes = ticket.challengeEchoes || {};
    if (!ticket.challengeEchoes[challengeId]) {
      ticket.challengeEchoes[challengeId] = {
        seq, elapsedMs: elapsed, receivedAt: tNow,
        late: elapsed > cp.echoByElapsedMs + 1500 };
    }
  }
  if (samples.length >= 2000) return reject('too-many-samples', 'teto de amostras');
  bucket.tokens -= 1;
  samples.splice(insertAt, 0, { seq, elapsedMs: elapsed, barPos,
    receivedAt: tNow, challengeId });
  ticket.lastProgressAt = tNow;
  ticket.disconnectedAt = null;
  metricInc('samplesAccepted');
  if (ticket.state === 'created') {
    setTicketState(ticket, 'session_started', 'first-sample');
    setTicketState(ticket, 'active', 'streaming');
  } else if (ticket.state === 'incomplete' ||
             ticket.state === 'session_started') {
    setTicketState(ticket, 'active', 'progress-resumed');
  }
  pushCatchWindow(ticket, false);
  return respond(true, null, undefined,
    { seq, accepted: true, gapFill: !!next });
}
function handleCatchTicket(conn, msg) {
  const opId = validOpId(msg.opId) ? msg.opId : null;
  const fail = (code, message, extra) => conn.send({
    t: 'catch-ticket-result', opId, ok: false, error: code, message,
    state: (extra && extra.state) || null,
    ticketState: (extra && extra.state) || null,
    reason: code, recoverable: code === 'ticket-active',
    lastSeq: extra && extra.activeTicket ? extra.activeTicket.lastSeq : null,
    nextSeq: extra && extra.activeTicket ? extra.activeTicket.nextSeq : null,
    sessionTimeMs: extra && extra.activeTicket
      ? extra.activeTicket.sessionTimeMs : null,
    serverNow: now(), ...(extra || {}) });
  if (!opId) return fail('invalid-op', 'catch-ticket precisa de opId válido.');
  const acc = getAccount(conn);
  if (!acc) return fail('not-authenticated', 'catch-ticket exige conta autenticada.');
  const replay = opReplay(acc.id, opId);
  if (replay) {
    const existing = replay.ticketId ? catchTickets.get(replay.ticketId) : null;
    if (existing) expireTicketIfDue(existing, now());
    return conn.send({ ...replay, replayed: true,
      state: existing ? existing.state : replay.state,
      resume: existing ? ticketResume(existing) : replay.resume });
  }
  if (econLocked) return fail('economy-locked', 'Economia travada (fail-closed).');
  const profile = getProfile(conn);
  if (!profile) return fail('no-profile', 'Sem perfil neste slot (profile-auto-sync primeiro).');
  if (!checkSeq(acc, msg)) return fail('stale-seq', 'seq velho/repetido (anti-replay).');
  const p = conn.player, t = now();
  if (!rateOk(p.rate.catchTicket || (p.rate.catchTicket = []),
      envNum('OO_TICKET_PER_MINUTE', 30), 60000, t)) {
    return fail('rate-limited', 'Mordidas demais seguidas; aguarde.');
  }
  const existingId = activeTicketByAccount.get(acc.id);
  if (existingId) {
    const existing = catchTickets.get(existingId);
    if (existing) {
      expireTicketIfDue(existing, t);
      // incompleto velho/desconectado há >30s sem progresso: o pedido novo
      // abandona o antigo (cancelado, sem recompensa) em vez de travar
      const staleIncomplete = existing.state === 'incomplete' &&
        existing.disconnectedAt && t - existing.disconnectedAt > 30000 &&
        (!existing.lastProgressAt || t - existing.lastProgressAt > 30000);
      if (staleIncomplete) {
        existing.outcome = 'cancelled';
        setTicketState(existing, 'cancel_pending', 'stale-incomplete');
        setTicketState(existing, 'cancelled', 'stale-incomplete');
        audit('warn', 'catch-ticket-stale-cancelled', acc.id, p.pid,
          existing.ticketId);
      }
    }
    if (existing && TICKET_ACTIVE_STATES.has(existing.state)) {
      // v18.4.3: minigame encerrado + claim enviado = confirmação em
      // SEGUNDO PLANO. O jogador já pode arremessar de novo; o ticket
      // anterior continua decidível pelo claim/status (idempotente,
      // um peixe por ticket) sem travar a vara.
      const background = existing.state === 'claim_pending'
        || (existing.state === 'incomplete' && existing.claimAttempted === true);
      const pendingCount = [...catchTickets.values()].filter(x =>
        x.accountId === acc.id && x.slotId === conn.slotId
        && (x.state === 'claim_pending'
          || (x.state === 'incomplete' && x.claimAttempted === true))).length;
      if (!background || pendingCount >= 8) {
        // duas capturas simultâneas na mesma conta: a segunda é recusada
        // com o estado/resume da ativa (retomar ou catch-cancel)
        return fail('ticket-active',
          'Já há uma pescaria em andamento nesta conta (1 ticket ativo). ' +
          'Retome com catch-status ou cancele com catch-cancel.',
          { state: existing.state, activeTicket: ticketView(existing, false) });
      }
      audit('info', 'catch-ticket-background-confirm', acc.id, p.pid,
        existing.ticketId + ' state=' + existing.state);
    }
    if (activeTicketByAccount.get(acc.id) === existingId) {
      activeTicketByAccount.delete(acc.id);
    }
  }
  const rodId = typeof msg.rodId === 'string' && msg.rodId ? msg.rodId : profile.equippedRod;
  if (!CAT.rods[rodId] || !profile.ownedRods.includes(rodId)) {
    audit('warn', 'ticket-rod-not-owned', acc.id, p.pid, rodId);
    return fail('rod-not-owned', 'Vara não possuída neste perfil.');
  }
  let baitId = typeof msg.baitId === 'string' ? msg.baitId : (profile.equippedBait || '');
  // isca reservada pelas confirmações em segundo plano (consumo no claim):
  // sem isso, 1 isca renderia 2 pescarias enquanto o ack não chega.
  const baitReserved = baitId ? [...catchTickets.values()].filter(x =>
    x.accountId === acc.id && x.slotId === conn.slotId && x.baitId === baitId
    && (x.state === 'claim_pending'
      || (x.state === 'incomplete' && x.claimAttempted === true))).length : 0;
  // v18.4.4: isca sem estoque livre (reservada pela confirmação anterior
  // no recast rápido, ou estoque velho no cliente) NÃO perde o peixe:
  // a pescaria segue sem isca, sem bônus — 1 isca nunca rende 2, e a
  // fisgada nunca morre por causa da confirmação em segundo plano.
  let baitDowngraded = false;
  if (baitId && (!CAT.baits[baitId] ||
      stackAvailable(profile, tradeHoldsFor(acc.id, conn.slotId), 'bait', baitId)
        - baitReserved < 1)) {
    audit('info', 'ticket-bait-downgraded', acc.id, p.pid,
      baitId + ' reserved=' + baitReserved);
    baitId = '';
    baitDowngraded = true;
  }
  const profileEnchant = profile.rodEnchants[rodId] || '';
  const enchantId = typeof msg.enchantId === 'string' ? msg.enchantId : profileEnchant;
  if (enchantId !== profileEnchant) {
    audit('warn', 'ticket-enchant-mismatch', acc.id, p.pid, enchantId);
    return fail('enchant-mismatch', 'Encantamento não bate com o da vara no perfil.');
  }
  if (!p.hasState) {
    audit('warn', 'ticket-no-presence', acc.id, p.pid, '');
    return fail('no-presence',
      'Envie sua posição (state) antes de pescar: a boia é conferida contra a presença do servidor.');
  }
  // coordenadas declaradas do jogador são ignoradas; se contradizem a
  // presença validada, é tentativa de posição falsa
  if (Number.isFinite(Number(msg.x)) && Number.isFinite(Number(msg.y)) &&
      (msg.x !== undefined) && (msg.y !== undefined) &&
      Math.hypot(Number(msg.x) - p.x, Number(msg.y) - p.y) > 350) {
    audit('warn', 'ticket-false-position', acc.id, p.pid,
      `declarado ${msg.x},${msg.y} presenca ${Math.round(p.x)},${Math.round(p.y)}`);
    return fail('false-position',
      'Posição declarada não bate com a presença validada pelo servidor.');
  }
  const bobber = cleanBobber(msg.bobber, p.x, p.y);
  if (!bobber) {
    audit('warn', 'ticket-false-bobber', acc.id, p.pid, JSON.stringify(msg.bobber));
    return fail('invalid-bobber',
      'bobber [x,y] inválida ou longe demais da presença validada (alcance do arremesso + folga).');
  }
  const vertigo = msg.vertigo === true || msg.vertigo === 1;
  if (p.hasState && vertigo !== (p.vertigo === 1)) {
    return fail('vertigo-mismatch', 'Flag vertigo não bate com a presença validada.');
  }
  if (vertigo && profile.level < 65) {
    return fail('level-required', 'Vertigo exige nível 65.');
  }
  if (!vertigo) {
    for (const a of ANCHORS) {
      if (Math.hypot(bobber[0] - a.x, bobber[1] - a.y) <= a.radius * 1.48) {
        const req = CAT.regions[a.id] ? CAT.regions[a.id].req : 1;
        if (profile.level < req) {
          return fail('region-locked', `Essa região exige nível ${req}.`);
        }
        break;
      }
    }
  }
  if (msg.companionId && msg.companionId !== profile.companions.active) {
    audit('info', 'ticket-companion-mismatch', acc.id, p.pid, String(msg.companionId));
  }
  // regeneração de HP aproximada (0,5/s) p/ Sacrificial
  if (profile._hpAt) {
    profile.playerHp = clamp(profile.playerHp +
      Math.floor((t - profile._hpAt) / 2000), 0, 100);
  }
  profile._hpAt = t;
  const roll = rollCatch(conn, profile, { rodId, baitId, enchantId, bobber, vertigo });
  if (roll.hpSacrifice) profile.playerHp = Math.max(10, profile.playerHp - roll.hpSacrifice);
  const ticket = { ticketId: newId('ticket_', 12), accountId: acc.id,
    slotId: conn.slotId, pid: p.pid, roomId: conn.room.id, opId,
    rodId, baitId, enchantId, bobber, vertigo,
    fishId: roll.fish.id, fishName: roll.fish.name, rarity: roll.fish.rarity,
    region: roll.regionId, mutation: roll.mutation, weightKg: roll.weightKg,
    maxKg: roll.maxKg, lineBreak: roll.lineBreak,
    oceanEv: roll.oceanEv, inGhostPool: roll.inGhostPool,
    passive: roll.passive, aurora: conn.room.aurora,
    createdAt: t, expiresAt: t + envNum('OO_TICKET_TTL_SEC', 120) * 1000,
    used: false, state: 'created', outcome: null, stateChangedAt: t,
    stateReason: null, stateHistory: [{ from: null, to: 'created', at: t,
      reason: null }],
    eventId: newId('catch_', 12),
    terminalAt: null, lastProgressAt: null, disconnectedAt: null,
    revealedUntilMs: 0, lastChallengeSentId: null, challengeEchoes: {},
    challengeForgivenBeforeMs: 0, gapDetected: false };
  ticket.session = makeCatchSession(ticket.ticketId, roll, rodId, t,
    ticket.expiresAt, { weather: conn.room.weather, enchantId });
  ticket.samples = [];
  ticket.invalidSamples = 0;
  catchTickets.set(ticket.ticketId, ticket);
  activeTicketByAccount.set(acc.id, ticket.ticketId);
  const shape = (CAT.fishExtra[roll.fish.id] || [])[4] || 'dart';
  metricInc('ticketsCreated');
  const resume = ticketResume(ticket);
  const response = { t: 'catch-ticket-result', opId, ok: true,
    ticketId: ticket.ticketId, state: ticket.state,
    ticketState: ticket.state, eventId: ticket.eventId,
    lastSeq: resume.lastSeq, nextSeq: resume.nextSeq,
    sessionTimeMs: resume.sessionTimeMs, reason: null, recoverable: true,
    rarity: ticket.rarity, shape, baitId, baitDowngraded,
    preview: catchPreview(ticket),
    lineBreak: ticket.lineBreak, expiresAt: ticket.expiresAt,
    session: publicCatchSession(ticket, 0),
    resume, serverNow: now(),
    region: ticket.region, wormholeRegion: roll.wormholeRegion || undefined };
  ticket.lastChallengeSentId = response.session.challenge
    ? response.session.challenge.id : null;
  opStore(acc.id, opId, response);
  conn.send(response);
  saveStateSoon('catch-ticket'); // persiste logo após responder
}
function advanceContractsCatch(profile, fish, mutation, copies, regionId) {
  const dc = ensureDailyContracts(profile);
  for (const c of dc.items) {
    if (c.claimed || c.prog >= c.target) continue;
    let inc = 0;
    if (c.type === 'catch_any') inc = copies;
    else if (c.type === 'catch_rarity' &&
        RARITY_RANK[fish.rarity] >= RARITY_RANK[c.rarity]) inc = copies;
    else if (c.type === 'catch_region' && fish.region === c.regionId) inc = copies;
    else if (c.type === 'catch_species' && fish.id === c.fishId) inc = copies;
    else if (c.type === 'catch_mutation' && mutation.id !== 'none') inc = copies;
    if (inc) c.prog = Math.min(c.target, c.prog + inc);
  }
}
function advanceQuestsCatch(profile, fish, mutation, vertigo) {
  const q = profile.quests;
  const set = (id, prog) => {
    const cur = q[id] || { prog: 0, done: false };
    if (!cur.done) cur.prog = Math.min(CAT.quests[id].target, prog);
    q[id] = cur;
  };
  const get = id => (q[id] ? q[id].prog : 0);
  set('q1', get('q1') + 1);
  set('q2', profile.unlockedRegions.length);
  if (RARITY_RANK[fish.rarity] >= RARITY_RANK.Raro) set('q3', get('q3') + 1);
  set('q4', Object.keys(profile.bestiary).length);
  if (mutation.id !== 'none') set('q5', 1);
  if (RARITY_RANK[fish.rarity] >= RARITY_RANK.Lendario) set('q6', 1);
  if (vertigo || fish.region === 'vertigo') {
    const discovered = SPECIES.filter(s => s.region === 'vertigo' &&
      profile.bestiary[s.id] && profile.bestiary[s.id].count > 0).length;
    set('vq2', 1);
    set('vq4', get('vq4') + 1);
    if (RARITY_RANK[fish.rarity] >= RARITY_RANK.Raro) set('vq5', get('vq5') + 1);
    set('vq6', discovered);
    if (RARITY_RANK[fish.rarity] >= RARITY_RANK.Lendario) set('vq7', 1);
    set('vq8', discovered);
  }
}
function handleCatchClaim(conn, msg) {
  const opId = validOpId(msg.opId) ? msg.opId : null;
  const fail = (code, message, ticket, extra) => {
    const resume = ticket ? ticketResume(ticket) : null;
    return conn.send({
      t: 'catch-result', opId, ok: false, error: code, message,
      ticketId: msg.ticketId || null,
      state: ticket ? ticket.state : 'unknown',
      ticketState: ticket ? ticket.state : 'unknown',
      outcome: ticket ? ticket.outcome || null : null,
      eventId: ticket ? ticket.eventId || null : null,
      lastSeq: resume ? resume.lastSeq : null,
      nextSeq: resume ? resume.nextSeq : null,
      sessionTimeMs: resume ? resume.sessionTimeMs : null,
      reason: code, recoverable: resume ? resume.recoverable : false,
      resume, serverNow: now(),
      profile: profileView(getProfile(conn)),
      rev: getProfile(conn) ? getProfile(conn).rev : 0, ...(extra || {}) });
  };
  if (!opId) return fail('invalid-op', 'catch-claim precisa de opId válido.', null);
  const acc = getAccount(conn);
  if (!acc) return fail('not-authenticated', 'catch-claim exige conta autenticada.', null);
  const replay = opReplay(acc.id, opId);
  if (replay) {
    const profile = getProfile(conn);
    return conn.send({ ...replay, replayed: true, profile: profileView(profile),
      rev: profile ? profile.rev : replay.rev });
  }
  if (econLocked) return fail('economy-locked', 'Economia travada (fail-closed).', null);
  const profile = getProfile(conn);
  if (!profile) return fail('no-profile', 'Sem perfil neste slot.', null);
  if (!checkSeq(acc, msg)) return fail('stale-seq', 'seq velho/repetido (anti-replay).', null);
  const ticket = catchTickets.get(msg.ticketId);
  if (!ticket || ticket.accountId !== acc.id || ticket.slotId !== conn.slotId) {
    audit('warn', 'catch-claim-bad-ticket', acc.id, conn.player.pid, String(msg.ticketId));
    return fail('ticket-invalid', 'Ticket inexistente ou de outra conta/slot.', null);
  }
  const t = now();
  expireTicketIfDue(ticket, t);
  if (ticket.state === 'expired') {
    return fail('ticket-expired', 'Ticket/sessão expirou; sem recompensa, pesque de novo.', ticket);
  }
  if (!TICKET_ACTIVE_STATES.has(ticket.state)) {
    return fail('ticket-used',
      'Ticket já finalizado (' + ticket.state + '); uso único, sem 2ª recompensa.',
      ticket);
  }
  if (ticket.state === 'claim_pending' || ticket.state === 'cancel_pending') {
    return fail(ticket.state.replace('_', '-'),
      'Finalização/cancelamento já em andamento.', ticket);
  }
  // outcome/perfect/escaped/line-break do cliente são IGNORADOS (auditoria).
  // Quem decide: replay do servidor (captura/fuga/perfect) ou o line-break
  // pré-determinado pelo peso no sorteio do servidor.
  if (msg.outcome !== undefined || msg.perfect !== undefined ||
      msg.escaped !== undefined || msg.lineBreak !== undefined) {
    audit('warn', 'catch-claim-client-outcome-ignored', acc.id,
      conn.player.pid, JSON.stringify({ outcome: msg.outcome,
        perfect: msg.perfect }).slice(0, 80));
  }
  const session = ticket.session;
  if (!session || !SPECIES_BY_ID.get(ticket.fishId) ||
      !ticket.mutation || !Number.isFinite(ticket.weightKg) ||
      !Number.isFinite(ticket.maxKg)) {
    audit('high', 'catch-claim-corrupt-ticket', acc.id, conn.player.pid,
      ticket.ticketId);
    return fail('ticket-invalid', 'Ticket corrompido/sem sessão.', ticket);
  }
  const serverElapsed = t - session.startedAt;
  ticket.claimAttempted = true; // v18.4.3: minigame encerrado, fundo ok
  setTicketState(ticket, 'claim_pending', 'claim');
  const incomplete = (reason, progress, extra) => {
    // Recuperável de verdade: estado incomplete + resume p/ continuar o
    // stream/reenviar amostras e finalizar de novo até expirar/cancelar.
    setTicketState(ticket, 'incomplete', reason);
    audit('warn', 'catch-incomplete', acc.id, conn.player.pid,
      `${reason} elapsed=${serverElapsed} min=${session.minDurationMs} progress=${progress}`);
    const resume = ticketResume(ticket);
    return conn.send({ t: 'catch-result', opId, ok: false,
      error: 'catch-incomplete', reason, progress, recoverable: true,
      ticketId: ticket.ticketId, state: ticket.state,
      ticketState: ticket.state, eventId: ticket.eventId,
      lastSeq: resume.lastSeq, nextSeq: resume.nextSeq,
      sessionTimeMs: resume.sessionTimeMs, resume, serverNow: now(),
      message: 'Pescaria ainda não terminou no replay do servidor ' +
        '(continue o minigame, transmita catch-progress e finalize de novo; ' +
        'ou cancele com catch-cancel).',
      profile: profileView(profile), rev: profile.rev, ...(extra || {}) });
  };
  const rejected = (reason, progress, extra) => {
    // Não-recuperável (gap de pausa com seq contígua, início tardio,
    // desafio perdido sem amostras faltando): terminal DETERMINÍSTICO,
    // sem loop de incompleto, sem recompensa/isca/durabilidade.
    ticket.outcome = 'rejected';
    setTicketState(ticket, 'rejected', reason);
    audit('warn', 'catch-rejected', acc.id, conn.player.pid,
      `${ticket.ticketId} ${reason} progress=${progress}`);
    const resume = ticketResume(ticket);
    const response = { t: 'catch-result', opId, ok: false,
      error: 'catch-rejected', reason, progress, recoverable: false,
      outcome: 'rejected', fish: null, perfect: false,
      ticketId: ticket.ticketId, state: ticket.state,
      ticketState: ticket.state, eventId: ticket.eventId,
      lastSeq: resume.lastSeq, nextSeq: resume.nextSeq,
      sessionTimeMs: resume.sessionTimeMs, resume, serverNow: now(),
      message: 'Sessão de pesca inválida (' + reason + '): ticket encerrado ' +
        'sem recompensa. Pesque de novo.',
      profile: profileView(profile), rev: profile.rev, ...(extra || {}) };
    opStore(acc.id, opId, response);
    conn.send(response);
    saveStateSoon('catch-rejected');
    return;
  };
  let outcome, replayResult;
  if (ticket.lineBreak) {
    // CORREÇÃO v18.1.1: line-break é pré-determinado pelo peso sorteado no
    // servidor e o cliente reivindica na hora, sem minigame/stream. Não
    // exigir minDurationMs nem amostras (era incompatível e travava o
    // ticket); só um mínimo anti-spam e autenticidade do ticket. O
    // resultado é FORÇADO line-break: nunca vira captura.
    if (serverElapsed < CFG.lineBreakMinMs) {
      return incomplete('line-break-too-early', null,
        { retryAfterMs: CFG.lineBreakMinMs - serverElapsed });
    }
    outcome = 'line-break';
    replayResult = { outcome: 'line-break', perfect: false, progress: null,
      durationMs: serverElapsed, reason: 'predetermined-weight' };
  } else {
    replayResult = replayCatchSession(session, ticket.samples || []);
    ticket.lastReplayProgress = replayResult.progress;
    // v18.4.1: duração mínima pelo tempo CONFIRMADO do minigame (última
    // amostra), não pelo relógio de parede do ticket (intro+latência).
    const confirmedMs = ticketLastSample(ticket)
      ? ticketLastSample(ticket).elapsedMs : 0;
    if (confirmedMs < session.minDurationMs &&
        replayResult.outcome !== 'escaped' &&
        replayResult.reason !== 'challenge-missing') {
      // ainda pode estar no minigame: incompleto curto e recuperável
      return incomplete('min-duration', replayResult.progress,
        { retryAfterMs: Math.max(50, session.minDurationMs - confirmedMs),
          replay: replayResult });
    }
    const analysis = analyzeCatchSamples(ticket);
    replayResult.antiCheat = analysis;
    if (analysis.flags.length) {
      audit('warn', 'catch-anticheat-flags', acc.id, conn.player.pid,
        ticket.ticketId + ' ' + analysis.flags.join(','));
    }
    if (replayResult.outcome === 'incomplete') {
      if (replayResult.recoverable === false) {
        return rejected(replayResult.reason, replayResult.progress,
          { antiCheat: analysis, replay: replayResult });
      }
      // v18.4.1: stream completo e duração cumprida, mas o replay não
      // chegou a 98,5% = fuga terminal determinística. Nunca devolve
      // incompleto p/ o cliente reabrir o minigame com % herdada.
      if (replayResult.reason === 'progress-incomplete' &&
          replayResult.streamComplete !== false) {
        replayResult.outcome = 'escaped';
        replayResult.reason = 'progress-incomplete';
      } else {
        return incomplete(replayResult.reason, replayResult.progress,
          { antiCheat: analysis, replay: replayResult });
      }
    }
    if (analysis.missingChallenges.length) {
      // recuperável só se há amostras faltando que possam trazer o eco
      const canResend = analysis.gaps.some(g => g.missingSeqs > 0);
      if (!canResend) {
        return rejected('challenge-missing', replayResult.progress,
          { antiCheat: analysis, replay: replayResult });
      }
      return incomplete('challenge-missing', replayResult.progress,
        { antiCheat: analysis, replay: replayResult });
    }
    outcome = replayResult.outcome;
  }
  ticket.outcome = outcome;
  setTicketState(ticket, outcome === 'caught' ? 'caught'
    : outcome === 'escaped' ? 'escaped' : 'line_break', outcome);
  const ench = ticket.enchantId ? CAT.enchants[ticket.enchantId] : null;
  // durabilidade cai em captura/fuga/linha arrebentada (regra do cliente)
  const durMax = 100 + ((ench && ench.durabilityAdd) || 0);
  const durCur = profile.rodDurability[ticket.rodId] === undefined
    ? durMax : profile.rodDurability[ticket.rodId];
  profile.rodDurability[ticket.rodId] = Math.max(0, durCur - 1);
  if (outcome !== 'caught' || ticket.lineBreak) {
    // fuga consome isca; linha arrebentada por peso NÃO consome (cliente);
    // Momentum zera em fuga/linha arrebentada (regra do cliente).
    if (outcome === 'escaped') consumeTicketBait(profile, ticket, ench);
    profile.momentumStacks = 0;
    profile.rev++;
    ledgerAppend(acc.id, conn.slotId, opId, 'catch-' + (ticket.lineBreak ? 'line-break' : outcome),
      {}, { fishId: ticket.fishId, eventId: ticket.eventId });
    const resume = ticketResume(ticket);
    const response = { t: 'catch-result', opId, ok: true,
      ticketId: ticket.ticketId, state: ticket.state,
      ticketState: ticket.state, eventId: ticket.eventId,
      lastSeq: resume.lastSeq, nextSeq: resume.nextSeq,
      sessionTimeMs: resume.sessionTimeMs,
      reason: replayResult.reason || null, recoverable: false,
      resume, serverNow: now(),
      outcome: ticket.lineBreak ? 'line-break' : outcome, fish: null,
      perfect: false, replay: replayResult,
      profile: profileView(profile), rev: profile.rev };
    opStore(acc.id, opId, response);
    conn.send(response);
    saveStateSoon('catch-claim');
    return;
  }
  const sp = SPECIES_BY_ID.get(ticket.fishId);
  const mut = ticket.mutation;
  const perfect = replayResult.perfect === true; // replay, nunca o cliente
  const weight = sp.id === 'relic_encantada' ? RELIC_FIXED_KG
    : Math.round(Math.min(ticket.weightKg, ticket.maxKg) * 100) / 100;
  const dupChance = Math.min(0.75,
    (ench ? ench.dupAdd : 0) + (ticket.passive.duplicateAdd || 0));
  const copies = sp.id === 'relic_encantada' ? 1 : (Math.random() < dupChance ? 2 : 1);
  const seenUids = new Set(profile.fishBag.map(f => f.uid));
  const minted = [];
  for (let i = 0; i < copies; i++) {
    const value = canonicalFishValue(sp, mut, weight,
      ticket.passive.coinMult || 1, ticket.passive.specialValueMult || 1);
    const fish = { uid: newId('fish_', 8), fishId: sp.id, name: sp.name,
      rarity: sp.rarity, mutation: mut.id, mutationName: mut.name,
      weight, value, region: ticket.region,
      shape: (CAT.fishExtra[sp.id] || [])[4] || 'dart', fav: false };
    while (seenUids.has(fish.uid)) fish.uid = newId('fish_', 8);
    seenUids.add(fish.uid);
    profile.fishBag.push(fish);
    minted.push(fish);
  }
  const prev = profile.bestiary[sp.id] || { count: 0, maxKg: 0, mutations: [] };
  prev.count += copies;
  prev.maxKg = Math.max(prev.maxKg, weight);
  if (!prev.mutations.includes(mut.id)) prev.mutations.push(mut.id);
  profile.bestiary[sp.id] = prev;
  const islandXpMult = Math.pow(1.2, REGION_XP_IDX[sp.region] || 0);
  const xpPotionMult = 1 + (profile.activePotions.xp &&
    profile.activePotions.xp.until > t ? profile.activePotions.xp.bonus : 0);
  const xpGain = Number((RARITY_XP[sp.rarity] * islandXpMult * (perfect ? 1.25 : 1) *
    (ticket.passive.xpMult || 1) * (ench ? ench.xpMult : 1) * xpPotionMult *
    (profile.companions.active === 'comp_biologa' ? 1.18 : 1)).toFixed(1));
  addXp(profile, xpGain);
  profile.stats.totalCaught += copies;
  if (perfect) profile.stats.perfectCatches++;
  if (ench && ench.special === 'momentum' && perfect) {
    profile.momentumStacks = Math.min(8, (profile.momentumStacks || 0) + 1);
  }
  profile.stats.maxWeight = Math.max(profile.stats.maxWeight, weight);
  if (ticket.vertigo || sp.region === 'vertigo') profile.stats.vertigoCaught += copies;
  if (RARITY_RANK[sp.rarity] > (profile.achStats.rarestRank ?? -1)) {
    profile.achStats.rarestRank = RARITY_RANK[sp.rarity];
  }
  consumeTicketBait(profile, ticket, ench);
  const extras = { materials: {}, map: null, hunt: false };
  const scavMult = ench && ench.special === 'scavenger' ? 3 : 1;
  if (Math.random() < Math.min(1, 0.03 * scavMult)) {
    const rareMats = ['perola', 'coral_arcano', 'fragmento_est'];
    const mid = rareMats[Math.floor(Math.random() * rareMats.length)];
    profile.materials[mid] = (profile.materials[mid] || 0) + 1;
    extras.materials[mid] = (extras.materials[mid] || 0) + 1;
    profile.stats.rareFinds++;
  }
  const huntChance = ticket.enchantId === 'hunter' ? 0.08 : 0.02;
  if (!(profile.huntUntil > t) && Math.random() < huntChance) {
    profile.huntUntil = t + 60000;
    profile.stats.hunts++;
    extras.hunt = true;
  }
  if (profile.companions.active === 'comp_explorador' && Math.random() < 0.08) {
    profile.materials.perola = (profile.materials.perola || 0) + 1;
    extras.materials.perola = (extras.materials.perola || 0) + 1;
    profile.stats.treasuresFound++;
  }
  if (ticket.oceanEv) {
    profile.achStats.eventCatches += copies;
    const fx = ticket.oceanEv.fx;
    if (fx.catchMaterial && Math.random() < fx.catchMaterial.chance) {
      profile.materials[fx.catchMaterial.id] =
        (profile.materials[fx.catchMaterial.id] || 0) + 1;
      extras.materials[fx.catchMaterial.id] =
        (extras.materials[fx.catchMaterial.id] || 0) + 1;
    }
    if (fx.firstCatchMaterial) {
      const key = 'eventFirst:' + ticket.oceanEv.wid;
      if (!profile.progressFlags[key]) {
        profile.progressFlags[key] = 1;
        profile.materials[fx.firstCatchMaterial] =
          (profile.materials[fx.firstCatchMaterial] || 0) + 1;
        extras.materials[fx.firstCatchMaterial] =
          (extras.materials[fx.firstCatchMaterial] || 0) + 1;
      }
    }
  }
  const matChance = ticket.rodId === 'mare_faminta' ? 0.12 : 0.06;
  if (Math.random() < matChance) {
    const table = CAT.regionDrops[ticket.vertigo ? 'vertigo' : sp.region] ||
      CAT.regionDrops.ocean;
    if (table) {
      const totalW = table.reduce((a, x) => a + x[1], 0);
      let roll = Math.random() * totalW, mid = table[0][0];
      for (const [id2, w] of table) { roll -= w; if (roll <= 0) { mid = id2; break; } }
      profile.materials[mid] = (profile.materials[mid] || 0) + 1;
      extras.materials[mid] = (extras.materials[mid] || 0) + 1;
    }
  }
  if (Math.random() < 1 / 200) { // mapa do tesouro: 1/200 por captura
    const regionIds = Object.keys(CAT.regions);
    const regionId = regionIds[Math.floor(Math.random() * regionIds.length)];
    const anchor = CAT.regions[regionId];
    const ang = Math.random() * Math.PI * 2;
    const map = { uid: newId('map_', 8), state: 'sealed',
      x: Math.round(anchor.x + Math.cos(ang) * (anchor.radius + 260)),
      y: Math.round(anchor.y + Math.sin(ang) * (anchor.radius + 260)),
      regionId, tier: 1 + Math.floor(Math.random() * 5),
      seed: Math.floor(Math.random() * 1e9) };
    profile.treasureMaps.push(map);
    extras.map = map;
  }
  advanceQuestsCatch(profile, sp, mut, ticket.vertigo);
  advanceContractsCatch(profile, sp, mut, copies, ticket.region);
  { // contrato semanal: 40 capturas validadas (mesma chave do cliente, UTC)
    const d = new Date(t);
    const week = `${d.getUTCFullYear()}-W${Math.ceil((((d - new Date(Date.UTC(d.getUTCFullYear(), 0, 1))) / 86400000) + 1) / 7)}`;
    const wk = profile.progressFlags.weekly;
    if (!wk || wk.week !== week) profile.progressFlags.weekly = { week, prog: copies, claimed: false };
    else if (!wk.claimed) wk.prog = Math.min(40, (wk.prog || 0) + copies);
  }
  profile.rev++;
  ledgerAppend(acc.id, conn.slotId, opId, 'catch', { xp: xpGain },
    { fishId: sp.id, rarity: sp.rarity, copies, mutation: mut.id,
      eventId: ticket.eventId, weight });
  // meta coletiva + broadcast (mesmo formato do evento catch legado)
  const room = conn.room;
  room.goal.catches += copies;
  const part = room.goal.parts.get(conn.player.pid) ||
    { pid: conn.player.pid, n: conn.player.name || 'Pescador', c: 0 };
  part.n = conn.player.name || part.n; part.c += copies;
  room.goal.parts.set(conn.player.pid, part);
  room.broadcast({ t: 'event', kind: 'catch',
    eid: ticket.eventId, eventId: ticket.eventId,
    from: conn.player.pid, fromSessionId: conn.player.sessionId,
    name: conn.player.name, serverTs: t, copies, n2: copies, fish: sp.name,
    fishId: sp.id, rarity: sp.rarity, region: sp.region,
    mut: mut.id === 'none' ? '' : mut.name, kg: weight, weight,
    value: minted[0].value, x: ticket.bobber[0], y: ticket.bobber[1],
    v: ticket.vertigo ? 1 : 0 }, conn.player.pid);
  room.broadcastGoal();
  onValidatedCatch(conn, profile, sp, mut, copies, weight, ticket);
  // v18.4.2: desfecho guardado no ticket p/ catch-status recuperar um
  // ack perdido (perda de pacote/reconexão) sem perder a recompensa nem
  // duplicar: status terminal devolve peixe/cópias/XP + perfil atual.
  ticket.resultFish = minted[0];
  ticket.resultCopies = copies;
  ticket.resultXpGain = xpGain;
  const resume = ticketResume(ticket);
  const response = { t: 'catch-result', opId, ok: true, outcome: 'caught',
    ticketId: ticket.ticketId, state: ticket.state,
    ticketState: ticket.state, eventId: ticket.eventId,
    lastSeq: resume.lastSeq, nextSeq: resume.nextSeq,
    sessionTimeMs: resume.sessionTimeMs, reason: null, recoverable: false,
    resume, serverNow: now(),
    fish: minted[0], fishes: minted, copies, xpGain, perfect, extras,
    replay: replayResult,
    huntUntil: profile.huntUntil, profile: profileView(profile), rev: profile.rev };
  opStore(acc.id, opId, response);
  conn.send(response);
  saveStateSoon('catch-claim');
}

// v18.1.1 catch-cancel: cancela o ticket ativo sem recompensa (isca e
// durabilidade intactas). Idempotente: repetir no mesmo ticket devolve o
// mesmo estado cancelled; ticket já completed/expired não muda.
function handleCatchCancel(conn, msg) {
  const opId = validOpId(msg.opId) ? msg.opId : null;
  const acc = getAccount(conn);
  const fail = (code, message, ticket) => {
    const resume = ticket ? ticketResume(ticket) : null;
    return conn.send({
      t: 'catch-cancel-result', opId, ok: false, error: code, message,
      ticketId: msg.ticketId || null,
      state: ticket ? ticket.state : 'unknown',
      ticketState: ticket ? ticket.state : 'unknown',
      outcome: ticket ? ticket.outcome || null : null,
      eventId: ticket ? ticket.eventId || null : null,
      lastSeq: resume ? resume.lastSeq : null,
      nextSeq: resume ? resume.nextSeq : null,
      sessionTimeMs: resume ? resume.sessionTimeMs : null,
      reason: code, recoverable: resume ? resume.recoverable : false,
      resume, serverNow: now() });
  };
  if (!acc) return fail('not-authenticated',
    'catch-cancel exige conta autenticada.', null);
  if (opId) {
    const replay = opReplay(acc.id, opId);
    if (replay) return conn.send({ ...replay, replayed: true });
  }
  const ticket = catchTickets.get(msg.ticketId);
  if (!ticket || ticket.accountId !== acc.id || ticket.slotId !== conn.slotId) {
    audit('warn', 'catch-cancel-bad-ticket', acc.id, conn.player.pid,
      String(msg.ticketId));
    return fail('ticket-invalid',
      'Ticket inexistente ou de outra conta/slot.', null);
  }
  expireTicketIfDue(ticket, now());
  if (ticket.state === 'cancelled') {
    const resume = ticketResume(ticket);
    const result = { t: 'catch-cancel-result', opId, ok: true,
      ticketId: ticket.ticketId, state: 'cancelled',
      ticketState: 'cancelled', eventId: ticket.eventId,
      lastSeq: resume.lastSeq, nextSeq: resume.nextSeq,
      sessionTimeMs: resume.sessionTimeMs, reason: null, recoverable: false,
      alreadyCancelled: true, outcome: 'cancelled',
      resume, serverNow: now() };
    if (opId) opStore(acc.id, opId, result);
    conn.send(result);
    saveStateSoon('catch-cancel');
    return;
  }
  if (!TICKET_ACTIVE_STATES.has(ticket.state)) {
    return fail(ticket.state === 'expired' ? 'ticket-expired' : 'ticket-used',
      'Ticket já finalizado (' + ticket.state + '); nada a cancelar.', ticket);
  }
  if (ticket.state === 'claim_pending') {
    return fail('claim-pending', 'Finalização em andamento; não cancela.', ticket);
  }
  ticket.outcome = 'cancelled';
  setTicketState(ticket, 'cancel_pending',
    String(msg.reason || 'client-cancel').slice(0, 64));
  setTicketState(ticket, 'cancelled', 'client-cancel');
  ledgerAppend(acc.id, conn.slotId, opId, 'catch-cancelled', {},
    { ticketId: ticket.ticketId, samples: (ticket.samples || []).length });
  audit('info', 'catch-cancelled', acc.id, conn.player.pid, ticket.ticketId);
  const resume = ticketResume(ticket);
  const result = { t: 'catch-cancel-result', opId, ok: true,
    ticketId: ticket.ticketId, state: 'cancelled',
    ticketState: 'cancelled', eventId: ticket.eventId,
    lastSeq: resume.lastSeq, nextSeq: resume.nextSeq,
    sessionTimeMs: resume.sessionTimeMs, reason: null, recoverable: false,
    alreadyCancelled: false, outcome: 'cancelled',
    resume, serverNow: now() };
  if (opId) opStore(acc.id, opId, result);
  conn.send(result);
  saveStateSoon('catch-cancel');
}
// v18.1.1 catch-status: consulta/recuperação após reconectar. Sem
// ticketId devolve o ticket ativo da conta (ou state null). Com ticketId
// exige posse (conta+slot). Ticket ativo volta com a janela atual da
// agenda + desafio + resume (nextSeq) p/ retomar o minigame.
function handleCatchStatus(conn, msg) {
  const opId = validOpId(msg.opId) ? msg.opId : null;
  const acc = getAccount(conn);
  const fail = (code, message, ticket) => {
    const resume = ticket ? ticketResume(ticket) : null;
    return conn.send({
      t: 'catch-status-result', opId, ok: false, error: code, message,
      ticketId: msg.ticketId || null,
      state: ticket ? ticket.state : 'unknown',
      ticketState: ticket ? ticket.state : 'unknown',
      lastSeq: resume ? resume.lastSeq : null,
      nextSeq: resume ? resume.nextSeq : null,
      sessionTimeMs: resume ? resume.sessionTimeMs : null,
      reason: code, recoverable: resume ? resume.recoverable : false,
      resume, serverNow: now() });
  };
  if (!acc) return fail('not-authenticated',
    'catch-status exige conta autenticada.', null);
  let ticket = null;
  if (msg.ticketId) {
    ticket = catchTickets.get(msg.ticketId);
    if (!ticket || ticket.accountId !== acc.id ||
        ticket.slotId !== conn.slotId) {
      audit('warn', 'catch-status-bad-ticket', acc.id, conn.player.pid,
        String(msg.ticketId));
      return fail('ticket-invalid',
        'Ticket inexistente ou de outra conta/slot.', null);
    }
  } else {
    const activeId = activeTicketByAccount.get(acc.id);
    ticket = activeId ? catchTickets.get(activeId) : null;
    if (ticket && ticket.slotId !== conn.slotId) ticket = null;
    if (!ticket) {
      return conn.send({ t: 'catch-status-result', opId, ok: true,
        ticketId: null, state: null, ticketState: null, active: false,
        lastSeq: null, nextSeq: null, sessionTimeMs: null, reason: null,
        recoverable: false, resume: null, serverNow: now() });
    }
  }
  expireTicketIfDue(ticket, now());
  if (TICKET_ACTIVE_STATES.has(ticket.state) && ticket.disconnectedAt) {
    // checkpoints vencidos durante a queda não punem a reconexão: o
    // desafio atual (na janela devolvida) é o que precisa ser ecoado
    const elapsed = ticketLastSample(ticket)
      ? ticketLastSample(ticket).elapsedMs : 0;
    ticket.challengeForgivenBeforeMs = Math.max(
      ticket.challengeForgivenBeforeMs || 0, elapsed);
    ticket.disconnectedAt = null;
    audit('info', 'catch-status-resume', acc.id, conn.player.pid,
      ticket.ticketId + ' state=' + ticket.state);
  }
  // progresso determinístico do replay até aqui (resume coerente)
  let progress = null;
  if (ticket.session && (ticket.samples || []).length >= 3 &&
      !ticket.lineBreak) {
    progress = replayCatchSession(ticket.session, ticket.samples).progress;
  }
  const terminal = TICKET_TERMINAL_STATES.has(ticket.state);
  const profile = terminal ? getProfile(conn) : null;
  conn.send({ t: 'catch-status-result', opId, ok: true,
    active: TICKET_ACTIVE_STATES.has(ticket.state), progress,
    serverNow: now(), ...ticketView(ticket, true),
    ...(terminal ? { outcome: ticket.outcome || null,
      fish: ticket.resultFish || null,
      copies: ticket.resultCopies || (ticket.outcome === 'caught' ? 1 : 0),
      xpGain: ticket.resultXpGain || 0,
      profile: profile ? profileView(profile) : null,
      rev: profile ? profile.rev : 0 } : {}) });
}
function consumeTicketBait(profile, ticket, ench) {
  if (!ticket.baitId) return;
  if (ench && ench.special === 'scrapper' && Math.random() < 0.60) return;
  if ((profile.baits[ticket.baitId] || 0) > 0) profile.baits[ticket.baitId]--;
  if ((profile.baits[ticket.baitId] || 0) <= 0 &&
      profile.equippedBait === ticket.baitId) profile.equippedBait = '';
}

// ------------------------------------------------------- atividades (Fase 2)
// Torneio/missões/medidor são GLOBAIS (todas as salas, persistidos);
// chefe coop e expedição em grupo são por sala. Recompensa credita direto
// no perfil + pendingClaim p/ ack (offline: fica pendente até voltar).
const TOURNAMENT_POINTS = [1, 2, 4, 8, 15, 30, 60, 120, 250, 500, 800];
function seasonId(t) {
  const d = new Date(t || now());
  return d.getUTCFullYear() + '-' + String(d.getUTCMonth() + 1).padStart(2, '0');
}
function tournamentWindow(t) {
  const durMs = envNum('OO_TOURNAMENT_SEC', 600) * 1000;
  const start = Math.floor(t / durMs) * durMs;
  return { id: 'tour-' + start, startsAt: start, endsAt: start + durMs };
}
function ensureTournament(t) {
  const win = tournamentWindow(t);
  if (!actGlobal.tournament) {
    actGlobal.tournament = { ...win, scores: {}, podium: [] };
  } else if (actGlobal.tournament.id !== win.id) {
    finalizeTournament(actGlobal.tournament);
    actGlobal.tournament = { ...win, scores: {}, podium: [] };
  }
  return actGlobal.tournament;
}
function scoreClass(s) {
  if (s.class) return s.class;
  return s.origin === 'native' ? 'native-verified' : 'migrated-evidence';
}
function scoreEligible(s) {
  return s.competitiveEligible !== false &&
    scoreClass(s) !== 'migrated-unverified';
}
function finalizeTournament(tour) {
  // v18.1.1: migrated-unverified NÃO entra no pódio/temporada/prêmios
  // (quadro separado unverifiedRanking); native-verified e
  // migrated-evidence competem no geral.
  const ranked = Object.entries(tour.scores)
    .map(([accountId, s]) => ({ accountId, ...s }))
    .filter(scoreEligible)
    .sort((a, b) => b.points - a.points || b.bestKg - a.bestKg);
  tour.podium = ranked.slice(0, 3).map((r, i) => ({
    accountId: r.accountId, name: r.name, points: r.points, place: i + 1,
    origin: r.origin === 'native' ? 'native' : 'migrated',
    class: scoreClass(r), competitiveEligible: true }));
  const season = seasonId(tour.startsAt);
  if (!actGlobal.seasonRanks[season]) actGlobal.seasonRanks[season] = {};
  const ranks = actGlobal.seasonRanks[season];
  for (const r of ranked) {
    const rec = ranks[r.accountId] || { name: r.name, points: 0, wins: 0,
      origin: r.origin === 'native' ? 'native' : 'migrated',
      class: scoreClass(r), competitiveEligible: true };
    rec.name = r.name; rec.points += r.points;
    // quem pontuou com perfil migrado não entra no quadro nativo
    if (r.origin !== 'native') rec.origin = 'migrated';
    if (scoreClass(r) !== 'native-verified') rec.class = scoreClass(r);
    ranks[r.accountId] = rec;
  }
  const prizes = [50000, 30000, 15000];
  tour.podium.forEach((p, i) => {
    if (ranks[p.accountId] && i === 0) ranks[p.accountId].wins++;
    const acc = accounts.get(p.accountId);
    const slotId = tour.scores[p.accountId] ? tour.scores[p.accountId].slotId : null;
    if (acc) {
      creditClaim(p.accountId, slotId, 'tournament', tour.id,
        { coins: prizes[i], xp: prizes[i] / 5 }, { place: p.place, points: p.points });
    }
  });
  if (ranked.length) {
    console.log(`[torneio] ${tour.id} encerrado: ${ranked.length} participante(s), ` +
      `pódio ${tour.podium.map(p => p.name).join(', ')}`);
  }
}
function missionsWindow(t) {
  const durMs = envNum('OO_MISSIONS_WINDOW_SEC', 6 * 3600) * 1000;
  const start = Math.floor(t / durMs) * durMs;
  return { id: 'missions-' + start, startsAt: start, endsAt: start + durMs };
}
function ensureMissions(t) {
  const win = missionsWindow(t);
  if (actGlobal.missions && actGlobal.missions.id === win.id) return actGlobal.missions;
  // 3 missões determinísticas por janela (seed = janela)
  let seed = parseInt(sha256(win.id).slice(0, 8), 16);
  const rng = () => { seed = Math.imul(seed ^ (seed >>> 15), 2246822507);
    seed ^= seed >>> 13; return ((seed >>> 0) % 100000) / 100000; };
  const templates = [
    () => ({ type: 'catch_any', target: 60 + Math.floor(rng() * 60), rewardCoins: 20000 }),
    () => ({ type: 'catch_rarity', rarity: 'Raro', target: 15 + Math.floor(rng() * 10), rewardCoins: 30000 }),
    () => ({ type: 'catch_rarity', rarity: 'Epico', target: 3 + Math.floor(rng() * 3), rewardCoins: 50000 }),
    () => ({ type: 'boss_kills', target: 2 + Math.floor(rng() * 2), rewardCoins: 60000 }),
    () => ({ type: 'group_expeditions', target: 3 + Math.floor(rng() * 3), rewardCoins: 40000 }),
    () => ({ type: 'event_catches', target: 20 + Math.floor(rng() * 20), rewardCoins: 35000 }),
    () => ({ type: 'catch_mutation', target: 8 + Math.floor(rng() * 8), rewardCoins: 30000 }),
  ];
  const order = templates.map((_, i) => i);
  for (let i = order.length - 1; i > 0; i--) {
    const j = Math.floor(rng() * (i + 1)); [order[i], order[j]] = [order[j], order[i]];
  }
  const targetDiv = Math.max(1, envNum('OO_MISSIONS_TARGET_DIV', 1)); // só p/ testes
  actGlobal.missions = { ...win, items: order.slice(0, 3).map((ti, i) => {
    const m = templates[ti]();
    return { id: win.id + ':' + i, ...m,
      target: Math.max(1, Math.ceil(m.target / targetDiv)),
      prog: 0, contributors: {}, done: false };
  }) };
  return actGlobal.missions;
}
function missionProgress(type, amount, conn, extra) {
  const missions = ensureMissions(now());
  const acc = getAccount(conn);
  for (const m of missions.items) {
    if (m.done || m.type !== type) continue;
    if (type === 'catch_rarity' && extra &&
        RARITY_RANK[extra.rarity] < RARITY_RANK[m.rarity]) continue;
    m.prog = Math.min(m.target, m.prog + amount);
    if (acc) {
      const c = m.contributors[acc.id] ||
        { amount: 0, name: conn.player.name, slotId: conn.slotId };
      c.amount += amount; c.name = conn.player.name; c.slotId = conn.slotId;
      m.contributors[acc.id] = c;
    }
    if (m.prog >= m.target && !m.done) {
      m.done = true;
      const minShare = Math.max(1, Math.ceil(m.target * 0.05));
      for (const [accountId, c] of Object.entries(m.contributors)) {
        if (c.amount >= minShare) {
          creditClaim(accountId, c.slotId, 'mission', m.id,
            { coins: m.rewardCoins, xp: Math.round(m.rewardCoins / 4) },
            { type: m.type, contribution: c.amount });
        }
      }
      broadcastActStateAll();
    }
  }
}
function meterWindow(t) {
  const durMs = envNum('OO_EVENT_METER_SEC', 2 * 3600) * 1000;
  const start = Math.floor(t / durMs) * durMs;
  return { id: 'meter-' + start, startsAt: start, endsAt: start + durMs };
}
const METER_TIERS = [10, 25, 50, 100];
function ensureMeter(t) {
  const win = meterWindow(t);
  if (!actGlobal.meter || actGlobal.meter.id !== win.id) {
    actGlobal.meter = { ...win, points: 0, contributors: {}, tiersDone: [] };
  }
  return actGlobal.meter;
}
function meterProgress(points, conn) {
  const meter = ensureMeter(now());
  const acc = getAccount(conn);
  meter.points += points;
  if (acc) {
    const c = meter.contributors[acc.id] ||
      { points: 0, name: conn.player.name, slotId: conn.slotId };
    c.points += points; c.name = conn.player.name; c.slotId = conn.slotId;
    meter.contributors[acc.id] = c;
  }
  METER_TIERS.forEach((tier, i) => {
    if (meter.points >= tier && !meter.tiersDone.includes(tier)) {
      meter.tiersDone.push(tier);
      for (const [accountId, c] of Object.entries(meter.contributors)) {
        creditClaim(accountId, c.slotId, 'event-meter', meter.id + ':tier' + tier,
          { coins: (i + 1) * 5000, xp: (i + 1) * 1000 }, { tier });
      }
      broadcastActStateAll();
    }
  });
}
function guildOf(accountId) {
  const acc = accounts.get(accountId);
  return acc && acc.guildId ? guilds.get(acc.guildId) : null;
}
function addGuildPoints(accountId, points) {
  const guild = guildOf(accountId);
  if (!guild || !points) return;
  const season = seasonId();
  guild.seasonPoints[season] = (guild.seasonPoints[season] || 0) + points;
  const member = guild.members[accountId];
  if (member) member.points = (member.points || 0) + points;
}
// Captura validada alimenta torneio/missões/medidor/guilda.
function onValidatedCatch(conn, profile, sp, mut, copies, weight, ticket) {
  const acc = getAccount(conn);
  if (!acc) return;
  const t = now();
  const points = (TOURNAMENT_POINTS[RARITY_RANK[sp.rarity]] || 1) * copies;
  const tour = ensureTournament(t);
  const profClass = (profile.migration && profile.migration.class) ||
    (profile.origin === 'native' ? 'native-verified' : 'migrated-evidence');
  const rec = tour.scores[acc.id] ||
    { name: conn.player.name, points: 0, catches: 0, bestKg: 0, slotId: conn.slotId,
      origin: profile.origin === 'native' ? 'native' : 'migrated',
      class: profClass,
      competitiveEligible: profClass !== 'migrated-unverified' };
  rec.name = conn.player.name; rec.slotId = conn.slotId;
  if (profile.origin !== 'native') rec.origin = 'migrated';
  rec.class = profClass;
  rec.competitiveEligible = profClass !== 'migrated-unverified';
  if (!rec.competitiveEligible) {
    audit('info', 'tournament-unverified-excluded', acc.id, conn.player.pid,
      'captura pontua só no quadro unverifiedRanking até revalidar');
  }
  rec.points += points; rec.catches += copies;
  rec.bestKg = Math.max(rec.bestKg, weight);
  tour.scores[acc.id] = rec;
  missionProgress('catch_any', copies, conn);
  missionProgress('catch_rarity', copies, conn, { rarity: sp.rarity });
  if (mut.id !== 'none') missionProgress('catch_mutation', copies, conn);
  if (ticket.oceanEv) {
    missionProgress('event_catches', copies, conn);
    meterProgress(1 + RARITY_RANK[sp.rarity], conn);
  }
  if (ticket.aurora) meterProgress(1 + RARITY_RANK[sp.rarity], conn);
  addGuildPoints(acc.id, points);
}
function actSummary(room) {
  const t = now();
  const tour = ensureTournament(t);
  const missions = ensureMissions(t);
  const meter = ensureMeter(t);
  const season = seasonId(t);
  const ranks = actGlobal.seasonRanks[season] || {};
  const tourEntry = s => ({ name: s.name, points: s.points,
    catches: s.catches, bestKg: s.bestKg,
    origin: s.origin === 'native' ? 'native' : 'migrated',
    class: scoreClass(s), competitiveEligible: scoreEligible(s) });
  const seasonEntry = s => ({ name: s.name, points: s.points, wins: s.wins,
    origin: s.origin === 'native' ? 'native' : 'migrated',
    class: scoreClass(s), competitiveEligible: scoreEligible(s) });
  const board = (obj, entry, pred) => Object.entries(obj)
    .filter(([, s]) => pred(s)).map(([, s]) => entry(s))
    .sort((a, b) => b.points - a.points).slice(0, 10);
  return {
    tournament: { id: tour.id, endsAt: tour.endsAt,
      // geral competitivo: native-verified + migrated-evidence;
      // migrated-unverified fica SÓ no unverifiedRanking
      ranking: board(tour.scores, tourEntry, scoreEligible),
      nativeRanking: board(tour.scores, tourEntry,
        s => scoreClass(s) === 'native-verified'),
      unverifiedRanking: board(tour.scores, tourEntry,
        s => !scoreEligible(s)),
      podium: tour.podium },
    season: { id: season,
      ranking: board(ranks, seasonEntry, scoreEligible),
      nativeRanking: board(ranks, seasonEntry,
        s => scoreClass(s) === 'native-verified'),
      unverifiedRanking: board(ranks, seasonEntry,
        s => !scoreEligible(s)) },
    missions: { id: missions.id, endsAt: missions.endsAt,
      items: missions.items.map(m => ({ id: m.id, type: m.type, rarity: m.rarity || null,
        target: m.target, prog: m.prog, done: m.done, rewardCoins: m.rewardCoins,
        contributors: Object.keys(m.contributors).length })) },
    eventMeter: { id: meter.id, endsAt: meter.endsAt, points: meter.points,
      tiers: METER_TIERS, tiersDone: meter.tiersDone },
    boss: room && room.actBoss ? bossSnapshot(room.actBoss) : null,
    expeditions: room ? Object.entries(room.actExp || {}).map(([siteId, ex]) => ({
      siteId, checkpoints: Object.entries(ex.checkpoints)
        .map(([cp, list]) => ({ checkpoint: Number(cp), contributors: list.length })),
      contributors: ex.contributors.length, expiresAt: ex.expiresAt })) : [],
    guildRanking: [...guilds.values()]
      .map(g => ({ name: g.name, tag: g.tag, members: Object.keys(g.members).length,
        points: g.seasonPoints[season] || 0 }))
      .sort((a, b) => b.points - a.points).slice(0, 10),
  };
}
function broadcastActState(room) {
  room.broadcast({ t: 'act-state', serverTs: now(), act: actSummary(room) });
}
function broadcastActStateAll() {
  for (const room of rooms.values()) {
    if (room.players.size) broadcastActState(room);
  }
}
function bossSnapshot(boss) {
  return { bossId: boss.bossId, status: boss.status, hp: Math.max(0, Math.round(boss.hp)),
    maxHp: boss.maxHp, x: Math.round(boss.x), y: Math.round(boss.y),
    participants: Object.values(boss.participants).map(p => ({
      pid: p.pid, name: p.name, damage: Math.round(p.damage), shots: p.shots, down: !!p.down })),
    startedAt: boss.startedAt, endsAt: boss.endsAt, cooldownUntil: boss.cooldownUntil || 0 };
}
function handleAct(conn, msg) {
  const kind = typeof msg.kind === 'string' ? msg.kind : '';
  const opId = validOpId(msg.opId) ? msg.opId : null;
  const fail = (code, message) => conn.send({ t: 'act-result', opId, kind,
    ok: false, error: code, message });
  const acc = getAccount(conn);
  if (!acc) return fail('not-authenticated', 'Atividades exigem conta autenticada.');
  if (econLocked) return fail('economy-locked', 'Economia travada (fail-closed).');
  const profile = getProfile(conn);
  if (!profile) return fail('no-profile', 'Sem perfil neste slot (profile-auto-sync primeiro).');
  if (opId) {
    const replay = opReplay(acc.id, opId);
    if (replay) return conn.send({ ...replay, replayed: true });
  }
  if (!checkSeq(acc, msg)) return fail('stale-seq', 'seq velho/repetido (anti-replay).');
  const room = conn.room, p = conn.player, t = now();
  const done = result => {
    const response = { t: 'act-result', opId, kind, ok: true, result,
      act: actSummary(room) };
    if (opId) opStore(acc.id, opId, response);
    conn.send(response);
    broadcastActState(room);
  };
  try {
    switch (kind) {
      case 'boss-join': {
        const bossDef = CAT.bosses[msg.bossId];
        if (!bossDef) throw new EconError('unknown-boss', 'Chefe desconhecido.');
        if (profile.level < bossDef.minLevel) throw new EconError('level-required',
          `Chefe exige nível ${bossDef.minLevel}.`);
        if ((profile.cooldowns['boss:' + msg.bossId] || 0) > t) {
          throw new EconError('cooldown', 'Você está em cooldown desse chefe (15min).');
        }
        if (!nearRegion(conn, bossDef.region, 1200)) {
          throw new EconError('wrong-place', 'Vá até a região do chefe para entrar no lobby.');
        }
        if (room.actBoss && room.actBoss.status === 'fight') {
          throw new EconError('boss-active', 'Já há uma luta de chefe em andamento nesta sala.');
        }
        if (!room.actBoss || room.actBoss.bossId !== msg.bossId ||
            room.actBoss.status === 'done' || room.actBoss.status === 'failed') {
          const anchor = ANCHORS.find(a => a.id === bossDef.region);
          room.actBoss = { bossId: msg.bossId, status: 'lobby', hp: bossDef.maxHp,
            maxHp: bossDef.maxHp, x: anchor.x + anchor.radius + 420, y: anchor.y,
            participants: {}, startedAt: null, endsAt: null, lastAttackAt: 0 };
        }
        room.actBoss.participants[acc.id] = room.actBoss.participants[acc.id] ||
          { accountId: acc.id, slotId: conn.slotId, pid: p.pid, name: p.name,
            damage: 0, shots: 0, lastShotAt: 0, shotIds: {}, down: false };
        room.actBoss.participants[acc.id].pid = p.pid;
        room.actBoss.participants[acc.id].name = p.name;
        return done({ boss: bossSnapshot(room.actBoss) });
      }
      case 'boss-start': {
        const boss = room.actBoss;
        if (!boss || boss.status !== 'lobby') throw new EconError('no-lobby',
          'Nenhum lobby de chefe aberto (boss-join primeiro).');
        if (!boss.participants[acc.id]) throw new EconError('not-participant',
          'Entre no lobby antes de iniciar.');
        const n = Object.keys(boss.participants).length;
        const minPlayers = envNum('OO_BOSS_MIN_PLAYERS', 2);
        if (n < minPlayers) throw new EconError('need-players',
          `Chefe cooperativo precisa de ${minPlayers} jogadores no lobby (${n} agora).`);
        const bossDef = CAT.bosses[boss.bossId];
        boss.maxHp = Math.round(bossDef.maxHp * (1 + 0.75 * (n - 1)));
        boss.hp = boss.maxHp;
        boss.status = 'fight';
        boss.startedAt = t;
        boss.endsAt = t + envNum('OO_BOSS_FIGHT_SEC', 300) * 1000;
        boss.lastAttackAt = t;
        return done({ boss: bossSnapshot(boss) });
      }
      case 'boss-shoot': {
        const boss = room.actBoss;
        if (!boss || boss.status !== 'fight') throw new EconError('no-fight',
          'Nenhuma luta de chefe ativa.');
        const part = boss.participants[acc.id];
        if (!part) throw new EconError('not-participant', 'Você não está nesta luta.');
        if (part.down) throw new EconError('down', 'Você caiu nesta luta.');
        const shotId = typeof msg.shotId === 'string' ? msg.shotId : '';
        if (!/^[A-Za-z0-9_-]{1,64}$/.test(shotId)) throw new EconError('invalid-shot',
          'boss-shoot precisa de shotId válido.');
        if (part.shotIds[shotId]) throw new EconError('duplicate-shot',
          'shotId já usado (anti-replay).');
        if (t - part.lastShotAt < envNum('OO_BOSS_SHOT_COOLDOWN_MS', 700)) {
          throw new EconError('cooldown', 'Arpão recarregando.');
        }
        if (!p.hasState || p.vertigo === 1 ||
            Math.hypot(p.x - boss.x, p.y - boss.y) > 950) {
          throw new EconError('too-far', 'Longe demais do chefe para atirar.');
        }
        const tx = Number(msg.x), ty = Number(msg.y);
        if (!Number.isFinite(tx) || !Number.isFinite(ty) ||
            Math.hypot(tx - boss.x, ty - boss.y) > 300) {
          throw new EconError('miss', 'Tiro fora do chefe.');
        }
        part.shotIds[shotId] = 1;
        part.lastShotAt = t;
        part.shots++;
        let damage = (18 + Math.random() * 16) * envNum('OO_BOSS_DAMAGE_MULT', 1); // mult só p/ testes
        if (profile.companions.active === 'comp_engenheiro') damage *= 1.2;
        damage = Math.round(damage);
        part.damage += damage;
        boss.hp -= damage;
        let killed = false;
        if (boss.hp <= 0) { boss.hp = 0; killed = true; finishBoss(room, boss, true); }
        return done({ damage, killed, boss: bossSnapshot(boss) });
      }
      case 'boss-leave': {
        const boss = room.actBoss;
        if (boss && boss.participants[acc.id] && boss.status === 'lobby') {
          delete boss.participants[acc.id];
        }
        return done({ boss: boss ? bossSnapshot(boss) : null });
      }
      case 'exp-join': case 'exp-checkpoint': {
        const d = CAT.discoveries[msg.siteId];
        if (!d) throw new EconError('unknown-site', 'Local de expedição desconhecido.');
        if (!room.actExp) room.actExp = {};
        let ex = room.actExp[msg.siteId];
        if (!ex || ex.expiresAt < t) {
          ex = { siteId: msg.siteId, checkpoints: {}, contributors: [],
            startedAt: t, expiresAt: t + envNum('OO_GROUP_EXP_SEC', 1800) * 1000 };
          room.actExp[msg.siteId] = ex;
        }
        if (kind === 'exp-join') return done({ siteId: msg.siteId, expiresAt: ex.expiresAt });
        const cp = Number(msg.checkpoint);
        if (!Number.isInteger(cp) || cp < 0 || cp > 3) {
          throw new EconError('invalid-checkpoint', 'checkpoint deve ser 0..3.');
        }
        if ((profile.cooldowns['group-exp:' + msg.siteId] || 0) > t) {
          throw new EconError('cooldown', 'Expedição nesse local em cooldown (6h).');
        }
        const pos = sitePos(msg.siteId);
        const ang = CAT.discoveries[msg.siteId].angle + 0.6 + cp * (Math.PI * 2 / 4);
        const cx = pos.x + Math.cos(ang) * 95, cy = pos.y + Math.sin(ang) * 95;
        if (!p.hasState || p.vertigo === 1 || Math.hypot(p.x - cx, p.y - cy) > 320) {
          throw new EconError('wrong-place',
            'Você não está no checkpoint (posição conferida pelo servidor).');
        }
        ex.checkpoints[cp] = ex.checkpoints[cp] || [];
        if (!ex.checkpoints[cp].includes(acc.id)) ex.checkpoints[cp].push(acc.id);
        if (!ex.contributors.includes(acc.id)) ex.contributors.push(acc.id);
        ex.contributorInfo = ex.contributorInfo || {};
        ex.contributorInfo[acc.id] = { name: p.name, slotId: conn.slotId };
        const allDone = [0, 1, 2, 3].every(i => (ex.checkpoints[i] || []).length > 0);
        let completed = false;
        if (allDone && ex.contributors.length >= 2) {
          completed = true;
          finishGroupExpedition(room, ex);
        }
        return done({ siteId: msg.siteId, checkpoint: cp, completed,
          checkpointsDone: [0, 1, 2, 3].filter(i => (ex.checkpoints[i] || []).length).length,
          contributors: ex.contributors.length });
      }
      case 'state': {
        return done({});
      }
      default:
        throw new EconError('unknown-kind', `act kind desconhecido: ${kind}`);
    }
  } catch (e) {
    if (e instanceof EconError) return fail(e.code, e.message);
    console.error('[erro] act:', e && e.message);
    return fail('internal', 'Erro interno na atividade.');
  }
}
function finishBoss(room, boss, victory) {
  boss.status = victory ? 'done' : 'failed';
  boss.endsAt = now();
  const bossDef = CAT.bosses[boss.bossId];
  const minDamage = Math.max(50, boss.maxHp * 0.05);
  for (const part of Object.values(boss.participants)) {
    const acc = accounts.get(part.accountId);
    const profile = acc && acc.slots[part.slotId];
    if (profile) {
      profile.cooldowns['boss:' + boss.bossId] =
        now() + envNum('OO_BOSS_COOLDOWN_SEC', 900) * 1000;
      profile.rev++;
    }
    if (victory && part.damage >= minDamage) {
      if (profile) {
        profile.defeatedBosses[boss.bossId] =
          (profile.defeatedBosses[boss.bossId] || 0) + 1;
        profile.stats.bossesDefeated++;
      }
      creditClaim(part.accountId, part.slotId, 'boss-coop', boss.bossId,
        { coins: bossDef.coins, xp: bossDef.xp, relics: bossDef.relics,
          materials: { escama_chefe: 1 } },
        { damage: Math.round(part.damage) });
      addGuildPoints(part.accountId, 100);
      // missão colaborativa: conta 1 por participante elegível via conn dele
      const conn = [...conns].find(c => c.accountId === part.accountId && !c.closed);
      if (conn) missionProgress('boss_kills', 1, conn);
    }
  }
  ledgerAppend(null, null, null, 'boss-' + (victory ? 'kill' : 'fail'), {},
    { bossId: boss.bossId, room: room.id,
      participants: Object.keys(boss.participants).length });
  saveStateNow('boss-finish');
  broadcastActState(room);
}
function finishGroupExpedition(room, ex) {
  const d = CAT.discoveries[ex.siteId];
  for (const accountId of ex.contributors) {
    const info = (ex.contributorInfo || {})[accountId] || {};
    const acc = accounts.get(accountId);
    const profile = acc && info.slotId ? acc.slots[info.slotId] : null;
    if (profile) {
      profile.cooldowns['group-exp:' + ex.siteId] =
        now() + envNum('OO_GROUP_EXP_COOLDOWN_SEC', 6 * 3600) * 1000;
      profile.rebirth.coopDone++;
      profile.rev++;
    }
    creditClaim(accountId, info.slotId, 'group-expedition', ex.siteId,
      { coins: d.coins, xp: Math.round(d.coins / 3),
        materials: { [d.mat[0]]: d.mat[1] }, knowledge: 2 },
      { contributors: ex.contributors.length });
    addGuildPoints(accountId, 50);
    const conn = [...conns].find(c => c.accountId === accountId && !c.closed);
    if (conn) missionProgress('group_expeditions', 1, conn);
  }
  delete room.actExp[ex.siteId];
  saveStateNow('group-expedition');
}
function tickActivities(room, t) {
  const boss = room.actBoss;
  if (boss && boss.status === 'fight') {
    if (t >= boss.endsAt) {
      finishBoss(room, boss, false);
    } else {
      // chefe persegue o participante mais perto (devagar) e ataca em área
      let near = null, nd = Infinity;
      for (const part of Object.values(boss.participants)) {
        const pl = room.players.get(part.pid);
        if (!pl || !pl.hasState || pl.vertigo === 1 || part.down) continue;
        const d = Math.hypot(pl.x - boss.x, pl.y - boss.y);
        if (d < nd) { nd = d; near = pl; }
      }
      if (near && nd > 160) {
        const step = Math.min(nd - 160, 26 * 0.25);
        boss.x += (near.x - boss.x) / nd * step;
        boss.y += (near.y - boss.y) / nd * step;
      }
      const bossDef = CAT.bosses[boss.bossId];
      if (t - boss.lastAttackAt >= 3400) {
        boss.lastAttackAt = t;
        for (const part of Object.values(boss.participants)) {
          const pl = room.players.get(part.pid);
          if (!pl || !pl.hasState || part.down) continue;
          if (Math.hypot(pl.x - boss.x, pl.y - boss.y) <= 430) {
            const acc = accounts.get(part.accountId);
            const profile = acc && acc.slots[part.slotId];
            if (profile) {
              const dmg = Math.round(bossDef.damage[0] +
                Math.random() * (bossDef.damage[1] - bossDef.damage[0]));
              profile.playerHp = Math.max(0, profile.playerHp - dmg);
              profile._hpAt = t;
              if (profile.playerHp <= 0) { part.down = true; profile.playerHp = 10; }
              profile.rev++;
              if (pl.conn && !pl.conn.closed) {
                pl.conn.send({ t: 'act-event', kind: 'boss-attack', bossId: boss.bossId,
                  damage: dmg, playerHp: profile.playerHp, down: part.down });
              }
            }
          }
        }
        broadcastActState(room);
      }
    }
  }
  if (room.actExp) {
    for (const [siteId, ex] of Object.entries(room.actExp)) {
      if (ex.expiresAt < t) delete room.actExp[siteId];
    }
  }
}
let lastGlobalTickAt = 0;
function tickGlobalActivities(t) {
  if (t - lastGlobalTickAt < 1000) return;
  lastGlobalTickAt = t;
  const beforeTour = actGlobal.tournament && actGlobal.tournament.id;
  ensureTournament(t);
  ensureMissions(t);
  ensureMeter(t);
  if (beforeTour && actGlobal.tournament.id !== beforeTour) broadcastActStateAll();
}

// ------------------------------------------------------- guildas
function guildSnapshot(guild, forAccountId) {
  if (!guild) return null;
  const season = seasonId();
  return { id: guild.id, name: guild.name, tag: guild.tag,
    leaderAccountId: guild.leaderAccountId,
    members: Object.entries(guild.members).map(([accountId, m]) => ({
      accountId, name: m.name, role: m.role, points: m.points || 0,
      online: [...conns].some(c => c.accountId === accountId && !c.closed) })),
    memberCount: Object.keys(guild.members).length, maxMembers: 30,
    seasonPoints: guild.seasonPoints[season] || 0,
    invites: forAccountId && guild.invites[forAccountId]
      ? [{ guildId: guild.id, by: guild.invites[forAccountId].by }] : [],
    myRole: forAccountId && guild.members[forAccountId]
      ? guild.members[forAccountId].role : null };
}
function sendGuildState(conn) {
  const guild = guildOf(conn.accountId);
  const invites = [...guilds.values()]
    .filter(g => g.invites[conn.accountId])
    .map(g => ({ guildId: g.id, name: g.name, tag: g.tag,
      by: g.invites[conn.accountId].by }));
  conn.send({ t: 'guild-state', serverTs: now(),
    guild: guildSnapshot(guild, conn.accountId), invites });
}
function broadcastGuildState(guild) {
  for (const conn of conns) {
    if (conn.closed || !conn.accountId) continue;
    if (guild.members[conn.accountId] || guild.invites[conn.accountId]) {
      sendGuildState(conn);
    }
  }
}
function syncGuildTag(conn) {
  const guild = guildOf(conn.accountId);
  if (conn.player) {
    conn.player.guildTag = guild ? guild.tag : '';
    conn.player.guildName = guild ? guild.name : '';
  }
  return guild;
}
function handleGuild(conn, msg) {
  const kind = typeof msg.kind === 'string' ? msg.kind : '';
  const opId = validOpId(msg.opId) ? msg.opId : null;
  const fail = (code, message) => conn.send({ t: 'guild-result', opId, kind,
    ok: false, error: code, message });
  const acc = getAccount(conn);
  if (!acc) return fail('not-authenticated', 'Guildas exigem conta autenticada.');
  if (econLocked) return fail('economy-locked', 'Economia travada (fail-closed).');
  if (!checkSeq(acc, msg)) return fail('stale-seq', 'seq velho/repetido (anti-replay).');
  const done = result => {
    syncGuildTag(conn);
    conn.send({ t: 'guild-result', opId, kind, ok: true, result });
    sendGuildState(conn);
    if (conn.room) {
      conn.room.broadcast({ t: 'player-state',
        player: playerSnapshot(conn.player), serverTs: now() });
    }
    saveStateNow('guild');
  };
  try {
    switch (kind) {
      case 'create': {
        if (acc.guildId) throw new EconError('already-in-guild', 'Você já está numa guilda.');
        const name = cleanStr(msg.name, 24, '');
        const tag = cleanStr(msg.tag, 5, '').toUpperCase();
        if (name.length < 3) throw new EconError('invalid-name', 'Nome da guilda: 3-24 caracteres.');
        if (!/^[A-Z0-9]{2,5}$/.test(tag)) throw new EconError('invalid-tag',
          'Tag: 2-5 letras/números.');
        if (isFilteredText(name) || isFilteredText(tag)) {
          throw new EconError('name-filtered', 'Nome/tag bloqueado pelo filtro.');
        }
        for (const g of guilds.values()) {
          if (g.name.toLowerCase() === name.toLowerCase()) {
            throw new EconError('name-taken', 'Já existe guilda com esse nome.');
          }
          if (g.tag === tag) throw new EconError('tag-taken', 'Já existe guilda com essa tag.');
        }
        const guild = { id: newId('guild_', 8), name, tag,
          leaderAccountId: acc.id, createdAt: now(),
          members: { [acc.id]: { role: 'leader', name: conn.player.name,
            slotId: conn.slotId, joinedAt: now(), points: 0 } },
          invites: {}, seasonPoints: {}, chat: [] };
        guilds.set(guild.id, guild);
        acc.guildId = guild.id;
        ledgerAppend(acc.id, conn.slotId, opId, 'guild-create', {}, { guildId: guild.id });
        return done({ guild: guildSnapshot(guild, acc.id) });
      }
      case 'invite': {
        const guild = guildOf(acc.id);
        if (!guild) throw new EconError('no-guild', 'Você não está numa guilda.');
        const myRole = guild.members[acc.id].role;
        if (myRole !== 'leader' && myRole !== 'officer') {
          throw new EconError('forbidden', 'Só líder/oficial convida.');
        }
        let targetId = typeof msg.toAccountId === 'string' ? msg.toAccountId : null;
        if (!targetId && typeof msg.toPid === 'string') {
          targetId = accountsByPid.get(msg.toPid) || null;
          if (!targetId) {
            for (const c of conns) {
              if (c.player && c.player.pid === msg.toPid && c.accountId) {
                targetId = c.accountId; break;
              }
            }
          }
        }
        const target = targetId ? accounts.get(targetId) : null;
        if (!target) throw new EconError('player-not-found',
          'Jogador não encontrado/sem conta (convide por toPid de quem tem conta).');
        if (target.guildId) throw new EconError('already-in-guild',
          'Esse jogador já está numa guilda.');
        if (Object.keys(guild.members).length >= 30) {
          throw new EconError('guild-full', 'Guilda cheia (30).');
        }
        guild.invites[target.id] = { by: conn.player.name, at: now() };
        broadcastGuildState(guild);
        return done({ invited: target.id });
      }
      case 'accept': {
        if (acc.guildId) throw new EconError('already-in-guild', 'Você já está numa guilda.');
        const guild = guilds.get(msg.guildId);
        if (!guild || !guild.invites[acc.id]) {
          throw new EconError('no-invite', 'Convite não encontrado.');
        }
        if (Object.keys(guild.members).length >= 30) {
          throw new EconError('guild-full', 'Guilda cheia (30).');
        }
        delete guild.invites[acc.id];
        guild.members[acc.id] = { role: 'member', name: conn.player.name,
          slotId: conn.slotId, joinedAt: now(), points: 0 };
        acc.guildId = guild.id;
        broadcastGuildState(guild);
        return done({ guild: guildSnapshot(guild, acc.id) });
      }
      case 'decline': {
        const guild = guilds.get(msg.guildId);
        if (guild) delete guild.invites[acc.id];
        return done({});
      }
      case 'leave': {
        const guild = guildOf(acc.id);
        if (!guild) throw new EconError('no-guild', 'Você não está numa guilda.');
        if (guild.leaderAccountId === acc.id &&
            Object.keys(guild.members).length > 1) {
          throw new EconError('leader-must-transfer',
            'Líder precisa transferir a liderança ou dissolver a guilda.');
        }
        delete guild.members[acc.id];
        acc.guildId = null;
        if (Object.keys(guild.members).length === 0) guilds.delete(guild.id);
        else broadcastGuildState(guild);
        return done({});
      }
      case 'kick': case 'promote': case 'demote': case 'transfer': {
        const guild = guildOf(acc.id);
        if (!guild) throw new EconError('no-guild', 'Você não está numa guilda.');
        if (guild.leaderAccountId !== acc.id) {
          throw new EconError('forbidden', 'Só o líder faz isso.');
        }
        const targetId = msg.accountId;
        const member = guild.members[targetId];
        if (!member || targetId === acc.id) {
          throw new EconError('player-not-found', 'Membro não encontrado.');
        }
        if (kind === 'kick') {
          delete guild.members[targetId];
          const target = accounts.get(targetId);
          if (target) target.guildId = null;
          for (const c of conns) {
            if (c.accountId === targetId && !c.closed) { syncGuildTag(c); sendGuildState(c); }
          }
        } else if (kind === 'promote') member.role = 'officer';
        else if (kind === 'demote') member.role = 'member';
        else {
          guild.members[acc.id].role = 'officer';
          member.role = 'leader';
          guild.leaderAccountId = targetId;
        }
        broadcastGuildState(guild);
        return done({ guild: guildSnapshot(guild, acc.id) });
      }
      case 'disband': {
        const guild = guildOf(acc.id);
        if (!guild) throw new EconError('no-guild', 'Você não está numa guilda.');
        if (guild.leaderAccountId !== acc.id) {
          throw new EconError('forbidden', 'Só o líder dissolve a guilda.');
        }
        for (const memberId of Object.keys(guild.members)) {
          const member = accounts.get(memberId);
          if (member) member.guildId = null;
        }
        guilds.delete(guild.id);
        for (const c of conns) {
          if (!c.closed && c.accountId) { syncGuildTag(c); }
        }
        return done({});
      }
      case 'chat': {
        const guild = guildOf(acc.id);
        if (!guild) throw new EconError('no-guild', 'Você não está numa guilda.');
        const text = typeof msg.text === 'string'
          ? msg.text.replace(/[\u0000-\u001f\u007f]/g, '').trim().slice(0, 160) : '';
        if (!text) throw new EconError('invalid-payload', 'Mensagem vazia.');
        if (!rateOk(conn.player.rate.guildChat || (conn.player.rate.guildChat = []),
            5, 5000, now())) throw new EconError('rate-limited', 'Chat da guilda: devagar.');
        if (isFilteredText(text)) throw new EconError('chat-filtered',
          'Mensagem bloqueada pelo filtro.');
        const entry = { from: acc.id, name: conn.player.name, text, at: now() };
        guild.chat.push(entry);
        if (guild.chat.length > 50) guild.chat.splice(0, guild.chat.length - 50);
        for (const c of conns) {
          if (!c.closed && guild.members[c.accountId]) {
            c.send({ t: 'guild-chat', guildId: guild.id, ...entry });
          }
        }
        return done({});
      }
      case 'info': {
        sendGuildState(conn);
        return done({ guild: guildSnapshot(guildOf(acc.id), acc.id) });
      }
      default:
        throw new EconError('unknown-kind', `guild kind desconhecido: ${kind}`);
    }
  } catch (e) {
    if (e instanceof EconError) return fail(e.code, e.message);
    console.error('[erro] guild:', e && e.message);
    return fail('internal', 'Erro interno na guilda.');
  }
}

// ------------------------------------------------------- persistência schema 2
// Envelope {schema:2, generation, savedAt, checksum, payload} com SHA-256
// do payload; backups rotativos .bak1...bakN (OO_BACKUP_KEEP, padrão 10
// gerações no total). Boot: tenta main, depois bak1..bakN (mais novo
// válido); schema 1 (v17.2, sem envelope) migra. Se havia estado e NENHUMA
// geração valida: economia fail-closed (econLocked) — mundo legado segue,
// mas conta/economia não aceitam operação sobre estado perdido.
// Tickets persistidos (v18.4): restart retoma ticket ativo válido ou o
// encerra como expired de forma controlada — nunca fantasma silencioso
// travando a conta nem recompensa duplicada (estado terminal persiste).
function serializeTicket(ticket) {
  const { _sampleBucket, _auditFlags, _gapAudited, ...rest } = ticket;
  return JSON.parse(JSON.stringify(rest));
}
function restoreTicket(raw, t) {
  if (!raw || typeof raw.ticketId !== 'string' ||
      typeof raw.accountId !== 'string' || !raw.session ||
      !Array.isArray(raw.session.schedule)) return false;
  const ticket = raw;
  ticket.state = normalizeTicketState(raw.state, raw.outcome);
  ticket.samples = (Array.isArray(raw.samples) ? raw.samples : [])
    .filter(sm => sm && Number.isInteger(sm.seq) &&
      Number.isFinite(sm.elapsedMs) && Number.isFinite(sm.barPos))
    .sort((a, b) => a.seq - b.seq).slice(0, 2000);
  ticket.challengeEchoes = raw.challengeEchoes || {};
  ticket.eventId = raw.eventId || newId('catch_', 12);
  catchTickets.set(ticket.ticketId, ticket);
  if (TICKET_ACTIVE_STATES.has(ticket.state)) {
    if (ticket.state === 'claim_pending' ||
        ticket.state === 'cancel_pending') {
      // finalização interrompida pelo restart: volta p/ incomplete
      // retomável (claim/cancel de novo decide, sem duplicar).
      ticket.state = 'incomplete';
      ticket.stateReason = 'restart-interrupted';
    }
    const due = t > ticket.expiresAt ||
      (ticket.session && t > ticket.session.expiresAt);
    if (due) {
      ticket.outcome = 'expired';
      ticket.state = 'expired';
      ticket.stateReason = 'expired-on-restart';
      ticket.terminalAt = t;
      ticket.used = true;
      metricInc('ticketsExpiredOnRestore');
      audit('warn', 'catch-ticket-expired-on-restore', ticket.accountId,
        ticket.pid, ticket.ticketId);
    } else {
      activeTicketByAccount.set(ticket.accountId, ticket.ticketId);
      metricInc('ticketsRestored');
    }
  }
  return true;
}
function snapshotPayloadV18() {
  const t = now();
  const cutoff = t - 180 * 86400000;
  let tokenEntries = [...sessionTokens.entries()]
    .filter(([, rec]) => (rec.updatedAt || 0) >= cutoff);
  if (tokenEntries.length > 20000) {
    tokenEntries = tokenEntries.sort((a, b) => b[1].updatedAt - a[1].updatedAt).slice(0, 20000);
  }
  return {
    rooms: [...rooms.values()].slice(-200).map(serializeRoom),
    sessionTokens: Object.fromEntries(tokenEntries),
    bans: [...bans].slice(-1000), mutes: [...mutes].slice(-1000),
    accounts: [...accounts.values()],
    fingerprints: [...fingerprints.entries()],
    opRegistry: [...opRegistry.entries()].slice(-10000),
    ledger: ledger.slice(-5000), ledgerSeq, ledgerHead,
    audit: auditLog.slice(-1000),
    guilds: [...guilds.values()],
    actGlobal,
    catchTickets: [...catchTickets.values()]
      .sort((a, b) => (b.createdAt || 0) - (a.createdAt || 0))
      .slice(0, 500).map(serializeTicket),
  };
}
function saveStateV18(reason) {
  if (!CFG.stateEnabled) return false;
  try {
    stateGeneration++;
    const payload = snapshotPayloadV18();
    const envelope = { schema: 2, version: VERSION, generation: stateGeneration,
      savedAt: now(), checksum: sha256(JSON.stringify(payload)), payload };
    const body = JSON.stringify(envelope);
    const dir = path.dirname(CFG.stateFile);
    fs.mkdirSync(dir, { recursive: true });
    // rotação de backups: bak8->bak9 ... main->bak1 (keep gerações no total)
    const keep = Math.max(1, envNum('OO_BACKUP_KEEP', 10));
    for (let i = keep - 1; i >= 1; i--) {
      const src = i === 1 ? CFG.stateFile : CFG.stateFile + '.bak' + (i - 1);
      const dst = CFG.stateFile + '.bak' + i;
      try { if (fs.existsSync(src)) fs.renameSync(src, dst); } catch (e) { /* rotação best-effort */ }
    }
    const tmp = CFG.stateFile + '.tmp-' + process.pid + '-' +
      crypto.randomBytes(4).toString('hex');
    const fd = fs.openSync(tmp, 'w', 0o600);
    try { fs.writeSync(fd, body); fs.fsyncSync(fd); }
    finally { fs.closeSync(fd); }
    fs.renameSync(tmp, CFG.stateFile);
    try { const dfd = fs.openSync(dir, 'r'); fs.fsyncSync(dfd); fs.closeSync(dfd); }
    catch (e) { /* fsync de diretório nem sempre é suportado */ }
    persistence.lastSaveAt = now();
    persistence.lastError = null;
    if (CFG.stateWebhookUrl) postStateWebhook(body);
    return true;
  } catch (e) {
    persistence.lastError = e.message;
    console.error('[persistência] falha ao salvar (' + reason + '):', e.message);
    return false;
  }
}
function applyRestoredPayload(data, savedAt) {
  const t = now();
  for (const [pid, rec] of Object.entries(data.sessionTokens || {})) {
    if (!PID_RE.test(pid) || !rec || !/^[0-9a-f]{64}$/.test(rec.hash || '')) continue;
    sessionTokens.set(pid, {
      hash: rec.hash,
      prevHash: /^[0-9a-f]{64}$/.test(rec.prevHash || '') ? rec.prevHash : null,
      prevUntil: numOr(rec.prevUntil, 0),
      createdAt: numOr(rec.createdAt, savedAt),
      updatedAt: numOr(rec.updatedAt, savedAt),
    });
  }
  for (const b of (Array.isArray(data.bans) ? data.bans : []).slice(0, 1000)) {
    if (typeof b === 'string') bans.add(b);
  }
  for (const m of (Array.isArray(data.mutes) ? data.mutes : []).slice(0, 1000)) {
    if (typeof m === 'string') mutes.add(m);
  }
  for (const raw of (Array.isArray(data.rooms) ? data.rooms : []).slice(0, 200)) {
    restoreRoom(raw, savedAt, t);
  }
  // contas/perfis (schema 2)
  for (const acc of (Array.isArray(data.accounts) ? data.accounts : [])) {
    if (!acc || typeof acc.id !== 'string' ||
        !/^[0-9a-f]{64}$/.test(acc.secretHash || '')) continue;
    acc.slots = acc.slots && typeof acc.slots === 'object' ? acc.slots : {};
    for (const slotId of Object.keys(acc.slots)) {
      // perfil restaurado passa pelo mesmo saneamento de importação,
      // preservando rev/importedAt/progressFlags/cooldowns do servidor
      const rawProfile = acc.slots[slotId];
      const clean = sanitizeProfile(rawProfile, { restore: true }).profile;
      clean.rev = Math.max(0, Math.floor(numOr(rawProfile.rev, 0)));
      clean.importedAt = rawProfile.importedAt || null;
      clean.progressFlags = rawProfile.progressFlags &&
        typeof rawProfile.progressFlags === 'object' ? rawProfile.progressFlags : {};
      clean.cooldowns = rawProfile.cooldowns &&
        typeof rawProfile.cooldowns === 'object' ? rawProfile.cooldowns : {};
      clean.dailyContracts = rawProfile.dailyContracts &&
        Array.isArray(rawProfile.dailyContracts.items)
        ? rawProfile.dailyContracts : { date: '', items: [] };
      clean.expeditionRuns = rawProfile.expeditionRuns &&
        typeof rawProfile.expeditionRuns === 'object' ? rawProfile.expeditionRuns : {};
      clean.activePotions = rawProfile.activePotions &&
        typeof rawProfile.activePotions === 'object'
        ? rawProfile.activePotions : { luck: null, xp: null, lure: null };
      clean.huntUntil = numOr(rawProfile.huntUntil, 0);
      clean.momentumStacks = clampInt(rawProfile.momentumStacks, 0, 8, 0);
      if (rawProfile.achStats && typeof rawProfile.achStats === 'object') {
        clean.achStats = { ...clean.achStats, ...rawProfile.achStats };
      }
      acc.slots[slotId] = clean;
    }
    acc.pendingClaims = Array.isArray(acc.pendingClaims) ? acc.pendingClaims : [];
    acc.lastSeq = Math.max(0, Math.floor(numOr(acc.lastSeq, 0)));
    accounts.set(acc.id, acc);
    if (acc.boundPid && PID_RE.test(acc.boundPid)) accountsByPid.set(acc.boundPid, acc.id);
  }
  for (const entry of (Array.isArray(data.fingerprints) ? data.fingerprints : [])) {
    if (Array.isArray(entry) && typeof entry[0] === 'string' &&
        typeof entry[1] === 'string') fingerprints.set(entry[0], entry[1]);
  }
  for (const entry of (Array.isArray(data.opRegistry) ? data.opRegistry : [])) {
    if (Array.isArray(entry) && typeof entry[0] === 'string' && entry[1]) {
      opRegistry.set(entry[0], entry[1]);
    }
  }
  const restoredLedger = Array.isArray(data.ledger) ? data.ledger : [];
  if (!verifyLedgerChain(restoredLedger)) {
    throw new Error('ledger hash-chain quebrada');
  }
  ledger.length = 0;
  ledger.push(...restoredLedger);
  ledgerSeq = Math.max(0, Math.floor(numOr(data.ledgerSeq, restoredLedger.length)));
  ledgerHead = typeof data.ledgerHead === 'string' && /^[0-9a-f]{64}$/.test(data.ledgerHead)
    ? data.ledgerHead
    : (restoredLedger.length ? restoredLedger[restoredLedger.length - 1].hash : '0'.repeat(64));
  auditLog.length = 0;
  auditLog.push(...(Array.isArray(data.audit) ? data.audit : []).slice(-1000));
  for (const guild of (Array.isArray(data.guilds) ? data.guilds : [])) {
    if (guild && typeof guild.id === 'string' && guild.members) guilds.set(guild.id, guild);
  }
  if (data.actGlobal && typeof data.actGlobal === 'object') {
    actGlobal.tournament = data.actGlobal.tournament || null;
    actGlobal.seasonRanks = data.actGlobal.seasonRanks || {};
    actGlobal.missions = data.actGlobal.missions || null;
    actGlobal.meter = data.actGlobal.meter || null;
  }
  for (const rawTicket of (Array.isArray(data.catchTickets)
      ? data.catchTickets : []).slice(0, 500)) {
    restoreTicket(rawTicket, t);
  }
  // torneio restaurado já vencido: finaliza (pódio não duplica: scores
  // são consumidos na finalização e a janela nova começa vazia)
  ensureTournament(t);
  ensureMissions(t);
  ensureMeter(t);
}
function parseStateEnvelope(text, source) {
  const parsed = JSON.parse(text);
  if (parsed && parsed.schema === 2 && parsed.payload &&
      typeof parsed.checksum === 'string') {
    if (sha256(JSON.stringify(parsed.payload)) !== parsed.checksum) {
      throw new Error('checksum do envelope não bate (adulterado?)');
    }
    if (Array.isArray(parsed.payload.ledger) &&
        !verifyLedgerChain(parsed.payload.ledger)) {
      throw new Error('ledger hash-chain quebrada');
    }
    return { data: parsed.payload, savedAt: numOr(parsed.savedAt, now()),
      generation: Math.floor(numOr(parsed.generation, 0)), migrated: false,
      source };
  }
  if (parsed && parsed.schema === 1 && Array.isArray(parsed.rooms) &&
      parsed.sessionTokens && typeof parsed.sessionTokens === 'object') {
    return { data: parsed, savedAt: numOr(parsed.savedAt, now()),
      generation: 0, migrated: true, source };
  }
  throw new Error('schema desconhecido');
}
function tryRestoreFile(file) {
  return parseStateEnvelope(fs.readFileSync(file, 'utf8'), path.basename(file));
}
function clearRestoredState() {
  rooms.clear(); sessionTokens.clear(); accounts.clear();
  catchTickets.clear(); activeTicketByAccount.clear();
  accountsByPid.clear(); fingerprints.clear(); opRegistry.clear();
  guilds.clear(); ledger.length = 0; ledgerSeq = 0;
  ledgerHead = '0'.repeat(64);
}
function fetchExternalState() {
  // GET OO_STATE_RESTORE_URL (snapshot schema 2 do webhook). Retorna
  // {candidate} | {unavailable: motivo} | {tampered: motivo} | null (sem URL)
  if (!CFG.stateRestoreUrl) return Promise.resolve(null);
  let u;
  try { u = new URL(CFG.stateRestoreUrl); } catch (e) {
    return Promise.resolve({ unavailable: 'OO_STATE_RESTORE_URL inválida' });
  }
  if (u.protocol !== 'http:' && u.protocol !== 'https:') {
    return Promise.resolve({ unavailable: 'OO_STATE_RESTORE_URL deve ser http(s)' });
  }
  const attempt = (url, redirects) => new Promise(resolve => {
    const lib = url.protocol === 'https:' ? https : http;
    const headers = { Accept: 'application/json' };
    if (CFG.stateWebhookSecret) {
      headers.Authorization = 'Bearer ' + CFG.stateWebhookSecret;
      headers['x-oo-state-secret'] = CFG.stateWebhookSecret;
    }
    let req;
    try {
      req = lib.request(url, { method: 'GET', headers,
        timeout: CFG.stateRestoreTimeoutMs }, res => {
        if ([301, 302, 307, 308].includes(res.statusCode) &&
            res.headers.location && redirects < 3) {
          res.resume();
          let next;
          try { next = new URL(res.headers.location, url); } catch (e) {
            return resolve({ unavailable: 'redirect inválido do restore externo' });
          }
          return resolve(attempt(next, redirects + 1));
        }
        if (res.statusCode === 404) {
          res.resume();
          return resolve({ unavailable: 'restore externo: nenhum snapshot (404)' });
        }
        if (res.statusCode !== 200) {
          res.resume();
          return resolve({ unavailable: 'restore externo: HTTP ' + res.statusCode });
        }
        let body = '', size = 0;
        res.on('data', d => {
          size += d.length;
          if (size > 64 * 1024 * 1024) { req.destroy(); }
          else body += d;
        });
        res.on('end', () => {
          if (size > 64 * 1024 * 1024) {
            return resolve({ tampered: 'snapshot externo grande demais' });
          }
          try {
            resolve({ candidate: parseStateEnvelope(body, 'externo') });
          } catch (e) {
            resolve({ tampered: 'snapshot externo rejeitado: ' + e.message });
          }
        });
      });
    } catch (e) {
      return resolve({ unavailable: 'restore externo: ' + e.message });
    }
    req.on('timeout', () => {
      req.destroy();
      resolve({ unavailable: 'restore externo: timeout ' +
        CFG.stateRestoreTimeoutMs + 'ms' });
    });
    req.on('error', e => resolve({ unavailable: 'restore externo: ' + e.message }));
    req.end();
  });
  return attempt(u, 0);
}
async function restoreStateV18() {
  if (!CFG.stateEnabled && !CFG.stateRestoreUrl) return;
  const keep = Math.max(1, envNum('OO_BACKUP_KEEP', 10));
  const candidates = CFG.stateEnabled ? [CFG.stateFile] : [];
  if (CFG.stateEnabled) {
    for (let i = 1; i < keep; i++) candidates.push(CFG.stateFile + '.bak' + i);
  }
  let sawAnyFile = false;
  const errors = [];
  let local = null;
  for (const file of candidates) {
    if (!fs.existsSync(file)) continue;
    sawAnyFile = true;
    try {
      local = tryRestoreFile(file);
      local.file = file;
      break; // geração local válida mais nova (main, depois backups)
    } catch (e) {
      errors.push(path.basename(file) + ': ' + e.message);
    }
  }
  const external = await fetchExternalState();
  let chosen = local, chosenFrom = local ? 'local' : null;
  if (external && external.candidate) {
    const ext = external.candidate;
    persistence.externalRestore = 'ok-geracao-' + ext.generation;
    if (!local || ext.generation > local.generation) {
      chosen = ext; chosenFrom = 'externo';
      console.log(`[persistência] snapshot externo (geração ${ext.generation}) ` +
        (local ? `mais novo que o local (${local.generation})` : 'sem estado local válido') +
        ': usando externo');
    } else {
      console.log(`[persistência] snapshot externo (geração ${ext.generation}) ` +
        `não é mais novo que o local (${local.generation}): mantendo local ` +
        '(nunca sobrescrever estado novo com antigo)');
    }
  } else if (external && external.tampered) {
    persistence.externalRestore = 'rejeitado';
    console.error('[persistência] ' + external.tampered +
      (local ? '; usando estado local' : '; sem estado local válido'));
    audit('high', 'external-state-rejected', null, null, external.tampered);
  } else if (external && external.unavailable) {
    persistence.externalRestore = 'indisponivel';
    console.error('[persistência] ' + external.unavailable +
      (local ? '; usando estado local' : '; começando sem snapshot externo'));
  }
  if (chosen) {
    try {
      applyRestoredPayload(chosen.data, chosen.savedAt);
      stateGeneration = chosen.generation;
      persistence.restored = true;
      persistence.restoredFrom = chosenFrom;
      console.log(`[persistência] estado restaurado de ${chosen.source}` +
        `${chosen.migrated ? ' (schema 1 migrado p/ 2)' : ' (geração ' + chosen.generation + ')'}: ` +
        `${rooms.size} sala(s), ${accounts.size} conta(s), ${guilds.size} guilda(s)`);
      if (chosen.migrated || chosenFrom === 'externo') {
        // grava localmente já (externo vira arquivo; migração vira schema 2)
        if (CFG.stateEnabled) saveStateNow('restore-' + chosenFrom);
      }
      if (sawAnyFile && !local && chosenFrom === 'externo') {
        const backup = CFG.stateFile + '.corrupt-' + Date.now();
        try { fs.renameSync(CFG.stateFile, backup); } catch (e) { /* sem main */ }
        console.error('[persistência] estado local corrompido preservado em ' +
          backup + '; externo válido assumiu (sem perda silenciosa)');
      }
      return;
    } catch (e) {
      errors.push(chosen.source + ': ' + e.message);
      clearRestoredState();
    }
  }
  const externalExisted = !!(external && external.tampered);
  if (sawAnyFile || externalExisted) {
    // havia estado e nada validou: fail-closed p/ economia, preserva o
    // arquivo principal corrompido p/ inspeção do dono
    econLocked = true;
    const backup = CFG.stateFile + '.corrupt-' + Date.now();
    try { fs.renameSync(CFG.stateFile, backup); } catch (e) { /* sem main */ }
    console.error('[persistência] NENHUMA geração válida (' + errors.join('; ') +
      '); economia em fail-closed, original preservado em ' + backup);
    audit('high', 'state-corrupt-fail-closed', null, null, errors.join('; '));
  }
}
// ------------------------------------------------- v18.1 lock + config
const stateLock = { held: false, timer: null, file: null };
function acquireStateLock() {
  if (!CFG.stateEnabled) return;
  if (CFG.allowMulti) {
    console.error('[config] AVISO/WARNING: OO_ALLOW_MULTI=1 — lock de ' +
      'instância única DESLIGADO. Duas instâncias no mesmo OO_STATE_FILE ' +
      'corrompem/sobrescrevem o estado. Só use se souber o que está fazendo.');
    return;
  }
  const file = CFG.stateFile + '.lock';
  stateLock.file = file;
  const dir = path.dirname(file);
  fs.mkdirSync(dir, { recursive: true });
  const writeLock = () => {
    const body = JSON.stringify({ pid: process.pid, heartbeat: now(),
      startedAt: now(), version: VERSION });
    const fd = fs.openSync(file, 'wx', 0o600);
    try { fs.writeSync(fd, body); fs.fsyncSync(fd); } finally { fs.closeSync(fd); }
  };
  try {
    writeLock();
  } catch (e) {
    if (e.code !== 'EEXIST') throw e;
    let rec = null;
    try { rec = JSON.parse(fs.readFileSync(file, 'utf8')); } catch (err) { /* stale */ }
    const pid = rec && Number(rec.pid);
    const heartbeat = rec && Number(rec.heartbeat);
    let alive = false;
    if (pid && pid !== process.pid) {
      try { process.kill(pid, 0); alive = true; } catch (err) {
        alive = err.code === 'EPERM';
      }
    }
    const fresh = heartbeat && (now() - heartbeat) < CFG.lockStaleSec * 1000;
    if (alive && fresh) {
      throw new Error(`outra instância (pid ${pid}) já usa ${path.basename(CFG.stateFile)} ` +
        `(lock ${path.basename(file)} com heartbeat recente). ` +
        'Rode UMA instância só, ou OO_ALLOW_MULTI=1 (perigoso). ' +
        'Single instance only: another process holds the state lock.');
    }
    console.error(`[persistência] lock antigo/expirado (pid ${pid || '?'}): assumindo`);
    try { fs.unlinkSync(file); } catch (err) { /* corrida: tenta escrever */ }
    writeLock();
  }
  stateLock.held = true;
  const beat = () => {
    try {
      fs.writeFileSync(file, JSON.stringify({ pid: process.pid,
        heartbeat: now(), startedAt: now(), version: VERSION }), { mode: 0o600 });
    } catch (e) { console.error('[persistência] heartbeat do lock falhou:', e.message); }
  };
  stateLock.timer = setInterval(beat, 5000);
  stateLock.timer.unref();
}
function releaseStateLock() {
  if (stateLock.timer) clearInterval(stateLock.timer);
  if (!stateLock.held || !stateLock.file) return;
  try {
    const rec = JSON.parse(fs.readFileSync(stateLock.file, 'utf8'));
    if (rec.pid === process.pid) fs.unlinkSync(stateLock.file);
  } catch (e) { /* já foi */ }
  stateLock.held = false;
}
function validateConfig() {
  const warn = msg => console.error('[config] AVISO/WARNING: ' + msg);
  const badUrl = (name, v) => {
    if (!v) return false;
    try {
      const u = new URL(v);
      if (u.protocol !== 'http:' && u.protocol !== 'https:') throw new Error('proto');
      return false;
    } catch (e) { warn(`${name} inválida (deve ser URL http/https): ignorada no uso`); return true; }
  };
  badUrl('OO_STATE_WEBHOOK_URL', CFG.stateWebhookUrl);
  badUrl('OO_STATE_RESTORE_URL', CFG.stateRestoreUrl);
  if (CFG.stateRestoreUrl && !CFG.stateWebhookSecret) {
    warn('OO_STATE_RESTORE_URL sem OO_STATE_WEBHOOK_SECRET: restore externo sem autenticação (o snapshot contém hashes/perfis)');
  }
  if (CFG.stateWebhookUrl && !CFG.stateWebhookSecret) {
    warn('OO_STATE_WEBHOOK_URL sem OO_STATE_WEBHOOK_SECRET: webhook sem segredo');
  }
  if (!CFG.stateEnabled) {
    warn('OO_STATE_FILE=off: persistência desligada — contas/perfis/guildas somem no restart');
  } else if (!CFG.statePathConfigured) {
    warn('OO_STATE_FILE não definido: usando ./oo-state.json (disco efêmero no Render free apaga em deploy/restart; use disco persistente ou OO_STATE_RESTORE_URL+webhook)');
  }
  if (!CFG.requireOrigin) {
    warn('OO_REQUIRE_ORIGIN desligado: handshake sem Origin é aceito (defina =1 em produção)');
  }
  if (ALLOWED_ORIGINS.includes('*')) {
    warn('ALLOWED_ORIGINS=* libera qualquer origem (evite em produção)');
  }
  if (CFG.catchSessionRateMult > 1) {
    warn('OO_CATCH_SESSION_RATE_MULT>1 é SÓ p/ testes: nunca em produção');
  }
  if (process.env.OO_GHOSTBAG_CYCLE_SEC || process.env.OO_GHOSTBAG_ACTIVE_SEC) {
    warn('OO_GHOSTBAG_* definido: agenda da Bolsa diverge do cliente solo/broker (só p/ testes)');
  }
  if (!(CFG.port > 0 && CFG.port < 65536)) warn('PORT fora do intervalo válido: ' + CFG.port);
  if (CFG.stateSaveSec < 0) warn('OO_STATE_SAVE_SEC negativo');
}

// ------------------------------------------------------- trocas autoritativas
function offerHashOf(tr) {
  return sha256(canonical({ a: tr.offers[tr.a], b: tr.offers[tr.b],
    aPid: tr.a, bPid: tr.b })).slice(0, 32);
}
function validateAuthoritativeOffer(conn, items, excludeTid) {
  // retorna {items} enriquecidos do perfil ou {error, message}
  const acc = getAccount(conn);
  const profile = getProfile(conn);
  if (!acc || !profile) {
    return { error: 'no-profile', message: 'Troca autoritativa exige conta+perfil.' };
  }
  const holds = tradeHoldsFor(acc.id, conn.slotId, excludeTid);
  const out = [];
  for (const item of items) {
    if (item.kind === 'fish') {
      const fish = profile.fishBag.find(f => f.uid === item.uid);
      if (!fish) return { error: 'item-not-owned',
        message: 'Peixe ofertado não está na sua bolsa (uid).' };
      if (holds.uids.has(fish.uid)) return { error: 'item-held',
        message: 'Peixe reservado em outra troca ativa.' };
      if (fish.fav) return { error: 'favorite-protected',
        message: 'Peixe favorito não entra em troca.' };
      if (profile.aquarium.includes(fish.uid)) return { error: 'item-not-owned',
        message: 'Tire o peixe do aquário antes de ofertar.' };
      out.push({ kind: 'fish', id: fish.fishId, uid: fish.uid, qty: 1,
        label: ((fish.mutation !== 'none' ? fish.mutationName + ' ' : '') +
          fish.name + ' ' + fish.weight + 'kg').slice(0, 120),
        data: { fishId: fish.fishId, name: fish.name, rarity: fish.rarity,
          mutation: fish.mutation, weight: fish.weight, value: fish.value,
          uid: fish.uid } });
    } else if (item.kind === 'material' || item.kind === 'potion' || item.kind === 'bait') {
      const known = item.kind === 'material' ? CAT.materials.includes(item.id)
        : item.kind === 'potion' ? !!CAT.potions[item.id] : !!CAT.baits[item.id];
      if (!known) return { error: 'unknown-item', message: 'Item desconhecido do catálogo.' };
      if (stackAvailable(profile, holds, item.kind, item.id) < item.qty) {
        return { error: 'item-not-owned',
          message: `Quantidade ofertada maior que o estoque de ${item.id}.` };
      }
      out.push({ kind: item.kind, id: item.id, qty: item.qty, label: item.label || item.id });
    } else if (item.kind === 'lantern') {
      if (!profile.vertigoLanterns.includes(item.id)) {
        return { error: 'item-not-owned', message: 'Lamparina não possuída.' };
      }
      if (holds.uids.has('lantern:' + item.id)) return { error: 'item-held',
        message: 'Lamparina reservada em outra troca ativa.' };
      if (profile.equippedLantern === item.id) {
        return { error: 'item-equipped', message: 'Desequipe a lamparina antes de ofertar.' };
      }
      out.push({ kind: 'lantern', id: item.id, qty: 1, label: item.label || item.id });
    } else if (item.kind === 'treasureMap') {
      const map = profile.treasureMaps.find(m => m.uid === item.uid);
      if (!map) return { error: 'item-not-owned',
        message: 'Mapa ofertado não está no perfil (uid).' };
      if (holds.uids.has(map.uid)) return { error: 'item-held',
        message: 'Mapa reservado em outra troca ativa.' };
      out.push({ kind: 'treasureMap', id: map.regionId, uid: map.uid, qty: 1,
        label: 'Mapa do Tesouro Nv' + map.tier, data: { tier: map.tier } });
    } else {
      return { error: 'trade-item-forbidden', message: 'Item não negociável.' };
    }
  }
  return { items: out };
}
function transferTradeItems(fromProfile, toProfile, items) {
  for (const item of items) {
    if (item.kind === 'fish') {
      const idx = fromProfile.fishBag.findIndex(f => f.uid === item.uid);
      if (idx < 0) throw new Error('fish sumiu no commit');
      const [fish] = fromProfile.fishBag.splice(idx, 1);
      fish.fav = false;
      toProfile.fishBag.push(fish);
    } else if (item.kind === 'material' || item.kind === 'potion' || item.kind === 'bait') {
      const fromBag = item.kind === 'material' ? fromProfile.materials
        : item.kind === 'potion' ? fromProfile.potions : fromProfile.baits;
      const toBag = item.kind === 'material' ? toProfile.materials
        : item.kind === 'potion' ? toProfile.potions : toProfile.baits;
      if ((fromBag[item.id] || 0) < item.qty) throw new Error('stack sumiu no commit');
      fromBag[item.id] -= item.qty;
      toBag[item.id] = clamp((toBag[item.id] || 0) + item.qty, 0, 9999);
    } else if (item.kind === 'lantern') {
      const idx = fromProfile.vertigoLanterns.indexOf(item.id);
      if (idx < 0) throw new Error('lamparina sumiu no commit');
      fromProfile.vertigoLanterns.splice(idx, 1);
      if (!toProfile.vertigoLanterns.includes(item.id)) {
        toProfile.vertigoLanterns.push(item.id);
      }
    } else if (item.kind === 'treasureMap') {
      const idx = fromProfile.treasureMaps.findIndex(m => m.uid === item.uid);
      if (idx < 0) throw new Error('mapa sumiu no commit');
      const [map] = fromProfile.treasureMaps.splice(idx, 1);
      toProfile.treasureMaps.push(map);
    }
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
        persistence: persistenceInfo(), protocol: PROTOCOL, caps: CAPS,
        requiredClientVersion: REQUIRED_CLIENT_VERSION, serverNow: now(),
        metrics: JSON.parse(JSON.stringify(metrics)),
        accounts: accounts.size, guilds: guilds.size, econLocked,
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
    conn.ip = (req.socket && req.socket.remoteAddress) || '';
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
  try { sweepCatchTickets(t); }
  catch (e) { console.error('[erro] catch sweeper:', e && e.message); }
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
  const shutdown = () => {
    console.log('[ocean-odyssey] encerrando...');
    saveStateNow('shutdown');
    releaseStateLock();
    server.close(() => process.exit(0));
    setTimeout(() => process.exit(0), 3000).unref();
  };
  process.on('SIGTERM', shutdown);
  process.on('SIGINT', shutdown);
  // boot assíncrono: lock + restore (local/externo) ANTES de aceitar conexões
  initPersistence().then(() => {
    server.listen(CFG.port, CFG.host, () => {
      console.log(`[ocean-odyssey] servidor v${VERSION} ouvindo em ${CFG.host}:${CFG.port} (health: GET /)`);
    });
  }).catch(e => {
    console.error('[ocean-odyssey] boot recusado:', e.message);
    process.exit(1);
  });
}

module.exports = { createServer, rooms, CFG, VERSION, originAllowed, ALLOWED_ORIGINS,
                   PROTOCOL, CAPS, CAT, accounts, accountsByPid, guilds, actSummary, sanitizeProfile,
                   verifyLedgerChain, dailySiteId, sitePos, profileFingerprint,
                   migrationEvidence, classifyMigration, nearDuplicateMigration,
                   catchTickets, activeTicketByAccount, analyzeCatchSamples,
                   publicCatchSession, ticketView, sweepCatchTickets,
                   coinsCapForLevel, replayCatchSession, makeCatchSession,
                   rodPassive, effectiveStats, fishBehavior, FISH_BEHAVIOR,
                   canonicalWeight, canonicalFishValue, boatHullOf,
                   boatRepairCost, metrics, TICKET_STATES,
                   TICKET_TRANSITIONS, TICKET_TERMINAL_STATES,
                   TICKET_ACTIVE_STATES, setTicketState, ticketResume, catchPreview,
                   normalizeTicketState, serializeTicket, restoreTicket,
                   clientVersionOk, REQUIRED_CLIENT_VERSION, defaultProfile,
                   ghostBagScheduleAt, isFilteredText, sanitizeTradeItems,
                   creatureScheduleAt, creatureSnapshot, coopMechPos, COOP_SITES, CREATURE_DEFS,
                   validateCatch, SPECIES, RARITIES, persistenceInfo, SECRET_CONDITIONS, secretCandidates,
                   saveStateNow, snapshotState, initPersistence };
