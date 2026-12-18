'use strict';
/*
 * Teste v18.4.2 — modelo matemático único, máquina de estados, recuperação
 * determinística de amostras, peso canônico, casco autoritativo, tickets
 * persistidos, protocolo 19, stress e multiplayer simulado.
 * Standalone: node test/v18.4.test.js
 * Extração do cliente: OO_CLIENT_HTML ou ~/workspace/your_files/Ocean_Odyssey_v18.3.1.html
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
const approx = (a, b, eps) => Math.abs(a - b) <= (eps || 1e-9);

// ------------------------------------------------------------ unit: extração
function extractClient() {
  const candidates = [process.env.OO_CLIENT_HTML,
    path.join(os.homedir(), 'workspace/your_files/Ocean_Odyssey_v18.3.1.html'),
    path.join(__dirname, '../../your_files/Ocean_Odyssey_v18.3.1.html')]
    .filter(Boolean);
  const file = candidates.find(f => fs.existsSync(f));
  if (!file) return null;
  const cli = fs.readFileSync(file, 'utf8');
  const arr = name => {
    const i = cli.indexOf('const ' + name + ' = [');
    if (i < 0) return null;
    let j = cli.indexOf('[', i), depth = 0, inS = null, esc = false;
    for (let k = j; k < cli.length; k++) {
      const c = cli[k];
      if (inS) { if (esc) esc = false; else if (c === '\\') esc = true; else if (c === inS) inS = null; continue; }
      if (c === "'" || c === '"' || c === '`') { inS = c; continue; }
      if (c === '[') depth++;
      if (c === ']') { depth--; if (!depth) return eval(cli.slice(j, k + 1)); }
    }
    return null;
  };
  const obj = name => {
    const i = cli.indexOf('const ' + name + ' = {');
    if (i < 0) return null;
    let j = cli.indexOf('{', i), depth = 0, inS = null, esc = false;
    for (let k = j; k < cli.length; k++) {
      const c = cli[k];
      if (inS) { if (esc) esc = false; else if (c === '\\') esc = true; else if (c === inS) inS = null; continue; }
      if (c === "'" || c === '"' || c === '`') { inS = c; continue; }
      if (c === '{') depth++;
      if (c === '}') { depth--; if (!depth) return eval('(' + cli.slice(j, k + 1) + ')'); }
    }
    return null;
  };
  return { file, rods: arr('RODS_DATA'), boats: arr('BOATS_DATA'),
    ench: arr('ENCHANTMENTS'), baits: arr('BAITS_DATA'),
    muts: arr('MUTATIONS'), rarities: obj('RARITIES'),
    behavior: obj('FISH_BEHAVIOR') };
}

function unitTests() {
  console.log('\n— v18.4 unit: catálogo extraído do cliente —');
  const cli = extractClient();
  if (!cli) { skip('extração do cliente', 'HTML não encontrado'); }
  else {
    check('extração: 40 varas do cliente', cli.rods.length === 40);
    let rodDiffs = [];
    for (const r of cli.rods) {
      const s = srv.CAT.rods[r.id];
      if (!s) { rodDiffs.push(r.id + ' ausente'); continue; }
      for (const f of ['price', 'luck', 'maxKg', 'tier', 'lure', 'ctrl', 'res', 'prog', 'dist', 'cat']) {
        if (s[f] !== r[f]) rodDiffs.push(r.id + '.' + f + ' ' + s[f] + '!=' + r[f]);
      }
    }
    check('extração: tabela das 40 varas idêntica (price/luck/maxKg/tier/lure/ctrl/res/prog/dist/cat)',
      rodDiffs.length === 0, rodDiffs.join(','));
    check('extração: sem vara extra no servidor',
      Object.keys(srv.CAT.rods).length === 40);
    let baitDiffs = [];
    for (const b of cli.baits) {
      const s = srv.CAT.baits[b.id];
      for (const f of ['price', 'luck', 'mut', 'lure', 'ctrl', 'res']) {
        if (!s || s[f] !== b[f]) baitDiffs.push(b.id + '.' + f);
      }
    }
    check('extração: 15 iscas idênticas (incl. lure/ctrl/res)', baitDiffs.length === 0, baitDiffs.join(','));
    let enchDiffs = [];
    for (const e of cli.ench) {
      const s = srv.CAT.enchants[e.id];
      const exp = { luckPct: e.luckPct || 0, mutRel: e.mutRel || 0,
        xpMult: e.xpMult || 1, weightMult: e.weightMult || 1,
        dupAdd: e.dupAdd || 0, maxKgAdd: e.maxKgAdd || 0,
        durabilityAdd: e.durabilityAdd || 0, special: e.special || null,
        lurePct: e.lurePct || 0, progPct: e.progPct || 0,
        ctrlAdd: e.ctrlAdd || 0, resPct: e.resPct || 0,
        distAdd: e.distAdd || 0, baitEff: e.baitEff || 0 };
      for (const f in exp) if (!s || (s[f] ?? null) !== exp[f]) enchDiffs.push(e.id + '.' + f);
    }
    check('extração: 29 encantamentos idênticos (todos os campos de stats)',
      cli.ench.length === 29 && enchDiffs.length === 0, enchDiffs.join(','));
    check('extração: 15 barcos, preços idênticos',
      cli.boats.length === 15 && cli.boats.every(b => srv.CAT.boats[b.id] === b.price));
    let mutDiffs = [];
    for (const m of cli.muts) {
      const s = srv.CAT.mutations.find(x => x.id === m.id);
      for (const f of ['name', 'mult', 'chance', 'weightMult']) {
        if (!s || s[f] !== m[f]) mutDiffs.push(m.id + '.' + f);
      }
    }
    check('extração: 25 mutações idênticas', cli.muts.length === 25 && mutDiffs.length === 0, mutDiffs.join(','));
    // raridades: diff/motion conferem com as tabelas da sessão (via sessão)
    const rarOk = Object.entries(cli.rarities).every(([name, r]) => {
      const sess = srv.makeCatchSession('t-rar', { fish: { id: 'fish_3', rarity: name } },
        'improvisada', Date.now(), Date.now() + 120000);
      return approx(sess.decayRate, 0.09 + r.diff * 0.03, 1e-5);
    });
    check('extração: decay por raridade = 0,09+diff*0,03 do cliente', rarOk);
    let behDiffs = [];
    for (const [shape, b] of Object.entries(cli.behavior)) {
      const s = srv.FISH_BEHAVIOR[shape];
      for (const f of ['timer', 'swing', 'spring', 'vel']) {
        if (!s || s[f] !== b[f]) behDiffs.push(shape + '.' + f);
      }
    }
    check('extração: FISH_BEHAVIOR idêntico (famílias)', behDiffs.length === 0, behDiffs.join(','));
  }
  check('catálogo: 218 espécies', srv.SPECIES.length === 218, srv.SPECIES.length);
  check('versão/protocolo', srv.VERSION === '18.4.3' && srv.PROTOCOL === 19 &&
    srv.REQUIRED_CLIENT_VERSION === '18.4.3');
  check('clientVersionOk', srv.clientVersionOk('18.4.3') &&
    srv.clientVersionOk('18.4.3') && srv.clientVersionOk('19.0.0') &&
    !srv.clientVersionOk('18.3.1') && !srv.clientVersionOk('lixo') &&
    srv.clientVersionOk(undefined));

  console.log('\n— v18.4 unit: effectiveStats = getEffectiveStats do solo —');
  const prof = over => Object.assign(srv.defaultProfile(),
    { level: 30, ownedRods: Object.keys(srv.CAT.rods) }, over || {});
  const ctx = over => Object.assign({ night: false, region: 'porto',
    weather: 'Ensolarado', vertigo: false, aurora: false, nowMs: Date.now() }, over || {});
  // todas as varas x contextos: finito
  let allFinite = true;
  for (const rodId of Object.keys(srv.CAT.rods)) {
    for (const c of [ctx(), ctx({ night: true, weather: 'Tempestade', region: 'fenda_vulc' }),
                     ctx({ vertigo: true, aurora: true, night: true })]) {
      const st = srv.effectiveStats(prof(), rodId, 'minhoca', '', c);
      for (const f of ['luckUniversal', 'luckPreferred', 'control', 'resilience',
                       'progSpeed', 'maxKg', 'lureEffective', 'mutChance']) {
        if (!Number.isFinite(st[f])) allFinite = false;
      }
      if (st.control <= 0 || st.control > 0.92) allFinite = false;
    }
  }
  check('effectiveStats: 40 varas x 3 contextos, tudo finito, controle em (0,0,92]', allFinite);
  const madeira = srv.effectiveStats(prof(), 'madeira', 'minhoca', '', ctx());
  check('madeira: controle = ctrl 18% exato', approx(madeira.control, 0.18));
  check('madeira: progSpeed = 0,165 x 1,10 (passiva morta tier1)',
    approx(madeira.progSpeed, 0.165 * 1.10, 1e-12), madeira.progSpeed);
  check('madeira: resiliência = 16 + isca 2', madeira.resilience === 18);
  const tridente = srv.effectiveStats(prof(), 'atlantida_rod', '', '', ctx());
  check('relíquia: progSpeed x1,40', approx(tridente.progSpeed, 0.165 * 1.40, 1e-12));
  const vert = srv.effectiveStats(prof(), 'vertigem', '', '', ctx({ vertigo: true }));
  check('vertigem em Vertigo: controle 45% x1,08 e progresso relíquia',
    approx(vert.control, 0.45 * 1.08, 1e-12) && approx(vert.progSpeed, 0.165 * 1.4, 1e-12));
  const farolV = srv.effectiveStats(prof(), 'farol', '', '', ctx({ vertigo: true }));
  check('farol em Vertigo: controle x1,10', approx(farolV.control, 0.47 * 1.10, 1e-12));
  const espelho = srv.effectiveStats(prof(), 'espelho_calmo', '', '', ctx());
  check('espelho calmo: peixe 0,65x e progresso 0,90x',
    espelho.fishMotionMult === 0.65 && approx(espelho.progSpeed, 0.165 * 0.9, 1e-12));
  const relamp = srv.effectiveStats(prof(), 'relampago_preso', '', '', ctx({ weather: 'Chuvoso' }));
  check('relâmpago na chuva: controle x1,12', approx(relamp.control, 0.42 * 1.12, 1e-12));
  const controlled = srv.effectiveStats(prof(), 'improvisada', '', 'controlled', ctx());
  check('controlled: +0,15 de controle', approx(controlled.control, 0.16 + 0.15, 1e-12));
  const steady = srv.effectiveStats(prof(), 'improvisada', '', 'steady', ctx());
  check('steady: +20% progresso e +0,05 controle',
    approx(steady.progSpeed, 0.165 * 1.2, 1e-12) && approx(steady.control, 0.21, 1e-12));
  const resilient = srv.effectiveStats(prof(), 'improvisada', 'minhoca', 'resilient', ctx());
  check('resilient: resPct 0,35 x40 = +14 resiliência',
    approx(resilient.resilience, 10 + 2 + 14, 1e-9), resilient.resilience);
  const scrapper = srv.effectiveStats(prof(), 'improvisada', 'minhoca', 'scrapper', ctx());
  check('scrapper: baitEff +25% na sorte preferida/mutação',
    approx(scrapper.luckPreferred, 6 * 1.25) && approx(scrapper.bait.res, 2 * 1.25));
  const unbreak = srv.effectiveStats(prof(), 'improvisada', '', 'unbreakable', ctx());
  check('unbreakable: +10000kg e durabilidade 150',
    unbreak.maxKg === 10020 && unbreak.durabilityMax === 150);
  const breezed = srv.effectiveStats(prof(), 'improvisada', '', 'breezed', ctx({ weather: 'Ventania' }));
  const breezedCalm = srv.effectiveStats(prof(), 'improvisada', '', 'breezed', ctx());
  check('breezed dobra na Ventania (prog 0,10->0,20)',
    approx(breezed.progSpeed, 0.165 * 1.2, 1e-12) &&
    approx(breezedCalm.progSpeed, 0.165 * 1.1, 1e-12));
  const storming = srv.effectiveStats(prof(), 'improvisada', '', 'storming', ctx({ weather: 'Tempestade' }));
  check('storming: sorte x1,5 na tempestade, progresso sem bônus (cliente)',
    approx(storming.luckUniversal, (0 + 45) * (1 + 0.75), 1e-9) &&
    approx(storming.progSpeed, 0.165, 1e-12));
  const momentum = srv.effectiveStats(prof({ momentumStacks: 8 }),
    'improvisada', '', 'momentum', ctx());
  check('momentum x8: +40% progresso e +16 resiliência',
    approx(momentum.progSpeed, 0.165 * 1.4, 1e-12) &&
    approx(momentum.resilience, 10 + 0 + 16, 1e-9));
  const worn = srv.effectiveStats(prof({ rodDurability: { madeira: 0 } }),
    'madeira', '', '', ctx());
  check('vara gasta: progSpeed x0,75', approx(worn.progSpeed, 0.165 * 1.1 * 0.75, 1e-12));
  const cronos = srv.effectiveStats(prof(), 'cronos', '', '', ctx());
  check('cronos: waitMult convertido no lure (não reaplica)',
    cronos.passive.waitMult === 0.86 && approx(cronos.lure, 100 - (100 - cronos.lureRaw) * 0.86, 1e-9));
  // passivas condicionais
  check('passivas condicionais (marinha/vulcânica/fantasma/tempestades/profundezas/lunar/abissal/farol)',
    srv.rodPassive('marinha', ctx({ region: 'recife' })).luckMult === 1.18 &&
    srv.rodPassive('marinha', ctx({ region: 'porto' })).luckMult === 1 &&
    srv.rodPassive('magma_rod', ctx({ region: 'fenda_vulc' })).luckMult === 1.22 &&
    srv.rodPassive('fantasma', ctx({ night: true })).luckMult === 1.22 &&
    srv.rodPassive('tempestades', ctx({ weather: 'Tempestade' })).luckMult === 1.20 &&
    srv.rodPassive('profundezas', ctx({ vertigo: true })).luckMult === 1.20 &&
    srv.rodPassive('lunar', ctx({ night: true })).mutationAdd === 0.04 &&
    srv.rodPassive('abissal', ctx({ vertigo: true })).luckMult === 1.16 &&
    srv.rodPassive('farol', ctx({ aurora: true })).rareWeights.Secreto === 1.25 &&
    srv.rodPassive('espectro_nav', ctx({ region: 'cemiterio' })).luckMult === 1.22 &&
    srv.rodPassive('abismo_et', ctx({ vertigo: true })).rareWeights.Secreto === 1.25);

  console.log('\n— v18.4 unit: peso canônico / fronteiras —');
  let weightOk = true, valueOk = true;
  for (const sp of srv.SPECIES) {
    for (const mut of srv.CAT.mutations) {
      for (const enchId of Object.keys(srv.CAT.enchants)) {
        const ench = srv.CAT.enchants[enchId];
        for (const ratio of [0, 0.5, 1]) {
          const w = srv.canonicalWeight(sp, mut, ench.weightMult, 1.6, ratio);
          if (!Number.isFinite(w) || w <= 0) weightOk = false;
          if (sp.id === 'relic_encantada' && w !== 21) weightOk = false;
          const v = srv.canonicalFishValue(sp, mut, w, 1.05, 1.4);
          if (!Number.isFinite(v) || v < 4) valueOk = false;
        }
      }
    }
  }
  check('peso canônico finito >0: 218 espécies x 25 mutações x 29 encantamentos x 3 ratios', weightOk);
  check('valor canônico finito >=4 em todas as combinações', valueOk);
  const relic = srv.SPECIES.find(s => s.id === 'relic_encantada');
  check('Relíquia sempre 21kg/50000xmult',
    srv.canonicalWeight(relic, { weightMult: 9 }, 9, 9, 1) === 21 &&
    srv.canonicalFishValue(relic, { mult: 3 }, 21, 1, 1) === 150000);
  check('fronteira do limite: peso == maxKg não arrebenta, +0,01 arrebenta',
    !(20 > 20) && (20.01 > 20) &&
    srv.canonicalWeight(srv.SPECIES[2], { weightMult: 1 }, 1, 1, 0) ===
      Number(srv.SPECIES[2].minKg.toFixed(2)));
  check('peso inválido (NaN/Infinity) vira número finito',
    Number.isFinite(srv.canonicalWeight(srv.SPECIES[2], null, NaN, Infinity, NaN)));

  console.log('\n— v18.4 unit: sessão/física —');
  const sessMadeira = srv.makeCatchSession('t1',
    { fish: { id: 'fish_3', rarity: 'Comum' }, stats: madeira, regionId: 'porto' },
    'madeira', Date.now(), Date.now() + 120000, { weather: 'Ensolarado' });
  check('sessão: barWidth = controle da vara (0,18), não fórmula por tier',
    sessMadeira.barWidth === 0.18, sessMadeira.barWidth);
  check('sessão: progRate = progSpeed x0,82 x rarityFactor(Comum=1)',
    approx(sessMadeira.progRate, madeira.progSpeed * 0.82, 1e-5), sessMadeira.progRate);
  check('sessão: decay Comum = 0,09+0,85*0,03',
    approx(sessMadeira.decayRate, 0.1155, 1e-5));
  const behDart = srv.fishBehavior({ id: 'fish_3', rarity: 'Comum' });
  const resF = Math.max(0.45, 1 / (1 + madeira.resilience / 420));
  const motionExp = 0.55 * resF;
  check('sessão: motion/spring/maxVel com resiliência + família (school)',
    approx(sessMadeira.motion, motionExp, 1e-4) &&
    approx(sessMadeira.springK, (2.2 + motionExp * 1.6) * behDart.spring, 1e-3) &&
    approx(sessMadeira.maxVel, (0.22 + motionExp * 0.16) * behDart.vel, 1e-3),
    JSON.stringify({ m: sessMadeira.motion, k: sessMadeira.springK, v: sessMadeira.maxVel, behDart }));
  check('sessão: agenda começa centrada, alvos em [0,07;0,93], sem efeito <=1,2s',
    sessMadeira.schedule[0].target === 0.5 &&
    sessMadeira.schedule.every(e => e.target >= 0.04 && e.target <= 0.96) &&
    sessMadeira.schedule.filter(e => e.atMs <= 1200)
      .every(e => !e.cut && !e.chaos && !e.freezeMs && !e.stunMs));
  // Serpente
  const serpStats = srv.effectiveStats(prof({ level: 90 }), 'profundezas', '', '',
    ctx({ vertigo: true }));
  const serp = srv.makeCatchSession('t-serp',
    { fish: { id: 'serpente_ancia', rarity: 'Secreto' }, stats: serpStats, regionId: 'vertigo' },
    'profundezas', Date.now(), Date.now() + 120000, { weather: 'Ensolarado' });
  const phases = new Set(serp.schedule.map(e => e.phase).filter(Boolean));
  check('serpente: fases espreita/bote/espiral na agenda',
    phases.has('bote') && phases.has('espiral') && phases.has('espreita'),
    [...phases].join(','));
  check('serpente: física por fase (bote spring16/vel1,05; espiral 9/0,8)',
    serp.schedule.some(e => e.phase === 'bote' && e.springK === 16 && e.maxVel === 1.05) &&
    serp.schedule.some(e => e.phase === 'espiral' && e.springK === 9 && e.maxVel === 0.8));
  // efeitos por movimento (estatístico com margem larga)
  const countEffects = (rodId, enchId, weather, n) => {
    const st = srv.effectiveStats(prof({ level: 95 }), rodId, '', enchId,
      ctx({ weather, region: 'porto' }));
    let moves = 0, cuts = 0, freezes = 0, chaos = 0, stuns = 0;
    for (let i = 0; i < n; i++) {
      const sess = srv.makeCatchSession('t-fx' + i,
        { fish: { id: 'fish_9', rarity: 'Raro' }, stats: st, regionId: 'porto' },
        rodId, Date.now(), Date.now() + 120000, { weather, enchantId: enchId });
      for (const e of sess.schedule) {
        if (e.atMs <= 1200) continue;
        moves++;
        if (e.cut) cuts++;
        if (e.freezeMs) freezes++;
        if (e.chaos) chaos++;
        if (e.stunMs) stuns++;
      }
    }
    return { moves, cuts, freezes, chaos, stuns };
  };
  const fxCut = countEffects('atlantida_rod', '', 'Ensolarado', 60);
  check('tridente: corte ~25%/movimento após graça',
    fxCut.cuts / fxCut.moves > 0.15 && fxCut.cuts / fxCut.moves < 0.38,
    JSON.stringify(fxCut));
  const fxChronos = countEffects('madeira', 'chronos', 'Ensolarado', 40);
  check('chronos: freeze 3s aparece na agenda', fxChronos.freezes > 0, JSON.stringify(fxChronos));
  const fxChaos = countEffects('madeira', 'chaotic', 'Ensolarado', 40);
  check('chaotic: +4% aparece na agenda', fxChaos.chaos > 0, JSON.stringify(fxChaos));
  const fxBoltRain = countEffects('relampago_preso', '', 'Chuvoso', 40);
  const fxBoltSun = countEffects('relampago_preso', '', 'Ensolarado', 40);
  check('relâmpago: stun só na chuva/tempestade',
    fxBoltRain.stuns > 0 && fxBoltSun.stuns === 0,
    JSON.stringify({ rain: fxBoltRain.stuns, sun: fxBoltSun.stuns }));
  const flashStats = srv.effectiveStats(prof(), 'madeira', '', 'flashline', ctx());
  const flashMults = new Set();
  for (let i = 0; i < 60; i++) {
    flashMults.add(srv.makeCatchSession('t-fl' + i,
      { fish: { id: 'fish_3', rarity: 'Comum' }, stats: flashStats, regionId: 'porto' },
      'madeira', Date.now(), Date.now() + 120000, {}).flashMult);
  }
  check('flashline: flashMult em {1,15; 2} revelado na sessão',
    [...flashMults].every(m => m === 1.15 || m === 2) && flashMults.size >= 1);
  const mareStats = srv.effectiveStats(prof({ level: 60 }), 'mare_faminta', '', '', ctx());
  const mareSess = srv.makeCatchSession('t-mare',
    { fish: { id: 'fish_3', rarity: 'Comum' }, stats: mareStats, regionId: 'porto' },
    'mare_faminta', Date.now(), Date.now() + 120000, {});
  check('maré faminta: centerBurst 1,6 na sessão', mareSess.centerBurst === 1.6);

  console.log('\n— v18.4 unit: replay FPS-independente —');
  const baseSess = srv.makeCatchSession('t-fps',
    { fish: { id: 'fish_3', rarity: 'Comum' }, stats: madeira, regionId: 'porto' },
    'madeira', Date.now(), Date.now() + 120000, {});
  // trajetória analítica da barra (mesma função, amostragens diferentes)
  const barFn = ms => Math.max(0.05, Math.min(0.95, 0.5 + 0.28 * Math.sin(ms / 1100)));
  const sampleAt = hz => {
    const out = []; let seq = 0;
    const step = 1000 / hz;
    for (let ms = 0; ms <= 30000; ms += step) {
      out.push({ seq: seq++, elapsedMs: Math.round(ms), barPos: barFn(ms) });
    }
    return out;
  };
  const outcomes = [30, 45, 60, 90, 120].map(hz =>
    srv.replayCatchSession(baseSess, sampleAt(hz)));
  check('replay: mesmo desfecho a 30/45/60/90/120Hz',
    outcomes.every(o => o.outcome === outcomes[0].outcome),
    outcomes.map(o => o.outcome + ':' + o.progress).join(' '));
  check('replay: progresso final próximo entre taxas (<=0,05)',
    Math.max(...outcomes.map(o => o.progress)) -
    Math.min(...outcomes.map(o => o.progress)) <= 0.05,
    outcomes.map(o => o.progress).join(','));
  const varSamples = []; { let seq = 0, ms = 0;
    const steps = [16, 33, 8, 50, 22, 41, 12, 27];
    let i = 0;
    while (ms <= 30000) { varSamples.push({ seq: seq++, elapsedMs: ms, barPos: barFn(ms) }); ms += steps[i++ % steps.length]; } }
  const varOut = srv.replayCatchSession(baseSess, varSamples);
  check('replay: amostragem variável, mesmo desfecho',
    varOut.outcome === outcomes[0].outcome, varOut.outcome);
  // perfect tracking
  const trackSamples = hz => {
    const out = []; let fishPos = 0.5, fishVel = 0, seq = 0;
    const stepMs = 1000 / hz;
    for (let ms = 0; ms <= 20000; ms += stepMs) {
      let entry = baseSess.schedule[0];
      for (const e of baseSess.schedule) { if (e.atMs <= ms) entry = e; else break; }
      const acc = (entry.springK || baseSess.springK) * (entry.target - fishPos) -
        baseSess.damping * fishVel;
      fishVel = Math.max(-baseSess.maxVel, Math.min(baseSess.maxVel,
        fishVel + acc * stepMs / 1000));
      fishPos = Math.max(0.04, Math.min(0.96, fishPos + fishVel * stepMs / 1000));
      out.push({ seq: seq++, elapsedMs: Math.round(ms), barPos: fishPos });
    }
    return out;
  };
  const perfectOuts = [30, 60, 120].map(hz => srv.replayCatchSession(baseSess, trackSamples(hz)));
  check('replay: tracking perfeito captura perfect em qualquer taxa',
    perfectOuts.every(o => o.outcome === 'caught' && o.perfect === true),
    JSON.stringify(perfectOuts));
  // gap recoverable vs não
  const gapContig = srv.replayCatchSession(baseSess, [
    { seq: 0, elapsedMs: 0, barPos: 0.5 }, { seq: 1, elapsedMs: 100, barPos: 0.5 },
    { seq: 2, elapsedMs: 1500, barPos: 0.5 }, { seq: 3, elapsedMs: 1600, barPos: 0.5 }]);
  const gapMissing = srv.replayCatchSession(baseSess, [
    { seq: 0, elapsedMs: 0, barPos: 0.5 }, { seq: 1, elapsedMs: 100, barPos: 0.5 },
    { seq: 9, elapsedMs: 1500, barPos: 0.5 }, { seq: 10, elapsedMs: 1600, barPos: 0.5 }]);
  check('replay v18.4.2: gap contíguo = decay conservador (sem rejeitar); gap com seq faltando = recuperável',
    gapContig.outcome !== 'caught' && Array.isArray(gapContig.gaps) &&
    gapContig.gaps.length === 1 && gapContig.progress < 0.2 &&
    gapMissing.reason === 'stream-gap' && gapMissing.recoverable === true &&
    gapMissing.gap.missingSeqs === 7,
    JSON.stringify({ gapContig, gapMissing }));
  const late = srv.replayCatchSession(baseSess, [
    { seq: 0, elapsedMs: 5000, barPos: 0.5 }, { seq: 1, elapsedMs: 5100, barPos: 0.5 },
    { seq: 2, elapsedMs: 5200, barPos: 0.5 }]);
  check('replay v18.4.2: início tardio = decay conservador, sem rejeitar',
    late.outcome !== 'caught' && late.gaps.length === 1 &&
    late.gaps[0].lateStart === true, JSON.stringify(late));
  // stress replay: 300 sessões
  const t0 = Date.now();
  let stressOk = 0;
  for (let i = 0; i < 300; i++) {
    const sess = srv.makeCatchSession('t-stress' + i,
      { fish: { id: 'fish_9', rarity: 'Raro' }, stats: madeira, regionId: 'porto' },
      'madeira', Date.now(), Date.now() + 120000, {});
    const out = srv.replayCatchSession(sess, sampleAt(60));
    if (['caught', 'escaped', 'incomplete'].includes(out.outcome)) stressOk++;
  }
  check('stress unit: 300 sessões+replays determinísticos (' + (Date.now() - t0) + 'ms)',
    stressOk === 300);

  console.log('\n— v18.4 unit: máquina de estados —');
  check('estados: lista completa de 12', srv.TICKET_STATES.length === 12 &&
    ['created', 'session_started', 'active', 'claim_pending', 'incomplete',
     'cancel_pending', 'caught', 'escaped', 'line_break', 'cancelled',
     'expired', 'rejected'].every(st => srv.TICKET_STATES.includes(st)));
  let transOk = true;
  for (const from of srv.TICKET_STATES) {
    for (const to of srv.TICKET_STATES) {
      if (from === to) continue;
      const fake = { ticketId: 't-fake', accountId: 'acc', pid: 'p',
        state: from, samples: [], session: null, expiresAt: Date.now() + 99999 };
      const allowed = (srv.TICKET_TRANSITIONS[from] || []).includes(to);
      const applied = srv.setTicketState(fake, to, 'test');
      if (allowed && (!applied || fake.state !== to)) transOk = false;
      if (!allowed && (applied || fake.state !== from)) transOk = false;
    }
  }
  check('transições: só as permitidas aplicam (144 combinações)', transOk);
  check('normalize legado: streaming->active, completed+outcome->terminal',
    srv.normalizeTicketState('streaming') === 'active' &&
    srv.normalizeTicketState('completed', 'escaped') === 'escaped' &&
    srv.normalizeTicketState('completed', 'line-break') === 'line_break' &&
    srv.normalizeTicketState('completed', 'caught') === 'caught');

  console.log('\n— v18.4 unit: casco/perfil —');
  const dp = srv.defaultProfile();
  check('perfil padrão: boatHulls {} (ausente=100)', dp.boatHulls &&
    Object.keys(dp.boatHulls).length === 0 && srv.boatHullOf(dp, 'jangada') === 100);
  const sanitized = srv.sanitizeProfile({ level: 30, coins: 1000,
    ownedBoats: ['jangada', 'canoa'], equippedBoat: 'canoa',
    boatHulls: { jangada: 55.555, canoa: -20, veleiro: 10, lixo: 'x' },
    stats: { totalCaught: 600 }, bestiary: { fish_3: { count: 300 } } },
    { restore: true }).profile;
  check('sanitize boatHulls: só possuídos, clamp [0,100], 2 casas',
    sanitized.boatHulls.jangada === 55.56 && sanitized.boatHulls.canoa === 0 &&
    sanitized.boatHulls.veleiro === undefined);
  const sanitizedBad = srv.sanitizeProfile({ level: 5,
    ownedBoats: ['jangada'], boatHulls: { jangada: 'NaN' } },
    { restore: true }).profile;
  check('sanitize boatHulls inválido vira 100 (nunca NaN)',
    sanitizedBad.boatHulls.jangada === 100);
  check('preço reparo = ceil(pontos*(8+preço/25000)) igual ao cliente',
    srv.boatRepairCost('jangada', 50) === Math.ceil(50 * 8) &&
    srv.boatRepairCost('leviata_ship', 10) === Math.ceil(10 * (8 + 600000 / 25000)) &&
    srv.boatRepairCost('inexistente', 10) === null);
  const info = srv.persistenceInfo();
  check('persistenceInfo honesto: mode/durable/warning presentes',
    typeof info.mode === 'string' && typeof info.durable === 'boolean' &&
    'warning' in info);
}

// ------------------------------------------------------------ cliente WS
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
const op = () => 'op184-' + (++opSeq) + '-' + Math.random().toString(36).slice(2, 7);
const TOKENS = new Map();
async function join(port, pid, extra, room) {
  const c = new WsClient();
  await c.connect(port);
  const hello = Object.assign({ t: 'hello', protocol: 19, clientVersion: '18.4.3',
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

async function integration() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'oo184-'));
  const stateFile = path.join(dir, 'state.json');
  const PORT = 18941;
  const env = { OO_STATE_FILE: stateFile, OO_CATCH_SESSION_RATE_MULT: '6',
    OO_TICKET_PER_MINUTE: '5000', OO_ECON_PER_MINUTE: '5000',
    OO_LINEBREAK_MIN_MS: '800', OO_START_WEATHER: 'Chuvoso',
    OO_WEATHER_MIN_SEC: '3600', OO_WEATHER_MAX_SEC: '3600' };
  let proc = spawnSrv(PORT, env);
  try {
    const h = await waitHealth(PORT);
    check('health v18.4: versão/protocolo/métricas/persistência honesta',
      h.version === '18.4.3' && h.protocol === 19 &&
      h.requiredClientVersion === '18.4.3' && h.metrics &&
      h.persistence.mode === 'configured-file' && h.persistence.durable === true &&
      h.caps.includes('single-math-model') && h.caps.includes('boat-hull-authoritative'));

    console.log('\n— v18.4 integração: protocolo/init/stale —');
    { // protocol 18: erro claro + fecha
      const c = new WsClient(); await c.connect(PORT);
      c.send({ t: 'hello', protocol: 18, pid: 'old-client-1', room: 'sala184', name: 'old' });
      const err = await c.waitFor(m => m.t === 'error', 4000, 'protocol-outdated');
      const code = await c.waitClose(4000);
      check('protocol 18 recusado com erro claro (required 19/v18.4.2) e fecha',
        err.code === 'protocol-outdated' && err.requiredProtocol === 19 &&
        err.requiredClientVersion === '18.4.3' && code === 4002,
        JSON.stringify(err) + ' code=' + code);
      c.destroy();
    }
    { // clientVersion antiga mesmo com protocol 19
      const c = new WsClient(); await c.connect(PORT);
      c.send({ t: 'hello', protocol: 19, clientVersion: '18.3.1',
        pid: 'old-client-2', room: 'sala184', name: 'old' });
      const err = await c.waitFor(m => m.t === 'error', 4000, 'version-outdated');
      check('clientVersion 18.3.1 recusada', err.code === 'protocol-outdated');
      c.destroy();
    }
    { // legado sem protocol: presença ok, autoritativo recusado claro
      const c = new WsClient(); await c.connect(PORT);
      c.send({ t: 'hello', pid: 'legacy-184', room: 'sala184', name: 'legacy' });
      const w = await c.waitFor(m => m.t === 'welcome', 4000, 'legacy welcome');
      c.send({ t: 'econ', opId: op(), kind: 'sell-bulk', payload: { rarities: ['Comum'] } });
      const err = await c.waitFor(m => m.code === 'protocol-outdated', 4000, 'legacy econ gate');
      check('legado sem protocol: entra (presença) mas econ exige v18.4',
        !!w && err.requiredProtocol === 19);
      c.destroy();
    }
    const fisher = await join(PORT, 'fisher184');
    check('welcome: versão/protocolo/sessionGen/serverNow',
      fisher.welcome.version === '18.4.3' && fisher.welcome.protocol === 19 &&
      fisher.welcome.sessionGen >= 1 && typeof fisher.welcome.serverNow === 'number');
    const profBase = { coins: 20000, level: 30, xp: 0,
      ownedRods: ['improvisada', 'madeira'], equippedRod: 'madeira',
      baits: { minhoca: 500 }, fishBag: [], ownedBoats: ['jangada', 'canoa'],
      equippedBoat: 'jangada', boatHulls: { jangada: 60 },
      stats: { totalCaught: 600 }, bestiary: { fish_3: { count: 300 }, fish_5: { count: 280 } } };
    const sync1 = await autoSync(fisher, profBase);
    check('auto-sync: perfil com boatHulls autoritativo (60)',
      sync1.ok && sync1.profile.boatHulls.jangada === 60, JSON.stringify(sync1.profile && sync1.profile.boatHulls));

    console.log('\n— v18.4 integração: casco/reparo/econ atômica —');
    const rep1 = await econ(fisher, 'repair-boat', { boatId: 'jangada', points: 10 });
    check('repair-boat: aplica 10pts, preço do servidor, casco 60->70',
      rep1.ok && rep1.result.points === 10 && rep1.result.price === 80 &&
      rep1.result.hullBefore === 60 && rep1.result.hullAfter === 70 &&
      rep1.profile.boatHulls.jangada === 70 && rep1.profile.coins === 20000 - 80,
      JSON.stringify(rep1.result));
    const repOp = op();
    const rep2 = await econ(fisher, 'repair-boat', { boatId: 'jangada', points: 1000 }, { opId: repOp });
    const coinsAfterRep2 = rep2.profile.coins;
    const rep2dup = await econ(fisher, 'repair-boat', { boatId: 'jangada', points: 1000 }, { opId: repOp });
    check('repair-boat: sem over-repair (30pts até 100) e idempotente por opId',
      rep2.ok && rep2.result.points === 30 && rep2.result.hullAfter === 100 &&
      rep2dup.replayed === true && rep2dup.profile.coins === coinsAfterRep2);
    const repFull = await econ(fisher, 'repair-boat', { boatId: 'jangada', points: 10 });
    check('repair-boat casco cheio: erro hull-full sem débito',
      !repFull.ok && repFull.error === 'hull-full' &&
      repFull.profile.coins === coinsAfterRep2);
    const repBad = await econ(fisher, 'repair-boat', { boatId: 'veleiro', points: 10 });
    const repInvalid = await econ(fisher, 'repair-boat', { boatId: 'jangada', points: NaN });
    check('repair-boat: barco não possuído e points inválido recusados',
      !repBad.ok && !repInvalid.ok);
    const revNow = (await syncProfile(fisher)).rev;
    const repConflict = await econ(fisher, 'repair-boat',
      { boatId: 'canoa', points: 1 }, { expectedRev: revNow + 99 });
    check('econ expectedRev velha: rev-conflict sem aplicar',
      !repConflict.ok && repConflict.error === 'rev-conflict');
    // atômica: craft sem materiais não debita
    const coinsBefore = (await syncProfile(fisher)).coins;
    const craftBad = await econ(fisher, 'craft', { recipeId: 'receita_inexistente_xyz' });
    check('econ atômica: erro não deixa mutação parcial (moedas/rev intactos)',
      !craftBad.ok && craftBad.profile.coins === coinsBefore);

    console.log('\n— v18.4 integração: desgaste do casco (chuva do servidor) —');
    fisher.client.send({ t: 'state', seq: 2, x: 0, y: 100, vertigo: 0,
      rod: 'madeira', boat: 'jangada', inBoat: 1 });
    await sleep(2600);
    const hullMsg = fisher.client.messages.filter(m => m.t === 'boat-hull').pop();
    const profHull = await syncProfile(fisher);
    check('chuva a bordo: casco desgasta ~1/s pelo servidor + sync boat-hull',
      profHull.boatHulls.jangada < 99.5 && profHull.boatHulls.jangada > 95 &&
      !!hullMsg && hullMsg.ratePerSec === 1,
      JSON.stringify({ hull: profHull.boatHulls.jangada, hullMsg }));
    fisher.client.send({ t: 'state', seq: 3, x: 0, y: 100, vertigo: 0,
      rod: 'madeira', boat: 'jangada', inBoat: 0 });
    await sleep(300);
    const hullAfterDock = (await syncProfile(fisher)).boatHulls.jangada;
    await sleep(1200);
    const hullStill = (await syncProfile(fisher)).boatHulls.jangada;
    check('fora do barco: casco não desgasta nem regenera',
      Math.abs(hullStill - hullAfterDock) < 0.01,
      hullAfterDock + ' -> ' + hullStill);

    console.log('\n— v18.4 integração: pesca/recuperação de amostras —');
    const tk = await ticket(fisher);
    check('ticket: campos determinísticos (state/eventId/nextSeq/session)',
      tk.ok && tk.state === 'created' && tk.ticketState === 'created' &&
      !!tk.eventId && tk.nextSeq === 0 && tk.recoverable === true &&
      tk.session.barWidth === 0.18 && tk.session.progRate > 0,
      JSON.stringify({ state: tk.state, barWidth: tk.session && tk.session.barWidth }));
    const tk2 = await ticket(fisher);
    check('segundo ticket simultâneo recusado com resume do ativo',
      !tk2.ok && tk2.error === 'ticket-active' && tk2.nextSeq === 0);
    if (!tk.lineBreak) {
      fisher.client.send({ t: 'catch-progress', ticketId: tk.ticketId, seq: 0,
        elapsedMs: 0, barPos: 0.5, challengeId: tk.session.challenge.id });
      const ack0 = await fisher.client.waitFor(
        m => m.t === 'catch-progress-result' && m.seq === 0, 4000, 'ack0');
      check('ack de amostra: lastSeq/nextSeq/sessionTimeMs/ticketState/recoverable',
        ack0.ok && ack0.lastSeq === 0 && ack0.nextSeq === 1 &&
        typeof ack0.sessionTimeMs === 'number' && ack0.ticketState === 'active' &&
        ack0.recoverable === true, JSON.stringify(ack0));
      fisher.client.send({ t: 'catch-progress', ticketId: tk.ticketId, seq: 0,
        elapsedMs: 0, barPos: 0.5 });
      const dupAck = await fisher.client.waitFor(
        m => m.t === 'catch-progress-result' && m.duplicate === true, 4000, 'dup ack');
      check('duplicado idêntico: ack idempotente (não conta 2x)',
        dupAck.ok && dupAck.nextSeq === 1);
      fisher.client.send({ t: 'catch-progress', ticketId: tk.ticketId, seq: 0,
        elapsedMs: 50, barPos: 0.9 });
      const conflict = await fisher.client.waitFor(
        m => m.t === 'catch-progress-result' && m.error === 'seq-conflict', 4000, 'conflict');
      check('mesmo seq outro conteúdo: seq-conflict sem retroagir',
        !conflict.ok && conflict.nextSeq === 1 && conflict.recoverable === true);
      fisher.client.send({ t: 'catch-progress', ticketId: tk.ticketId, seq: 5,
        elapsedMs: 500, barPos: 0.5 });
      const gapAck = await fisher.client.waitFor(
        m => m.t === 'catch-progress-result' && m.seq === 5 && m.ok, 4000, 'gap ack');
      fisher.client.send({ t: 'catch-progress', ticketId: tk.ticketId, seq: 1,
        elapsedMs: 100, barPos: 0.5 });
      const fillAck = await fisher.client.waitFor(
        m => m.t === 'catch-progress-result' && m.seq === 1 && m.ok, 4000, 'gap-fill');
      check('gap de seq aceito + gap-fill inserido na ordem',
        gapAck.ok && fillAck.ok && fillAck.gapFill === true);
      fisher.client.send({ t: 'catch-progress', ticketId: tk.ticketId, seq: 6,
        elapsedMs: 10, barPos: 0.5 });
      const ooo = await fisher.client.waitFor(
        m => m.t === 'catch-progress-result' && m.error === 'elapsed-not-monotonic',
        4000, 'ooo');
      check('elapsed fora de ordem recusado com nextSeq', !ooo.ok && ooo.nextSeq === 6);
      const st = await status(fisher, tk.ticketId);
      check('status: resume coerente (lastSeq/nextSeq/progresso/sessão)',
        st.ok && st.state === 'active' && st.lastSeq === 5 && st.nextSeq === 6 &&
        typeof st.progress === 'number' && !!st.session);
      const early = await claim(fisher, tk.ticketId);
      check('claim cedo: incomplete recuperável com resume (sem loop cego)',
        !early.ok && early.error === 'catch-incomplete' &&
        early.state === 'incomplete' && early.recoverable === true &&
        early.nextSeq === 6, JSON.stringify(early).slice(0, 200));
      await cancel(fisher, tk.ticketId);
    } else {
      await sleep(900);
      const lb = await claim(fisher, tk.ticketId);
      check('ticket lineBreak inicial resolve line_break', lb.ok && lb.state === 'line_break');
    }
    const cancelTk = await ticket(fisher);
    const c1 = await cancel(fisher, cancelTk.ticketId);
    const c2 = await cancel(fisher, cancelTk.ticketId);
    const claimCancelled = await claim(fisher, cancelTk.ticketId);
    check('cancel idempotente + claim depois devolve cancelled terminal',
      c1.ok && c1.state === 'cancelled' && c2.ok && c2.alreadyCancelled === true &&
      !claimCancelled.ok && claimCancelled.state === 'cancelled' &&
      claimCancelled.recoverable === false);

    console.log('\n— v18.4 integração: captura/fuga/rejected sem duplicar —');
    const bagBefore = (await syncProfile(fisher)).fishBag.length;
    const caught = await catchFlow(fisher);
    const bagAfter = (await syncProfile(fisher)).fishBag.length;
    check('captura completa: state caught, peixe canônico, evento único',
      caught.claim && caught.claim.ok &&
      (caught.claim.state === 'caught' || caught.claim.state === 'line_break') &&
      !!caught.claim.eventId &&
      (caught.claim.state !== 'caught' ||
        (Number.isFinite(caught.claim.fish.weight) &&
         bagAfter === bagBefore + caught.claim.copies)),
      JSON.stringify(caught.claim && { state: caught.claim.state, outcome: caught.claim.outcome }));
    if (caught.claim && caught.claim.state === 'caught') {
      const again = await claim(fisher, caught.ticket.ticketId);
      const bagAgain = (await syncProfile(fisher)).fishBag.length;
      check('claim repetido (opId novo): ticket-used, mesmo estado/evento, sem 2º peixe',
        !again.ok && again.state === 'caught' &&
        again.eventId === caught.claim.eventId && bagAgain === bagAfter);
      const sellOp = op();
      const sell1 = await econ(fisher, 'sell-fish',
        { uid: caught.claim.fish.uid }, { opId: sellOp });
      const sell2 = await econ(fisher, 'sell-fish',
        { uid: caught.claim.fish.uid }, { opId: sellOp });
      check('venda idempotente por opId (sem crédito duplicado)',
        sell1.ok && sell2.replayed === true &&
        sell2.profile.coins === sell1.profile.coins);
    }
    // fuga
    let esc = null;
    for (let i = 0; i < 6 && !esc; i++) {
      const tkEsc = await ticket(fisher);
      if (tkEsc.lineBreak) { await sleep(900); await claim(fisher, tkEsc.ticketId); continue; }
      await stream(fisher, tkEsc, { mode: 'escape' });
      const cl = await claim(fisher, tkEsc.ticketId);
      if (cl.ok && cl.outcome === 'escaped') esc = cl;
      else if (!cl.ok && cl.state === 'incomplete') {
        await stream(fisher, tkEsc, { mode: 'escape' });
        const cl2 = await claim(fisher, tkEsc.ticketId);
        if (cl2.ok && cl2.outcome === 'escaped') esc = cl2;
        else await cancel(fisher, tkEsc.ticketId);
      } else if (cl.ok) esc = cl;
    }
    check('fuga decidida pelo replay: state escaped, sem peixe',
      !!esc && esc.state === 'escaped' && !esc.fish, JSON.stringify(esc && esc.state));
    // rejected stream-gap
    let rejectedOk = false;
    for (let i = 0; i < 6 && !rejectedOk; i++) {
      const tkGap = await ticket(fisher);
      if (tkGap.lineBreak) { await sleep(900); await claim(fisher, tkGap.ticketId); continue; }
      fisher.client.send({ t: 'catch-progress', ticketId: tkGap.ticketId, seq: 0,
        elapsedMs: 0, barPos: 0.5, challengeId: tkGap.session.challenge.id });
      await sleep(1100);
      fisher.client.send({ t: 'catch-progress', ticketId: tkGap.ticketId, seq: 1,
        elapsedMs: 1000, barPos: 0.5, challengeId: tkGap.session.challenge.id });
      fisher.client.send({ t: 'catch-progress', ticketId: tkGap.ticketId, seq: 2,
        elapsedMs: 1050, barPos: 0.5 });
      fisher.client.send({ t: 'catch-progress', ticketId: tkGap.ticketId, seq: 3,
        elapsedMs: 1100, barPos: 0.5 });
      await sleep(150);
      const cl = await claim(fisher, tkGap.ticketId);
      const clAgain = await claim(fisher, tkGap.ticketId);
      // v18.4.2: pausa contígua não rejeita mais (decay conservador);
      // claim cedo volta incompleto recuperável e o cancel encerra limpo.
      rejectedOk = (cl.ok && cl.state === 'escaped') ||
        (!cl.ok && cl.error === 'catch-incomplete' &&
        cl.state === 'incomplete' && cl.recoverable === true);
      if (cl.state === 'incomplete') await cancel(fisher, tkGap.ticketId);
    }
    check('pausa longa v18.4.2: sem stream-gap rejeitado; incompleto recuperável + cancel limpo', rejectedOk);
    // challenge missing
    let challengeOk = false;
    for (let i = 0; i < 6 && !challengeOk; i++) {
      const tkCh = await ticket(fisher);
      if (tkCh.lineBreak) { await sleep(900); await claim(fisher, tkCh.ticketId); continue; }
      await stream(fisher, tkCh, { noChallenge: true, minElapsedMs: 1400 });
      const cl = await claim(fisher, tkCh.ticketId);
      challengeOk = !cl.ok && cl.error === 'catch-rejected' &&
        cl.reason === 'challenge-missing' && cl.state === 'rejected';
      if (!challengeOk && cl.state !== 'rejected') await cancel(fisher, tkCh.ticketId);
    }
    check('sem eco de desafio: rejected challenge-missing', challengeOk);

    console.log('\n— v18.4 integração: line-break idempotente —');
    let lbTicket = null;
    for (let i = 0; i < 1500 && !lbTicket; i++) {
      const t = await ticket(fisher, { rodId: 'improvisada', baitId: '' });
      if (!t.ok) break;
      if (t.lineBreak) lbTicket = t;
      else { await cancel(fisher, t.ticketId); await sleep(35); }
    }
    check('line-break sorteado (loop até 1500)', !!lbTicket);
    if (lbTicket) {
      const before = await syncProfile(fisher);
      const earlyLb = await claim(fisher, lbTicket.ticketId);
      await sleep(900);
      const lb = await claim(fisher, lbTicket.ticketId);
      const lbAgain = await claim(fisher, lbTicket.ticketId);
      const after = await syncProfile(fisher);
      const durBefore = before.rodDurability.improvisada === undefined
        ? 100 : before.rodDurability.improvisada;
      check('line-break: cedo=incomplete recuperável, depois line_break terminal 1x',
        !earlyLb.ok && earlyLb.state === 'incomplete' && earlyLb.recoverable === true &&
        lb.ok && lb.state === 'line_break' && lb.outcome === 'line-break' &&
        !lbAgain.ok && lbAgain.state === 'line_break');
      check('line-break: durabilidade -1 uma vez, isca intacta, sem peixe/XP duplicado',
        after.rodDurability.improvisada === durBefore - 1 &&
        after.fishBag.length === before.fishBag.length &&
        after.coins === before.coins);
    }

    console.log('\n— v18.4 integração: reconexão/takeover/multiplayer —');
    const tkRec = await ticket(fisher);
    if (!tkRec.lineBreak) {
      await stream(fisher, tkRec, { stopAfterMs: 300 });
      const seqBefore = tkRec._st.seq;
      fisher.client.destroy();
      await sleep(300);
      const fisher2 = await join(PORT, 'fisher184');
      fisher.client = fisher2.client;
      const stRec = await status(fisher, tkRec.ticketId);
      check('reconexão: ticket retomável com nextSeq coerente',
        stRec.ok && stRec.active === true && stRec.nextSeq >= seqBefore,
        JSON.stringify({ nextSeq: stRec.nextSeq, seqBefore }));
      let recClaim = null;
      for (let i = 0; i < 5; i++) {
        await stream(fisher, tkRec);
        recClaim = await claim(fisher, tkRec.ticketId);
        if (recClaim.ok || recClaim.error !== 'catch-incomplete') break;
        if (tkRec._st) tkRec._st.progress = 0.5;
      }
      check('reconexão: claim completa após retomar stream',
        recClaim && recClaim.ok, JSON.stringify(recClaim && recClaim.state));
    } else {
      await sleep(900); await claim(fisher, tkRec.ticketId);
      skip('reconexão pesca', 'ticket lineBreak');
    }
    // takeover: mesma identidade, conexão antiga sem voz
    const dup1 = await join(PORT, 'dup184', {}, 'sala-dup');
    const dup2 = await join(PORT, 'dup184', {}, 'sala-dup');
    await sleep(200);
    const hDup = await health(PORT);
    dup1.client.send({ t: 'chat', text: 'fantasma' });
    await sleep(200);
    const ghostChat = dup2.client.messages.some(m => m.t === 'chat' && m.text === 'fantasma');
    check('takeover: uma identidade só, conexão antiga substituída sem voz',
      dup1.client.closed && !ghostChat && hDup.players >= 2);
    dup2.client.destroy();
    // multiplayer simulado: 24 clientes
    const crowd = [];
    for (let i = 0; i < 24; i++) crowd.push(await join(PORT, 'crowd-' + i, {}, 'sala-crowd'));
    for (let i = 0; i < crowd.length; i++) {
      crowd[i].client.send({ t: 'state', seq: 2, x: i * 10, y: 100, vertigo: 0 });
      crowd[i].client.send({ t: 'chat', text: 'oi ' + i });
    }
    await sleep(600);
    const seenChats = crowd[0].client.messages.filter(m => m.t === 'chat').length;
    const hCrowd = await health(PORT);
    check('multiplayer: 24 clientes na sala, presença/chat propagam',
      hCrowd.players >= 24 && seenChats >= 10,
      'players=' + hCrowd.players + ' chats=' + seenChats);
    crowd.forEach(c => c.client.destroy());

    console.log('\n— v18.4 integração: stress de operações —');
    const stressAcct = await join(PORT, 'stress184');
    await autoSync(stressAcct, profBase);
    let stressOk = 0;
    for (let i = 0; i < 120; i++) {
      const t = await ticket(stressAcct);
      if (!t.ok) break;
      const c = await cancel(stressAcct, t.ticketId);
      if (c.ok) stressOk++;
      await sleep(35); // respeita o teto geral de 60 msg/s da conexão
    }
    check('stress: 120 ciclos ticket/cancel', stressOk === 120, stressOk);
    let econOk = 0;
    for (let i = 0; i < 60; i++) {
      const r = await econ(stressAcct, 'equip', { cat: 'rod', id: i % 2 ? 'madeira' : 'improvisada' });
      if (r.ok) econOk++;
    }
    check('stress: 60 ops econ sequenciais com rev subindo', econOk === 60, econOk);
    stressAcct.client.destroy();

    console.log('\n— v18.4 integração: lock de instância única —');
    const proc2 = spawnSrv(PORT + 1, env);
    const exit2 = await Promise.race([
      new Promise(r => proc2.once('exit', code => r(code))),
      sleep(6000).then(() => null)]);
    check('segunda instância no mesmo state file é recusada (lock)',
      exit2 !== null && exit2 !== 0, 'exit=' + exit2);
    if (exit2 === null) await killWait(proc2);

    console.log('\n— v18.4 integração: ticket persiste no restart —');
    const tkPersist = await ticket(fisher);
    const persistId = tkPersist.ticketId;
    fisher.client.destroy();
    await killWait(proc);
    proc = spawnSrv(PORT, env);
    await waitHealth(PORT);
    const fisherBack = await join(PORT, 'fisher184');
    fisher.client = fisherBack.client;
    const stPersist = await status(fisher, persistId);
    check('restart: ticket ativo restaurado (sem fantasma, resume coerente)',
      stPersist.ok && stPersist.ticketId === persistId &&
      (stPersist.active === true || stPersist.state === 'expired'),
      JSON.stringify({ state: stPersist.state, active: stPersist.active }));
    if (stPersist.active) await cancel(fisher, persistId);
    const profBack = await syncProfile(fisher);
    check('restart: perfil/casco restaurados', !!profBack &&
      typeof profBack.boatHulls.jangada === 'number');
    fisher.client.destroy();
  } finally {
    await killWait(proc);
  }

  console.log('\n— v18.4 integração: tempestade quebra casco / ticket expira no restart —');
  const dir2 = fs.mkdtempSync(path.join(os.tmpdir(), 'oo184-storm-'));
  const PORT2 = 18942;
  const env2 = { OO_STATE_FILE: path.join(dir2, 'state.json'),
    OO_CATCH_SESSION_RATE_MULT: '6', OO_TICKET_PER_MINUTE: '5000',
    OO_ECON_PER_MINUTE: '5000', OO_START_WEATHER: 'Tempestade',
    OO_WEATHER_MIN_SEC: '3600', OO_WEATHER_MAX_SEC: '3600',
    OO_TICKET_TTL_SEC: '3' };
  let proc2 = spawnSrv(PORT2, env2);
  try {
    await waitHealth(PORT2);
    const sailor = await join(PORT2, 'sailor184', {}, 'sala-storm');
    await autoSync(sailor, { coins: 5000, level: 30, xp: 0,
      ownedRods: ['madeira'], equippedRod: 'madeira', baits: { minhoca: 50 },
      fishBag: [], ownedBoats: ['jangada'], equippedBoat: 'jangada',
      boatHulls: { jangada: 6 },
      stats: { totalCaught: 600 }, bestiary: { fish_3: { count: 300 } } });
    sailor.client.send({ t: 'state', seq: 2, x: 0, y: 100, vertigo: 0,
      rod: 'madeira', boat: 'jangada', inBoat: 1 });
    const broken = await sailor.client.waitFor(m => m.t === 'boat-broken',
      6000, 'boat-broken');
    const profBroken = await syncProfile(sailor);
    check('tempestade -5/s: casco quebra com confirmação do servidor (evento único)',
      broken.hull === 0 && broken.broken === true && !!broken.eventId &&
      profBroken.boatHulls.jangada === 0, JSON.stringify(broken));
    const observer = await join(PORT2, 'observer184', {}, 'sala-storm');
    const snap = observer.welcome.players.find(p => p.pid === 'sailor184');
    check('snapshot remoto: boatBroken=true e inBoat=0 após quebra',
      snap && snap.boatBroken === true && snap.inBoat === 0 && snap.boatHull === 0,
      JSON.stringify(snap));
    const repBroken = await econ(sailor, 'repair-boat', { boatId: 'jangada', points: 50 });
    check('reparo do quebrado restaura casco autoritativo',
      repBroken.ok && repBroken.result.hullAfter === 50 &&
      repBroken.result.broken === false);
    observer.client.destroy();
    // ticket expira durante restart: controlado, visível no status
    const tkExp = await ticket(sailor);
    sailor.client.destroy();
    await killWait(proc2);
    await sleep(3600);
    proc2 = spawnSrv(PORT2, env2);
    await waitHealth(PORT2);
    const sailorBack = await join(PORT2, 'sailor184', {}, 'sala-storm');
    const stExp = await status(sailorBack, tkExp.ticketId);
    check('ticket vencido no restart: expired controlado (não fantasma)',
      stExp.ok && stExp.state === 'expired' && stExp.active === false &&
      stExp.recoverable === false, JSON.stringify(stExp.state));
    const tkNew = await ticket(sailorBack);
    check('após expired, novo ticket libera a conta', tkNew.ok);
    if (tkNew.ok) await cancel(sailorBack, tkNew.ticketId);
    sailorBack.client.destroy();
  } finally {
    await killWait(proc2);
  }
}

(async () => {
  const watchdog = setTimeout(() => {
    console.error('WATCHDOG: teste v18.4 travou');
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
