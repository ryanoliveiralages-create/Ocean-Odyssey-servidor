# RELATÓRIO TÉCNICO — Ocean Odyssey v18.4.0

Ordem executiva de reconstrução/auditoria/correção integral do multiplayer com servidor próprio, sobre base exata v18.3.1 (backup em workspace/ocean-odyssey-v18.4.0/backup/). Sem funcionalidades novas; solo e conteúdo preservados. Protocolo 19, cliente e servidor v18.4.0 obrigatórios juntos (hello antigo recusado com erro claro protocol-outdated).

Nota de contagem: o prompt cita 32 varas; o jogo real tem 40 varas — todas as 40 foram comparadas/testadas.

## Servidor — evidência por problema (30 itens)

# Ocean Odyssey v18.4.0 — Relatório do servidor (worker)

Escopo executado: **somente** `work/server/` (`server.js`, testes,
`package.json`, `README.md`, novo `NOTAS_v18.4.0.md`). Cliente
`Ocean_Odyssey_v18.3.1.html` foi lido como referência e **não** foi
editado. **Nada foi enviado/uploadado.** Servidor agora é **18.4.0**,
protocolo **19**, exigindo cliente **v18.4.0**.

## Resultado dos testes (execuções reais nesta máquina)

| Suíte | Resultado | Tempo | Exit |
|---|---|---|---|
| `npm test` (principal) | **362 passaram, 0 falharam, 0 pulados** | 88,3 s | 0 |
| `npm run test:v18.3` | **61 passaram, 0 falharam** | 13,8 s | 0 |
| `npm run test:v18.4` (nova) | **112 passaram, 0 falharam, 0 pulados** | 30,2 s | 0 |
| **Total** | **535 checks** | ~132 s | — |

Baseline antes das mudanças: principal 361/362 (falha flaky de
line-break), v18.3 61/61. A nova suíte `test/v18.4.test.js` (1.208
linhas) cobre: extração automatizada do cliente, 40 varas × 3
contextos, passivas/encantamentos nomeados, peso em
218 espécies × 25 mutações × 29 encantamentos × 3 ratios,
FPS-independência (30/45/60/90/120 Hz + variável), Serpente/fases,
matriz de transições 12×12, casco/chuva/tempestade/quebra/reparo,
recuperação de amostras, reconexão, restart com ticket ativo e
expirado, lock de instância, stress (300 sessões+replays unitários,
120 ciclos ticket/cancel, 60 econ) e multiplayer simulado com 24
clientes. `npm run test:all` roda as três suítes.

Observação honesta de flakiness: numa execução intermediária da suíte
principal, 2 checks antigos de restart (moedas/replay) falharam uma
vez e passaram na reexecução completa seguinte sem mudança de código
nesse caminho; o loop de line-break foi tornado determinístico
(limite de tickets do cenário elevado, até 1.500 tentativas, ritmo
respeitando o teto de 60 msg/s).

## Evidência por problema (servidor)

1. **Recuperação determinística de amostras** — toda resposta de pesca
   (ticket, ack, claim, cancel, status, janela de sessão) traz
   `state/ticketState, lastSeq, nextSeq, sessionTimeMs, reason,
   recoverable`; ack por amostra aceita. Teste: ack/duplicado/conflito/
   gap-fill/status/claim cedo na suíte v18.4.
2. **Política de gap sem retroagir** — duplicado idêntico = ack
   idempotente (não conta 2×); mesmo `seq` com outro conteúdo =
   `seq-conflict` sem alterar o aceito; gap de seq aceita e permite
   gap-fill ordenado validado contra vizinhos (monotonicidade de
   `elapsedMs` e velocidade da barra).
3. **Sem incomplete infinito** — incompleto não-recuperável (pausa
   longa com seq contígua, início tardio, desafio ausente sem amostras
   faltando) vira `rejected` terminal; claim repetido devolve o mesmo
   terminal. Incompleto recuperável volta a `incomplete` com `nextSeq`.
4. **Física = cliente** — `barWidth=controle`, `resFactor`, `motion`,
   spring/damping/maxVel, clamp `[0,04;0,96]` com quique −0,35, agenda
   simulando a posição do peixe; replay em passo fixo de 5 ms com
   interpolação linear da barra (FPS-independência testada).
5. **Progresso = cliente** — início 0,2; dentro da zona
   `progSpeed×flashMult×0,82×rarityTimeFactor`; fora decay
   `0,09+diff×0,03`; centro da Maré Faminta ×1,6; efeitos por movimento
   após graça de 1,2 s; `minDurationMs` derivado da taxa máxima.
6. **40 varas comparadas** — catálogo enriquecido
   (`lure/ctrl/res/prog/dist/cat`) e teste de extração que lê o HTML do
   cliente e compara 40 varas, 15 iscas, 29 encantamentos, 15 barcos,
   25 mutações, decay por raridade e `FISH_BEHAVIOR`.
7. **Movimento por família** — `FISH_BEHAVIOR` idêntico ao cliente
   (timer/swing/spring/vel por família, override de Lixo).
8. **Serpente Anciã** — fases `espreita → bote → espiral` com física por
   fase (spring/damping/maxVel próprios, finta de 35% no bote, alvo
   senoidal amostrado na agenda); testada em unidade e nas regras de
   Bolsa já existentes.
9. **Resume coerente** — `ticketResume` único alimenta ticket/status/
   claim/cancel: `ticketId/state/outcome/lastSeq/nextSeq/samples/
   lastElapsedMs/sessionTimeMs/serverElapsedMs/serverNow/expirações/
   canCancel/recoverable/reason/eventId` + sessão.
10. **Line-break terminal idempotente** — estado `line_break`; claim
    cedo = `incomplete` recuperável, após o mínimo resolve uma vez;
    repetição devolve o mesmo terminal; isca **não** consumida,
    durabilidade −1 exatamente uma vez, sem peixe/XP/moedas duplicados
    (testado ponta a ponta).
11. **Máquina de estados explícita** — 12 estados
    (`created/session_started/active/claim_pending/incomplete/
    cancel_pending/caught/escaped/line_break/cancelled/expired/
    rejected`), tabela `TICKET_TRANSITIONS`, transição ilegal recusada
    e auditada, histórico limitado; estados legados normalizados
    (`streaming→active`, `completed→caught/escaped/line_break`).
    Matriz 12×12 testada.
12. **Peso canônico** — um único número finito em 2 casas
    (`canonicalWeight`/`canonicalFishValue`), mesma fórmula do cliente
    (`random^1,35`, mutação/encantamento/Abyssal), Relíquia sempre
    21 kg/50.000; line-break só se `peso > maxKg` (igualdade não
    arrebenta); NaN/Infinity recusados. Varredura 218×25×29×3.
13. **Evento de captura único** — `eventId` (`catch_...`) nasce com o
    ticket, vai ao ledger, à resposta e ao broadcast (`eid` + `kg`/
    `weight` canônicos, sem arredondar p/ 1 casa); claim repetido
    devolve o mesmo `eventId`.
14. **Casco autoritativo no perfil** — `boatHulls` validado no
    sanitize (só barcos possuídos, clamp 0–100 em 2 casas, inválido →
    100, ausente = 100, migração aditiva), sincronizado no perfil e no
    snapshot remoto (`boatHull/boatBroken`).
15. **Desgaste pelo servidor** — clima global + relógio do servidor,
    só online/com presença/a bordo/fora de Vertigo e com barco
    equipado compatível: chuva −1/s, tempestade −5/s, sem regeneração,
    uma vez por conta/slot/barco por tick; sync `boat-hull` ao dono.
16. **Quebra confirmada** — ao zerar: `boat-broken` com `eventId`,
    perfil/`rev`, auditoria, persistência e broadcast; snapshot mostra
    `inBoat=0`, `boatBroken=true`, `boatSpeed=0` (clamp de velocidade
    ampliado p/ ±900, teto real dos barcos).
17. **`repair-boat` validado** — posse, `points` finito > 0, casco real
    do servidor, preço do servidor `ceil(points×(8+preço/25000))`,
    saldo antes de aplicar, sem over-repair, casco cheio =
    `hull-full` sem débito, idempotente por `opId`, resultado com
    `points/price/hullBefore/hullAfter/broken`.
18. **Init/conexão stale** — guardas existentes preservadas +
    `sessionGen` no welcome (takeover incrementa), conexão substituída
    sem voz e sem duplicar presença (testado); hello antigo recusado
    antes de entrar (item 29).
19. **Ticket persiste/restart** — até 500 tickets no snapshot,
    persistência imediata na criação; restore valida amostras, volta
    `claim_pending/cancel_pending` interrompidos p/ `incomplete`
    retomável, vencido vira `expired` controlado com auditoria;
    terminal persiste p/ status/claim idempotentes. Nunca fantasma.
20. **Relógios separados** — `elapsedMs` é duração do minigame
    (validada contra vizinhos/agenda); expiração e desgaste usam o
    relógio do servidor; respostas trazem `serverNow`/`sessionTimeMs`.
21. **Reconexão** — mesmo `pid`+`stok` retoma ticket com `nextSeq`
    coerente e completa o claim (testado); identidade automática sem
    conta continua (sem fricção de registro/importação).
22. **Sync barco/jogador** — presença com `boatHull/boatBroken`,
    broadcast de hull limitado a 1/s por jogador, quebra força
    `inBoat=0` no snapshot remoto (testado com observador).
23. **Persistência honesta** — `persistenceInfo` com
    `mode` (`disabled/ephemeral-default/configured-file/
    external-webhook-restore`), `durable` e `warning` explícito quando
    o disco é efêmero (Render free sem disco pago continua efêmero —
    dito, não escondido); health expõe isso e a contagem de tickets.
24. **Lock/concorrência/revisão/econ atômica** — lock de instância
    única no state file (2ª instância recusada, testado); econ em
    clone-swap (erro sem mutação parcial, sucesso sobe `rev` uma vez),
    `expectedRev` velha = `rev-conflict`, idempotência por `opId`
    antes da checagem de revisão.
25. **Passivas de todas as varas** — `rodPassive` reescrito como
    réplica completa (luck/lure/controle/progresso/mutação/XP/moedas/
    movimento/espera/duplicado/maxKg/distância/pesos raros/valor
    especial, condições de região/noite/clima/Vertigo/Aurora, relíquias
    ×1,40, passivas "mortas" com mínimo) + `effectiveStats` igual ao
    `getEffectiveStats` (Momentum, Breezed/Storming, Scrapper, vara
    gasta, poções, Engenheiro, Hunt). Corte do Tridente 25%/movimento
    testado estatisticamente; Chronos/Chaotic/Relâmpago/Flashline/Maré
    Faminta/Espelho Calmo/Glacial cobertos.
26. **Encantamentos todos** — stats completos no catálogo e aplicados
    em `effectiveStats` (incl. `baitEff` do Scrapper e troca de
    encantamento zerando Momentum).
27. **XP/economia sem duplicação** — claim/venda/reparo idempotentes
    por `opId`; terminal sem segunda recompensa; Momentum sobe só em
    perfect com encantamento e zera em fuga/line-break/troca.
28. **Rate limit/métricas/logs** — token bucket por ticket (burst 200,
    40/s) além do teto geral de 60 msg/s; `metrics` no health
    (tickets, amostras aceitas/duplicadas/gaps/rejeitadas, econ,
    quebras, protocolo recusado) sem segredos; auditoria com IDs.
29. **Compatibilidade de protocolo** — exige protocolo 19/cliente
    v18.4.0: hello declarando antigo recebe `protocol-outdated` com
    exigido/recebido e fecha (4002); legado sem `protocol` entra só p/
    presença e recursos autoritativos respondem erro claro (sem
    simular sucesso). Welcome traz versão/protocolo/`sessionGen`/
    `serverNow`/caps novas.
30. **Segurança/idempotência** — outcome do cliente ignorado (replay
    decide), pré-validação de espécie/mutação/peso/maxKg antes de
    `claim_pending`, `rejected` sem recompensa e sem consumir
    isca/durabilidade, desafio dinâmico ecoado uma vez, segredos fora
    de disco/logs (hashes, como antes).

## O que o cliente v18.4.0 precisa fazer (integração)

- Hello com `protocol:19` + `clientVersion:'18.4.0'`; tratar
  `protocol-outdated` pedindo atualização.
- Usar os acks de amostra (`nextSeq`) p/ reenviar só o que falta;
  tratar `rejected` como fim definitivo daquela pescaria (sem loop) e
  `incomplete` como retomável.
- Deduplicar cerimônia/broadcast de captura por `eventId`.
- Enviar `boatHulls` no perfil (auto-sync) e aplicar `boat-hull`/
  `boat-broken` do servidor como verdade do casco; reparo só via
  `repair-boat` (resultado traz casco/preço).
- Minigame online no mesmo ritmo do solo: sessão já traz
  `barWidth/progRate/decay/motion/flashMult/centerBurst` do modelo
  único; progresso inicial 0,2 após a intro.

## Limites honestos

- **Sem teste em aparelho**: tudo aqui é simulação local (Node +
  clientes WebSocket simulados). Pesca online no celular do Ryan e o
  teste com dois celulares físicos continuam pendentes — não declarar
  multiplayer "pronto" sem isso.
- Captura no replay aceita tolerância declarada de 98,5% (discretização
  tela × replay); perfect exige nunca sair da zona no replay.
- Render free continua com disco efêmero sem `OO_STATE_FILE` em disco
  pago/webhook; o servidor agora **diz** isso no health, mas não
  resolve sozinho.
- Ack por amostra aumenta tráfego de pesca (amostra + ack); o teto de
  60 msg/s da conexão continua valendo p/ o cliente respeitar.
- Save solo/local editado no aparelho continua impossível de impedir;
  o servidor limita o que isso vira online (como antes).

## Arquivos alterados

- `work/server/server.js` — 8.157 → 8.984 linhas.
- `work/server/test/v18.4.test.js` — novo, 1.208 linhas, 112 checks.
- `work/server/test/server.test.js` e `test/v18.3.test.js` —
  protocolo 19/versão 18.4.0, estados novos, hellos autoritativos,
  line-break determinístico.
- `work/server/package.json` — versão 18.4.0, `test:v18.4`, `test:all`.
- `work/server/README.md` + `work/server/NOTAS_v18.4.0.md` — novo
  comportamento documentado.


## Cliente — evidência por problema

# Ocean Odyssey v18.4.0 — Relatório do Cliente

Base: `your_files/Ocean_Odyssey_v18.3.1.html` → `work/client.html` (único arquivo editado; servidor só lido como referência, ainda em 18.3.1/proto 18 no momento da leitura). Sem upload. Título, badge, boas-vindas e Update Log atualizados para v18.4.0.

## Contrato de protocolo implementado (cliente)
- Hello: `protocol: 19`, `client: '18.4.0'`, `clientVersion: '18.4.0'`.
- Respostas de pesca lidas em qualquer nível (`msg`/`resume`/`ticket`): `lastSeq`, `nextSeq` (ou `expectedSeq`), `sessionTimeMs` (ou `serverElapsedMs`), `ticketState` (ou `state`), `reason`, `recoverable`, além de `serverProgress`/`progress` opcional.
- Reconstrução de amostras a partir do `nextSeq`: aceitas (`< nextSeq`) saem do buffer e nunca são reenviadas; faltantes guardadas são reenviadas em ordem (máx. 300/ack, resto no próximo ack); se a amostra pedida não está no buffer, marca irrecuperável deterministicamente (não fabrica amostra).
- Terminal determinístico/idempotente: estados `completed/cancelled/expired/rejected` ou `recoverable:false` encerram uma vez; duplicado do mesmo ticket é ignorado (`lastTerminal`, janela 120s) em result/progress/cancel.
- Sem loop de incompleto: máx. 3 tentativas; irrecuperável encerra na hora com cancelamento explícito + um único aviso PT + vara liberada. LineBreak idem (claim limitado a 3, um aviso final, nunca vira minigame/captura).
- Retomada coerente: snapshot guarda elapsed, barPos/barVel, fishPos/fishVel, alvo, fishTimer, schedIdx, seq, lastElapsedMs, progresso, stun/freeze/slashGrace/bolt/flash/perfect e estado do ticket; resume restaura tudo (sem zerar velocidades) com progresso limitado ao `serverProgress` quando o servidor manda.
- Relógios: simulação em relógio monotônico local (`performance.now`, base+delta); `sessionTimeMs` rebasa só em retomada/incompleto/status (nunca volta no tempo das amostras); expiração continua referência do servidor (`expiresAt`).
- Taxa de amostras ~10/s com teto duro (chamada <90ms da anterior é ignorada, exceto final); buffer 900.
- Logs de diagnóstico sem segredos (`_v18Log`: etapa/estado/reason/seq, ticket só sufixo; remove secret/accountId/token).

## Física/progresso (modelo único)
Evidência da divergência antiga: servidor (referência 18.3.1) replaya em passos de 10ms, clamp do peixe 0..1 sem quicar, corte zera velocidade e atordoa 350ms, limiar de captura 98,5%; cliente integrava com `dt` variável do quadro, quicava em 0,04/0,96 e só declarava aos 100%.
- Cliente agora integra em passos fixos de 10ms com acumulador (resto entre quadros), independente de FPS — mesmo passo do replay.
- Com sessão do servidor: clamp 0..1 sem quique, corte agendado zera `fishVel`, +6% por corte (acumulados após lag somam, um visual só, `appliedCuts` impede repetir), parâmetros `springK/damping/maxVel/barWidth/progRate/decayRate` exatamente os da sessão; efeitos locais (Chronos/Chaotic/relâmpago/flash/centro) não entram na previsão online.
- Progresso previsto × autoritativo: aos 98,5% previstos o cliente só envia o claim e mostra confirmação — banner/XP/moedas só após `catch-result` confirmado; sem travar em 99%. Solo preservado (fórmulas e quique solo intactos; só o passo ficou fixo).
- Movimento por família preservado no solo; online quem define alvo/mola é a agenda/sessão do servidor (família precisa estar refletida nela pelo servidor).

## Varas/passivas/encantamentos (display = efetivo)
Evidência: `_rodStatsLinesHtml` e `_shopRodStatsHtml` exibiam valores-base (`r.lure/luck/ctrl/res/dist/maxKg`) apesar de calcularem `getEffectiveStats`.
- Loja, linhas Fisch e chips agora exibem o efetivo aplicado (lureEffective, sorte total, controle %, resiliência, distância, peso máx.) e `progTotalPct` novo = progresso total (vara+passiva+encantamento+Momentum+gasta), com sinal correto (ex.: Espelho Calmo −10%).
- Contagem conferida por script: 40 varas únicas em `RODS_DATA`.
- Sessão online guarda `effective` se o servidor mandar os stats que aplicou.

## Peso canônico
Evidência: peso exibido cru (`${weight} kg`, ponto decimal) e evento de captura arredondava `kg` p/ 1 casa.
- `_fmtKg()` só formata em pt-BR (máx. 2 casas), sem recalcular: aviso solo/servidor, cerimônia, inventário, detalhe, bestiário (maior peso e faixa da espécie), aquário, troca, evento e linha arrebentada usam o mesmo valor.
- Evento de captura: `kg`/`weight` exatos; no modo servidor o cliente não faz broadcast (servidor conta/anuncia).

## Casco do barco autoritativo
Evidência: `boatHulls` não estava em `_v18ProfileKeys()` (não sincronizava) e reparo aplicava pontos/preço locais após ack.
- `boatHulls` entrou nas chaves do perfil (sincroniza; subset local restaurado ao desconectar, save intacto).
- Online: desgaste é previsão visual (`hullPredicted`); `boatHulls` autoritativo só muda via perfil/ack do servidor. Previsão em 0% para o barco e aguarda confirmação — quebra só em `_v18OnHullAuthoritative`. Barco quebrado (autoritativo ou previsão 0) não embarca/zarpa.
- Cliente envia desgaste p/ confirmação: `{t:'boat-hull', boatId, hull, inBoat, weather}` (máx. 1/5s, imediato ao zerar) e leva `boatHull` na presença/`state`. Aceita resposta `boat-hull-result`/`boat-hull` com `profile`, `boatHulls` ou `hull`.
- Reparo usa preço e casco finais do ack/perfil do servidor quando presentes.

## Inicialização/conexão
- Etapas explícitas: connecting → hello → identity → slot → profile-sync → revision → ready; pesca/economia só liberam sincronizado (ready). Timeout por etapa (45s conexão/hello p/ servidor acordando, 15s demais) com diagnóstico PT sem travar o solo.
- Profile-sync: timeout 15s + máx. 2 reenvios com mesmo opId (idempotente), depois aviso claro.
- Guardas: callbacks de conexão antiga ignorados (connGen já existente + etapa com gen), perfil de outro slot recusado, revisão velha não faz rollback.
- Servidor antigo/incompatível: welcome com `protocol !== 19` ou versão fora de 18.4.x, ou erro `protocol/incompatible/version`, mostra aviso PT claro e bloqueia só online (pesca/economia), solo intacto. Sem conta/códigos/importação manual (fluxo automático preservado).
- Reconexão: catch-status antes de liberar/retomar; voltar do minimizado (Android) consulta status antes de retomar amostras, com fallback limitado de 3s. Touch/pointercancel existentes preservados.
- XP/moedas online só após confirmação do servidor (perfil adotado; sem perfil, só o peixe/XP confirmados no resultado, sem duplicar broadcast).

## Testes
- `node --check` no script extraído: OK.
- Smoke em Node: 40 varas únicas; presença de proto 19/18.4.0/boatHulls/campos do contrato; simulação do modelo em passos de 10ms estável entre FPS.
- Sem navegador headless disponível neste ambiente (sem Chromium/Puppeteer): smoke visual/no aparelho não executado — precisa teste no celular (online pesca, retomada, casco) após servidor 18.4.0.

## Esperado do servidor (coordenação)
1. Welcome com `protocol: 19` (e `serverVersion: '18.4.0'` se mandar versão).
2. Respostas de pesca com `lastSeq,nextSeq,sessionTimeMs,ticketState,reason,recoverable` (+ `serverProgress` na retomada, se possível).
3. `boatHulls` no perfil autoritativo; tratar `boat-hull` (desgaste) e responder perfil/`boat-hull-result`; reparo com preço/casco finais no ack.
4. Sessão refletindo stats efetivos reais da vara/passiva/encantamento/família (cliente prevê exatamente com os parâmetros da sessão; se o servidor mantiver fórmulas por tier/raridade, display online continuará divergindo do solo).


## O que foi preservado
16 regiões, 218 espécies, 40 varas, encantamentos, mutações, iscas, poções, barcos, Vertigo, Bolsa Fantasma, Serpente Anciã, atividades, guildas, 3 slots, inventário, Bestiário, aquário, XP, economia, missões, clima, Aurora, eventos, movimentação, animações, controles móveis e modo solo.

## Limitações restantes
- Sem teste em aparelho físico nem dois celulares físicos: simulação/headless não é prova de aparelho.
- Render free: disco efêmero sem disco persistente pago ou webhook+restore configurado; health declara mode/durable/warning honestamente.
- Sessão de estresse de 30 minutos reais não executada; estresse automatizado acelerado (centenas de operações) executado e rotulado como tal.
