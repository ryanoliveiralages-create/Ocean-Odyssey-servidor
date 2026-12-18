# Ocean Odyssey — Servidor 18.4.0 (protocolo 19)

Correção de causa-raiz do online. **Exige cliente v18.4.0** (hello com
`protocol:19` e `clientVersion:'18.4.0'`; antigo recebe
`{t:'error',code:'protocol-outdated',requiredProtocol:19,
requiredClientVersion:'18.4.0'}` e a conexão fecha com código 4002).
Hello legado sem campo `protocol` continua entrando só para presença;
recursos autoritativos (conta/perfil/pesca/econ/act/guilda) exigem 19.

## Pesca: modelo único igual ao cliente
- Catálogo completo: 40 varas (`lure/ctrl/res/prog/dist/cat`), 15 iscas
  (`lure/ctrl/res`), 29 encantamentos (`lurePct/progPct/ctrlAdd/resPct/
  distAdd/baitEff`) — conferido por extração automatizada do cliente em
  `test/v18.4.test.js`.
- `effectiveStats` replica `getEffectiveStats` (passivas de todas as
  varas, Breezed/Storming/Momentum/Scrapper, vara gasta, poções,
  Engenheiro, relíquias ×1,40 de progresso, passivas "mortas" com mínimo).
- Sessão: `barWidth=controle`, progresso `progSpeed×flash×0,82×
  rarityTimeFactor`, decay `0,09+diff×0,03`, movimento por família
  (`FISH_BEHAVIOR`), Serpente em fases espreita/bote/espiral, efeitos por
  movimento após graça de 1,2 s (corte do Tridente 25%/+6%/stun 0,35 s,
  Chronos, Chaotic, Relâmpago Preso), Flashline e Maré Faminta.
- Replay em passo fixo de 5 ms com interpolação: mesma trajetória a
  30/45/60/90/120 Hz e amostragem variável dá o mesmo resultado.
- Peso canônico único (2 casas, finito); line-break só se
  `peso > maxKg` (igualdade não arrebenta; Relíquia nunca, 21 kg).

## Ticket: estados e recuperação determinística
Estados: `created → session_started → active → claim_pending →
caught/escaped/line_break`, com `incomplete` (recuperável),
`cancel_pending → cancelled`, `expired` e `rejected` (terminal
não-recuperável). Transições fora da tabela são recusadas e auditadas.
Toda resposta de pesca traz `state/ticketState, lastSeq, nextSeq,
sessionTimeMs, reason, recoverable` (+ `resume` completo no status).
Amostra duplicada idêntica = ack idempotente; mesmo seq com outro
conteúdo = `seq-conflict` sem retroagir; gap de seq pode ser preenchido
na ordem (gap-fill); pausa longa/início tardio/sem desafio =
`rejected` terminal (nunca incomplete em loop). Claim repetido devolve o
mesmo estado/evento sem segunda recompensa; fuga consome isca,
line-break não; durabilidade cai uma vez. Captura gera `eventId` único
(`catch_...`) usado no ledger e no broadcast (`eid` + `kg` canônico).
Tickets são persistidos no snapshot: restart retoma o ativo ou marca
`expired` controlado — nunca fantasma silencioso.

## Barco: casco autoritativo
`profile.boatHulls` (0–100, ausente = 100, só barcos possuídos).
Desgaste pelo clima global e relógio do servidor, só com presença a
bordo fora de Vertigo: chuva −1/s, tempestade −5/s, sem regeneração.
Sync `boat-hull` ao dono; quebra gera `boat-broken` com `eventId`,
snapshot remoto traz `boatHull/boatBroken` e `inBoat=0`.
`repair-boat` valida posse, casco real, preço do servidor
`ceil(points×(8+preço/25000))`, saldo e `opId` idempotente; nunca
repara além do que falta; casco cheio = erro `hull-full` sem débito.

## Economia, persistência, operação
- Econ transacional clone-swap: erro não deixa mutação parcial; sucesso
  sobe `rev` uma vez; `expectedRev` velha = `rev-conflict`.
- Health traz `requiredClientVersion`, `serverNow`, `metrics` (tickets,
  amostras aceitas/duplicadas/gaps/rejeitadas, econ, quebras, protocolo)
  e `persistence` honesta (`mode/durable/warning`): sem
  `OO_STATE_FILE`/webhook o disco é efêmero e isso é dito, não escondido.
- Lock de instância única no state file; rate limit de amostras por
  ticket (burst 200, 40/s) além do teto geral de 60 msg/s.
- `OO_START_WEATHER` (opcional) fixa o clima inicial da sala.

## Testes
`npm run test:all` = principal + v18.3 + v18.4 (nova: extração do
cliente, 40 varas/passivas/encantamentos, peso em 218×25×29×3,
FPS-independência, Serpente, estados 12×12, casco/chuva/tempestade,
reconexão, restart, lock, stress e 24 clientes simulados).
