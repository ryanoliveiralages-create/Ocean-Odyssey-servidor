# Ocean Odyssey v18.1.1 — Relatório Técnico (servidor)

Correção sobre a v18.1/18.1.0, só no servidor (`server.js` 18.1.1,
`test/server.test.js`, `README.md`, `.env.example`, `render.yaml`,
`package.json`). Arquitetura preservada: Node ≥18, zero dependências,
snapshot schema 2, contas/economia autoritativas, replay de pesca.

## Migração em três classes
- `native-verified` (criado no servidor), `migrated-evidence`
  (evidência coerente sustenta o nível plausível `1+2√evidência+5`),
  `migrated-unverified` (sem evidência/fraca/incoerente).
- Corrige o bug da v18.1: save sem stats/bestiário/quests mantinha
  nível >10 só sinalizado. Agora o nível é limitado ao plausível
  proporcional (sem evidência: teto 6; nunca nv100 sem evidência),
  com coerência nível/XP/stats/bestiário/quests/chefes/descobertas.
- Caps por classe (unverified: moedas/bolsa metade do teto, pilhas
  ≤99, totem ≤5, mapas ≤5, bolsa ≤100) e quarentena completa:
  `heldCoins`, `heldItems` (peixes/pilhas/totens/mapas) e
  `heldUnlocks` (varas/barcos/companheiros/lamparinas/regiões/quests/
  chefes/descobertas/mistérios/conquistas/trajes/upgrades/baús/mapa de
  Vertigo) — nada some, nada é usável/vendável/equipável. Original e
  evidência preservados em `migration.original`/`migration.evidence`;
  relatório + auditoria + ledger em toda decisão.
- `profile-revalidate`: libera quarentena proporcional à nova
  evidência (teto = nível original importado), sobe de classe e
  restaura elegibilidade; idempotente por `opId` e por repetição.
- Anti-clone: fingerprint exato + near-duplicate forte (uids de peixe/
  bestiário quase idêntico) em outra conta/slot. Caps derivam da
  evidência, não do fingerprint.
- Rankings: `migrated-unverified` fora do geral/pódio/temporada/
  prêmios, só em `unverifiedRanking`; `nativeRanking` só
  `native-verified`; entradas trazem `class`/`competitiveEligible`.

## Pesca: estados, janela, desafio
- Estados `created/streaming/incomplete/claim_pending/completed/
  cancelled/expired` em todas as respostas (erros inclusive), com
  `resume{nextSeq,lastSeq,samples,lastElapsedMs,expiresAt,
  sessionExpiresAt,serverElapsedMs,canCancel}`.
- `catch-incomplete` mantém o ticket ativo (`incomplete`) p/ continuar
  e finalizar de novo; segunda captura simultânea recusada com
  `activeTicket`; desconexão não cancela (retomável via
  `catch-status`); sweeper expira/limpa (sem fantasma); incompleto
  desconectado >30s é cancelado ao pedir ticket novo.
- `catch-cancel` idempotente sem recompensa; `catch-status` p/
  recuperação (janela/desafio atuais + resume; posse exigida).
- Agenda revelada em janela (lookahead 3,5s, `catch-session-window`),
  sem `seed`/agenda inteira; checkpoints de desafio (nonce a cada 2s)
  ecoados em `catch-progress.challengeId`; seq estrito com
  duplicado/fora-de-ordem/gap recusados (recusada não consome seq);
  pausa longa = `stream-gap`; atraso de rede em rajada aceito (folga
  8s); padrões fracos de bot viram flag de auditoria.
- Line-break pré-determinado: claim sem stream e sem `minDurationMs`
  (só mínimo anti-spam `OO_LINEBREAK_MIN_MS`), resultado forçado
  `line-break`, retry após `line-break-too-early`.

## Limites honestos
- Bot com o cliente de verdade, jogando dentro da física, continua
  indistinguível de habilidade (janela/desafio impedem pré-computar
  offline e provam cliente vivo, não humanidade).
- Evidência de migração é plausibilidade/coerência do save, não prova
  criptográfica de que o progresso aconteceu.
- Tickets em memória: restart perde ticket em andamento.
- Render free: disco efêmero sem disco pago ou webhook+restore.
- Sem teste em aparelho real/dois celulares nesta entrega de servidor;
  a suíte é simulada (ver `RESULTADOS_TESTES_v18.1.1.md`).

## Cliente v18.1.1
- `catch-incomplete` não apaga o ticket local: sessão/buffer preservados,
  minigame reaberto da foto salva, streaming retomado, amostras faltantes
  reenviadas do `nextSeq`, novo claim após a janela do servidor.
- Amostras com `seq` monotônico; duplicada/fora de ordem ressincroniza.
- Janela da agenda (`catch-session-window`) mesclada sem repetir entradas;
  desafio ecoado como `challengeId` na próxima amostra.
- `catch-cancel` explícito ao abandonar/recolher/desconectar pela UI;
  ticket local só sai após ack ou expiração. Reconexão consulta
  `catch-status` e retoma ou libera com aviso em PT. Minimizar no Android
  pausa/fotografa e retoma ao voltar. Lançamento simultâneo bloqueado.
- Migração: classe, quarentena e relatório no painel; botão de
  revalidação com evidências locais; rankings com classe quando informada.
- Smoke headless do cliente: 27/27; sintaxe OK. Sem teste de aparelho.

## O que foi preservado
Mapas/regiões/ilhas, 218 peixes/mutações/raridades/pesos, varas, barcos,
encantamentos, iscas, poções, inventário, bestiário, missões, NPCs, lojas,
Vertigo, redemoinho, Aurora Boreal, eventos, economia, progressão,
multiplayer/salas/contas/autenticação/perfis, trocas autoritativas,
salvamento local (3 slots) e remoto, interface, controles mobile,
multitoque, solo e broker rotulado. Nenhuma mecânica removida.

## Arquivos no GitHub (recomendação)
Jogo continua **um único `index.html`** no repositório do jogo (link do
GitHub Pages simples, sem benefício claro em dividir: dividir exigiria
build/hosting extra e quebraria o arquivo único testável). No repositório
do servidor vão vários arquivos soltos na raiz: `server.js`,
`package.json`, `render.yaml`, `.env.example`, `.gitignore`, `README.md`,
`test/server.test.js` e os 3 documentos v18.1.1.
