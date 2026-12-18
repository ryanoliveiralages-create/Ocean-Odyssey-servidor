# Ocean Odyssey — Servidor Multiplayer (v18.4.4)

Servidor **autoritativo** do mundo do Ocean Odyssey: ele é o dono do relógio,
do clima, da Aurora Borealis, dos eventos oceânicos, do redemoinho de Vertigo,
da **Bolsa Fantasma** e da meta coletiva de cada sala. Todo mundo na mesma
sala vê **o mesmo mundo**, sem depender de um jogador "líder". Na v16 ele
também impõe o **filtro de chat/nomes**, valida a **Serpente Anciã** (só na
janela da Bolsa), avisa a **morte neon** e guarda as **trocas entre
jogadores em escrow** (varas nunca são negociáveis — imposto no servidor).
Na **v17.2 (Segurança e Persistência)** ele ganha **token de sessão** por
jogador (ninguém se passa pelo `pid` de outro), **validação de captura**
contra a tabela das 218 espécies e **snapshot persistente** do mundo/meta/
tokens/trocas, restaurado no restart. Na **v18.1.0** ele ganha **contas**
(segredo + código de recuperação, só hashes), **perfil/inventário/economia
autoritativos** por slot com importação única anti-clone, **captura por
ticket sorteada no servidor**, **trocas atômicas entre perfis** com holds,
**persistência schema 2** com checksum/backups/fail-closed e as **atividades
da Fase 2**: chefe cooperativo, expedição em grupo, torneio + ranking de
temporada, missões colaborativas, medidor de evento mundial e **guildas**.

Na **v18.1.0**: perfil **nativo ou migrado** com selo de origem e relatório
de migração (caps/heldCoins, anti-reuso do mesmo save), **sessão de pesca
autoritativa** (o servidor manda o roteiro do minigame, o cliente transmite
a barra e o servidor replaya p/ decidir captura/fuga/perfect), troca
**só** entre perfis autoritativos e **restore externo** do snapshot no
boot + lock de instância única.

Na **v18.4.0** (correção de causa-raiz, protocolo 19): **modelo matemático
único** de pesca igual ao cliente (40 varas/15 iscas/29 encantamentos com
todos os stats, passivas completas, movimento por família e fases da
Serpente Anciã), **máquina de estados explícita** do ticket
(`created/session_started/active/claim_pending/incomplete/cancel_pending/
caught/escaped/line_break/cancelled/expired/rejected`), **recuperação
determinística de amostras** (ack com `lastSeq/nextSeq/sessionTimeMs/
ticketState/reason/recoverable`, duplicado idempotente, gap-fill ordenado,
incompleto não-recuperável vira `rejected` terminal sem loop), **peso
canônico** único (2 casas, Relíquia 21 kg), **evento de captura com ID
único**, **casco de barco autoritativo** (`boatHulls` no perfil, desgaste
chuva 1/s e tempestade 5/s pelo clima/relógio do servidor, quebra
confirmada `boat-broken`, `repair-boat` validado sem over-repair),
**tickets persistidos** no snapshot (restart retoma ou expira controlado,
sem fantasma), **econ atômica** (clone-swap + `expectedRev`), métricas no
health e **compatibilidade exigindo cliente v18.4.0/protocolo 19** (hello
antigo recebe `protocol-outdated` e fecha; legado sem `protocol` continua
só presença). Detalhe em `NOTAS_v18.4.0.md`. **Cliente e servidor precisam
atualizar juntos** (v18.4.0 + 18.4.0).

Na **v18.4.4** (recast rápido igual ao offline, protocolo 19): terminar
uma captura e arremessar de novo na hora não perde mais o peixe por
rejeição transitória do ticket — o cliente repete o pedido em silêncio
(mesmo `opId`, presença fresca antes, superfície e Vertigo), isca sem
estoque livre (reservada pela confirmação anterior) vira pescaria sem
isca em vez de `bait-not-owned`, e a persistência pós-ticket/claim é
assíncrona coalescida (não trava o event loop no recast). Detalhe em
`NOTAS_v18.4.4.md`. **Cliente e servidor atualizam juntos**
(v18.4.4 + 18.4.4).

Na **v18.4.3** (confirmação em segundo plano, protocolo 19): minigame
encerrado + claim enviado libera a vara no mesmo instante — novo ticket
é aceito com a confirmação anterior pendente (`claim_pending` ou
`incomplete` com claim tentado, até 8 em fundo, isca reservada), e o
peixe confirmado entra na bolsa uma única vez. Detalhe em
`NOTAS_v18.4.3.md`. **Cliente e servidor atualizam juntos**
(v18.4.3 + 18.4.3).

Na **v18.4.2** (entrega visual imediata, protocolo 19): o ticket carrega
`preview` visual da captura sorteada p/ o peixe aparecer na tela no
instante em que o jogador vence o minigame (meta <=100ms, limite 300ms),
com o claim confirmando em paralelo — recompensa continua só do
servidor, e `catch-status` terminal recupera ack perdido sem duplicar.
Detalhe em `NOTAS_v18.4.2.md`. **Cliente e servidor atualizam juntos**
(v18.4.2 + 18.4.2).

Na **v18.3.0** (sem fricção): **identidade automática do aparelho** —
hello sem conta cria conta interna vinculada ao `pid` (sem mostrar
código nenhum; reconexão é `pid`+`stok`), credencial legada válida
continua entrando na conta antiga, credencial inválida não fecha mais
a conexão (cai p/ a identidade automática) e **`profile-auto-sync`**
sincroniza o save sem bloquear por fingerprint reusado (slot ocupado
devolve o perfil do servidor, nunca sobrescreve). Auditoria de Vertigo
online corrigiu gates de lugar furáveis sem presença (varas de Vertigo,
lamparina, mapa, totem só em Vertigo à noite, claims de
segredo/local) e catch legado contradizendo a presença. Detalhe e
trade-off de segurança em `NOTAS_v18.3.md`. **Cliente e servidor
precisam atualizar juntos** (v18.3 + 18.3.0).

Na **v18.2.0** (Segredos do Oceano): o resgate de segredo de região
(`claim {source:'secret'}`) é validado contra as **condições do oceano
global da sala** (estação real de 9h, clima da sala, dia/noite do relógio
da sala e Aurora da sala — clima local de ilha não existe no servidor) e
contra a **posição determinística** do brilho (mesmo hash do cliente);
recompensas novas de 7.500–118.500 moedas + Conhecimento + material +
Relíquias nos mais difíceis. Nova transação **`repair-boat`** (reparo do
casco: debita `ceil(points × (8 + preçoDoBarco/25000))`, mesmo preço do
cliente; o casco é estado local aditivo do aparelho). Preços de
**materiais nas lojas dos Irmãos +1000% (11×)**, iguais aos do cliente.
**Cliente e servidor precisam atualizar juntos** (v18.2 + 18.2.0).

Na **v18.1.1** (correção): migração em **três classes**
(`native-verified` / `migrated-evidence` / `migrated-unverified`) com
quarentena completa (`heldCoins`/`heldItems`/`heldUnlocks`), revalidação
proporcional e rankings competitivos sem não-verificados; pesca com
**estados de ticket**, agenda revelada **em janela** (sem seed/agenda
inteira), **desafio dinâmico** ecoado nas amostras, `catch-cancel`/
`catch-status` e line-break pré-determinado sem duração mínima
incompatível. Protocolo exato na §8.4 — **cliente e servidor precisam
atualizar juntos**.

- **Node.js ≥ 18, zero dependências** (só biblioteca padrão: `http` + `crypto`).
  O WebSocket (RFC 6455) é implementado no próprio `server.js`.
- Não precisa de `npm install` — não há nada para instalar.
- Jogador **legado** (sem conta) continua no mundo/presença/chat com save
  no celular, mas **não troca** (v18.1: troca exige perfil autoritativo).
  Jogador **protocol 18 com conta+perfil importado** tem moedas/inventário
  autoritativos no servidor: compra/venda/craft/claim/captura/troca são
  calculados e gravados aqui, com ledger encadeado por hash. O save local
  (solo/3 slots) nunca é apagado — a importação é uma cópia única saneada.
  **Limites honestos** na §8.3/§9 (a barra do minigame e a posição são
  transmitidas pelo cliente; o servidor replaya/valida plausibilidade).

---

## 1. Rodar no seu computador (teste local)

Precisa do [Node.js](https://nodejs.org) 18 ou mais novo instalado.

```bash
cd Ocean_Odyssey_SERVIDOR
npm start
```

Saída esperada:

```
[ocean-odyssey] servidor v18.2.0 ouvindo em 0.0.0.0:8080 (health: GET /)
```

Confira no navegador: `http://localhost:8080/` → deve mostrar algo como
`{"ok":true,"service":"ocean-odyssey-server",...,"rooms":0,"players":0,...}`.

Para rodar os testes automatizados (2+ clientes simulados conversando com o
servidor de verdade):

```bash
npm test
```

> ⚠️ Rodando só no seu computador, **só aparelhos na sua rede Wi-Fi** conseguem
> conectar (`ws://SEU-IP-LOCAL:8080`), e o jogo hospedado em HTTPS (GitHub
> Pages) **não aceita `ws://` sem criptografia** — para jogar com amigos pela
> internet, hospede o servidor (passos 2–4) e use a URL `wss://`.

---

## 2. Hospedar grátis no Render (recomendado para começar)

1. Suba esta pasta (`Ocean_Odyssey_SERVIDOR`) para um repositório no GitHub
   (pode ser um repositório só do servidor, separado do jogo).
2. Crie conta em [render.com](https://render.com) (dá para entrar com o GitHub).
3. **New → Web Service** e conecte o repositório.
4. Preencha:
   - **Name:** `ocean-odyssey-server` (esse nome vira parte da URL)
   - **Runtime:** Node
   - **Build Command:** `echo ok` (o Render exige um comando; não há dependências)
   - **Start Command:** `npm start`
   - **Instance Type:** Free
   - Se o repositório tiver outras pastas, ajuste **Root Directory** para a
     pasta do servidor.
5. **Create Web Service** e espere o deploy ficar "Live".
6. Sua URL será algo como `https://ocean-odyssey-server.onrender.com`.
   Abra no navegador: deve responder o JSON de health (`"ok":true`).
7. A URL para colar no jogo é a mesma, trocando `https://` por `wss://`:
   **`wss://ocean-odyssey-server.onrender.com`**

> Também existe um `render.yaml` nesta pasta: em **New → Blueprint** o Render
> lê esse arquivo e já cria o serviço configurado.
>
> **Atualizar o servidor:** suba os arquivos novos no GitHub e, se o Render
> não redeployar sozinho, use **Manual Deploy → Deploy latest commit** e
> confira a `version` no health (`GET /`) antes de considerar atualizado.

**Limite honesto do plano grátis do Render:** o servidor **dorme** depois de
~15 minutos sem ninguém conectado. O primeiro jogador a entrar acorda o
servidor, mas isso leva **~30–60 segundos** (o jogo vai mostrar "conectando"
nesse tempo). Desde a v17.2 o estado é salvo em arquivo (`oo-state.json`) e
restaurado no boot — **mas o disco do plano grátis é efêmero**: em deploy/
restart do serviço o arquivo some e salas/meta/tokens resetam (o save de
cada jogador, que fica no celular, não é afetado; o cliente precisa então
reivindicar o `pid` de novo — o primeiro hello sem estado conhecido emite
um token novo). O snapshot protege contra queda do processo e, com disco
persistente (plano pago) + `OO_STATE_FILE` apontando para ele, sobrevive a
deploys também. Enquanto houver gente jogando, ele não dorme.

## 3. Hospedar no Railway

1. Conta em [railway.app](https://railway.app) (login com GitHub).
2. **New Project → Deploy from GitHub repo** e escolha o repositório.
   Se o servidor estiver numa subpasta, em **Settings → Root Directory**
   aponte para ela.
3. O Railway detecta Node e usa `npm start` sozinho (não há build).
4. Em **Settings → Networking → Public Networking**, clique em
   **Generate Domain** para ganhar uma URL pública
   (`https://algo.up.railway.app`).
5. URL do jogo: troque `https://` por `wss://` → `wss://algo.up.railway.app`.

**Limite honesto:** o Railway não tem plano grátis permanente — é crédito
inicial e depois ~US$ 5/mês. Em troca, não dorme.

## 4. Hospedar numa VPS (controle total)

Qualquer VPS Linux barata serve (o servidor é leve: 1 processo Node).

```bash
# na VPS, com Node >= 18 instalado:
git clone <seu-repositorio> ocean-server
cd ocean-server/Ocean_Odyssey_SERVIDOR   # ajuste a pasta
PORT=8080 npm start
```

Para manter rodando após fechar o terminal, use `systemd` ou `pm2`:

```bash
npm install -g pm2
pm2 start server.js --name ocean-odyssey
pm2 save && pm2 startup
```

**Importante:** o jogo roda em HTTPS, então o navegador exige **`wss://`**
(WebSocket com TLS). Numa VPS você precisa de um domínio + certificado.
O caminho mais simples é colocar o [Caddy](https://caddyserver.com) na frente
(ele tira o certificado sozinho):

```
# /etc/caddy/Caddyfile
servidor.seudominio.com {
    reverse_proxy localhost:8080
}
```

Aí a URL do jogo é `wss://servidor.seudominio.com`. (Com nginx também dá:
`proxy_pass http://localhost:8080` + `proxy_http_version 1.1` +
headers `Upgrade`/`Connection` + certificado via Certbot.)

---

## 5. Conectar o jogo (dois celulares na mesma sala)

1. No jogo, abra as **configurações do multiplayer/servidor** e cole a URL
   `wss://...` do seu servidor (passos 2–4).
2. Escolha um **código de sala** (ex.: `sala-dos-amigos`) — 3 a 24 caracteres,
   só letras minúsculas, números, `-` e `_`, começando com letra ou número.
3. Seu amigo faz o mesmo: **mesma URL + mesmo código de sala** = mesmo mundo.
   Códigos diferentes = mundos separados (cada sala tem seu relógio, clima,
   eventos e meta).
4. Se a conexão cair (trocar de app, Wi-Fi falhar), o jogador fica na sala
   por **20 segundos** marcado como reconectando; voltando nesse tempo, ele
   continua de onde estava, sem sair/entrar de novo.

---

## 6. Variáveis de ambiente

Todas opcionais — sem nenhuma, valem os números do jogo. Veja `.env.example`.

| Variável | Padrão | O que faz |
|---|---|---|
| `PORT` | `8080` | Porta. **Não defina no Render/Railway** (eles injetam). |
| `HOST` | `0.0.0.0` | Interface de escuta. |
| `OO_START_TOD` | `8` | Hora inicial do mundo ao criar a sala (0–24). |
| `OO_TOD_RATE` | `0.045` | Horas de jogo por segundo real (24h ≈ 533s). |
| `OO_FIRST_EVENT_SEC` | `90` | Segundos até o 1º evento oceânico da sala. |
| `OO_EVENT_GAP_MIN_SEC` / `OO_EVENT_GAP_MAX_SEC` | `180` / `300` | Intervalo sorteado entre eventos. |
| `OO_EVENT_CHANCE` | `0.75` | Chance do evento acontecer no sorteio do intervalo. |
| `OO_EVENT_GUARANTEE_SEC` | `720` | Garante um evento pelo menos a cada 720s (rotação). |
| `OO_WHIRLPOOL_COOLDOWN_SEC` | `300` | Cooldown entre redemoinhos de Vertigo. |
| `OO_WHIRLPOOL_FIRST_SEC` | = cooldown | Segundos até o 1º redemoinho da sala. |
| `OO_WHIRLPOOL_DURATION_SEC` | `150` | Duração do redemoinho. |
| `OO_AURORA_DENOMINATOR` | `169` | Aurora: chance 1/169 ao entrar na noite. |
| `OO_WEATHER_MIN_SEC` / `OO_WEATHER_MAX_SEC` | `110` / `200` | Intervalo de troca do clima global. |
| `OO_GRACE_SEC` | `20` | Tempo para reconectar sem sair da sala. |
| `OO_ROOM_TTL_SEC` | `60` | Sala vazia é apagada após isso (mundo/meta resetam). |
| `OO_MAX_PLAYERS_PER_ROOM` | `32` | Teto de jogadores por sala. |
| `OO_ANCHORS_JSON` | âncoras do jogo | JSON com as âncoras de região (ver abaixo). |
| `OO_EVENT_DURATION_SEC` | `0` (usa a def) | Força a duração de todos os eventos (testes). |
| `ALLOWED_ORIGINS` | GitHub Pages do jogo + localhost | Origens permitidas no handshake WebSocket (ver §8.1). |
| `OO_REQUIRE_ORIGIN` | `0` | `1` = recusar handshake sem header `Origin`. |
| `OO_ALLOW_TEST_EVENTS` | `0` | `1` = permite pedir redemoinho/evento de teste (só desenvolvimento). |
| `OO_GHOSTBAG_CYCLE_SEC` / `OO_GHOSTBAG_ACTIVE_SEC` | `1800` / `600` | Bolsa Fantasma: ciclo/janela ativa. **Só p/ testes** — em produção NÃO defina: o cliente solo/broker usa sempre 30/10min e o servidor divergiria dele. |
| `OO_TRADE_REQ_TIMEOUT_SEC` | `60` | Prazo p/ aceitar um pedido de troca. |
| `OO_TRADE_TIMEOUT_SEC` | `180` | Prazo da troca aceita até o commit. |
| `OO_TRADE_COMMIT_KEEP_SEC` | `600` | Tempo que o commit fica guardado p/ responder confirm duplicado (idempotência). |
| `OO_HELLO_TIMEOUT_SEC` | `15` | Prazo para enviar o `hello` após conectar. |
| `OO_MAX_CONNECTIONS` | `512` | Teto global de conexões WebSocket simultâneas. |
| `OO_STATE_FILE` | `./oo-state.json` | Snapshot persistente (relativo ao diretório de trabalho). `off` desliga. Em disco persistente, aponte p/ lá (ex.: `/data/oo-state.json`). |
| `OO_STATE_SAVE_SEC` | `15` | Intervalo do save periódico (`0` = só nos eventos críticos/shutdown). |
| `OO_STATE_WEBHOOK_URL` | — | Se definido, cada save também faz POST do snapshot p/ essa URL (backup externo, fire-and-forget). |
| `OO_STATE_WEBHOOK_SECRET` | — | Segredo do webhook (`x-oo-state-secret`) e do restore externo (`Authorization: Bearer` + mesmo header). |
| `OO_STATE_RESTORE_URL` | — | v18.1: no boot, GET do snapshot externo **antes** de escutar; checksum/geração conferidos (ver §8.3). |
| `OO_STATE_RESTORE_TIMEOUT_MS` | `8000` | Timeout do restore externo. |
| `OO_ALLOW_MULTI` | `0` | `1` desliga o lock de instância única (**perigoso**: duas instâncias no mesmo estado sobrescrevem/corrompem). |
| `OO_LOCK_STALE_SEC` | `30` | Heartbeat do lock (`OO_STATE_FILE.lock`) expirado após isso = lock assumível. |
| `OO_TOKEN_GRACE_SEC` | `60` | Graça do token anterior após rotação. |
| `OO_CATCH_MIN_INTERVAL_MS` | `1500` | Intervalo mínimo entre capturas aceitas do mesmo jogador. |
| `OO_CATCH_MAX_PER_MINUTE` | `20` | Teto de capturas aceitas por minuto/jogador. |
| `OO_RESTORED_ROOM_TTL_SEC` | `604800` (7d) | Sala restaurada vazia só é apagada após isso (meta não some no restart). |
| `OO_BACKUP_KEEP` | `10` | Gerações do snapshot mantidas (principal + `.bak1`…). |
| `OO_MAX_PAYLOAD_KB` | `256` | Teto por mensagem WebSocket (import de perfil é grande). |
| `OO_AUTH_REGISTER_PER_HOUR` / `OO_AUTH_RECOVER_PER_HOUR` / `OO_AUTH_HELLO_PER_HOUR` | `30` / `10` / `120` | Limites de auth por IP. |
| `OO_AUTO_IDENTITY_PER_HOUR` / `OO_PROFILE_AUTO_SYNC_PER_HOUR` | `300` / `60` | v18.3: teto de contas automáticas criadas e de auto-syncs (import) por IP/hora. |
| `OO_ECON_PER_MINUTE` / `OO_TICKET_PER_MINUTE` | `120` / `30` | Limites de economia/tickets por conta. |
| `OO_TICKET_TTL_SEC` | `120` | Validade do ticket de captura. |
| `OO_CATCH_SCHEDULE_WINDOW_MS` | `3500` | v18.1.1: lookahead da agenda de pesca revelada ao cliente (janela). |
| `OO_CATCH_CHALLENGE_EVERY_MS` / `OO_CATCH_CHALLENGE_ECHO_MS` | `2000` / `3000` | v18.1.1: intervalo dos checkpoints de desafio e prazo p/ ecoar o `challengeId`. |
| `OO_LINEBREAK_MIN_MS` | `300` | v18.1.1: mínimo anti-spam p/ reivindicar line-break pré-determinado (sem stream). |
| `OO_TICKET_KEEP_SEC` | `600` | v18.1.1: retenção de ticket terminal p/ `catch-status`/cancel idempotentes. |
| `OO_TOURNAMENT_SEC` / `OO_MISSIONS_WINDOW_SEC` / `OO_EVENT_METER_SEC` | `600` / `21600` / `7200` | Janelas de torneio/missões/medidor. |
| `OO_BOSS_MIN_PLAYERS` / `OO_BOSS_FIGHT_SEC` / `OO_BOSS_SHOT_COOLDOWN_MS` / `OO_BOSS_COOLDOWN_SEC` | `2` / `300` / `700` / `900` | Chefe cooperativo. |
| `OO_GROUP_EXP_SEC` / `OO_GROUP_EXP_COOLDOWN_SEC` | `1800` / `21600` | Expedição em grupo. |
| `OO_EXPEDITION_SEC` / `OO_EXPEDITION_COOLDOWN_SEC` | `300` / `1800` | Expedição solo autoritativa. |
| `OO_BOSS_DAMAGE_MULT` / `OO_MISSIONS_TARGET_DIV` / `OO_CATCH_SESSION_RATE_MULT` | `1` / `1` / `1` | **Só testes** — nunca defina em produção. |

As **âncoras de região** (onde os eventos oceânicos nascem, num anel ao redor
da ilha) já vêm com as coordenadas reais das 16 regiões do jogo. Para mudar:

```
OO_ANCHORS_JSON=[{"id":"porto","name":"Porto Inicial","x":0,"y":0,"radius":260}]
```

---

## 7. Como o mundo funciona (autoridade do servidor)

Cada sala é um mundo independente, criado quando o primeiro jogador entra e
apagado 60s depois de esvaziar:

- **Relógio (`tod`):** começa às 8h e avança 0,045h por segundo real
  (um dia inteiro ≈ 533s). Noite = 19h30 às 5h.
- **Clima global:** sorteado a cada 110–200s entre Ensolarado, Nublado,
  Chuvoso, Tempestade, Neblina, Ventania e Nevasca (com pesos; não repete o
  mesmo duas vezes seguidas, na prática).
- **Aurora Borealis:** ao **entrar** na noite (19h30), sorteio de **1/169**
  para a noite toda; termina às 5h. O **Totem de Aurora** (`aurora-totem`)
  ativa na hora se for noite — o servidor valida e recusa de dia ou se já
  estiver ativa. (Sala criada já de noite não sorteia na criação: só no
  próximo pôr do sol — ou via totem.)
- **Eventos oceânicos:** um por vez, em rotação — `cardume` (150s),
  `redemoinho` (120s), `bioluminescente` (180s, **só à noite**; de dia pula
  para o próximo), `criatura_rara` (150s). O primeiro vem ~90s após a sala
  nascer (sempre acontece); depois, intervalos sorteados de 180–300s com 75%
  de chance, com garantia de um evento pelo menos a cada 720s. A posição é
  sorteada pelo servidor num anel ao redor de uma ilha (na água, fora da
  areia). Quem entra no meio recebe o evento ativo no `welcome`.
- **Redemoinho de Vertigo (`whirlpool`):** nasce no oceano, longe das ilhas,
  raio 78, dura 150s, com 300s de cooldown entre um e outro. Entrada tardia
  recebe o ativo no `welcome`. No protocolo, inativo vai como `null`
  (o próximo horário vai em `whirlpoolNextAt`); ativo vai como objeto.
  O **botão de teste** ("Invocar Redemoinho Próximo"), conectado, pede ao
  servidor (`{t:"whirlpool-test"}`): por padrão o servidor **recusa**
  (`test-event-disabled`) — o evento nunca nasce local fingindo que valeu
  para a sala. Só com `OO_ALLOW_TEST_EVENTS=1` (desenvolvimento) ele cria,
  perto de quem pediu, para a sala toda. O mesmo vale para
  `{t:"test-event"}` (evento oceânico).
- **Meta coletiva (`goal`):** o servidor conta as capturas (`catch`) de todo
  mundo, uma vez por evento, e mantém a participação por jogador.
- **Bolsa Fantasma (`ghostBag`):** agenda global determinística — ciclo de
  30min alinhado ao relógio (epoch), ativa nos primeiros 10min, câmara de
  Vertigo sorteada por hash do ciclo, **nunca** a sala do meio (1), a mini
  cidade do Oráculo (3) nem o spawn (21). É a **mesma conta do cliente**
  (solo/broker chegam ao mesmo resultado sem servidor); conectado, o campo
  `ghostBag` do servidor é a autoridade. Vai no `welcome` e em todo `world`,
  e a transição ativa/inativa é transmitida na hora. A **Serpente Anciã de
  Vertigo** só é aceita/contada/retransmitida com a Bolsa ativa — fora da
  janela, `serpente-invalid`. Jogador em Vertigo parado dentro da poça neon
  ativa por >1,5s recebe o evento `neon-death` (1x por entrada na poça).
- **Filtro de chat/nomes:** lista PT+EN (palavrões, insultos, termos sexuais
  e discriminatórios) com normalização anti-bypass (acentos, leetspeak
  0/1/3/4/5/7/@/$, letras repetidas, espaços/símbolos entre letras) e
  whitelist de palavras comuns (computador, escuta, disputa, reputação,
  canal, análise...). Chat barrado **não é retransmitido** — só o remetente
  recebe `chat-filtered`. Nome barrado vira **"Pescador"** p/ todo mundo e o
  dono recebe `name-filtered` (1x por nome tentado). Os limites de taxa
  continuam valendo. Limite honesto: filtro por lista barra o óbvio e as
  variantes comuns; não é infalível nem substitui moderação humana.
- **Trocas (v18.1, só autoritativas):** `trade-req` exige conta+perfil dos
  **dois** lados, senão `trade-requires-profile` — o caminho legado sem
  perfil foi desligado e nenhum commit acontece sem posse validada/holds.
  O servidor guarda o estado da troca (uma por
  jogador): pedido (`trade-req`, 60s) → aceite → ofertas validadas e
  guardadas (`trade-offer`, máx. 8 itens; peixe/material/lamparina/poção/
  isca/mapa do tesouro, quantidades 1–999 nos empilháveis) → confirmações
  (`trade-confirm`) **na mesma versão** — mudar a oferta zera as
  confirmações dos dois → commit atômico (`trade-commit` p/ cada um, com
  `give`/`get` invertidos e `commitId` estável; confirm duplicado devolve o
  mesmo commit). Cancelar/recusar/desconectar/timeout (180s) gera
  `trade-abort`. **Varas nunca entram:** item `kind:"rod"` (ou desconhecido)
  rejeita a oferta inteira no servidor (`trade-item-forbidden`). Commits vão
  p/ uma auditoria em memória (últimos 500) + linha de log.
- **Token de sessão (v17.2):** o primeiro `hello` de um `pid` desconhecido
  recebe `sessionToken` no `welcome` (32 bytes aleatórios); o servidor guarda
  só o **SHA-256**. Os próximos `hello` precisam trazer `stok` com o token
  atual — sem ele ou com token errado: erro `session-token-invalid` e a
  conexão fecha com código **4003**, sem admitir e sem derrubar quem já está
  conectado com esse `pid`. Cada `hello` aceito **rotaciona** o token (o
  `welcome` traz o novo; o anterior ainda vale por 60s de graça, p/ corrida
  de abas/reconexão). O cliente deve guardar o token junto do `pid` e
  atualizar a cada `welcome` que trouxer um. Perdeu o token = perdeu o `pid`
  neste servidor (gere outro). Quem reivindica um `pid` primeiro, num
  servidor sem estado, fica dono dele.
- **Captura validada (v17.2):** o servidor tem a tabela das **218 espécies**
  e confere cada `catch`: espécie existe (`fish`/`fishId`), raridade bate,
  `kg` plausível (teto `maxKg×3`; Relíquia Encantada 21kg e nunca duplica),
  `value` plausível p/ espécie/mutação, região/Vertigo/evento plausíveis
  (espécie de Vertigo só com `v:1` e vice-versa; exclusiva de evento só com o evento
  correspondente ativo ou encerrado há ≤120s; Serpente só na Bolsa ativa),
  posição perto da presença validada, intervalo mínimo 1,5s e teto
  20/min por jogador. Rejeitada: `catch-rejected` com `reason` só p/ quem
  enviou — não retransmite, não conta na meta, não consome o `eid`.
- **Persistência (v17.2):** snapshot JSON **atômico** (arquivo temporário +
  fsync + rename, permissão 0600) em `OO_STATE_FILE` (padrão
  `./oo-state.json`), a cada 15s, no `SIGTERM`/`SIGINT` e na hora em eventos
  críticos (emissão/rotação de token, commit de troca, coop-unlock). No boot
  restaura salas/mundo (relógio avança pelo tempo desligado; clima/evento/
  redemoinho expirados são recalculados, Aurora só se ainda for noite),
  meta coletiva, dedupe de eventos, coop unlocks, commits+auditoria de
  troca (últimos 500), hashes de token e bans/mutes (estruturas reservadas;
  ainda não há sistema de ban/mute). Troca pendente/ativa **não** sobrevive
  a restart (nenhum item se move sem commit). Arquivo corrompido é
  preservado como `oo-state.json.corrupt-<timestamp>`; se nenhuma geração
  valida, a economia trava fechada (fail-closed). **Nunca commite o
  `oo-state.json`** (tem hashes/perfis). No Render free o disco é efêmero
  (ver passo 2 e §8.3: disco persistente ou webhook+restore externo).
- **Presença:** estado de cada jogador retransmitido com validação
  (coordenadas limitadas a ±9000, velocidade a 900px/s, salto impossível
  "puxado" para o máximo plausível, limites de taxa — ver protocolo).

O estado do mundo é enviado a cada **2 segundos** e **imediatamente** em
qualquer mudança (clima, Aurora, evento, redemoinho), sempre com `rev`
crescente para o cliente descartar mensagem velha.

---

## 8. Protocolo (JSON sobre WebSocket)

Mensagens de texto JSON. Limite de **256KB** por mensagem (`OO_MAX_PAYLOAD_KB`; maior = descartada,
a conexão continua). JSON inválido é ignorado. Timestamps do servidor
(`serverTs`, `startedAt`, `endsAt`, `nextEventAt`, `nextAt`) são **epoch em
milissegundos**.

### Cliente → servidor

| Mensagem | Campos | Observações |
|---|---|---|
| `hello` | `pid`, `stok`, `sessionId`, `name`, `room`, `level`, `appearance:{o,sk,ha,ht,hs,g,fc,om,pm,pc,bm,ac}`, `rod`, `boat`, `lantern` | Primeira mensagem obrigatória. `pid` estável = identidade; `stok` = token de sessão do último `welcome.sessionToken` (obrigatório se o `pid` já é conhecido; ausente/errado = `session-token-invalid` + close 4003). Reconexão com o mesmo `pid`+`stok` substitui o socket antigo, sem duplicar e sem anunciar saída/entrada. `sessionId` é o id da sessão atual do cliente (usado como id do remoto e alvo de trocas); se ausente/inválido, vale o `pid`. |
| `state` | `seq`, `x`, `y`, `vx`, `vy`, `dir`, `state`, `vertigo`, `inBoat`, `boat`, `angle`, `boatSpeed`, `rod`, `lastRod`, `rodState`, `bobber:[x,y]\|null`, `moving`, `diving`, `teleport`, `suit`, `mask`, `tank`, `lantern`, `appearance`, `level`, `name` | Presença completa (~10Hz; teto 30/s) — **todos** os campos são validados, guardados e retransmitidos no snapshot. `seq` inteiro crescente obrigatório — velho/duplicado é descartado (pode recomeçar após reconectar). Flags aceitam `1` ou `true`. `teleport:1` em viagem rápida/respawn libera o anti-salto (mudar `vertigo` também); sem isso, salto impossível sofre clamp suave. |
| `chat` | `mid`, `text` | Máx. 120 caracteres (o que o cliente envia/consome), 3 mensagens/3s. Passa pelo filtro de linguagem: barrada, não retransmite e o remetente recebe `chat-filtered`. Ecoa para todos, inclusive o remetente (deduplique por `mid`). |
| `whirlpool-test` / `test-event` | — | Botão de teste: recusado (`test-event-disabled`) salvo `OO_ALLOW_TEST_EVENTS=1`. |
| `event` | `kind`, `eid`, `...dados` | Ver abaixo. Teto 30/5s, deduplicado por (`pid`, `eid`). |
| `aurora-totem` | — | Pede Aurora; o servidor valida a noite. |
| `profile-import` / `profile-create-native` / `profile-revalidate` | `opId`, `slotId`, `profile?` | Migração única c/ classe+quarentena / perfil nativo / revalidação proporcional (ver §8.3/§8.4). |
| `catch-ticket` / `catch-progress` / `catch-claim` / `catch-cancel` / `catch-status` | ver §8.4 | Sessão de pesca autoritativa c/ estados, janela, desafio e replay. |
| `econ` / `act` / `guild` | `opId`, `kind`, `payload?` | Economia/atividades/guildas autoritativas (conta+perfil). |
| `leave` | — | Saída definitiva (sem grace) e fecha a conexão. |
| `ping` | `ts` | Responde `pong` com o mesmo `ts` + `serverTs`. |

**Eventos (`kind`) aceitos:** `catch`, `trade-req`, `trade-accept`,
`trade-decline`, `trade-offer`, `trade-confirm`, `trade-cancel`,
`goal-sync-req`, `world-sync-req`. Só os campos que o cliente usa são
retransmitidos, validados (`catch`: `fish`, `fishId`, `rarity`, `mut`, `kg`,
`n2`/`copies`, `x`, `y`, `v`; `trade-*`: `to`, `tid` e, no `trade-offer`,
`items:[{kind,id,uid?,qty,label,data?}]`; peixe da oferta é validado contra
  a tabela de espécies — id/nome precisa existir, raridade/kg/valor
  plausíveis, senão `trade-item-invalid`; item não empilhável exige `qty=1`).
O `from` oficial é sempre o `pid` de quem enviou. `world-state`,
`goal-state` e `room-close` vindos de cliente são **recusados**
(`server-authoritative`): mundo e meta são do servidor.

- `catch`: campos `fish` (nome) e/ou `fishId`, `rarity`, `kg`, `copies`/`n2`
  (inteiro 1–4), `mut` (nome da mutação ou `""`), `x`, `y`, `v` (1=Vertigo) e
  opcionais `value`, `region`. Validado contra as 218 espécies (ver §7);
  aceito, conta na meta coletiva **uma vez por `eid`** e é retransmitido aos
  outros (com `fishId`/`rarity`/`region` canônicos da espécie) + `goal-state`
  oficial para todos. Rejeitado: `{t:"error", code:"catch-rejected",
  kind:"catch-rejected", eid, reason, message}` só p/ o remetente, sem
  retransmitir/contar/consumir o `eid`. `reason` ∈ `invalid-copies`,
  `missing-species`, `unknown-species`, `species-mismatch`,
  `invalid-rarity`, `rarity-mismatch`, `invalid-mutation`, `invalid-kg`,
  `kg-out-of-range`, `invalid-value`, `value-out-of-range`, `invalid-region`,
  `region-mismatch`, `serpente-invalid`, `event-species-invalid`,
  `invalid-position`, `position-mismatch`, `catch-too-fast`,
  `catch-rate-limited`.
- `trade-*` exige `to` válido (pid **ou** sessionId), `tid` e **conta+perfil
  autoritativo dos dois lados** (senão `trade-requires-profile`). O pedido é
  entregue ao destinatário; a partir do aceite o **servidor guarda o estado**
  e transmite `trade-state {tid, status, a, b, peer, offers:{pid:items},
  confirmed:{pid:bool}, version, expiresAt}` p/ os dois a cada mudança.
  `trade-offer` valida os itens (kinds `fish|material|lantern|potion|bait|
  treasureMap`, máx. 8, qty 1–999 nos empilháveis, dados do peixe saneados
  com label regenerado, lamparina `lamp_*`, mapa com `tier` 1–5, uid único);
  `kind:"rod"` ou desconhecido → `trade-item-forbidden` (oferta inteira
  rejeitada). Mudar a oferta incrementa `version` e zera as confirmações;
  `trade-confirm` com versão velha → `trade-version-mismatch`. Os dois
  confirmando a mesma versão → `trade-commit {tid, commitId, version, peer,
  give, get}` p/ cada um (confirm duplicado reenvia o mesmo commit por
  10min). Recusar/cancelar/desconectar/timeout → `trade-abort {tid, reason}`
  (`declined|cancelled|disconnect|timeout`). Uma troca por jogador
  (`trade-busy`), pedido expira em 60s, troca aceita em 180s, pedidos têm
  limite de taxa. Fora da sala → `player-not-found`; reconectando (grace) →
  `player-unavailable`; sem `to`/`tid` → `invalid-event`. (Compat: o formato
  antigo de oferta de 1 peixe `offer:{uid,fishId,label}` continua aceito.)
- `goal-sync-req`: responde só para você um evento `goal-state` do servidor.
- `world-sync-req`: responde só para você a mensagem `world` atual.

### Servidor → cliente

| Mensagem | Campos |
|---|---|
| `welcome` | `pid`, `room`, `worldId`, `sessionToken?`, `serverTs`, `rev`, `world`, `players[]` (snapshot completo, **inclui você**), `goal` — `sessionToken` só vem quando emitido/rotacionado neste `hello`: guarde e mande como `stok` no próximo |
| `player-join` | `player` (snapshot) |
| `player-leave` | `pid`, `sessionId`, `cid` |
| `player-state` | `player` (snapshot validado), `serverTs` — também avisa `stale:true`/`presence:"reconnecting"` quando alguém cai e entra em grace (20s) |
| `world` | `rev`, `serverTs`, `tod`, `weather`, `aurora`, `ev`, `nextEventAt`, `whirlpool`, `ghostBag`, `goal` — a cada 2s e em mudanças (incl. transição da Bolsa) |
| `chat` | `from` (pid), `sessionId`, `name`, `text`, `mid`, `serverTs` |
| `event` | `kind`, `eid`, `from` (pid), `fromSessionId`, `name`, `serverTs`, `...dados originais`. Do servidor (`from:"server"`): `goal-state`, `trade-state`, `trade-commit`, `trade-abort`, `neon-death` |
| `pong` | `ts` (o seu), `serverTs` |
| `error` | `code`, `message` — códigos: `invalid-room`, `invalid-pid`, `already-joined`, `room-full`, `session-in-use`, `session-replaced`, `not-joined`, `rate-limited`, `unknown-event`, `invalid-eid`, `invalid-event`, `player-not-found`, `player-unavailable`, `server-authoritative`, `test-event-disabled`, `whirlpool-active`, `event-active`, `not-night`, `aurora-active`, `unknown-message`, `chat-filtered`, `name-filtered`, `serpente-invalid`, `trade-item-forbidden`, `trade-item-invalid`, `trade-busy`, `trade-not-found`, `trade-not-active`, `trade-closed`, `trade-version-mismatch`, `session-token-invalid` (fecha 4003), `catch-rejected` (com `reason`) |

**Snapshot de jogador** (`players[]`, `player-join`, `player-state`) — todos
os campos que o cliente envia no `state` e consome na renderização remota:
{pid, sessionId, cid, name, level,
appearance:{o,sk,ha,ht,hs,g,fc,om,pm,pc,bm,ac}, rod, lastRod, boat,
lantern, lt, x, y, vx, vy, dir, state, vertigo, inBoat, angle, boatSpeed, rodState,
bobber, moving, diving, teleport, suit, mask, tank, seq, hasState, stale,
presence, graceUntil, joinedAt, lastSeen}`.
Flags vão como `0`/`1`. **Campo ausente é neutro/ausente, nunca inventado:**
antes do primeiro `state`, `x`/`y` são `null` e `hasState:false`; sem
equipamento informado, `rod`/`lastRod`/`suit` são `""`, `boat`/`mask`/`tank`/
`level` são `null`. `presence` distingue `"online"` de `"reconnecting"`
(grace de 20s, com `graceUntil`).

> **Boia — formato canônico único: `bobber: [x, y]`** (array) ou `null`.
> É o que o cliente atual envia e o que a renderização remota consome.
> Na entrada o servidor aceita também o objeto legado `{x, y}`; na saída
> (snapshot) emite **sempre** `[x, y]`.

**Mundo** (`welcome.world` e campos da mensagem `world`):

```json
{
  "tod": 20.35,
  "weather": "Nublado",
  "aurora": 0,
  "ev": { "wid": "ev-3-a1b2c3", "defId": "cardume", "x": 1710, "y": -980,
          "regionId": "palmeiras", "regionName": "Ilha das Palmeiras",
          "startedAt": 1765000000000, "endsAt": 1765000150000, "seed": 123456 },
  "nextEventAt": null,
  "whirlpool": { "active": true, "x": 2751, "y": -2555, "radius": 78,
                 "startedAt": 1765000000000, "endsAt": 1765000150000, "nextAt": null },
  "ghostBag": { "active": true, "cycle": 998499, "chamber": 13,
                "startsAt": 1797298200000, "endsAt": 1797298800000,
                "x": 206, "y": -2834, "r": 129, "nextAt": 1797300000000 },
  "goal": { "catches": 42, "parts": [ { "pid": "abc123", "n": "Marina", "c": 30 } ] }
}
```

- `ev` é `null` sem evento ativo; `nextEventAt` é o horário previsto do
  próximo (epoch ms) ou `null` enquanto há evento ativo.
- `aurora` vai como **`1`/`0`** (o cliente compara `=== 1`/`=== 0`, igual ao
  modo broker — boolean nunca aplicava).
- `whirlpool` é **`null`** quando inativo (só assim o cliente desliga o
  redemoinho local) e objeto quando ativo; `whirlpoolNextAt` diz quando o
  próximo nasce.
- `ghostBag` é a Bolsa Fantasma da autoridade: `{active, cycle, chamber,
  startsAt, endsAt, x, y, r, nextAt}` — mesma agenda determinística do
  cliente (ciclo 30min, ativa 10min, câmara nunca 1/3/21); `nextAt` é o
  início do próximo ciclo. Presente ativa ou não.
- `goal.parts` vem ordenado por capturas (maior primeiro): `pid`, `n` (nome),
  `c` (capturas), **paginado em até 24 por snapshot** (`page`/`pages`) — o
  cliente valida esse teto; páginas extras chegam como eventos `goal-state`.

### Validação e limites

- `room`: `/^[a-z0-9][a-z0-9_-]{2,23}$/` · `pid`/`sessionId`:
  `/^[A-Za-z0-9_-]{4,64}$/` · nome até 24 caracteres · chat até 120 ·
  `level` 1–100 · `mask`/`tank` 1–9 · `suit` ∈ `cold|thermal|omni` ·
  `dir`/`state`/`rodState` só nos valores do jogo · ids (`rod`, `lastRod`,
  `boat`, `lantern`, aparência) só `[A-Za-z0-9_-]`, cores (`o`, `pc`) só
  `#rrggbb`, aparência nova (`g/fc/om/pm/bm/ac`) só nas whitelists do jogo.
  Inválido mantém o valor anterior (ou ausente) — nunca inventa equipamento.
- Coordenadas limitadas a ±9000; velocidade a 900px/s (`boatSpeed` a ±600);
  deslocamento maior que o plausível (`900 × Δt + 60`px) é puxado para o
  limite (clamp suave), salvo `teleport:1`, mudança de `vertigo` ou o
  primeiro `state` após reconectar. Boia a mais de 900px de quem pesca é
  descartada (`null`).
- Taxas: `state` 30/s, `chat` 3/3s, `event` 30/5s, totem/teste limitados,
  teto geral de 60 mensagens/s por conexão. Sala cheia (padrão 32, incluindo
  quem está reconectando) recusa com `room-full`; reconectar não é barrado.
- Sessão: mesmo `pid` + `stok` válido = uma identidade (token rotaciona a
  cada `hello` aceito, graça de 60s p/ o anterior; `pid` conhecido sem
  `stok` válido fecha com 4003 sem derrubar a sessão legítima). Reconectar
  substitui o socket antigo
  (avisado com `session-replaced`, fechado com código 4001, sem voz e sem
  remover a nova ao fechar), cancela o grace e não anuncia saída/entrada.
  Trocas demais seguidas (duas abas brigando) são recusadas com
  `session-in-use`. Sem `hello` em 15s a conexão é encerrada; ping de
  protocolo a cada 30s; 90s sem atividade encerra (cai no grace de 20s, que
  expira em `player-leave` — ninguém fica online para sempre).

### 8.1 Segurança do WebSocket e origens (ALLOWED_ORIGINS)

Handshake validado por inteiro: método `GET`, caminho `/` ou `/ws`, headers
`Upgrade: websocket` + `Connection: upgrade`, `Sec-WebSocket-Version: 13`,
`Sec-WebSocket-Key` de 16 bytes e **Origin na allowlist**. Frames de cliente
precisam de máscara (RFC 6455), sem bits RSV, controle nunca fragmentado e
≤125 bytes, mensagem ≤256KB (acima encerra com 1009), texto em UTF-8 válido
(senão 1007), binário recusado (1003), fragmentação remontada, ping→pong e
close respondido com close. **Em produção use sempre `wss://`** (Render/
Railway/Caddy terminam o TLS); `ws://` só para teste local — o jogo em HTTPS
nem aceita `ws://`.

Por padrão só conectam o jogo publicado
(`https://ryanoliveiralages-create.github.io`) e `localhost`/`127.0.0.1`
(qualquer porta, para desenvolvimento). Para hospedar o jogo em outro
endereço, configure a lista explicitamente — não deixe qualquer origem
entrar em produção sem decidir isso:

```
ALLOWED_ORIGINS=https://seu-usuario.github.io,https://seu-dominio.com
```

Aceita origens exatas e curinga de subdomínio (`https://*.github.io`).
`ALLOWED_ORIGINS=*` libera qualquer origem (só conscientemente, ex.: teste
aberto). Handshake sem `Origin` (cliente não-navegador) é aceito por padrão;
`OO_REQUIRE_ORIGIN=1` recusa. Os health checks HTTP do Render/Railway
(`GET /`) não passam pela checagem de origem e continuam funcionando.

### 8.2 v18 — contas, perfil autoritativo, economia, catch e atividades

Clientes novos enviam no `hello`: `{protocol:18, slotId, accountId?, secret?,
...campos legados}`. O `welcome` ganha `{protocol:18, caps:[...],
account:{exists, rev, profile|null, pendingClaims:[]}, act:{...resumo},
guild:{...}|null, guildInvites:[{guildId,name,tag,by}]}` (guild é o
snapshot da sua guilda ou null; convites vão à parte). Clientes legados (sem `protocol:18`) continuam como na
v17.2 — mundo, chat, presença, trocas em escrow e validação de captura
declarada. **Solo e broker público não passam por este servidor** e seguem
não-autoritativos (o cliente rotula o modo).

**Conta (v18.3, sem fricção).** O hello já resolve a identidade:
pid sem conta cria **conta automática** interna (`auto:true`, vinculada
ao pid, secret/recovery aleatórios desconhecidos — só hashes, nunca
enviados); pid com conta vinculada exige `stok` válido (pid sozinho
não toma conta de ninguém; impersonação = `session-token-invalid` +
close 4003); hello com `accountId`+`secret` **legado válido** usa a
conta/perfil existentes e dispensa o stok; credencial inválida/velha é
ignorada com auditoria e cai p/ a identidade automática (**não fecha
mais 4003**). O `welcome.account` traz `{exists, auto, identity:
'auto'|'legacy', accountId, slotId, rev, profile, pendingClaims}`.
`{t:'auth-register', opId}` em conta automática responde
`{t:'auth-ok', opId, ok:true, auto:true, accountId, account}` **sem**
secret/recovery (cliente antigo não quebra); só cria conta legada com
códigos se ainda não houver conta vinculada (ex.: `econLocked` no
hello). `{t:'auth-revoke', opId}` em conta automática é no-op ok sem
segredo; em conta legada troca o segredo (o antigo morre na hora).
`{t:'auth-recover', accountId, recoveryCode}` **antes** do hello emite
segredo+código novos p/ conta legada e revoga os antigos. Trade-off
honesto: **o token do aparelho é a identidade** — perder
aparelho/token = identidade nova (save local intacto re-sincroniza via
`profile-auto-sync`; ver `NOTAS_v18.3.md`). `econLocked` nunca cria
conta automática (fail-closed).

**Perfil autoritativo** por `(accountId, slotId)`:
`{rev, coins, xp, level, fishBag:[{uid,fishId,rarity,mutation,weight,value,
region,fav}], aquarium:[uid], materials, baits, potions, auroraTotems,
treasureMaps, vertigoMapOwned, ownedRods, equippedRod, rodEnchants,
rodDurability, ownedBoats, equippedBoat, diveGear, vertigoLanterns,
equippedLantern, equippedSuit, coldSuitOwned, craftedUpgrades, companions,
bestiary, unlockedRegions, openedChests, quests, defeatedBosses, rebirth,
stats, achievements, titles, progressFlags, cooldowns, importedAt}`.
`{t:'profile-import', opId, slotId, profile}` importa o save local **uma
vez** por conta+slot como perfil **`origin:'migrated'`**, com saneamento
duro + **relatório de migração** (ver §8.3: caps, `heldCoins`, fingerprint
calculado no servidor, `migration-reused` p/ o mesmo save em outra
conta/slot). `{t:'profile-auto-sync', opId, slotId, profile, fingerprint}` (v18.3)
é o caminho sem fricção: slot ocupado devolve o perfil do servidor
(`already:true`, nunca sobrescreve); slot vazio importa saneado igual
ao import (classe/quarentena valem), mas fingerprint/near-duplicate
reusado **não bloqueia** (só auditoria warn); idempotente por `opId`;
resposta `profile-auto-sync-result` com `profile`/`rev`/`class`.
`{t:'profile-create-native', opId, slotId}` cria o perfil
inicial **`origin:'native'`** num slot vazio (idempotente por `opId`; slot
ocupado = erro). `profileView` sempre traz `origin` + `migration{status,
fingerprint, importedAt, report, heldCoins}`. `progressFlags`/`cooldowns`
arbitrários do cliente **não** são aceitos na importação (são do servidor).
`{t:'profile-sync'}` devolve o perfil atual. O save local/solo **nunca é
apagado/alterado** pela migração.

**Economia.** `{t:'econ', opId, kind, payload}` →
`{t:'econ-result', opId, ok, rev, profile, error?, result?}`. Kinds:
`sell-fish{uid}`, `sell-bulk{rarities}`, `buy{cat,id,qty}` (cat:
rod/boat/lantern/bait/potion/totem/suit/companion/vertigo-map/dive/merchant;
merchant usa `id:"<regiao>:<kind>:<item>"` e qty = pacotes), `craft{recipeId}`,
`use-potion{id}`, `enchant{rodId}` (noite, consome 1 Relíquia Encantada não
favorita), `repair{rodId}`, `equip{cat,id}`, `fav{uid}`, `aquarium{uid,dir}`,
`claim{source,id}` (quest/contract/material-quest/boss/chest/site/mystery/
daily/creature/expedition/treasure-open{x,y,regionId}/treasure/secret/weekly
+ fontes de atividade; mapa do tesouro abre e cava no servidor, segredo de
região e contrato semanal de 40 capturas validadas também), `aurora-totem` (debita 1
totem e ativa a Aurora da sala atomicamente; a mensagem antiga
`{t:'aurora-totem'}` também debita se houver perfil e é recusada em
protocol 18 sem perfil), `death-penalty` (1% das moedas, cooldown 20s),
`expedition-start{id}` / `expedition-claim{id}` (5min, 50% de sucesso,
sorteio do servidor). **Preço/recompensa são sempre do servidor** (catálogos
extraídos do jogo embutidos no `server.js`); valores enviados pelo cliente
são ignorados. Toda operação exige `opId` único por conta (replay devolve o
resultado guardado, sem aplicar 2x — inclusive após restart) e aceita `seq`
monotônico opcional (velho = `stale-seq`). Cada sucesso grava no **ledger**
encadeado por hash (SHA-256) e salva o snapshot; atividade suspeita gera
auditoria com severidade, **sem ban automático**. Exceções documentadas:
preço de upgrade de mergulho (`nível²×2000`) e recompensa de criatura
observada (3000 moedas + 2 conhecimento) são definidos pelo servidor, pois o
cliente não tinha tabela única p/ eles; o aquário guarda lista de `uid`s.

**Captura por ticket.** Na mordida, `{t:'catch-ticket', opId, rodId, baitId,
enchantId, bobber:[x,y], vertigo, ...}` — o servidor valida posse de
vara/isca/encantamento, posição/região/nível/evento/Bolsa e **sorteia**
espécie/mutação/kg/valor/cópias/XP/extras com as regras do jogo portadas
(pesos de raridade, sorte da vara/isca/poção ativa no perfil, isca favorita,
preferências de hora/clima/estação, Aurora 7x, eventos oceânicos, Relíquia
Encantada 1/350, Serpente Anciã 2,5% só com a boia na poça neon; passivas de
vara simplificadas p/ os efeitos de captura). Resposta:
`{t:'catch-ticket-result', opId, ticketId, rarity, shape, lineBreak,
expiresAt, session}` (não revela a espécie; `session` é o roteiro do
minigame, §8.3). Durante o minigame o cliente transmite
`{t:'catch-progress', ticketId, seq, elapsedMs, barPos}` a cada ~100ms e
fecha com `{t:'catch-claim', ticketId, opId}` **só isso** — `outcome`/
`perfect`/`escaped`/`lineBreak` do cliente são ignorados (auditoria). O
servidor **replaya** a sessão e decide captura/fuga/perfect/linha; cunha o
peixe com `uid` do servidor, credita XP/materiais/mapa (1/200), atualiza
bestiário/stats/meta/torneio/missões/medidor/guilda, consome
isca/durabilidade e responde `{t:'catch-result', opId, ok, outcome, fish,
perfect, replay, profile, rev}`. Claim cedo/incompleto =
`catch-incomplete` **sem consumir** o ticket. Ticket é de **uso único**,
expira em 120s, 1 ativo por conta, vive só em memória (restart invalida).
Poções/HP/hunt valem os do **perfil**. O evento `catch` legado é recusado
p/ protocol 18 com perfil (`use-catch-ticket`) e mantido validado p/
legados (sem cunhar nada).

**Trocas autoritativas (único caminho).** Os dois lados precisam de
conta+perfil (`trade-requires-profile` senão — legado × legado também é
recusado). Ofertas referenciam `uid`/pilhas do perfil (validadas e
enriquecidas pelo servidor), itens ofertados ficam **travados** (hold: não
vendem/usam/consomem nem entram em outra troca), confirmação exige a mesma
`version` **e** o mesmo `offerHash` e revalida posse+holds, e o commit
transfere atomicamente entre perfis com `commitId` incluindo o hash da
oferta (idempotente, persistido). Varas continuam proibidas;
abortar/desconectar libera os holds sem duplicar nada. Commit e abort
( com motivo) vão p/ auditoria.

**Atividades (Fase 2)** via `{t:'act', kind, opId, ...}` →
`{t:'act-result',...}` + `{t:'act-state', act}` p/ a sala; o resumo `act`
também vai no `welcome` e em todo `world`:
`act{tournament{id,endsAt,ranking[{name,points,catches,bestKg}],podium},
season{id,ranking},missions{id,endsAt,items[{id,type,rarity,target,prog,
done,rewardCoins,contributors}]},eventMeter{id,endsAt,points,tiers,
tiersDone},boss{bossId,status,hp,maxHp,x,y,participants[]}|null,
expeditions[{siteId,checkpoints,contributors,expiresAt}],guildRanking[]}`.
Kinds: `boss-join{bossId}`, `boss-start`, `boss-shoot{shotId,x,y}`,
`boss-leave`, `exp-join{siteId}`, `exp-checkpoint{siteId,checkpoint}`,
`state`. Torneio/missões/medidor são automáticos (pontos de captura
validada) — não há join/contribute. Recompensas são creditadas direto
no perfil via ledger, avisadas com `{t:'act-reward', claim, profile, rev}`
e registradas em `pendingClaims` (`{claimId,source,id,slotId,reward,at,
credited}`) p/ o cliente confirmar com `{t:'claim-ack', opId, claimId}`
(idempotente; ack só remove claim já creditado, nunca apaga recompensa
não paga; offline recebe no próximo login; sem perfil ainda, o claim
espera a importação).

- **Chefe cooperativo** (5 chefes): `boss-join{ bossId }` (nível/cooldown/
  proximidade), `boss-start` (mín. 2, HP escala `×(1+0,75×(n-1))`),
  `boss-shoot{shotId,x,y}` (presença, alcance, cooldown, shotId único, dano
  sorteado pelo servidor), `boss-leave`. O chefe anda e ataca no servidor;
  recompensa cheia p/ quem contribuiu ≥ máx(50, 5% do HP).
- **Expedição em grupo** (16 locais): `exp-join{siteId}`,
  `exp-checkpoint{siteId,checkpoint}` com presença validada nos 4
  checkpoints; completa com ≥2 contribuidores distintos; cooldown por
  conta+local.
- **Torneio** de 10min: pontos por captura validada (raridade×cópias),
  ranking ao vivo, pódio creditado ao virar a janela e **ranking de
  temporada** mensal.
- **Missões colaborativas**: 3 por janela de 6h (determinísticas), progresso
  só de capturas/chefe/expedição validados; recompensa p/ quem contribuiu
  ≥5% do alvo.
- **Medidor de evento mundial**: capturas durante evento oceânico/Aurora
  somam pontos; tiers 10/25/50/100 creditam todos os contribuidores.

**Guildas** via `{t:'guild', kind, opId, ...}` → `{t:'guild-result',...}` /
`{t:'guild-state', guild, invites}` / `{t:'guild-chat',...}`: `create`
(nome 3–24 + tag 2–5, filtrados e únicos), `invite` (líder/oficial, por
`toAccountId` ou `toPid`), `accept`, `decline`, `leave`, `kick`, `promote`,
`demote`, `transfer`, `disband`, `chat` (cross-sala, filtrado), `info`.
Máx. 30 membros; tag/nome vão no snapshot de presença (`guildTag`/
`guildName`); pontos de temporada vêm de capturas/chefe/expedição e o
ranking de guildas vai no resumo `act`.

**Persistência schema 2.** O snapshot vira envelope
`{schema:2, version, generation, savedAt, checksum, payload}` (contas,
perfis, ledger, claims, guildas, temporadas, salas, tokens), gravado
atomicamente (tmp+fsync+rename, modo 0600) com **backups rotativos**
(`.bak1`…`.bak9`, `OO_BACKUP_KEEP=10`) e POST opcional p/ webhook a cada
save. No boot (**antes de escutar**): lock de instância única, checksum +
cadeia do ledger, geração local válida mais nova × snapshot externo
(`OO_STATE_RESTORE_URL`, §8.3) — externo só vence se for **mais novo**;
snapshot schema 1 (v17.2) migra automaticamente. Se **tudo** estiver
corrompido mas estado existia, a economia **trava fechada**
(`econLocked:true` no health) em vez de inventar saldos — o mundo legado
continua de pé. Transação interrompida: retry com o mesmo `opId` aplica uma
vez ou devolve o resultado persistido, sem duplicar. **Disco efêmero
continua sendo o limite** no Render free sem disco persistente: use disco
pago + `OO_STATE_FILE` no mount, ou webhook + restore externo (§8.3).

### 8.3 v18.1 — origem/migração, sessão de pesca, restore externo

**Origem.** Todo perfil tem `origin:'native'|'migrated'` e
`migration:{status, fingerprint, importedAt, report:[{field,action,detail}],
heldCoins}` (em `profileView`, no resultado de import/criação e como selo
`origin` nos rankings). Migrado **não** fica bloqueado de trocar nem por
tempo: os caps abaixo já clampam/retem o excesso, e a troca exige perfil
autoritativo dos dois lados (migrado ou nativo). No torneio/temporada o
migrado aparece no quadro geral com selo `origin:'migrated'` e fica **fora**
do `nativeRanking` (quadro só de nativos); quem pontua com perfil migrado
não entra no quadro nativo daquela temporada.

**Caps de migração** (só na importação; progresso ganho no servidor nunca é
re-clampado no restore; o save local não é tocado):

| Campo | Regra |
|---|---|
| Moedas | teto `20.000 + 2.998×nível²` (nv25≈1,89M, nv50≈7,52M, nv70≈14,71M, nv100=30.000.000); excesso → `heldCoins` em quarentena (não gastável), no relatório |
| Nível/XP | XP acumulado sobe o nível (consistência); nível plausível `≤ 1+2√evidência+5`, evidência = max(totalCaught, soma do bestiário) + 40×quests + 120×chefes + 25×descobertas (nv100 pede ~2.450 capturas-equiv.); acima disso clampa. Sem stats/bestiário (save antigo): mantém e sinaliza. `totalCaught` incompatível com o bestiário é clampado |
| Varas/barcos/companheiros | vara exige `req` do catálogo ≤ nível; barco gate aproximado por preço `√preço/10`; companheiro exige `req`; acima = removido |
| Pilhas | materiais/iscas/poções ≤ 999 cada; Totem de Aurora ≤ 50; mapas do tesouro ≤ 20 (maiores tiers ficam) |
| Bolsa de peixes | ≤ 300 peixes e valor total ≤ teto de moedas do nível (favoritos/aquário/maior valor preservados) |
| Equipamento | mergulho por nível (nv5→2, 15→3, 30→5, 45→7, 60→9); lamparina de Vertigo ≥65 (Fantasma ≥70); trajes/upgrades pelos reqs de receita (Térmico 20, Omni 50, Abissal 15, Radar 25, Frio ~35); mapa de Vertigo ≥40 |
| Progresso | quest concluída exige nível aproximado da etapa (Vertigo 65); chefe exige `minLevel`; região/baú/descoberta exigem req da região; mistério exige as pistas; conquistas mapeáveis são conferidas contra stats/bestiário (incompatível = removida; sem mapeamento = mantida e sinalizada); stats têm tetos por nível; contagens do bestiário ≤ 1,5×totalCaught+50 |

**Anti-reuso:** o `fingerprint` é SHA-256 calculado **no servidor** sobre os
campos centrais do save bruto (moedas/nível/XP/peixes/pilhas/varas/barcos/
companheiros/bestiário/quests/chefes/stats/conquistas) — o fingerprint
declarado pelo cliente é ignorado. O mesmo save em outra conta/slot =
`migration-reused` (auditoria + ledger registram origem/resultado). Limite
honesto: editar o save muda o hash; isto pega reuso do mesmo save, não
edição — quem limita edição são os caps acima.

**Sessão de pesca.** `catch-ticket-result.session`:
`{sessionId(=ticketId), seed, startedAt, minDurationMs, maxDurationMs,
expiresAt, barWidth, progRate, decayRate, schedule:[{atMs,target,cut?}],
serpente, springK, damping, maxVel, initialFishPos, initialProgress,
rarity}`. O cliente renderiza o peixe com a mola
(`acc = springK×(target−pos) − damping×vel`, `|vel|≤maxVel`) seguindo o
`schedule` (alvos novos a cada ~0,45–1,1s conforme a raridade), a barra com
largura `barWidth`, progresso inicial 0,2 subindo `progRate`/s dentro da
zona e caindo `decayRate`/s fora; entrada `cut:true` (só Tridente de
Atlântida, 25% por movimento, nunca no início) = +6% e atordoa o peixe
0,35s. `barWidth`/`progRate` derivam de raridade (dificuldade/movimento) e
tier da vara (controle) — aproximação documentada da família do cliente.
Durante o minigame: `{t:'catch-progress', ticketId, seq, elapsedMs, barPos}`
a cada ~100ms (sem ack em sucesso; amostra inválida =
`catch-progress-result{ok:false,error}`). Validação: `seq`/`elapsedMs`
monotônicos, `barPos∈[0,1]`, velocidade da barra ≤3,5/s (+folga),
`elapsedMs` não pode estar >2s à frente do relógio do servidor nem >8s
atrás. `{t:'catch-claim', ticketId, opId}` fecha: antes de
`minDurationMs` ou com replay incompleto = `catch-incomplete` (ticket
**não** consumido, pode continuar); replay decide `caught`
(progresso ≥1), `escaped` (progresso ≤0 após subir, ou `maxDurationMs`),
`perfect` (nunca fora da zona após 300ms de graça) e `line-break`
(peso > capacidade da vara, pré-determinado no ticket, após sessão mínima
com stream). Expirado = sem recompensa. Um ticket = uma recompensa;
`opId` repetido devolve o mesmo resultado. Posição: ticket exige presença
(`state`) prévia, boia dentro do alcance do arremesso+folga (900px) da
presença validada, coordenada declarada que contradiz a presença =
`false-position` (auditoria).

**Restore externo + lock.** Com `OO_STATE_RESTORE_URL`, o boot faz GET
(timeout `OO_STATE_RESTORE_TIMEOUT_MS`, `Authorization: Bearer
OO_STATE_WEBHOOK_SECRET` se definido) **antes** de escutar e compara
checksum/geração com o estado local: externo adulterado é rejeitado e
logado; externo indisponível é logado e o local vale; externo válido só
substitui local **mais antigo** (ou local corrompido/ausente, preservando o
corrompido como `.corrupt-*`); local e externo corrompidos = fail-closed.
Quem recebe o webhook precisa guardar o último snapshot e servi-lo nesse
GET. **Uma instância só:** `OO_STATE_FILE.lock` (pid+heartbeat 5s) recusa
segunda instância no mesmo estado; lock com heartbeat expirado
(`OO_LOCK_STALE_SEC`) ou pid morto é assumido; `OO_ALLOW_MULTI=1` desliga o
lock (**perigoso**). Configuração inválida/arriscada gera
`[config] AVISO/WARNING: ...` no log de boot. Recuperação manual: pare o
servidor, restaure um `.bakN`/snapshot externo válido como `OO_STATE_FILE`
(ou aponte o restore p/ ele) e suba de novo; confira `persistence` no
health (`restoredFrom`, `externalRestore`, `generation`, `econLocked`).

### 8.4 v18.1.1 — classes de migração, quarentena, estados de ticket, janela/desafio

**Três classes** (`profile.migration.class`, também `class` +
`competitiveEligible` nas respostas de import/criação/revalidação e nos
rankings; `origin` continua `native|migrated` p/ compatibilidade):

| Classe | Quem | Nível/caps | Rankings |
|---|---|---|---|
| `native-verified` | criado no servidor (`profile-create-native`) | progressão do servidor, sem caps de migração | geral + nativo |
| `migrated-evidence` | importado com evidência coerente | plausível `1+2√evidência+5`; caps da §8.3 | geral (selo migrado), fora do nativo |
| `migrated-unverified` | sem evidência, evidência fraca ou incoerente | nível **limitado ao plausível proporcional** (sem evidência: teto 6 — nunca nv100), moedas/bolsa pela metade do teto, pilhas ≤99, totem ≤5, mapas ≤5, bolsa ≤100 | **fora** do geral/pódio/temporada/prêmios; só `unverifiedRanking` |

Evidência = `max(totalCaught coerente, soma do bestiário) + 40×quests +
120×chefes + 25×descobertas + 10×conquistas (teto 20)`. Coerência
conferida: nível×XP, stats×bestiário (soma vs total, espécies vs total,
perfect/vertigo ≤ total), quests/chefes/descobertas vs nível/região.
Save declarando `origin:'native'` na importação é ignorado (importação é
sempre migrada). **Caps derivam da evidência, não do fingerprint** —
editar 1 moeda muda o hash mas não a classe/teto; além do fingerprint
exato, **near-duplicate forte** em outra conta/slot (≥3 uids de peixe em
comum cobrindo ≥80% da bolsa menor, ou bestiário ≥15 espécies com
Jaccard ≥0,9 + nível/total próximos) também é `migration-reused`.

**Quarentena (nada some, nada é usável):** excesso vai p/ `heldCoins`,
`heldItems:{fish,materials,baits,potions,auroraTotems,treasureMaps}` e
`heldUnlocks:{rods,boats,companions,lanterns,regions,quests,bosses,
discoveries,mysteries,achievements,vertigoMapOwned,coldSuitOwned,
craftedUpgrades,openedChests}` — fora de bolsa/equipamento/economia/
troca/ticket até liberar. `migration:{status,class,competitiveEligible,
fingerprint,importedAt,report,heldCoins,evidence,original,revalidations}`
guarda evidência, resumo do save original e o relatório completo; toda
decisão vai p/ auditoria + ledger.

**Revalidação:** `{t:'profile-revalidate', opId, slotId, profile}` —
reenvie um save **com evidência** (ex.: o completo, depois de importar um
antigo sem stats). Só libera o que já estava em quarentena/original,
**proporcional** ao nível plausível da nova evidência (nível nunca acima
do original importado; item novo do save reenviado não entra); pode subir
`migrated-unverified → migrated-evidence` e restaurar elegibilidade.
Resposta `profile-revalidate-result{ok,class,competitiveEligible,
evidence,reasons,released:{coins,fish,items,unlocks,levelFrom,levelTo},
migration,rev,profile}`. Idempotente por `opId`; repetir sem nada a
liberar devolve `released` zerado, sem duplicar.

**Estados do ticket** (`state` em **todas** as respostas de pesca,
inclusive erros, com `resume:{nextSeq,lastSeq,samples,lastElapsedMs,
expiresAt,sessionExpiresAt,serverElapsedMs,canCancel}`):
`created → streaming → incomplete ⇄ streaming → claim_pending →
completed | cancelled | expired`. `catch-incomplete` mantém o ticket
ativo em `incomplete` (continue o stream e finalize de novo). Segunda
captura simultânea na mesma conta = `ticket-active` com `activeTicket`
(estado/resume da ativa). Desconexão **não** cancela: o ticket fica
retomável até expirar; o sweeper expira (`expired`), limpa a conta e
apaga terminais após `OO_TICKET_KEEP_SEC`. Incompleto desconectado há
>30s sem progresso é cancelado quando um ticket novo é pedido.

**Janela + desafio (protocolo do cliente v18.1.1):**
`catch-ticket-result{ok,ticketId,state:'created',rarity,shape,lineBreak,
expiresAt,session,resume,region}` onde `session` **não** traz mais
`seed` nem a agenda inteira: `schedule` só até `elapsed+3500ms`,
`scheduleWindow:{fromMs,toMs,lookaheadMs,complete}` e
`challenge:{id,atMs,echoByElapsedMs}`. Conforme o tempo avança o
servidor empurra `{t:'catch-session-window',ticketId,state,resume,
window:{fromMs,toMs,lookaheadMs,complete,schedule:[entradas novas],
challenge}}` — o cliente **mescla** as entradas por `atMs` na agenda
local. Amostras `{t:'catch-progress',ticketId,seq,elapsedMs,barPos,
challengeId}` a cada ~100ms: `seq` estrito (duplicado/fora de ordem =
`seq-not-monotonic` c/ `detailKind`; pulo = `seq-gap`; **amostra recusada
não consome seq** — reenvie a partir de `resume.nextSeq`), ecoando o
`challengeId` mais recente recebido. Checkpoint a cada 2s de sessão,
eco válido até `echoByElapsedMs+1500ms`; sem eco = claim volta
`catch-incomplete/challenge-missing`. Pausa longa (gap >700ms entre
amostras) = `catch-incomplete/stream-gap` (saída limpa: `catch-cancel`);
atraso de rede em rajada dentro da folga de 8s é aceito. Outcome/
perfect do cliente continuam ignorados/auditados; padrões fracos
(intervalos perfeitamente regulares, chegada em rajada, jitter da
barra) viram flag de auditoria em `replay.antiCheat`, sem punição
sozinhos (o cliente real amostra regular e a rede entrega em rajada).

**Line-break corrigido:** peso acima da vara é pré-determinado no
sorteio do servidor; o claim é aceito **sem stream e sem
`minDurationMs`** (só `OO_LINEBREAK_MIN_MS` anti-spam; cedo demais =
`catch-incomplete/line-break-too-early` c/ `retryAfterMs`, retry vale).
Resultado forçado `line-break`, nunca captura; isca não consome,
durabilidade −1.

**Cancel/status:** `{t:'catch-cancel',opId,ticketId}` →
`catch-cancel-result{ok,state:'cancelled',alreadyCancelled,resume}` —
sem recompensa, isca/durabilidade intactas, idempotente (repetir devolve
o mesmo; `completed/expired` não mudam). `{t:'catch-status',opId,
ticketId?}` → `catch-status-result{ok,active,ticketId,state,outcome,
rarity,lineBreak,expiresAt,resume,session?}` — sem `ticketId` devolve o
ativo da conta (ou `state:null`); ativo volta com a janela/desafio
atuais p/ retomar após reconectar (checkpoints vencidos durante a queda
são perdoados; ecoe o desafio atual). Ticket de outra conta/slot =
`ticket-invalid` com `state:'unknown'` (sem vazar estado alheio).
Tickets são **em memória**: restart do servidor perde o ticket em
andamento (`catch-status` = `ticket-invalid`; peça outro) — perfil/
quarentena/classe persistem no snapshot schema 2.

**Limite honesto (bot):** janela+desafio impedem pré-computar o
minigame offline e provam um cliente vivo recebendo o roteiro em tempo
real, mas um bot rodando o cliente de verdade (ou lendo a janela e
simulando input dentro da física) continua indistinguível de habilidade
— o servidor limita ritmo/recompensa e decide o resultado, não prova
humanidade.


### Health check

`GET /` (ou `/health`) → `{"ok":true,"service":"ocean-odyssey-server",
"version":"18.3.0","protocol":18,"caps":[...],"rooms":N,"players":M,`
`"online":X,"reconnecting":Y,"connections":C,"accounts":A,"guilds":G,`
`"econLocked":bool,"persistence":{"enabled":true,"schema":2,"generation":N,`
`"econLocked":bool,"accounts":A,"guilds":G,"lastSaveAt":epochMs|null,`
`"restored":bool,"pathConfigured":bool},"uptime":segundos}` — `players`
inclui quem está no grace; `online`/`reconnecting` distinguem os dois
estados. `persistence` nunca expõe caminho nem conteúdo do snapshot.

---

## 9. Limites honestos (leia antes de divulgar)

- **Um processo só, snapshot em arquivo.** O lock recusa segunda instância
  no mesmo `OO_STATE_FILE`, mas réplicas com arquivos diferentes teriam
  mundos/economias separados — **não rode mais de uma instância**. No
  Render free o disco é efêmero: deploy/restart apaga o snapshot local;
  disco persistente pago ou webhook + `OO_STATE_RESTORE_URL` (§8.3)
  resolvem, desde que o recebedor guarde e sirva o último snapshot.
- **Conta = segredo + código de recuperação, sem e-mail/senha.** Quem
  guardar os dois entra de qualquer aparelho; perder os dois = perder a
  conta/perfil do servidor (o save local continua). Segredo vazado vale até
  `auth-revoke`/recuperação. Jogador legado segue só com token de sessão:
  quem reivindica um `pid` primeiro (servidor sem estado) fica dono dele.
- **Captura autoritativa com replay, barra ainda é do cliente.** Espécie/
  mutação/kg/valor/extras, roteiro do minigame (revelado em janela, com
  desafio ecoado — §8.4) e a decisão captura/fuga/perfect são do
  servidor; a posição da barra é transmitida pelo cliente e validada por
  plausibilidade (seq/velocidade/relógio/desafio/stream) — um bot com o
  cliente de verdade jogando dentro das regras físicas é indistinguível
  de habilidade. Posição no mundo continua declarada com
  clamp/anti-salto. Legado continua declarando a captura (validada contra
  as 218 espécies, sem cunhar nada).
- **Troca só autoritativa prova posse.** Sem conta+perfil dos dois lados
  não há troca; entre perfis, ofertas são validadas/travadas e o commit
  move os itens no servidor.
- **Filtro de linguagem por lista** (PT+EN + normalização anti-bypass +
  whitelist): barra o óbvio, mas sempre existe um jeito novo de escrever e
  falso positivo é possível. Não substitui moderação humana.
- **Bolsa/Serpente/neon validados pelo relógio e posição declarados:** a
  agenda é determinística e igual p/ todos, mas a posição do jogador é
  declarada pelo cliente (com clamp/anti-salto) — a morte neon do servidor
  é confirmação da autoridade, não simulação física completa.
- **Escala:** pensado para salas de amigos (teto padrão 32/sala). Centenas de
  salas simultâneas funcionam num processo só, mas sem garantia — se o jogo
  crescer, o próximo passo é separar salas por processo com um roteador.
- Plano grátis do Render dorme (ver passo 2): primeiro acesso do dia demora
  ~30–60s. Sem disco persistente, deploy/restart apaga também contas,
  perfis e guildas da v18 — para valer, use disco persistente.

---

## Arquivos

```
server.js            o servidor inteiro (HTTP health + WebSocket + mundo)
package.json         npm start / npm test, Node >= 18, zero dependências
test/server.test.js  testes automatizados (cliente WS mínimo próprio)
.env.example         variáveis de ambiente comentadas
render.yaml          blueprint opcional do Render
README.md            este arquivo
```
