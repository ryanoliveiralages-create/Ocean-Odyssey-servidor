# Ocean Odyssey — Servidor 18.3.0 (notas da versão)

Atualizar JUNTO com o jogo v18.3 (index.html). Protocolo continua 18;
caps novas: `auto-identity`, `profile-auto-sync`.

## Identidade sem fricção (o jogador não vê código nenhum)

- **Hello sem conta** cria silenciosamente uma conta interna automática
  (`auto: true`) vinculada ao `pid` do aparelho e persiste o vínculo.
  O `secret`/`recoveryCode` dessa conta são aleatórios **desconhecidos**
  (só os hashes ficam no servidor) e **nunca são enviados ao cliente**.
  O `welcome.account` traz `{exists: true, auto: true, identity: 'auto',
  accountId, profile, ...}`.
- **Reconexão** é `pid` + `stok` (o `sessionToken` do último welcome,
  que o cliente já guarda): a mesma conta e o mesmo perfil voltam
  automaticamente. `pid` sozinho, sem token válido, **não** entra na
  conta de ninguém (`session-token-invalid` + close 4003, sem derrubar
  quem já está conectado).
- **Conta legada** (registrada com secret/recovery nas versões
  anteriores) continua funcionando igual: hello com
  `accountId`+`secret` válido usa a conta e o perfil existentes, sem
  wipe, e dispensa o `stok`. `auth-recover`/`auth-revoke` legados
  continuam emitindo códigos novos.
- **Credencial inválida/velha no hello não fecha mais 4003**: é
  ignorada (com auditoria) e o hello cai para a identidade automática
  do aparelho — pid novo ganha conta automática própria; pid vinculado
  com `stok` válido entra na conta vinculada. Tentativas demais por IP
  param de validar a credencial (anti-brute-force), mas também não
  fecham a conexão.
- **`auth-register` em conta automática** responde `auth-ok` com
  `ok: true, auto: true` e a conta, **sem** `secret`/`recoveryCode`
  (cliente antigo que chama register depois do hello não quebra e
  nenhum código é mostrado). `auth-revoke` em conta automática é
  no-op `ok` sem emitir segredo.
- **`econLocked` (fail-closed) preservado**: com o estado corrompido,
  nenhuma conta automática é criada; o jogador entra no mundo sem
  conta e a economia continua recusada até o dono restaurar o estado.
- Limite anti-abuso: `OO_AUTO_IDENTITY_PER_HOUR` (padrão 300/IP/hora);
  acima disso o hello entra no mundo sem conta (auditoria), sem criar.

## `profile-auto-sync` (sincronizar o save sem travar)

Nova mensagem `{t:'profile-auto-sync', opId, slotId, profile, fingerprint}`
→ `{t:'profile-auto-sync-result', opId, ok, already?, slotId, origin,
class, competitiveEligible, migration, fingerprint, rev, profile}`:

- Slot **já com perfil**: devolve o perfil do servidor com
  `already: true` — **nunca sobrescreve** o progresso autoritativo.
- Slot **vazio**: importa o save saneado igual ao `profile-import`
  (classe de migração, caps e quarentena `heldCoins`/`heldItems`
  valem do mesmo jeito), **mas fingerprint/near-duplicate reusado não
  bloqueia** — só gera auditoria `warn`. É o caminho de quem perdeu o
  aparelho/token: identidade nova, mesmo save local re-sincroniza.
- Idempotente por `opId` (replay devolve o resultado + perfil atual).
- O `profile-import` legado continua **estrito** (reuso =
  `migration-reused`), para quem ainda usa o fluxo antigo.

## Trade-off de segurança (honesto)

**O token do aparelho É a identidade.** Não há senha nem código de
recuperação para mostrar, guardar ou digitar — em troca:

- Perder o aparelho, limpar os dados do navegador ou perder o token
  guardado = **identidade nova** no servidor. O save local continua
  intacto no aparelho (nunca é apagado) e re-sincroniza saneado via
  `profile-auto-sync` na identidade nova; o que existia só no servidor
  (perfil autoritativo antigo, guilda, ranking daquela conta) fica na
  conta antiga, inacessível sem o token.
- Quem só sabe o `pid` de outro jogador **não** consegue entrar na
  conta dele: conta vinculada exige o `stok` válido.
- Token vazado = identidade vazada até a próxima rotação (cada hello
  aceito rotaciona; o anterior vale só na graça de 60s).
- Contas legadas com secret/recovery mantêm a recuperação por código.

## Vertigo online — auditoria e correções

Verificado com dois clientes (presença `vertigo`/posição/lanterna nos
dois sentidos), ticket em Vertigo (só espécies de Vertigo; flag
superfície×Vertigo divergente da presença = `vertigo-mismatch`), Bolsa
Fantasma no snapshot do mundo (agenda/câmara/poça, transição), Serpente
Anciã (só com Bolsa ativa **e** boia dentro da poça neon — fora da
poça ou com Bolsa inativa, zero sorteios), morte neon do servidor,
Aurora/clima no snapshot e claims de segredo/local.

Bugs corrigidos:

- **Gate de lugar furável sem presença**: comprar vara de Vertigo
  (profundezas/abissal/prismática/vertigem) só conferia o lugar se o
  jogador já tivesse enviado `state`; não enviar presença furava o
  gate. Agora exige presença validada em Vertigo (`wrong-place`).
- **Lamparina, mapa de Vertigo e Totem de Aurora sem gate nenhum**:
  compravam de qualquer lugar (o totem, de qualquer hora). Agora:
  lamparina e mapa só em Vertigo; totem só em Vertigo **e à noite**
  (NPC exclusivo), como no jogo.
- **Claim de segredo/local/diária/tesouro sem presença**: sem `state`,
  a conferência de distância era pulada. Agora exige presença na
  superfície perto do ponto (além das condições do oceano global, que
  já valiam).
- **Catch legado contradizendo a presença**: peixe de Vertigo com
  presença na superfície (ou vice-versa) era aceito se `v`/`region`
  fossem omitidos. Agora a presença validada decide
  (`region-mismatch`); Relíquia Encantada continua em qualquer lugar.

## Compatibilidade

- Cliente e servidor atualizam juntos (jogo v18.3 + servidor 18.3.0),
  mas cliente antigo também entra: ganha conta automática, o
  `auth-register` responde ok sem códigos e o `profile-import` estrito
  continua existindo.
- Save local, 3 slots, contas/perfis/guildas existentes e persistência
  schema 2 sem mudanças de formato (conta automática é uma conta comum
  com `auto: true` e `boundPid`). Disco gratuito do Render continua
  efêmero: sem disco persistente, contas/perfis somem num deploy novo
  (o save local re-sincroniza saneado na identidade nova).
