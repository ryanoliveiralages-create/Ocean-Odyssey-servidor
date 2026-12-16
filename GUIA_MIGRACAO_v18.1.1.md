# Ocean Odyssey v18.1.1 — Guia de Migração (servidor 18.1.1)

## Atualizar
1. Subir o `index.html` v18.1.1 no repositório do jogo e os arquivos do
   servidor 18.1.1 no repositório do servidor (arquivos soltos na raiz).
   **Cliente e servidor atualizam juntos**: o protocolo de pesca mudou
   (agenda em janela + desafio ecoado); cliente v18.1 contra servidor
   18.1.1 não completa o minigame (sem eco de desafio/agenda completa).
2. No Render, se não redeployar sozinho: **Manual Deploy → Deploy latest
   commit**.
3. Conferir o health (`GET /`): `version: "18.1.1"`, caps com
   `migration-classes`, `profile-revalidate`, `catch-cancel`,
   `catch-status`, `catch-schedule-window`, `catch-challenge` e o bloco
   `persistence`.

## O que muda p/ quem já joga
- Perfis já no servidor **não são re-clampados**: nível/itens ganhos no
  servidor ficam. Perfil migrado antigo sem classe ganha a classe
  derivada da evidência no restore (pode virar `migrated-unverified` e
  sair dos rankings competitivos até revalidar — sem perder progressão).
- Importação nova sem evidência (ex.: save antigo sem stats/bestiário)
  entra `migrated-unverified`: nível limitado ao plausível (sem
  evidência, teto 6), excesso em quarentena (`heldCoins`/`heldItems`/
  `heldUnlocks`, nada some), fora dos rankings competitivos.
- Revalidação: no jogo, reenviar o save completo com evidência
  (`profile-revalidate`) libera a quarentena proporcionalmente e pode
  subir p/ `migrated-evidence`.
- Pesca: estados de ticket, `catch-cancel`/`catch-status`, agenda em
  janela + desafio, line-break imediato sem travar.

## Persistência (limite honesto)
Render free = disco **efêmero**: sem disco persistente pago
(`OO_STATE_FILE` no mount) ou webhook + `OO_STATE_RESTORE_URL`, contas/
perfis/guildas somem em deploy/restart. O restore externo continua
conferindo checksum/geração no boot (externo só vence local mais antigo/
corrompido; adulterado é rejeitado; indisponível usa o local).

## Rollback
Voltar p/ 18.1.0 não apaga o save local, mas perfis com
classe/quarentena da v18.1.1 podem não ser lidos pelo servidor antigo.
Faça backup do snapshot antes de qualquer rollback.
