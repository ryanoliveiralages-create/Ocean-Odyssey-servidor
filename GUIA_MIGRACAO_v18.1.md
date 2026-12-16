# Ocean Odyssey v18.1 — Guia de Migração

## Atualizar sem perder saves
1. Subir `index.html` v18.1 no repositório do jogo e os arquivos do servidor 18.1.0 no repositório do servidor (arquivos soltos na raiz, como sempre).
2. No Render: **Manual Deploy → Deploy latest commit**. Esse toque é do Ryan — o assistente não tem acesso à conta do Render.
3. Conferir o health do servidor: versão `18.1.0` e bloco `persistence`.
4. Abrir o jogo pelo link, ativar o online no servidor próprio e sincronizar a conta.

O save local (3 slots) nunca é apagado nem sobrescrito pela atualização. Solo e modo público (broker) continuam como antes.

## Perfil: migrado ou nativo
- Quem já importou o slot na v18.0: o perfil continua existindo e passa a ser rotulado **Perfil migrado 🧳**. Não precisa importar de novo (reimportação é recusada).
- Quem ainda não importou: pode importar o slot uma única vez (backup forçado antes) ou tocar em **Começar perfil nativo do servidor** para começar do zero sob autoridade do servidor (**Perfil nativo 🛡️**, ranking nativo separado).
- Na importação, o servidor valida e limita valores: excesso de moedas vai para quarentena (`heldCoins`, não gastável), itens acima do nível são removidos e cada ajuste aparece no relatório de migração no painel online. O save local permanece intacto com os valores originais.
- O mesmo save não pode ser migrado para outra conta/slot.

## Pesca e trocas na v18.1
- Pesca no servidor próprio: o resultado é decidido pelo servidor a partir da sessão de pesca; cliente e servidor precisam estar ambos na v18.1/18.1.0. Servidor antigo gera aviso de incompatibilidade.
- Trocas: só entre perfis autoritativos sincronizados. O caminho legado foi desativado por segurança; quem não sincronizou vê mensagem explicando, nenhum item é movido.

## Persistência (importante)
- Render free = disco efêmero: deploy/restart apaga contas/perfis/guildas **sem** disco persistente ou restore externo. Para persistência real, escolha uma:
  - Disco persistente pago no Render + `OO_STATE_FILE=/data/oo-state.json` (caminho do mount).
  - Backup externo: `OO_STATE_WEBHOOK_URL` recebe o snapshot (POST) e `OO_STATE_RESTORE_URL` serve o último snapshot válido no boot (GET), com `OO_STATE_WEBHOOK_SECRET` como Bearer nos dois sentidos. O servidor verifica checksum/geração antes de restaurar e nunca sobrescreve dado local mais novo com snapshot antigo.
- Uma instância só: o lock `OO_STATE_FILE.lock` recusa uma segunda instância sobre o mesmo estado. Não rode réplicas.
- Recuperação: snapshot corrompido é preservado como `.corrupt-*`; se local e externo estiverem inválidos, a economia trava (fail-closed) em vez de inventar saldo — restaure um snapshot válido e reinicie.

## Rollback
Voltar para v18.0/18.0.0 não apaga o save local, mas perfis criados/migrados na v18.1 podem não ser lidos pelo servidor antigo. Faça backup do snapshot antes de qualquer rollback.
