# GUIA DE MIGRAÇÃO — Ocean Odyssey v18.4.0

## Compatibilidade
Cliente v18.4.0 (protocolo 19) exige servidor 18.4.0. Servidor recusa hello com protocolo/versão antigos com erro claro e fecha; cliente antigo sem protocol entra só presença, sem economia. Atualize os dois juntos.

## Instalação/atualização
1. Subir index.html v18.4.0 no repositório do jogo (GitHub Pages).
2. Subir arquivos do servidor (zip, soltos na raiz do repo do servidor).
3. Render: Manual Deploy → Deploy latest commit. Build `echo ok`, Start `npm start`.
4. Verificar health: versão 18.4.0, protocolo 19.

## Migração de dados
- Save local intacto; campos aditivos. boatHulls ausente = casco 100, migrado/saneado pelo servidor (só barcos possuídos, clamp 0–100).
- Perfis/contas/guildas existentes preservados; tickets ativos persistem no snapshot e retomam ou expiram de forma controlada no restart.
- Render free é efêmero: sem disco persistente pago (OO_STATE_FILE no mount) ou webhook+restore, deploy/restart zera estado do servidor; o jogo re-sincroniza do save local. Health declara isso (mode/durable/warning).

## Limitações
Teste em celular e dois celulares físicos pendentes. Estresse de 30 min reais não executado (automatizado acelerado executado).
