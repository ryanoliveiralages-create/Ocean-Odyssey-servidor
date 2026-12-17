# Ocean Odyssey — Servidor 18.2.1 (notas da versão)

Atualizar JUNTO com o jogo v18.2.1 (index.html).

## Correções
- **Venda segura**: `sell-bulk` aceita `keepRarities` (raridades
  vermelhas/guardar das Configurações) com prioridade absoluta sobre
  `rarities` — Relíquia vermelha nunca vende, mesmo se vier nas duas
  listas. Favoritos e itens em troca continuam protegidos.
- **Poções só com o Merlin**: `buy merchant` de poção é recusado
  (`wrong-place`); `buy potion` exige estar perto da Caverna Cristalina
  (Merlin). Irmãos Comerciantes não vendem mais poções.
- **Locais de desvendar**: `claim site` valida as condições do oceano
  global da ilha (mesmas do segredo); fora delas, `wrong-conditions`.

## Compatibilidade
- Protocolo continua 18; contas, perfis, pesca, trocas, guildas e
  persistência sem mudanças. Disco gratuito do Render continua efêmero.
