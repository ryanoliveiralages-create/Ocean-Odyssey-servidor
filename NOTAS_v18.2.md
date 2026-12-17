# Ocean Odyssey — Servidor 18.2.0 (notas da versão)

Atualizar JUNTO com o jogo v18.2 (index.html). Sem o servidor novo, o
resgate online de segredo usa a recompensa antiga e o reparo de casco
online é recusado.

## Mudanças
- **Segredos das 16 ilhas** (`claim {source:'secret', id, x, y}`): o
  servidor valida as condições do **oceano global da sala** — estação
  real (rotação de 9h), clima da sala, dia/noite do relógio da sala e
  Aurora da sala quando exigida (Caverna Cristalina e Santuário do
  Leviatã). O clima local da ilha não existe no servidor e nunca conta.
  A posição é validada contra o mesmo ponto determinístico do brilho no
  cliente (hash FNV `secret:<região>`), corrigindo recusas indevidas da
  validação antiga. Recompensas: 7.500–118.500 moedas, +30–67 de
  Conhecimento, material raro e Relíquias Encantadas nos mais difíceis —
  iguais às do solo.
- **`repair-boat {boatId, points}`**: debita
  `ceil(points × (8 + preçoDoBarco/25000))` moedas (mesmo preço exibido
  no cliente). O casco em si é estado local aditivo do aparelho
  (`boatHulls`); o servidor é a autoridade das moedas.
- **Materiais nas lojas dos Irmãos Comerciantes: +1000% (11×)**,
  idênticos aos preços do cliente (ex.: Madeira Flutuante 90 → 990;
  Osso de Leviatã 24.000 → 264.000). Valores de venda de peixes e
  recompensas de missões de material não mudaram.
- Venda em massa (`sell-bulk`) sem mudança de contrato; o cliente v18.2
  corrigiu o envio de `rarities` (lista), que antes podia ser recusado.

## Compatibilidade
- Protocolo continua 18; contas, perfis, migração, pesca por ticket,
  trocas, guildas e persistência sem mudanças.
- Disco gratuito do Render continua efêmero sem disco persistente pago
  + `OO_STATE_FILE` (limite já conhecido).
