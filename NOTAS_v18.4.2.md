# Ocean Odyssey servidor 18.4.2 — notas

Entrega visual imediata do peixe sobre a 18.4.1 (protocolo 19 mantido).
Cliente e servidor atualizam JUNTOS (cliente v18.4.2 exigido).

- Ticket de pesca carrega `preview` visual (espécie, nome, raridade,
  forma, mutação e peso canônico sorteados pelo servidor) também no
  `catch-status` de ticket ativo. O cliente só exibe ao vencer o
  minigame, no mesmo instante, enquanto o claim confirma em paralelo.
- Preview NÃO é recompensa: inventário, XP, moedas, cópias, bestiário e
  desfecho continuam decididos só no `catch-claim` (replay). Se o
  servidor recusar/fuga, o cliente retira o peixe antecipado da tela.
- `catch-status` de ticket terminal devolve desfecho + peixe/cópias/XP
  guardados + perfil atual: ack perdido (perda de pacote/reconexão)
  recupera a recompensa uma única vez, sem duplicar.
- Cap nova no health: `catch-visual-preview`.
- Barcos/casco, movimento, eventos, clima, varas, regiões, NPCs, solo,
  stream-gap, tickets e anti-reabertura não foram alterados.

Testes: `npm run test:all` (server + v18.3 + v18.4 + v18.4.1 + v18.4.2).
