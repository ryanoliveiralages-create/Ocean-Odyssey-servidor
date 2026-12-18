# Ocean Odyssey servidor 18.4.3 — notas

Confirmação em segundo plano sobre a 18.4.2 (protocolo 19 mantido).
Cliente e servidor atualizam JUNTOS (cliente v18.4.3 exigido).

- Minigame encerrado + claim enviado não trava mais a vara: novo
  `catch-ticket` é aceito enquanto o anterior confirma em segundo plano
  (`claim_pending` ou `incomplete` com `claimAttempted`), até 8
  confirmações pendentes por conta/slot. Ticket ativo sem claim
  (minigame em andamento) continua bloqueando o segundo arremesso.
- O ticket em fundo continua decidível pelo `catch-claim`/`catch-status`
  pelo id: um peixe e um `opId` por pescaria, idempotência intacta,
  recompensa só do replay do servidor.
- Isca das confirmações pendentes fica reservada na criação de novo
  ticket (consumo continua no claim): 1 isca não rende 2 pescarias.
- Cap nova no health: `catch-background-confirm`.
- Barcos/casco, movimento, eventos, clima, varas, regiões, NPCs, solo,
  stream-gap, preview visual e anti-reabertura não foram alterados.

Testes: `npm run test:all` (server + v18.3 + v18.4 + v18.4.1 + v18.4.2
+ v18.4.3).
