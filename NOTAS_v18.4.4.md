# Ocean Odyssey servidor 18.4.4 — notas

Recast rápido igual ao offline sobre a 18.4.3 (protocolo 19 mantido).
Cliente e servidor atualizam JUNTOS (cliente v18.4.4 exigido).

- Isca sem estoque livre na criação do ticket (reservada pela
  confirmação em segundo plano ou estoque velho no cliente) não rejeita
  mais com `bait-not-owned`: a pescaria segue SEM isca (`baitId: ''`,
  `baitDowngraded: true` na resposta), sem bônus. 1 isca continua nunca
  rendendo 2 pescarias.
- Persistência pós-ticket/claim assíncrona e coalescida
  (`saveStateAsync`): serialização/checksum/escrita/fsync/rotação fora
  do caminho da pesca, saves serializados com a geração mais nova por
  último. Shutdown e token continuam síncronos.
- Cliente repete em silêncio o pedido de ticket rejeitado por causa
  transitória (`ticket-active`, presença, rate-limit etc.), mesmo
  `opId`, com presença fresca antes de cada tentativa — superfície e
  Vertigo no mesmo caminho. A fisgada não morre mais na hora.
- Cap nova no health: `catch-rapid-recast`.
- Barcos/casco, movimento, eventos, clima, varas, regiões, NPCs, solo,
  stream-gap, preview visual, fundo e anti-reabertura preservados.

Testes: `npm run test:all` (server + v18.3 + v18.4 + v18.4.1 + v18.4.2
+ v18.4.3 + v18.4.4).
