# Ocean Odyssey servidor 18.4.1 — notas

Correção crítica da pesca online sobre a 18.4.0 (protocolo 19 mantido).
Cliente e servidor atualizam JUNTOS (cliente v18.4.1 exigido).

- `sessionTimeMs` = tempo confirmado do minigame (última amostra aceita),
  não relógio de parede do ticket — elimina o salto de ~1s da intro que
  criava gap contíguo e rejeição `stream-gap` em transmissão válida.
- Gap contíguo (pausa/jank/minimizar) e início tardio: replay conservador
  determinístico (sem ganho, com decay, perfect perdido), sem rejeitar.
  Seq faltando em gap longo: incompleto recuperável p/ reenvio do buffer.
- Claim com stream completo e duração cumprida decide terminal
  (captura/fuga) — nunca incompleto que reabra o minigame no cliente.
- Confirmação instantânea: resposta enviada antes da persistência
  (agendada/coalescida em 200ms); amostras pré-enviadas a 50ms pelo
  cliente; claim minúsculo com um opId por pescaria (idempotente).
- Barcos/casco, movimento, eventos, clima, varas, regiões, NPCs e solo
  não foram alterados.

Testes: `npm run test:all` (server + v18.3 + v18.4 + v18.4.1).
