# Ocean Odyssey servidor 18.3.1 — Pesca Online Corrigida

Correção urgente do minigame online (relato do Ryan: progresso começando
em 99%, pescando sozinho em loop, avisos repetidos, rápido demais).

Causas corrigidas:
- Relógio da sessão começava no ticket; a intro de 1s da fisgada fazia a
  primeira amostra chegar «atrasada» (stream-late-start) e toda captura
  online voltava incompleta, retomando em 99% infinitamente. Cliente agora
  inicia o relógio no minigame; servidor integra o replay a partir da
  primeira amostra (cliente antigo também funciona).
- progRate do servidor era 0,43–0,62/s (3–10x o solo). Agora igual ao
  solo: 0,165 x 0,82 x fator de raridade x bônus de tier. Decay idem.
- Física do peixe do replay (mola/velocidade/agenda) alinhada ao solo e o
  cliente usa exatamente os parâmetros da sessão na tela.
- Fuga legítima não espera mais a duração mínima; gap/duplicidade de
  amostra não trava mais a pesca; tolerância de discretização 98,5%.
- Cliente: incompleto repetido encerra com um aviso e libera a vara
  (anti-loop), retomada nunca acima de 80%.

Atualizar jogo e servidor juntos (v18.3.1 / 18.3.1).
