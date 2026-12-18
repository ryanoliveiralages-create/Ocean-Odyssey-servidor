# RESULTADOS DE TESTES — Ocean Odyssey v18.4.0

Execuções reais, sem resultados inventados.

| Suíte | Passaram | Falharam | Pulados | Tempo | Exit |
|---|---|---|---|---|---|
| Servidor principal (server.test.js) | 362 | 0 | 0 | 88,3s | 0 |
| Servidor v18.3 | 61 | 0 | 0 | 13,8s | 0 |
| Servidor v18.4 (nova, 112 checks) | 112 | 0 | 0 | 30,2s (reexecutada na integração: 112/112, 30,1s, exit 0) | 0 |
| Cliente sintaxe node --check + smoke Node (40 varas/contrato/modelo 10ms) | OK | 0 | — | — | 0 |

Total servidor: 535 checks, 0 falhas.
Baseline v18.3.1 era 361/362 (line-break flaky); agora determinístico.
Cobertura: 90 cenários listados mapeados nas suítes (pesca 1–20, peso 21–35, varas 36–43 todas as 40, barcos 44–60, perfil/persistência 61–74, multiplayer 75–90), FPS 30/45/60/90/120/variável mesmo desfecho, stress 300 sessões+replays unit, 120 ciclos ticket/cancel, 60 ops econ, 24 clientes simultâneos, reconexões/takeover, restart com ticket/casco.
Não executado: sessão real de 30 min em aparelho, dois celulares físicos, smoke visual Chromium (indisponível no ambiente do worker do cliente).
