# Ocean Odyssey v18.1.1 — Resultados dos Testes (servidor)

Suíte: `node test/server.test.js` (cliente WebSocket mínimo próprio,
servidores reais em processos filhos, relógios curtos via env).

- **354 passaram, 0 falharam, 0 pulados, exit 0** (~75s nesta máquina, timeout 180s).
- Sintaxe: `node --check server.js` e `node --check test/server.test.js` OK.
- Baseline v18.1.0 antes das mudanças: 320/320, exit 0 (~59s). O
  travamento relatado (~212 checks) não reproduziu aqui; o harness foi
  endurecido mesmo assim: watchdog global (`OO_TEST_TIMEOUT_MS`,
  padrão 150s) com último check, registro de filhos/clientes com
  limpeza, kill SIGTERM→SIGKILL, timeout por seção (`withTimeout`) e
  diagnóstico no trade-req. Uma falha real encontrada no caminho: o
  fixture compartilhava uids de peixe entre contas e o near-duplicate
  (correto) recusava a segunda importação — fixture corrigido.

## Cobertura nova v18.1.1 (34 checks)
Migração (13): native-verified; evidence nv100 intacto; sem evidência
nv100→unverified nv6+quarentena+held não gastável; stats plausível;
incoerência grave; XP gigante sem evidência; excesso em heldItems
(caps apertados) + peixe em quarentena não vende; near-duplicate com
1 moeda editada; revalidate sobe classe/libera + idempotência;
revalidate parcial proporcional; ranking unverified separado;
persistência snapshot+restart com classe/quarentena.

Pesca (16 cenários): normal c/ janela+desafio; perfect (unit replay);
fuga; line-break sem stream (early+retry); early claim
incomplete+resume+retry; simultâneo recusado; seq-gap/duplicado +
status resume; cancel idempotente; atraso de rede em rajada; pausa
stream-gap; reconexão retoma; desafio não ecoado; posse de outra
conta; terminal completed (reuso/cancel/status); padrão regular
sinalizado (unit); expiração libera conta. Mais health/caps.

## Não coberto aqui
Aparelho real, dois celulares simultâneos, cliente v18.1.1 (protocolo
na §8.4 do README p/ implementação do cliente) e Render de verdade
(deploy/manual deploy continuam do dono).

## Cliente
- `node --check` do JS extraído do HTML: OK.
- Smoke headless (DOM stub, script real, métodos do protótipo): **27/27**.
- Integração de protocolo revisada: `challengeId` ecoado,
  `catch-session-window` mesclada no cliente.
- Reexecução da suíte do servidor na integração: **354/354, exit 0, 74,1s**.
- Total: 354 servidor + 27 cliente = **381 checks, 0 falhas, 0 pulados**.
- Não executado: aparelho real, dois celulares, Render ao vivo.
