# Ocean Odyssey v18.1 — Resultados dos Testes

Execução real da suíte entregue (`npm test` = `node test/server.test.js`), reexecutada na integração final:

- **320 passaram, 0 falharam, 0 pulados**
- **Código de saída do processo: 0**
- Processo termina sozinho (sem timers/conexões presos)
- Sintaxe: `node --check server.js` OK; `node --check test/server.test.js` OK; script inline do `index.html` extraído e `node --check` OK
- Smoke do cliente (Node vm com stubs): agenda/corte/stream/claim com chaves exatas, selo migrado/nativo, botão nativo, erro de troca, resultado rejected — OK

Nota de integração: uma rodada intermediária teve 1 falha no teste de ranking (torneio de teste de 6s expirava antes das capturas); a janela do teste foi ajustada para 120s e a suíte completa foi reexecutada com 320/320.

## Cobertura v18.1 (além da suíte v18.0 adaptada ao novo claim)

**Importação:** perfil legítimo intacto; moedas adulteradas clampadas com excesso em quarentena; nível/XP falsos limitados pela evidência; varas/barcos/materiais falsos removidos/clampados; reuso da mesma migração em outra conta recusado; perfil nativo criado + replay idempotente; ranking nativo exclui migrado.

**Pesca:** claim sem sessão; `perfect:true` artificial ignorado; claim imediato recusado sem consumir; sem stream recusado; teleporte de barra/seq quebrada/barPos inválido/relógio falso recusados; reuso de ticket e segunda recompensa bloqueados; vara não possuída recusada; coordenadas falsas e ticket sem presença recusados; sessão expirada sem recompensa; fuga decidida por replay.

**Trocas:** legado sem perfil recusado (`trade-requires-profile`); item inexistente/do outro recusado; item reservado não vende via econ (hold); troca concorrente bloqueada; oferta modificada zera confirmações; confirm repetido idempotente com commit único; disconnect no meio aborta sem duplicar.

**Persistência:** restart restaura; restore externo válido no boot (com header de segredo); externo velho não sobrescreve local novo; local corrompido + externo válido usa externo e preserva o corrompido; externo adulterado sem local é rejeitado com fail-closed; externo indisponível é logado e o local é usado; lock recusa segunda instância, libera no shutdown e assume lock stale; falha de escrita mantém servidor de pé com `lastError` exposto.

**Anti-cheat:** sem conta econ/pesca/native recusados; schema inválido recusado com conexão viva; flood limitado por rate; preço/moedas do cliente ignorados e transação repetida não debita duas vezes; claim de quest não concluída recusado.

## Não testado
Aparelho real Android, dois celulares físicos simultâneos, Render/GitHub ao vivo. A suíte automatizada não substitui esses testes.
