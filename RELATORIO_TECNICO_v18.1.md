# Ocean Odyssey v18.1 — Relatório Técnico (Fase 1.1)

Atualização corretiva sobre a v18.0. Jogo e servidor preservados; nenhuma mecânica removida, save local intacto, solo e broker inalterados.

## Vulnerabilidades encontradas e correções

### 1. Importação de perfil confiando no cliente
**Antes:** `sanitizeProfile` aceitava até 1e12 moedas, nível 100 sem evidência, qualquer vara/barco do catálogo, pilhas até 9.999.
**Agora:**
- Origem separada: `profile.origin` = `migrated` ou `native`; selo no painel e no ranking; quadro de ranking nativo separado (`nativeRanking`) exclui migrados. Perfil nativo criado no servidor via `profile-create-native` (starter, idempotente).
- Caps por nível/evidência com relatório de ajustes (`profile.migration.report`, exibido no jogo): moedas `20.000 + 2.998×nível²` (nível 100 = 30.000.000), excesso vai para `heldCoins` em quarentena (não gastável, não negociável; save local intacto). Nível plausível limitado pela evidência (capturas/bestiário/quests/chefes/descobertas; nível 100 pede ~2.450 capturas-equivalentes; sem estatísticas, mantém e sinaliza). Varas exigem nível do catálogo; barcos/companheiros/lamparinas/trajes/mergulho/mapa de Vertigo gateados por nível; pilhas ≤999, totens ≤50, mapas ≤20, bolsa ≤300 peixes com valor total limitado; quests/chefes/regiões/descobertas/mistérios/conquistas conferidos contra catálogos e nível; bestiário clampado contra total de capturas.
- Fingerprint SHA-256 calculado no servidor sobre os campos centrais do save bruto: mesmo save em outra conta/slot é recusado (`migration-reused`), com auditoria e ledger. Reimportação no mesmo slot continua recusada.
- **Limite honesto:** save editado muda o fingerprint; quem limita a edição são os caps. Não existe prova criptográfica de um save offline antigo — por isso migrado e nativo são separados e rotulados.

### 2. Minigame de pesca declarado pelo cliente
**Antes:** cliente enviava `outcome`/`perfect` e o servidor confiava.
**Agora:** máquina de estados no servidor. `catch-ticket` valida conta/perfil/vara/isca/região/presença (boia a ≤900px da presença validada; coordenada falsa recusada e auditada), sorteia a recompensa e cria sessão com agenda de movimento do peixe (`schedule`), taxas, duração mínima/máxima e expiração. O cliente transmite `catch-progress` (~100ms: seq, elapsedMs, barPos) e o claim envia **só** `{ticketId, opId}` — `outcome/perfect/escaped/lineBreak` são ignorados e auditados. O servidor valida monotonicidade, velocidade da barra, relógio e faz **replay** da física (mola, progresso inicial 0,2, corte do Tridente +6%/stun 0,35s agendado, perfect = nunca fora da zona após 300ms de graça) para decidir captura/fuga; line-break é pré-determinado por peso > capacidade da vara. Claim cedo/incompleto não consome o ticket; um ticket = uma recompensa; replay de opId idempotente; sessão expirada sem recompensa.
**Limite honesto:** a agenda vai ao cliente, então o movimento é previsível; o servidor prova consistência física/duração do stream, não habilidade humana. Posição no mundo continua declarada com clamp/anti-salto e validação de distância da boia.

### 3. Troca legada sem posse real
**Antes:** caminho legado validava estrutura/atomicidade sem comprovar propriedade.
**Agora:** caminho legado **desativado**. `trade-req` exige conta + perfil autoritativo dos dois lados (`trade-requires-profile`, mensagem clara em PT no jogo). Posse e holds revalidados na confirmação; item reservado não vende/usa/consome via economia nem entra em outra troca; oferta modificada zera confirmações; versão/hash velhos recusados; commit atômico único; disconnect aborta sem duplicar; commit/abort auditados com motivo. Recurso de trocas mantido no caminho autenticado.

### 4. Persistência sem restauração externa
**Antes:** webhook só enviava backup; servidor não buscava de volta.
**Agora:** restore externo no boot, antes de escutar (`OO_STATE_RESTORE_URL` GET com `Authorization: Bearer OO_STATE_WEBHOOK_SECRET`, timeout, redirects ≤3, teto 64MB). Integridade por checksum + cadeia do ledger + geração: externo só vence local mais antigo ou corrompido; adulterado é rejeitado e logado; indisponível é logado e vale o local; local corrompido preservado como `.corrupt-*`; tudo corrompido = fail-closed (`econLocked`, não inventa saldo). Lock de instância única (`OO_STATE_FILE.lock`, pid + heartbeat; segunda instância recusada; lock stale assumido; `OO_ALLOW_MULTI=1` desliga com aviso de perigo). Config validada no boot com avisos. Health expõe estado da persistência sem vazar caminho/URL/segredo.
**Limite honesto:** Render free tem disco efêmero — sem disco persistente pago (`OO_STATE_FILE` no mount) ou restore externo configurado, deploy/restart apaga contas/perfis. Não é persistência definitiva nesse plano. Restore externo depende do operador guardar o snapshot do webhook e servi-lo no GET. Uma instância só.

### 5. Anti-cheat geral
Schema estrito, replay/opId idempotente, rate limit/flood, tamanho de mensagem, autenticação obrigatória em econ/pesca/troca/native, preço/moedas do cliente ignorados, quest não concluída recusada, auditoria com severidade e sem banimento automático por anomalia única (mantido da v18.0 e coberto por testes).

## Arquivos modificados
- `index.html` (jogo v18.1): sessão/agenda/stream de pesca, claim só com ticket, selo migrado/nativo + relatório de migração + quarentena, botão de perfil nativo, aviso pré-importação, mensagens de troca autoritativa, Update Log v18.1.
- Servidor: `server.js` (18.1.0), `test/server.test.js`, `README.md`, `.env.example`, `render.yaml`, `package.json`.

## Testes
Ver `RESULTADOS_TESTES_v18.1.md`: **320 passaram, 0 falharam, 0 pulados, exit 0**; sintaxe do cliente e do servidor OK. Sem teste em aparelho real/dois celulares — isso continua pendente e não é substituído pela suíte.

## Deploy
O assistente não tem acesso à conta do Render: **Manual Deploy continua sendo um toque do Ryan** (Render → Ocean-Odyssey-servidor → Manual Deploy → Deploy latest commit), depois de o jogo e o servidor serem subidos no GitHub.
