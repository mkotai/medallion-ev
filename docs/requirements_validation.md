# Validação contra os requisitos (Etapa 8)

Fonte dos requisitos: `docs/SI PSE DE Interview project (1).pdf`. Estado verificado em 13/12/2026, na conta `vob46795` e no Workspace `medallion-ev`. **Atualizado em 25/12/2026 na conta nova `ROCQMRF.VX45265`** (AWS sa-east-1, migrada em 22/12 com `deploy.sql`; deploy completo na ordem nova e readiness 16/16 PASS em 25/12).
Status: **OK** = implementado e com evidência testada · **Parcial** = existe, mas falta parte do que o PDF pede · **Pendente** = não feito · **Doc** = item de documentação, previsto para a próxima fase.

> **Escopo desta validação (decisão do usuário):** até aqui foi feita só a **implantação**. A documentação (diagrama, documento de arquitetura, CI/CD, dicionário de dados, textos de discussão e slides) vem na próxima fase. Por isso, os itens só de documentação estão marcados como **Doc** e não contam como gap. Os gaps da seção 2 são **só de implementação**.

## 1. Matriz requisito × evidência

### Parte 1: pipeline

| # | Requisito (PDF) | Evidência | Status |
|---|---|---|---|
| 1 | Analisar o JSON e descrever os campos extraídos | Profiling e decisões no journal 12/12 (17 campos de negócio, 11 colunas Socrata excluídas e por quê, `electric_range = 0`, MSRP 97% zero). Comentários em 26/37 colunas de `SILVER.EV_VEHICLE` | **Doc**: dicionário consolidado (campo → tipo → uso no insight). Implementação: `COMMENT` nas colunas da Gold (0/14 na fato) = gap I6, **ignorado** (decisão do usuário) |
| 2.1 | Bronze: ingerir e guardar o dado bruto | `sql/02_bronze.sql`, `BRONZE.EV_SOURCE_FILES` / `EV_SOURCE_ROWS`, procedure Snowpark idempotente por arquivo | OK (trade-off documentado: "raw para os campos de negócio") |
| 2.2 | Silver: limpar, parsear, validar, deduplicar | `sql/03_silver.sql`, Dynamic Iceberg Tables INCREMENTAL, `EV_QUARANTINE`, 11 regras em `GOVERNANCE.DQ_RULES` (incluindo `DUPLICATE_KEY`) | OK |
| 2.3 | Gold: agregados, dimensões, fatos | `dbt_ev/`: 4 dimensões, fato, bridge, fato agregada (DT incremental) + views | OK |
| 2.4 | Recursos adequados: Snowpark, dbt, DT, Iceberg | Snowpark (ingestão), dbt (Gold), DT (Silver/Gold), Iceberg (Silver no GCS), com justificativa no journal | OK |
| 2.5 | **Bônus:** Openflow (Postgres, CDC, fluxo visual) | Passo 15 (`sql/15_charging_postgres.sql`): Snowflake Postgres `EV_PG` com a tabela mestra `afdc.ev_charging_station` (estações de recarga de WA, API AFDC), carga diária com variação de 1–3% para gerar CDC; `wal_level = logical`. Passo 16 (`sql/16_openflow_cdc.sql`): deployment `EV_OPENFLOW`, runtime `EV_PG_CDC_RUNTIME` (S1), conector gen 2 `OPENFLOW.EV_AFDC_CDC` → `EV_DEMO.BRONZE_AFDC` (snapshot 3.513 estações + CDC validado: inclusões e exclusões lógicas), janela 08–20h America/Sao_Paulo, check `OPENFLOW_CDC`. Passo 17 (`sql/17_charging_silver.sql`, 23/12): `SILVER.EV_CHARGING_STATION` (Dynamic Iceberg Table INCREMENTAL, 3.588 estações, 3.515 ativas e 73 removidas mantidas) + `SILVER.EV_STATION_QUARANTINE` (6 regras), check `CHARGING_SILVER`. Primeira carga com mudanças em 23/12 (85 inclusões, 73 exclusões) replicada sem diferença; `updated_at` do NREL retirado do `row_hash` (carga de 24/12: 77 inclusões, 13 atualizações, 53 exclusões). Passo 18 (`sql/18_charging_gold.sql`, dbt tag `charging`, 24/12): `GOLD.DIM_CHARGING_STATION` (3.539 ativas, county por geometria: 3.531 `CONTAINS` + 8 `NEAREST`), `GOLD.FACT_CHARGING_COUNTY` (38 counties), view `V_CHARGING_COUNTY_SNAPSHOT` (EVs por carregador, estações de hoje × snapshots de 2023, simplificação aceita), check `CHARGING_GOLD`. Consumo (24/12): mapa da aba 3 com carregadores, carregadores rápidos e EVs por carregador; seletor de pipeline "Charging stations (Openflow CDC)" nas abas 5 e 6 (26/12; antes, aba 8 própria): Operations com fluxo ao vivo, latência (Postgres → Bronze em 9–65 s) e botões de simulação/restauração (passo 19); Data quality com regras e quarentena das estações, frescor e reconciliação; Semantic View com `charging_by_county` e `charging_stations` + 6 VQRs; agente com as estações no escopo (`test_semantic_view.py` 15/15, `test_agent.py` 6/6). Lineage (25/12): aba 1 com o grafo "Charging stations (Openflow CDC)" (API AFDC → Postgres → Openflow → Bronze → Silver → Gold → SV, agente e app); trade-offs na aba 8 e no README; cidade normalizada na Silver | OK (25/12) |
| 3.1 | DQ: schema | `schema_hash` e dicionário de colunas gravados por arquivo em `EV_SOURCE_FILES`; parser posicional por `fieldName` | **OK (I2, confirmado pelo usuário)**: checagem na aba "6. Data quality": impressão digital por arquivo com status SAME/CHANGED, diff de colunas (ADDED/REMOVED/TYPE_CHANGED), 17 campos da Silver × presentes e KPI de schema. **Escopo:** é visual; não há alerta automático (um schema novo não chega ao e-mail nem bloqueia a carga) |
| 3.2 | Completeness | Regras `*_MISSING`, DMFs de nulos (Silver e Gold), testes dbt `not_null` | OK |
| 3.3 | Uniqueness | `DUPLICATE_KEY` na quarentena, DMF de duplicados, dbt `unique` / `unique_combination` | OK |
| 3.4 | Integridade referencial | dbt `relationships` (fato → dimensões), DMF de nulos nas FKs | OK |
| 3.5 | Regras de negócio (ex.: range > 0) | `ELECTRIC_RANGE_NEGATIVE`, `MODEL_YEAR_OUT_OF_RANGE`, `EV_TYPE_UNMAPPED` etc. (0 = não pesquisado, decisão documentada) | OK |
| 3.6 | Freshness | DMF `FRESHNESS` ≤ 35 dias na Bronze (CRON diário) | OK |
| 3.7 | Reconciliação Bronze / Silver / Gold | Finalizer `T_FINALIZE` → `OPS.PIPELINE_RUNS`, DMF agregada − fato, teste dbt de reconciliação | OK |
| 3.8 | Lineage / auditabilidade | `load_id` e arquivo de origem até a fato; `PIPELINE_RUNS`, `LANDING_EVENTS`, `DEMO_ACTIONS`; grafo de DTs | OK (lineage nativo do Snowsight não demonstrado; pode entrar na demo) |
| 3.9 | Notificação de problemas de DQ | `OPS.ALERT_EV_PIPELINE` (serverless, 60 min, e-mail) testado com fixture negativo | OK |
| 3.10 | Acompanhar métricas de DQ | `OPS.V_DQ_RESULTS` e histórico de medições na aba "6. Data quality" do app | OK |
| 4 | Orquestração com schedule, dependências e erros | Task DAG por evento (`sql/04`), finalizer, retry, `NO_OVERLAP`, suspensão após falhas; comparação com 6 alternativas | OK |
| 5.1 | Engine externo lê os dados | Silver Iceberg no GCS; **usuário confirmou a leitura pelo BigQuery** | OK (evidência é o relato do usuário; sem script nem print versionado) |
| 5.2 | Discutir benefícios do formato aberto | Journal 12/12, "Open table format" (por que Silver e não Gold, custo cross-cloud, Fail-safe) | **OK (25/12)**: `docs/trade_offs.md`, seção 3 "Iceberg tables" (benefícios do formato aberto, custos e quando mudar) |
| 5.3 | Qual camada fica em formato aberto | Silver (decisão do usuário, justificada) | OK |
| 6.1 | Compartilhar a Gold com outras contas, na org e fora dela | Conta antiga: listing privado com auto-fulfillment cross-region para DW49088 (fora da org), consumo confirmado. **Conta nova (23/12):** auto-fulfillment ativado pelo deploy (`enable_auto_fulfillment = 'Y'`, ORGADMIN); listing `EV_DEMO_GOLD_LISTING_V2` (título "… V3") **publicado para `LKFNLZD.AR06770` (us-east-2) e consumo testado pelo usuário**; `EV_DEMO_GOLD_LISTING` em DRAFT | **Parcial (I7)**: fora da org OK; dentro da org (ACME, AUTO_DATA_UNLIMITED) ainda sem evidência |
| 6.2 | Discussão: métodos de sharing e quando usar | Tabela de alternativas na seção "Compartilhamento" | OK |
| 6.3 | Discussão: governança e controle de acesso no dado compartilhado | `SHARE_VIEWS.V_EV_REGISTRATION` e `V_REGISTRATION_UTILITY` (secure views sem `dol_vehicle_id`, `vin_1_10` e `load_id`; `vehicle_key` com hash e salt), `resharing: false`, `SUB_DATABASE`; alternativas (masking com `INVOKER_SHARE()`, projection policy, só agregados) no journal 13/12 | **OK (I1 implantado)**; consumo do listing V2 (inclui as secure views) testado pelo usuário na `AR06770` em 23/12 |
| 7 | 2–4 insights em Streamlit ou Notebook | `ev_insights_app/`: adoção mensal, BEV × PHEV por condado, autonomia, preço; teste `AppTest`. Refresh automático (22/12): detector de mudanças por `SYSTEM$LAST_CHANGE_COMMIT_TIME` a cada 60 s (sem warehouse) e `ttl=0` nos `conn.query()`; atualiza após carga ou reset feitos dentro ou fora do app (testado pelo usuário) | OK |

### Parte 2: semântica e IA

| # | Requisito (PDF) | Evidência | Status |
|---|---|---|---|
| 8.1 | Modelo semântico sobre a Gold | `SEMANTIC.EV_REGISTRATIONS_SV` (`sql/10`), métricas semi-aditivas, 15 VQRs | OK |
| 8.2 | Responde às 6 perguntas de referência | 6 VQRs do PDF; aproximações declaradas (YoY por ano-modelo, "adoção" dentro da frota EV, demografia por geografia) | OK, com ressalvas explícitas: o dataset não tem população, data de registro nem demografia |
| 8.3 | Chat no Streamlit | Aba "Ask (AI)" → `EV_ASSISTANT`; teste de 2 turnos | OK |
| 8.4 | Discussão: agentes com tool calling | Journal 13/12, "Extensões do agente"; agente já usa 2 ferramentas | OK |
| 8.5 | Discussão: integração com CRM/ERP | Mesma seção (entrada via Openflow / Zero-Copy, saída via REST/MCP, escrita com custom tool, governança) | OK |
| 8.6 | Discussão: multi-turn | Implementado (histórico inteiro) e evolução por threads documentada | OK |
| 8.7 | Precisão testada | `test_semantic_view.py` 15/15 (3 casos de eletropostos), `test_agent.py` 6/6 (inclui eletropostos em Seattle) em 24/12 | OK |

### Entregáveis e critérios transversais

| # | Requisito (PDF) | Evidência | Status |
|---|---|---|---|
| 9.1 | Diagrama de fluxo de dados | README só tem tabela de camadas e o fluxo de IA em texto | **Doc** |
| 9.2 | Escolhas de tecnologia com alternativas | Journals 12/12 e 13/12 (por camada, orquestração, sharing, Iceberg) | **Doc**: conteúdo registrado nos journals; consolidação na fase de documentação |
| 9.3 | Abordagem de orquestração | Journal 13/12, seção de comparação | OK |
| 9.4 | Considerações de CI/CD | Só uma menção (PAT para GitHub Actions, Git repository clone) | **Doc** (o PDF pede *considerações*; um workflow real é opcional, gap I4) |
| 9.5 | Repositório GitHub com todo o código | `mkotai/medallion-ev`; conta nova implantada a partir do repositório (22/12) e mudanças de 22–23/12 enviadas | **OK** (manter o push a cada etapa) |
| 9.6 | Testes e lint | 3 testes SQL, dbt (23 testes: 20 genéricos no `schema.yml` + 3 singulares), 3 testes Python | **Parcial, aceito (I4 ignorado)**: o `sqlfluff` está configurado, mas não foi executado; os testes rodam à mão |
| 9.7 | Consciência de custo (compute, storage, transfer, sharing) | `OPS.V_COST_*` (inclusive a nova `V_COST_CORTEX_AI`), resource monitor, análise Iceberg cross-cloud | **Parcial, aceito (I5 ignorado)**: o custo da replicação do listing em us-east-2 não foi medido |
| 9.8 | Adoção do Cortex Code | Journals com prompt → ação → resultado, `V_COST_CORTEX_CODE` | OK |
| 9.9 | Slides (10 min: caso, arquitetura, trade-offs, valor vs Spark/Lakehouse) | — | **Doc** (apresentação; inclui a narrativa "valor vs Spark/Lakehouse") |
| 9.10 | Ambientes (boa prática de operacionalização) | Opção A+B documentada em 12/12 | **Pendente (ativa, I8)** |

## 2. Gaps de implementação

Decisão do usuário (13/12) sobre cada gap:

| # | Gap | Requisito | Decisão |
|---|---|---|---|
| I1 | Governança no share | 6.3 | **Implantado**: secure views + `vehicle_key` com hash e salt; fato e bridge fora do share |
| I2 | Checagem de mudança de schema | 3.1 | **Implantado (confirmado pelo usuário)**: comparação do `schema_hash` e diff de colunas na seção Schema da aba "6. Data quality". Sem alerta automático (limitação aceita) |
| I3 | Openflow (bônus) | 2.5 | **OK (25/12)**: fonte Postgres (passo 15), conector CDC até a Bronze (16), Silver (17), Gold (18), app, Semantic View e agente; fluxo e trade-offs na aba Lineage (seletor "Charging stations"), operação e qualidade nas abas 5 e 6 (26/12: a aba 8 foi incorporada a elas), README "Charging stations: trade-offs" |
| I4 | Lint (`sqlfluff`) e testes automatizados | 9.6 | **Ignorar** |
| I5 | Custo da replicação do listing | 9.7 | **Ignorar** |
| I6 | `COMMENT` nas colunas da Gold | 1, 8.1 | **Ignorar** |
| I7 | Compartilhamento dentro da organização | 6.1 | Fora da org **validado na conta nova** (listing V2 publicado para `LKFNLZD.AR06770`, consumo testado em 23/12). Dentro da org: **evidência a confirmar** |
| I8 | DEV/PROD | 9.10 | **Pendência ativa** |

**Itens de documentação (próxima fase, não são gaps):** diagrama de fluxo de dados; documento de arquitetura com escolhas e alternativas; considerações de CI/CD; dicionário de dados; benefícios do formato aberto; slides com o valor vs Spark/Lakehouse. O conteúdo de base já está nos journals de 12/12 e 13/12.

## 3. Inconsistências encontradas

| # | Onde | Inconsistência | Ação |
|---|---|---|---|
| 1 | Journal 13/12 (7.5) × `sql/00_setup.sql` | O journal dizia que o `EV_ANALYST` só acessa via Semantic View, mas ele tem `SELECT` nas tabelas e views futuras da Gold (testado: lê 44.588 na fato) | **Corrigido no journal.** Decisão do usuário: manter (o analista também usa BI direto) ou revogar para forçar o caminho semântico |
| 2 | README (ordem de execução) | O app vinha antes da Semantic View e do agente, de que a aba Ask depende; e a linha dizia "5 tabs" | **Corrigido** (app = passo 14, "Ask (AI)" + 5 abas) |
| 3 | README (status) | "Orchestration, sharing, semantic model and apps are in progress" | **Corrigido** |
| 4 | `00_setup.sql` / journal 12/12 | O schema `SHARE_VIEWS` existia vazio; `PUBLIC` está vazio; o journal fala em "8 schemas" e são 9 com `PUBLIC` | `SHARE_VIEWS` **resolvido** (2 secure views do share); `PUBLIC` continua vazio |
| 5 | Comentário da tag `PII` ("for masking") | Não há masking policy | Proteção feita por secure view (I1); a tag continua sem uso |
| 6 | README "21 tests" (dbt) | Eram 21 em 12/12; hoje são 23 (20 genéricos + 3 singulares, contados por `dbt list --resource-type test`). A contagem "24" desta matriz também estava errada | **Corrigido** no README e nesta matriz |
| 7 | Journal 13/12, Pendências | Linhas antigas: commit das etapas 4–5 (já feito), e-mails esperados às 05:09 e 06:38 (já passaram) | **Atualizadas** nesta etapa |
| 8 | Journal 13/12, tabela de custos da etapa 5 | Números de 12/12 (Cortex Code 35,99 créditos); hoje são 64,77 | Esperado (é um retrato datado); a demo deve usar `V_COST_SUMMARY` ao vivo |
| 9 | `test_agent.py` × app | O teste do agente roda como `EV_ANALYST`; o app roda como SYSADMIN (papel do Workspace) | Documentado como trade-off; no deploy como objeto Streamlit, usar o papel de negócio |
| 10 | `deploy.sql` (`start_step`) | Comparação de texto (`s >= start`): retomar com `start_step` 14, 15 ou 16 pulava o passo 13 (`'13_…' < '16'`) | **Corrigido em 22/12** (ordem da lista; validado com `DRY_RUN`) |
| 11 | App × cache do `conn.query()` | Sem `ttl`, o Streamlit guarda o resultado para sempre; limpar o cache dos loaders não trazia dado novo após carga/reset | **Corrigido em 22/12** (`ttl=0` em todos os `conn.query()`) |
| 12 | `sql/15` (`row_hash`) | O `updated_at` do NREL entrava no hash: 2.809 "atualizações" em 23/12 sem mudança de atributo | **Corrigido em 23/12** (hash sem `updated_at`; recálculo único no mesmo dia) |
| 13 | Readiness `OPENFLOW_CDC` | Comparava `run_at` do Postgres × Snowflake da mesma carga (0,2 s de diferença) e dava FAIL | **Corrigido em 23/12** (tolerância de 1 min) |

## 4. Pontos de discussão do PDF: onde estão

| Ponto | Onde | Situação |
|---|---|---|
| Métodos de sharing e quando usar cada um | Journal 13/12, "Compartilhamento" | Documentado |
| Governança e controle de acesso no compartilhamento | Mesma seção (parcial) | Falta policy demonstrada (gap I1) |
| Benefícios do formato aberto para lakehouse | Journal 12/12, "Open table format" | Doc: texto de benefícios (5.2) |
| Comparação de orquestração | Journal 13/12 | Documentado |
| Openflow: configuração e trade-offs | Journal 21/12 (arquitetura, custo, janela), README (passos 15–19 e "Charging stations: trade-offs"), app (abas 1, 5 e 6, seletor "Charging stations") | OK (25/12) |
| Agentes com tool calling, CRM/ERP, multi-turn | Journal 13/12, "Extensões do agente" | Documentado |
| CI/CD | — | Doc (próxima fase) |
| Valor vs Spark/Lakehouse tradicional (slides) | — | Doc (slides) |
