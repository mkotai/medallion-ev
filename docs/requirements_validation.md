# Validação contra os requisitos (Etapa 8)

Fonte dos requisitos: `docs/SI PSE DE Interview project (1).pdf`. Estado verificado em 13/12/2026, na conta `vob46795` e no Workspace `medallion-ev`.
Status: **OK** = implementado e com evidência testada · **Parcial** = existe, mas falta parte do que o PDF pede · **Pendente** = não feito · **Doc** = item de documentação, previsto para a próxima fase.

> **Escopo desta validação (decisão do usuário):** até aqui foi feita só a **implantação**. A documentação (diagrama, documento de arquitetura, CI/CD, dicionário de dados, textos de discussão e slides) vem na próxima fase. Por isso, os itens só de documentação estão marcados como **Doc** e não contam como gap. Os gaps da seção 2 são **só de implementação**.

## 1. Matriz requisito × evidência

### Parte 1: pipeline

| # | Requisito (PDF) | Evidência | Status |
|---|---|---|---|
| 1 | Analisar o JSON e descrever os campos extraídos | Profiling e decisões no journal 12/12 (17 campos de negócio, 11 colunas Socrata excluídas e por quê, `electric_range = 0`, MSRP 97% zero). Comentários em 26/37 colunas de `SILVER.EV_VEHICLE` | **Doc**: dicionário consolidado (campo → tipo → uso no insight). Implementação: `COMMENT` nas colunas da Gold (0/14 na fato) fica como gap I6 |
| 2.1 | Bronze: ingerir e guardar o dado bruto | `sql/02_bronze.sql`, `BRONZE.EV_SOURCE_FILES` / `EV_SOURCE_ROWS`, procedure Snowpark idempotente por arquivo | OK (trade-off documentado: "raw para os campos de negócio") |
| 2.2 | Silver: limpar, parsear, validar, deduplicar | `sql/03_silver.sql`, Dynamic Iceberg Tables INCREMENTAL, `EV_QUARANTINE`, 11 regras em `GOVERNANCE.DQ_RULES` (incluindo `DUPLICATE_KEY`) | OK |
| 2.3 | Gold: agregados, dimensões, fatos | `dbt_ev/`: 4 dimensões, fato, bridge, fato agregada (DT incremental) + views | OK |
| 2.4 | Recursos adequados: Snowpark, dbt, DT, Iceberg | Snowpark (ingestão), dbt (Gold), DT (Silver/Gold), Iceberg (Silver no GCS), com justificativa no journal | OK |
| 2.5 | **Bônus:** Openflow (Postgres, CDC, fluxo visual) | — | **Pendente**: depende de um Postgres acessível; trade-offs já discutidos na comparação de orquestração |
| 3.1 | DQ: schema | `schema_hash` e dicionário de colunas gravados por arquivo em `EV_SOURCE_FILES`; parser posicional por `fieldName` | **Parcial**: o hash é gravado, mas **não é comparado** com o arquivo anterior; um schema novo não gera alerta nem bloqueia |
| 3.2 | Completeness | Regras `*_MISSING`, DMFs de nulos (Silver e Gold), testes dbt `not_null` | OK |
| 3.3 | Uniqueness | `DUPLICATE_KEY` na quarentena, DMF de duplicados, dbt `unique` / `unique_combination` | OK |
| 3.4 | Integridade referencial | dbt `relationships` (fato → dimensões), DMF de nulos nas FKs | OK |
| 3.5 | Regras de negócio (ex.: range > 0) | `ELECTRIC_RANGE_NEGATIVE`, `MODEL_YEAR_OUT_OF_RANGE`, `EV_TYPE_UNMAPPED` etc. (0 = não pesquisado, decisão documentada) | OK |
| 3.6 | Freshness | DMF `FRESHNESS` ≤ 35 dias na Bronze (CRON diário) | OK |
| 3.7 | Reconciliação Bronze / Silver / Gold | Finalizer `T_FINALIZE` → `OPS.PIPELINE_RUNS`, DMF agregada − fato, teste dbt de reconciliação | OK |
| 3.8 | Lineage / auditabilidade | `load_id` e arquivo de origem até a fato; `PIPELINE_RUNS`, `LANDING_EVENTS`, `DEMO_ACTIONS`; grafo de DTs | OK (lineage nativo do Snowsight não demonstrado; pode entrar na demo) |
| 3.9 | Notificação de problemas de DQ | `OPS.ALERT_EV_PIPELINE` (serverless, 60 min, e-mail) testado com fixture negativo | OK |
| 3.10 | Acompanhar métricas de DQ | `OPS.V_DQ_RESULTS`, aba "Pipeline health" do app | OK |
| 4 | Orquestração com schedule, dependências e erros | Task DAG por evento (`sql/04`), finalizer, retry, `NO_OVERLAP`, suspensão após falhas; comparação com 6 alternativas | OK |
| 5.1 | Engine externo lê os dados | Silver Iceberg no GCS; **usuário confirmou a leitura pelo BigQuery** | OK (evidência é o relato do usuário; sem script nem print versionado) |
| 5.2 | Discutir benefícios do formato aberto | Journal 12/12, "Open table format" (por que Silver e não Gold, custo cross-cloud, Fail-safe) | **Doc**: trade-offs registrados; falta o texto de benefícios para lakehouse (sem lock-in, um storage para vários engines, snapshots Iceberg, governança Horizon) |
| 5.3 | Qual camada fica em formato aberto | Silver (decisão do usuário, justificada) | OK |
| 6.1 | Compartilhar a Gold com outras contas, na org e fora dela | Listing privado com auto-fulfillment cross-region para DW49088 (fora da org), **consumo confirmado**; V2 em DRAFT para a demo | **Parcial**: "within" a organização não foi demonstrado (só uma conta na org; documentado como alternativa) |
| 6.2 | Discussão: métodos de sharing e quando usar | Tabela de alternativas na seção "Compartilhamento" | OK |
| 6.3 | Discussão: governança e controle de acesso no dado compartilhado | `resharing: false`, `SUB_DATABASE`, secure views sugeridas | **Parcial**: a tag `PII` existe, mas **não há masking nem row access policy**; o schema `SHARE_VIEWS` está vazio; o share expõe `dol_vehicle_id` e `vin_1_10` |
| 7 | 2–4 insights em Streamlit ou Notebook | `ev_insights_app/`: adoção mensal, BEV × PHEV por condado, autonomia, preço; teste `AppTest` | OK |

### Parte 2: semântica e IA

| # | Requisito (PDF) | Evidência | Status |
|---|---|---|---|
| 8.1 | Modelo semântico sobre a Gold | `SEMANTIC.EV_REGISTRATIONS_SV` (`sql/10`), métricas semi-aditivas, 15 VQRs | OK |
| 8.2 | Responde às 6 perguntas de referência | 6 VQRs do PDF; aproximações declaradas (YoY por ano-modelo, "adoção" dentro da frota EV, demografia por geografia) | OK, com ressalvas explícitas: o dataset não tem população, data de registro nem demografia |
| 8.3 | Chat no Streamlit | Aba "Ask (AI)" → `EV_ASSISTANT`; teste de 2 turnos | OK |
| 8.4 | Discussão: agentes com tool calling | Journal 13/12, "Extensões do agente"; agente já usa 2 ferramentas | OK |
| 8.5 | Discussão: integração com CRM/ERP | Mesma seção (entrada via Openflow / Zero-Copy, saída via REST/MCP, escrita com custom tool, governança) | OK |
| 8.6 | Discussão: multi-turn | Implementado (histórico inteiro) e evolução por threads documentada | OK |
| 8.7 | Precisão testada | `test_semantic_view.py` 12/12, `test_agent.py` 5/5 | OK |

### Entregáveis e critérios transversais

| # | Requisito (PDF) | Evidência | Status |
|---|---|---|---|
| 9.1 | Diagrama de fluxo de dados | README só tem tabela de camadas e o fluxo de IA em texto | **Doc** |
| 9.2 | Escolhas de tecnologia com alternativas | Journals 12/12 e 13/12 (por camada, orquestração, sharing, Iceberg) | **Doc**: conteúdo registrado nos journals; consolidação na fase de documentação |
| 9.3 | Abordagem de orquestração | Journal 13/12, seção de comparação | OK |
| 9.4 | Considerações de CI/CD | Só uma menção (PAT para GitHub Actions, Git repository clone) | **Doc** (o PDF pede *considerações*; um workflow real é opcional, gap I4) |
| 9.5 | Repositório GitHub com todo o código | `mkotai/medallion-ev`; **arquivos das etapas 6–8 ainda sem commit** | **Parcial** (ação do usuário) |
| 9.6 | Testes e lint | 3 testes SQL, dbt (24 asserts no `schema.yml` + 3 singulares), 3 testes Python | **Parcial**: o `sqlfluff` está configurado, mas **nunca foi executado**; os testes rodam à mão, não em CI |
| 9.7 | Consciência de custo (compute, storage, transfer, sharing) | `OPS.V_COST_*` (inclusive a nova `V_COST_CORTEX_AI`), resource monitor, análise Iceberg cross-cloud | **Parcial**: o custo da replicação do listing em us-east-2 ainda não foi medido (`REPLICATION_USAGE_HISTORY` / `LISTING_AUTO_FULFILLMENT_*`) |
| 9.8 | Adoção do Cortex Code | Journals com prompt → ação → resultado, `V_COST_CORTEX_CODE` | OK |
| 9.9 | Slides (10 min: caso, arquitetura, trade-offs, valor vs Spark/Lakehouse) | — | **Doc** (apresentação; inclui a narrativa "valor vs Spark/Lakehouse") |
| 9.10 | Ambientes (boa prática de operacionalização) | Decisão adiada: DEV/PROD avaliado no fim (opção A+B documentada em 12/12) | **Pendente** |

## 2. Gaps de implementação

| # | Gap | Requisito | Proposta |
|---|---|---|---|
| I1 | Governança no dado compartilhado: nenhuma masking ou row access policy aplicada; tag `PII` sem uso; `SHARE_VIEWS` vazio; o share expõe `dol_vehicle_id` e `vin_1_10` | 6.3 | Masking em `vin_1_10` e `dol_vehicle_id` (visível só para `EV_ENGINEER`) e/ou secure views em `SHARE_VIEWS` no listing V2 |
| I2 | Checagem de schema drift: o `schema_hash` é gravado, mas não é comparado | 3.1 | Comparar com o arquivo anterior na ingestão e expor em `OPS.V_PIPELINE_ISSUES`, para entrar no alerta |
| I3 | Openflow (bônus) | 2.5 | Postgres com tabelas mestre → Bronze por CDC |
| I4 | Lint (`sqlfluff`) nunca executado; testes só rodam à mão | 9.6 | Rodar o lint e corrigir; opcionalmente, workflow GitHub Actions com lint + `dbt build` + testes |
| I5 | Custo da replicação do listing não medido | 9.7 | Consultar o histórico de replicação / auto-fulfillment e incluir em `V_COST_SUMMARY` |
| I6 | `COMMENT` nas colunas da Gold (0/14 na fato) | 1, 8.1 | `persist_docs` no dbt com as descrições do `schema.yml`; melhora o listing e a Semantic View |
| I7 | Compartilhamento dentro da organização não demonstrado | 6.1 | Depende de uma 2ª conta na org; se não houver, fica só na discussão |
| I8 | DEV/PROD | 9.10 | Decisão adiada pelo usuário (opção A+B do journal 12/12) |

**Itens de documentação (próxima fase, não são gaps):** diagrama de fluxo de dados; documento de arquitetura com escolhas e alternativas; considerações de CI/CD; dicionário de dados; benefícios do formato aberto; slides com o valor vs Spark/Lakehouse. O conteúdo de base já está nos journals de 12/12 e 13/12.

## 3. Inconsistências encontradas

| # | Onde | Inconsistência | Ação |
|---|---|---|---|
| 1 | Journal 13/12 (7.5) × `sql/00_setup.sql` | O journal dizia que o `EV_ANALYST` só acessa via Semantic View, mas ele tem `SELECT` nas tabelas e views futuras da Gold (testado: lê 44.588 na fato) | **Corrigido no journal.** Decisão do usuário: manter (o analista também usa BI direto) ou revogar para forçar o caminho semântico |
| 2 | README (ordem de execução) | O app vinha antes da Semantic View e do agente, de que a aba Ask depende; e a linha dizia "5 tabs" | **Corrigido** (app = passo 14, "Ask (AI)" + 5 abas) |
| 3 | README (status) | "Orchestration, sharing, semantic model and apps are in progress" | **Corrigido** |
| 4 | `00_setup.sql` / journal 12/12 | Schemas `SHARE_VIEWS` (grants e future grants para o `EV_ANALYST`) e `PUBLIC` existem vazios; o journal fala em "8 schemas" e são 9 com `PUBLIC` | Decidir: usar `SHARE_VIEWS` no gap I1 ou remover |
| 5 | Comentário da tag `PII` ("for masking") | Não há masking policy | Ligado ao gap I1 |
| 6 | README "21 tests" (dbt) | Hoje são 24 asserts no `schema.yml` + 3 testes singulares, depois da view da SV | Recontar pelo `dbt build` e atualizar |
| 7 | Journal 13/12, Pendências | Linhas antigas: commit das etapas 4–5 (já feito), e-mails esperados às 05:09 e 06:38 (já passaram) | **Atualizadas** nesta etapa |
| 8 | Journal 13/12, tabela de custos da etapa 5 | Números de 12/12 (Cortex Code 35,99 créditos); hoje são 64,77 | Esperado (é um retrato datado); a demo deve usar `V_COST_SUMMARY` ao vivo |
| 9 | `test_agent.py` × app | O teste do agente roda como `EV_ANALYST`; o app roda como SYSADMIN (papel do Workspace) | Documentado como trade-off; no deploy como objeto Streamlit, usar o papel de negócio |

## 4. Pontos de discussão do PDF: onde estão

| Ponto | Onde | Situação |
|---|---|---|
| Métodos de sharing e quando usar cada um | Journal 13/12, "Compartilhamento" | Documentado |
| Governança e controle de acesso no compartilhamento | Mesma seção (parcial) | Falta policy demonstrada (gap I1) |
| Benefícios do formato aberto para lakehouse | Journal 12/12, "Open table format" | Doc: texto de benefícios (5.2) |
| Comparação de orquestração | Journal 13/12 | Documentado |
| Openflow: configuração e trade-offs | Comparação de orquestração (linha Openflow) | Sem implementação |
| Agentes com tool calling, CRM/ERP, multi-turn | Journal 13/12, "Extensões do agente" | Documentado |
| CI/CD | — | Doc (próxima fase) |
| Valor vs Spark/Lakehouse tradicional (slides) | — | Doc (slides) |
