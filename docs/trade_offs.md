# Trade-offs dos principais componentes

Documento consolidado das decisões de desenho do `medallion-ev`. O detalhe de cada
decisão (testes, números, alternativas medidas) está nos journals em
`docs/cortex_code_journey/` (data entre parênteses).

Formato de cada seção: **o que foi escolhido**, **por quê**, **o que custa**,
**alternativas descartadas** e **quando eu mudaria**.

---

## 1. Architecture design

**Escolha:** medallion Bronze → Silver → Gold, 100% dentro do Snowflake, com
orquestração por evento e consumo nativo (Semantic View, agente, Streamlit,
Data Sharing). Dois pipelines: EVs (lote mensal, arquivo JSON) e eletropostos
(CDC contínuo via Openflow).

| Decisão | Por quê | Custo / limite | Alternativa descartada |
| --- | --- | --- | --- |
| Bronze = raw dos campos de negócio, 1 linha por registro | Fonte de reprocessamento; parse do formato posicional fica na ingestão (12/12) | Bronze não é 100% fiel: colunas técnicas do Socrata são descartadas (recarga a partir do stage se precisar) | 1 VARIANT por arquivo (limite de 16 MB; full refresh na Silver) |
| Silver em Iceberg, Gold nativa | Formato aberto onde engines externos consomem; Gold nativa onde o consumo é Snowflake (Fail-safe, sem leitura cross-cloud) (12/12) | Escrita cross-cloud cobrada como `DATA_LAKE`; Silver sem Fail-safe | Silver + Gold em Iceberg (Gold é a camada mais lida → egress em toda consulta) |
| Tudo incremental (`REFRESH_MODE = INCREMENTAL` explícito) | Carga mensal não pode reprocessar o histórico; `INCREMENTAL` explícito falha no `CREATE` em vez de cair em FULL | Restringe construtos (sem UDTF via `LATERAL`, sem `FLATTEN` sobre CDC) | `AUTO` (escolheu FULL silenciosamente) |
| Orquestração: Task DAG disparada por stream no stage | Evento real de upload; ordem explícita, finalizer com reconciliação e alerta (13/12) | Execução manual depende de haver mudança no stream (triggered task) | Airflow / dbt Cloud (infra e licença à parte); `TARGET_LAG` puro (sem garantia de ordem com a ingestão) |
| Tasks em warehouse, não serverless | Ficam sob o resource monitor `EV_DEMO_RM` | Mínimo de 1 min por início do warehouse | Serverless (escala sozinha, fora do resource monitor) |
| Qualidade em 3 camadas: quarentena, testes dbt, DMFs | Quarentena bloqueia por linha; dbt valida o build; DMFs monitoram continuamente (13/12) | DMFs serverless, fora do resource monitor | Só testes dbt (não pega degradação entre builds) |
| 2 papéis (`EV_ENGINEER` dono, `EV_ANALYST` leitura) | Mínimo para demonstrar masking e owner's rights | Numa demo de uma pessoa, papéis de admin se sobrepõem | 3+ papéis |
| Deploy único `deploy.sql` (Jinja + `EXECUTE IMMEDIATE FROM`) | Reimplantação em outra conta e idempotência ("rodar de novo não muda nada") (16/12; validado em 25/12, 16/16 PASS) | Configuração só no `deploy.sql` (Jinja `include` não lê Workspace) | `snow sql -f` (quebra `BEGIN…END`), tabela de configuração (não preenche literais de DDL) |
| Compute em AWS sa-east-1, Iceberg em GCS us-west1 | Demonstra interoperabilidade multi-cloud; bucket reutilizado da conta anterior | Latência e egress cross-cloud e inter-região | `SNOWFLAKE_MANAGED` storage ou bucket na mesma nuvem e região |

**Quando eu mudaria:** com volume alto ou SLA de minutos no pipeline de EVs,
ingestão por Snowpipe e refresh por `TARGET_LAG` nas folhas (a DAG fica só com a
reconciliação). Com orquestração entre várias plataformas, o Airflow assume a raiz.

---

## 2. Snowpark

**Escolha:** stored procedure Python `BRONZE.SP_INGEST_SOCRATA` faz o parse do
JSON posicional do Socrata na ingestão (lê o arquivo do stage com `SnowflakeFile`).

| Ganho | Custo |
| --- | --- |
| Mapeamento genérico por `fieldName`: sobrevive a reordenação ou coluna nova; `schema_hash` detecta mudança de schema | Código Python para manter (lint, testes locais) além do SQL |
| Sem limite de 16 MB: escala para o dataset completo do WA | Procedure com owner's rights não cria tabela temporária (append direto via DataFrame) |
| Silver vira SQL puro e **incremental**: cada mês processa só as suas linhas | O parse sai da camada declarativa; a lógica fica numa procedure, não numa DT |
| Idempotente por `(file_name, stage_md5)` + commit marker (linhas antes do registro do arquivo) | Uma falha no meio deixa linhas órfãs até a próxima execução limpá-las |

**Alternativas avaliadas (12/12):** UDTF Python dentro da DT da Silver (forçava
FULL refresh por causa do `LATERAL`), `LATERAL FLATTEN` com posições fixas
(incremental, mas quebra calado se a fonte reordenar colunas), stream + task + UDTF
(mais estado e código), custom incremental DT (recurso novo, suporte a Iceberg não
confirmado).

**Quando eu mudaria:** com uma fonte em formato tabular (CSV/Parquet), `COPY INTO`
puro, sem Snowpark.

---

## 3. Iceberg tables

**Escolha:** Silver (`EV_VEHICLE`, `EV_VEHICLE_UTILITY`, `EV_CHARGING_STATION`)
como **Dynamic Iceberg Tables** gerenciadas pelo Snowflake, em GCS
(`EV_GCS_ICEBERG_VOL`), Iceberg v2, `TARGET_LAG = DOWNSTREAM`.

| Ganho | Custo / limite |
| --- | --- |
| Dado limpo, tipado e com histórico legível por Spark/Trino/etc. sem cópia | Sem Fail-safe: versionamento e lifecycle do bucket compensam (12/12) |
| Mesmo SQL, DMFs e refresh incremental que nas tabelas nativas (DMFs em Iceberg confirmadas, 13/12) | Escrita cross-cloud cobrada como `DATA_LAKE` em `DATA_TRANSFER_HISTORY` |
| Incremental grava só os Parquet novos: egress proporcional ao mês, não ao histórico | Tipos limitados ao v2: sem `GEOGRAPHY`/`VARIANT` (lat/lon em `DOUBLE` + WKT; `GEOGRAPHY` só na Gold nativa) |
| `DOWNSTREAM`: sem consumidor, não atualiza sozinha (menos escrita cross-cloud) | Time Travel da Silver mantém arquivos antigos no GCS (custo do GCP; retenção de 7 dias) |

**Decisões de storage (12/12):** bucket single-region Standard (Iceberg lê e
reescreve com frequência), acesso uniforme e prevenção de acesso público, role IAM
customizada com menor privilégio no bucket, sem object lock (o Snowflake precisa
apagar arquivos antigos).

**Benefícios do formato aberto para um lakehouse:**

- **Sem lock-in de engine:** os dados ficam em Parquet + metadados Iceberg no bucket
  do cliente; trocar ou acrescentar um engine não exige exportar nem copiar dados.
- **Um storage para vários engines:** o mesmo arquivo atende Snowflake (escrita e
  leitura) e Spark/Trino/BigQuery (leitura), sem pipelines de cópia nem divergência
  entre cópias.
- **Snapshots e evolução de schema do Iceberg:** cada refresh gera um snapshot
  consultável (time travel), e o schema pode evoluir sem regravar a tabela.
- **Governança:** dentro do Snowflake, as políticas e os tags do Horizon valem para as
  tabelas Iceberg como para as nativas. Expor a Silver a engines externos pelo catálogo
  Iceberg REST do Horizon é a evolução natural; não está configurado nesta demo.

**Ficaram nativas de propósito:** a quarentena (`EV_QUARANTINE` guarda o registro
bruto como `OBJECT`, o que em Iceberg exigiria v3) e toda a Gold.

**Quando eu mudaria:** com vários engines de primeira classe na mesma nuvem e
região do compute, Iceberg também na Gold. Com consumidor externo só da Gold, uma
cópia Iceberg pontual da fato em vez de migrar a camada.

---

## 4. dbt

**Escolha:** Gold modelada em dbt (star schema + fato agregada), materializada como
**Dynamic Tables** INCREMENTAL e executada como objeto **`DBT PROJECT`**
(`EV_DEMO.GOLD.DBT_EV`, dbt 1.11.11) via `EXECUTE DBT PROJECT`.

| Ganho | Custo / limite |
| --- | --- |
| Modelagem versionada, `ref()`/`source()`, testes no build, docs e lineage | Mais uma ferramenta; modelos dbt + DTs: o dbt cria, as DTs atualizam |
| Materialização `dynamic_table`: o refresh contínuo fica com o Snowflake, sem job agendado | Mudança de definição recria a DT (reinicialização) |
| Objeto `DBT PROJECT` nativo: sem runner externo, profile ou licença; roda dentro do `deploy.sql` | `--vars` no cliente dbt do Workspace perde as aspas (validação via `EXECUTE DBT PROJECT FROM WORKSPACE`) (24/12) |
| Modelos dos eletropostos atrás de `var('charging_gold')` + tag `charging` (passo 18) | O build roda em dois momentos (03b e 18) por dependência de ordem |
| O deploy lê `DBT_PROJECT_EXECUTION_HISTORY` e para se o build não for `SUCCESS` | Status de testes falhos não confirmado na doc; checagem própria |

**Alternativas descartadas (13/12):** dbt Cloud (licença à parte e duplicaria o
refresh das DTs), modelos `table`/`incremental` agendados por task (o refresh vira
responsabilidade do orquestrador), SQL da Gold fora do dbt (perde testes e padrão
"Gold = dbt").

**Quando eu mudaria:** se a Gold precisasse de lógica que DT não aceita, modelos
`incremental` do dbt numa task com `EXECUTE DBT PROJECT`, substituindo o
`T_REFRESH_GOLD`.

---

## 5. Openflow

**Escolha:** conector gen 2 **PostgreSQL CDC** (`OPENFLOW.EV_AFDC_CDC`, runtime
S1 em deployment Snowflake) do Snowflake Postgres `EV_PG` para
`BRONZE_AFDC.EV_CHARGING_STATION`, com soft deletes e janela 08–20 h (BRT).

| Decisão | Por quê | Custo / limite |
| --- | --- | --- |
| CDC por log (WAL) vs lote (`COPY`/Snowpipe) | Inclusões, alterações e exclusões chegam à Bronze em segundos (9–65 s medidos), sem polling nem recarga completa | Control pool do deployment roda 24 h (~2,6 créditos/dia) |
| Snowflake Postgres como origem, não API → Bronze direto | Simula um sistema OLTP de verdade; mostra Postgres + Openflow na mesma conta | Mais um serviço (`EV_PG`) para operar e pagar |
| Gen 2 (SQL API) | Lifecycle do conector por SQL dentro do `deploy.sql` (passo 16) | Recurso novo; primeira implantação leva ~20 min |
| Janela 08–20 h por tasks | Runtime ligado só no horário de uso | Mudança fora da janela só replica quando ela abre |
| Soft delete (`_SNOWFLAKE_DELETED`) | Histórico de estações removidas fica na Bronze e na Silver | Gold filtra as ativas; as tabelas só crescem |
| `row_hash` sem `updated_at` do NREL | O NREL altera `updated_at` em linhas iguais (~2.800 falsas alterações por carga) | Mudança só em `updated_at` não é replicada |
| Amostra diária de 97–99% com seed pela data | Gera inclusões e exclusões reais todo dia para a demo, de forma reproduzível | Comportamento só de demo |
| Tabela de destino pertence ao Openflow | Conector controla o schema | Passo 17 concede `SELECT` e `CHANGE_TRACKING`; reexecutar se o conector recriar a tabela |

**Alternativas descartadas:** Snowpipe/`COPY` diário da API (sem exclusões nem
latência baixa), stream + task sobre tabela carregada pela API (CDC "caseiro").

**Quando eu mudaria:** fora da apresentação, remover o deployment (o control pool
não suspende) ou estreitar a janela; com várias fontes CDC, empacotar conectores
no mesmo runtime.

---

## 6. Listings

**Escolha:** **listing privado** com **Cross-Cloud Auto-Fulfillment** para a conta
`LKFNLZD.AR06770` (outra região, fora da organização), `refresh_type: SUB_DATABASE`,
replicação diária. Dois listings com o mesmo conteúdo: 5 Dynamic Tables da Gold
(dimensões e fato agregada) e 2 secure views em `SHARE_VIEWS` no lugar da fato
detalhada. O V1 está em DRAFT; o V2 (título "V3") está publicado.

| Ganho | Custo / limite |
| --- | --- |
| Share direto só funciona na mesma região; o listing resolve cross-region sem conta própria no destino (13/12) | Exige auto-fulfillment habilitado pelo ORGADMIN; custo de replicação e storage no destino |
| `SUB_DATABASE` replica só os objetos compartilhados, não o `EV_DEMO` inteiro | Consumidor vê dados com até 1 dia de atraso |
| Listing privado: sem provider profile nem revisão | Não aparece no Marketplace |
| Secure views em `SHARE_VIEWS` desacoplam o consumidor do modelo interno e escondem identificadores da fato (`dol_vehicle_id`, `vin_1_10`, `load_id`) | Mais uma camada de views para versionar |
| `resharing: false` (escolha do usuário) | Consumidor não redistribui |

**Decisões operacionais (16/12):** o deploy cria listings em DRAFT e não os altera
por padrão (`update_listings = 'N'`), porque `ALTER LISTING … AS` publica o
rascunho. Um share só pode estar ligado a um listing, por isso V1 e V2 têm shares
próprios, com a mesma frequência de replicação.

**Alternativas (13/12):** share direto (mesma região), replicação para conta própria
na região do consumidor, leitura do Iceberg da Silver por engine externo (não é
data sharing), listing público (exige perfil e revisão).

---

## 7. Semantic model (Semantic View + Cortex Agent)

**Escolha:** **Semantic View em DDL** (`SEMANTIC.EV_REGISTRATIONS_SV`, versionada em
`sql/10_semantic.sql`) sobre a Gold, usada pelo **Cortex Agent** `EV_ASSISTANT` e
pela aba "Ask (AI)" do app.

| Decisão | Por quê | Custo / limite |
| --- | --- | --- |
| DDL em vez de YAML/FastGen | Versionada com o pipeline; controle exato da semi-aditividade | VQRs e sinônimos mantidos à mão |
| Métricas `NON ADDITIVE BY snapshot_date` | Contagens somam entre modelos e locais, nunca entre meses; sem mês na pergunta, usa o último snapshot (22.405, não 44.588) | Exige que toda pergunta temporal passe pelo snapshot |
| Concessionária só como filtro (`utility_names` em texto) | Semantic View não combina caminho muitos-para-muitos (bridge) com métrica semi-aditiva | Não dá para agregar "por concessionária" pela SV |
| Proxies declarados nas instruções (YoY por ano-modelo, MSRP com amostra pequena) | Perguntas do enunciado sem dado na fonte | Respostas aproximadas, com aviso |
| Verified queries com nomes **lógicos** (facts `*_in_county` / `*_at_station`) | O Cortex Analyst reescreve a VQR com os nomes declarados; coluna física sem nome lógico some (24/12) | Facts extras só para as VQRs |
| DDL e spec do agente em macro Jinja (com e sem eletropostos) | Deploy funciona com ou sem a camada de CDC | Passos 10/11 rodam depois do 18 |
| Agente com owner's rights + testes automatizados (`test_semantic_view.py` 15/15, `test_agent.py` 6/6) | Analista pergunta sem acesso às tabelas; regressão medida a cada mudança | Testes de texto do agente oscilam com a redação do LLM; custo de IA por rodada (~1–2 créditos) |

**Alternativas descartadas:** YAML semantic model em stage (fora do controle de
versão do pipeline), agente com SQL livre sem Semantic View (sem métricas
governadas), métrica de USD por milha (fora do escopo, decisão do usuário).

**Quando eu mudaria:** com muitas perguntas por concessionária, uma segunda
Semantic View sobre a bridge com métricas aditivas, em vez de forçar o filtro.
