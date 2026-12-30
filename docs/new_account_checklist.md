# Checklist: deploy em uma conta Snowflake nova

Passo a passo para recriar o projeto a partir do GitHub (`mkotai/medallion-ev`, branch `mdeploys`,
ou `main` depois do merge) numa conta vazia. Siga na ordem e marque cada item ao concluir.
Referências: README (How to run) e o bloco de configuração no topo do `deploy.sql`.

- Conta de origem (atual): `ROCQMRF.CY09459` (localizador `VX45265`, AWS sa-east-1).
- Conta de destino: `<ORG>.<CONTA_NOVA>` (preencher).

> O build do zero numa conta vazia ainda não foi testado (25/12 só houve re-deploy sobre a conta
> pronta). Se um passo falhar, corrija e retome com `start_step` (ver passo 8).

## A. Na conta de origem, antes de começar

- [ ] **1. Repositório no GitHub completo**
  - [ ] Commit e push de todas as mudanças do Workspace `medallion-ev` (Git » Commit/Push).
  - [ ] No GitHub, conferir que existem: `deploy.sql`, `sql/00`–`19`, `dbt_ev/`, `ev_insights_app/`,
        `snowpark/`, `Source/*.json`, `Source/iso_3780_faixas_pais.csv` e
        `openflow/postgresql-42.7.10.jar` (driver JDBC do passo 16; liberado no `.gitignore`).
- [ ] **2. Dados que não vêm pelo Git**
  - [ ] Ter a chave da API do NREL (developer.nlr.gov). O valor não pode ser lido do secret
        `EV_DEMO.OPS.AFDC_API_KEY` da conta de origem.
  - [ ] Confirmar a conta consumidora do listing (`listing_consumer`, hoje `LKFNLZD.AR06770`).

## B. Na conta nova, antes do deploy (ACCOUNTADMIN)

- [ ] **3. Região e recursos**
  - [ ] Conferir se a região tem Snowflake Postgres, Openflow e Cortex (agente e Analyst).
        Se faltar Postgres, use `charging_enabled = 'false'`; se faltar Openflow, use `openflow_enabled = 'false'`.
  - [ ] Openflow gen 2: aceitar os termos (Snowsight » Ingestion » Openflow) e confirmar que
        `SHOW OPENFLOW CONNECTOR DEFINITIONS;` lista `OPENFLOW_POSTGRES_CDC`.
  - [ ] Se `enable_auto_fulfillment = 'Y'`: o usuário do deploy precisa poder usar ORGADMIN
        (ou GLOBALORGADMIN) na conta nova.
- [ ] **4. E-mail verificado**
  - [ ] User menu » Settings » Email: verificar o e-mail usado em `alert_email` e `ai_budget_email`
        (passos 06 e 14 falham sem isso).
- [ ] **5. Git e Workspace**
  - [ ] Criar a API integration do GitHub, restrita ao repositório:
        ```sql
        CREATE OR REPLACE API INTEGRATION github_oauth_integration
          API_PROVIDER = git_https_api
          API_ALLOWED_PREFIXES = ('https://github.com/mkotai/medallion-ev')
          API_USER_AUTHENTICATION = (TYPE = SNOWFLAKE_GITHUB_APP)
          ENABLED = TRUE;
        ```
  - [ ] Criar o Workspace (Projects » Workspaces » From Git repository) com o nome `medallion-ev`, na branch do item 1.
  - [ ] Conferir que `openflow/postgresql-42.7.10.jar` apareceu no Workspace.
- [ ] **6. Marketplace (opcional, mapa e Gold dos eletropostos)**
  - [ ] Get da listing gratuita GZTYZ7P39MY ("U.S. Census Block Group Metadata with Geometry")
        com o nome de database `U_S_CENSUS_BLOCK_GROUP_METADATA_WITH_GEOMETRY` (`census_db`).
  - [ ] Sem ele, o mapa fica sem contornos e o passo 18 é pulado (readiness `CHARGING_GOLD` = WARN).
- [ ] **7. Configuração no topo do `deploy.sql`** (commit no Git, para a próxima conta herdar)

  | Chave | Valor atual | Ação |
  |---|---|---|
  | `workspace` | `USER$.PUBLIC."medallion-ev"` | Só muda se o Workspace tiver outro nome |
  | `admin_user` | `marlon.kotai` | Usuário da conta nova, ou `''` (= quem roda o deploy) |
  | `alert_email` / `ai_budget_email` | `marlon.kotai@gmail.com` | E-mail verificado no item 4 |
  | `listing_consumer` | `LKFNLZD.AR06770` | Conta do item 2 (`''` = share sem listing) |
  | `enable_auto_fulfillment` | `Y` | `N` se o consumidor estiver na mesma região |
  | `warehouse` / `credit_quota` | `COMPUTE_WH` / `30` | Revisar |
  | `gcs_base_url` | `gcs://ev-demo-iceberg/ev_demo/` | Manter (mesmo bucket) |
  | `env_prefix` | `EV` | Trocar se Postgres/Openflow de duas contas forem coexistir |
  | `charging_enabled` / `openflow_enabled` | `true` | Conforme o item 3 |

## C. Deploy

- [ ] **8. Primeira execução** (ACCOUNTADMIN, warehouse qualquer):
      ```sql
      EXECUTE IMMEDIATE FROM 'snow://workspace/USER$.PUBLIC."medallion-ev"/versions/live/deploy.sql';
      ```
      Para conferir o SQL sem executar, use `DRY_RUN = TRUE`. Para retomar após uma parada:
      `... deploy.sql' USING (start_step => '<nn>');` (segue a ordem da lista: 09, 12, 14–19, 10, 11, 13).
- [ ] **9. Parada esperada no passo 01 (GCS)**
  - [ ] O erro mostra a service account GCP da conta nova; conceder a ela a role IAM customizada no bucket `ev-demo-iceberg`.
  - [ ] Retomar com `start_step => '01'`.
- [ ] **10. Secret do NREL (passo 15)**: depois do passo 00 (o database existe), criar
      ```sql
      CREATE SECRET EV_DEMO.OPS.AFDC_API_KEY TYPE = GENERIC_STRING SECRET_STRING = '<chave>';
      ```
      Se o deploy parar no 15, retomar com `start_step => '15'`.
- [ ] **11. Passo 16 (Openflow)**
  - [ ] Prever ~20 min a mais na primeira vez (deployment + runtime).
  - [ ] `SHOW OPENFLOW CONNECTORS IN ACCOUNT;` com status `RUNNING`.
  - [ ] Conferir `EV_OPENFLOW_WH` (o script pede XSMALL; na conta de origem ficou Adaptive, causa não confirmada).
- [ ] **12. Passos 17–19, 10, 11, 13** rodam em seguida, sem ação manual.

## D. Validação na conta nova

- [ ] Bronze do CDC: `SELECT COUNT_IF(NOT _SNOWFLAKE_DELETED) FROM EV_DEMO.BRONZE_AFDC.EV_CHARGING_STATION;`
      igual ao `kept` da última linha de `EV_DEMO.OPS.AFDC_LOAD_RUNS`.
- [ ] `CALL EV_DEMO.OPS.SP_DEMO_READINESS();` com 16/16 PASS (fora da janela 08–20h de São Paulo,
      `OPENFLOW_CDC` e `CHARGING_PG` podem dar WARN).
- [ ] App `EV_DEMO.SEMANTIC.EV_INSIGHTS_APP`: 8 abas (Ask, Lineage, 2–7), como em `tests/test_streamlit_app.py`.
- [ ] Listing publicado e consumo testado pela conta consumidora.

## E. Depois de validada a conta nova

- [ ] Na conta de origem (`ROCQMRF.CY09459`), rodar à mão `sql/teardown_account_objects.sql`
      (Openflow, Postgres, integrações e warehouses continuam cobrando após `DROP DATABASE`).
- [ ] Remover ou despublicar os listings da conta de origem e desativá-la.
