# Checklist: deploy em uma conta Snowflake nova

Guia para recriar o projeto a partir do GitHub (`mkotai/medallion-ev`, branch `mdeploys`).
Marque cada item ao concluir. Referência: README (How to run) e o topo do `deploy.sql`.

## Antes do deploy

- [ ] **1. Git e Workspace**
  - [ ] Criar a API integration do GitHub (ACCOUNTADMIN), restrita ao repositório `mkotai/medallion-ev`.
  - [ ] Criar o Workspace pelo Snowsight (Projects » Workspaces » From Git repository) com o nome `medallion-ev`, na branch `mdeploys` (ou em `main`, se tiver feito o merge).
  - [ ] Conferir que estes arquivos estão no Workspace: `sql/15_charging_postgres.sql`, `sql/16_openflow_cdc.sql`, `openflow/postgresql-42.7.10.jar`, `deploy.sql`.
  - [ ] Se o nome do Workspace for outro, ajustar `workspace` no `deploy.sql`.

- [ ] **2. Configuração no topo do `deploy.sql`**
  - [ ] `admin_user`: usuário da conta nova.
  - [ ] `alert_email` e `ai_budget_email`: e-mails verificados por um usuário da conta nova (user menu » Settings » Email).
  - [ ] `listing_consumer`: conta consumidora. `enable_auto_fulfillment` já vem `'Y'` (habilita o auto-fulfillment cross-region; requer ORGADMIN); use `'N'` se o consumidor estiver na mesma região.
  - [ ] `credit_quota` e `warehouse`.
  - [ ] `gcs_base_url`: manter `gcs://ev-demo-iceberg/ev_demo/` (decisão: mesmo destino).

- [ ] **3. GCS (passo 01)**
  - [ ] Rodar o deploy; o passo 01 para e mostra a service account GCP da conta nova.
  - [ ] Conceder a ela a role IAM customizada no bucket `ev-demo-iceberg`.
  - [ ] Retomar: `... deploy.sql' USING (start_step => '01');`

- [ ] **4. Mapa por county (passo 03c, opcional)**
  - [ ] Fazer o Get da listing gratuita GZTYZ7P39MY ("U.S. Census Block Group Metadata with Geometry") com o nome de database `U_S_CENSUS_BLOCK_GROUP_METADATA_WITH_GEOMETRY` (`census_db`).
  - [ ] Sem esse listing, o mapa fica sem contornos e a Gold dos eletropostos (passo 18) é pulada (readiness `CHARGING_GOLD` = WARN).

- [ ] **5. Chave da API do NREL (passo 15)**
  - [ ] Ter a chave em mãos (o valor não pode ser lido do secret da conta antiga).
  - [ ] Quando o deploy parar no passo 15 (ou depois do passo 00), criar:
        `CREATE SECRET EV_DEMO.OPS.AFDC_API_KEY TYPE = GENERIC_STRING SECRET_STRING = '<chave>';`
  - [ ] Retomar: `... deploy.sql' USING (start_step => '15');`

- [ ] **6. Openflow e Postgres na conta (passos 15 e 16)**
  - [ ] Aceitar os termos do Openflow e confirmar o gen 2: `SHOW OPENFLOW CONNECTOR DEFINITIONS;` deve listar `OPENFLOW_POSTGRES_CDC`.
  - [ ] Confirmar que a região tem Snowflake Postgres e Openflow; se faltar, usar `charging_enabled = 'false'` e/ou `openflow_enabled = 'false'`.

## Durante e depois do deploy

- [ ] **7. Passo 16 e validação final**
  - [ ] Prever ~20 min a mais no passo 16 na primeira vez (deployment + runtime do Openflow).
  - [ ] Primeira execução do bloco que cria e configura o conector: conferir `SHOW OPENFLOW CONNECTORS IN ACCOUNT;` com status `RUNNING`.
  - [ ] Conferir a Bronze: `SELECT COUNT_IF(NOT _SNOWFLAKE_DELETED) FROM EV_DEMO.BRONZE_AFDC.EV_CHARGING_STATION;` igual ao `kept` da última linha de `EV_DEMO.OPS.AFDC_LOAD_RUNS`.
  - [ ] Passos 17–19 rodam em seguida, sem ação manual: Silver dos eletropostos (`SELECT` e `CHANGE_TRACKING` na Bronze do Openflow), Gold dbt `tag:charging` e procedures da aba 8 do app. Depois deles rodam a Semantic View (10), o agente (11) e o baseline + readiness (13).
  - [ ] Readiness como ACCOUNTADMIN: `CALL EV_DEMO.OPS.SP_DEMO_READINESS();` com 16/16 PASS (fora da janela 08–20h de São Paulo, `OPENFLOW_CDC` e `CHARGING_PG` podem dar WARN).
  - [ ] Abrir o app `EV_DEMO.SEMANTIC.EV_INSIGHTS_APP` e conferir as abas.

## Depois de validada a conta nova

- [ ] Rodar `sql/teardown_account_objects.sql` na conta antiga (HRRADIZ.YA34861) e desativá-la. Lembrete agendado: task `EV_DEMO.OPS.T_REMINDER_OLD_ACCOUNT` envia e-mail em 27/12 às 09:00 (São Paulo).
