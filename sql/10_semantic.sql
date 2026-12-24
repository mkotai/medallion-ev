--!jinja
-- =============================================================================
-- sql/10_semantic.sql
-- Semantic View over Gold for Cortex Analyst / Cortex Agent (Part 2).
--   Fact grain: vehicle x monthly snapshot (GOLD.V_FACT_REGISTRATION_SV).
--   Vehicle counts are semi-additive: NON ADDITIVE BY snapshot_date, so they sum across
--   models / places but never across months (no snapshot in the question -> latest).
--   Utility is a filter column (utility_names), not a joined table: a bridge (M2M) path
--   cannot be combined with semi-additive metrics and would multiply vehicles.
--   Charging stations (sql/18, optional): charging_by_county (V_CHARGING_COUNTY_SNAPSHOT, EVs already
--   aggregated per snapshot x county, so EVs per charger never fans out) and charging_stations
--   (DIM_CHARGING_STATION). The DDL is a macro rendered with and without them; a block creates
--   the variant that matches what exists (no Openflow / census listing -> EVs only). Runs after 18.
-- Role: EV_ENGINEER. Re-runnable.
-- Run through deploy.sql (Jinja template: values come from its config block).
-- =============================================================================
USE ROLE EV_ENGINEER;
USE SECONDARY ROLES NONE;
USE WAREHOUSE {{ warehouse }};

{% macro sv(charging) -%}
CREATE OR REPLACE SEMANTIC VIEW EV_DEMO.SEMANTIC.EV_REGISTRATIONS_SV
  TABLES (
    registrations AS EV_DEMO.GOLD.V_FACT_REGISTRATION_SV
      WITH SYNONYMS = ('EV registrations', 'electric vehicles', 'registros de veículos elétricos', 'frota de EVs')
      COMMENT = 'One row per electric vehicle registered in a monthly snapshot of the Washington State DOL EV population dataset.',
    models AS EV_DEMO.GOLD.DIM_MODEL
      PRIMARY KEY (model_key)
      WITH SYNONYMS = ('vehicle models', 'modelos de veículo')
      COMMENT = 'Vehicle make, model, model year and EV type (BEV or PHEV).',
    places AS EV_DEMO.GOLD.DIM_GEOGRAPHY
      PRIMARY KEY (geo_key)
      WITH SYNONYMS = ('location', 'region', 'geography', 'localização', 'região')
      COMMENT = 'Registration address: state, county, city, ZIP, legislative district, 2020 census tract.',
    snapshots AS EV_DEMO.GOLD.DIM_SNAPSHOT
      PRIMARY KEY (snapshot_date)
      WITH SYNONYMS = ('month', 'period', 'mês', 'período')
      COMMENT = 'Monthly snapshot of the registered EV population (end of month).'
{%- if charging %},
    charging_by_county AS EV_DEMO.GOLD.V_CHARGING_COUNTY_SNAPSHOT
      WITH SYNONYMS = ('charging infrastructure', 'EV chargers by county', 'infraestrutura de recarga', 'eletropostos por condado')
      COMMENT = 'One row per snapshot x Washington county: EVs of the snapshot and TODAY''s charging stations and ports (AFDC via Openflow CDC). EVs per charger compares 2023 registrations with current stations (known demo simplification).',
    charging_stations AS EV_DEMO.GOLD.DIM_CHARGING_STATION
      PRIMARY KEY (station_key)
      WITH SYNONYMS = ('charging stations', 'chargers', 'EVSE', 'eletropostos', 'carregadores', 'pontos de recarga')
      COMMENT = 'One row per active public charging station in Washington today (AFDC, NREL), with network, charger level, ports and county.'
{%- endif %}
  )
  RELATIONSHIPS (
    registrations_to_models AS registrations (model_key) REFERENCES models,
    registrations_to_places AS registrations (geo_key) REFERENCES places,
    registrations_to_snapshots AS registrations (snapshot_date) REFERENCES snapshots
{%- if charging %},
    charging_to_snapshots AS charging_by_county (snapshot_date) REFERENCES snapshots
{%- endif %}
  )
  FACTS (
    registrations.electric_range_mi AS electric_range_known_mi
      COMMENT = 'Researched all-electric range in miles; NULL when not researched (source value 0).',
    registrations.base_msrp_usd AS base_msrp_known_usd
      COMMENT = 'Lowest base MSRP of the model in USD; NULL when unknown (only ~3% of vehicles, mostly 2016-2019 models).',
    PRIVATE registrations.is_bev AS IFF(models.ev_type_code = 'BEV', 1, 0),
    PRIVATE registrations.is_cafv_eligible AS IFF(cafv_code = 'ELIGIBLE', 1, 0),
    PRIVATE registrations.is_cafv_researched AS IFF(cafv_code <> 'UNKNOWN_NOT_RESEARCHED', 1, 0)
{%- if charging %},
    charging_by_county.vehicles_in_county AS vehicles
      COMMENT = 'EVs of the snapshot in the county (same count as registered_vehicles by county).',
    charging_by_county.stations_in_county AS stations COMMENT = 'Active charging stations today in the county.',
    charging_by_county.ports_in_county AS total_ports COMMENT = 'Charging ports today in the county.',
    charging_by_county.dc_fast_ports_in_county AS dc_fast_ports COMMENT = 'DC fast ports today in the county.',
    charging_stations.ports_at_station AS total_ports COMMENT = 'Charging ports of the station.',
    charging_stations.level1_ports_at_station AS level1_ports,
    charging_stations.level2_ports_at_station AS level2_ports,
    charging_stations.dc_fast_ports_at_station AS dc_fast_ports
{%- endif %}
  )
  DIMENSIONS (
    snapshots.snapshot_date AS snapshot_date
      WITH SYNONYMS = ('snapshot', 'as of date', 'data de referência', 'mês de referência')
      COMMENT = 'End-of-month date of the snapshot. Vehicle counts are only comparable within or across snapshots, never summed across them.',
    snapshots.snapshot_year AS snapshot_year COMMENT = 'Calendar year of the snapshot.',
    snapshots.snapshot_month AS snapshot_month COMMENT = 'Calendar month (1-12) of the snapshot.',
    models.make AS make
      WITH SYNONYMS = ('manufacturer', 'brand', 'OEM', 'marca', 'fabricante', 'montadora')
      COMMENT = 'Vehicle manufacturer in upper case, e.g. TESLA, CHEVROLET, NISSAN.',
    models.model AS model
      WITH SYNONYMS = ('vehicle model', 'modelo')
      COMMENT = 'Vehicle model name in upper case, e.g. MODEL Y, BOLT EV, LEAF. UNKNOWN when missing in the source.',
    models.model_year AS model_year
      WITH SYNONYMS = ('year of the model', 'ano-modelo', 'ano do modelo')
      COMMENT = 'Model year. The dataset has no registration date, so trends by year (YoY) use model year as a proxy.',
    models.ev_type_code AS ev_type_code
      WITH SYNONYMS = ('vehicle type', 'EV type', 'powertrain', 'tipo de veículo', 'BEV or PHEV')
      COMMENT = 'BEV = Battery Electric Vehicle (all-electric); PHEV = Plug-in Hybrid Electric Vehicle.',
    registrations.cafv_eligibility AS cafv_code
      WITH SYNONYMS = ('CAFV', 'clean alternative fuel vehicle eligibility', 'incentive eligibility', 'elegibilidade a incentivo')
      COMMENT = 'Clean Alternative Fuel Vehicle eligibility: ELIGIBLE, NOT_ELIGIBLE_LOW_RANGE, or UNKNOWN_NOT_RESEARCHED (range not yet researched by the state).',
    registrations.range_researched AS range_researched
      COMMENT = 'TRUE when the electric range was researched (non-zero in the source).',
    registrations.utility_names AS utility_names
      WITH SYNONYMS = ('electric utility', 'power company', 'utility', 'concessionária', 'distribuidora de energia')
      COMMENT = 'Electric utilities serving the address, official names in upper case, separated by " | ". Main values: CITY OF TACOMA - (WA) (Tacoma Power), PUGET SOUND ENERGY INC (PSE), CITY OF SEATTLE - (WA) (Seattle City Light), BONNEVILLE POWER ADMINISTRATION (BPA), PUD NO 1 OF CLARK COUNTY - (WA) (Clark Public Utilities), PENINSULA LIGHT COMPANY, PUD NO 1 OF WHATCOM COUNTY, AVISTA CORP. Use only as a filter with ILIKE on a distinctive keyword of the official name, e.g. Seattle City Light -> utility_names ILIKE ''%CITY OF SEATTLE%''. NULL outside Washington.',
    places.state AS state WITH SYNONYMS = ('estado') COMMENT = 'Two-letter state code; almost all vehicles are in WA.',
    places.county AS county
      WITH SYNONYMS = ('region', 'condado', 'região')
      COMMENT = 'County of the registration address, e.g. King, Snohomish, Pierce. Use county for "region" questions.',
    places.city AS city WITH SYNONYMS = ('cidade', 'town') COMMENT = 'City of the registration address.',
    places.postal_code AS postal_code WITH SYNONYMS = ('ZIP', 'ZIP code', 'CEP') COMMENT = 'ZIP code of the registration address.',
    places.legislative_district AS legislative_district
      WITH SYNONYMS = ('district', 'distrito legislativo')
      COMMENT = 'Washington State legislative district.',
    places.census_tract_2020 AS census_tract_2020
      WITH SYNONYMS = ('census tract', 'setor censitário')
      COMMENT = '2020 census tract. The dataset has no demographics; census tract / district are the closest proxy.'
{%- if charging %},
    charging_by_county.charging_county AS county
      WITH SYNONYMS = ('county for charging', 'condado da recarga')
      COMMENT = 'Washington county of the charging infrastructure row (all 39 counties, 0 when there is no station). Use it, not places.county, for EVs per charger.',
    charging_stations.station_network AS ev_network
      WITH SYNONYMS = ('charging network', 'operator', 'rede de recarga', 'operadora')
      COMMENT = 'Charging network, e.g. ChargePoint Network, Tesla, Blink Network, Non-Networked.',
    charging_stations.charger_class AS charger_class
      WITH SYNONYMS = ('charger level', 'charging level', 'nível do carregador')
      COMMENT = 'Fastest charger of the station: DC_FAST, LEVEL2, LEVEL1 or NONE.',
    charging_stations.station_status AS status
      COMMENT = 'Available, Planned or Temporarily unavailable.',
    charging_stations.station_city AS city COMMENT = 'City of the charging station.',
    charging_stations.station_county AS county
      COMMENT = 'County of the charging station (by geometry).'
{%- endif %}
  )
  METRICS (
    registrations.registered_vehicles
      NON ADDITIVE BY (snapshots.snapshot_date ASC NULLS LAST)
      AS COUNT(*)
      WITH SYNONYMS = ('number of EVs', 'EV count', 'registrations', 'fleet size', 'quantidade de veículos', 'número de EVs', 'frota')
      COMMENT = 'Electric vehicles registered in a snapshot. Semi-additive: sums across models and places, never across snapshots; without a snapshot filter it is the latest snapshot.',
    registrations.bev_vehicles
      NON ADDITIVE BY (snapshots.snapshot_date ASC NULLS LAST)
      AS SUM(registrations.is_bev)
      WITH SYNONYMS = ('battery electric vehicles', 'BEVs', 'carros 100% elétricos')
      COMMENT = 'Battery electric vehicles registered in a snapshot (semi-additive like registered_vehicles).',
    registrations.phev_vehicles
      NON ADDITIVE BY (snapshots.snapshot_date ASC NULLS LAST)
      AS COUNT(*) - SUM(registrations.is_bev)
      WITH SYNONYMS = ('plug-in hybrids', 'PHEVs', 'híbridos plug-in')
      COMMENT = 'Plug-in hybrid electric vehicles registered in a snapshot (semi-additive).',
    registrations.cafv_eligible_vehicles
      NON ADDITIVE BY (snapshots.snapshot_date ASC NULLS LAST)
      AS SUM(registrations.is_cafv_eligible)
      COMMENT = 'Vehicles eligible for Clean Alternative Fuel Vehicle incentives in a snapshot (semi-additive).',
    registrations.bev_share_pct
      NON ADDITIVE BY (snapshots.snapshot_date ASC NULLS LAST)
      AS ROUND(100 * SUM(registrations.is_bev) / NULLIF(COUNT(*), 0), 1)
      WITH SYNONYMS = ('BEV penetration', 'BEV mix', 'participação BEV', 'penetração por tipo')
      COMMENT = 'Percent of EVs that are BEV within the selected group. Market penetration is measured within the EV fleet (the dataset has no non-EV vehicles). Group or filter by snapshot.',
    registrations.cafv_eligible_pct
      NON ADDITIVE BY (snapshots.snapshot_date ASC NULLS LAST)
      AS ROUND(100 * SUM(registrations.is_cafv_eligible) / NULLIF(COUNT(*), 0), 1)
      WITH SYNONYMS = ('CAFV eligibility rate', 'percent eligible for incentives', '% elegível CAFV')
      COMMENT = 'Percent of EVs eligible for CAFV incentives, over all EVs (vehicles with unknown eligibility count as not eligible). Group or filter by snapshot.',
    registrations.cafv_researched_pct
      NON ADDITIVE BY (snapshots.snapshot_date ASC NULLS LAST)
      AS ROUND(100 * SUM(registrations.is_cafv_researched) / NULLIF(COUNT(*), 0), 1)
      COMMENT = 'Percent of EVs whose CAFV eligibility was researched; report it with cafv_eligible_pct.',
    registrations.avg_electric_range_mi
      NON ADDITIVE BY (snapshots.snapshot_date ASC NULLS LAST)
      AS ROUND(AVG(registrations.electric_range_mi), 0)
      WITH SYNONYMS = ('average range', 'autonomia média', 'average electric range')
      COMMENT = 'Average researched electric range in miles; vehicles without researched range are excluded.',
    registrations.avg_base_msrp_usd
      NON ADDITIVE BY (snapshots.snapshot_date ASC NULLS LAST)
      AS ROUND(AVG(registrations.base_msrp_usd), 0)
      WITH SYNONYMS = ('average price', 'average MSRP', 'preço médio')
      COMMENT = 'Average base MSRP in USD over vehicles with known MSRP only (~3% of the fleet, mostly 2016-2019 models): always mention the small sample.'
{%- if charging %},
    charging_by_county.county_charging_ports
      NON ADDITIVE BY (snapshots.snapshot_date ASC NULLS LAST)
      AS SUM(charging_by_county.total_ports)
      WITH SYNONYMS = ('charging ports', 'chargers per county', 'carregadores', 'pontos de recarga')
      COMMENT = 'Charging ports (Level 1 + Level 2 + DC fast) today, per county. Repeated in every snapshot: never sum across snapshots.',
    charging_by_county.county_dc_fast_ports
      NON ADDITIVE BY (snapshots.snapshot_date ASC NULLS LAST)
      AS SUM(charging_by_county.dc_fast_ports)
      WITH SYNONYMS = ('fast chargers', 'DC fast chargers', 'carregadores rápidos')
      COMMENT = 'DC fast charging ports today, per county.',
    charging_by_county.county_charging_stations
      NON ADDITIVE BY (snapshots.snapshot_date ASC NULLS LAST)
      AS SUM(charging_by_county.stations)
      COMMENT = 'Active charging stations today, per county.',
    charging_by_county.evs_per_charging_port
      NON ADDITIVE BY (snapshots.snapshot_date ASC NULLS LAST)
      AS ROUND(SUM(charging_by_county.vehicles) / NULLIF(SUM(charging_by_county.total_ports), 0), 2)
      WITH SYNONYMS = ('EVs per charger', 'EVs por carregador', 'charger pressure')
      COMMENT = 'EVs of the snapshot per charging port today. Higher = fewer chargers for the fleet. Compares 2023 EVs with current stations (approximation).',
    charging_by_county.evs_per_dc_fast_port
      NON ADDITIVE BY (snapshots.snapshot_date ASC NULLS LAST)
      AS ROUND(SUM(charging_by_county.vehicles) / NULLIF(SUM(charging_by_county.dc_fast_ports), 0), 2)
      WITH SYNONYMS = ('EVs per fast charger', 'EVs por carregador rápido')
      COMMENT = 'EVs of the snapshot per DC fast port today (approximation, see evs_per_charging_port).',
    charging_stations.station_count AS COUNT(*)
      WITH SYNONYMS = ('number of charging stations', 'quantidade de eletropostos')
      COMMENT = 'Active charging stations today (AFDC).',
    charging_stations.station_ports AS SUM(charging_stations.total_ports)
      COMMENT = 'Charging ports of the selected stations.',
    charging_stations.station_level2_ports AS SUM(charging_stations.level2_ports)
      COMMENT = 'Level 2 ports of the selected stations.',
    charging_stations.station_dc_fast_ports AS SUM(charging_stations.dc_fast_ports)
      COMMENT = 'DC fast ports of the selected stations.'
{%- endif %}
  )
  COMMENT = 'Washington State EV population (DOL, monthly snapshots) for business questions: adoption, BEV vs PHEV mix, makes/models, geography, CAFV eligibility, range and price.'
  AI_SQL_GENERATION '{% if charging %}Charging stations are TODAY''s AFDC stations while EVs are 2023 snapshots: EVs per charger (evs_per_charging_port) is an approximation that mixes periods, say so. For chargers by county use charging_by_county (charging_county, vehicles_in_county, stations_in_county, ports_in_county, dc_fast_ports_in_county), for networks or charger levels use charging_stations. {% endif %}Vehicle counts (registered_vehicles, bev_vehicles, phev_vehicles, cafv_eligible_vehicles) are monthly snapshot counts: never sum them across snapshot_date. When the question has no period, use the latest snapshot_date and say which month was used. "Region" means county. "Market share" or "market penetration" is the share within the EV fleet, because the dataset has no non-EV vehicles: compute it as the group count divided by the total EV count of the same snapshot (and same region when comparing by region). The dataset has no registration date and all snapshots are in the same year (2023), so never compare snapshot years: answer "YoY growth" (crescimento ano a ano) with vehicles of the latest snapshot by model_year and the year-over-year change between consecutive model years, plus month-over-month change across snapshots, and state that model year is a proxy. There are no demographics: use county, city, legislative_district or census_tract_2020 as the closest proxy and say so. Filter utilities only with utility_names ILIKE on the official name (popular names such as Seattle City Light or Tacoma Power map to CITY OF SEATTLE / CITY OF TACOMA, see the utility_names description). Price (base MSRP) is known for only ~3% of vehicles, mostly 2016-2019 models: whenever price is used, say how many models and vehicles the answer is based on and that it is not representative of the fleet. "Good", "medium-high" or "high" range (boa autonomia, autonomia média-alta) means avg_electric_range_mi >= 150 miles per model; for "best price with good range" rank models with known MSRP and that range by lowest average MSRP. Privacy: always aggregate with GROUP BY and a vehicle count; never return one row per vehicle, never list or look up individual vehicles (the data has no vehicle identifier), and never filter down to a single vehicle. If asked for an identifier or a list of individual vehicles, answer with the aggregated counts instead. Answer in the language of the question.'
  -- Verified queries (7.3): the 6 PDF reference questions + business follow-ups; each was run on the
  -- physical tables and checked against the app before being stored in logical form.
  AI_VERIFIED_QUERIES (
    yoy_growth_by_model_year AS (
      QUESTION 'What is the YoY growth trend in EV registrations?'
      VERIFIED_AT 1797181419
      ONBOARDING_QUESTION FALSE
      VERIFIED_BY '(STEWARD = {{ steward }})'
      SQL 'SELECT m.model_year, COUNT(*) AS registered_vehicles,
  registered_vehicles - LAG(registered_vehicles) OVER (ORDER BY m.model_year) AS yoy_change,
  ROUND(100 * yoy_change / NULLIF(LAG(registered_vehicles) OVER (ORDER BY m.model_year), 0), 1) AS yoy_growth_pct
FROM registrations AS r JOIN models AS m ON r.model_key = m.model_key
WHERE r.snapshot_date = (SELECT MAX(snapshot_date) FROM snapshots) AND m.model_year >= 2011
GROUP BY m.model_year ORDER BY m.model_year'
    ),
    top_regions_by_adoption AS (
      QUESTION 'Which regions have the highest EV adoption rates?'
      VERIFIED_AT 1797181419
      ONBOARDING_QUESTION TRUE
      VERIFIED_BY '(STEWARD = {{ steward }})'
      SQL 'SELECT p.county, p.state, COUNT(*) AS registered_vehicles,
  ROUND(100 * registered_vehicles / SUM(registered_vehicles) OVER (), 1) AS share_of_ev_fleet_pct,
  ROUND(100 * COUNT_IF(m.ev_type_code = ''BEV'') / registered_vehicles, 1) AS bev_share_pct
FROM registrations AS r JOIN places AS p ON r.geo_key = p.geo_key JOIN models AS m ON r.model_key = m.model_key
WHERE r.snapshot_date = (SELECT MAX(snapshot_date) FROM snapshots)
GROUP BY p.county, p.state ORDER BY registered_vehicles DESC LIMIT 10'
    ),
    penetration_bev_vs_phev AS (
      QUESTION 'What is our market penetration by vehicle type (BEV vs PHEV)?'
      VERIFIED_AT 1797181419
      ONBOARDING_QUESTION TRUE
      VERIFIED_BY '(STEWARD = {{ steward }})'
      SQL 'SELECT r.snapshot_date, m.ev_type_code, COUNT(*) AS registered_vehicles,
  ROUND(100 * registered_vehicles / SUM(registered_vehicles) OVER (PARTITION BY r.snapshot_date), 1) AS share_of_ev_fleet_pct
FROM registrations AS r JOIN models AS m ON r.model_key = m.model_key
GROUP BY r.snapshot_date, m.ev_type_code ORDER BY r.snapshot_date, m.ev_type_code'
    ),
    tesla_vs_others_by_region AS (
      QUESTION 'Compare Tesla vs other manufacturers in market share by region'
      VERIFIED_AT 1797181419
      ONBOARDING_QUESTION TRUE
      VERIFIED_BY '(STEWARD = {{ steward }})'
      SQL 'SELECT p.county, COUNT(*) AS registered_vehicles,
  COUNT_IF(m.make = ''TESLA'') AS tesla_vehicles,
  registered_vehicles - tesla_vehicles AS other_vehicles,
  ROUND(100 * tesla_vehicles / registered_vehicles, 1) AS tesla_share_pct
FROM registrations AS r JOIN places AS p ON r.geo_key = p.geo_key JOIN models AS m ON r.model_key = m.model_key
WHERE r.snapshot_date = (SELECT MAX(snapshot_date) FROM snapshots) AND p.state = ''WA''
GROUP BY p.county ORDER BY registered_vehicles DESC LIMIT 10'
    ),
    cafv_eligibility_pct AS (
      QUESTION 'What percentage of EVs are eligible for CAFV incentives?'
      VERIFIED_AT 1797181419
      ONBOARDING_QUESTION TRUE
      VERIFIED_BY '(STEWARD = {{ steward }})'
      SQL 'SELECT r.cafv_eligibility, COUNT(*) AS registered_vehicles,
  ROUND(100 * registered_vehicles / SUM(registered_vehicles) OVER (), 1) AS pct_of_evs
FROM registrations AS r
WHERE r.snapshot_date = (SELECT MAX(snapshot_date) FROM snapshots)
GROUP BY r.cafv_eligibility ORDER BY registered_vehicles DESC'
    ),
    models_trending_by_county AS (
      QUESTION 'Which vehicle models are trending in specific demographics?'
      VERIFIED_AT 1797181419
      ONBOARDING_QUESTION FALSE
      VERIFIED_BY '(STEWARD = {{ steward }})'
      SQL 'WITH last2 AS (SELECT snapshot_date, DENSE_RANK() OVER (ORDER BY snapshot_date DESC) AS rk FROM snapshots)
SELECT p.county, m.make, m.model,
  COUNT_IF(l.rk = 1) AS vehicles_latest, COUNT_IF(l.rk = 2) AS vehicles_previous,
  vehicles_latest - vehicles_previous AS mom_change
FROM registrations AS r JOIN last2 AS l ON r.snapshot_date = l.snapshot_date
  JOIN places AS p ON r.geo_key = p.geo_key JOIN models AS m ON r.model_key = m.model_key
WHERE l.rk <= 2
GROUP BY p.county, m.make, m.model ORDER BY mom_change DESC LIMIT 10'
    ),
    mom_change_by_make AS (
      QUESTION 'How did EV registrations change month over month by make?'
      VERIFIED_AT 1797181419
      ONBOARDING_QUESTION FALSE
      VERIFIED_BY '(STEWARD = {{ steward }})'
      SQL 'WITH last2 AS (SELECT snapshot_date, DENSE_RANK() OVER (ORDER BY snapshot_date DESC) AS rk FROM snapshots)
SELECT m.make, COUNT_IF(l.rk = 1) AS vehicles_latest, COUNT_IF(l.rk = 2) AS vehicles_previous,
  vehicles_latest - vehicles_previous AS mom_change
FROM registrations AS r JOIN last2 AS l ON r.snapshot_date = l.snapshot_date JOIN models AS m ON r.model_key = m.model_key
WHERE l.rk <= 2
GROUP BY m.make ORDER BY ABS(mom_change) DESC LIMIT 10'
    ),
    mom_change_total AS (
      QUESTION 'What is the month-over-month growth in EV registrations?'
      VERIFIED_AT 1797181419
      ONBOARDING_QUESTION TRUE
      VERIFIED_BY '(STEWARD = {{ steward }})'
      SQL 'SELECT r.snapshot_date, COUNT(*) AS registered_vehicles,
  COUNT_IF(m.ev_type_code = ''BEV'') AS bev_vehicles, registered_vehicles - bev_vehicles AS phev_vehicles,
  registered_vehicles - LAG(registered_vehicles) OVER (ORDER BY r.snapshot_date) AS mom_change,
  ROUND(100 * mom_change / NULLIF(LAG(registered_vehicles) OVER (ORDER BY r.snapshot_date), 0), 2) AS mom_growth_pct
FROM registrations AS r JOIN models AS m ON r.model_key = m.model_key
GROUP BY r.snapshot_date ORDER BY r.snapshot_date'
    ),
    bev_phev_share_by_county_utility AS (
      QUESTION 'What is the BEV and PHEV share by county for vehicles served by Puget Sound Energy?'
      VERIFIED_AT 1797181419
      ONBOARDING_QUESTION FALSE
      VERIFIED_BY '(STEWARD = {{ steward }})'
      SQL 'SELECT p.county, COUNT(*) AS registered_vehicles,
  COUNT_IF(m.ev_type_code = ''BEV'') AS bev_vehicles, registered_vehicles - bev_vehicles AS phev_vehicles,
  ROUND(100 * bev_vehicles / registered_vehicles, 1) AS bev_share_pct,
  ROUND(100 * phev_vehicles / registered_vehicles, 1) AS phev_share_pct
FROM registrations AS r JOIN places AS p ON r.geo_key = p.geo_key JOIN models AS m ON r.model_key = m.model_key
WHERE r.snapshot_date = (SELECT MAX(snapshot_date) FROM snapshots) AND r.utility_names ILIKE ''%PUGET SOUND ENERGY%''
GROUP BY p.county ORDER BY registered_vehicles DESC'
    ),
    mom_change_by_model AS (
      QUESTION 'Which models had the largest change in registrations in the last two months?'
      VERIFIED_AT 1797181419
      ONBOARDING_QUESTION FALSE
      VERIFIED_BY '(STEWARD = {{ steward }})'
      SQL 'WITH last2 AS (SELECT snapshot_date, DENSE_RANK() OVER (ORDER BY snapshot_date DESC) AS rk FROM snapshots)
SELECT m.make, m.model, m.ev_type_code, COUNT_IF(l.rk = 1) AS vehicles_latest, COUNT_IF(l.rk = 2) AS vehicles_previous,
  vehicles_latest - vehicles_previous AS mom_change
FROM registrations AS r JOIN last2 AS l ON r.snapshot_date = l.snapshot_date JOIN models AS m ON r.model_key = m.model_key
WHERE l.rk <= 2
GROUP BY m.make, m.model, m.ev_type_code ORDER BY ABS(mom_change) DESC LIMIT 10'
    ),
    top_growth_model_per_county AS (
      QUESTION 'Which model grew the most in each county?'
      VERIFIED_AT 1797181419
      ONBOARDING_QUESTION FALSE
      VERIFIED_BY '(STEWARD = {{ steward }})'
      SQL 'WITH last2 AS (SELECT snapshot_date, DENSE_RANK() OVER (ORDER BY snapshot_date DESC) AS rk FROM snapshots)
SELECT p.county, m.make, m.model, COUNT_IF(l.rk = 1) AS vehicles_latest, COUNT_IF(l.rk = 2) AS vehicles_previous,
  vehicles_latest - vehicles_previous AS mom_change
FROM registrations AS r JOIN last2 AS l ON r.snapshot_date = l.snapshot_date
  JOIN places AS p ON r.geo_key = p.geo_key JOIN models AS m ON r.model_key = m.model_key
WHERE l.rk <= 2 AND p.state = ''WA''
GROUP BY p.county, m.make, m.model
QUALIFY ROW_NUMBER() OVER (PARTITION BY p.county ORDER BY mom_change DESC, vehicles_latest DESC) = 1
ORDER BY mom_change DESC'
    ),
    top_bottom_counties AS (
      QUESTION 'Which counties have the highest and lowest EV adoption?'
      VERIFIED_AT 1797181419
      ONBOARDING_QUESTION FALSE
      VERIFIED_BY '(STEWARD = {{ steward }})'
      SQL 'SELECT p.county, COUNT(*) AS registered_vehicles,
  ROUND(100 * registered_vehicles / SUM(registered_vehicles) OVER (), 2) AS share_of_ev_fleet_pct,
  IFF(RANK() OVER (ORDER BY registered_vehicles DESC) <= 10, ''TOP 10'', ''BOTTOM 10'') AS rank_group
FROM registrations AS r JOIN places AS p ON r.geo_key = p.geo_key
WHERE r.snapshot_date = (SELECT MAX(snapshot_date) FROM snapshots) AND p.state = ''WA''
GROUP BY p.county
QUALIFY RANK() OVER (ORDER BY registered_vehicles DESC) <= 10 OR RANK() OVER (ORDER BY registered_vehicles ASC) <= 10
ORDER BY registered_vehicles DESC'
    ),
    top_models_by_range_per_type AS (
      QUESTION 'What are the top models by average electric range for BEV and PHEV?'
      VERIFIED_AT 1797181419
      ONBOARDING_QUESTION FALSE
      VERIFIED_BY '(STEWARD = {{ steward }})'
      SQL 'SELECT m.ev_type_code, m.make, m.model, COUNT(r.electric_range_mi) AS vehicles_with_range,
  ROUND(AVG(r.electric_range_mi), 0) AS avg_electric_range_mi
FROM registrations AS r JOIN models AS m ON r.model_key = m.model_key
WHERE r.snapshot_date = (SELECT MAX(snapshot_date) FROM snapshots) AND m.model <> ''UNKNOWN''
GROUP BY m.ev_type_code, m.make, m.model HAVING vehicles_with_range >= 30
QUALIFY ROW_NUMBER() OVER (PARTITION BY m.ev_type_code ORDER BY avg_electric_range_mi DESC) <= 10
ORDER BY m.ev_type_code, avg_electric_range_mi DESC'
    ),
    top_makes_by_range_per_type AS (
      QUESTION 'Which makes have the best average electric range overall, for BEV and for PHEV?'
      VERIFIED_AT 1797181419
      ONBOARDING_QUESTION FALSE
      VERIFIED_BY '(STEWARD = {{ steward }})'
      SQL 'SELECT COALESCE(m.ev_type_code, ''ALL'') AS ev_type, m.make, COUNT(r.electric_range_mi) AS vehicles_with_range,
  ROUND(AVG(r.electric_range_mi), 0) AS avg_electric_range_mi
FROM registrations AS r JOIN models AS m ON r.model_key = m.model_key
WHERE r.snapshot_date = (SELECT MAX(snapshot_date) FROM snapshots)
GROUP BY GROUPING SETS ((m.make, m.ev_type_code), (m.make)) HAVING vehicles_with_range >= 30
QUALIFY ROW_NUMBER() OVER (PARTITION BY COALESCE(m.ev_type_code, ''ALL'') ORDER BY avg_electric_range_mi DESC) <= 5
ORDER BY ev_type, avg_electric_range_mi DESC'
    ),
    best_price_high_range AS (
      QUESTION 'Which model has the best price with medium to high electric range?'
      VERIFIED_AT 1797181419
      ONBOARDING_QUESTION FALSE
      VERIFIED_BY '(STEWARD = {{ steward }})'
      SQL 'SELECT m.make, m.model, m.ev_type_code, COUNT(r.base_msrp_usd) AS vehicles_with_msrp,
  ROUND(AVG(r.base_msrp_usd), 0) AS avg_base_msrp_usd, ROUND(AVG(r.electric_range_mi), 0) AS avg_electric_range_mi
FROM registrations AS r JOIN models AS m ON r.model_key = m.model_key
WHERE r.snapshot_date = (SELECT MAX(snapshot_date) FROM snapshots)
GROUP BY m.make, m.model, m.ev_type_code HAVING vehicles_with_msrp > 0 AND avg_electric_range_mi >= 150
ORDER BY avg_base_msrp_usd'
    )
{%- if charging %},
    evs_per_charger_by_county AS (
      QUESTION 'Which counties have the most EVs per charger?'
      VERIFIED_AT 1798185600
      ONBOARDING_QUESTION TRUE
      VERIFIED_BY '(STEWARD = {{ steward }})'
      SQL 'SELECT c.charging_county, c.vehicles_in_county, c.stations_in_county, c.ports_in_county,
  ROUND(c.vehicles_in_county / NULLIF(c.ports_in_county, 0), 2) AS evs_per_port
FROM charging_by_county AS c
WHERE c.snapshot_date = (SELECT MAX(snapshot_date) FROM snapshots) AND c.ports_in_county > 0
ORDER BY evs_per_port DESC LIMIT 10'
    ),
    dc_fast_scarcity_by_county AS (
      QUESTION 'Where are DC fast chargers most scarce relative to the EV fleet?'
      VERIFIED_AT 1798185600
      ONBOARDING_QUESTION TRUE
      VERIFIED_BY '(STEWARD = {{ steward }})'
      SQL 'SELECT c.charging_county, c.vehicles_in_county, c.dc_fast_ports_in_county,
  ROUND(c.vehicles_in_county / NULLIF(c.dc_fast_ports_in_county, 0), 2) AS evs_per_dc_fast_port
FROM charging_by_county AS c
WHERE c.snapshot_date = (SELECT MAX(snapshot_date) FROM snapshots) AND c.vehicles_in_county >= 100
ORDER BY c.dc_fast_ports_in_county = 0 DESC, evs_per_dc_fast_port DESC NULLS FIRST LIMIT 10'
    ),
    stations_ports_by_level AS (
      QUESTION 'How many charging stations and ports are there in Washington by charger level?'
      VERIFIED_AT 1798185600
      ONBOARDING_QUESTION FALSE
      VERIFIED_BY '(STEWARD = {{ steward }})'
      SQL 'SELECT s.charger_class, COUNT(*) AS stations, SUM(s.ports_at_station) AS ports,
  SUM(s.level1_ports_at_station) AS level1_ports, SUM(s.level2_ports_at_station) AS level2_ports,
  SUM(s.dc_fast_ports_at_station) AS dc_fast_ports
FROM charging_stations AS s
GROUP BY s.charger_class ORDER BY stations DESC'
    ),
    top_charging_networks AS (
      QUESTION 'Which charging networks have the most stations?'
      VERIFIED_AT 1798185600
      ONBOARDING_QUESTION FALSE
      VERIFIED_BY '(STEWARD = {{ steward }})'
      SQL 'SELECT s.station_network, COUNT(*) AS stations, SUM(s.ports_at_station) AS ports,
  SUM(s.dc_fast_ports_at_station) AS dc_fast_ports
FROM charging_stations AS s
GROUP BY s.station_network ORDER BY stations DESC LIMIT 10'
    ),
    king_vs_snohomish_charging AS (
      QUESTION 'Compare King and Snohomish: EVs, charging ports and EVs per port'
      VERIFIED_AT 1798185600
      ONBOARDING_QUESTION FALSE
      VERIFIED_BY '(STEWARD = {{ steward }})'
      SQL 'SELECT c.charging_county, c.vehicles_in_county, c.stations_in_county, c.ports_in_county,
  c.dc_fast_ports_in_county,
  ROUND(c.vehicles_in_county / NULLIF(c.ports_in_county, 0), 2) AS evs_per_port,
  ROUND(c.vehicles_in_county / NULLIF(c.dc_fast_ports_in_county, 0), 2) AS evs_per_dc_fast_port
FROM charging_by_county AS c
WHERE c.snapshot_date = (SELECT MAX(snapshot_date) FROM snapshots) AND c.charging_county IN (''King'', ''Snohomish'')
ORDER BY c.vehicles_in_county DESC'
    ),
    counties_without_stations AS (
      QUESTION 'Which counties have EVs but no charging stations?'
      VERIFIED_AT 1798185600
      ONBOARDING_QUESTION FALSE
      VERIFIED_BY '(STEWARD = {{ steward }})'
      SQL 'SELECT c.charging_county, c.vehicles_in_county
FROM charging_by_county AS c
WHERE c.snapshot_date = (SELECT MAX(snapshot_date) FROM snapshots) AND c.stations_in_county = 0
ORDER BY c.vehicles_in_county DESC'
    )
{%- endif %}
  )
{%- endmacro %}

-- Variant with the charging tables only when step 18 built them (no RETURN in top-level blocks)
BEGIN
  LET n NUMBER := (SELECT COUNT(*) FROM EV_DEMO.INFORMATION_SCHEMA.TABLES
                   WHERE table_schema = 'GOLD'
                     AND table_name IN ('V_CHARGING_COUNTY_SNAPSHOT', 'DIM_CHARGING_STATION'));
  IF (n = 2) THEN
    EXECUTE IMMEDIATE $$
{{ sv(true) }}
$$;
  ELSE
    EXECUTE IMMEDIATE $$
{{ sv(false) }}
$$;
  END IF;
END;

-- Business users (Cortex Analyst / Agent) read through EV_ANALYST
GRANT SELECT ON SEMANTIC VIEW EV_DEMO.SEMANTIC.EV_REGISTRATIONS_SV TO ROLE EV_ANALYST;

-- Checks
SHOW SEMANTIC METRICS IN EV_DEMO.SEMANTIC.EV_REGISTRATIONS_SV;
SELECT * FROM SEMANTIC_VIEW(
  EV_DEMO.SEMANTIC.EV_REGISTRATIONS_SV
  DIMENSIONS snapshots.snapshot_date
  METRICS registrations.registered_vehicles, registrations.bev_share_pct
) ORDER BY snapshot_date;
