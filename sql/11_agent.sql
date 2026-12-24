--!jinja
-- =============================================================================
-- sql/11_agent.sql
-- Cortex Agent for business users (Part 2): Cortex Analyst over the Semantic View
-- SEMANTIC.EV_REGISTRATIONS_SV (business data only, no OPS tables) + data_to_chart
-- for a chart in the answer (rendered by the Streamlit chat tab).
-- The Semantic View carries the SQL rules (semi-additive snapshots, proxies, utility
-- names); the agent instructions carry the answer rules (month used, caveats).
-- Charging stations: included only when the Semantic View has them (step 18 ran; see sql/10).
-- Role: EV_ENGINEER. Re-runnable.
-- Run through deploy.sql (Jinja template: values come from its config block).
-- =============================================================================
USE ROLE EV_ENGINEER;
USE SECONDARY ROLES NONE;
USE WAREHOUSE {{ warehouse }};

{% macro agent(charging) -%}
CREATE OR REPLACE AGENT EV_DEMO.SEMANTIC.EV_ASSISTANT
  COMMENT = 'Business assistant for the Washington State EV population (Gold layer via Semantic View).'
  PROFILE = '{"display_name": "EV Insights Assistant", "color": "green"}'
  FROM SPECIFICATION
  $$
  models:
    orchestration: auto

  orchestration:
    budget:
      seconds: 60
      tokens: 16000

  instructions:
    orchestration: >-
      Use the EV_Analyst tool for every question about electric vehicle registrations in
      Washington State: fleet size, BEV vs PHEV, makes, models, model years, counties,
      cities, legislative districts, electric utilities, CAFV eligibility, electric range
      and base MSRP{% if charging %}, and public charging stations (AFDC today: stations, charging
      ports, DC fast ports, networks, charger level, EVs per charger by county){% endif %}. If a
      question is outside this data (for example sales, prices paid,{% if not charging %} charging
      stations,{% endif %} population or non-EV vehicles), say the dataset does not contain
      it and offer the closest question the data can answer. After EV_Analyst returns a
      ranking, a comparison across counties, makes or models, or a trend across snapshots or
      model years with more than two rows, call data_to_chart to add one simple chart.
      Privacy: answer only with aggregated data (counts, shares, averages by group). Never
      return, list or look up individual vehicles or vehicle identifiers (DOL vehicle ID, VIN,
      license plate). If asked, say that individual vehicle records are not available in the
      AI assistant and offer the aggregated view (for example vehicles by model and ZIP code).
    response: >-
      Answer in the language of the question (Portuguese or English), in a short executive
      style: lead with the number or ranking, then at most three supporting bullets.
      Always state which snapshot month the numbers refer to (for example "February 2023
      snapshot"). Vehicle counts are monthly snapshots and are never added across months.
      When the answer uses price (base MSRP), say how many models and vehicles it is based
      on and that MSRP is known for only about 3% of the fleet, mostly 2016-2019 models, so
      it is not representative. When the answer uses model year as a proxy for
      year-over-year growth, or county / legislative district / census tract as a proxy
      for demographics, or the share within the EV fleet as "market share" or
      "adoption", say it is a proxy and why. For CAFV eligibility mention the share whose
      eligibility was not researched.{% if charging %} For charging stations say they are today's
      AFDC stations while EVs are the snapshot month, so EVs per charger is an approximation
      (higher = fewer chargers for the fleet).{% endif %} Do not invent numbers that are not in
      the tool result.
    sample_questions:
      - question: "What is the month-over-month growth in EV registrations?"
      - question: "Which regions have the highest EV adoption rates?"
      - question: "What is our market penetration by vehicle type (BEV vs PHEV)?"
      - question: "Compare Tesla vs other manufacturers in market share by region"
      - question: "What percentage of EVs are eligible for CAFV incentives?"
{%- if charging %}
      - question: "Which counties have the most EVs per charger?"
      - question: "Where are DC fast chargers most scarce relative to the EV fleet?"
{%- endif %}

  tools:
    - tool_spec:
        type: "cortex_analyst_text_to_sql"
        name: "EV_Analyst"
        description: >-
          Text-to-SQL over the Washington State DOL EV population (monthly snapshots,
          Jan-Feb 2023 and later months as they load): registered vehicles, BEV/PHEV,
          make, model, model year, county, city, legislative district, census tract,
          electric utility, CAFV eligibility, electric range and base MSRP{% if charging %};
          public charging stations today (AFDC): stations, ports, DC fast ports, network,
          charger level and EVs per charger by county{% endif %}.
    - tool_spec:
        type: "data_to_chart"
        name: "data_to_chart"
        description: >-
          Builds a chart from the EV_Analyst result when a visual helps: rankings
          (bar), month-over-month or model-year trends (line), BEV vs PHEV mix (bar).

  tool_resources:
    EV_Analyst:
      semantic_view: "EV_DEMO.SEMANTIC.EV_REGISTRATIONS_SV"
      execution_environment:
        type: "warehouse"
        warehouse: "{{ warehouse }}"
  $$
{%- endmacro %}

-- Variant with charging only when the Semantic View has the charging tables (sql/10)
BEGIN
  LET n NUMBER := (SELECT COUNT(*) FROM EV_DEMO.INFORMATION_SCHEMA.TABLES
                   WHERE table_schema = 'GOLD'
                     AND table_name IN ('V_CHARGING_COUNTY_SNAPSHOT', 'DIM_CHARGING_STATION'));
  IF (n = 2) THEN
    EXECUTE IMMEDIATE '{{ agent(true) | replace("'", "''") }}';
  ELSE
    EXECUTE IMMEDIATE '{{ agent(false) | replace("'", "''") }}';
  END IF;
END;

-- Business users chat through EV_ANALYST (USAGE on the agent + SELECT on the Semantic View, sql/10)
GRANT USAGE ON AGENT EV_DEMO.SEMANTIC.EV_ASSISTANT TO ROLE EV_ANALYST;

-- Check
SHOW AGENTS IN SCHEMA EV_DEMO.SEMANTIC;
