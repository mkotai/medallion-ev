--!jinja
-- =============================================================================
-- sql/03c_county_shapes.sql — GOLD.DIM_COUNTY_SHAPE: Washington county outlines
--   for the county map of the app (tab 2). Built once from the free Marketplace
--   listing "U.S. Census Block Group Metadata with Geometry" (listing GZTYZ7P39MY):
--   block groups unioned per county, simplified to ~500 m, stored as GeoJSON.
--   Manual prerequisite: Get the listing (database name = config census_db).
--   Without it the table is created empty and the app hides the map.
--   Idempotent: re-runs rebuild the same 39 rows.
-- Roles: ACCOUNTADMIN (imported privileges), then EV_ENGINEER (owner).
-- Run through deploy.sql (Jinja template: warehouse, census_db).
-- =============================================================================
USE ROLE ACCOUNTADMIN;
USE WAREHOUSE {{ warehouse }};

BEGIN
  SHOW DATABASES LIKE '{{ census_db }}';
  LET n INTEGER := (SELECT COUNT(*) FROM TABLE(RESULT_SCAN(LAST_QUERY_ID())));
  IF (n = 1) THEN
    GRANT IMPORTED PRIVILEGES ON DATABASE IDENTIFIER('{{ census_db }}') TO ROLE EV_ENGINEER;
  END IF;
END;

USE ROLE EV_ENGINEER;
USE SECONDARY ROLES NONE;

CREATE TABLE IF NOT EXISTS EV_DEMO.GOLD.DIM_COUNTY_SHAPE (
  COUNTY_FIPS STRING COMMENT '5-digit state + county FIPS (53xxx)',
  COUNTY      STRING COMMENT 'County name as in GOLD.DIM_GEOGRAPHY (join key of the app)',
  GEOJSON     STRING COMMENT 'Simplified county outline (GeoJSON, WGS84)',
  LON         FLOAT  COMMENT 'Centroid longitude (map label position)',
  LAT         FLOAT  COMMENT 'Centroid latitude (map label position)'
) COMMENT = 'Washington county outlines for the app map (source: Marketplace census block groups)';

BEGIN
  SHOW DATABASES LIKE '{{ census_db }}';
  LET n INTEGER := (SELECT COUNT(*) FROM TABLE(RESULT_SCAN(LAST_QUERY_ID())));
  IF (n = 1) THEN
    CREATE OR REPLACE TABLE EV_DEMO.GOLD.DIM_COUNTY_SHAPE
      COMMENT = 'Washington county outlines for the app map (source: Marketplace census block groups)'
    AS
    WITH shp AS (
      SELECT m.FIPS AS county_fips, ANY_VALUE(m.COUNTY) AS census_name,
             ST_SIMPLIFY(ST_UNION_AGG(g.GEOMETRY), 500) AS geom
      FROM {{ census_db }}.PUBLIC.BG_META_SHARE m
      JOIN {{ census_db }}.PUBLIC.BG_GEOMETRY_SHARE g USING (CENSUS_BLOCK_GROUP)
      WHERE m.STATE = 'WA'
      GROUP BY 1
    ),
    dim AS (
      SELECT DISTINCT STATE_FIPS || COUNTY_FIPS AS county_fips, COUNTY
      FROM EV_DEMO.GOLD.DIM_GEOGRAPHY WHERE IN_WA
    )
    -- Counties without EVs in Gold keep the census name (shown grey in the app)
    SELECT s.county_fips::STRING AS COUNTY_FIPS,
           COALESCE(d.COUNTY, INITCAP(REPLACE(s.census_name, ' COUNTY, WA', '')))::STRING AS COUNTY,
           ST_ASGEOJSON(s.geom)::STRING AS GEOJSON,
           ST_X(ST_CENTROID(s.geom))::FLOAT AS LON,
           ST_Y(ST_CENTROID(s.geom))::FLOAT AS LAT
    FROM shp s LEFT JOIN dim d USING (county_fips);
  END IF;
END;

-- CREATE OR REPLACE drops change tracking; the charging Gold DT (sql/18) reads this table.
ALTER TABLE EV_DEMO.GOLD.DIM_COUNTY_SHAPE SET CHANGE_TRACKING = TRUE;

SELECT COUNT(*) AS county_shapes FROM EV_DEMO.GOLD.DIM_COUNTY_SHAPE;
