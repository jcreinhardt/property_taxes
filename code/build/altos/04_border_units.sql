-- Altos rental listings within 35 miles of a state line -> units_altos.parquet and events_altos.parquet for the parcel-level
-- border event studies (text/notes/border_parcel_rd_design.md S7, S9). A unit = a listing linked across the 2018 unit-id break
-- (hash ids to 2018, UUIDs from 2018) through the address string: uid = md5(ZIP5 | normalised street address | normalised unit
-- name | bedrooms | baths), where the unit name is blanked when it is only a beds-baths descriptor ('2.0-2.5', '2-2'), a trailing
-- 'APT 3B' / '# 2259' of the street address becomes the unit name, type is NOT in the key (the 2018+ feed calls many houses
-- apartments: with type the 2017 -> 2019 link rate halves), and the
-- address drops punctuation and repeated blanks; a listing without a street address keeps its own unit_id ('U:' || unit_id).
-- Within the hash era the key reproduces unit_id (0.0% of ids with two addresses); 7.7% of UUID-era ids carry several address
-- strings, the modal one is used. Location = the unit's modal listing coordinate over all its unit-months (coordinates are
-- missing for 23-51% of listings in 2018-20, so a unit listed with coordinates in another year is still located); tract = the
-- 2019 cartographic tract of that coordinate (from 01); units never listed with coordinates are dropped (counted below).
-- Units are kept if the tract is in border_tracts35.csv (tracts within 35 mi of their own state's line, both sides, built from
-- data/built/geo/iv_tract_side_ownstate.rds). Events: one row per unit x year, log_rent = log of the unit-year median of the
-- unit-month median asking rents (200-20,000 $/month, filtered in 01), n_months, sh_coord (share of the year's months with
-- coordinates). Units: uid, lat, lon, st, fips, tract, type (apartment/house/other, modal), beds, baths (modal), sqft (median),
-- year_built (modal), lot = NULL, plus n_unit_ids, first_year, last_year, n_months, high, pair.
-- Inputs: ~/ptax_explore/border_units/altos_unit_key.parquet (04a: unit_id -> uid from one pass over the raw weekly files) and
-- ~/ptax_explore/altos/altos_unit_month.parquet (01). Run on Bouchet as a day batch job after 04a:
--   cd ~/ptax_explore && sbatch $(~/ptax_explore/jobsize.sh 04:00:00) --job-name=altos_border --time=04:00:00 run_sql.sbatch border_units/04_border_units.sql
-- 1% tests (1% of ZIPs, so both ids of a unit are sampled; stage 1 and 2 in one file): border_units/altos_04_test4.sql.
SET preserve_insertion_order = false;
SET temp_directory = '/nfs/roberts/scratch/pi_csl53/jr2728/duckdb_tmp';
USE memory;
CREATE OR REPLACE TABLE bt AS SELECT tract, st, ab, pair, high::INT high FROM read_csv('/home/jr2728/ptax_explore/geo/border_tracts35.csv', all_varchar = true);
CREATE OR REPLACE TABLE uk AS SELECT unit_id, uid FROM read_parquet('/home/jr2728/ptax_explore/border_units/altos_unit_key.parquet');
-- 2. unit-months with the linked uid
CREATE OR REPLACE TABLE umu AS
SELECT coalesce(k.uid, 'U:' || u.unit_id) uid, u.unit_id, u.y, u.m, u.price, u.lat, u.lon, u.tract, u.type, u.beds, u.baths, u.sqft, u.built, u.zip
FROM read_parquet('/home/jr2728/ptax_explore/altos/altos_unit_month.parquet') u LEFT JOIN uk k USING (unit_id);
DROP TABLE uk;
-- relisting two years later: by raw unit_id vs by linked uid (the 2017 -> 2019 line is the cross-break link)
WITH iy AS (SELECT DISTINCT unit_id, y FROM umu), uy AS (SELECT DISTINCT uid, y FROM umu),
     i2 AS (SELECT a.y, count(*) n, count(b.unit_id) re2 FROM iy a LEFT JOIN iy b ON b.unit_id = a.unit_id AND b.y = a.y + 2 GROUP BY a.y),
     u2 AS (SELECT a.y, count(*) n, count(b.uid) re2 FROM uy a LEFT JOIN uy b ON b.uid = a.uid AND b.y = a.y + 2 GROUP BY a.y)
SELECT i2.y, i2.n ids, round(i2.re2 / i2.n, 3) p_relist2_id, u2.n uids, round(u2.re2 / u2.n, 3) p_relist2_uid FROM i2 JOIN u2 USING (y) ORDER BY y;
-- 3. modal coordinate per uid, its tract; coverage by year
CREATE OR REPLACE TABLE uloc AS
SELECT uid, lat, lon, tract, n FROM (SELECT uid, lat, lon, any_value(tract) tract, count(*) n, row_number() OVER (PARTITION BY uid ORDER BY count(*) DESC, lat, lon) rn
  FROM umu WHERE lat IS NOT NULL AND lon IS NOT NULL GROUP BY uid, lat, lon) WHERE rn = 1;
CREATE OR REPLACE TABLE ly AS
SELECT u.uid, u.y, bool_or(u.lat IS NOT NULL) own_coord, any_value(l.lat IS NOT NULL) has_loc, any_value(b.high) high, any_value(b.st) st
FROM umu u LEFT JOIN uloc l USING (uid) LEFT JOIN bt b ON b.tract = l.tract GROUP BY u.uid, u.y;
COPY (SELECT y, count(*) listing_years, round(avg(own_coord::INT), 4) sh_own_coord, round(avg(has_loc::INT), 4) sh_located, count(high) border_ly,
             round(avg(own_coord::INT) FILTER (WHERE high IS NOT NULL), 4) sh_own_coord_border,
             count(*) FILTER (WHERE high = 0) border_low, count(*) FILTER (WHERE high = 1) border_high FROM ly GROUP BY y ORDER BY y)
TO '/home/jr2728/ptax_explore/border_units/altos_coverage_year.csv' (HEADER);
SELECT * FROM read_csv('/home/jr2728/ptax_explore/border_units/altos_coverage_year.csv') ORDER BY y;
-- 4. units and events in border tracts
CREATE OR REPLACE TABLE units AS
SELECT u.uid, l.lat, l.lon, b.st, left(l.tract, 5) fips, l.tract, mode(u.type) type, mode(u.beds) beds, mode(u.baths) baths, median(u.sqft) sqft, mode(u.built) year_built, NULL::DOUBLE lot,
       count(DISTINCT u.unit_id) n_unit_ids, min(u.y) first_year, max(u.y) last_year, count(*) n_months, b.high, b.pair
FROM umu u JOIN uloc l USING (uid) JOIN bt b ON b.tract = l.tract GROUP BY ALL;
CREATE OR REPLACE TABLE events AS
SELECT u.uid, u.y "year", ln(median(u.price)) log_rent, count(*) n_months, round(avg((u.lat IS NOT NULL)::INT), 3) sh_coord
FROM umu u JOIN units s USING (uid) GROUP BY u.uid, u.y;
COPY units TO '/home/jr2728/ptax_explore/border_units/units_altos.parquet.tmp' (FORMAT PARQUET, COMPRESSION ZSTD);
COPY events TO '/home/jr2728/ptax_explore/border_units/events_altos.parquet.tmp' (FORMAT PARQUET, COMPRESSION ZSTD);
SELECT count(*) units, count(DISTINCT tract) tracts, round(avg(n_unit_ids), 3) ids_per_unit, round(avg((n_unit_ids > 1)::INT), 4) sh_multi_id FROM units;
SELECT "year", count(*) events, round(avg(log_rent), 3) mlr, round(avg(sh_coord), 3) sh_coord, round(avg(n_months), 2) mean_months FROM events GROUP BY 1 ORDER BY 1;
SELECT high, count(*) units, count(DISTINCT st) states FROM units GROUP BY 1 ORDER BY 1;
SELECT e."year", u.high, u.st, count(*) events FROM events e JOIN units u USING (uid) GROUP BY ALL ORDER BY 1, 2, 3;
SELECT 'done' AS status;
