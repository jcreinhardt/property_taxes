-- Data Axle addresses within 35 miles of a state line -> units_dataaxle.parquet for the parcel-level border event studies
-- (text/notes/border_parcel_rd_design.md S8-S9). One row per good residential street address (address_type 'S', house number and
-- street name filled, location_type not retirement/nursing): uid = hash of (ZIP5, house number, pre-dir, street name, suffix,
-- post-dir, unit number) as a string; lat/lon = the modal coordinate over the annual files, NULL if the address's coordinates
-- ever span more than 500 m (bounding-box diagonal); tract = modal 2010 tract (ge_census_state || ge_als_county || ge_als_tract);
-- ind_hh_turnover_<t> = 1 if the primary family_id in file t differs from the primary family_id at the same address in file t-1,
-- 0 if the same, NULL if the address is absent from either file or has 0 or 2+ primary families in one of them.
-- Files: annual files 2012-2021 and 2023 from cl.dataaxle_annual; 2022 from the quarterly rebuild
-- ~/ptax_explore/samples/da_annual_2022_from_quarters/ (the table's 2022 is truncated). Cut-off months (dataaxle skill):
-- 2012-03 2013-03 2014-03 2015-04 2016-06 2017-05 2018-07 2019-06 2020-06 2021-06 2022-07 2023-06, so ind_hh_turnover_2018 spans 14
-- months and 2019 only 11. Covariates (type, beds, ...) are NULL. Extras: n_years, first_year, last_year, location_type (modal),
-- span_m, high, pair (from border_tracts35.csv = tracts within 35 mi of their own state's line, both sides, built from
-- data/built/geo/iv_tract_side_ownstate.rds).
-- Run on Bouchet (day batch, scans each annual file once, restricted to the border counties, per-year parquet in
-- ~/ptax_explore/border_units/da_ay_YYYY.parquet — 35 GB, moved to /nfs/roberts/scratch/pi_csl53/jr2728/border_units/ afterwards
-- because of the 126 GB home quota —, then the address-level assembly; 2026-11-03: job 31838439, 16c/320G, 7 min, 335 GB RSS):
--   cd ~/ptax_explore && sbatch $(~/ptax_explore/jobsize.sh 12:00:00) --job-name=da_border --time=12:00:00 run_sql.sbatch border_units/n_border_addresses.sql
-- 1% test (da_bld1pct.parquet): border_units/da_n_test.sql (same definitions). Nothing is written under /nfs/roberts/pi/.
SET preserve_insertion_order = false;
SET temp_directory = '/nfs/roberts/scratch/pi_csl53/jr2728/duckdb_tmp';
USE memory;
CREATE OR REPLACE TABLE bt AS SELECT tract, st, ab, pair, high::INT high FROM read_csv('/home/jr2728/ptax_explore/geo/border_tracts35.csv', all_varchar = true);
CREATE OR REPLACE TABLE bc AS SELECT DISTINCT left(tract, 2)::USMALLINT st, substr(tract, 3, 3)::USMALLINT cty FROM bt;
CREATE OR REPLACE MACRO nz(x) AS upper(coalesce(trim(x), ''));
-- 2012
CREATE OR REPLACE TABLE ay AS
SELECT uid, min(family_id) FILTER (WHERE prim) fid, count(DISTINCT family_id) FILTER (WHERE prim) np, count(*) nfam,
       mode(lt) lt, mode(lat) lat, mode(lon) lon, min(lat) lat0, max(lat) lat1, min(lon) lon0, max(lon) lon1, mode(tract) tract, bool_or(has_dpbc) has_dpbc
FROM (SELECT hash(lpad(zip::VARCHAR, 5, '0'), nz(house_num), nz(street_pre_dir), nz(street_name), nz(street_suffix), nz(street_post_dir), nz(unit_num)) uid,
             family_id, coalesce(primary_family_ind, false) prim, location_type lt,
             nullif(ge_latitude_2010, 0) lat, nullif(ge_longitude_2010, 0) lon,
             CASE WHEN ge_als_census_tract_2010 IS NOT NULL THEN lpad(ge_census_state_2010::VARCHAR, 2, '0') || lpad(ge_als_county_code_2010::VARCHAR, 3, '0') || lpad(ge_als_census_tract_2010::VARCHAR, 6, '0') END tract,
             dpbc IS NOT NULL has_dpbc
      FROM cl.dataaxle_annual
      WHERE record_year = 2012 AND address_type = 'S' AND nz(house_num) <> '' AND nz(street_name) <> '' AND zip IS NOT NULL
        AND coalesce(location_type, 'U') NOT IN ('R', 'N')
        AND (ge_census_state_2010, ge_als_county_code_2010) IN (SELECT (st, cty) FROM bc))
GROUP BY uid;
COPY (SELECT 2012::INT y, * FROM ay) TO '/home/jr2728/ptax_explore/border_units/da_ay_2012.parquet' (FORMAT PARQUET, COMPRESSION ZSTD);
SELECT 2012 y, count(*) addr_years, round(avg((np = 1)::INT), 4) sh_one_prim, round(avg((np = 0)::INT), 4) sh_no_prim, round(avg((np > 1)::INT), 4) sh_multi_prim,
       round(avg((tract IS NOT NULL)::INT), 4) sh_tract, round(avg(has_dpbc::INT), 4) sh_dpbc, round(avg((lat IS NOT NULL)::INT), 4) sh_coord FROM ay;
-- 2013
CREATE OR REPLACE TABLE ay AS
SELECT uid, min(family_id) FILTER (WHERE prim) fid, count(DISTINCT family_id) FILTER (WHERE prim) np, count(*) nfam,
       mode(lt) lt, mode(lat) lat, mode(lon) lon, min(lat) lat0, max(lat) lat1, min(lon) lon0, max(lon) lon1, mode(tract) tract, bool_or(has_dpbc) has_dpbc
FROM (SELECT hash(lpad(zip::VARCHAR, 5, '0'), nz(house_num), nz(street_pre_dir), nz(street_name), nz(street_suffix), nz(street_post_dir), nz(unit_num)) uid,
             family_id, coalesce(primary_family_ind, false) prim, location_type lt,
             nullif(ge_latitude_2010, 0) lat, nullif(ge_longitude_2010, 0) lon,
             CASE WHEN ge_als_census_tract_2010 IS NOT NULL THEN lpad(ge_census_state_2010::VARCHAR, 2, '0') || lpad(ge_als_county_code_2010::VARCHAR, 3, '0') || lpad(ge_als_census_tract_2010::VARCHAR, 6, '0') END tract,
             dpbc IS NOT NULL has_dpbc
      FROM cl.dataaxle_annual
      WHERE record_year = 2013 AND address_type = 'S' AND nz(house_num) <> '' AND nz(street_name) <> '' AND zip IS NOT NULL
        AND coalesce(location_type, 'U') NOT IN ('R', 'N')
        AND (ge_census_state_2010, ge_als_county_code_2010) IN (SELECT (st, cty) FROM bc))
GROUP BY uid;
COPY (SELECT 2013::INT y, * FROM ay) TO '/home/jr2728/ptax_explore/border_units/da_ay_2013.parquet' (FORMAT PARQUET, COMPRESSION ZSTD);
SELECT 2013 y, count(*) addr_years, round(avg((np = 1)::INT), 4) sh_one_prim, round(avg((np = 0)::INT), 4) sh_no_prim, round(avg((np > 1)::INT), 4) sh_multi_prim,
       round(avg((tract IS NOT NULL)::INT), 4) sh_tract, round(avg(has_dpbc::INT), 4) sh_dpbc, round(avg((lat IS NOT NULL)::INT), 4) sh_coord FROM ay;
-- 2014
CREATE OR REPLACE TABLE ay AS
SELECT uid, min(family_id) FILTER (WHERE prim) fid, count(DISTINCT family_id) FILTER (WHERE prim) np, count(*) nfam,
       mode(lt) lt, mode(lat) lat, mode(lon) lon, min(lat) lat0, max(lat) lat1, min(lon) lon0, max(lon) lon1, mode(tract) tract, bool_or(has_dpbc) has_dpbc
FROM (SELECT hash(lpad(zip::VARCHAR, 5, '0'), nz(house_num), nz(street_pre_dir), nz(street_name), nz(street_suffix), nz(street_post_dir), nz(unit_num)) uid,
             family_id, coalesce(primary_family_ind, false) prim, location_type lt,
             nullif(ge_latitude_2010, 0) lat, nullif(ge_longitude_2010, 0) lon,
             CASE WHEN ge_als_census_tract_2010 IS NOT NULL THEN lpad(ge_census_state_2010::VARCHAR, 2, '0') || lpad(ge_als_county_code_2010::VARCHAR, 3, '0') || lpad(ge_als_census_tract_2010::VARCHAR, 6, '0') END tract,
             dpbc IS NOT NULL has_dpbc
      FROM cl.dataaxle_annual
      WHERE record_year = 2014 AND address_type = 'S' AND nz(house_num) <> '' AND nz(street_name) <> '' AND zip IS NOT NULL
        AND coalesce(location_type, 'U') NOT IN ('R', 'N')
        AND (ge_census_state_2010, ge_als_county_code_2010) IN (SELECT (st, cty) FROM bc))
GROUP BY uid;
COPY (SELECT 2014::INT y, * FROM ay) TO '/home/jr2728/ptax_explore/border_units/da_ay_2014.parquet' (FORMAT PARQUET, COMPRESSION ZSTD);
SELECT 2014 y, count(*) addr_years, round(avg((np = 1)::INT), 4) sh_one_prim, round(avg((np = 0)::INT), 4) sh_no_prim, round(avg((np > 1)::INT), 4) sh_multi_prim,
       round(avg((tract IS NOT NULL)::INT), 4) sh_tract, round(avg(has_dpbc::INT), 4) sh_dpbc, round(avg((lat IS NOT NULL)::INT), 4) sh_coord FROM ay;
-- 2015
CREATE OR REPLACE TABLE ay AS
SELECT uid, min(family_id) FILTER (WHERE prim) fid, count(DISTINCT family_id) FILTER (WHERE prim) np, count(*) nfam,
       mode(lt) lt, mode(lat) lat, mode(lon) lon, min(lat) lat0, max(lat) lat1, min(lon) lon0, max(lon) lon1, mode(tract) tract, bool_or(has_dpbc) has_dpbc
FROM (SELECT hash(lpad(zip::VARCHAR, 5, '0'), nz(house_num), nz(street_pre_dir), nz(street_name), nz(street_suffix), nz(street_post_dir), nz(unit_num)) uid,
             family_id, coalesce(primary_family_ind, false) prim, location_type lt,
             nullif(ge_latitude_2010, 0) lat, nullif(ge_longitude_2010, 0) lon,
             CASE WHEN ge_als_census_tract_2010 IS NOT NULL THEN lpad(ge_census_state_2010::VARCHAR, 2, '0') || lpad(ge_als_county_code_2010::VARCHAR, 3, '0') || lpad(ge_als_census_tract_2010::VARCHAR, 6, '0') END tract,
             dpbc IS NOT NULL has_dpbc
      FROM cl.dataaxle_annual
      WHERE record_year = 2015 AND address_type = 'S' AND nz(house_num) <> '' AND nz(street_name) <> '' AND zip IS NOT NULL
        AND coalesce(location_type, 'U') NOT IN ('R', 'N')
        AND (ge_census_state_2010, ge_als_county_code_2010) IN (SELECT (st, cty) FROM bc))
GROUP BY uid;
COPY (SELECT 2015::INT y, * FROM ay) TO '/home/jr2728/ptax_explore/border_units/da_ay_2015.parquet' (FORMAT PARQUET, COMPRESSION ZSTD);
SELECT 2015 y, count(*) addr_years, round(avg((np = 1)::INT), 4) sh_one_prim, round(avg((np = 0)::INT), 4) sh_no_prim, round(avg((np > 1)::INT), 4) sh_multi_prim,
       round(avg((tract IS NOT NULL)::INT), 4) sh_tract, round(avg(has_dpbc::INT), 4) sh_dpbc, round(avg((lat IS NOT NULL)::INT), 4) sh_coord FROM ay;
-- 2016
CREATE OR REPLACE TABLE ay AS
SELECT uid, min(family_id) FILTER (WHERE prim) fid, count(DISTINCT family_id) FILTER (WHERE prim) np, count(*) nfam,
       mode(lt) lt, mode(lat) lat, mode(lon) lon, min(lat) lat0, max(lat) lat1, min(lon) lon0, max(lon) lon1, mode(tract) tract, bool_or(has_dpbc) has_dpbc
FROM (SELECT hash(lpad(zip::VARCHAR, 5, '0'), nz(house_num), nz(street_pre_dir), nz(street_name), nz(street_suffix), nz(street_post_dir), nz(unit_num)) uid,
             family_id, coalesce(primary_family_ind, false) prim, location_type lt,
             nullif(ge_latitude_2010, 0) lat, nullif(ge_longitude_2010, 0) lon,
             CASE WHEN ge_als_census_tract_2010 IS NOT NULL THEN lpad(ge_census_state_2010::VARCHAR, 2, '0') || lpad(ge_als_county_code_2010::VARCHAR, 3, '0') || lpad(ge_als_census_tract_2010::VARCHAR, 6, '0') END tract,
             dpbc IS NOT NULL has_dpbc
      FROM cl.dataaxle_annual
      WHERE record_year = 2016 AND address_type = 'S' AND nz(house_num) <> '' AND nz(street_name) <> '' AND zip IS NOT NULL
        AND coalesce(location_type, 'U') NOT IN ('R', 'N')
        AND (ge_census_state_2010, ge_als_county_code_2010) IN (SELECT (st, cty) FROM bc))
GROUP BY uid;
COPY (SELECT 2016::INT y, * FROM ay) TO '/home/jr2728/ptax_explore/border_units/da_ay_2016.parquet' (FORMAT PARQUET, COMPRESSION ZSTD);
SELECT 2016 y, count(*) addr_years, round(avg((np = 1)::INT), 4) sh_one_prim, round(avg((np = 0)::INT), 4) sh_no_prim, round(avg((np > 1)::INT), 4) sh_multi_prim,
       round(avg((tract IS NOT NULL)::INT), 4) sh_tract, round(avg(has_dpbc::INT), 4) sh_dpbc, round(avg((lat IS NOT NULL)::INT), 4) sh_coord FROM ay;
-- 2017
CREATE OR REPLACE TABLE ay AS
SELECT uid, min(family_id) FILTER (WHERE prim) fid, count(DISTINCT family_id) FILTER (WHERE prim) np, count(*) nfam,
       mode(lt) lt, mode(lat) lat, mode(lon) lon, min(lat) lat0, max(lat) lat1, min(lon) lon0, max(lon) lon1, mode(tract) tract, bool_or(has_dpbc) has_dpbc
FROM (SELECT hash(lpad(zip::VARCHAR, 5, '0'), nz(house_num), nz(street_pre_dir), nz(street_name), nz(street_suffix), nz(street_post_dir), nz(unit_num)) uid,
             family_id, coalesce(primary_family_ind, false) prim, location_type lt,
             nullif(ge_latitude_2010, 0) lat, nullif(ge_longitude_2010, 0) lon,
             CASE WHEN ge_als_census_tract_2010 IS NOT NULL THEN lpad(ge_census_state_2010::VARCHAR, 2, '0') || lpad(ge_als_county_code_2010::VARCHAR, 3, '0') || lpad(ge_als_census_tract_2010::VARCHAR, 6, '0') END tract,
             dpbc IS NOT NULL has_dpbc
      FROM cl.dataaxle_annual
      WHERE record_year = 2017 AND address_type = 'S' AND nz(house_num) <> '' AND nz(street_name) <> '' AND zip IS NOT NULL
        AND coalesce(location_type, 'U') NOT IN ('R', 'N')
        AND (ge_census_state_2010, ge_als_county_code_2010) IN (SELECT (st, cty) FROM bc))
GROUP BY uid;
COPY (SELECT 2017::INT y, * FROM ay) TO '/home/jr2728/ptax_explore/border_units/da_ay_2017.parquet' (FORMAT PARQUET, COMPRESSION ZSTD);
SELECT 2017 y, count(*) addr_years, round(avg((np = 1)::INT), 4) sh_one_prim, round(avg((np = 0)::INT), 4) sh_no_prim, round(avg((np > 1)::INT), 4) sh_multi_prim,
       round(avg((tract IS NOT NULL)::INT), 4) sh_tract, round(avg(has_dpbc::INT), 4) sh_dpbc, round(avg((lat IS NOT NULL)::INT), 4) sh_coord FROM ay;
-- 2018
CREATE OR REPLACE TABLE ay AS
SELECT uid, min(family_id) FILTER (WHERE prim) fid, count(DISTINCT family_id) FILTER (WHERE prim) np, count(*) nfam,
       mode(lt) lt, mode(lat) lat, mode(lon) lon, min(lat) lat0, max(lat) lat1, min(lon) lon0, max(lon) lon1, mode(tract) tract, bool_or(has_dpbc) has_dpbc
FROM (SELECT hash(lpad(zip::VARCHAR, 5, '0'), nz(house_num), nz(street_pre_dir), nz(street_name), nz(street_suffix), nz(street_post_dir), nz(unit_num)) uid,
             family_id, coalesce(primary_family_ind, false) prim, location_type lt,
             nullif(ge_latitude_2010, 0) lat, nullif(ge_longitude_2010, 0) lon,
             CASE WHEN ge_als_census_tract_2010 IS NOT NULL THEN lpad(ge_census_state_2010::VARCHAR, 2, '0') || lpad(ge_als_county_code_2010::VARCHAR, 3, '0') || lpad(ge_als_census_tract_2010::VARCHAR, 6, '0') END tract,
             dpbc IS NOT NULL has_dpbc
      FROM cl.dataaxle_annual
      WHERE record_year = 2018 AND address_type = 'S' AND nz(house_num) <> '' AND nz(street_name) <> '' AND zip IS NOT NULL
        AND coalesce(location_type, 'U') NOT IN ('R', 'N')
        AND (ge_census_state_2010, ge_als_county_code_2010) IN (SELECT (st, cty) FROM bc))
GROUP BY uid;
COPY (SELECT 2018::INT y, * FROM ay) TO '/home/jr2728/ptax_explore/border_units/da_ay_2018.parquet' (FORMAT PARQUET, COMPRESSION ZSTD);
SELECT 2018 y, count(*) addr_years, round(avg((np = 1)::INT), 4) sh_one_prim, round(avg((np = 0)::INT), 4) sh_no_prim, round(avg((np > 1)::INT), 4) sh_multi_prim,
       round(avg((tract IS NOT NULL)::INT), 4) sh_tract, round(avg(has_dpbc::INT), 4) sh_dpbc, round(avg((lat IS NOT NULL)::INT), 4) sh_coord FROM ay;
-- 2019
CREATE OR REPLACE TABLE ay AS
SELECT uid, min(family_id) FILTER (WHERE prim) fid, count(DISTINCT family_id) FILTER (WHERE prim) np, count(*) nfam,
       mode(lt) lt, mode(lat) lat, mode(lon) lon, min(lat) lat0, max(lat) lat1, min(lon) lon0, max(lon) lon1, mode(tract) tract, bool_or(has_dpbc) has_dpbc
FROM (SELECT hash(lpad(zip::VARCHAR, 5, '0'), nz(house_num), nz(street_pre_dir), nz(street_name), nz(street_suffix), nz(street_post_dir), nz(unit_num)) uid,
             family_id, coalesce(primary_family_ind, false) prim, location_type lt,
             nullif(ge_latitude_2010, 0) lat, nullif(ge_longitude_2010, 0) lon,
             CASE WHEN ge_als_census_tract_2010 IS NOT NULL THEN lpad(ge_census_state_2010::VARCHAR, 2, '0') || lpad(ge_als_county_code_2010::VARCHAR, 3, '0') || lpad(ge_als_census_tract_2010::VARCHAR, 6, '0') END tract,
             dpbc IS NOT NULL has_dpbc
      FROM cl.dataaxle_annual
      WHERE record_year = 2019 AND address_type = 'S' AND nz(house_num) <> '' AND nz(street_name) <> '' AND zip IS NOT NULL
        AND coalesce(location_type, 'U') NOT IN ('R', 'N')
        AND (ge_census_state_2010, ge_als_county_code_2010) IN (SELECT (st, cty) FROM bc))
GROUP BY uid;
COPY (SELECT 2019::INT y, * FROM ay) TO '/home/jr2728/ptax_explore/border_units/da_ay_2019.parquet' (FORMAT PARQUET, COMPRESSION ZSTD);
SELECT 2019 y, count(*) addr_years, round(avg((np = 1)::INT), 4) sh_one_prim, round(avg((np = 0)::INT), 4) sh_no_prim, round(avg((np > 1)::INT), 4) sh_multi_prim,
       round(avg((tract IS NOT NULL)::INT), 4) sh_tract, round(avg(has_dpbc::INT), 4) sh_dpbc, round(avg((lat IS NOT NULL)::INT), 4) sh_coord FROM ay;
-- 2020
CREATE OR REPLACE TABLE ay AS
SELECT uid, min(family_id) FILTER (WHERE prim) fid, count(DISTINCT family_id) FILTER (WHERE prim) np, count(*) nfam,
       mode(lt) lt, mode(lat) lat, mode(lon) lon, min(lat) lat0, max(lat) lat1, min(lon) lon0, max(lon) lon1, mode(tract) tract, bool_or(has_dpbc) has_dpbc
FROM (SELECT hash(lpad(zip::VARCHAR, 5, '0'), nz(house_num), nz(street_pre_dir), nz(street_name), nz(street_suffix), nz(street_post_dir), nz(unit_num)) uid,
             family_id, coalesce(primary_family_ind, false) prim, location_type lt,
             nullif(ge_latitude_2010, 0) lat, nullif(ge_longitude_2010, 0) lon,
             CASE WHEN ge_als_census_tract_2010 IS NOT NULL THEN lpad(ge_census_state_2010::VARCHAR, 2, '0') || lpad(ge_als_county_code_2010::VARCHAR, 3, '0') || lpad(ge_als_census_tract_2010::VARCHAR, 6, '0') END tract,
             dpbc IS NOT NULL has_dpbc
      FROM cl.dataaxle_annual
      WHERE record_year = 2020 AND address_type = 'S' AND nz(house_num) <> '' AND nz(street_name) <> '' AND zip IS NOT NULL
        AND coalesce(location_type, 'U') NOT IN ('R', 'N')
        AND (ge_census_state_2010, ge_als_county_code_2010) IN (SELECT (st, cty) FROM bc))
GROUP BY uid;
COPY (SELECT 2020::INT y, * FROM ay) TO '/home/jr2728/ptax_explore/border_units/da_ay_2020.parquet' (FORMAT PARQUET, COMPRESSION ZSTD);
SELECT 2020 y, count(*) addr_years, round(avg((np = 1)::INT), 4) sh_one_prim, round(avg((np = 0)::INT), 4) sh_no_prim, round(avg((np > 1)::INT), 4) sh_multi_prim,
       round(avg((tract IS NOT NULL)::INT), 4) sh_tract, round(avg(has_dpbc::INT), 4) sh_dpbc, round(avg((lat IS NOT NULL)::INT), 4) sh_coord FROM ay;
-- 2021
CREATE OR REPLACE TABLE ay AS
SELECT uid, min(family_id) FILTER (WHERE prim) fid, count(DISTINCT family_id) FILTER (WHERE prim) np, count(*) nfam,
       mode(lt) lt, mode(lat) lat, mode(lon) lon, min(lat) lat0, max(lat) lat1, min(lon) lon0, max(lon) lon1, mode(tract) tract, bool_or(has_dpbc) has_dpbc
FROM (SELECT hash(lpad(zip::VARCHAR, 5, '0'), nz(house_num), nz(street_pre_dir), nz(street_name), nz(street_suffix), nz(street_post_dir), nz(unit_num)) uid,
             family_id, coalesce(primary_family_ind, false) prim, location_type lt,
             nullif(ge_latitude_2010, 0) lat, nullif(ge_longitude_2010, 0) lon,
             CASE WHEN ge_als_census_tract_2010 IS NOT NULL THEN lpad(ge_census_state_2010::VARCHAR, 2, '0') || lpad(ge_als_county_code_2010::VARCHAR, 3, '0') || lpad(ge_als_census_tract_2010::VARCHAR, 6, '0') END tract,
             dpbc IS NOT NULL has_dpbc
      FROM cl.dataaxle_annual
      WHERE record_year = 2021 AND address_type = 'S' AND nz(house_num) <> '' AND nz(street_name) <> '' AND zip IS NOT NULL
        AND coalesce(location_type, 'U') NOT IN ('R', 'N')
        AND (ge_census_state_2010, ge_als_county_code_2010) IN (SELECT (st, cty) FROM bc))
GROUP BY uid;
COPY (SELECT 2021::INT y, * FROM ay) TO '/home/jr2728/ptax_explore/border_units/da_ay_2021.parquet' (FORMAT PARQUET, COMPRESSION ZSTD);
SELECT 2021 y, count(*) addr_years, round(avg((np = 1)::INT), 4) sh_one_prim, round(avg((np = 0)::INT), 4) sh_no_prim, round(avg((np > 1)::INT), 4) sh_multi_prim,
       round(avg((tract IS NOT NULL)::INT), 4) sh_tract, round(avg(has_dpbc::INT), 4) sh_dpbc, round(avg((lat IS NOT NULL)::INT), 4) sh_coord FROM ay;
-- 2022
CREATE OR REPLACE TABLE ay AS
SELECT uid, min(family_id) FILTER (WHERE prim) fid, count(DISTINCT family_id) FILTER (WHERE prim) np, count(*) nfam,
       mode(lt) lt, mode(lat) lat, mode(lon) lon, min(lat) lat0, max(lat) lat1, min(lon) lon0, max(lon) lon1, mode(tract) tract, bool_or(has_dpbc) has_dpbc
FROM (SELECT hash(lpad(zip::VARCHAR, 5, '0'), nz(house_num), nz(street_pre_dir), nz(street_name), nz(street_suffix), nz(street_post_dir), nz(unit_num)) uid,
             family_id, coalesce(primary_family_ind, false) prim, location_type lt,
             nullif(ge_latitude_2010, 0) lat, nullif(ge_longitude_2010, 0) lon,
             CASE WHEN ge_als_census_tract_2010 IS NOT NULL THEN lpad(ge_census_state_2010::VARCHAR, 2, '0') || lpad(ge_als_county_code_2010::VARCHAR, 3, '0') || lpad(ge_als_census_tract_2010::VARCHAR, 6, '0') END tract,
             dpbc IS NOT NULL has_dpbc
      FROM read_parquet('/home/jr2728/ptax_explore/samples/da_annual_2022_from_quarters/state=*/*.parquet', hive_partitioning = false)
      WHERE record_year = 2022 AND address_type = 'S' AND nz(house_num) <> '' AND nz(street_name) <> '' AND zip IS NOT NULL
        AND coalesce(location_type, 'U') NOT IN ('R', 'N')
        AND (ge_census_state_2010, ge_als_county_code_2010) IN (SELECT (st, cty) FROM bc))
GROUP BY uid;
COPY (SELECT 2022::INT y, * FROM ay) TO '/home/jr2728/ptax_explore/border_units/da_ay_2022.parquet' (FORMAT PARQUET, COMPRESSION ZSTD);
SELECT 2022 y, count(*) addr_years, round(avg((np = 1)::INT), 4) sh_one_prim, round(avg((np = 0)::INT), 4) sh_no_prim, round(avg((np > 1)::INT), 4) sh_multi_prim,
       round(avg((tract IS NOT NULL)::INT), 4) sh_tract, round(avg(has_dpbc::INT), 4) sh_dpbc, round(avg((lat IS NOT NULL)::INT), 4) sh_coord FROM ay;
-- 2023
CREATE OR REPLACE TABLE ay AS
SELECT uid, min(family_id) FILTER (WHERE prim) fid, count(DISTINCT family_id) FILTER (WHERE prim) np, count(*) nfam,
       mode(lt) lt, mode(lat) lat, mode(lon) lon, min(lat) lat0, max(lat) lat1, min(lon) lon0, max(lon) lon1, mode(tract) tract, bool_or(has_dpbc) has_dpbc
FROM (SELECT hash(lpad(zip::VARCHAR, 5, '0'), nz(house_num), nz(street_pre_dir), nz(street_name), nz(street_suffix), nz(street_post_dir), nz(unit_num)) uid,
             family_id, coalesce(primary_family_ind, false) prim, location_type lt,
             nullif(ge_latitude_2010, 0) lat, nullif(ge_longitude_2010, 0) lon,
             CASE WHEN ge_als_census_tract_2010 IS NOT NULL THEN lpad(ge_census_state_2010::VARCHAR, 2, '0') || lpad(ge_als_county_code_2010::VARCHAR, 3, '0') || lpad(ge_als_census_tract_2010::VARCHAR, 6, '0') END tract,
             dpbc IS NOT NULL has_dpbc
      FROM cl.dataaxle_annual
      WHERE record_year = 2023 AND address_type = 'S' AND nz(house_num) <> '' AND nz(street_name) <> '' AND zip IS NOT NULL
        AND coalesce(location_type, 'U') NOT IN ('R', 'N')
        AND (ge_census_state_2010, ge_als_county_code_2010) IN (SELECT (st, cty) FROM bc))
GROUP BY uid;
COPY (SELECT 2023::INT y, * FROM ay) TO '/home/jr2728/ptax_explore/border_units/da_ay_2023.parquet' (FORMAT PARQUET, COMPRESSION ZSTD);
SELECT 2023 y, count(*) addr_years, round(avg((np = 1)::INT), 4) sh_one_prim, round(avg((np = 0)::INT), 4) sh_no_prim, round(avg((np > 1)::INT), 4) sh_multi_prim,
       round(avg((tract IS NOT NULL)::INT), 4) sh_tract, round(avg(has_dpbc::INT), 4) sh_dpbc, round(avg((lat IS NOT NULL)::INT), 4) sh_coord FROM ay;
DROP TABLE ay;
-- address level over all files
CREATE OR REPLACE TABLE ay AS SELECT * FROM read_parquet('/home/jr2728/ptax_explore/border_units/da_ay_*.parquet');
CREATE OR REPLACE TABLE addr AS
SELECT uid, count(*) n_years, min(y) y0, max(y) y1, mode(tract) tract, mode(lat) lat, mode(lon) lon, count(DISTINCT tract) n_tracts,
       sqrt(pow((max(lat1) - min(lat0)) * 111195, 2) + pow((max(lon1) - min(lon0)) * 111195 * cos(radians(avg(lat))), 2)) span_m,
       mode(lt) lt, avg((np > 1)::INT) sh_multi_prim
FROM ay GROUP BY uid;
SELECT 'all addresses in border counties' what, count(*) n, round(avg((span_m > 500)::INT), 4) sh_span_gt500, round(avg((span_m > 100)::INT), 4) sh_span_gt100,
       round(avg((n_tracts > 1)::INT), 4) sh_multi_tract, round(avg((tract IS NULL)::INT), 4) sh_no_tract, round(avg(n_years), 2) mean_years FROM addr;
CREATE OR REPLACE TABLE tl AS
SELECT b.uid, b.y, CASE WHEN a.np = 1 AND b.np = 1 THEN (a.fid <> b.fid)::INT END ind FROM ay b JOIN ay a ON a.uid = b.uid AND a.y = b.y - 1;
CREATE OR REPLACE TABLE units AS
SELECT d.uid::VARCHAR uid, CASE WHEN d.span_m <= 500 THEN d.lat END lat, CASE WHEN d.span_m <= 500 THEN d.lon END lon, b.st, left(d.tract, 5) fips, d.tract,
       NULL::VARCHAR type, NULL::DOUBLE beds, NULL::DOUBLE baths, NULL::DOUBLE sqft, NULL::INTEGER year_built, NULL::DOUBLE lot,
       max(t.ind) FILTER (WHERE t.y = 2013) ind_hh_turnover_2013, max(t.ind) FILTER (WHERE t.y = 2014) ind_hh_turnover_2014,
       max(t.ind) FILTER (WHERE t.y = 2015) ind_hh_turnover_2015, max(t.ind) FILTER (WHERE t.y = 2016) ind_hh_turnover_2016,
       max(t.ind) FILTER (WHERE t.y = 2017) ind_hh_turnover_2017, max(t.ind) FILTER (WHERE t.y = 2018) ind_hh_turnover_2018,
       max(t.ind) FILTER (WHERE t.y = 2019) ind_hh_turnover_2019, max(t.ind) FILTER (WHERE t.y = 2020) ind_hh_turnover_2020,
       max(t.ind) FILTER (WHERE t.y = 2021) ind_hh_turnover_2021, max(t.ind) FILTER (WHERE t.y = 2022) ind_hh_turnover_2022,
       max(t.ind) FILTER (WHERE t.y = 2023) ind_hh_turnover_2023,
       d.n_years, d.y0 first_year, d.y1 last_year, d.lt location_type, d.span_m, b.high, b.pair
FROM addr d JOIN bt b ON b.tract = d.tract LEFT JOIN tl t ON t.uid = d.uid GROUP BY ALL;
COPY units TO '/home/jr2728/ptax_explore/border_units/units_dataaxle.parquet.tmp' (FORMAT PARQUET, COMPRESSION ZSTD);
SELECT count(*) addresses, round(avg((lat IS NULL)::INT), 4) sh_no_coord, count(DISTINCT tract) tracts FROM units;
SELECT high, count(*) addresses, count(DISTINCT st) states FROM units GROUP BY 1 ORDER BY 1;
SELECT location_type, count(*) n FROM units GROUP BY 1 ORDER BY 2 DESC;
SELECT t.y, count(*) pairs, count(t.ind) defined, round(avg(t.ind), 4) turnover, round(avg(t.ind) FILTER (WHERE u.high = 0), 4) turnover_low, round(avg(t.ind) FILTER (WHERE u.high = 1), 4) turnover_high
FROM tl t JOIN units u ON u.uid = t.uid::VARCHAR GROUP BY t.y ORDER BY t.y;
SELECT a.y, u.high, u.st, count(*) addr_years FROM ay a JOIN units u ON u.uid = a.uid::VARCHAR GROUP BY ALL ORDER BY 1, 2, 3;
SELECT 'done' AS status;
