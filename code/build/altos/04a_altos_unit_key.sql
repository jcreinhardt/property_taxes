-- Stage 1 of the Altos border units (04_border_units.sql): the address key of every raw unit_id, so that units can be linked
-- across the 2018 unit-id break (hash ids to 2018, UUIDs from 2018). One pass over the 782 weekly files (read only). Per unit_id
-- the modal combination of (ZIP5, normalised street address, normalised unit name, bedrooms, baths) over its listing weeks, in
-- two steps (distinct unit x combination counts, then arg_max by count) because mode() over 750m rows x 58m groups needs > 480 GB.
-- uid = md5(ZIP5 | address | unit | beds | baths): the unit name is blanked when it is only a beds-baths descriptor ('2.0-2.5',
-- '2-2'), a trailing 'APT 3B' / '# 2259' of the street address becomes the unit name, the address drops punctuation and repeated
-- blanks; type is NOT in the key (the 2018+ feed calls many houses apartments: with type the 2017 -> 2019 link rate halves); a
-- listing without a street address keeps its own unit_id ('U:' || unit_id). Output ~/ptax_explore/border_units/altos_unit_key.parquet
-- (unit_id, zip, addr, unitn, type, beds, baths, n_addr, is_uuid, y0, y1, uid). Nothing is written under /nfs/roberts/pi/.
-- Run on Bouchet as a day batch job (the raw scan of 01 peaked at 335 GB RSS with 16 threads, so the memory cap is raised):
--   cd ~/ptax_explore && sbatch $(MAXG=480 ~/ptax_explore/jobsize.sh 04:00:00) --job-name=altos_key --time=04:00:00 run_sql.sbatch border_units/04a_altos_unit_key.sql
-- 1%-of-ZIPs tests (both ids of a unit sampled): border_units/altos_04_test2.sql .. test4.sql; key diagnostics altos_04_test3.sql.
SET preserve_insertion_order = false;
SET temp_directory = '/nfs/roberts/scratch/pi_csl53/jr2728/duckdb_tmp';
USE memory;
CREATE OR REPLACE MACRO norm_addr(x) AS nullif(regexp_replace(regexp_replace(upper(trim(x)), '[^A-Z0-9 ]', '', 'g'), '\s+', ' ', 'g'), '');
CREATE OR REPLACE MACRO norm_unit(x) AS CASE WHEN x IS NULL OR regexp_matches(trim(x), '^\d+(\.\d+)?-\d+(\.\d+)?$') THEN ''
     ELSE regexp_replace(regexp_replace(upper(x), '[^A-Z0-9]', '', 'g'), '^(UNIT|APT|APARTMENT|STE|SUITE|NO)', '') END;
-- a unit designator at the end of the street address ('7100 OLD KATY RD # 2259', '425 MAIN ST APT 3B') moves into the unit part of the key
CREATE OR REPLACE MACRO addr_core(x) AS norm_addr(regexp_replace(upper(trim(x)), '(^|\s)(APT|UNIT|STE|SUITE|#)\s*\.?\s*([A-Z0-9-]+)\s*$', ''));
CREATE OR REPLACE MACRO addr_unit(x) AS regexp_replace(regexp_extract(upper(trim(x)), '(^|\s)(APT|UNIT|STE|SUITE|#)\s*\.?\s*([A-Z0-9-]+)\s*$', 3), '[^A-Z0-9]', '', 'g');
CREATE OR REPLACE VIEW raw AS
SELECT unit_id, regexp_extract(filename, '(\d{4}-\d{2}-\d{2})', 1)::DATE fd, left(zip, 5) zip, addr_core(street_address) addr,
       coalesce(nullif(norm_unit(unit_name), ''), addr_unit(street_address), '') unitn,
       CASE WHEN lower(type) IN ('apartment', 'house') THEN lower(type) ELSE 'other' END type, floor(try_cast(beds AS DOUBLE))::INT beds, try_cast(baths AS DOUBLE) baths
FROM read_csv('/nfs/roberts/pi/pi_csl53/corelogic/raw_data/altos/us_national_rentals_classic_*.csv.gz', header = true, all_varchar = true, union_by_name = true, filename = true)
WHERE unit_id IS NOT NULL;
-- step 1: distinct unit x key combinations with their week counts; step 2: the modal combination per unit_id
CREATE OR REPLACE TABLE uc AS
SELECT unit_id, zip, addr, unitn, type, beds, baths, count(*) n, min(fd) fd0, max(fd) fd1 FROM raw GROUP BY ALL;
CREATE OR REPLACE TABLE uk AS
SELECT unit_id, a.zip zip, a.addr addr, a.unitn unitn, a.type type, a.beds beds, a.baths baths, n_addr, length(unit_id) = 36 is_uuid, year(fd0) y0, year(fd1) y1,
       CASE WHEN a.addr IS NULL OR a.zip IS NULL THEN 'U:' || unit_id
            ELSE md5(a.zip || '|' || a.addr || '|' || a.unitn || '|' || coalesce(a.beds::VARCHAR, '') || '|' || coalesce(a.baths::VARCHAR, '')) END uid
FROM (SELECT unit_id, arg_max(struct_pack(zip := zip, addr := addr, unitn := unitn, type := type, beds := beds, baths := baths), n) a,
             count(DISTINCT addr) n_addr, min(fd0) fd0, max(fd1) fd1
      FROM uc GROUP BY unit_id);
DROP TABLE uc;
COPY uk TO '/home/jr2728/ptax_explore/border_units/altos_unit_key.parquet' (FORMAT PARQUET, COMPRESSION ZSTD);  -- written directly: a failed job keeps the afterok-dependent 04 from running
SELECT 'ids by era' what, is_uuid, count(*) n_ids, count(DISTINCT uid) uids, round(avg((n_addr > 1)::INT), 4) sh_multi_addr,
       round(avg((addr IS NULL)::INT), 4) sh_noaddr, min(y0) y0, max(y1) y1 FROM uk GROUP BY ALL;
SELECT 'link across 2018 break' what, count(*) FILTER (WHERE has_h AND has_u) linked, count(*) FILTER (WHERE has_h) uids_hash, count(*) FILTER (WHERE has_u) uids_uuid
FROM (SELECT uid, bool_or(NOT is_uuid) has_h, bool_or(is_uuid) has_u FROM uk GROUP BY uid);
SELECT least(n_ids, 6) n_ids, count(*) uids FROM (SELECT uid, count(*) n_ids FROM uk GROUP BY uid) GROUP BY 1 ORDER BY 1;
SELECT 'done' AS status;
