-- 2017 base for the parcel-level SALT treatment (Bouchet; corelogic.db READ_ONLY; outputs in scratch).
-- Border SFR / condo parcels of the 35-mile pull (roll_2017, roll_2016 of designs/border_parcel), their 2017 owner-occupancy
-- code, the last arm's-length sale before 2017, the 2017 sale, and the point assignment (00_points.R).
SET temp_directory='/nfs/roberts/scratch/pi_csl53/jr2728/duckdb_tmp'; SET preserve_insertion_order=false;
ATTACH '/nfs/roberts/pi/pi_csl53/corelogic/database/corelogic.db' AS cl (READ_ONLY);
.timer on
CREATE TEMP TABLE r AS SELECT r.clip, r.fips, r.st, r.cell, r.hs, r.bill, r.av, r.mv, r.tract, r.lat, r.lon, r.pic, p.bill bill16, p.av av16
  FROM read_parquet('/nfs/roberts/scratch/pi_csl53/jr2728/border_parcel/roll_2017.parquet') r
  LEFT JOIN read_parquet('/nfs/roberts/scratch/pi_csl53/jr2728/border_parcel/roll_2016.parquet') p USING (clip) WHERE r.pic IN (10, 11);
SELECT 'roll17' k, count(*) n, count(DISTINCT clip) clips, avg(hs::INT) sh_hs, avg((bill > 0)::INT) sh_bill, avg((bill16 > 0)::INT) sh_bill16, avg((mv > 0)::INT) sh_mv FROM r;
CREATE TEMP TABLE oc AS SELECT t.clip, any_value(t.owner_occupancy_code) oc FROM cl.tax t SEMI JOIN r USING (clip) WHERE t.tax_year = 2017 GROUP BY t.clip;
CREATE TEMP TABLE d AS SELECT t.clip, t.sale_derived_date dt, t.sale_amount amt FROM cl.ownertransfer t SEMI JOIN r USING (clip)
  WHERE t.sale_derived_date < DATE '2018-01-01' AND t.primary_category_code = 'A' AND NOT coalesce(t.interfamily_related_indicator, false) AND t.sale_amount > 10000;
CREATE TEMP TABLE ls AS SELECT clip,
    max(dt) FILTER (WHERE dt < DATE '2017-01-01') last_date, arg_max(amt, dt) FILTER (WHERE dt < DATE '2017-01-01') last_price,
    min(dt) FILTER (WHERE year(dt) = 2017) d17, arg_min(amt, dt) FILTER (WHERE year(dt) = 2017) p17, min(dt) first_date
  FROM d GROUP BY clip;
COPY (SELECT r.*, oc.oc, ls.last_date, ls.last_price, ls.d17, ls.p17, u.pair, u.seg_line, u.s_km, u.d_mi, u.side_a, u.half
      FROM r LEFT JOIN oc USING (clip) LEFT JOIN ls USING (clip)
      LEFT JOIN read_parquet('/home/jr2728/ptax_repo/data/built/corelogic/border_units/units_corelogic_points.parquet') u ON u.uid = r.clip::VARCHAR)
  TO '/nfs/roberts/scratch/pi_csl53/jr2728/salt17/base17.parquet' (FORMAT parquet, COMPRESSION zstd);
SELECT count(*) n, avg((pair IS NOT NULL)::INT) sh_point, max(d_mi) max_d, avg((oc = 'O')::INT) sh_O, avg((oc IS NULL)::INT) sh_oc_na, avg(hs::INT) sh_hs,
       avg((last_price IS NOT NULL)::INT) sh_lastsale, quantile_cont(year(last_date), 0.5) med_last_year, min(year(first_date)) first_deed_year, avg((p17 IS NOT NULL)::INT) sh_sale17
  FROM '/nfs/roberts/scratch/pi_csl53/jr2728/salt17/base17.parquet';
