-- Parcel treatment from the ZIP deduction factor (13_zip_deduction_factor.R): owner-occupied border parcels of salt_parcels17
-- get their 2017 situs ZIP (cl.tax, READ_ONLY) and F17 / F18 of that ZIP; after-deduction effective rate eff_k (1 - F_L) and the
-- treatment dz_k = eff_k (F17 - F18) for the three market values k (eff_k = 100 B / MV_k, pp).
SET temp_directory='/nfs/roberts/scratch/pi_csl53/jr2728/duckdb_tmp'; SET preserve_insertion_order=false;
ATTACH '/nfs/roberts/pi/pi_csl53/corelogic/database/corelogic.db' AS cl (READ_ONLY);
.timer on
CREATE TEMP TABLE s AS SELECT CAST(clip AS UBIGINT) clip, B, eff_1, eff_2, eff_3 FROM read_parquet('/nfs/roberts/scratch/pi_csl53/jr2728/salt17/salt_parcels17.parquet');
CREATE TEMP TABLE z AS SELECT t.clip, any_value(left(t.situs_zip_code, 5)) zip FROM cl.tax t SEMI JOIN s USING (clip) WHERE t.tax_year = 2017 GROUP BY t.clip;
CREATE TEMP TABLE f AS SELECT zip, F17, F18, x17, x18, m17, m18, re_deductors_2018 FROM read_parquet('/home/jr2728/ptax_explore/salt17/in/zip_deduction_factor.parquet');
COPY (SELECT s.clip, z.zip, f.F17, f.F18, f.x17, f.x18, f.re_deductors_2018,
        s.eff_1 * (1 - f.F17) effz17_1, s.eff_1 * (1 - f.F18) effz18_1, s.eff_1 * (f.F17 - f.F18) dz_1,
        s.eff_2 * (1 - f.F17) effz17_2, s.eff_2 * (1 - f.F18) effz18_2, s.eff_2 * (f.F17 - f.F18) dz_2,
        s.eff_3 * (1 - f.F17) effz17_3, s.eff_3 * (1 - f.F18) effz18_3, s.eff_3 * (f.F17 - f.F18) dz_3
      FROM s LEFT JOIN z USING (clip) LEFT JOIN f USING (zip))
  TO '/nfs/roberts/scratch/pi_csl53/jr2728/salt17/salt_zip17.parquet' (FORMAT parquet, COMPRESSION zstd);
SELECT count(*) parcels, avg((zip IS NOT NULL)::INT) sh_zip, avg((F17 IS NOT NULL)::INT) sh_factor, avg((re_deductors_2018 = 0)::INT) sh_zero_2018,
       median(F17) F17, median(F18) F18, median(dz_3) dz3_med FROM '/nfs/roberts/scratch/pi_csl53/jr2728/salt17/salt_zip17.parquet';
