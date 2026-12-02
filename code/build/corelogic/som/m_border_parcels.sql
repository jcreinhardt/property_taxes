-- Parcel-level border pull (SOM copy, read-only DB) for designs/border_parcel (text/notes/border_parcel_rd_design.md §5).
-- Step 1 of m_border_parcels.sbatch: the parcel universe. Residential parcels (pic 10 SFR, 11 condo) whose coordinates
-- (parcel_level_latitude / longitude of the 2016 roll, else of the roll year nearest 2016 in which they lie in the prefilter)
-- fall in a 0.05-degree lat/lon cell within 35 mi (+ 4 km) of a contiguous-US state line (grid_cells_35mi.csv, built by
-- designs/border_parcel/00_points.R from TIGER cb 2020); the exact distance and the 30-mi cut are applied on the laptop (00).
-- One scan of cl.tax over tax years __Y0__-__Y1__ (five columns). Output: __DIR__/parcel_list.parquet (clip, lat, lon, st,
-- fips, y_coord = the roll year the coordinates come from, n_years = roll years in which the parcel was in the prefilter).
-- __SAMPLE__ = '' (full) or 'AND hash(clip) % 100 = 0' (1% test); __DIR__ = output dir; __Y0__/__Y1__ = roll years.
SET temp_directory='/home/jr2728/ptax_explore/tmp'; SET preserve_insertion_order=false;
ATTACH '/gpfs/project/corelogic_database/corelogic_public.db' AS cl (READ_ONLY);
.timer on
CREATE TEMP TABLE cells AS SELECT cell_i::INT cell_i, cell_j::INT cell_j FROM read_csv('/home/jr2728/ptax_explore/border_parcel/grid_cells_35mi.csv');
CREATE TEMP TABLE p AS
SELECT clip, arg_min(lat, dy) lat, arg_min(lon, dy) lon, arg_min(st, dy) st, arg_min(fips, dy) fips, arg_min(y, dy) y_coord, count(*) n_years
FROM (SELECT t.clip, t.tax_year y, abs(t.tax_year - 2016) dy, nullif(t.parcel_level_latitude, 0) lat, nullif(t.parcel_level_longitude, 0) lon,
             t.situs_state st, lpad(t.fips_code::VARCHAR, 5, '0') fips
      FROM cl.tax t
      WHERE t.tax_year BETWEEN __Y0__ AND __Y1__ AND t.property_indicator_code IN (10, 11) AND t.clip IS NOT NULL
        AND t.parcel_level_latitude BETWEEN 24 AND 50 AND t.parcel_level_longitude BETWEEN -125 AND -66 __SAMPLE__)
     SEMI JOIN cells c ON floor(lat / 0.05)::INT = c.cell_i AND floor(lon / 0.05)::INT = c.cell_j
GROUP BY clip;
COPY p TO '__DIR__/parcel_list.parquet' (FORMAT parquet, COMPRESSION zstd);
SELECT 'parcel_list' k, count(*) n, count(DISTINCT st) states, avg((y_coord = 2016)::INT) sh_coord_2016, avg(n_years) mean_years FROM p;
SELECT st, count(*) n FROM p GROUP BY st ORDER BY n DESC;
