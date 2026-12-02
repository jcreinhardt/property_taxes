-- Roll year __Y__ of the border pull (see m_border_parcels.sql); generated per year by m_border_parcels.sbatch.
-- (a) roll___Y__.parquet: the border parcels' rows of tax year __Y__ (one per clip, the row with the largest bill): tax-area cell
--     (fips | tax_area_code / tax_rate_area_code / 'M:' municipality / '_', as a_extract16.sql), homestead flag, bill, AV,
--     assessor's market value (market_total_value; NULL in CA, CT, DE, ME, MA, NH, RI, VT), CL rate, pic, tract, coordinates and
--     the hedonic attributes (living area, lot, acres, year built, beds, baths, stories, units).
-- (b) fit___Y__.parquet: the median-regression fit sample for the nominal rate: <= 500 random parcels (any residential parcel with
--     structure, pic 10/11/21/22, bill > 0, AV > 0) per cell x homestead group with >= 30 such parcels, for the cells that
--     contain a border parcel in year __Y__ (extends e_border_1pct.sql's fitsample_border to all years and all border cells).
CREATE OR REPLACE TEMP TABLE bt AS
SELECT t.clip, __Y__::SMALLINT y, lpad(t.fips_code::VARCHAR, 5, '0') fips, t.situs_state st,
       lpad(t.fips_code::VARCHAR, 5, '0') || '|' || coalesce(nullif(trim(t.tax_area_code), ''), nullif(trim(t.tax_rate_area_code), ''),
                                                      'M:' || nullif(upper(trim(t.municipality_name)), ''), '_') cell,
       coalesce(t.homestead_exempt_indicator, false) hs, t.total_tax_amount bill, t.assessed_total_value av, t.market_total_value mv,
       t.total_property_tax_rate_percent rate_pct, t.property_indicator_code pic,
       CASE WHEN length(t.census_id::VARCHAR) >= 6 THEN lpad(t.fips_code::VARCHAR, 5, '0') || left(t.census_id::VARCHAR, 6) END tract,
       nullif(t.parcel_level_latitude, 0) lat, nullif(t.parcel_level_longitude, 0) lon,
       t.total_living_area_square_feet_all_buildings living, t.total_land_square_footage lot_sqft, t.total_number_of_acres acres,
       t.year_built, t.total_number_of_bedrooms_all_buildings beds, coalesce(t.total_number_of_bathrooms_all_buildings, t.total_number_of_bathrooms) baths,
       t.total_number_of_stories stories, t.total_number_of_units_all_buildings units
FROM cl.tax t SEMI JOIN p ON t.clip = p.clip
WHERE t.tax_year = __Y__
QUALIFY row_number() OVER (PARTITION BY t.clip::BIGINT ORDER BY t.total_tax_amount DESC NULLS LAST) = 1;   -- ::BIGINT: DuckDB 1.5.6 on Bouchet raises an INTERNAL cast error for a UBIGINT partition key after the semi join
COPY bt TO '__DIR__/roll___Y__.parquet' (FORMAT parquet, COMPRESSION zstd);
CREATE OR REPLACE TEMP TABLE bcells AS SELECT DISTINCT cell FROM bt WHERE pic IN (10, 11);
COPY (SELECT cell, __Y__::SMALLINT y, hs, n_grp, bill, av FROM (
        SELECT *, count(*) OVER w n_grp, row_number() OVER (w ORDER BY hash(clip)) k FROM (
          SELECT t.clip, lpad(t.fips_code::VARCHAR, 5, '0') || '|' || coalesce(nullif(trim(t.tax_area_code), ''), nullif(trim(t.tax_rate_area_code), ''),
                                                                 'M:' || nullif(upper(trim(t.municipality_name)), ''), '_') cell,
                 coalesce(t.homestead_exempt_indicator, false) hs, t.total_tax_amount bill, t.assessed_total_value av
          FROM cl.tax t
          WHERE t.tax_year = __Y__ AND t.property_indicator_code IN (10, 11, 21, 22) AND t.total_tax_amount > 0 AND t.assessed_total_value > 0
            AND (t.calculated_improvement_value > 0 OR t.total_living_area_square_feet_all_buildings > 0)) x
        SEMI JOIN bcells USING (cell) WINDOW w AS (PARTITION BY cell, hs))
      WHERE n_grp >= 30 AND k <= 500) TO '__DIR__/fit___Y__.parquet' (FORMAT parquet, COMPRESSION zstd);
SELECT __Y__ y, (SELECT count(*) FROM bt) border_rows, (SELECT avg((bill > 0 AND av > 0)::INT) FROM bt) sh_bill_av, (SELECT count(mv) FROM bt) n_mv,
       (SELECT count(*) FROM bcells) border_cells, (SELECT count(*) FROM '__DIR__/fit___Y__.parquet') fit_rows,
       (SELECT count(DISTINCT cell) FROM '__DIR__/fit___Y__.parquet') fit_cells;
