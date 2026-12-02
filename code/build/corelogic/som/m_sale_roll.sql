-- Sales joined to the roll of the surrounding tax years (SOM copy, read-only DB), for the repeat-sales assessment-tracking
-- design (designs/assessment_lag/02). For every sale in ~/ptax_explore/hedonic/sales_attr.parquet (l_hedonic_sales.sql: 53m
-- arm's-length residential sales 2012-2024, one per parcel-year) attach the roll values of tax years y-1 .. y+2:
--   av = assessed_total_value, mv = market_total_value (assessor's full market value; NULL in CA, CT, DE, ME, MA, NH, RI, VT),
--   bill = total_tax_amount, rate_pct = total_property_tax_rate_percent, area = tax_area_code / tax_rate_area_code,
--   hs = homestead flag, tract_roll = fips || left(census_id, 6) of that roll, pic_roll = property type of that roll.
-- One scan of cl.tax per roll year (m_sale_roll_year.sql, generated per year by m_sale_roll.sbatch; max over duplicate rows per
-- clip like k_panel_year.sql), semi-joined to the sales of years Y-2 .. Y+1, so memory stays bounded. Output: one parquet per
-- roll year, __DIR__/sale_roll_YYYY.parquet, with ofs = roll_year - y in -1 .. 2 ("offset" is reserved in DuckDB).
-- __SAMPLE__ = '' (full) or 'WHERE hash(clip) % 500 = 0' (test); __DIR__ = output dir.
SET temp_directory='/home/jr2728/ptax_explore/tmp'; SET preserve_insertion_order=false;
ATTACH '/gpfs/project/corelogic_database/corelogic_public.db' AS cl (READ_ONLY);
.timer on
CREATE TEMP TABLE s AS
SELECT clip, y, m, price, newcon, distress, pic, st, fips, tract
FROM read_parquet('/home/jr2728/ptax_explore/hedonic/sales_attr.parquet') __SAMPLE__;
SELECT 'sales' k, count(*) n, count(DISTINCT clip) parcels, min(y) y0, max(y) y1 FROM s;
