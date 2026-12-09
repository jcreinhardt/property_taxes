-- Step 4 of m_border_parcels.sbatch: deeds, the parcel file and the sale-event file (design note §5 items 2-3), from
-- parcel_list.parquet, the per-roll-year files roll_YYYY.parquet and the cell fits cell_fits.parquet (m_border_cellfit.R).
--   border_parcels.parquet: one row per parcel: coordinates (roll year y_coord), state, county, tract and tax-area cell (of the
--     2016 roll, else of the nearest roll year), pic (latest), hedonic attributes (max over roll years), first roll year seen
--     (2011 = present from the start of the window), and per year 2012-2024 the indicators ind_sale_YYYY (arm's-length
--     residential sale: primary_category_code A, not interfamily, price > 10k) and ind_turnover_YYYY (any owner-transfer deed).
--   border_events.parquet: one row per parcel-year with an arm's-length sale (the earliest deed's price, month, new-construction
--     and distress flags, number of deeds), the roll values of tax years y-1 (suffix _m1) and y (_0): bill, av, mv, hs, cell,
--     rate_pct, pic; the cell's median-regression nominal rate of the sale year (nominal*, group fit of the parcel's homestead
--     group and pooled) and of the year before (nominal_lag*), each with n_fit and q02 for the quality rule.
SET temp_directory='/home/jr2728/ptax_explore/tmp'; SET preserve_insertion_order=false;
ATTACH '/gpfs/project/corelogic_database/corelogic_public.db' AS cl (READ_ONLY);
.timer on
CREATE TEMP TABLE p AS SELECT * FROM '__DIR__/parcel_list.parquet';
CREATE TEMP TABLE dd AS
SELECT d.clip, year(d.sale_derived_date)::SMALLINT y, count(*) n_deeds,
       count(*) FILTER (WHERE al) n_al, arg_min(sale_amount, sale_derived_date) FILTER (WHERE al) price, month(min(sale_derived_date) FILTER (WHERE al))::TINYINT m,
       bool_or(coalesce(new_construction_indicator, false)) FILTER (WHERE al) newcon,
       bool_or(coalesce(foreclosure_reo_sale_indicator, false) OR coalesce(foreclosure_reo_indicator, false) OR coalesce(short_sale_indicator, false)) FILTER (WHERE al) distress
FROM (SELECT *, primary_category_code = 'A' AND NOT coalesce(interfamily_related_indicator, false) AND sale_amount > 10000 al
      FROM cl.ownertransfer WHERE sale_derived_date BETWEEN DATE '2012-01-01' AND DATE '2024-12-31' AND clip IS NOT NULL) d
     SEMI JOIN p ON d.clip = p.clip
GROUP BY d.clip, year(d.sale_derived_date);
SELECT 'deeds' k, count(*) parcel_years, sum(n_deeds) deeds, sum(n_al) arms_length, count(DISTINCT clip) parcels FROM dd;
CREATE VIEW roll AS SELECT clip, y, cell, hs, bill, av, mv, rate_pct, pic, tract, living, lot_sqft, acres, year_built, beds, baths, stories, units FROM read_parquet('__DIR__/roll_*.parquet');   -- a view: 14 roll years are too large to materialise
CREATE TEMP TABLE pa AS
SELECT clip, arg_min(tract, abs(y - 2016)) FILTER (WHERE tract IS NOT NULL) tract, arg_min(cell, abs(y - 2016)) cell, arg_min(y, abs(y - 2016)) y_cell,
       arg_max(pic, y) pic, max(living) living, max(lot_sqft) lot_sqft, max(acres) acres, max(year_built) year_built, max(beds) beds, max(baths) baths,
       max(stories) stories, max(units) units, min(y) first_year, count(*) n_roll_years
FROM roll GROUP BY clip;
COPY (SELECT p.clip, p.lat, p.lon, p.y_coord, p.st, p.fips, a.tract, a.cell, a.y_cell, a.pic, a.living, a.lot_sqft, a.acres, a.year_built, a.beds, a.baths, a.stories, a.units,
             a.first_year, a.n_roll_years,
             max(CASE WHEN d.y = 2012 THEN (d.n_al > 0)::TINYINT END) ind_sale_2012, max(CASE WHEN d.y = 2013 THEN (d.n_al > 0)::TINYINT END) ind_sale_2013,
             max(CASE WHEN d.y = 2014 THEN (d.n_al > 0)::TINYINT END) ind_sale_2014, max(CASE WHEN d.y = 2015 THEN (d.n_al > 0)::TINYINT END) ind_sale_2015,
             max(CASE WHEN d.y = 2016 THEN (d.n_al > 0)::TINYINT END) ind_sale_2016, max(CASE WHEN d.y = 2017 THEN (d.n_al > 0)::TINYINT END) ind_sale_2017,
             max(CASE WHEN d.y = 2018 THEN (d.n_al > 0)::TINYINT END) ind_sale_2018, max(CASE WHEN d.y = 2019 THEN (d.n_al > 0)::TINYINT END) ind_sale_2019,
             max(CASE WHEN d.y = 2020 THEN (d.n_al > 0)::TINYINT END) ind_sale_2020, max(CASE WHEN d.y = 2021 THEN (d.n_al > 0)::TINYINT END) ind_sale_2021,
             max(CASE WHEN d.y = 2022 THEN (d.n_al > 0)::TINYINT END) ind_sale_2022, max(CASE WHEN d.y = 2023 THEN (d.n_al > 0)::TINYINT END) ind_sale_2023,
             max(CASE WHEN d.y = 2024 THEN (d.n_al > 0)::TINYINT END) ind_sale_2024,
             max(CASE WHEN d.y = 2012 THEN 1::TINYINT END) ind_turnover_2012, max(CASE WHEN d.y = 2013 THEN 1::TINYINT END) ind_turnover_2013,
             max(CASE WHEN d.y = 2014 THEN 1::TINYINT END) ind_turnover_2014, max(CASE WHEN d.y = 2015 THEN 1::TINYINT END) ind_turnover_2015,
             max(CASE WHEN d.y = 2016 THEN 1::TINYINT END) ind_turnover_2016, max(CASE WHEN d.y = 2017 THEN 1::TINYINT END) ind_turnover_2017,
             max(CASE WHEN d.y = 2018 THEN 1::TINYINT END) ind_turnover_2018, max(CASE WHEN d.y = 2019 THEN 1::TINYINT END) ind_turnover_2019,
             max(CASE WHEN d.y = 2020 THEN 1::TINYINT END) ind_turnover_2020, max(CASE WHEN d.y = 2021 THEN 1::TINYINT END) ind_turnover_2021,
             max(CASE WHEN d.y = 2022 THEN 1::TINYINT END) ind_turnover_2022, max(CASE WHEN d.y = 2023 THEN 1::TINYINT END) ind_turnover_2023,
             max(CASE WHEN d.y = 2024 THEN 1::TINYINT END) ind_turnover_2024
      FROM p JOIN pa a ON a.clip = p.clip LEFT JOIN dd d ON d.clip = p.clip
      GROUP BY ALL) TO '__DIR__/border_parcels.parquet' (FORMAT parquet, COMPRESSION zstd);
CREATE TEMP TABLE fits AS SELECT * FROM '__DIR__/cell_fits.parquet';
COPY (SELECT s.clip, s.y, s.m, s.price, s.newcon, s.distress, s.n_deeds,
             r1.bill bill_m1, r1.av av_m1, r1.mv mv_m1, r1.hs hs_m1, r1.cell cell_m1, r1.rate_pct rate_pct_m1, r1.pic pic_m1,
             r0.bill bill_0, r0.av av_0, r0.mv mv_0, r0.hs hs_0, r0.cell cell_0, r0.rate_pct rate_pct_0, r0.pic pic_0,
             f0.slope nominal, f0.a nominal_a, f0.n_fit nominal_n, f0.q02 nominal_q02, f0.q03 nominal_q03, f0.q05 nominal_q05, g0.slope nominal_pool, g0.a nominal_pool_a, g0.n_fit nominal_pool_n, g0.q02 nominal_pool_q02, g0.q03 nominal_pool_q03, g0.q05 nominal_pool_q05,
             f1.slope nominal_lag, f1.a nominal_lag_a, f1.n_fit nominal_lag_n, f1.q02 nominal_lag_q02, f1.q03 nominal_lag_q03, f1.q05 nominal_lag_q05, g1.slope nominal_lag_pool, g1.a nominal_lag_pool_a, g1.n_fit nominal_lag_pool_n, g1.q02 nominal_lag_pool_q02, g1.q03 nominal_lag_pool_q03, g1.q05 nominal_lag_pool_q05
      FROM (SELECT * FROM dd WHERE n_al > 0) s
      LEFT JOIN roll r1 ON r1.clip = s.clip AND r1.y = s.y - 1
      LEFT JOIN roll r0 ON r0.clip = s.clip AND r0.y = s.y
      LEFT JOIN fits f0 ON f0.cell = r0.cell AND f0.y = s.y AND f0.hs = r0.hs
      LEFT JOIN fits g0 ON g0.cell = r0.cell AND g0.y = s.y AND g0.hs IS NULL
      LEFT JOIN fits f1 ON f1.cell = r1.cell AND f1.y = s.y - 1 AND f1.hs = r1.hs
      LEFT JOIN fits g1 ON g1.cell = r1.cell AND g1.y = s.y - 1 AND g1.hs IS NULL)
  TO '__DIR__/border_events.parquet' (FORMAT parquet, COMPRESSION zstd);
SELECT (SELECT count(*) FROM '__DIR__/border_parcels.parquet') parcels, (SELECT count(*) FROM '__DIR__/border_events.parquet') sale_events;
SELECT y, count(*) n, count(bill_m1) n_bill_m1, count(bill_0) n_bill_0, count(mv_m1) n_mv_m1, count(nominal) n_nominal, avg((nominal_n >= 30 AND nominal_q02 >= 0.8)::INT) sh_nominal_ok,
       count(nominal_lag) n_nominal_lag, avg((nominal_lag_n >= 30 AND nominal_lag_q02 >= 0.8)::INT) sh_nominal_lag_ok, avg(newcon::INT) sh_newcon, avg(distress::INT) sh_distress
FROM '__DIR__/border_events.parquet' GROUP BY y ORDER BY y;
