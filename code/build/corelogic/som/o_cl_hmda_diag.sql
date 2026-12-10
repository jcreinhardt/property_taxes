-- Link rates by sale year (all priced arm's-length deeds; residential individual-buyer subset) for o_cl_hmda_link.sql
SET threads=8; SET memory_limit='28GB'; SET temp_directory='/home/jr2728/ptax_explore/tmp';
ATTACH '/home/jr2728/property_taxes/data/link.duckdb' AS lk (READ_ONLY);
.timer on
CREATE TEMP TABLE nc AS SELECT mid, count(*) n_cand FROM lk.cand GROUP BY 1;
CREATE TEMP TABLE p AS SELECT p.*, year(p.dsale) yr_sale, x.tier, x.hid, coalesce(nc.n_cand,0) n_cand
  FROM lk.cl_purch p LEFT JOIN lk.cl_hmda x USING (mid) LEFT JOIN nc USING (mid);
.mode csv
SELECT coalesce(yr_sale::VARCHAR,'all') yr, count(*) n_deeds, avg(coalesce(mamt>0,false)::INT) has_mtg,
  avg((n_cand >= 1)::INT) FILTER (mamt>0) any_cand, avg(coalesce(tier='L',false)::INT) FILTER (mamt>0) tier_l, avg(coalesce(tier='U',false)::INT) FILTER (mamt>0) tier_u,
  avg((tier IS NOT NULL)::INT) FILTER (mamt>0) linked, avg((tier IS NOT NULL)::INT) FILTER (mamt>0 AND resid AND indiv) linked_resind,
  count(*) FILTER (mamt>0 AND resid AND indiv) n_resind_mtg
FROM p GROUP BY ROLLUP (yr_sale) ORDER BY yr_sale NULLS LAST;
SELECT 'resind' grp, coalesce(yr_sale::VARCHAR,'all') yr, count(*) n, avg(coalesce(mamt>0,false)::INT) has_mtg, avg(f_mtg::INT) f_mtg,
  avg((tier IS NOT NULL)::INT) linked_of_all, avg((tier IS NOT NULL)::INT) FILTER (mamt>0) linked_of_mtg
FROM p WHERE resid AND indiv GROUP BY ROLLUP (yr_sale) ORDER BY yr_sale NULLS LAST;
