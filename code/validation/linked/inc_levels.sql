-- Data Axle modelled income (find) vs HMDA applicant income, linked purchases with a buyer-surname Data Axle family
USE memory;
.bail on
ATTACH '/nfs/roberts/project/pi_johng/jr2728/ptax_link/link.duckdb' AS lk (READ_ONLY);
CREATE TEMP TABLE s AS
SELECT did, year(dsale) dyr, post_ry, post_family_id family_id, income_k, resid AND indiv ri
FROM lk.linked WHERE buyer_match AND hid IS NOT NULL AND income_k > 0;
CREATE TEMP TABLE fam AS SELECT DISTINCT family_id FROM s;
CREATE TEMP TABLE f AS
SELECT family_id, record_year ry, any_value(find) find, bool_or(find_censored) cens
FROM cl.dataaxle_annual SEMI JOIN fam USING (family_id)
WHERE primary_family_ind AND record_year BETWEEN 2012 AND 2023 AND record_year <> 2022 GROUP BY ALL
UNION ALL
SELECT family_id, 2022, any_value(find), NULL::BOOLEAN
FROM read_parquet('/home/jr2728/ptax_explore/samples/da_annual_2022_from_quarters/state=*/*.parquet', hive_partitioning = true, union_by_name = true)
SEMI JOIN fam USING (family_id) WHERE primary_family_ind GROUP BY ALL;
SELECT min(find), quantile_cont(find, [0.01, 0.1, 0.5, 0.9, 0.99]), max(find), avg(cens::INT) FROM f;
CREATE TEMP TABLE j AS
SELECT s.*, f.find * CASE WHEN (SELECT max(find) FROM f) <= 1000 THEN 1 ELSE 0.001 END find_k, f.cens
FROM s JOIN f ON f.family_id = s.family_id AND f.ry = s.post_ry WHERE f.find > 0;
SELECT count(*) n_s FROM s; SELECT count(*) n_j FROM j;
COPY (
  SELECT coalesce(dyr::VARCHAR, 'all') dyr, count(*) n, median(income_k) hmda_med, median(find_k) da_med,
    corr(ln(income_k), ln(find_k)) corr_log, corr(income_k, find_k) corr_lvl,
    median(find_k / income_k) med_ratio, avg(CASE WHEN abs(find_k / income_k - 1) <= 0.25 THEN 1 ELSE 0 END) within25,
    avg(CASE WHEN find_k / income_k BETWEEN 0.5 AND 2 THEN 1 ELSE 0 END) within_2x, avg(cens::INT) da_censored
  FROM j GROUP BY ROLLUP (dyr) ORDER BY 1) TO '/home/jr2728/ptax_explore/da_link/inc_levels_stats.csv';
-- rank correlation (within deed year)
SELECT corr(r1, r2) spearman FROM (SELECT percent_rank() OVER (PARTITION BY dyr ORDER BY income_k) r1, percent_rank() OVER (PARTITION BY dyr ORDER BY find_k) r2 FROM j);
-- binscatter: 20 quantile bins of HMDA income, and the reverse
COPY (
  SELECT 'by_hmda' kind, b, count(*) n, avg(income_k) x_mean, median(income_k) x_med, avg(find_k) y_mean, median(find_k) y_med,
    quantile_cont(find_k, 0.25) y_p25, quantile_cont(find_k, 0.75) y_p75
  FROM (SELECT *, ntile(20) OVER (ORDER BY income_k) b FROM j) GROUP BY b
  UNION ALL
  SELECT 'by_da', b, count(*), avg(find_k), median(find_k), avg(income_k), median(income_k),
    quantile_cont(income_k, 0.25), quantile_cont(income_k, 0.75)
  FROM (SELECT *, ntile(20) OVER (ORDER BY find_k) b FROM j) GROUP BY b
  ORDER BY 1, 2) TO '/home/jr2728/ptax_explore/da_link/inc_levels_bins.csv';
