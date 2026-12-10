-- Repeat buyers: change in HMDA income vs change in Data Axle find between two purchases > 1 year apart at different parcels
USE memory;
.bail on
ATTACH '/nfs/roberts/project/pi_johng/jr2728/ptax_link/link.duckdb' AS lk (READ_ONLY);
CREATE TEMP TABLE t AS
SELECT did, clip, dsale, post_family_id fid, post_ry, income_k FROM lk.linked WHERE buyer_match AND hid IS NOT NULL AND income_k > 0;
-- consecutive HMDA-linked purchases of the same family
CREATE TEMP TABLE pr AS
SELECT * FROM (
  SELECT fid, clip c1, dsale d1, post_ry r1, income_k h1,
    lead(clip) OVER w c2, lead(dsale) OVER w d2, lead(post_ry) OVER w r2, lead(income_k) OVER w h2
  FROM t WINDOW w AS (PARTITION BY fid ORDER BY dsale, did))
WHERE c2 IS NOT NULL AND c2 <> c1 AND d2 - d1 > 365;
SELECT count(*) pairs, count(DISTINCT fid) families, avg(CASE WHEN r2 > r1 THEN 1 ELSE 0 END) diff_file FROM pr;
CREATE TEMP TABLE fam AS SELECT DISTINCT fid family_id FROM pr;
CREATE TEMP TABLE f AS
SELECT family_id, record_year ry, any_value(find) / 1000.0 find_k
FROM cl.dataaxle_annual SEMI JOIN fam USING (family_id)
WHERE primary_family_ind AND record_year BETWEEN 2012 AND 2023 AND record_year <> 2022 AND find > 0 GROUP BY ALL
UNION ALL
SELECT family_id, 2022, any_value(find) / 1000.0
FROM read_parquet('/home/jr2728/ptax_explore/samples/da_annual_2022_from_quarters/state=*/*.parquet', hive_partitioning = true, union_by_name = true)
SEMI JOIN fam USING (family_id) WHERE primary_family_ind AND find > 0 GROUP BY ALL;
CREATE TEMP TABLE j AS
SELECT pr.*, a.find_k a1, b.find_k a2, h2 - h1 dh, b.find_k - a.find_k da,
  100 * (h2 / h1 - 1) ph, 100 * (b.find_k / a.find_k - 1) pa, 100 * ln(h2 / h1) lh, 100 * ln(b.find_k / a.find_k) la,
  year(d2) - year(d1) gap_y
FROM pr JOIN f a ON a.family_id = pr.fid AND a.ry = pr.r1 JOIN f b ON b.family_id = pr.fid AND b.ry = pr.r2
WHERE pr.r2 > pr.r1;
COPY (SELECT count(*) n, count(DISTINCT fid) families, median(gap_y) gap_med,
    median(dh) dh_med, median(da) da_med, avg(CASE WHEN da = 0 THEN 1 ELSE 0 END) da_zero, avg(CASE WHEN dh = 0 THEN 1 ELSE 0 END) dh_zero,
    corr(dh, da) corr_raw, corr(lh, la) corr_log, corr(ph, pa) corr_pct,
    avg(CASE WHEN sign(dh) = sign(da) THEN 1 ELSE 0 END) same_sign,
    avg(CASE WHEN dh > 0 THEN 1 ELSE 0 END) hmda_up, avg(CASE WHEN da > 0 THEN 1 ELSE 0 END) da_up,
    regr_slope(la, lh) slope_log, regr_slope(da, dh) slope_raw
  FROM j) TO '/home/jr2728/ptax_explore/da_link/inc_changes_stats.csv';
SELECT corr(r1, r2) spearman_raw FROM (SELECT percent_rank() OVER (ORDER BY dh) r1, percent_rank() OVER (ORDER BY da) r2 FROM j);
-- binscatters: 20 quantile bins of the HMDA change, Data Axle change summarised within bin
COPY (
  SELECT 'pct' kind, b, count(*) n, median(ph) x_med, avg(ph) x_mean, median(pa) y_med, avg(pa) y_mean, quantile_cont(pa, 0.25) y_p25, quantile_cont(pa, 0.75) y_p75
  FROM (SELECT *, ntile(20) OVER (ORDER BY ph) b FROM j) GROUP BY b
  UNION ALL
  SELECT 'raw', b, count(*), median(dh), avg(dh), median(da), avg(da), quantile_cont(da, 0.25), quantile_cont(da, 0.75)
  FROM (SELECT *, ntile(20) OVER (ORDER BY dh) b FROM j) GROUP BY b
  ORDER BY 1, 2) TO '/home/jr2728/ptax_explore/da_link/inc_changes_bins.csv';
