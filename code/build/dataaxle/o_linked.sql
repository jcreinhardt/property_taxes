-- Combine the Data Axle <-> deed lookup (da_cl, Bouchet) with the deed -> CL mortgage -> HMDA link built on SOM
-- (code/build/corelogic/som/o_cl_hmda_link.sql; exported as parquet to ptax_link/import/). One row per priced arm's-length deed 2012-2024.
USE memory;
SET preserve_insertion_order=false;
ATTACH '/nfs/roberts/project/pi_johng/jr2728/ptax_link/link.duckdb' AS lk;
CREATE OR REPLACE TABLE lk.cl_mtg AS FROM read_parquet('/nfs/roberts/project/pi_johng/jr2728/ptax_link/import/cl_mtg.parquet');
CREATE OR REPLACE TABLE lk.cl_hmda AS FROM read_parquet('/nfs/roberts/project/pi_johng/jr2728/ptax_link/import/cl_hmda.parquet');
CREATE OR REPLACE TABLE lk.hmda_linked AS FROM read_parquet('/nfs/roberts/project/pi_johng/jr2728/ptax_link/import/hmda_linked.parquet');
CREATE OR REPLACE TABLE lk.linked AS
SELECT dc.*,
  m.mid, m.mamt, m.mamt_all, m.n_mtg, m.mdate, m.mtype, m.mloan, m.lname, m.f_mtg, m.f_cash,
  x.hid, x.tier hmda_tier,
  h.yr hmda_yr, h.lender_id, h.lei, h.tract11, h.amt hmda_amt, h.amt_unit, h.lien, h.loan_type, h.occ_pre, h.occ_post,
  h.prop_type_pre, h.dwelling_post, h.purchaser_type, h.income_k, h.rate, h.prop_value, h.cltv,
  h.race_pre, h.eth_pre, h.sex_pre, h.race_post, h.eth_post, h.sex_post, h.age_post
FROM lk.da_cl dc
LEFT JOIN lk.cl_mtg m USING (did)
LEFT JOIN lk.cl_hmda x USING (mid)
LEFT JOIN lk.hmda_linked h ON h.hid = x.hid;
.mode csv
SELECT coalesce(year(dsale)::VARCHAR, 'all') yr, count(*) n,
  avg(CASE WHEN mid IS NOT NULL THEN 1 ELSE 0 END) cl_mortgage, avg(CASE WHEN hid IS NOT NULL THEN 1 ELSE 0 END) hmda,
  avg(CASE WHEN buyer_match THEN 1 ELSE 0 END) da_tracked, avg(CASE WHEN origin_src IS NOT NULL THEN 1 ELSE 0 END) origin,
  avg(CASE WHEN hid IS NOT NULL AND buyer_match THEN 1 ELSE 0 END) hmda_and_tracked,
  avg(CASE WHEN hid IS NOT NULL AND origin_src IS NOT NULL THEN 1 ELSE 0 END) hmda_and_origin,
  avg(CASE WHEN hid IS NOT NULL AND origin_src IS NOT NULL THEN 1 ELSE 0 END) FILTER (resid AND indiv) hmda_and_origin_resind
FROM lk.linked GROUP BY ROLLUP (year(dsale)) ORDER BY year(dsale) NULLS LAST;
SELECT count(*) rows_, count(DISTINCT did) deeds FROM lk.linked;
