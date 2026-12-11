USE memory;
.bail on
ATTACH '/nfs/roberts/project/pi_johng/jr2728/ptax_link/link.duckdb' AS lk (READ_ONLY);
SELECT count(*) n, count(DISTINCT did) deeds, count(hid) n_hid, count(DISTINCT hid) hids, count(mid) n_mid, count(DISTINCT mid) mids FROM lk.linked;
-- tracked buyers: Data Axle family with the buyer surname
CREATE TEMP TABLE t AS SELECT did, clip, dsale, sale_amount, post_family_id fid, post_ry, hid IS NOT NULL has_hmda, resid AND indiv ri FROM lk.linked WHERE buyer_match;
CREATE TEMP TABLE g AS SELECT fid, count(*) n, count(DISTINCT clip) nclip, count(DISTINCT dsale) ndates, max(dsale) - min(dsale) span_d,
  count(DISTINCT post_ry) nry FROM t GROUP BY fid;
SELECT count(*) families, sum(n) deeds, avg(CASE WHEN n > 1 THEN 1 ELSE 0 END) fam_multi, sum(CASE WHEN n > 1 THEN n ELSE 0 END) / sum(n) deeds_in_multi FROM g;
SELECT least(n, 6) n_deeds, count(*) families, sum(n) deeds FROM g GROUP BY 1 ORDER BY 1;
-- among multi-deed families: same day / same file / different parcels over time
SELECT CASE WHEN ndates = 1 THEN 'all same sale date' WHEN span_d <= 365 THEN 'within 1 year' ELSE 'spread over > 1 year' END kind,
  CASE WHEN nclip = 1 THEN 'same parcel' ELSE 'different parcels' END parcels, count(*) families, sum(n) deeds
FROM g WHERE n > 1 GROUP BY ALL ORDER BY 4 DESC;
-- same family assigned to several deeds in the same post file (one household cannot be the primary family at two addresses)
SELECT count(*) fam_file_dups, sum(k) deeds FROM (SELECT fid, post_ry, count(DISTINCT clip) k FROM t GROUP BY ALL HAVING k > 1);
-- with HMDA only (the paper-style sample)
SELECT count(*) deeds, count(DISTINCT fid) families, 1 - count(DISTINCT fid) / count(*) dup_share FROM t WHERE has_hmda;
