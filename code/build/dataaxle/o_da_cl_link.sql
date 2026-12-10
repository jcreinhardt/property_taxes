-- Data Axle <-> CoreLogic deed lookup (Bouchet, full data). Run with ~/ptax_explore/run_sql.sbatch (corelogic.db attached READ_ONLY as cl).
-- Universe: priced arm's-length deeds 2012-2024 (same filters as cl_purch on SOM). Names compared only as hashes, in-query.
-- Writes table da_cl into our own DB /nfs/roberts/project/pi_johng/jr2728/ptax_link/link.duckdb (never under /nfs/roberts/pi/).
USE memory;
SET preserve_insertion_order=false;
ATTACH '/nfs/roberts/project/pi_johng/jr2728/ptax_link/link.duckdb' AS lk;
CREATE OR REPLACE MACRO hn(x) AS CASE WHEN coalesce(trim(x), '') <> '' THEN hash(upper(trim(x))) END;
CREATE OR REPLACE MACRO nu(u) AS nullif(regexp_replace(upper(trim(coalesce(u,''))), '^(UNIT|APT|STE|#)\s*|[^A-Z0-9]', '', 'g'), '');
CREATE OR REPLACE MACRO ak(z, s, h) AS CASE WHEN coalesce(trim(h),'') <> '' AND coalesce(trim(s),'') <> '' AND length(trim(z)) >= 5
  THEN hash(left(trim(z),5), upper(trim(s)), upper(trim(h))) END;
-- 1. deeds
CREATE TEMP TABLE d AS
SELECT clip, owner_transfer_composite_transaction_id did, sale_derived_date dsale, sale_amount, lpad(fips_code::VARCHAR,5,'0') cty5,
  coalesce(property_indicator_code IN (10,11,21,22), false) resid, NOT coalesce(buyer_1_corporate_indicator,false) indiv,
  coalesce(property_indicator_code = 10, false) sfr,
  hn(buyer_1_last_name) b1_ln, hn(buyer_2_last_name) b2_ln, hn(seller_1_last_name) s1_ln,
  ak(deed_situs_zip_code, deed_situs_street_name, deed_situs_house_number) dbkey, nu(deed_situs_unit_number) dunit,
  nullif(left(trim(deed_situs_zip_code),5),'') dzip,
  ak(buyer_mailing_zip_code, buyer_mailing_street_name, buyer_mailing_house_number) mbkey, nullif(left(trim(buyer_mailing_zip_code),5),'') mzip
FROM cl.ownertransfer
WHERE primary_category_code = 'A' AND NOT coalesce(interfamily_related_indicator,false) AND sale_amount > 0
  AND year(sale_derived_date) BETWEEN 2012 AND 2024;
-- 2. tax-roll situs address of the parcel (round 2 address), latest roll year
CREATE TEMP TABLE tk AS
SELECT t.clip, arg_max(ak(situs_zip_code, situs_street_name, situs_house_number), tax_year) tbkey, arg_max(nu(situs_unit_number), tax_year) tunit
FROM cl.tax t SEMI JOIN (SELECT DISTINCT clip FROM d) dd ON dd.clip = t.clip
WHERE ak(situs_zip_code, situs_street_name, situs_house_number) IS NOT NULL GROUP BY t.clip;
-- 3. Data Axle file cut-offs (max recency_date per annual file; 2022 from the quarterly-based replacement)
CREATE TEMP TABLE cut AS SELECT * FROM (VALUES (2006, DATE '2006-04-01'), (2007, DATE '2007-03-01'), (2008, DATE '2008-03-01'),
  (2009, DATE '2009-03-01'), (2010, DATE '2010-04-01'), (2011, DATE '2011-03-01'), (2012, DATE '2012-03-01'), (2013, DATE '2013-03-01'),
  (2014, DATE '2014-03-01'), (2015, DATE '2015-04-01'), (2016, DATE '2016-06-01'), (2017, DATE '2017-05-01'), (2018, DATE '2018-07-01'),
  (2019, DATE '2019-06-01'), (2020, DATE '2020-06-01'), (2021, DATE '2021-06-01'), (2022, DATE '2022-07-01'), (2023, DATE '2023-06-01')) t(ry, cutoff);
-- 4. primary families at the deed / tax addresses, files 2012-2023 (2022 = replacement)
CREATE TEMP TABLE keys AS SELECT dbkey bkey FROM d WHERE dbkey IS NOT NULL UNION SELECT tbkey FROM tk WHERE tbkey IS NOT NULL;
CREATE TEMP TABLE a AS
SELECT family_id, record_year ry, hash(lpad(zip::VARCHAR,5,'0'), upper(trim(street_name)), upper(trim(house_num))) bkey, nu(unit_num) unit,
  hn(last_name_1) ln_1, hn(last_name_2) ln_2, hn(last_name_3) ln_3, hn(last_name_4) ln_4, hn(last_name_5) ln_5,
  list_filter([individual_id_1, individual_id_2, individual_id_3, individual_id_4, individual_id_5], lambda x: x IS NOT NULL) pids
FROM cl.dataaxle_annual
WHERE primary_family_ind AND address_type = 'S' AND coalesce(trim(house_num),'') <> '' AND coalesce(trim(street_name),'') <> ''
  AND zip IS NOT NULL AND record_year BETWEEN 2012 AND 2023 AND record_year <> 2022
  AND hash(lpad(zip::VARCHAR,5,'0'), upper(trim(street_name)), upper(trim(house_num))) IN (SELECT bkey FROM keys)
UNION ALL
SELECT family_id, 2022, bkey, nu(unit_num), ln_1, ln_2, ln_3, ln_4, ln_5,
  list_filter([individual_id_1, individual_id_2, individual_id_3, individual_id_4, individual_id_5], lambda x: x IS NOT NULL)
FROM read_parquet('/home/jr2728/ptax_explore/samples/da_annual_2022_from_quarters/state=*/*.parquet', hive_partitioning = true, union_by_name = true)
WHERE primary_family_ind AND address_type = 'S' AND bkey IN (SELECT bkey FROM keys);
CREATE TEMP TABLE ab AS SELECT bkey, ry, count(*) n_prim FROM a GROUP BY ALL;
-- 5. post-sale match: files whose cut-off is 0-24 months after the sale; round 1 deed address, round 2 tax-roll address;
--    unit must match if the deed/roll has one, else exactly one primary family in the building; one primary family per deed x file
CREATE TEMP TABLE r1 AS
SELECT d.did, a.ry, a.family_id, a.pids, a.bkey hbkey, a.ln_1, a.ln_2, a.ln_3, a.ln_4, a.ln_5, 1 rnd
FROM d JOIN a ON a.bkey = d.dbkey JOIN ab ON ab.bkey = a.bkey AND ab.ry = a.ry JOIN cut c ON c.ry = a.ry
WHERE c.cutoff > d.dsale AND c.cutoff <= d.dsale + INTERVAL 24 MONTH
  AND ((d.dunit IS NOT NULL AND a.unit = d.dunit) OR (d.dunit IS NULL AND ab.n_prim = 1));
CREATE TEMP TABLE r2 AS
SELECT d.did, a.ry, a.family_id, a.pids, a.bkey hbkey, a.ln_1, a.ln_2, a.ln_3, a.ln_4, a.ln_5, 2 rnd
FROM d JOIN tk USING (clip) JOIN a ON a.bkey = tk.tbkey JOIN ab ON ab.bkey = a.bkey AND ab.ry = a.ry JOIN cut c ON c.ry = a.ry
WHERE tk.tbkey IS DISTINCT FROM d.dbkey AND c.cutoff > d.dsale AND c.cutoff <= d.dsale + INTERVAL 24 MONTH
  AND ((tk.tunit IS NOT NULL AND a.unit = tk.tunit) OR (tk.tunit IS NULL AND ab.n_prim = 1))
  AND NOT EXISTS (SELECT 1 FROM r1 WHERE r1.did = d.did AND r1.ry = a.ry);
-- keep the earliest file whose primary family carries a buyer surname, else the earliest file
CREATE TEMP TABLE post AS
SELECT m.did, m.ry post_ry, date_diff('month', d.dsale, c.cutoff) post_lag_m, m.rnd post_rnd, m.family_id post_family_id, m.pids post_pids, m.hbkey,
  list_has_any([m.ln_1, m.ln_2, m.ln_3, m.ln_4, m.ln_5], list_filter([d.b1_ln, d.b2_ln], lambda x: x IS NOT NULL)) buyer_match,
  list_has_any([m.ln_1, m.ln_2, m.ln_3, m.ln_4, m.ln_5], list_filter([d.s1_ln], lambda x: x IS NOT NULL)) seller_match
FROM (SELECT * FROM r1 UNION ALL SELECT * FROM r2) m JOIN d USING (did) JOIN cut c ON c.ry = m.ry
QUALIFY count(*) OVER (PARTITION BY m.did, m.ry) = 1
  AND row_number() OVER (PARTITION BY m.did ORDER BY buyer_match DESC, m.ry) = 1;
-- 6. earlier addresses of tracked buyers (surname match): every record of the family id or of any of its persons, any address,
--    files 2006-2023 with cut-off before the sale; keep the latest one at another building
CREATE TEMP TABLE tf AS SELECT DISTINCT post_family_id fid FROM post WHERE buyer_match;
CREATE TEMP TABLE tp AS SELECT DISTINCT unnest(post_pids) pid FROM post WHERE buyer_match;
CREATE TEMP TABLE fp AS
SELECT family_id, record_year ry,
  CASE WHEN address_type = 'S' AND coalesce(trim(house_num),'') <> '' AND coalesce(trim(street_name),'') <> '' AND zip IS NOT NULL
       THEN hash(lpad(zip::VARCHAR,5,'0'), upper(trim(street_name)), upper(trim(house_num))) END bkey,
  lpad(zip::VARCHAR,5,'0') zip5, TRY_CAST(ge_census_state_2010 AS INT)*1000 + TRY_CAST(ge_als_county_code_2010 AS INT) cty,
  ge_latitude_2010 lat, ge_longitude_2010 lon,
  list_filter([individual_id_1, individual_id_2, individual_id_3, individual_id_4, individual_id_5], lambda x: x IS NOT NULL) pids
FROM cl.dataaxle_annual
WHERE record_year <> 2022 AND (family_id IN (SELECT fid FROM tf)
   OR individual_id_1 IN (SELECT pid FROM tp) OR individual_id_2 IN (SELECT pid FROM tp) OR individual_id_3 IN (SELECT pid FROM tp)
   OR individual_id_4 IN (SELECT pid FROM tp) OR individual_id_5 IN (SELECT pid FROM tp))
UNION ALL
SELECT family_id, 2022, bkey, lpad(zip::VARCHAR,5,'0'), NULL::INT, ge_latitude_2010, NULL::DOUBLE,
  list_filter([individual_id_1, individual_id_2, individual_id_3, individual_id_4, individual_id_5], lambda x: x IS NOT NULL)
FROM read_parquet('/home/jr2728/ptax_explore/samples/da_annual_2022_from_quarters/state=*/*.parquet', hive_partitioning = true, union_by_name = true)
WHERE family_id IN (SELECT fid FROM tf)
   OR individual_id_1 IN (SELECT pid FROM tp) OR individual_id_2 IN (SELECT pid FROM tp) OR individual_id_3 IN (SELECT pid FROM tp)
   OR individual_id_4 IN (SELECT pid FROM tp) OR individual_id_5 IN (SELECT pid FROM tp);
CREATE TEMP TABLE fpc AS SELECT fp.*, c.cutoff FROM fp JOIN cut c USING (ry) WHERE fp.bkey IS NOT NULL;
CREATE TEMP TABLE bp AS SELECT DISTINCT did, unnest(post_pids) pid FROM post WHERE buyer_match;
CREATE TEMP TABLE fpp AS SELECT DISTINCT f.*, unnest(f.pids) pid FROM fpc f;
CREATE TEMP TABLE hits AS
SELECT p.did, f.ry, f.bkey, f.zip5, f.cty, f.lat, f.lon, f.cutoff, true via_fam
FROM post p JOIN d USING (did) JOIN fpc f ON f.family_id = p.post_family_id
WHERE p.buyer_match AND f.cutoff < d.dsale AND f.bkey <> p.hbkey
UNION ALL
SELECT bp.did, f.ry, f.bkey, f.zip5, f.cty, f.lat, f.lon, f.cutoff, false
FROM bp JOIN post p USING (did) JOIN d USING (did) JOIN fpp f ON f.pid = bp.pid
WHERE f.cutoff < d.dsale AND f.bkey <> p.hbkey;
CREATE TEMP TABLE prior AS
SELECT did, arg_max(ry, cutoff) prior_ry, arg_max(bkey, cutoff) prior_bkey, arg_max(zip5, cutoff) prior_zip,
  arg_max(cty, cutoff) prior_cty, arg_max(lat, cutoff) prior_lat, arg_max(lon, cutoff) prior_lon, arg_max(via_fam, cutoff) prior_via_fam
FROM hits GROUP BY did;
-- 7. lookup table: one row per deed. Origin (past address) = earlier Data Axle address (round 1), else the deed's buyer mailing
--    address if complete and not the property (round 2).
CREATE OR REPLACE TABLE lk.da_cl AS
SELECT d.did, d.clip, d.dsale, d.sale_amount, d.cty5, d.resid, d.indiv, d.sfr, d.dzip,
  p.post_ry, p.post_lag_m, p.post_rnd, p.post_family_id, p.post_pids, coalesce(p.buyer_match, false) buyer_match, coalesce(p.seller_match, false) seller_match,
  r.prior_ry, r.prior_zip, r.prior_cty, r.prior_lat, r.prior_lon, r.prior_via_fam,
  (d.mbkey IS NOT NULL AND d.dbkey IS NOT NULL AND d.mbkey <> d.dbkey) mail_diff, d.mzip,
  CASE WHEN r.did IS NOT NULL THEN 'DA' WHEN d.mbkey IS NOT NULL AND d.dbkey IS NOT NULL AND d.mbkey <> d.dbkey THEN 'mail' END origin_src,
  CASE WHEN r.did IS NOT NULL THEN r.prior_zip WHEN d.mbkey IS NOT NULL AND d.dbkey IS NOT NULL AND d.mbkey <> d.dbkey THEN d.mzip END origin_zip,
  CASE WHEN r.did IS NOT NULL AND d.mbkey IS NOT NULL AND d.dbkey IS NOT NULL AND d.mbkey <> d.dbkey THEN r.prior_bkey = d.mbkey END origin_sources_agree
FROM d LEFT JOIN post p USING (did) LEFT JOIN prior r USING (did);
.mode csv
SELECT year(dsale) yr, count(*) n, avg(CASE WHEN post_ry IS NOT NULL THEN 1 ELSE 0 END) da_matched, avg(CASE WHEN buyer_match THEN 1 ELSE 0 END) tracked,
  avg(CASE WHEN prior_ry IS NOT NULL THEN 1 ELSE 0 END) prior_da, avg(CASE WHEN origin_src IS NOT NULL THEN 1 ELSE 0 END) origin_any,
  avg(CASE WHEN origin_src IS NOT NULL THEN 1 ELSE 0 END) FILTER (resid AND indiv) origin_any_resind,
  avg(CASE WHEN prior_ry IS NOT NULL THEN 1 ELSE 0 END) FILTER (buyer_match) prior_given_tracked
FROM lk.da_cl GROUP BY ROLLUP (1) ORDER BY 1 NULLS LAST;
