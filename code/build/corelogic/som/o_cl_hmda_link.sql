-- CoreLogic priced arm's-length deeds 2012-24 -> first linked CL mortgage -> HMDA LAR record. Writes only to our own DB.
SET threads=16; SET memory_limit='110GB'; SET preserve_insertion_order=false; SET temp_directory='/home/jr2728/ptax_explore/tmp';
ATTACH '/gpfs/project/corelogic_database/corelogic_public.db' AS cl (READ_ONLY);
ATTACH '/home/jr2728/property_taxes/data/link.duckdb' AS lk;
.bail on
.timer on
-- 1. deed universe + first mortgage recorded with the deed (CoreLogic's composite-id link)
CREATE OR REPLACE TABLE lk.cl_purch AS
WITH d AS (
  SELECT clip, owner_transfer_composite_transaction_id did, lpad(fips_code::VARCHAR,5,'0') cty5, sale_derived_date dsale,
    sale_derived_recording_date drec, sale_amount,
    coalesce(property_indicator_code IN (10, 11, 21, 22), false) resid, NOT coalesce(buyer_1_corporate_indicator, false) indiv,
    coalesce(mortgage_purchase_indicator,false) f_mtg, coalesce(cash_purchase_indicator,false) f_cash
  FROM cl.ownertransfer
  WHERE year(sale_derived_date) BETWEEN 2012 AND 2024 AND primary_category_code = 'A'
    AND NOT coalesce(interfamily_related_indicator, false) AND sale_amount > 0
), m AS (
  SELECT left(mortgage_composite_transaction_id, 18) dk, mortgage_composite_transaction_id mid, mortgage_sequence_number seq,
    mortgage_amount mamt, mortgage_date mdate, mortgage_recording_date mrec, mortgage_type_code mtype, mortgage_loan_type_code mloan,
    nullif(trim(lender_company_code),'') lcode, nullif(upper(trim(lender_company_name)),'') lname,
    count(*) OVER (PARTITION BY left(mortgage_composite_transaction_id, 18)) n_mtg,
    sum(mortgage_amount) OVER (PARTITION BY left(mortgage_composite_transaction_id, 18)) mamt_all
  FROM cl.mortgage WHERE year(mortgage_recording_date) BETWEEN 2011 AND 2025
  QUALIFY row_number() OVER (PARTITION BY left(mortgage_composite_transaction_id, 18) ORDER BY mortgage_sequence_number) = 1
)
SELECT d.*, m.* EXCLUDE (dk), year(coalesce(m.mdate, m.mrec)) myr, year(m.mrec) ryr, coalesce(m.lcode, m.lname) lkey
FROM d LEFT JOIN m ON m.dk = d.did;
-- 2. every tract the parcel has in any tax roll year (rolls switch 2010 -> 2020 tracts at different times)
CREATE OR REPLACE TABLE lk.clip_tract AS
SELECT DISTINCT t.clip, lpad(t.fips_code::VARCHAR,5,'0') || left(t.census_id,6) tract11
FROM cl.tax t SEMI JOIN (SELECT DISTINCT clip FROM lk.cl_purch WHERE mamt > 0) p ON p.clip = t.clip
WHERE t.census_id IS NOT NULL AND length(t.census_id) >= 6;
-- 3. candidates: first-lien HMDA purchase originations in one of the parcel's tracts, same origination or recording year,
--    CL amount inside the HMDA reporting bin ($1k rounding to 2017, $10k bins from 2018)
CREATE OR REPLACE TABLE lk.cand AS
SELECT DISTINCT p.mid, h.hid, h.yr, h.lender_id, p.lkey, CASE WHEN h.yr <= 2017 THEN 'pre' ELSE 'post' END regime
FROM lk.cl_purch p JOIN lk.clip_tract ct USING (clip)
JOIN lk.hmda_purch h ON h.tract11 = ct.tract11 AND h.lien = 1 AND h.yr IN (p.myr, p.ryr)
 AND ((h.amt_unit = 1000 AND abs(p.mamt - h.amt) <= 500) OR (h.amt_unit = 10000 AND p.mamt >= h.amt - 5000 AND p.mamt < h.amt + 5000))
WHERE p.mamt > 0;
-- 4. lender crosswalk learned from loans with exactly one candidate: CL lender key x HMDA lender id per regime,
--    kept if >= 20 such loans and >= 10% of that CL lender's single-candidate loans
CREATE OR REPLACE TABLE lk.lender_xw AS
WITH u AS (SELECT * FROM lk.cand WHERE lkey IS NOT NULL QUALIFY count(*) OVER (PARTITION BY mid) = 1),
c AS (SELECT lkey, regime, lender_id, count(*) n FROM u GROUP BY ALL)
SELECT *, n / sum(n) OVER (PARTITION BY lkey, regime) shr FROM c QUALIFY n >= 20 AND shr >= 0.10;
-- 5. CL interest rate of the linked mortgage (2018+ HMDA reports the exact rate; used only to break ties)
CREATE OR REPLACE TABLE lk.cl_rate AS
SELECT m.mortgage_composite_transaction_id mid, any_value(m.mortgage_interest_rate) crate
FROM cl.mortgage m SEMI JOIN (SELECT mid FROM lk.cl_purch WHERE year(dsale) >= 2017 AND mamt > 0) p ON p.mid = m.mortgage_composite_transaction_id
WHERE year(m.mortgage_recording_date) >= 2016 AND m.mortgage_interest_rate > 0 GROUP BY 1;
-- 6. lookup table, matched in stages. Start set per CL loan: its lender-confirmed candidates if its CL lender has a crosswalk
--    entry (base tier L), else all its candidates (U). Then tie-break filters in order, each skipped if it would leave no candidate:
--    R same interest rate (2018+; CL rounds to 2 decimals: |diff| <= 0.005), V CL sale price inside the HMDA property-value $10k bin
--    (2018+), C same combined LTV within 0.5 pt (2018+; CL = all mortgages recorded with the deed / sale price). A loan is linked at
--    the first stage that leaves exactly one candidate (tier = base + stage letter: L, LR, LV, LC, U, UR, UV, UC).
--    Stages are taken in order, each using only HMDA records not taken by an earlier stage, one-to-one within the stage.
CREATE OR REPLACE TEMP TABLE k AS
WITH xwl AS (SELECT DISTINCT lkey, regime FROM lk.lender_xw)
SELECT c.mid, c.hid, c.yr, c.regime, x.lender_id IS NOT NULL lender_ok, w.lkey IS NOT NULL has_xw,
  CASE WHEN c.regime = 'post' THEN abs(r.crate - h.rate) <= 0.0051 END f_r,
  CASE WHEN c.regime = 'post' AND h.prop_value > 0 THEN p.sale_amount >= h.prop_value - 5000 AND p.sale_amount < h.prop_value + 5000 END f_v,
  CASE WHEN c.regime = 'post' AND h.cltv > 0 THEN abs(100 * p.mamt_all / p.sale_amount - h.cltv) <= 0.5 END f_c
FROM lk.cand c
JOIN lk.cl_purch p ON p.mid = c.mid
JOIN lk.hmda_purch h ON h.hid = c.hid
LEFT JOIN lk.cl_rate r ON r.mid = c.mid
LEFT JOIN lk.lender_xw x ON x.lkey = c.lkey AND x.regime = c.regime AND x.lender_id = c.lender_id
LEFT JOIN xwl w ON w.lkey = c.lkey AND w.regime = c.regime;
CREATE OR REPLACE TEMP TABLE s0 AS
SELECT * FROM k WHERE lender_ok OR NOT has_xw;
CREATE OR REPLACE TEMP TABLE s1 AS
SELECT *, CASE WHEN count(*) FILTER (coalesce(f_r,false)) OVER w > 0 THEN coalesce(f_r,false) ELSE true END in1 FROM s0 WINDOW w AS (PARTITION BY mid);
CREATE OR REPLACE TEMP TABLE s2 AS
SELECT *, CASE WHEN count(*) FILTER (in1 AND coalesce(f_v,false)) OVER w > 0 THEN in1 AND coalesce(f_v,false) ELSE in1 END in2 FROM s1 WINDOW w AS (PARTITION BY mid);
CREATE OR REPLACE TEMP TABLE s3 AS
SELECT *, CASE WHEN count(*) FILTER (in2 AND coalesce(f_c,false)) OVER w > 0 THEN in2 AND coalesce(f_c,false) ELSE in2 END in3 FROM s2 WINDOW w AS (PARTITION BY mid);
CREATE OR REPLACE TEMP TABLE st AS
SELECT *, count(*) OVER w n0, count(*) FILTER (in1) OVER w n1, count(*) FILTER (in2) OVER w n2, count(*) FILTER (in3) OVER w n3,
  CASE WHEN lender_ok THEN 'L' ELSE 'U' END base FROM s3 WINDOW w AS (PARTITION BY mid);
CREATE OR REPLACE TABLE lk.cl_hmda (mid VARCHAR, hid VARCHAR, yr SMALLINT, tier VARCHAR, n0 BIGINT, n1 BIGINT, n2 BIGINT, n3 BIGINT);
INSERT INTO lk.cl_hmda SELECT mid, hid, yr, base, n0, n1, n2, n3 FROM st WHERE n0 = 1
  QUALIFY count(*) OVER (PARTITION BY hid) = 1;
INSERT INTO lk.cl_hmda SELECT mid, hid, yr, base || 'R', n0, n1, n2, n3 FROM st
  WHERE n0 >= 2 AND n1 = 1 AND in1 AND hid NOT IN (SELECT hid FROM lk.cl_hmda) QUALIFY count(*) OVER (PARTITION BY hid) = 1;
INSERT INTO lk.cl_hmda SELECT mid, hid, yr, base || 'V', n0, n1, n2, n3 FROM st
  WHERE n1 >= 2 AND n2 = 1 AND in2 AND hid NOT IN (SELECT hid FROM lk.cl_hmda) QUALIFY count(*) OVER (PARTITION BY hid) = 1;
INSERT INTO lk.cl_hmda SELECT mid, hid, yr, base || 'C', n0, n1, n2, n3 FROM st
  WHERE n2 >= 2 AND n3 = 1 AND in3 AND hid NOT IN (SELECT hid FROM lk.cl_hmda) QUALIFY count(*) OVER (PARTITION BY hid) = 1;
-- diagnostics: o_cl_hmda_diag.sql
.mode csv
SELECT regime, count(DISTINCT lkey) cl_lenders, count(*) pairs, sum(n) n FROM lk.lender_xw GROUP BY 1;
