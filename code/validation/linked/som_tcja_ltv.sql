-- Back-of-envelope check of Lomonosov (2022): loan-to-price by predicted itemisation status, CL-HMDA linked purchases 2014-19
SET threads=16; SET memory_limit='100GB'; SET temp_directory='/home/jr2728/ptax_explore/tmp';
ATTACH '/gpfs/project/corelogic_database/corelogic_public.db' AS cl (READ_ONLY);
ATTACH '/home/jr2728/property_taxes/data/link.duckdb' AS lk (READ_ONLY);
.bail on
.timer on
-- 1. linked owner-occupied first-lien purchases of residential property by individuals, deed years 2014-19
CREATE TEMP TABLE s AS
SELECT p.did, p.clip, p.cty5, year(p.dsale) dyr, p.sale_amount, p.mamt, p.mamt_all, h.*
FROM lk.cl_purch p JOIN lk.cl_hmda l ON l.mid = p.mid JOIN lk.hmda_purch h ON h.hid = l.hid
WHERE year(p.dsale) BETWEEN 2014 AND 2019 AND p.resid AND p.indiv AND coalesce(h.occ_pre, h.occ_post) = 1 AND h.lien = 1;
SELECT count(*) n_linked FROM s;
-- 2. co-applicant present (proxy for joint filing): raw LAR rows re-keyed on every hmda_purch column, averaged over identical rows
CREATE TEMP TABLE hk AS
SELECT hid, md5(concat_ws('|', yr, lender_id, tract11, amt, lien, loan_type, occ_pre, occ_post, prop_type_pre, dwelling_post, purchaser_type,
  income_k, rate, prop_value, race_pre, eth_pre, sex_pre, race_post, eth_post, sex_post, age_post, cltv)) k FROM s;
CREATE TEMP TABLE raw AS
WITH pre AS (
  SELECT as_of_year::SMALLINT yr, agency_code || '-' || respondent_id lender_id,
    lpad(state_code,2,'0') || lpad(county_code,3,'0') || lpad(round(TRY_CAST(census_tract_number AS DOUBLE)*100)::BIGINT::VARCHAR,6,'0') tract11,
    TRY_CAST(loan_amount_000s AS DOUBLE)*1000 amt, TRY_CAST(lien_status AS SMALLINT) lien, TRY_CAST(loan_type AS SMALLINT) loan_type,
    TRY_CAST(owner_occupancy AS SMALLINT) occ_pre, NULL::SMALLINT occ_post, TRY_CAST(property_type AS SMALLINT) prop_type_pre, NULL::VARCHAR dwelling_post,
    TRY_CAST(purchaser_type AS SMALLINT) purchaser_type, TRY_CAST(applicant_income_000s AS DOUBLE) income_k, NULL::DOUBLE rate, NULL::DOUBLE prop_value,
    applicant_race_1 race_pre, applicant_ethnicity eth_pre, applicant_sex sex_pre, NULL::VARCHAR race_post, NULL::VARCHAR eth_post, NULL::VARCHAR sex_post,
    NULL::VARCHAR age_post, NULL::DOUBLE cltv, co_applicant_sex co
  FROM read_csv('/gpfs/project/gpl_realestate/reverse_mortgages/raw_data/hmda/hmda_2007_2017.csv', header=true, all_varchar=true)
  WHERE as_of_year BETWEEN '2014' AND '2017' AND action_taken = '1' AND loan_purpose = '1'
), post AS (
  SELECT activity_year::SMALLINT yr, lei, census_tract, TRY_CAST(loan_amount AS DOUBLE), TRY_CAST(lien_status AS SMALLINT), TRY_CAST(loan_type AS SMALLINT),
    NULL::SMALLINT, TRY_CAST(occupancy_type AS SMALLINT), NULL::SMALLINT, derived_dwelling_category, TRY_CAST(purchaser_type AS SMALLINT),
    TRY_CAST(income AS DOUBLE), TRY_CAST(interest_rate AS DOUBLE), TRY_CAST(property_value AS DOUBLE), NULL, NULL, NULL,
    derived_race, derived_ethnicity, derived_sex, applicant_age, TRY_CAST(combined_loan_to_value_ratio AS DOUBLE), co_applicant_sex
  FROM read_csv(['/gpfs/project/gpl_realestate/reverse_mortgages/raw_data/hmda/2018_public_lar_frozen.csv',
                 '/gpfs/project/gpl_realestate/reverse_mortgages/raw_data/hmda/2019_public_lar_frozen.csv'], header=true, all_varchar=true, union_by_name=true)
  WHERE action_taken = '1' AND loan_purpose = '1'
)
SELECT md5(concat_ws('|', yr, lender_id, tract11, amt, lien, loan_type, occ_pre, occ_post, prop_type_pre, dwelling_post, purchaser_type,
  income_k, rate, prop_value, race_pre, eth_pre, sex_pre, race_post, eth_post, sex_post, age_post, cltv)) k,
  avg(CASE WHEN co IN ('1','2','3','6') THEN 1.0 ELSE 0.0 END) joint
FROM (SELECT * FROM pre UNION ALL SELECT * FROM post) SEMI JOIN (SELECT DISTINCT yr FROM s) USING (yr) GROUP BY 1;
-- 3. property tax bill: first roll year after the sale year with a bill, else the sale year
CREATE TEMP TABLE pt AS
SELECT t.clip, s.did, arg_min(t.total_tax_amount, CASE WHEN t.tax_year = s.dyr + 1 THEN 0 WHEN t.tax_year = s.dyr + 2 THEN 1 ELSE 2 END) ptax
FROM cl.tax t JOIN s ON s.clip = t.clip AND t.tax_year BETWEEN s.dyr AND s.dyr + 2
WHERE t.total_tax_amount > 0 GROUP BY ALL;
-- 4. classify. Joint if co-applicant (joint >= 0.5). Income = HMDA income. State income tax = 2016 state x AGI-bin TAXSIM rate.
--    Mortgage interest at a fixed 80% LTV and 4% rate (keeps classification free of the actual loan, the outcome).
--    2017 law: itemise if PT + SIT + MI > 12,700 joint / 6,350 single. 2018 law: min(PT + SIT, 10,000) + MI > 24,000 / 12,000.
CREATE TEMP TABLE c AS
WITH b AS (
  SELECT s.*, coalesce(r.joint, 0) >= 0.5 jnt, pt.ptax, s.income_k * 1000 inc,
    s.income_k * 1000 * coalesce(sb.sit_rate, 0) sit, 0.8 * s.sale_amount * 0.04 mi
  FROM s JOIN hk USING (hid) LEFT JOIN raw r ON r.k = hk.k
  JOIN pt ON pt.did = s.did
  JOIN (SELECT * FROM read_csv('/home/jr2728/ptax_explore/tcja/state_fips.csv', types={'fips':'VARCHAR'})) sf ON sf.fips = left(s.cty5, 2)
  LEFT JOIN read_csv('/home/jr2728/ptax_explore/tcja/sit_bins2016.csv') sb ON sb.st = sf.st AND s.income_k * 1000 >= sb.lo AND s.income_k * 1000 < sb.hi
  WHERE s.income_k > 0 AND s.mamt > 0 AND s.mamt / s.sale_amount BETWEEN 0.05 AND 1.2
)
SELECT *, ptax + sit salt,
  ptax + sit + mi > CASE WHEN jnt THEN 12700 ELSE 6350 END it17,
  least(ptax + sit, 10000) + mi > CASE WHEN jnt THEN 24000 ELSE 12000 END it18,
  CASE WHEN NOT (ptax + sit + mi > CASE WHEN jnt THEN 12700 ELSE 6350 END) THEN 'N never itemise'
       WHEN NOT (least(ptax + sit, 10000) + mi > CASE WHEN jnt THEN 24000 ELSE 12000 END) THEN 'T1 stop itemising'
       WHEN ptax + sit > 10000 THEN 'T2 itemise, SALT > 10k'
       ELSE 'C itemise, SALT <= 10k' END grp,
  left(cty5, 2) = '34' nj
FROM b;
SELECT avg(CASE WHEN r_hit THEN 1 ELSE 0 END) coapp_found FROM (SELECT r.k IS NOT NULL r_hit FROM hk LEFT JOIN raw r USING (k));
COPY (SELECT nj, grp, dyr, count(*) n, avg(mamt / sale_amount) ltv, avg(ln(mamt)) lnloan, avg(ln(sale_amount)) lnprice,
             avg(jnt::INT) joint, median(inc) inc, median(ptax) ptax
      FROM c GROUP BY GROUPING SETS ((nj, grp, dyr), (grp, dyr)) ORDER BY 1, 2, 3) TO '/home/jr2728/ptax_explore/tcja/tcja_ltv.csv';
