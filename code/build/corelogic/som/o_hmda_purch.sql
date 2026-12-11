-- HMDA originated home-purchase loans 2012-2024, one row per LAR record, into our own DB (never the CoreLogic DB)
SET threads=16; SET memory_limit='100GB'; SET temp_directory='/home/jr2728/ptax_explore/tmp';
ATTACH '/home/jr2728/property_taxes/data/link.duckdb' AS lk;
.timer on
CREATE OR REPLACE TABLE lk.hmda_purch AS
WITH pre AS (   -- 2012-2017: amounts in $000s (rounded), lender = agency + respondent id
  SELECT as_of_year::SMALLINT yr, agency_code || '-' || respondent_id lender_id, NULLIF(lei,'') lei,
    lpad(state_code,2,'0') || lpad(county_code,3,'0') cty5,
    lpad(state_code,2,'0') || lpad(county_code,3,'0') || lpad(round(TRY_CAST(census_tract_number AS DOUBLE)*100)::BIGINT::VARCHAR,6,'0') tract11,
    TRY_CAST(loan_amount_000s AS DOUBLE)*1000 amt, 1000 amt_unit,
    TRY_CAST(lien_status AS SMALLINT) lien, TRY_CAST(loan_type AS SMALLINT) loan_type,
    TRY_CAST(owner_occupancy AS SMALLINT) occ_pre, NULL::SMALLINT occ_post,
    TRY_CAST(property_type AS SMALLINT) prop_type_pre, NULL::VARCHAR dwelling_post,
    TRY_CAST(purchaser_type AS SMALLINT) purchaser_type, TRY_CAST(applicant_income_000s AS DOUBLE) income_k,
    NULL::DOUBLE rate, NULL::DOUBLE prop_value,
    applicant_race_1 race_pre, applicant_ethnicity eth_pre, applicant_sex sex_pre,
    NULL::VARCHAR race_post, NULL::VARCHAR eth_post, NULL::VARCHAR sex_post, NULL::VARCHAR age_post, NULL::DOUBLE cltv
  FROM read_csv('/gpfs/project/gpl_realestate/reverse_mortgages/raw_data/hmda/hmda_2007_2017.csv', header=true, all_varchar=true)
  WHERE as_of_year BETWEEN '2012' AND '2017' AND action_taken = '1' AND loan_purpose = '1'
), post AS (    -- 2018-2024: amount = midpoint of $10k bin, lender = LEI
  SELECT activity_year::SMALLINT yr, lei lender_id, lei, county_code cty5, census_tract tract11,
    TRY_CAST(loan_amount AS DOUBLE) amt, 10000 amt_unit,
    TRY_CAST(lien_status AS SMALLINT), TRY_CAST(loan_type AS SMALLINT),
    NULL::SMALLINT, TRY_CAST(occupancy_type AS SMALLINT),
    NULL::SMALLINT, derived_dwelling_category,
    TRY_CAST(purchaser_type AS SMALLINT), TRY_CAST(income AS DOUBLE),
    TRY_CAST(interest_rate AS DOUBLE), TRY_CAST(property_value AS DOUBLE),
    NULL, NULL, NULL, derived_race, derived_ethnicity, derived_sex, applicant_age, TRY_CAST(combined_loan_to_value_ratio AS DOUBLE)
  FROM read_csv([
      '/gpfs/project/gpl_realestate/reverse_mortgages/raw_data/hmda/2018_public_lar_frozen.csv',
      '/gpfs/project/gpl_realestate/reverse_mortgages/raw_data/hmda/2019_public_lar_frozen.csv',
      '/gpfs/project/gpl_realestate/reverse_mortgages/raw_data/hmda/2020_public_lar.csv',
      '/gpfs/project/gpl_realestate/reverse_mortgages/raw_data/hmda/2021_public_lar.csv',
      '/gpfs/project/gpl_realestate/reverse_mortgages/raw_data/hmda/2022_public_lar.csv',
      '/home/jr2728/property_taxes/data/hmda/2023_public_lar_csv.csv',
      '/home/jr2728/property_taxes/data/hmda/2024_public_lar_csv.csv'], header=true, all_varchar=true, union_by_name=true)
  WHERE action_taken = '1' AND loan_purpose = '1'
)
SELECT yr::VARCHAR || '-' || lpad((row_number() OVER (PARTITION BY yr ORDER BY lender_id, tract11, amt, lien, loan_type, income_k, rate, prop_value))::VARCHAR, 8, '0') hid, *
FROM (SELECT * FROM pre UNION ALL SELECT * FROM post);
SELECT yr, count(*) n, avg((lien=1)::INT) first_lien, avg((tract11 IS NULL OR tract11 IN ('NA',''))::INT) no_tract, count(DISTINCT lender_id) lenders
FROM lk.hmda_purch GROUP BY 1 ORDER BY 1;
