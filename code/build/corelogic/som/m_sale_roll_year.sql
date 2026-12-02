-- Roll year __Y__ of the sale-roll join (see m_sale_roll.sql). Generated per year by m_sale_roll.sbatch.
CREATE OR REPLACE TEMP TABLE r AS
SELECT t.clip, max(t.assessed_total_value) av, max(t.market_total_value) mv, max(t.total_tax_amount) bill,
       max(t.total_property_tax_rate_percent) rate_pct,
       any_value(coalesce(nullif(trim(t.tax_area_code), ''), nullif(trim(t.tax_rate_area_code), ''))) area,
       bool_or(coalesce(t.homestead_exempt_indicator, false)) hs,
       any_value(lpad(t.fips_code::VARCHAR, 5, '0') || left(t.census_id::VARCHAR, 6)) FILTER (WHERE length(t.census_id::VARCHAR) >= 6) tract_roll,
       any_value(t.property_indicator_code) pic_roll
FROM cl.tax t SEMI JOIN (SELECT DISTINCT clip FROM s WHERE y BETWEEN __Y__ - 2 AND __Y__ + 1) k ON t.clip = k.clip
WHERE t.tax_year = __Y__ GROUP BY t.clip;
COPY (SELECT s.clip, s.y, s.m, s.price, s.newcon, s.distress, s.pic, s.st, s.fips, s.tract, __Y__::SMALLINT roll_year, (__Y__ - s.y)::SMALLINT ofs,
             r.av, r.mv, r.bill, r.rate_pct, r.area, r.hs, r.tract_roll, r.pic_roll
      FROM s JOIN r ON s.clip = r.clip WHERE s.y BETWEEN __Y__ - 2 AND __Y__ + 1)
  TO '__DIR__/sale_roll___Y__.parquet' (FORMAT parquet, COMPRESSION zstd);
SELECT roll_year, ofs, count(*) n, count(mv) n_mv, avg((av > 0)::INT) sh_av, avg((bill > 0)::INT) sh_bill, avg((tract_roll = tract)::INT) sh_same_tract
FROM '__DIR__/sale_roll___Y__.parquet' GROUP BY ALL ORDER BY ofs;
