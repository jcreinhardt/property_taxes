-- Deeds of the border parcels (the dd block of m_border_parcels_tail.sql as a stand-alone step, so that the tail can also be
-- run on the laptop from the per-roll-year files: deeds.parquet is the only input that needs the database).
-- sbatch -p default_queue -c 4 --mem=24G -t 01:00:00 --wrap 'cd ~/ptax_explore; sed "s#__DIR__#$DIR#g" m_border_deeds.sql > $DIR/m_deeds.sql; ~/.local/bin/duckdb -c ".read $DIR/m_deeds.sql"'
SET temp_directory='/home/jr2728/ptax_explore/tmp'; SET preserve_insertion_order=false; SET threads=4; SET memory_limit='18GB';
ATTACH '/gpfs/project/corelogic_database/corelogic_public.db' AS cl (READ_ONLY);
.timer on
CREATE TEMP TABLE p AS SELECT clip FROM '__DIR__/parcel_list.parquet';
COPY (SELECT d.clip, year(d.sale_derived_date)::SMALLINT y, count(*) n_deeds,
       count(*) FILTER (WHERE al) n_al, arg_min(sale_amount, sale_derived_date) FILTER (WHERE al) price, month(min(sale_derived_date) FILTER (WHERE al))::TINYINT m,
       bool_or(coalesce(new_construction_indicator, false)) FILTER (WHERE al) newcon,
       bool_or(coalesce(foreclosure_reo_sale_indicator, false) OR coalesce(foreclosure_reo_indicator, false) OR coalesce(short_sale_indicator, false)) FILTER (WHERE al) distress
FROM (SELECT *, primary_category_code = 'A' AND NOT coalesce(interfamily_related_indicator, false) AND sale_amount > 10000 al
      FROM cl.ownertransfer WHERE sale_derived_date BETWEEN DATE '2012-01-01' AND DATE '2024-12-31' AND clip IS NOT NULL) d
     SEMI JOIN p ON d.clip = p.clip
GROUP BY d.clip, year(d.sale_derived_date)) TO '__DIR__/deeds.parquet' (FORMAT parquet, COMPRESSION zstd);
SELECT 'deeds' k, count(*) parcel_years, sum(n_deeds) deeds, sum(n_al) arms_length, count(DISTINCT clip) parcels FROM '__DIR__/deeds.parquet';
