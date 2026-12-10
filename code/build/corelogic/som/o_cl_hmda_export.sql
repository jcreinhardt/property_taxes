-- Export of the deed -> CL mortgage -> HMDA link for Bouchet (o_linked.sql in code/build/dataaxle). Copy: scp -3 som:... bouchet1:/nfs/roberts/project/pi_johng/jr2728/ptax_link/import/
SET threads=8; SET memory_limit='28GB'; SET temp_directory='/home/jr2728/ptax_explore/tmp';
ATTACH '/home/jr2728/property_taxes/data/link.duckdb' AS lk (READ_ONLY);
.timer on
-- deed -> first mortgage (only deeds that have one)
COPY (SELECT did, mid, clip, mamt, mamt_all, n_mtg, mdate, mrec, mtype, mloan, lcode, lname, f_mtg, f_cash
      FROM lk.cl_purch WHERE mid IS NOT NULL) TO '/home/jr2728/ptax_explore/link/export/cl_mtg.parquet' (FORMAT parquet, COMPRESSION zstd);
COPY (SELECT * FROM lk.cl_hmda) TO '/home/jr2728/ptax_explore/link/export/cl_hmda.parquet' (FORMAT parquet, COMPRESSION zstd);
COPY (SELECT h.* FROM lk.hmda_purch h SEMI JOIN lk.cl_hmda x ON x.hid = h.hid) TO '/home/jr2728/ptax_explore/link/export/hmda_linked.parquet' (FORMAT parquet, COMPRESSION zstd);
