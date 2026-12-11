# build/dataaxle: Data Axle conversions and migration extracts (Bouchet)

Everything here runs on Bouchet against `corelogic.db` (read-only) or the raw quarterly files; nothing is written under
`/nfs/roberts/pi/`. See `.claude/skills/dataaxle` for what a family and a move are.

- Quarterly files → typed parquet on scratch: `make_quarter_sql.py YEAR Month > sql/convert_YYYY_MM.sql` (generated SQL is
  ignored by git; the two 2019 June files are hand-edited examples), run with `run_quarter_array.sbatch` over
  `quarters.txt` (`_2024` variants for the 2024 layout). `annual_2022_from_quarters.sql` replaces the truncated 2022 annual file.
- Move-outs and family moves for the border designs: `g_moveout_bkey_1pct.sql` (address-level, 1% building sample),
  `m_moveout_tract_1pct.sql` / `m_moveout_tract_full.sql` (tract × year), `f_family_moves_1pct.sql` /
  `f_family_moves_full.sql` (origin–destination of cross-border moves). Output goes to `data/built/dataaxle/border_moveout/`.
- Border addresses for the parcel-level border event studies (`designs/border_parcel`, design note §8/§9): `n_border_addresses.sql` → `units_dataaxle.parquet` (Bouchet `~/ptax_explore/border_units/`, copy in `data/built/dataaxle/border_units/`; 1% test `da_n_test.sql` on `da_bld1pct.parquet`). One row per good residential street address (`address_type = 'S'`, house number and street name filled, `location_type` not R/N) whose modal 2010 tract is within 35 mi of its own state's line (`~/ptax_explore/geo/border_tracts35.csv` from `data/built/geo/iv_tract_side_ownstate.rds`, both sides): `uid` = hash of (ZIP5, house number, pre-dir, street name, suffix, post-dir, unit number) as a string (not `location_id`, which is the primary family's id and changes with it); `lat, lon` = modal coordinate over the annual files, NA if the address's coordinates span more than 500 m; `st, fips, tract`; covariates NA; `ind_hh_turnover_<t>` = 1 if the primary `family_id` in annual file `t` differs from the primary `family_id` at the same address in file `t−1`, 0 if the same, NA if the address is absent from either file or has 0 or 2+ primary families in one of them. `t` is the `record_year` of the later file: 2013 … 2021 and 2023 from `cl.dataaxle_annual`, 2022 from the quarterly rebuild (`~/ptax_explore/samples/da_annual_2022_from_quarters/`). File cut-offs: 2012-03, 2013-03, 2014-03, 2015-04, 2016-06, 2017-05, 2018-07, 2019-06, 2020-06, 2021-06, 2022-07, 2023-06, so `ind_hh_turnover_2016` and `_2018` cover 14 months, `_2019` 11. Extras: `n_years, first_year, last_year, location_type, span_m, high, pair`. Per-year intermediates `da_ay_YYYY.parquet` (address × file: primary family id, number of primary families, coordinates, tract; 2.7–3.2 GB each) were moved to scratch `/nfs/roberts/scratch/pi_csl53/jr2728/border_units/` (home quota; purged after 30 days) — the script writes them to `~/ptax_explore/border_units/`. No events file.
- Move-and-purchase dataset (2026-12-09; goal in `text/data_exploration/dataaxle.md` §4.55): own DuckDB
  `/nfs/roberts/project/pi_johng/jr2728/ptax_link/link.duckdb` (project space; home is near quota). `o_da_cl_link.sql` (run with
  `~/ptax_explore/run_sql.sbatch`, ~8 min at 16c/320G) → `da_cl`: one row per priced arm's-length deed 2012–2024 with the Data Axle
  primary family at the address in the first file 0–24 months after the sale (deed address, then tax-roll address; unit rule; the
  earliest file whose primary family carries a buyer surname, else the earliest), surname flags, the family's person ids, its latest
  earlier address at another building (by family or person id, files 2006–2023, 2022 from the quarterly replacement), and the deed's
  buyer mailing address; `origin_src` = 'DA' (round 1) / 'mail' (round 2). `o_linked.sql` imports the SOM deed → CL mortgage → HMDA
  link (`code/build/corelogic/som/o_cl_hmda_link.sql`, exported to `ptax_link/import/*.parquet`) and writes `linked` (one row per deed).
  Run order (2026-12-09): on SOM `o_hmda_purch.sbatch` → `o_cl_hmda_link.sbatch` → `o_cl_hmda_export.sql` (parquet in
  `~/ptax_explore/link/export/`); copy the three parquet files to Bouchet `ptax_link/import/` (laptop relay
  `ssh som "cat F" | ssh bouchet1 "cat > F"`, ~1.7 GB for `cl_mtg`; check md5 on both ends); on Bouchet `o_da_cl_link.sql`, then
  `o_linked.sql` (job 36401097). Hosted on Bouchet only: `link.duckdb` there holds `da_cl`, `cl_mtg`, `cl_hmda`, `hmda_linked`, `linked`;
  the SOM `link.duckdb` holds the HMDA build tables (`hmda_purch`, `cl_purch`, `cand`, `lender_xw`, `cl_hmda`). Checks on `linked`:
  `code/validation/linked/`. Notebook: `notebook/2026-12-09-move-purchase-linked-dataset`.
