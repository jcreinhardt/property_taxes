# validation/linked: checks on the move-and-purchase dataset

Checks run on the linked deed → CL mortgage → HMDA → Data Axle table (`lk.linked`, built by
`code/build/dataaxle/o_linked.sql`; see `code/build/dataaxle/README.md`) and on the SOM CL–HMDA link
(`code/build/corelogic/som/o_cl_hmda_link.sql`). SQL runs on the clusters; small aggregates are copied to
`output/validation/linked/`. Findings: `text/data_exploration/dataaxle.md` §4.56–4.59 and the 2026-12-09 notebook entries.

Bouchet (`cd ~/ptax_explore && sbatch $(~/ptax_explore/jobsize.sh 00:45:00) --job-name=X --time=00:45:00 run_sql.sbatch da_link/<file>.sql`;
the scripts start with `USE memory;` and attach `ptax_link/link.duckdb` read-only):
- `repeat_buyers.sql`: uniqueness of deed / mortgage / HMDA ids; Data Axle families on more than one deed, by timing and parcel (log only).
- `inc_levels.sql`: Data Axle `find` (primary family, first file after the sale) vs HMDA income → `inc_levels_stats.csv` (by deed year), `inc_levels_bins.csv` (20 quantile bins, both directions).
- `inc_changes.sql`: families with two consecutive HMDA-linked purchases > 1 year apart at different parcels; change in HMDA income vs change in `find` → `inc_changes_stats.csv`, `inc_changes_bins.csv` (percent and dollar changes).
- `inc_binscatters.R` (laptop, from the repository root): the three binscatter figures from the two `*_bins.csv`.

SOM (`sbatch som_tcja_ltv.sbatch` from `~/ptax_explore/tcja/`, with `sit_bins2016.csv` and `state_fips.csv` copied next to it):
- `som_tcja_ltv.sql`: back-of-envelope check of Lomonosov (2022, "The Impact of the TCJA on Residential Housing Choices"):
  loan / sale price by predicted itemisation status (2017 vs 2018 law), CL–HMDA linked owner-occupied purchases 2014–19 →
  `tcja_ltv.csv` (group × deed year means, US and NJ). `sit_bins2016.csv` = 2016 state × AGI-bin TAXSIM state income tax
  rates from `data/built/soi/soi_taxsim_bins.csv` (`atr_b / 100`).
