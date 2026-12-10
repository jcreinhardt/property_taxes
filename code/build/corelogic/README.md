# build/corelogic: CoreLogic extracts (clusters) and the panels built from them

CoreLogic is read only on the clusters (`.claude/skills/bouchet`, `corelogic`, `duckdb`); the SQL here runs there and
its parquet output is copied to `data/built/corelogic/` (see `data/built/MANIFEST.md`).

- `som/`: SOM HPC jobs (`run_small.sbatch`, `*.sbatch` + `*.sql`): `a_extract16` / `b_layers` (2016 roll with Census
  layers), `e_border_*` (border parcels 1%), `f_border_sample` (per-side samples), `h_grid_eff`, `j_tract_eff` (grid and
  tract effective rates), `i_border_vacancy`, `k_panel*` (full-roll jurisdiction/tract panel 2012–2024), `l_yearbuilt*` (year-built and roll-entry counts per
  county × tract × year on the residential roll; written 2026-10-28, not yet run — `10` picks the files up if present), `juris_counts`,
  `l_hedonic_sales.sql` + `l_price_indices.R` + `l_price_indices.sbatch` (2026-10-30: all residential arm's-length sales
  2012–2024 with parcel attributes, then three price indices per tract / county / school district × year: median log price,
  repeat-sales index with parcel FE, hedonic index with state-specific attribute coefficients → `data/built/corelogic/price_indices/`),
  `m_sale_roll.sql` + `m_sale_roll_year.sql` + `m_sale_roll_wide.sql` + `m_sale_roll.sbatch` (2026-11-02: every sale of `sales_attr.parquet`
  joined to the roll of tax years y−1 .. y+2, one `cl.tax` scan per roll year → `~/ptax_explore/sale_roll/sale_roll_YYYY.parquet` on SOM, then
  one row per SFR/condo non-new, non-distress sale with the four offsets side by side → `data/built/corelogic/sale_roll/sale_wide.parquet`),
  `m_border_parcels.sql` + `m_border_parcels_year.sql` + `m_border_cellfit.R` + `m_border_parcels_tail.sql` + `m_border_deeds.sql` + `m_border_parcels.sbatch`
  (2026-11-03: the parcel-level border pull of `designs/border_parcel`: residential parcels within the 35-mi prefilter of a state line
  (`geo/border_points/grid_cells_35mi.csv` from `designs/border_parcel/00`), their roll rows 2011–2024, the nominal-rate fit samples and
  median-regression fits per cell × year × homestead group (Frisch-Newton; quality shares within 2/3/5%), deeds → yearly sale / turnover
  indicators, `border_parcels.parquet` + `border_events.parquet` → `data/built/corelogic/border_units/pull/`; 1% clip-hash test in `border_units_1pct/pull/`).
- `som/n_levy_regime.sbatch` (`n_levy_regime_head.sql`, `n_levy_regime_year.sql`; 2026-11-04): residential levy and AV per tax
  area × year 2012–2024, for all parcels and for the same parcels in t-1 and t → `data/built/corelogic/levyreg/`.
- `som/o_hmda_purch.sql` + `.sbatch`, `som/o_cl_hmda_link.sql` + `.sbatch`, `som/o_cl_hmda_diag.sql` (2026-12-09, step 2–3 of the
  move-and-purchase dataset): own DuckDB `~/property_taxes/data/link.duckdb` on SOM (never the CoreLogic DB). `hmda_purch`: HMDA
  originated home-purchase LAR records 2012–2024 (raw files in `/gpfs/project/gpl_realestate/reverse_mortgages/raw_data/hmda/`,
  2023–24 in `~/property_taxes/data/hmda/`), key `hid`. `cl_purch`: priced arm's-length deeds 2012–2024 + first mortgage recorded
  with the deed (composite-id link; `resid`, `indiv` flags), key `mid` = `mortgage_composite_transaction_id`. `clip_tract`: every
  tract a parcel has on any roll. `cand`: tract × year × amount-bin candidates. `lender_xw`: CL lender ↔ HMDA lender id learned from
  single-candidate loans. `cl_rate`: CL interest rate (filled for 5–10% from 2017). `cl_hmda`: the lookup table `mid` ↔ `hid`, matched in stages (start set: lender-confirmed
  candidates L, or all candidates U if the CL lender has no crosswalk entry; then tie-breaks R equal interest rate, V sale price in the HMDA
  property-value bin, C combined LTV within 0.5 pt (all 2018+); tier = base + stage letter; 1:1; `n0..n3` = candidates left after each stage).
  `hmda_purch` carries `cltv` (2018+); `cl_purch.mamt_all` = all mortgages recorded with the deed.
  `som/o_cl_hmda_export.sql` writes `cl_mtg`, `cl_hmda`, `hmda_linked` parquet for the Bouchet linked table (`build/dataaxle/o_linked.sql`).
- `bouchet/`: the same panel split in two windows for Bouchet (`k_panel_2012_2018.sql`, `k_panel_2019_2024.sql`),
  repeat sales (`r_repeat_sales.sql`), and the 1% / 10% building-sample parcel panels (`p_*.sql`) that the archived
  household study built and that `designs/exposure_did/11` and `build/geo/01, 03` still read.
- `10_county_tract_year_panels.R`: `kpanel/` → `county_year.rds`, `tract_year.rds` (sales medians, bills, assessment ratios, new-construction
  sale counts by year; year-built counts if `kpanel/roll_built_*.parquet` exist).
- `12_nominal_rates_by_cell.R`: median-regression nominal rate per tax-area cell from the SOM fit sample (`full/`, not on the laptop).
- `13_levy_regime.R`: budget-first vs rate-first tax areas: slope of same-parcel levy growth on AV growth per area and pooled by
  state → `data/built/corelogic/levy_regime_area.parquet`, `output/build/corelogic/levy_regime_*` (notebook 2026-11-04).
- `13_border_tail_local.R`: laptop version of the fit + tail steps of `som/m_border_parcels.sbatch` for a pull whose per-roll-year files were copied over (used for the 1% test; deeds from `deeds.parquet` or, without it, sales from `sales_attr_1pct.parquet` and turnover NA). (numbered 13 twice: this one and `13_levy_regime.R` come from two sessions)
