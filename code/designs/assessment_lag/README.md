# designs/assessment_lag: effective-rate variation from assessment rather than nominal rates

Idea: two identical households can face different changes in their effective property tax rate because their areas'
appraisals track the market differently. Before using that as variation, measure how much of the dispersion in effective
rates (bill / sale price) is the assessment ratio (AV / price) rather than the nominal rate (bill / AV), using the identity
`log eff = log(bill/AV) + log(AV/price)` on arm's-length sales joined to the same-year roll (`data/built/corelogic/kpanel/
sales_YYYY.parquet`, SOM `build/corelogic/som/k_panel*`), at school-district level (`geo/iv_tract.parquet` tract -> district,
2020-vintage tracts via the Census relationship file). Results: notebook `2026-11-02-effective-rate-variance-assessment`.

| Script | What |
|---|---|
| `01_ratio_variance_decomposition.R` | nested variance decomposition (year / state / district / tract / within tract; ZIP and county hierarchies); district x year IAAO ratio metrics (median ratio, COD, PRD, PRB slope); changes in district means split into rate and ratio parts; levy-offset and price-tracking regressions on the roll panel (`kpanel/roll_tract_*`, `price_indices_district_year`); county-year revaluation steps. Outputs `output/designs/assessment_lag/a01_*` (laptop, ~20 s). |
| `02_repeat_sales_tracking.R` | parcel-level repeat sales (`sale_roll/sale_wide.parquet`, SOM `m_sale_roll*`): post-sale reset of AV/price and mv/price by state and roll offset (median, COD, modal statutory fraction); tracking elasticity of d log AV on d log price between consecutive sales (overall, by state, by gap, with / without district x t0 x t1 FE, ofs -1 and mv variants); per-pair decomposition d log(bill/price) = d log(bill/AV) + d log(AV/price) overall / within state-year-pair / within district-year-pair; district SD of the tracking error vs the district COD of `01`; by-state table. Within-district variance shares also degrees-of-freedom corrected (SSW / (N − G)): the plug-in share is biased down by about G / N, which halves it on a 1/50 subsample. Outputs `a02_*` (full data, 45m sales / 10.4m pairs, 4 min and ~12 GB RAM on the laptop: the sale table is a view, the reset metrics run state by state, nothing may spill to disk); `a02s_*` when run on a subsample via `SAMPLE_WIDE=path`. Results: notebook `2026-11-03-repeat-sales-av-tracking-full` (supersedes `2026-11-02-repeat-sales-av-tracking`, the 1/50 subsample). |

| `03_revaluation_intervals.R` | revaluation regimes and intervals by state from county-wide and tract-level steps in roll AV per parcel (`a03_*`); notebook `2026-11-02-revaluation-intervals` |
| `04_years_since_revaluation.R` | 2016 tract effective rates, nominal rates and assessment ratios by years since the tract's last roll step (state and county FE; rare revaluers) and by price growth since the step (`a04_*`); same notebook entry |

Inputs: `data/built/corelogic/kpanel/{sales,roll_tract}_2012..2024.parquet`, `data/built/corelogic/sale_roll/sale_wide.parquet` (02), `data/built/corelogic/price_indices/price_indices_district_year.parquet`,
`data/built/geo/iv_tract.parquet`, `data/external/tract_rel/tab20_tract20_tract10_natl.txt`.
