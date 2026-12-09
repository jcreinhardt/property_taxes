# validation/acs: ACS migration flows against IRS SOI

| Script | What | Output |
|---|---|---|
| `01_migpuma_flows_acs_vs_soi.R` | moves per year (2012-2021 average) between ordered pairs of different 2010 migration PUMAs: ACS households (`build/acs/10`) vs SOI returns from the county files (`build/soi/18`; SOI lists county pairs only from 10 / 20 returns); binscatter of the pairs with SOI > 0 in 40 equal-count bins, log axes, 45-degree line; shares of each source's moves in pairs the other has at 0; correlations and slopes | `output/validation/acs/figures/01_migpuma_binscatter.{pdf,png}`, `01_migpuma_binscatter_bins.csv`, `01_migpuma_flows_acs_vs_soi.txt` |

Run after `code/build/acs/09`, `10` and `code/build/soi/18`.
