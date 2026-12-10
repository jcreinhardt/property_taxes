---
date: 2026-12-09
title: County post-itemisation state income tax rates TY2011-2022 from the SOI county-by-AGI files
question: Can we build effective state income tax rates by county from the SOI county data by AGI, accounting for the censored (folded) cells, the way we built the state rates?
status: current
code: property_taxes 41ebbb5 (branch claude/tax-rate-appraisal-variation-3db049, merged into main by PR with this entry)
tags: SOI, county, TAXSIM, effective tax rate, SALT cap, censoring, folds
---

## Answer
Yes. The panel covers 3,141-3,142 counties per year, TY2011-2022 (37,700 county-years). Aggregated to states with AGI
weights it reproduces the state rates of 2026-12-01-soi-taxsim-state-rates (correlation 1.000 every year, mean rate within
0.01 pp). The rate is tau = state income tax / AGI minus the federal value of its deduction, floored at 0, in pp of AGI.

| | value |
|---|---|
| Population-weighted mean tau 2017 / 2018 | 2.27 / 3.00 pp (p10 = 0 in every year: no-tax counties) |
| Returns-weighted SD across counties / mean within-state SD (2017) | 1.25 / 0.24 pp |
| 2017-18 change: mean (returns-weighted), SD | +0.75 pp, 0.36; 30% of its variance is within states (41% weighted, without FL and TX) |
| Year-to-year changes: 2017-18 vs other years | mean +0.43, SD 0.36 (3,141) vs -0.01, SD 0.21 (31,404); 2017-18 is 42% of the sum of squared changes |

- **Folds:** SOI moves an item with fewer than 20 returns in an AGI class into a neighbouring class of the same county and
  shows a starred 0 (the star marks the emptied cell only, not the receiver; it is a number format in the Excel files,
  plain 0 in the csv). Interior folds go to the class below: counties with class k folded have 13-22 excess returns in
  k-1 and 0-10 in k+1 compared with counties that have 20-40 returns in k (validation/soi/01).
- **Total returns by rate group** (groups fixed in 2017): no-tax counties (21.5% of population) +7.2% 2011-17 and +8.2%
  2017-22; the lower- and higher-rate population halves +3.2% / +4.1% and +3.7% / +3.6% (figure 48).
- **Rate changes on county size** (TWFE, county + year FE, 2016-return weights): returns, $200k+ returns and the $200k+
  share explain nothing (one within-SD moves the yearly rate change by < 0.005 pp).

![county rates](45_county_rates_quantiles.png)

## How
- **Outline:** `IRS per-state county Excel files ({yy}incy{st}.xls/xlsx, 612 files) -> stars to NA -> county AGI bins with
  folds -> dPlN fit per county-year -> TAXSIM per state x year -> tau`, mirroring build/soi/14-17 for states.
- **Choices:**
  - Starred zero -> NA, starred non-zero kept, "." -> NA; files whose stars are unreliable (IA 2015, NE 2014, AK 2021, TX
    2021) flagged (`stars_unreliable`) and kept.
  - Receiver of a fold: nearest published class > 0 below, else above. N1 folds merge bins; other items use ratios pooled
    over the folded class and its receiver; items folded into the under-$1 class get 0. Under-$1 class folded up: the
    receiving bin's mean is not used (`mean_ok` = 0) and its AGI is returns x class midpoint.
  - dPlN fitted conditional on the lowest bound, 15 points per bin; itemiser share linear within bin as for the states.
  - TAXSIM (usincometaxes 0.7.1) one call per state x year; dependants 2019+ from the county's 2018 bins. Offset = marginal
    rate x A18425 (2018+: capped share); tau = max(atr - offset, 0).
  - County codes that change (CT 2021 planning regions, AK 02261 split 2019, renamed AK 02270 / SD 46113, Bedford city VA)
    are kept under their own codes in the panel; figures map them to 2017 counties where needed.
  - Population: Census PEP July 1 (co-est2020-alldata 2010-20, co-est2023-alldata 2021-23).
- **Inputs (not in git):** `data/SOI/county_returns_w_agi_excel/` (IRS downloads), `data/built/soi/county_agi_excel.csv.gz`,
  `county_bins.csv`, `county_dpln_fits.csv`, `county_dpln_points.csv.gz`, `county_taxsim_rates.csv`, `county_taxsim_bins.csv`,
  `data/built/geo/county_population.csv` (from `data/external/census_popest/`).
- **Scripts:** `code/build/soi/19_county_agi_excel.py` (`uv run --with xlrd`), `20_county_bins.R`, `21_county_dpln_fit.R`
  (25 min, 8 cores), `22_county_taxsim_rates.R` (25.9m TAXSIM records, 4 min on 8 workers); `code/build/geo/09_county_population.R`;
  `code/validation/soi/01_fold_direction.R`; `code/designs/acs_itemizer/45_county_rate_figures.R`, `46_rate_change_twfe.R`,
  `48_returns_by_rate_group.R`.
- **Check:** 37,700 county-years; returns-weighted mean tau 2017 2.287 pp; 2017-18 change returns-weighted mean 0.746 pp.

## Open
- Aggregate the county rates to migration PUMAs (the original aim of this work).
- Rates use the county amounts, which miss the dominance-dropped amounts (see 2026-12-09-soi-county-files-censoring);
  this matters little for AGI and wages but more for capital gains and interest.
