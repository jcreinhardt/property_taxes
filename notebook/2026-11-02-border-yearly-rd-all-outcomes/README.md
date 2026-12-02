---
date: 2026-11-02
title: Yearly border discontinuities for every outcome: which series are flat before 2017 and move after?
question: For every tract-, ZIP- or district-year outcome we have, what is the border discontinuity in each year, relative to 2017, and which series pass a flat-pre / moves-post test on the main and the density-selected sample?
status: current
code: property_taxes 60b9940 + uncommitted designs/border_rd/{tb_build.R,37,38,39} (worktree claude/tax-rate-appraisal-variation-3db049)
tags: border, RD, difference in discontinuities, event study, synthesis, pre-trends
---

Builds on [2026-10-21-border-rate-gaps-over-time](../2026-10-21-border-rate-gaps-over-time/README.md) (the yearly RD and
difference in discontinuities of `border_rd/04`), [2026-10-28-design-reliability-scan](../2026-10-28-design-reliability-scan/README.md)
(the flat-pre / post-effect rule) and [2026-11-02-border-trend-balance](../2026-11-02-border-trend-balance/README.md)
(pre-2017 trend balance; the own-state tract tables of `tb_build.R`).

## Answer
40 outcomes from 7 panels (25 already in `04`, 15 new: log sales, assessed value per parcel, the three price indices,
five ACS composition shares, F-33 local and state revenue per pupil and pupils in levels, the two Altos rent indices,
Data Axle move-outs), each as a yearly RD at the line and as a difference in discontinuities vs 2017, in four runs
(main h = 15; h = 30; population-weighted; density-selected sample): 160 series. On the main sample 20 of 40 have a flat
pre-period (weighted slope of the 2013-17 level discontinuities, |t| < 2) and **6 pass flat pre / moves post**; on the
density-selected sample 26 of 40 are flat and **2 pass**, and they are not the same two.

| series (higher-rate minus lower-rate side, relative to 2017) | main h = 15: pre slope (SD/yr) [t] | post 2018-19 | post 2020-24 | density < 1,000: pre [t] | post 2020-24 |
|---|---|---|---|---|---|
| effective tax rate, pp (CoreLogic sales) | −0.020 [−0.9] | −0.10 pp [−2.6] | **−0.32 pp** (−0.34 SD) [−3.6] | +0.016 [5.8] (widening pre) | −0.13 pp [−4.5] |
| log current spending per pupil (F-33) | −0.009 [−1.5] | −0.021 [−2.2] | **−0.033** [−2.0] | +0.017 [7.4] | +0.004 [0.5] |
| log pupils (F-33) | +0.008 [1.7] | +0.016 [2.0] | **+0.029** [2.2] | +0.006 [0.6] | −0.007 [−0.8] |
| log asking rent, fixed mix (Altos) | −0.002 [−0.2] | **−0.015** [−2.1] | −0.006 [−0.6] | −0.003 [−0.3] | −0.016 [−0.8] |
| repeat-listing rent index (Altos, 2017 = 0) | −0.010 [−1.0] | 0.000 [0.0] | **+0.041** (0.74 SD of the 2016 level) [2.3] | −0.006 [−0.6] | +0.002 [0.0] |
| share free / reduced lunch (SEDA, to 2018) | −0.006 [−0.3] | **−0.013** [−2.0] | — | +0.018 [2.9] | — |
| log median home value (ACS) | −0.020 [−7.0] | −0.007 [−1.1] | −0.009 [−0.5] | −0.005 [−1.3] | **−0.025** [−2.2] |
| log median assessment ratio (CoreLogic) | −0.050 [−2.3] | −0.040 [−2.2] | −0.093 [−1.6] | −0.035 [−1.6] | −0.037 [−1.5]; 2018-19 **−0.040** [−2.5] |

Series with a pre-trend by the rule (main h = 15, 20 of 40): ten of the 15 ACS series (home value −0.020 SD/yr, income,
population, housing units, owner share, BA+, white, 65+, living alone, vacancy; the overlapping 5-year releases make these
series smooth and their SEs tiny, so the test is strict for them), assessed value per parcel, nominal rate, assessment
ratio, sales and turnover (all driven by 2012-13 values), district local revenue and property tax per pupil, state-aid
share, the repeat-sales price index and SEDA SES. Three series have both a pre-trend and a post effect (housing units
and population among them).

**The earlier findings in this run.** The effective-rate narrowing reproduces and is larger with the own-state
assignment and within-window demeaning: −0.08 pp in 2018, −0.19 in 2020, −0.31 in 2021, −0.38 pp in 2023-24 (2026-10-21:
−0.33 by 2023); it holds at h = 30 (−0.36) and population-weighted (−0.35), and in the density-selected sample at a third
the size (−0.13 pp 2020-24, t −4.5) but there the gap was widening before 2017 (+0.016 SD/yr, t 5.8), so it fails the
strict rule. The channel is as before: bills and nominal rates flat (post within ±0.01 log), the assessment ratio
−0.03 (2018) → −0.13 (2023) log (t −1.6 to −2.0, on a −0.05 SD/yr pre-trend) and the median sale price +0.04 (2021) → +0.085
(2024) log (t 1.9; mean 2020-24 +0.057, t 1.5; +0.070 and significant at h = 30). The three price indices agree in sign
(+0.04 median, +0.07 hedonic, +0.11 repeat-sales log by 2024) but none reaches t 2 and the repeat index has a pre-trend; in
the density-selected sample all three are zero (−0.001, 0.000, +0.011). District current spending per pupil on the high
side −2.2% (2018) → −3.5% (2021-23) passes on the main sample but is +0.4% on the density-selected one; property tax per
pupil −5.6% (t −1.8) sits on a pre-trend (as in 2026-10-21); pupils +2.9% (t 2.2) in the main sample, 0 in the density
sample. Asking rents: a dip of −1.5% on the high side in 2018-19 that closes by 2023, and the repeat index rising after
2020 (+6.7% by 2024, t 3.1, but on a 0.056 base SD and with 2017 = 0 by construction); neither in the density sample.
Move-outs: −0.35 per 100 (t −1.5), n.s. ACS home value on the high side −2.5% (t −2.2) in 2020-23 in the density sample,
0 in the main sample where it has a pre-trend. Nothing else moves.

What it means: the only border result that survives every run is the effective-rate gap narrowing, and it is a
composite of a slow assessment-ratio decline (with a pre-trend) and a price gain on the high side that is not
significant in any price index on its own. The district-finance and rent results are main-sample only; in the
density-selected sample, where distance and trends are balanced, nothing but the rate moves after 2017.

![flagged series, all four runs](c51_yearly_rd_flagged.png)

## How
- **Outline:** `tb_build.R tract tables (own-state assignment, within 30 mi; density-selected list of 29) + yearly panels → per outcome and year rdrobust of the level at signed distance 0 (h fixed, pair-demeaned within the window, SE by county) and of the within-unit change y(t) − y(2017) → SD units of the 2017 level across main-sample tracts → per series weighted pre slope 2013-17, mean relative discontinuity 2018-19 and 2020-24, flag`.
- **Choices:**
  - Runs: main (h = 15), h = 30, h = 15 with tract weights = 2017 ACS population (rdrobust `weights`, weighted pair
    demeaning), density-selected sample at h = 15 (10,478 tracts, 68 pairs, nearest-pair assignment within 50 mi).
  - Relative series = RD of the within-unit change (as `04`), so 2017 = 0 and the SE carries the covariance of the two
    years; the plain difference of level coefficients is kept as `est_minus_2017`.
  - Outcome definitions as in `04` / `nb_panels.R`: CoreLogic tracts with ≥ 50 parcels (rate = 100 × eff50; nominal
    rate = bill / AV; bill and AV per parcel; sales per 100 parcels; new construction per 1,000); F-33 per pupil, 0 → NA;
    Data Axle move-outs per 100 address-years annualised by file cut-off months, ≥ 50 address-years; Altos fixed-mix
    index with ≥ 5 listings and repeat index with ≥ 5 linked pairs (`09`); price indices as built (`l_price_indices.R`).
    ACS series labelled by release year (5-year windows overlap). District and SEDA values attached to tracts via leaid.
  - SD units: SD across main-sample tracts in 2017 (repeat rent index: 2016, since 2017 = 0). No winsorising.
  - Pre slope: OLS of the 2013-17 level discontinuities on year, weighted 1/SE²; post means over 2018-19 and 2020-24 of
    the relative series with SE = sqrt(mean SE²) (conservative); flag = |t_pre| < 2 and |t_post| > 2 in either window.
  - Years: CoreLogic and price indices 2012-24, ACS 2013-23, F-33 FY2012-23, SEDA 2012-18, Altos 2012-25, Data Axle 2013-21.
- **Inputs:** `data/built/geo/iv_tract_side_ownstate.rds`, `iv_tract_nb.rds`, `data/built/corelogic/tract_year.rds`,
  `corelogic/price_indices/price_indices_tract_year.parquet` (SOM `l_price_indices`), `data/built/acs/acs_tract_year.rds`,
  `acs_tract_composition_year.rds`, `seda_district_year.rds`, `data/built/census_finances/district_finance.rds`,
  `data/built/altos/tract_year.rds`, `tract_year_repeat.rds`, `data/built/dataaxle/border_moveout/moveout_tract_full.parquet`
  (Bouchet `m_moveout_tract_full.sql`), `output/designs/border_rd/c41_sample_competition.csv`. Data files gitignored.
  ACS rent and poverty are not in the tract panel (not downloaded), so not run.
- **Scripts:** `code/designs/border_rd/39_yearly_rd_all_outcomes.R` (`REUSE=1` rebuilds summary and figures from the saved fits) →
  `output/designs/border_rd/c51_yearly_rd_all_outcomes.{csv,txt}`, `c51_yearly_rd_summary.csv`, `figures/c51_yearly_rd_{main,density,flagged}.png`.
  Runtime about 10 minutes (3,800 rdrobust fits).
- **Check:** 40 outcomes × 4 runs; main h = 15 2017 level RD of the rate +0.828 pp (SE 0.135, n_eff 16,196); rate
  relative 2023 −0.377 pp, 2024 −0.384; density-selected rate 2022 −0.156 pp; flags main 6, density 2.

## Open
- The rule's weighted pre slope fails nearly every ACS series because the overlapping releases make them smooth; a
  test on non-overlapping releases (as in the trend-balance entry) is the right one for ACS.
- The rate narrowing in the density-selected sample sits on a widening pre-trend; a pair-specific linear trend version
  of the difference in discontinuities would say whether anything remains.
- Price gain on the high side: pool the three indices and the median sale price in one estimate with a common SE, or run
  the repeat-sales index on the own-state assignment with pair-specific trends.
