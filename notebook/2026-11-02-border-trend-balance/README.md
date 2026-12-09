---
date: 2026-11-02
title: State borders: are the two sides on the same demographic and housing trends before 2017, and does the trend gap scale with the rate gap?
question: Level balance at state borders is suspect because of sorting; if that sorting is an equilibrium settled before 2017, pre-cap trends should be balanced across the line and unrelated to the pair's rate gap. Are they?
status: current
code: property_taxes 60b9940 + uncommitted designs/border_rd/37_trend_balance.R (worktree claude/tax-rate-appraisal-variation-3db049)
tags: border, RD, balance, pre-trends, difference in discontinuities
---

Builds on [2026-10-21-border-rate-gaps-over-time](../2026-10-21-border-rate-gaps-over-time/README.md) (level balance,
rate jump, difference in discontinuities) and [2026-10-28-low-side-balance-by-distance](../2026-10-28-low-side-balance-by-distance/README.md)
(the density-selected sample of 10,478 tracts / 68 pairs).

## Answer
Mostly yes. At the line, the 2013 → 2017 change of 16 covariates (10 ACS, 5 CoreLogic, district pupils) rejects at 5% for
2 of 16 at h = 15 mi, none after Holm, median |estimate| 0.11 SD of the change: the same picture as the level balance
(1 of 16, the rate itself; median 0.11 SD). The exception is **ACS home values**: between the 2009-13 and 2014-18
windows, self-reported values on the higher-rate side grew 0.34 SD = 5.4 log points slower than across the line
(SE 0.11, p .04; at h = 30 mi Holm-significant), with owner share −0.11 SD = −0.7 pp (p .04). CoreLogic sale prices have
the same sign but are not significant (−0.07 SD). Across pairs, the home-value trend gap **scales with the rate gap**:
−0.21 SD per pp of rate gap with equal pair weights (SE 0.07, corr −0.28) and −0.49 tract-weighted (SE 0.09, corr −0.69),
led by NJ-NY (gap −0.90 SD, rate gap 1.69 pp), NJ-PA (−0.50, 1.66), DC-MD (−1.13, 0.65) and KY-OH (−0.44, 0.75);
dropping NJ-NY alone takes the tract-weighted slope to −0.33. Population growth also scales with the gap (−0.12 SD per pp,
SE 0.04). The pair × year panel says the same: the home-value gap drifts −0.008 SD per year on average and −0.010 SD per
year per pp of rate gap (Holm-significant), population −0.006 per pp. Income, education, race, age, year built, vacancy,
housing units, parcels and pupils show no trend gap at the line and no relation to the rate gap with equal weights.

The home-value pre-trend **does not continue after 2017**: the 2018 → 2023 change is −0.005 SD at the line, and its
across-pair slope on the rate gap is −0.09 (SE 0.13). What does scale with the rate gap after 2017 is the rate itself
(−0.57 SD per pp, the narrowing of the 2026-10-21 entry: bigger gaps narrowed more) and median age. In the
**density-selected sample** (tracts below 1,000 per sq mi, the river-city cores out) pre-trends are balanced: 3 of 16
reject at h = 15 mi (housing units −0.23, assessment ratio −0.32, pupils −0.20; none after Holm; home value −0.14,
p .25) and **no trend scales with the rate gap** (0 of 16 at either weighting; home value −0.12 per pp, p .15).

| all borders, own-state assignment, h = 15 mi (90 pairs; 75 with ≥ 5 tracts per side) | 2013 level | pre: 2013 → 2017 | post: 2017 → 2022 |
|---|---|---|---|
| RD at the line: rejections at 5% / Holm of 16, median \|est\| (SD) | 1 / 1, 0.11 | 2 / 0, 0.11 | 3 / 0, 0.08 |
| home value (ACS) at the line, SD (SE) | −0.10 (0.11) | −0.34 (0.11)* | −0.005 (0.10) |
| owner share (ACS) at the line | +0.20 (0.13) | −0.11 (0.04)* | −0.04 (0.04) |
| effective rate (CoreLogic) at the line | +0.86 (0.16)** | −0.28 (0.13) | −0.67 (0.17)* |
| across pairs, equal weights: slopes at 5% / Holm of 16 | 5 / 1 | 5 / 0 | 2 / 1 |
| across pairs, tract-weighted: slopes at 5% / Holm | 7 / 5 | 6 / 4 | 8 / 6 |
| home value: slope per pp of rate gap, equal (SE) / tract-weighted (SE) | −0.12 (0.06) / −0.23 (0.15) | −0.21 (0.07) / −0.49 (0.09) | −0.09 (0.13) / n.s. |
| density-selected sample: RD rejections of 16; slopes at 5% (equal) | 2; 2 | 3; 0 | 1; 2 |

Same at h = 30 mi (pre: 5 of 16 at the line, home value −0.34**, owner share −0.12**, BA+ −0.10, sales +0.24, rate −0.26;
across pairs equal weights 1 of 16) and with the nearest-pair assignment of `build/geo/06` (home value −0.33, p .03; 1 of
16). With the overlapping 2013 → 2017 ACS release instead of 2018, home value is −0.35 (p .02).

**What it means for the border design.** For demographics the equilibrium-sorting reading holds: the two sides differ
in levels but not in trends, so a DiD or difference in discontinuities across the line in income, education, race, age,
tenure, population, housing stock or pupils is defensible. Housing values are the exception and the one that matters for
capitalisation: before the cap the high-rate side was losing value relative to the low-rate side, more so where the rate
gap was larger. The post-2017 relative price gain on the high-rate side (the narrowing of the effective-rate gap through
prices and assessment, 2026-10-21 and 2026-10-28) therefore sits on a pre-trend of the opposite sign, and the flat post
trend in ACS values is a reversal of that trend, not a continuation. A price difference in discontinuities needs the
pre-trend removed (pair-specific linear trends, or the density-selected sample where it is absent).

![balance in levels and trends at the line](c49_trend_balance_rd.png)

### Addition, same day: population / parcel weights and a pooled design without pairs (`38_trend_balance_weighted.R`, `c50_*`)

**Weights.** Tract weights = 2017 ACS population or 2016 residential parcels in the RD; pair weights = the pair's population or
parcels within h across pairs and in the panel. NJ-NY carries 17.7% of the population within 15 mi (17.9% of tracts, 9.4%
of parcels), NJ-PA 7.7%, IL-IN 4.3%, IL-MO 3.7%, MD-VA 3.5% (at 30 mi: NJ-NY 12.4%, NJ-PA 6.1%, IL-IN 5.7%, CT-NY 3.6%, NC-SC 3.5%).

| all borders, h = 15 mi, pre 2013 → 2017 | unweighted | population | parcels |
|---|---|---|---|
| RD at the line: rejections at 5% / Holm of 16, median \|est\| | 2 / 0, 0.11 | 4 / 0, 0.12 | 2 / 0, 0.10 |
| home value at the line, SD (SE) | −0.34 (0.11) | −0.35 (0.12) | −0.28 (0.09) |
| population at the line | −0.11 (0.06) | −0.13 (0.06)* | −0.14 (0.06) |
| across pairs: rejections at 5% / Holm (pair weights: equal / population / parcels) | 5 / 0 | 6 / 4 | 5 / 2 |
| home value slope per pp of rate gap (SE), corr | −0.21 (0.07), −0.28 | −0.49 (0.09), −0.70 | −0.44 (0.09), −0.62 |
| population slope per pp | −0.12 (0.04) | −0.06 (0.05) | −0.09 (0.05) |
| panel: home value, SD per year per pp (SE) | −0.010 (0.003) | −0.022 (0.004) | −0.020 (0.004) |
| panel: population per year per pp | −0.006 (0.002) | −0.004 (0.002) | −0.005 (0.002) |

Under population weights the RD adds population (−0.13 SD) and the two tax variables (rate −0.31, assessment ratio −0.57)
to home value at 15 mi, and at 30 mi income, population, housing units, owner share and the rate (6 of 16 under either
weight; none after Holm). Across pairs the weighted slopes are the tract-weighted ones of the main table (NJ-led):
income −0.15 (0.03), home value −0.49, sale price −0.29 (0.09), sales +0.40 (0.11), year built, pupils. Post-2017 the
home-value slope is −0.02 (population) / −0.07 (parcels), n.s., under every weight. Density-selected sample: pre-trend
rejections 4-5 of 16 at the line under weights (income, population, housing units, assessment ratio, pupils; home value
−0.14 under every weight, p .15-.28), across pairs 0 of 16 at 15 mi.

**Pooled design.** D_i = own side's mean 2017-19 rate within h minus the other side's (the pair's rate gap with the
tract's sign): 16,478 tracts within 15 mi (75 pairs), mean −0.11 pp, SD 1.02, mean |D| 0.82, 62% with |D| > 0.5 pp and
31% with |D| > 1 pp (30 mi: 26,574 tracts, SD 0.87, 60% above 0.5). Each change on D with signed distance × side, SE
by pair (county in the csv; it roughly doubles the income SE and changes little else):

| pre 2013 → 2017, h = 15 mi, unweighted; slope per pp of D (SE) | no FE | state FE | pair FE | pair FE + side |
|---|---|---|---|---|
| rejections at 5% / Holm of 16, median \|slope\| | 10 / 4, 0.07 | 6 / 3, 0.06 | 9 / 5, 0.05 | 6 / 5, 0.05 |
| home value | −0.23 (0.05)** | −0.10 (0.05)* | −0.25 (0.03)** | −0.25 (0.05)** |
| population | −0.06 (0.03)* | −0.05 (0.03) | −0.05 (0.02) (p .051) | −0.03 (0.02) |
| income | −0.09 (0.01)** | −0.07 (0.02)** | −0.08 (0.01)** | −0.08 (0.01)** |
| sale price (CoreLogic) | −0.11 (0.05)* | −0.20 (0.07)* | −0.13 (0.05)* | −0.17 (0.05)** |
| owner share | −0.07 (0.03)* | −0.03 (0.02) | −0.06 (0.02)* | −0.04 (0.03) |
| post 2017 → 2022: home value | +0.02 (0.06) | −0.08 (0.04) | −0.02 (0.06) | −0.02 (0.05) |
| post: population | +0.03 (0.02) | −0.04 (0.03) | +0.06 (0.02)** | +0.10 (0.02)** |

Population and parcel weights move these by less than 0.05 (home value pre, pair FE: −0.24 population, −0.20 parcels;
income −0.07 / −0.06). At 30 mi: home value −0.22 (0.04) with pair FE, −0.05 (0.08) with state FE; income −0.07 under
every FE. Post-2017 the pooled rejections are the design's own results (rate, assessment ratio, sale price +0.22 to +0.27,
pupils +0.27, population +0.06 to +0.10 with pair FE), not the pre-period covariates.

**Does the home-value pre-trend survive?** Yes, in every variant. At the line it is −0.28 to −0.35 SD under population or
parcel weights (p .03), across pairs the slope on the rate gap is −0.44 to −0.49 per pp with population or parcel
weights (Holm-significant) against −0.21 with equal pair weights, in the panel −0.020 to −0.022 SD per year per pp, and
in the pooled design −0.23 to −0.25 per pp of D with no FE or pair FE (Holm-significant) and −0.10 (p .03) with state FE
only, which absorbs the state-level recovery and leaves within-state variation across borders. The pooled design also
makes **income** a trend that scales with the rate difference (−0.08 SD per pp under every FE and weight, Holm-significant;
across pairs −0.15 per pp under population or parcel weights, −0.06 (p .27) with equal weights), and CoreLogic sale
prices (−0.11 to −0.20 per pp): slower income and price growth on the side facing the higher rate. Population weights add
nothing else robust at the line beyond population itself (−0.13 SD, p .03, not after Holm). Nothing of this continues after
2017: the post home-value, income and owner-share slopes are within ±0.08 and insignificant in every spec except state FE.

## How
- **Outline:** `iv_tract_side_ownstate.rds (pair, high side, signed distance) + iv_tract_nb.rds (county, district, 2017-19 rate median) → per tract the change of each covariate (ACS release 2013 → 2018, CoreLogic 2013 → 2017, F-33 2013 → 2017) winsorised 1/99 and divided by its SD over tracts within 30 mi → (a) rdrobust of the pair-demeaned change at 0, h fixed; (b) per pair the high − low side mean within h on the pair's rate gap; (c) pair × year gap in levels on (year − base) × rate gap | pair + year`.
- **Choices:**
  - Sides and distances from the own-state nearest-line assignment (`build/geo/07`; 90 pairs); the nearest-pair
    assignment of `build/geo/06` (70 pairs) as a check. High side = higher median of tract rate medians within 20 mi.
  - Pre-period ACS change uses the 2018 release (2014-18) against 2013 (2009-13) so the windows do not overlap; the
    2018 survey year is the first cap year, so the 2017 release (one overlapping year) is reported as `pre17`.
    CoreLogic and F-33 are tax / fiscal years 2013 → 2017. Post: ACS 2018 → 2023, CoreLogic and F-33 2017 → 2022.
  - Covariates: ACS log income, log home value, log population, log housing units, vacancy, owner share, share BA+,
    share white, median age, median year built; CoreLogic log median sale price, log sales, log residential parcels,
    effective rate (100 × eff50), log assessment ratio, tracts with ≥ 50 parcels; F-33 log pupils of the tract's district.
  - SD units: each change winsorised at the 1st / 99th percentile over the main sample within 30 mi and divided by its SD
    there; the same cut-offs and SDs for the density-selected sample. Units in `c49_trend_balance.txt` (home value
    change SD 0.159 log points; owner share 0.064).
  - RD: local linear, triangular kernel, h = 15 and 30 mi fixed, outcome demeaned by pair within the window, SE clustered
    by county, robust bias-corrected p; Holm across the 16 (10 for `pre17`) within sample × period × h.
  - Rate gap = high − low side mean of the tract medians of the 2017-19 effective rate within h, in pp (mean 0.56, SD
    0.55, IQR 0.17-0.72 over the 75 pairs with ≥ 5 tracts per side within 15 mi; corr 0.97 with the 2016 eff50 gap).
    Pair regressions HC1; "per SD" = slope × 0.55.
  - Panel: levels in SD units of the 2013 level; years 2013-2018 (ACS) / 2013-2017 (CoreLogic, F-33) pre, 2018-2023 /
    2017-2022 post; pairs with ≥ 5 tracts per side each year; SE by pair; equal pair weights (tract-weighted in the csv).
    ACS yearly releases overlap, so the panel over-smooths; the change-based checks (a) and (b) do not.
  - Density-selected sample: the tract list of `29_density1000_overview_iv.R` (`c41_sample_competition.csv`, nearest-pair
    assignment within 50 mi, below 1,000 per sq mi).
- **Inputs:** `data/built/geo/iv_tract_side_ownstate.rds` (build/geo/07), `iv_tract_side.rds`, `iv_tract_nb.rds` (build/geo/05-06 and designs/border_iv/01),
  `data/built/acs/acs_tract_year.rds` (build/acs/06), `data/built/corelogic/tract_year.rds` (build/corelogic/10, SOM extract),
  `data/built/census_finances/district_finance.rds` (build/census_finances/04), `output/designs/border_rd/c41_sample_competition.csv` (tracked). Data files gitignored, laptop only.
- **Scripts:** `code/designs/border_rd/tb_build.R` (data, SD units, `pgap()`; sourced by both) → `37_trend_balance.R` → `output/designs/border_rd/c49_trend_balance.{txt}`, `c49_trend_balance_{rd,pairs,pair_gaps,panel}.csv`,
  `figures/c49_trend_balance_{rd,pairs}.png` (`ASSIGN=nearest` writes the `_nearest` versions); `38_trend_balance_weighted.R` → `c50_trend_balance_weighted.txt`,
  `c50_weighted_{rd,pairs,panel}.csv`, `c50_pair_weights.csv`, `c50_pooled.csv`, `c50_pooled_D.csv`, `figures/c50_pooled.png`.
- **Choices of the addition:** tract weights 2017 ACS population (`iv_tract_nb.rds` pop) and 2016 residential parcels (`tract_year.rds` n), pair
  weights their sums within h over both sides; rdrobust `weights`, pair demeaning with the same weights. Pooled design: D = (2·high − 1) × the
  pair's rate gap within h (pairs with ≥ 5 tracts per side), `y ~ D + sd_mi + sd_mi:high` (+ `high` in the fourth spec) with no FE / own-state
  FE / pair FE, feols, cluster by pair and by county; Holm within period × h × FE × weight. With no or pair FE and no side dummy, D is identified
  by the side gap and by its scaling with the rate gap together (a through-the-origin version of the across-pair regression); with the side
  dummy only by the scaling. D is constant within pair-side, so the pair-FE specs rest on about 150 pair-side cells.
- **Check:** main sample 26,764 tracts within 30 mi, 90 pairs; home value pre RD at h = 15: −0.337 (SE 0.113); rate level RD
  +0.861; across-pair home-value slope pre, equal weights, h = 15: −0.213 (SE 0.072), tract-weighted −0.485 (SE 0.091), 75 pairs;
  panel pre slope home value −0.0099 (SE 0.0029). Addition: population-weighted RD home value pre h = 15 −0.354 (0.122); population-weighted
  across-pair slope −0.490 (0.090); pooled pre h = 15 home value on D, pair FE, unweighted −0.247 (0.034), state FE −0.102 (0.045); D within
  15 mi: 16,478 tracts, SD 1.020, 62.2% with |D| > 0.5 pp.

## Open
- The price difference in discontinuities (04, 2026-10-21) should be rerun with pair-specific linear pre-trends or on the
  density-selected sample, since the post-2017 relative price gain on the high side reverses a pre-cap decline that scales
  with the rate gap.
- ACS values and CoreLogic prices disagree on the size of the pre-trend (−0.34 vs −0.07 SD at the line); the ACS series
  is self-reported and smoothed over five years, the CoreLogic one is sales-composition dependent. The repeat-sales index
  of `build/corelogic/som/l_price_indices.R` (2026-10-28 entry, §36) would settle which is right.
- The trend gaps are concentrated in NJ-NY, NJ-PA, DC-MD and KY-OH; a leave-one-pair-out version of the difference in
  discontinuities would show how much of the post-2017 narrowing rests on the same pairs.
