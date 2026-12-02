---
date: 2026-11-02
title: Grouped difference in discontinuities across border pairs: do pairs with bigger initial rate gaps respond differently after 2017, on 100 outcomes?
question: Split border pairs by their 2016-17 effective-rate gap (and by their SALT-exposure gap); within each group estimate the yearly border discontinuity relative to 2017; is the above-minus-below contrast flat before 2017 and does it move after, for local public finance, public goods, schooling, sorting and Tiebout outcomes?
status: current
code: property_taxes 60b9940 + uncommitted designs/border_rd/{tb_build.R,yr_panels.R,37-40} (worktree claude/tax-rate-appraisal-variation-3db049)
tags: border, RD, triple difference, difference in discontinuities, public finance, sorting, balance, bandwidth
---

Builds on [2026-11-02-border-yearly-rd-all-outcomes](../2026-11-02-border-yearly-rd-all-outcomes/README.md) (the yearly
RD and the flat-pre / moves-post rule, 40 outcomes) and [2026-11-02-border-trend-balance](../2026-11-02-border-trend-balance/README.md)
(pre-2017 trends scale with the rate gap; the own-state tract tables of `tb_build.R`).

## Answer
100 outcomes (the 40 of the yearly entry + 51 F-33 revenue and spending items per pupil + 9 SOI ZIP-year items via the
tract's modal ZIP), 75 pairs with ≥ 5 tracts per side within 15 mi, split at the median 2016-17 rate gap (0.43 pp;
above-median pairs average 0.98 pp, below 0.19; the 2017-19 gap gives the same split for 97% of pairs). Sign convention:
higher-rate side minus lower-rate side, above-median-gap pairs minus below-median. Each pair's tracts weighted 1/n (equal
pair weights); 11 group-runs (h = 15 main; terciles; tract weights; h = 30; outcome-specific MSE-optimal h; density-selected
sample; exposure grouping) plus the continuous version, 1,178 contrast series.

**The one result that survives is the rate itself.** The post-2017 narrowing of the effective-rate gap is concentrated in
high-gap pairs: 2020-24 mean −0.27 pp in above-median pairs (t −4.7) vs −0.05 (t −1.4) below, contrast **−0.23 pp
(t −3.4)**, pre slope t 1.7; the continuous version gives **−0.30 pp per pp of initial gap** (t −4.6), i.e. a third of the
initial gap is gone by 2020-24 whatever its size. Robust to tract weights (−0.40, t −3.0), h = 30 (−0.26, t −3.5) and the
density-selected sample (−0.18, t −2.9); terciles −0.21 (t −2.4) but with a pre-trend (t 4.0); and at the rate's own
MSE-optimal bandwidth (7.7 mi) the contrast is −0.15 (t −1.9) with a significant pre-trend in the contrast (t −4.1), so the
grouped version is less clean than the pooled one. Nothing on the channel differs by group: bills, nominal rates,
assessment ratios, sale prices and the three price indices have contrasts within ±0.05 log (|t| ≤ 1.3) in every run.

| theme (rate-gap median, main sample, h = 15, equal pair weights; 2020-24 mean vs 2017) | above-median pairs | below-median | contrast (t) | pre-trend of the contrast? | passes at outcome-specific h? |
|---|---|---|---|---|---|
| **Tiebout: rates, bills, ratios** — effective rate (pp) | −0.27 (t −4.7) | −0.05 (−1.4) | **−0.23 (−3.4)** | no (t 1.7) | no: −0.15 (t −1.9), pre t −4.1 at 7.7 mi |
| tax bill per parcel (log) | +0.02 | −0.00 | +0.03 (0.4) | no | — |
| nominal rate, assessment ratio (log) | +0.05 / −0.07 | +0.03 / −0.05 | +0.03 (0.3) / −0.01 (−0.2) | no | — |
| **sorting: prices** — median sale price; median / hedonic / repeat index (log) | +0.03; −0.01 / −0.00 / −0.00 | −0.01; −0.04 / +0.01 / +0.08 | +0.05 (0.7); +0.03 / −0.01 / −0.08 | hedonic yes (t 3.2) | — |
| sales per 100 parcels, log sales | +0.06, −0.07 | +0.19, +0.02 | −0.14 (−0.5), −0.09 (−1.0) | yes (t 3.5), no | — |
| **public finance** — property tax per pupil (log) | −0.08 (t −3.1) | +0.04 (1.1) | **−0.12 (−2.8)** | no (t −0.5) | **yes: −0.12 (t −2.7) at 14.7 mi**; h = 30 −0.09 (t −2.6); density −0.04 (t −0.8, pre t −2.0) |
| current spending per pupil (log) | −0.03 (t −2.3) | +0.00 | −0.04 (−1.8) | yes (t −3.1) | no |
| local / state revenue per pupil (log) | +0.04 / +0.01 | +0.01 / +0.04 | +0.03 (0.6) / −0.03 (−1.0) | yes / yes | — |
| **public goods** (51 F-33 items) — flagged: equipment, instruction salaries and benefits, support services, instructional staff support, pupil transportation, state special ed (log per pupil) | | | −0.08 to −0.69 (t −2.2 to −2.6) | no | equipment −0.63 (t −2.5) and transportation −0.12 (t −2.5) only |
| **schooling** — pupils (log); SEDA (to 2018) | +0.02 (1.5) | +0.00 | +0.02 (1.0) | no | — |
| **sorting: households** — ACS income, home value, population, owner share | +0.01, −0.01, −0.03, +0.00 | −0.01, −0.00, −0.01, −0.01 | +0.02, −0.01, −0.02, +0.01 (|t| ≤ 1.4) | yes for income / home value (ACS smoothness) | share under 18 +0.009 (t 2.0) at 11 mi |
| **sorting: rents, moves, taxpayers** — Altos rent, Data Axle move-outs, SOI returns / AGI ≥ $100k / itemisers | +0.01, +0.03, −0.00 / −0.00 / −0.00 | +0.03, −0.18, −0.00 / −0.01 / +0.00 | −0.03, +0.21 (0.6), −0.00 / +0.00 / −0.01 | no | AGI ≥ $100k share +0.004 in 2018-19 (t 2.2) |

Flags (flat pre |t| < 2, post |t| > 2) per run: 9 of 99 contrasts at h = 15 (the rate, property tax per pupil, 7 F-33
items), 5 at the outcome-specific h, 5 at h = 30, 10 tract-weighted, 9 in terciles; density-selected sample 9 at h = 15
(the rate −0.18 pp, nominal rate and pupils in 2018-19 only, general administration, instruction salaries, staff support,
payments to other systems, new construction and population in 2018-19) and 6 at the optimal h (new-construction sales
2018-19, general administration −0.18, Title I −0.26, living alone 2018-19, payments to other systems 2018-19, move-outs
+0.99 per 100 in 2020-24 at t 2.2; the rate −0.16 at t −1.7, flat pre). Exposure-gap grouping (|high-rate side minus low-rate side county
d_salt_own|, median $122): 5 / 3 flagged on the main sample (F-33 payments to other local governments, pupil support,
state special ed, Title I, child nutrition; the share of returns AGI ≥ $100k +0.004 in 2018-19), 0 / 1 in the density
sample; the rate contrast by exposure gap is −0.10 (t −1.4) with a pre-trend. Rate and exposure groupings are independent:
54% of above-median-gap pairs and 53% of below-median pairs have their high-rate side also the high-exposure side (57% /
50% by exposure group; cross-tab 18 / 19 / 19 / 19). With 51 F-33 items, 5-9 flags per run is close to what the post test
alone produces by chance; the items that recur (instruction salaries / benefits, staff support, transportation, equipment)
all point to lower spending on the high-rate side of high-gap pairs after 2020. 33-45 of 99 contrasts have a pre-trend
by the rule in every run.

**Balance of the triple difference (pre-2017 changes at the line, 2013 → 2017, ACS release 2013 → 2018, by group, at the
outcome-specific h).** Rate-gap median: 5 of 98 contrasts at 5%, 0 after Holm, median |contrast| 0.17 SD of the change,
all F-33 items (capital outlay +0.72, activity receipts −0.72, operations & maintenance −0.83, total expenditure +0.64,
state special ed −0.86); h = 15: 9 of 98, 0 Holm. Density sample: 3 of 92 (SEDA scores +0.95, SES −0.80, non-el/sec), 0
Holm. Exposure-gap median: 13 of 98 (0 Holm; short-term debt, SOI returns −0.56, IDEA, assessed value −0.26, construction,
capital outlay, nominal rate +0.26, joint-filer share, BA+ −0.24); density 14 of 95 (0 Holm; nominal rate +0.36, rate +0.51,
debt items). The **continuous version** (change on the signed gap, pair FE + side, as 38) is not balanced: 33 of 97 at
5%, 6 Holm (parent-government contributions −0.51, home value −0.23, income −0.06, AGI ≥ $100k share −0.09, state revenue
per pupil −0.36, instructional staff support −0.23 SD per pp), median |slope| 0.10 SD per pp — the home-value / income
pre-trend of the trend-balance entry, now also in SOI incomes and state aid. Per $1k of exposure gap: 11 of 97, 3 Holm
(payments to state, federal revenue +1.5, vacancy +0.36).

**Bandwidths.** rdrobust MSE-optimal h on the pooled main sample (2017 level, pair-demeaned, within 60 mi): median 9.9
mi, IQR 8.7-11.9, range 6.8 (assessment ratio) to 23.1 (F-33 payments to other local governments); rate 7.7, sale price
9.3, home value 9.8, income 17.6, spending per pupil 8.5, property tax per pupil 14.7, pupils 8.2, asking rent 9.5,
move-outs 10.3. The change-based bandwidth (median 11.3) is uncorrelated with the level one (−0.06). None hit the [3, 60]
caps; the Altos repeat index (0 in 2017 by construction) has none and uses 15. At these narrower windows the h = 15 flags
drop from 9 to 5 (property tax per pupil, equipment and transportation stay; the rate and four F-33 items go).

What it means: bigger initial gaps narrowed more, in proportion, after 2017, and nothing else responds to the size of the
gap in a way that passes both tests and both samples; the closest is district property tax per pupil (−12% in high-gap
pairs, flat before, but absent in the density sample). Pre-2017 changes between the two groups are balanced in the
binary split, but not in the continuous one, so a triple difference that uses the gap linearly inherits the pre-trends
of the trend-balance entry.

![flagged contrasts, rate-gap median, main sample, h = 15](c52_grouped_rate_main.png)

## How
- **Outline:** `tb_build.R (own-state tract tables; main within 60 mi for bandwidths) + yr_panels.R (40 panels) + F-33 items + SOI ZIP → pair groups (2016-17 rate gap within 15 mi; exposure gap) → per group, outcome, year: kernel-weighted local-linear RD of the level and of the change vs 2017 (fixest, pair-demeaned within the window, SE by county) → contrast hi − lo (independent SEs) → weighted pre slope 2013-17, post means 2018-19 / 2020-24, flags → balance of the 2013 → 2017 change by group and pooled on the signed gap`.
- **Choices:**
  - Groups on the main sample: pairs with ≥ 5 tracts per side within 15 mi (75); gap = mean over high-side tracts of the
    tract's mean 2016-17 effective rate (100 × eff50, ≥ 50 parcels) minus the low side; median split, terciles at 0.26 /
    0.69 pp; exposure gap = |mean county d_salt_own high side − low side| within 15 mi (`exposure_components_county.csv`,
    as `08_pair_exposure_split`). Density-selected pairs take the main-sample groups (65 of its 68 pairs).
  - Estimator: local linear, triangular kernel, weights = kernel × 1/n_pair (equal pair weights) or kernel only
    (tract-weighted), pair demeaning within the window; feols with cluster by county. Verified against rdrobust on the
    2017 rate: identical point estimate (0.8282), SE 0.1358 vs 0.1348 (conventional, not robust bias-corrected).
  - Bandwidths: `rdrobust(bwselect = "mserd", cluster = cty)` on the pooled main sample within 60 mi for each outcome's 2017
    level (pair-demeaned); the 2013 → 2017 change as a check; caps [3, 60] and a flag (`c52_bandwidths.csv`); one h per
    outcome across years, groups and samples. h = 15 and 30 as comparison columns.
  - Relative series = RD of the within-unit change y(t) − y(2017); contrast SE = sqrt(se_hi² + se_lo²). Continuous
    version = pair-year side gap (level, within 15 mi, ≥ 5 tracts per side) relative to 2017 regressed on the gap across
    pairs by year (HC1). Summary rule as 39 (weighted pre slope of the level series, post SE = sqrt(mean SE²)).
  - Balance: change 2013 → 2017 (ACS release 2013 → 2018) per unit; same RD by group at the outcome-specific h and at 15;
    contrast with Holm across outcomes within grouping × sample × bandwidth; SD units = SD of the change over main-sample
    tracts within 30 mi; pooled: `chg ~ D + sd_mi + sd_mi:high + high | pair`, D = (2·high − 1) × gap (pp) or exposure gap
    ($k), within the outcome's h, SE by pair.
  - SOI ZIP: `returns_zipcode` (returns, itemisers, SALT and property-tax deduction amounts), `returns_zipcode_agi`
    (stubs ≥ 5 = AGI ≥ $100k), `soi/zip_composition.csv`; ZIPs with ≥ 100 returns; tract → modal situs ZIP
    (`salt_exposure_tract_zip2016.csv`). Deductions per itemiser jump mechanically in 2018 (TCJA shrank the itemiser
    pool). Not available: ZIP-level migration (SOI migration is county-level), ACS rent and poverty at the tract level.
  - F-33 items per pupil, 0 → NA (51 items incl. revenue by source, spending by function, salaries / benefits, capital,
    debt, cash); SEDA to 2018.
- **Inputs:** as the yearly entry plus `data/built/census_finances/district_finance.rds` (all columns),
  `data/database.db` (`returns_zipcode`, `returns_zipcode_agi`), `data/built/soi/zip_composition.csv`,
  `data/built/exposure/{salt_exposure_tract_zip2016,exposure_components_county}.csv`, `data/built/geo/iv_tract_side_ownstate.rds`
  (within 60 mi). Gitignored, laptop only.
- **Scripts:** `code/designs/border_rd/40_grouped_diff_in_disc.R` (`REUSE=1` keeps the saved fits and bandwidths and adds
  only missing group-runs) → `output/designs/border_rd/c52_grouped_diff_in_disc.csv.gz` (long, 11 group-runs + contrasts +
  continuous; 3.6 MB gzipped), `c52_grouped_summary.csv`, `c52_balance_changes.csv`, `c52_bandwidths.csv`, `c52_pair_groups.csv`,
  `c52_grouped_diff_in_disc.txt`, `figures/c52_grouped_{rate_main,rate_density,exposure_main}{,_hopt}.png`, `figures/c52_balance_changes.png`.
  Fits ≈ 1 hour (bandwidth selection ≈ 10 min, 49,000 local-linear fits).
- **Check:** 75 pairs, median gap 0.43 pp; rate contrast 2020-24 at h = 15 −0.227 pp (t −3.4), continuous −0.298 pp per
  pp (t −4.6), optimal h 7.7 mi; property tax per pupil contrast −0.117 (t −2.8); balance contrasts rate-gap median at
  optimal h: 5 of 98 at 5%, 0 Holm; pooled continuous 33 of 97, 6 Holm; bandwidth median 9.91.

## Open
- The rate contrast's pre-trend at its own 7.7-mi bandwidth (t −4.1) vs none at 15 mi says the near-line cells of
  high-gap pairs were already converging before 2017; a pair-specific-trend version would settle whether the post-2017
  proportional narrowing is more than that.
- Property tax per pupil in high-gap pairs (−12%) is the one finance result with a flat pre-period in the main sample;
  it needs the per-district (not per-tract) RD of `05` and the density sample's view (there it is −4%, n.s.).
- The flat-pre rule rejects a third of contrasts; with 100 outcomes and 11 runs the flag counts are near chance, so any
  F-33 item should be read as a hypothesis for the DDD of `district_border`, not a result.
