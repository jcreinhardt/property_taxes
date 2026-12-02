---
date: 2026-11-02
title: State-border designs after the 2026-11-02 runs: what survives balance, grouping and the adaptive estimator
question: Pooling everything we ran today at state borders (trend balance, yearly discontinuities for all outcomes, the grouped difference in discontinuities by initial rate gap, and the spatially adaptive estimator), which effects are real and which were artefacts of the estimator?
status: current
code: property_taxes 60b9940 + uncommitted code/designs/border_rd/{tb_build,yr_panels,37,38,39,40,41} and text/notes/border_estimand.md (branch claude/tax-rate-appraisal-variation-3db049)
tags: border, synthesis, difference in discontinuities, triple difference, adaptive bandwidth, SALT cap
---

## Answer
**One effect survives everything: the effective-rate gap at state lines closes after 2017, in proportion to its initial size.** Nothing
else — sorting, income, home values, district finance, pupils, rents, moves — survives the cleaner samples and the adaptive estimator.
**Update, same night (42, notebook 2026-11-02-border-narrowing-vs-revaluation):** the assessment-ratio part of the narrowing is roll lag and
reverses at the high side's next revaluation (80% of the pre-step ratio narrowing undone at the step), but the effective-rate narrowing does
not: at a step the nominal rate falls by the roll jump (levy offset), bills rise 3%, the rate ticks up 0.02–0.04 pp for a year and resumes
narrowing; it is the same where the high side revalued (−0.17 to −0.25 pp) and where it did not (−0.31 to −0.36), and the same in annual
and cyclical regimes (−0.15 / −0.16). The narrowing is the high side's bills not keeping up with its prices: levies do not rise with the
market, and where the roll is frozen the nominal rate rises +0.08 to +0.13 log on a flat AV instead.

| result | pooled yearly RD (39) | grouped contrast, above − below median gap (40) | adaptive, population weights (41) | adaptive, DL weights (41) |
|---|---|---|---|---|
| effective rate, 2020-24 vs 2017 | −0.32 pp (0.09) | −0.23 pp (0.07) | −0.22 (0.08); contrast −0.14 to −0.18 (0.05–0.06) | −0.11 (0.03); contrast −0.12 (0.06) |
| dose-response per pp of local gap | — | −0.30 per pp (continuous, pair blocks) | −0.13 to −0.19 across points; **−0.21 to −0.27 within pairs** with an independent local gap (split sample, 2014-16 levels) | −0.14 to −0.23 across points |
| median sale price | +0.06 (0.04) | +0.05 (0.07) | +0.02 (0.03); contrast 0 to +0.04 | +0.01 (0.02) |
| assessment ratio | −0.09 (0.06), pre-trend | −0.01 (0.06) | −0.06 (0.04) | −0.03 (0.02) |
| bills, nominal rate | 0 | 0 | 0 | 0 |
| spending per pupil | −3.3% (1.7) | −3.7% (2.1), pre-trend | −1.7% (1.3); contrast −1.6 to −2.8% (1.9) | −0.4% (1.0) |
| property tax per pupil | −5.6% (pre-trend) | −12% (4) | contrast −6 to −10% (4–7), district units; 43: −10% (5), from low-gap high sides raising levies | — |
| pupils | +2.9% (1.3) | +2% (2) | +1.2% (1.3); contrast 0 | 0 |
| home value, income, population, owner share, moves, rents | 0 or pre-trend | 0 | 0 | 0 |

- **Balance.** Levels differ across the line (known), pre-2017 *trends* do not, except home value (−0.34 SD at the line, −0.21 to −0.49 SD per
  pp of gap across pairs) and income (−0.08 SD per pp in the pooled design), both of which stop at 2017. The binary median split of pairs is
  balanced in pre-changes (5 of 98 at 5%, 0 Holm); a linear-in-gap specification is not (33 of 97, 6 Holm). Hence the binary triple difference.
- **Weights and blocks.** Population or parcel weights lean on NJ-NY and NJ-PA (a quarter of the border population) and change nothing in
  sign. Pair blocks are coarse: the local gap varies within pairs almost as much as between (SD 0.34 vs 0.55 pp net of noise; NJ-NY runs
  from +1.1 pp at New York City to −0.9 pp upstate), but segment blocks and own-local-D grouping move the rate contrast only within
  −0.09 to −0.31 pp and kill the price contrasts.
- **The adaptive estimator** (local fits every 10 km along the boundary with a product kernel, nearest-neighbour bandwidths) gains ~25% in
  within-pair standard errors but nothing at the aggregate with estimand-preserving weights, because the all-boundary variance is
  between-pair heterogeneity; the right SE is the between-block one, and inverse-variance weights change the estimand toward the
  low-variance Southern boundaries (rate δ −0.11 instead of −0.22). It halves 39's spending and pupil effects and removes the price gain.
- **Density-selected pairs** (68, no metro cores): rate narrowing −0.13 to −0.18 pp on a widening pre-trend; home value −2.5% and assessment
  ratio −4% pass; spending, pupils, property tax per pupil do not.
- **The narrowing follows the effective-rate gap, not the statutory-rate gap.** With the local gap measured from nominal rates (bill/AV), which is
  uncorrelated with the effective-rate gap across pairs (r = 0.01), the within-pair slope is −0.03 to −0.10 and the across-point slope +0.03.
  Sale price +0.10 and hedonic +0.06 to +0.08 per pp within pairs survive the independent gap; spending −0.03 (n.s.).
- **Why bills lag prices on the high side (43, notebook 2026-11-02-border-levies-f33): levy limits bind.** District-level border panel
  (2,363 districts within 15 mi, F-33 + roll aggregates, equal district weights): bills per parcel are flat relative to the low side only
  where the high side's state caps levy or AV growth (−0.02 log; rate −0.23 pp), while in the no-limit states bills rise +0.03, school
  property tax per pupil +18% and the rate narrows only −0.07 pp; rollback states −0.12 (Texas HB 3 compression). Composition is out
  (parcels, billed share, total vs per-parcel bills all zero). Capped high sides were compensated by state aid (+10% per pupil), so
  spending is flat. The −12% property-tax-per-pupil contrast of 40 is −10% (t ≈ 2) with district units and comes from low-gap pairs'
  high sides raising levies (+5%) while high-gap, mostly cap-state, high sides could not — not a levy cut by high-rate districts.
- **SALT reading.** The rate-gap and exposure-gap groupings are independent (cross-tab 18/19/19/19). By exposure gap the rate contrast is
  −0.10 (n.s.) and nothing else flags. The narrowing is therefore a border / tax-competition fact about high-rate sides after 2017, not a
  cap-exposure fact; its measured channel is prices rising faster than bills on the high side, with the assessment-ratio component a
  transitory roll lag (42).

## How
- **Outline:** tracts within 15-60 mi of state lines (own-state assignment, `build/geo/07`) with tract-, ZIP- and district-year panels
  (`tb_build.R`, `yr_panels.R`) → 37/38 balance in 2013→2017 changes (RD at the line, across pairs, pair × year panel, pooled signed-gap
  design, population/parcel weights) → 39 yearly RDs of levels for 40 outcomes, relative to 2017 → 40 grouped difference in discontinuities
  (pairs split at the median 2016-17 gap, outcome-specific MSE-optimal bandwidths, 100 outcomes incl. 51 F-33 items and 9 SOI ZIP items,
  balance in changes by group) → 41 adaptive estimator (boundary points every 10 km, product kernel, Kish-n bandwidths, HAC30 SEs,
  end-point fix, pair / segment blocks, district units, binned dose-response).
- **Choices:** 2017 reference; SD units of the 2017 level; triangular kernel; pair-demeaned outcomes; SE by county (39/40) or between-block
  (41); flat-pre / moves-post = pre slope |t| < 2 and post mean |t| > 2; equal pair weights as the headline, population/tract/DL alongside.
- **Inputs:** `data/built/geo/iv_tract_side_ownstate.rds`, `iv_tract.parquet`, `corelogic/tract_year.rds`, `corelogic/price_indices/*`,
  `acs/acs_tract_year.rds`, `census_finances/district_finance.rds`, `altos/tract_year*.rds`, `dataaxle/*` tract move-outs, SOI ZIP
  tables; TIGER cb 2020 state lines. All gitignored, laptop only.
- **Scripts:** `code/designs/border_rd/37_trend_balance.R` (c49), `38_trend_balance_weighted.R` (c50), `39_yearly_rd_all_outcomes.R` (c51),
  `40_grouped_diff_in_disc.R` (c52), `41_adaptive_bandwidth_rd.R` (c53), `42_narrowing_vs_revaluation.R` (c54), `43_border_levies_f33.R` (c55); the estimand in `text/notes/border_estimand.md`.
- **Check:** 39 rate rel. 2023 −0.377 pp; 40 rate contrast 2020-24 −0.227 (0.066), property tax per pupil −0.116; 41 b30 population rate δ
  2020-24 −0.223 (0.083), DL −0.113 (0.026), dose-response across bins −0.04/−0.08/−0.15/−0.25 pp by quartile of local gap; split-sample within-pair slope −0.26 (0.10) per pp.

## Open
- Local gaps are reliable above 30 effective tracts per side (within-pair correlation of two half-samples 0.86) and only half reliable at
  10-30 (0.49); a third of the naive within-pair slope (−0.40) was shared sampling error.
- Done (42, 43): the ratio narrowing reverses at revaluation, the rate narrowing does not, and it sits where levy limits bind. Next:
  the tax-competition reading proper — do no-limit high sides raise levies *because* of the low side (dose in the local gap for the
  no-limit pairs only, 11 pairs, thin), and the state-aid compensation as a channel of the cap's incidence on state budgets.
- Property tax per pupil (−6 to −12%, t 1.1–2.8 depending on units and blocks) is the one finance result worth a dedicated look at the
  district level with the F-33 revenue detail.
