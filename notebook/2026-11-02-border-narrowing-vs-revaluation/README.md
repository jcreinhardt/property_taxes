---
date: 2026-11-02
title: Does the post-2017 narrowing of the border rate gap reverse when the higher-rate side revalues?
question: The effective-rate gap at state lines narrowed by −0.2 to −0.3 pp by 2020-24 through prices and assessment ratios while bills and nominal rates stayed flat; if that is the roll lagging a relative price rise on the high side, the gap should jump back when the high side's county revalues. Does it?
status: current
code: property_taxes 60b9940 + uncommitted code/designs/border_rd/42_narrowing_vs_revaluation.R (with tb_build.R, yr_panels.R) and code/designs/assessment_lag/03 (branch claude/tax-rate-appraisal-variation-3db049)
tags: border, revaluation, assessment lag, event study, difference in discontinuities, levy offset
---

Builds on [2026-11-02-border-designs-synthesis](../2026-11-02-border-designs-synthesis/README.md) (the narrowing and its
appraisal-lag reading) and [2026-11-02-revaluation-intervals](../2026-11-02-revaluation-intervals/README.md) (county-wide
roll steps, regimes, tract-level steps in the town-assessing states).

## Answer
**The assessment-ratio gap reverses at revaluation; the effective-rate gap does not.** When the high side's assessing unit
steps, its assessment ratio jumps +0.16 log, its nominal rate falls −0.13 log, bills rise 3% and the effective rate rises
0.02-0.04 pp for two years and then falls back. The narrowing of the rate gap by 2020-24 is −0.17 to −0.19 pp where the
high side revalued in 2018-24 and −0.31 to −0.33 pp where it did not (within pairs that have both: −0.21 to −0.25 vs
−0.22 to −0.36, contrast +0.01 to +0.10, n.s.), and it is the same −0.15 / −0.16 pp in annual and cyclical regimes
(−0.36 in the rarely-revaluing NJ / NY / PA / CT counties). So the roll lag explains the ratio part of the narrowing, not the
rate part: revaluations are offset by the nominal rate (as in the levy-offset result of 2026-11-02-effective-rate-variance-assessment),
and what fell after 2017 on the high side is the bill relative to the price, which a revaluation does not undo.

| high side within 15 mi (equal pair weights, SE by county; mean of 2020-24 vs 2017, high − low side) | share of high-side tracts | assessment ratio (log) | effective rate (pp) | nominal rate (log) | bill (log) | sale price (log) |
|---|---|---|---|---|---|---|
| regime annual (county's median tract moves > 1% in ≥ 90% of years) | 0.41 | −0.055 (0.026) | −0.153 (0.038) | +0.001 (0.021) | +0.035 (0.022) | +0.083 (0.041) |
| regime cyclical | 0.33 | −0.005 (0.024) | −0.158 (0.034) | −0.023 (0.021) | −0.014 (0.025) | −0.104 (0.060) |
| regime rarely (no county-wide step 2013-24) | 0.26 | −0.193 (0.056) | −0.357 (0.101) | +0.095 (0.040) | −0.036 (0.025) | +0.064 (0.047) |
| non-annual, county-wide step in 2018-24 | 0.54 | −0.009 (0.026) | −0.174 (0.033) | −0.037 (0.020) | −0.016 (0.024) | −0.099 (0.061) |
| non-annual, no county-wide step 2018-24 | 0.46 | −0.160 (0.052) | −0.310 (0.090) | +0.078 (0.036) | −0.038 (0.024) | +0.056 (0.042) |
| contrast stepped − not (all pairs) | | **+0.151 (0.053)** | +0.135 (0.090) | **−0.115 (0.036)** | +0.022 (0.028) | −0.155 (0.071) |
| contrast within the 28 pairs with both groups | | **+0.108 (0.055)** | +0.014 (0.072) | −0.056 (0.037) | +0.032 (0.036) | −0.200 (0.121) |
| non-annual, assessing-unit step 2018-24 (tract step in town states) | 0.71 | −0.016 (0.026) | −0.186 (0.033) | −0.037 (0.020) | −0.024 (0.022) | −0.081 (0.055) |
| non-annual, no unit step 2018-24 | 0.29 | −0.199 (0.049) | −0.325 (0.100) | +0.129 (0.037) | −0.017 (0.026) | +0.051 (0.046) |
| contrast stepped − not (all pairs) | | **+0.182 (0.045)** | +0.140 (0.094) | **−0.166 (0.037)** | −0.006 (0.029) | −0.132 (0.065) |
| contrast within pairs with both groups | | **+0.184 (0.049)** | +0.104 (0.091) | **−0.147 (0.038)** | −0.008 (0.031) | −0.175 (0.091) |

- **Event study around steps (non-annual counties, tract + pair × year FE, ref k = −1).** High side at k = 0 / +1 / +2 / 3+ after
  a county-wide step: AV per parcel +0.165 / +0.146 / +0.135 / +0.150; assessment ratio +0.160 (0.034) / +0.147 / +0.122 / +0.131;
  nominal rate −0.126 (0.034) / −0.108 / −0.114 / −0.124; bill +0.032 (0.008) / +0.038 / +0.020 / +0.024; effective rate +0.023 (0.016) /
  +0.016 / −0.035 / −0.043 pp (log: +0.027 (0.011) / +0.024 / −0.018 / −0.008); sale price −0.004 (0.014) / −0.007 / 0.000 / −0.009.
  The low side's steps are larger (ratio +0.295, nominal −0.250, bill +0.041, rate +0.041 pp) because the low side's rolls had
  drifted further. Around the first step after 2017 (never-stepped tracts as controls) the high side shows ratio +0.151 (0.051),
  nominal −0.120 (0.051), bill +0.038 (0.013), rate +0.043 (0.020) pp at k = 0, then +0.002, −0.052, −0.122 (0.050) at k = 1, 2, 3+:
  the step lifts the rate for one year and the narrowing resumes. Prices do not move at steps (−0.024 (0.024) at k = 0). Tract-level
  (assessing-unit) steps give the same picture (ratio +0.165, nominal −0.132, bill +0.035, rate +0.039 (0.011) pp at k = 0).
- **Reversal sizes (first-step cohorts 2019-23, tract-weighted, h = 15).** Gap vs 2017 at τ − 1 and at τ..τ + 1: assessment ratio
  −0.072 → −0.017 (77% of the pre-step narrowing undone; unit steps −0.099 → −0.018, 81%); nominal rate +0.060 → −0.011; effective
  rate −0.087 → −0.118 pp (no reversal: −0.031; unit −0.120 → −0.143); bill +0.016 → +0.038; sale price −0.048 → −0.037.
- **By years since the last step as of 2024 (non-annual high side, county-wide):** rate 2020-24 −0.160 (0.033) at 0-1 years, −0.235
  (0.070) at 2-3, −0.354 (0.100) with no step since 2013; ratio −0.045, +0.003, −0.188; nominal −0.029, −0.043, +0.086. The
  "none since 2013" group is NJ (1,309 of 1,956 tracts), NY, PA, CT; with tract-level steps the never group shrinks to 814 tracts and
  shows rate −0.307 (0.089), ratio −0.210 (0.042), nominal +0.138 (0.037).
- h = 30: stepped vs not contrasts ratio +0.154 (0.054) / +0.151 (0.040) (county / unit), rate +0.104 (0.084) / +0.078 (0.084), nominal
  −0.090 (0.039) / −0.130 (0.035); regimes rate −0.125 / −0.128 / −0.330 pp.

What it means: the appraisal lag is real and visible (the ratio gap opens where the high side does not revalue and closes
when it does), but it is not what the effective-rate gap measures. Revaluations redistribute the levy and reset the
nominal rate; the bill per parcel barely moves (+3%), so bill / price does not jump back. The rate narrowing after 2017 is
the high side's bills failing to keep up with its prices (the levy does not rise with the market), present under every
regime, and larger where the roll is frozen (the nominal rate there rises +0.08-0.13 log because bills grow on a flat AV).
It is not a nominal-rate response and not a roll artefact.

![gap by whether the high side revalued](c54_group_series.png)

## How
- **Outline:** `a03_county_years.csv` (county × year steps, regimes) + `kpanel/roll_tract_*` (tract's own > 5% steps for CT MA ME NH NJ NY
  RI VT MI WI) → tract table of `tb_build.R` (own-state assignment, within 30 mi) with county regime, steps 2018-24, first post-2017
  step, last step as of 2024, both definitions → CoreLogic tract-year outcomes of `yr_panels.R` as within-tract changes since 2017 →
  (A) distributed-lag event study around every step of the tract's own unit, k = −3..+3, end bins = counts of steps 3+ years away
  (Schmidheiny–Siegloch), ref k = −1, by side; (B) the same around the first step after 2017; (C) yearly RDs of the change since 2017
  by high-side group (40's estimator); (D) sizes and reversal from the cohort series.
- **Choices:** steps and regimes exactly as `assessment_lag/03` (county-wide step = median tract |Δ log AV/parcel| > 5%, ≥ 10 tracts
  of ≥ 100 parcels; annual = median tract > 1% in ≥ 90% of years); tract step = own |Δ| > 5% with |Δ log parcels| < 0.1; "unit"
  definition = tract step in the ten town-assessing states, county-wide elsewhere; event studies on non-annual counties within 15 mi
  with tract + pair × year FE, weights 1/n(pair, year), SE by county (all counties as a check in the csv); group RDs: local linear
  in signed distance, triangular kernel, h = 15 (30), pair × year FE, group-specific high-side slopes, weights kernel / Σ kernel per
  pair-year (equal pair weights), SE by county; 2020-24 and 2018-19 means and contrasts as linear combinations with the full
  vcov; "pairs with both groups" = pairs whose high side has tracts in both groups within 30 mi (28 county-wide, 33 unit); reversal = gap at τ − 1
  vs mean over τ..τ + 1 from the cohort series, cohorts 2019-23 pooled with tract weights; counties outside a03 (7% of tracts,
  small counties) keep their low-side tracts and lose their high-side ones.
- **Inputs:** `output/designs/assessment_lag/a03_county_years.csv` (03), `data/built/corelogic/kpanel/roll_tract_2012..2024.parquet`
  (SOM `k_panel.sbatch`), `data/built/geo/iv_tract_side_ownstate.rds`, `iv_tract_nb.rds`, `data/built/corelogic/tract_year.rds`,
  `output/designs/border_rd/c41_sample_competition.csv` (loaded by `tb_build.R`, unused here). Data files gitignored, laptop only.
- **Scripts:** `code/designs/border_rd/42_narrowing_vs_revaluation.R` → `output/designs/border_rd/c54_event_study.csv`,
  `c54_group_series.csv`, `c54_sizes.csv`, `c54_reversal.csv`, `c54_highside_counties.csv`, `c54_narrowing_vs_revaluation.txt`,
  `figures/c54_event_study.png`, `c54_group_series.png`. Runtime 1.3 minutes on the laptop.
- **Check:** 16,648 tracts within 15 mi, 90 pairs, 93% with the county in a03; high-side shares annual / cyclical / rarely 0.41 /
  0.33 / 0.26; event study county steps, high side, k = 0: ratio +0.160 (0.034), nominal −0.126 (0.034), rate +0.023 (0.016) pp;
  rate 2020-24 stepped −0.174 (0.033) vs no step −0.310 (0.090), ratio contrast +0.151 (0.053); cohort reversal ratio −0.072 → −0.017.

## Open
- Annual states have no events: their −0.15 pp narrowing with a −0.055 ratio change comes from IL (township assessors + the state
  multiplier), OR (Measure 50's 3% cap, a permanent lag) and the Sun Belt's annual tracking, not from a frozen roll.
- Upstate NY is missing from the 2019 roll, so NY steps in 2019-20 and the 2019 outcomes there are unreliable; NJ and PA town steps
  are measured at the tract, which mixes partial revaluations with town-wide ones.
- The one-year lift of the rate at a step (+0.02-0.04 pp) and its fade is consistent with the levy offset being complete within a
  year; the district levy and the F-33 property-tax revenue around steps would show that directly.
- Why the high side's bills did not follow its prices after 2017 (levy limits, rate caps, slower spending growth) is the question
  the property-tax-per-pupil result of 2026-11-02-border-grouped-diff-in-disc points at.
