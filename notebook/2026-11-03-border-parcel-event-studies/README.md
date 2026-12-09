---
date: 2026-11-03
title: Parcel-level border event studies: full CoreLogic data (Bouchet, 2026-11-04)
question: Do the state-border discontinuities in effective rates, assessment ratios, nominal rates, bills, sales, turnover and prices move after 2017, estimated parcel by parcel at a 5-km grid of boundary points with one fixed bandwidth per outcome and boundary-average weights (CTY post-aggregation), and does the change scale with the point's own 2017 rate gap?
status: current (full data, 2026-11-04; replaces this entry's 1% pipeline check and every yearly number produced before the half-split fix)
code: property_taxes 60b9940 + uncommitted code/designs/border_parcel/00-07, 03b, bp_common.R, run_bouchet.sbatch, code/build/corelogic/bouchet/m_border_parcels.sbatch, code/build/corelogic/som/m_border_* (worktree pensive-bell-8a123e)
tags: border, RD, parcel, bandwidth, aggregation, nominal rate, event study, SALT
---

Design: `text/notes/border_parcel_rd_design.md`, estimand `text/notes/border_estimand.md`, method `.claude/skills/boundary-rd/SKILL.md`.
The pooled-by-distance estimator (07) is reported here too; its own entry `2026-11-04-border-parcel-pooled-diff-in-disc` still holds the 1% check.

## Answer
**Data.** 52.1m residential parcels in the 35-mi prefilter; 49.7m pic 10/11 units with coordinates, **41.36m within 30 mi** of a
line and not beyond a line end (107 pairs). 26.6m arm's-length sales 2012-24 (22.5m price-valid, 19.8m with an effective rate,
10.9m with a nominal rate on market value). Indicators on the balanced panel (roll every year 2014-24): 31.9m parcels (64%).
Boundary points with a 2017 side sign (sign half): 3,831 of 7,734. Bandwidths h_B (km): eff_rate 5.5, log_eff 4.9, ratio 5.8,
nominal_mv 4.5, log_bill 4.5, log_av 5.1, log_price 4.2, sale_d 3.2, turnover_d 3.6. Support (>= 30 sales / 200 parcel-years per side
in 2016-17 at h_B): eff_rate 752 points / 3,749 km (34% of the 2016 density dropped), ratio 788, log_bill 576, log_price 578,
nominal_mv 209 (74% dropped), sale_d 430, turnover_d 474; repeat-sales index 372 points.

**2017 discontinuity (high minus low side, density weights, all parcels):** effective rate **+0.730 pp** (estimation half 0.713;
uniform weights 0.556), log effective rate +0.53, ratio +0.040, nominal rate on market value +0.68 pp, log bill +0.26, log AV -0.19,
log price **-0.26** (uniform -0.12), sale and turnover rates within 0.3 pp.

**Event study (difference vs 2017; 95% CI from the HAC-along-the-boundary SE, Bartlett 30 km; the county-cluster SEs of 03 are 8-44
times smaller and treat the points as fixed, so they are not the headline).** The effective-rate gap is flat before 2017 and
**narrows by 0.08 pp in 2018-20 and 0.22-0.32 pp by 2021-24** (density weights, all parcels; t = 3.6 in 2024); the ratio and
the log effective rate narrow with it (ratio -0.06 to -0.10 from 2021, log_eff -0.13 to -0.18). Bills, prices, sales, turnover and
the repeat-sales index show no break (repeat index +0.17 (0.06) in 2024 only). The nominal rate on market value is noisy before 2017
(+0.8 to +1.1 pp, SE ~1, 209 points) and slightly positive 2018-22. Uniform weights give the same picture (eff_rate -0.07 in 2018,
-0.23 (0.035) by 2024). Density weights, all parcels:

| outcome | 2014 | 2015 | 2016 | 2018 | 2019 | 2020 | 2021 | 2022 | 2023 | 2024 |
|---|---|---|---|---|---|---|---|---|---|---|
| eff_rate | 0.072 (0.075) | 0.030 (0.084) | -0.027 (0.044) | -0.075 (0.057) | -0.079 (0.055) | -0.081 (0.053) | -0.218 (0.054) | -0.260 (0.068) | -0.292 (0.075) | -0.317 (0.089) |
| log_eff | 0.020 (0.064) | -0.034 (0.064) | -0.037 (0.030) | -0.077 (0.035) | -0.087 (0.032) | -0.065 (0.026) | -0.131 (0.031) | -0.142 (0.046) | -0.119 (0.032) | -0.175 (0.050) |
| ratio | 0.092 (0.053) | 0.047 (0.018) | -0.011 (0.012) | -0.012 (0.011) | -0.004 (0.012) | -0.011 (0.019) | -0.056 (0.028) | -0.070 (0.032) | -0.069 (0.033) | -0.097 (0.043) |
| nominal_mv | 0.787 (0.983) | 1.054 (0.927) | 0.228 (0.477) | 0.422 (0.383) | 0.266 (0.154) | 0.212 (0.152) | 0.265 (0.083) | 0.199 (0.084) | -0.211 (0.185) | -0.154 (0.094) |
| log_bill | 0.036 (0.101) | 0.054 (0.077) | -0.039 (0.070) | 0.001 (0.049) | -0.024 (0.050) | -0.063 (0.054) | -0.191 (0.079) | -0.030 (0.064) | -0.031 (0.059) | -0.102 (0.069) |
| log_price | 0.036 (0.048) | 0.005 (0.042) | -0.005 (0.034) | 0.018 (0.043) | 0.035 (0.063) | 0.001 (0.039) | -0.081 (0.051) | 0.022 (0.034) | 0.029 (0.050) | 0.147 (0.099) |
| sale_d | -1.622 (1.754) | -1.486 (0.939) | -1.383 (0.966) | -2.831 (2.496) | -0.313 (0.547) | -1.946 (2.169) | 0.105 (0.246) | -1.072 (1.154) | -0.681 (1.096) | -1.322 (1.634) |
| turnover_d | -0.084 (0.421) | -0.980 (0.640) | 0.685 (0.749) | -1.024 (0.762) | 0.480 (0.451) | 0.407 (0.767) | 1.528 (1.426) | 0.398 (0.858) | -0.370 (0.478) | -1.198 (0.678) |
| repeat_index | 0.009 (0.041) | -0.015 (0.045) | 0.034 (0.037) | -0.013 (0.049) | 0.044 (0.038) | 0.045 (0.054) | -0.080 (0.097) | 0.160 (0.093) | 0.027 (0.066) | 0.173 (0.056) |

(sale_d, turnover_d in pp; the other three versions -- density/estimation half, uniform/all, uniform/estimation half -- are in
`output/designs/border_parcel/p05_corelogic_event_studies.csv`, columns `diff`, `se_hac`.) Estimation half, density weights:

| outcome | 2014 | 2015 | 2016 | 2018 | 2019 | 2020 | 2021 | 2022 | 2023 | 2024 |
|---|---|---|---|---|---|---|---|---|---|---|
| eff_rate | 0.086 (0.097) | 0.082 (0.075) | 0.028 (0.060) | -0.067 (0.067) | -0.068 (0.061) | -0.054 (0.053) | -0.172 (0.076) | -0.244 (0.065) | -0.294 (0.079) | -0.322 (0.085) |
| log_eff | 0.090 (0.063) | 0.050 (0.086) | 0.003 (0.050) | -0.085 (0.048) | -0.076 (0.045) | -0.020 (0.032) | -0.075 (0.050) | -0.139 (0.051) | -0.096 (0.044) | -0.168 (0.060) |
| ratio | 0.095 (0.053) | 0.059 (0.018) | -0.012 (0.014) | -0.004 (0.013) | 0.006 (0.015) | 0.001 (0.020) | -0.047 (0.030) | -0.051 (0.033) | -0.068 (0.034) | -0.090 (0.043) |
| nominal_mv | 0.860 (1.065) | 1.424 (1.194) | 0.482 (0.540) | 0.401 (0.351) | 0.265 (0.154) | 0.202 (0.147) | 0.261 (0.069) | 0.182 (0.080) | -0.180 (0.188) | -0.139 (0.094) |
| log_bill | 0.070 (0.115) | -0.126 (0.272) | 0.038 (0.113) | 0.055 (0.103) | 0.034 (0.098) | 0.026 (0.099) | -0.055 (0.095) | 0.001 (0.095) | -0.064 (0.097) | -0.044 (0.130) |
| log_price | -0.032 (0.067) | -0.020 (0.053) | -0.018 (0.073) | -0.005 (0.062) | 0.013 (0.088) | -0.017 (0.064) | -0.159 (0.078) | -0.002 (0.050) | -0.006 (0.067) | 0.103 (0.126) |
| sale_d | 1.723 (1.565) | -1.687 (1.340) | -0.092 (0.761) | -3.809 (3.716) | 1.158 (0.903) | -0.491 (0.892) | 1.482 (1.836) | -0.831 (0.846) | -0.238 (0.767) | -1.876 (1.581) |
| turnover_d | -0.068 (0.698) | -0.592 (0.555) | 0.875 (0.584) | -1.736 (1.696) | 0.332 (0.539) | 0.594 (0.941) | 1.470 (1.136) | 0.130 (0.760) | -0.001 (0.714) | -0.601 (0.361) |
| repeat_index | -0.034 (0.085) | 0.039 (0.058) | 0.041 (0.044) | -0.083 (0.114) | 0.081 (0.045) | 0.096 (0.037) | 0.037 (0.061) | 0.123 (0.060) | -0.067 (0.153) | 0.199 (0.099) |

**Dose-response (06; slope of the point's Δ_bt on its 2017 rate gap D_b from the independent sign half, density weights, HAC SE).**
Effective rate: pooled pre 2013-16 slope +0.037 (pair-cluster SE 0.037), post 2018-24 **-0.206 (0.039)**; yearly slopes -0.03 in
2018 to -0.35/-0.32/-0.39 in 2022-24 (HAC 0.04-0.10). Quartiles of D_b (mean 0.12, 0.40, 0.83, 2.06 pp): mean Δ_bt 2018-24 -0.11,
-0.09, -0.13, **-0.37**: the narrowing is concentrated where the 2017 gap was largest (partly mean reversion of a noisy D_b).
Ratio post slope -0.074 (0.038, pre +0.072), log bill -0.15 (0.05) but pre -0.18 (0.10), log price +0.02 (0.03), repeat index +0.03
(0.09), sale_d -0.73 pp (0.31; pre -1.33), turnover_d -1.48 pp (0.64; pre -0.78). Above- vs below-median D_b contrast 2018-24:
eff_rate -0.15 (HAC 0.12).

**Pooled RD (07, rdrobust per year on all 40.9m parcels with a side, CTY pre-aggregation, county clusters):** 2017 effective-rate
jump +0.61 pp (0.12) at 8.6 km; difference vs 2017 flat before (2012-16 within ±0.12), -0.04/-0.07 in 2018-19, -0.13, -0.18, -0.20,
-0.26, **-0.30 (0.13)** in 2020-24; log_eff 2020-24 mean -0.13 (t -1.4), ratio -0.05 (t -1.0), log bill -0.13 (t -0.9), log price
+0.04, sale and turnover rates within ±0.4 pp. Same direction and size as the point-wise aggregate, with 2-3x larger SEs.

Not shown: that the narrowing is caused by the SALT cap (the dose-response ranks points by the gross rate gap, not by the
TCJA treatment, which the main session builds from the 2017 roll).

## How
- **Outline:** Bouchet pull (`build/corelogic/bouchet/m_border_parcels.sbatch`: grid prefilter -> parcel list -> roll rows 2011-24 and
  fit samples per year -> Frisch-Newton cell fits -> deeds, `border_parcels.parquet`, `border_events.parquet`) -> `01` -> `00` -> `02`
  -> `03` -> `03b` -> `04` -> `05` -> `05b` -> `06` -> `07` (`run_bouchet.sbatch`, source `corelogic`).
- **Choices:** as the 1% entry, plus: half = parity of the last md5 hex digit of the clip (sign half 0 sets hi_state and D_b, estimation
  half 1); nominal_mv = f_j (a + slope AV) / AV in % (f_j = AV / assessor market value per cell x year, county fallback, sale-based
  where mv is not delivered); sale and turnover indicators from 2014 on the balanced panel; 04 repeat-sales only, years with >= 10
  repeat-sale observations per side in the point window (`NYR`), county clusters only with >= 10 counties (else HC1); 06 quartiles
  by findInterval on weighted quartiles; headline SE = HAC along the boundary (30 km Bartlett).
- **Inputs:** corelogic.db on Bouchet (READ_ONLY); pull in `/nfs/roberts/scratch/pi_csl53/jr2728/border_parcel/` (jobs 32048084 head,
  32048898 roll years, 32049660 fit + tail); analysis jobs 32049663 (01-03b, failed at 04), 32051060 (04-07), 32051386 (04-06 after
  the 04 fix). Intermediates in `~/ptax_repo/data/built/corelogic/border_units/` on Bouchet; not on the laptop.
- **Scripts:** `code/designs/border_parcel/00-07, 03b`; outputs `output/designs/border_parcel/p0*_corelogic_*`
  (point x year deltas: `p03_corelogic_point_deltas.csv`, 331k rows).
- **Check:** 41,356,915 units kept; pilot 2016-17 eff_rate delta 0.637 (0.011) at h_B 5.5 km; 2017 eff_rate level 0.730 (dens, all);
  2024 difference -0.317 (HAC 0.089); rd2d agrees with the unit-level closed form at the 82 points with >= 52 units per side (corr 0.9993).

## Open
Support drops two thirds of the boundary length at h_B (34% of the density); nominal_mv rests on 209 points and its pre-period is
noisy. The county-cluster SEs of 03 are far below the HAC SEs (between-point heterogeneity); the uniform bands use the cluster SEs.
