---
date: 2026-11-10
title: Near-border 2SLS on the low-tax side, the cross-border rate gap instrumented by distance
question: Run border_rd/13's distance design as an actual IV, with distance instrumenting the gap between a tract's own and its neighbours' tax rates, so that coefficients are per pp of gap and the SEs are 2SLS SEs.
status: current
code: property_taxes 60b9940 + uncommitted code/designs/border_rd/44_near_border_2sls.R (worktree pensive-bell-8a123e, branch claude/tax-rate-appraisal-variation-3db049)
tags: border, instrument, 2SLS, distance, low-tax side, F-33, CoreLogic, ACS
---

## Answer
Distance is a strong instrument for the cross-border rate gap: −0.24 pp per 10 mi (SE 0.053, t −4.6, F 20.9, 5,394
tracts). But no 2SLS coefficient is significant in any year for any of the 20 outcomes. The largest are in the last year:
district local revenue per pupil −0.10, spending per pupil −0.036, property tax per pupil −0.061 and CoG all-local
expenditure −0.17 per pp, all with 95% CIs that include zero.

The specification:
- **Endogenous:** G_i × year. G_i is the largest |own − neighbour| 2016 median effective rate (%) over tracts *in another
  state* reachable within 30 minutes by car, and 0 if there are none. Districts and counties take the population-weighted
  mean of their tracts' G.
- **Instrument:** distance to the line / 10 mi × year.
- **Model:** y_it = Σ_{t≠2017} β_t (G_i × 1[t]) + unit FE + pair × year FE, SE by county; fixest
  `feols(y ~ 1 | unit + pair^y | i(y, G, ref = 2017) ~ i(y, d10, ref = 2017))`.
- **Sample:** border_rd/13's: rural pairs, low-tax side, within 50 mi (5,742 tracts, 42 pairs; G defined for 5,394).
- **How to read it:** β_t is the change in y between 2017 and year t per pp of cross-border gap. The model is just
  identified year by year, so β_t = reduced form_t / first stage.

How G falls off with distance: tracts within 5 mi average 1.26 pp (82% reach a cross-border tract), 5–10 mi 0.64 pp,
10–20 mi 0.08 pp, and beyond 30 mi 0.

2SLS coefficients, per pp of G, with 95% CIs. "F own" is the median over years of the first-stage F of that year's own
instrument. Every year is in `output/designs/border_rd/c54_near_border_2sls_xabs.csv`.

| Outcome | Unit | N | F own | 2016 | 2019 | 2021 | Last year |
|---|---|---|---|---|---|---|---|
| effective tax rate, % (CoreLogic) | tract | 62,193 | 19.8 | -0.011 [-0.057, +0.035] | +0.070 [-0.071, +0.210] | +0.021 [-0.116, +0.157] | 2024: -0.030 [-0.140, +0.079] |
| log assessed value per parcel (CoreLogic) | tract | 62,420 | 19.8 | +0.012 [-0.010, +0.035] | -0.030 [-0.079, +0.018] | -0.002 [-0.059, +0.054] | 2024: -0.028 [-0.111, +0.055] |
| log median HH income (ACS 5-yr) | tract | 59,272 | 20.9 | +0.001 [-0.007, +0.009] | -0.003 [-0.014, +0.008] | -0.013 [-0.033, +0.008] | 2023: -0.015 [-0.042, +0.012] |
| log median home value (ACS 5-yr) | tract | 59,061 | 21.0 | -0.001 [-0.012, +0.010] | -0.002 [-0.016, +0.012] | -0.005 [-0.029, +0.020] | 2023: -0.018 [-0.051, +0.016] |
| log median sale price (CoreLogic) | tract | 62,378 | 19.8 | -0.016 [-0.054, +0.022] | -0.058 [-0.124, +0.009] | -0.021 [-0.084, +0.043] | 2024: -0.010 [-0.082, +0.062] |
| log population (ACS 5-yr) | tract | 59,330 | 20.9 | +0.001 [-0.003, +0.004] | -0.004 [-0.012, +0.005] | +0.001 [-0.017, +0.019] | 2023: -0.003 [-0.025, +0.019] |
| log tax bill per parcel (CoreLogic) | tract | 62,761 | 19.8 | +0.014 [-0.010, +0.038] | +0.008 [-0.053, +0.069] | -0.002 [-0.038, +0.033] | 2024: -0.014 [-0.078, +0.050] |
| move-out rate, %/yr (Data Axle) | tract | 47,627 | 20.8 | +0.062 [-0.269, +0.394] | +0.208 [-0.139, +0.555] | -0.119 [-0.459, +0.221] | 2021: -0.119 [-0.459, +0.221] |
| owner share (ACS 5-yr) | tract | 59,319 | 20.9 | +0.000 [-0.003, +0.003] | +0.001 [-0.003, +0.005] | -0.002 [-0.009, +0.005] | 2023: +0.000 [-0.008, +0.008] |
| sales per 100 parcels (CoreLogic) | tract | 62,378 | 19.8 | -0.403 [-1.370, +0.564] | -0.056 [-0.570, +0.459] | -0.051 [-0.370, +0.267] | 2024: -0.261 [-0.694, +0.172] |
| log current spending per pupil (F-33 district) | district |  9,892 | 13.8 | +0.003 [-0.009, +0.016] | -0.012 [-0.033, +0.010] | -0.016 [-0.042, +0.010] | 2023: -0.036 [-0.075, +0.004] |
| log enrolment (F-33 district) | district |  9,892 | 13.8 | -0.001 [-0.011, +0.009] | +0.008 [-0.013, +0.030] | +0.016 [-0.015, +0.047] | 2023: +0.019 [-0.018, +0.057] |
| log local revenue per pupil (F-33 district) | district |  9,892 | 13.8 | +0.018 [-0.016, +0.052] | -0.031 [-0.092, +0.031] | -0.074 [-0.201, +0.053] | 2023: -0.104 [-0.233, +0.025] |
| log property tax per pupil (F-33 district) | district |  7,873 | 9.3 | +0.022 [-0.011, +0.055] | -0.008 [-0.053, +0.036] | -0.021 [-0.089, +0.047] | 2023: -0.061 [-0.139, +0.018] |
| log state revenue per pupil (F-33 district) | district |  9,892 | 13.8 | +0.026 [-0.005, +0.057] | +0.014 [-0.018, +0.046] | +0.021 [-0.021, +0.063] | 2023: +0.001 [-0.043, +0.045] |
| log expenditure, all local govts (CoG, census years) | county |    942 | 34.4 | — | — | — | 2022: -0.168 [-0.355, +0.019] |
| log property tax, all local govts in county (CoG, census years) | county |    942 | 34.4 | — | — | — | 2022: -0.009 [-0.168, +0.151] |
| log property tax, school districts in county (CoG) | county |  2,997 | 30.7 | +0.101 [-0.061, +0.264] | +0.059 [-0.091, +0.209] | +0.083 [-0.086, +0.253] | 2022: -0.128 [-0.313, +0.058] |
| log total tax, all local govts (CoG, census years) | county |    942 | 34.4 | — | — | — | 2022: -0.034 [-0.210, +0.142] |
| log total tax, school districts in county (CoG) | county |  3,020 | 31.6 | +0.068 [-0.097, +0.232] | +0.067 [-0.082, +0.216] | +0.073 [-0.095, +0.240] | 2022: -0.109 [-0.291, +0.074] |

Variants that failed the first stage:

| G | First stage per 10 mi (tracts) | F |
|---|---|---|
| own − lowest rate within 30 min (signed) | −0.001 (0.032) | 0.0 |
| largest \|own − neighbour\| within 30 min, any state | −0.110 (0.087) | 1.6 |

On the low side the cheapest neighbour is on the own side, and the maximum over all reachable tracts is driven by
outliers anywhere in the window (90th percentile 4.8 pp). Neither variant identifies anything.

On inference: fixest's `ivwald` F tests all year instruments jointly for each endogenous year, which divides the
relevant F by about 12. Use `F_own` instead.

![2SLS cross-border gap](c54_near_border_2sls_xabs.png)

## How
- **Outline:** low-side tract table (`data/built/geo/low_side_balance_tracts.rds`, dist < 50 mi, minus the metro pairs of
  `c22_low_side_metro_pairs.csv`) → 2016 tract rates (`corelogic/tract_year.rds`: `eff50` × 100, ≥ 50 residential parcels)
  → CSDS drive matrix (`data/external/csds_ttm/tract_drive_le90.parquet`, ≤ 30 min, o ≠ d) → G → `nb_panels(d, c("d10", "G"))`
  → feols IV per outcome.
- **Choices:**
  - The gap uses 2016 rates (pre-cap).
  - Neighbours are tracts with a 2016 rate, in any state other than the tract's own (state = first two digits of the
    tract id).
  - G = 0 when a tract reaches tracts with a rate but none across a state line. Missing when the tract has no 2016 rate
    itself or no reachable tract with one (348 tracts).
  - Outcomes, FE and clustering are as in 13.
- **Scripts:** `GAP=xabs Rscript code/designs/border_rd/44_near_border_2sls.R`. `GAP=signed` (default) and `GAP=abs`
  run the failed variants. The reduced form is 13's linear version (`c26_near_border_event_study.csv`, `z = d10`, figure
  `c26_border_distance_linear_event_study.png`).
- **Outputs:** `output/designs/border_rd/c54_near_border_2sls_xabs.{csv,txt}`, `figures/c54_near_border_2sls_xabs.png`.
- **Check:** first stage −0.2431 (SE 0.0532); district spending per pupil 2023 −0.036 (SE 0.020); tracts within 5 mi:
  1,141, mean G 1.256.

## Open
- The tract medians come from one year of sales (median 52 per tract), so G is noisy. The maximum over neighbours makes
  that worse.
