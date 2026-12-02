---
date: 2026-11-10
title: Low-tax side, linear distance to the line × year (the reduced form of the near-border 2SLS): 2 of 106 post-2017 cells significant
question: The plots with distance as a continuous instrument showed significant effects for spending per pupil, assessed values and a few others, correct? Show the linear distance specification of border_rd/13.
status: current
code: property_taxes, branch claude/tax-rate-appraisal-variation-3db049 (committed and merged into main 2026-12-01); the estimates are from border_rd/13 as committed in 35bd654, only the figure is new
tags: border, low-tax side, distance, reduced form, F-33, CoG, CoreLogic, ACS
---

This is the reduced form behind `2026-11-10-near-border-2sls` (and the talk version `2026-11-10-low-side-gap-2sls` on main).
Those entries point to it but do not report its numbers. The near-dummy version and its robustness are in
`2026-10-28-low-side-balance-by-distance`.

## Answer
No. Distance on its own does not move any outcome after 2017. On the low-tax side of the 42 rural pairs, the distance / 10 mi × year
coefficients relative to 2017 give **2 significant cells out of 106 post-2017 outcome-years across 20 outcomes**, and 4 of 83 in
2013-16. That is chance level. Positive means the outcome is higher farther inland.

- **Significant after 2017:**
  - current spending per pupil in 2023: +0.0065 (SE 0.0033);
  - log median sale price in 2019: +0.016 (SE 0.007).
- **Significant before 2017:**
  - property tax per pupil in 2013 and 2015: both −0.011 (SE 0.004);
  - sales per 100 parcels in 2012: +0.10 (SE 0.05);
  - move-out rate in 2014: +0.12 (SE 0.06).
- **Assessed value per parcel:** flat after 2017 (mean +0.003; 2024 +0.007, SE 0.011), after a pre-period mean of −0.020.
- **Effective rate:** dips after 2017 (mean −0.011; 2024 +0.007, SE 0.015). Nothing is significant.
- **District finances** (last year 2023, per 10 mi): local revenue per pupil +0.018 (0.012), property tax per pupil +0.008
  (0.007), enrolment −0.004 (0.004), state revenue +0.001 (0.005).

The significant results recalled from the continuous-distance design of `2026-10-28` came from the distance × SALT exposure × year
interaction, not from distance alone. That interaction failed balance.

![Linear distance event study](c26_border_distance_linear_event_study.png)

## How
- **Outline:** low-side tract table → distance / 10 mi (`d10`) → `nb_panels` (tract, district, county panels) →
  y_it = Σ_{t≠2017} β_t (d10_i × 1[t]) + unit FE + pair × year FE.
- **Choices:**
  - **Sample:** the low-tax side within 50 mi, rural pairs only: no metro of ≥ 0.5m with ≥ 45% of its population in the window
    (`c22_low_side_metro_pairs.csv`). That leaves 5,742 tracts in 42 pairs.
  - **Districts and counties:** the population-weighted mean distance of their tracts, entering if ≥ 50% of their population is
    in the sample.
  - **Model:** 2017 = 0; SE by county. CoG all-local-government outcomes exist only in census years (2012, 2017, 2022).
- **Inputs:** `data/built/geo/low_side_balance_tracts.rds` and the panels of `code/designs/border_rd/nb_panels.R` (CoreLogic
  `tract_year.rds`, ACS, Data Axle move-outs, F-33, CoG `data/census_finances_test.db`). All laptop only (gitignored).
- **Scripts:** `code/designs/border_rd/13_near_border_event_study.R`. The `d10` rows of
  `output/designs/border_rd/c26_near_border_event_study.csv` (committed with 35bd654) hold the estimates. The block plotting them
  to `figures/c26_border_distance_linear_event_study.png` was added 2026-11-10; nothing was re-estimated.
  `c26_near_border_event_study_summary.csv` summarises the near-dummy rows only.
- **Check:** spending per pupil 2023 +0.00650 (SE 0.00326); log median sale price 2019 +0.0158 (SE 0.0074); tract sale-price
  panel n = 64,874.

## Open
None beyond the 2SLS entries.
