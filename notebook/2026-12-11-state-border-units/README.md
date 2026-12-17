---
date: 2026-12-11
title: County and ZIP filer event studies on units that border another state
question: What do the county and ZIP regressions of returns on the 2017-18 rate shock look like on counties / ZIPs bordering another state?
status: current
code: property_taxes 24a8483 (branch claude/state-1997-hurricane-counties, merged into main with this entry)
tags: SOI, county, ZIP, state border, event study, SALT cap, dashboard
---

## Answer
Border units respond at least as much as all units; nothing in the border sample overturns the full-sample results. With 2016
income and 2017 age shares x year, county log returns rise 2.7 (border) vs 2.0 (all) with year FE and 4.1 vs 3.5 with state x year
FE; AGI rises more at the border (7.1 vs 3.3; 9.5 vs 3.6). The $200k+ class is similar (6.1 vs 5.2; 11.2 vs 8.6) except for ZIPs
with state x year FE, where the border estimate is smaller and imprecise (3.4 (3.1) vs 8.1 (2.1)). Pre-period Wald tests reject
almost everywhere (p = 0.00), as in the full sample.

| Pooled dN18 x post, all / border | none | + income and age x year |
|---|---|---|
| County log returns, year FE | 1.92 / 2.71 | 1.99 / 2.73 |
| County log returns, state x year FE | 1.87 / 0.97 | 3.48 / 4.05 |
| County $200k+ returns, year FE / state x year | 7.66 / 11.39 ; 10.21 / 11.00 | 5.22 / 6.13 ; 8.62 / 11.18 |
| County AGI, year FE / state x year | -0.90 / 2.57 ; -4.64 / -2.48 | 3.27 / 7.05 ; 3.63 / 9.54 |
| ZIP log returns, year FE / state x year | 1.57 / 1.71 ; 0.77 / -0.42 | 4.48 / 6.37 ; 5.41 / 6.49 |
| ZIP $200k+ returns, year FE / state x year | 16.69 / 14.45 ; 21.63 / 15.60 | 5.84 / 7.35 ; 8.05 / 3.41 |

- **Samples:** 1,085 of 2,820 counties (36.8% of 2016 returns, 47 states) and 1,528 of 13,379 ZIPs in well-covered counties
  (9.0%, 46 states) lie within 1 km of a state line. Mean dN18 x 100 is the same for border and other units (-0.86 vs -0.94 counties).
- **Dashboard:** a border toggle ("Only units bordering another state") reproduces these numbers (county inc + age, year FE: 2.731 (0.892)).

![County border vs all](61_es_border_county_main.png)

## How
- **Outline:** `TIGER cb 2020 county / ZCTA polygons x shared state land boundaries (designs/border_parcel/00 lines.rds) -> 1 km buffer flag -> scripts 58-60 event studies on flagged units`.
- **Choices:** border = polygon within 1 km of a shared state land boundary (EPSG 5070; a 200 m flag is also built); ZIPs use their
  own ZCTA, ZIPs without a ZCTA are not border; ZIP sample = 60's well-covered counties (cov10); TY2011-2022, ref 2016, without FL and
  TX, 2016-return weights, SE by state; controls none / 2016 log mean AGI / + 2017 age shares, each x year.
- **Inputs:** `data/built/geo/state_border_units.csv` (`code/build/geo/12_state_border_units.R`), dashboard panels
  `data/built/dashboard/*.rds` (`code/dashboard/00_build_panels.R`); not in git.
- **Scripts:** `code/build/geo/12_state_border_units.R`, `code/designs/acs_itemizer/61_es_state_border_units.R`, `code/dashboard/app.R`.
- **Check:** 1,143 of 3,143 counties and 3,921 of 33,791 ZCTAs flagged at 1 km (1,140 / 3,644 at 200 m); county log returns, inc + age, year FE: all 1.99 (0.41), border 2.73 (0.89).

## Open
Nothing specific; border units are a robustness sample, not a border design.
