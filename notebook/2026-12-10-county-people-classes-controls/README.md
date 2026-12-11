---
date: 2026-12-10
title: County filers on the 2017-18 rate shock - people vs returns, AGI classes, age and wage controls
question: Are the post-2017 return increases in lower-tax counties more returns per person, and do they survive controls for age structure and wage growth?
status: current
code: property_taxes 88026e7 (branch claude/tcja-migration-filing-incentives-47c246, merged into main by PR with this entry)
tags: SOI, county, SALT cap, people, AGI class, demographics, wages, event study
---

## Answer
People (SOI N2: exemptions to TY2017, individuals from TY2018; no level break at the switch) move with returns: the extra
returns are not more returns per person. Every AGI class from $25k up grows less where the net-of-tax rate fell more, but the
class coefficients exceed the total because high-shock counties have more returns in the fast-growing top classes (shares x
class growth add back to the total: 1.81 vs 1.80). 2017 age shares x year and QCEW wages at t change little.
Elasticities w.r.t. the net-of-tax rate (dN18 x post, ref 2016, without FL and TX, 2016-return weights, SE by state):

| | FE | no controls | + age x year | + age + wage growth | + age + log wage |
|---|---|---|---|---|---|
| Log returns | year | 1.92 (0.51) | 1.23 (0.39) | 1.23 (0.39) | 1.46 (0.37) |
| | state x year | 1.87 (1.31) | 2.00 (0.81) | 1.99 (0.81) | 2.06 (0.82) |
| Log people | year | 2.45 (0.61) | 1.97 (0.82) | 1.96 (0.81) | 2.13 (0.86) |
| Log $200k+ returns | year | 7.66 (2.19) | 6.55 (2.08) | 6.50 (2.11) | 7.96 (0.91) |
| | state x year | 10.21 (0.64) | 12.84 (1.16) | 12.74 (1.18) | 14.02 (0.99) |

- **People per return:** +0.54 (0.61) with year FE, -0.70 (0.40) within states; per $200k+ return +1.46 (0.26), on a pre-trend.
- **By class (year FE, no controls):** $25-50k 4.1, $50-75k 2.4, $75-100k 2.8, $100-200k 10.4, $200k+ 7.7; $1-10k and no-AGI
  spike in 2020-21 (stimulus filers).
- **Age:** high-shock counties have more 25-44 year olds (25-34 share +1.4 pp per 1% fall in dN18) and fewer children and
  over-55s; age shares explain 39% of dN18. A version with sex and race / ethnicity shares was run and dropped (user).
- **Wages:** log county pay rose about 2.5 log points more per 1% larger fall in the net-of-tax rate (pooled, year FE; the gap was
  already widening from 2011), so controlling for it
  raises the top-class effect; wage growth at t is a bad control (user's choice) and moves nothing.
- Pre-period Wald tests reject for most outcomes; see 2026-12-11-county-es-income-age-controls for income controls.

![people vs returns](51_es_persons_vs_returns.png)
![age and wage controls](54_es_wage_growth.png)

## How
- **Outline:** `county_taxsim_rates (dN18) + county_agi_excel (N1, N2 by class) [+ county_demographics_2017, qcew_county_wages] ->
  feols(log y ~ i(year, dN18, ref = 2016) [+ i(year, age_k)] [+ wage] | county + year or state^year, w = 2016 returns, cluster = state)`.
- **Choices:** classes nominal; 2011's $1-25k class not split (two lowest classes from 2012); top class folded -> missing;
  age shares 20-24 ... 75+ (0-19 omitted) from Census estimates vintage 2020 (July 2017); QCEW county average annual pay,
  all industries, place of work, one coefficient; same county-years across versions (14 without QCEW dropped).
- **Inputs (not in git):** `data/built/soi/county_taxsim_rates.csv`, `county_agi_excel.csv.gz` (build/soi/19, 22),
  `data/built/geo/county_demographics_2017.csv` (build/geo/10; raw `data/external/census_popest/cc_est2020/`),
  `data/built/bls/qcew_county_wages.csv` (build/bls/01; raw `data/external/bls/qcew/`).
- **Scripts:** `code/designs/acs_itemizer/51_county_persons_event_studies.R`, `52_county_agi_class_event_studies.R`,
  `53_county_event_studies_demographics.R`, `54_county_event_studies_wage_growth.R`.
- **Check:** log returns 2019, year FE, no controls 1.80 (0.37); log people pooled 2.45 (0.61); $200k+ with age + log wage,
  state x year 14.02.

## Open
- The class-level trends point to income-level growth above fixed nominal thresholds (followed up in 2026-12-11-county-es-income-age-controls).
