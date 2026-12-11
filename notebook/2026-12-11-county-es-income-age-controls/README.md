---
date: 2026-12-11
title: County filers, people, AGI classes and income sources conditioning on 2016 income and age; well-measured subsets
question: Do the county results survive conditioning on 2016 income (and age), and on counties whose SALT deductions are well measured?
status: current
code: property_taxes 88026e7 (branch claude/tcja-migration-filing-incentives-47c246, merged into main by PR with this entry)
tags: SOI, county, SALT cap, income control, demographics, AGI class, income sources, coverage, event study
---

## Answer
Within states the shock is almost an income ranking: county log mean AGI explains 65% of dN18 (corr -0.81; the county rate tau
itself correlates 0.59-0.71 with income before the cap and 0.78-0.82 after, slope 1 -> 2 pp per log point). Conditioning on 2016
log mean AGI x year (and 2017 age shares x year) removes the middle-class effects, leaves a top-class effect of 5-9, and turns the
totals into a pre-existing upward slope. Pooled elasticities (dN18 x post, without FL and TX, 2016-return weights, SE by state):

| | no controls, year / state x year FE | + income and age, year / state x year FE |
|---|---|---|
| Log returns | 1.92 / 1.87 | 1.99 / 3.48 (trend from 2011 within states) |
| Log people | 2.45 / 1.16 | 3.64 / 4.68 (trend) |
| Log $200k+ returns | 7.66 / 10.21 | 5.22 / 8.62 (flat pre under year FE) |
| Log people on $200k+ returns | 9.12 / 12.26 | 5.73 / 10.16 |
| Returns $25-50k, $50-75k, $75-100k, $100-200k | 4.1, 2.4, 2.8, 10.4 / 8.0, 4.7, 5.1, 12.6 | -1.4, -0.3, -0.5, 2.4 / 0.0, 0.5, -1.7, -1.1 |
| Returns $1-10k | 3.2 / 1.6 | 2.6 / 2.7 (COVID-year swings) |
| AGI, wages | -0.9, -1.3 / -4.6, -3.5 | 3.3, 2.1 / 3.6, 3.4 (dips before 2017) |
| Capital gains, business, partnership | 9.2, 3.3, 8.0 / 5.6, -1.9, 5.3 | 10.1, 8.1, 6.1 / 9.7, 7.8, 4.8 (cap gains and business trend up from 2011) |

- **Well-measured subsets:** (a) ZIP-observed SALT deduction within 10% of the county total in TY2017 and 2018: 1,130 counties,
  78% of returns; (b) deduction starred in no AGI class above $1 in TY2017-18: 532 counties, 75% of returns (mostly fails on the
  $1-10k class). Without controls they give slightly larger total effects (log returns 2.59 / 2.80 in (a), 2.91 / 3.51 in (b)) and
  the same top-class effect; with income and age controls the same as all counties.
- **What is left after income and age:** residual dN18 is almost entirely the state and local income tax deduction (partial corr
  -0.90 with A18425 / AGI); property taxes deducted correlate weakly (-0.24 to -0.30 across counties, +0.27 within states), so the
  residual is local income taxes and income-tax itemisation, not property taxes.
- Sign reminder: a positive coefficient means fewer returns (relative) where the net-of-tax rate fell more, i.e. in richer counties.

![income and age controls](58_es_income_control.png)
![returns by AGI class, state x year FE](59_es_class_returns_stateyear.png)

## How
- **Outline:** `county dN18 -> feols(log y ~ i(year, dN18, ref = 2016) + i(year, l_mean16) [+ i(year, age_k)] | county + year or
  state^year, w = 2016 returns, cluster = state)`; subsets from `output/validation/soi/04` and the starred A18425 cells of the county files.
- **Choices:** l_mean16 = log(1e3 x A00100 / N1) of 2016; age shares as 2026-12-10-county-people-classes-controls; classes and
  income sources as scripts 50 / 52 (non-positive amounts missing; total income and partnership from 2013); both subset conditions
  required in both 2017 and 2018.
- **Inputs (not in git):** as 2026-12-10-county-people-classes-controls; `output/validation/soi/04_zip_vs_county_salt.csv` (tracked).
- **Scripts:** `code/designs/acs_itemizer/56_county_es_coverage_subsets.R`, `58_county_es_income_control.R`, `59_county_es_controls_bins_sources.R`.
- **Check:** log returns + income, state x year 5.08 (2.26); $200k+ + income + age, state x year 8.62 (2.57); AGI + income + age, state x year 3.63 (1.00).

## Open
- Pre-period tests still reject for most outcomes; the $200k+ response is the only one with a flat pre-period (under year FE).
