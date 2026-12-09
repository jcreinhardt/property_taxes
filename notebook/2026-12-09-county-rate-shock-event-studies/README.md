---
date: 2026-12-09
title: County stock of filers and income by source on the 2017-18 rate shock
question: Do a county's returns, high-income returns and income by source respond to its 2017-18 change in the net-of-tax rate, do the county data reproduce the state results, and does it survive state x year effects?
status: current
code: property_taxes 41ebbb5 (branch claude/tax-rate-appraisal-variation-3db049, merged into main by PR with this entry)
tags: SOI, county, SALT cap, net-of-tax elasticity, event study, high income, income sources, state x year FE
---

## Answer
High-income returns fall in counties whose net-of-tax rate fell more, from 2018 on and growing, with a flat pre-period,
and this survives state x year fixed effects. Total returns respond from 2019 but weakly within states. Among income
sources, partnership / S-corp income and capital gains respond within states; business income and Social Security
only between states. Elasticities with respect to the net-of-tax rate (positive = falls where the rate rose), 2016 = 0,
weighted by 2016 returns, without Florida and Texas, 2,820 counties:

| | FE | 2015 | 2017 | 2018 | 2019 | 2020 | 2022 |
|---|---|---|---|---|---|---|---|
| Log returns | year | -0.24 | 0.08 | 0.22 | 1.80 (0.37) | 2.80 | 2.79 |
| | state x year | -0.21 | -0.07 | -0.24 | 1.46 | 3.88 | 2.19 (1.59) |
| Log $200k+ returns | year | 0.40 | 0.81 | 2.80 (0.89) | 4.52 | 8.51 | 14.32 (1.35) |
| | state x year | 0.78 | 1.11 (0.33) | 3.10 | 5.32 | 10.60 | 18.45 (2.45) |
| $200k+ without wages | state x year | 1.2 | 1.9 | 4.7 | 5.9 | 11.4 | 18.7 |

Pooled (dN x year >= 2018), year FE vs state x year FE: partnership / S-corp 8.0 (2.5) vs 5.3 (1.5); capital gains 9.2
(2.6) vs 5.6 (2.6); business income 3.3 (1.9) vs -1.9 (2.7); Social Security 3.2 (0.8) vs 1.4 (0.7); total income, AGI,
wages turn negative (-3 to -5) with a downward pre-trend.

- **State replication:** county sums by state reproduce the state result of 2026-12-09-state-stock-income-source-elasticities
  exactly (log returns on dR x post, 50 states, ref 2017: -0.0366 (0.0106)). With our county rate aggregated to states the
  per-pp coefficient is -0.0209 (0.0082), the same per SD of the shock: our 2017-18 change is more dispersed (weighted SD
  0.60 vs 0.36 pp; NY 1.95 vs 1.22, CA 1.70 vs 1.02; correlation 0.93).
- **Pre-trends:** Wald tests of the pre-period (2011-15, 2017) reject for almost every outcome under both FE versions; the
  $200k+ share of returns and interest / dividends are straight-line trends; in levels (thousands of returns) every
  outcome trends, a scale effect of large high-shock counties.
- **What it does not show:** that people moved (county totals at the filer's address); within states the shock is
  highest in rich, itemiser-heavy counties, so differential trends of rich counties cannot be ruled out.
- **Weights:** return-weighted only (user, 2026-12-09); unweighted versions were run and dropped (all-returns effect absent
  unweighted).

![event studies](47_event_studies_log_ntr_stateyear.png)

## How
- **Outline:** `county_taxsim_rates.csv -> dN18 = log((100 - tau18) / (100 - tau17)) -> SOI county outcomes ->
  feols(log y ~ i(year, dN18, ref = 2016) | county + year [or county + state^year], weights = 2016 returns, cluster = state)`.
- **Choices:**
  - Reference year 2016 and no counties in Florida or Texas (their TY2017 return jump, 2026-12-09-fl-tx-ty2017-return-jump;
    with 2017 as reference and all states the pre-period log-returns coefficients sit at about -0.8).
  - Sample: counties with a rate in 2017 and 2018 under the same code; codes that change leave the panel.
  - TY2011-2022; $200k+ = class 7 in 2011, class 8 later; folded or zero top class missing; share outcome in pp per 1% of dN.
  - Non-wage returns = N1 - N00200; IRA + pensions 2018 = A01750; total income and partnership income from 2013;
    non-positive amounts missing.
  - State replication (49): HT2 or county sums x script-19 dR or our dR (AGI-weighted county tau), TY2012-19, ref 2017, 50 / 48 states.
- **Inputs:** as 2026-12-09-county-soi-tax-rates; `data/SOI/state_returns/` and `data/built/soi/ht2_state_bins.csv` for 49;
  `output/designs/exposure_did/c19_net_rate_change_rates.csv` (tracked).
- **Scripts:** `code/designs/acs_itemizer/47_rate_change_event_studies.R`, `49_state_aggregate_returns_twfe.R`,
  `50_county_outcomes_event_studies.R`.
- **Check:** log returns 2019, year FE: 1.80 (0.37); log $200k+ returns 2022: 14.32 (1.35) year FE, 18.45 (2.45) state x year;
  partnership pooled 8.02 (2.51).

## Open
- Separate the cap from rich-county trends within states (e.g. control for 2016 income level x year).
- The 2017 partnership spike in Florida and New York (2026-12-09-soi-county-files-censoring) sits in the reference period.
