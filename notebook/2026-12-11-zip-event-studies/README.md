---
date: 2026-12-11
title: ZIP-level event studies on the ZIP's own 2017-18 rate shock - totals, AGI classes, income sources, controls, coverage subsets
question: What do the county event studies look like with ZIPs as units and the ZIP-level shock, on all ZIPs and on well-covered counties, with income, age and wage controls?
status: current
code: property_taxes 88026e7 (branch claude/tcja-migration-filing-incentives-47c246, merged into main by PR with this entry)
tags: SOI, ZIP, SALT cap, event study, AGI class, income sources, income control, county x year FE, dashboard
---

## Answer
Total returns respond only across states (+1.3 to +1.8 with year FE, a 2019-20 bump), not within states (0.4-1.1, n.s.) or within
counties (0.0-0.2). Without income controls every ZIP class above $25k trends linearly from 2011 (elasticities 8-26): richer ZIPs,
which had the larger tax increases, have slower log growth above fixed nominal thresholds. With the ZIP's 2016 log mean AGI x year
(and ZCTA age shares) the $50k-$200k classes are flat before and after, $200k+ is 5-10 on a steady rise from 2012, and the income
components follow pre-existing trends (capital gains' positive pooled coefficient comes entirely from the pre-period).

| ZIP + state x year FE | no controls | + income | + income and age |
|---|---|---|---|
| Log returns, all ZIPs (55 sample) | 0.38 (1.11) | | 4.56 (1.09) (trend) |
| $25-50k / $50-75k / $75-100k / $100-200k (well-covered) | 11.2 / 12.5 / 13.5 / 17.7 | 5.5 / -0.8 / -5.4 / -3.0 | 3.1 / 0.2 / -2.4 / -0.6 |
| $200k+ (well-covered) | 21.6 (1.9) | 6.6 (3.1) | 8.1 (2.1) |
| AGI / wages (well-covered) | -4.4 / -1.8 | 0.4 / 0.4 | 1.6 / 2.0 |
| Capital gains / business / partnership (well-covered) | 17.4 / -1.1 / 10.1 | 10.1 / 8.4 / -0.7 | 8.3 / 10.5 / -2.4 |

- **Samples:** 24,978 ZIPs with a rate (without FL, TX); ZIPs in well-covered counties (main county's ZIP-observed SALT deduction
  within 10% of the county total): 13,381 (78% of returns); no-censoring counties: 10,363 (75%). Subsets change little.
- **Within counties (ZIP + county x year FE):** $200k+ 26.1 without controls (linear from 2012), 9.9 with 2016 income and age x year;
  log returns 0.04 (0.80).
- **Age and county wages** change little; county log wage at t enters with 0.15 / -0.02 (returns, year / state x year FE) and 0.5-1.3 ($200k+, AGI); it is absorbed by
  county x year FE.
- The **dashboard** (`code/dashboard/`, Shiny) reruns any combination of unit (state, county, ZIP), sample, outcome, treatment and
  controls live.

![ZIP classes, state x year FE, well-covered counties](60_es_zip_class_returns_stateyear.png)
![ZIP totals and $200k+ on all ZIPs and subsets](57_es_zip_coverage_subsets.png)

## How
- **Outline:** `zip_taxsim_rates (dN18 per ZIP) + zip_panel / zpallnoagi -> feols(log y ~ i(year, dN18, ref = 2016) [+ i(year, l_mean16)]
  [+ i(year, ZCTA age_k)] [+ county log pay] | zip + year / state^year / county^year, w = 2016 returns, cluster = state)`.
- **Choices:** ZIP class panels keep ZIPs where the class and the class above have returns in all 12 years (top: itself); ZIP
  amounts that SOI dropped (< 20 returns) missing; main county = largest HUD residential share (2020Q4) for subsets, wages and
  county x year FE; ZCTA = ZIP for age shares (ACS 2013-17 via the Census API); without FL and TX throughout.
- **Inputs (not in git):** `data/built/soi/zip_taxsim_rates.csv.gz`, `zip_panel.csv.gz` (2026-12-10-zip-soi-tax-rates),
  `data/SOI/zipcode_returns/{yy}zpallnoagi.csv`, `data/built/geo/zcta_age_2017.csv` (build/geo/11; raw `data/external/acs/acs5_2017_zcta_b01001.csv`),
  `data/built/bls/qcew_county_wages.csv`, `data/hud_zip_to_county_crosswalk.xlsx`; dashboard panels `data/built/dashboard/` (code/dashboard/00).
- **Scripts:** `code/designs/acs_itemizer/55_zip_event_studies.R` (TY2017-18 rates, common sample with controls), `57_zip_es_coverage_subsets.R`,
  `60_zip_es_controls_bins_sources.R`; `code/dashboard/app.R`.
- **Check:** log returns all ZIPs, ZIP + year 1.29 (0.54); $200k+ well-covered, ZIP + state x year, income + age 8.05 (2.06);
  $1-25k same spec 4.51 (1.23).

## Open
- Pre-period tests reject for nearly every ZIP outcome; ZIP-level income components need a design that handles income-level trends.
