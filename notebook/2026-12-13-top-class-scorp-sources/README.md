---
date: 2026-12-13
title: The $200k+ response is not partnership / S-corp income; all income sources of the class move together
question: Does the county response of high-income returns come from partnership / S-corp income, and how do the income sources of the $200k+ class respond?
status: current
code: property_taxes 24a8483 (branch claude/state-1997-hurricane-counties, merged into main with this entry)
tags: SOI, county, event study, $200k+, partnership, S-corp, income sources, SALT cap
---

## Answer
$200k+ returns respond about twice as much as the rest (7.7 vs 3.4, year FE), but partnership / S-corp income does not drive it:
returns and AGI with and without that income give the same coefficients, and $200k+ AGI minus partnership / S-corp income moves as
much as $200k+ AGI on the same county-years (7.66 vs 7.36). That says the other income of the class moved by the same proportion,
not that the response comes from elsewhere. Within the $200k+ class every source rises (+5 to +14), and shares of the class's AGI
barely move (mostly within +-0.3 pp per 1%).

| Pooled dN18 x post | year FE | year FE + inc, age | state x year FE | state x year + inc, age |
|---|---|---|---|---|
| $200k+ returns / other returns | 7.66 / 3.41 | 5.22 / 1.64 | 10.21 / 4.42 | |
| All returns / without S-corp returns (2013-22) | 2.09 / 2.10 | 1.93 / 2.06 | 2.07 / 1.90 | |
| Partnership / S-corp: returns / net income | 0.90 / 8.02 | -0.63 / 6.07 | 2.87 / 5.29 | 1.32 / 4.80 |
| $200k+ AGI, same county-years / minus S-corp | 7.36 / 7.66 | 6.78 / 6.98 | 6.60 / 7.04 | 7.20 / 6.88 |
| $200k+ class: capital gains / wages (log) | 13.87 / 5.30 | 11.07 / 4.76 | 11.10 / 7.78 | 9.53 / |
| $200k+ class shares (pp per 1%): wages / capital gains | -0.80 / +0.70 | -0.92 / +0.80 | +0.59 / -0.09 | +0.83 / -0.19 |

- **Size of S-corp income:** 6.0% of total income nationally in 2016 ($622bn); the $200k+ class holds 92% of it (97.5% in 2022),
  16% of the class's income; 35.5% of $200k+ returns report it.
- **Composition:** the total-returns coefficient (1.92) is below both components because high-shock counties hold more $200k+
  returns and that class grows fastest everywhere (total on the same county-years 1.94).
- **Shares:** wages lose and capital gains gain share across states (year FE) but the signs flip within states; no source shifts
  robustly.

![$200k+ AGI with and without partnership / S-corp income](62_es_top_agi_vs_no_scorp.png)
![Income-source shares of the $200k+ class](63_es_top_class_shares_year.png)

## How
- **Outline:** `SOI county files TY2011-2022 (build/soi/19) -> county x year outcomes (class 8 = $200k+, 2011 class 7; A26270 / N26270 from TY2013) -> log_ntr event study of script 47`.
- **Choices:** dN18 = log((100 - tau18) / (100 - tau17)), county post-itemisation rate (build/soi/22); without FL and TX; ref 2016;
  2016-return weights; SE by state; county + year or county + state x year FE; controls none / 2016 log mean AGI and 2017 age shares
  x year; rest = returns minus $200k+ on county-years with a published positive top class; AGI minus S-corp dropped where <= 0 (2
  county-years); zeros and starred cells missing in logs; shares = 100 x item / class AGI, coefficient x 0.01; pensions = A01400 +
  A01700 (2018: A01750).
- **Inputs:** `data/built/soi/county_agi_excel.csv.gz`, `county_taxsim_rates.csv`, `data/built/geo/county_demographics_2017.csv`; not in git.
- **Scripts:** `code/designs/acs_itemizer/62_county_es_top_vs_rest_scorp.R`, `63_county_es_top_class_sources.R`.
- **Check:** $200k+ vs rest, year FE, no controls 7.66 (2.19) / 3.41 (0.51); partnership / S-corp net income 8.02 (2.51).

## Open
Nothing specific.
