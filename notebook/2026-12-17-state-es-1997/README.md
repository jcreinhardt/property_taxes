---
date: 2026-12-17
title: State event studies back to TY1997 (SOI Historic Table 2)
question: How far back can the state-level results go, and what do they look like from 1997?
status: current
code: property_taxes 24a8483 (branch claude/state-1997-hurricane-counties, merged into main with this entry)
tags: SOI, Historic Table 2, state, event study, long pre-period, $200k+, SALT, Florida, Texas
---

## Answer
Historic Table 2 gives state totals by AGI class for TY1997-2023 (1996 only as PDF), including the $200k+ class and the state and
local income tax deduction; county outcomes before 2011 exist only in the migration files (returns, exemptions, AGI of filers in
two consecutive years, about 82% of county-file returns) and were set aside. Without Florida and Texas, with 2017 age shares x year
(no income control at the state level, user decision), the long pre-period is roughly flat for returns, AGI and the $200k+ class (within wide confidence intervals),
and the post-2017 rise survives (2022: $200k+ returns +7.1 (1.8), $200k+ AGI +9.0 (2.3), all returns +1.2 (0.7)). Without controls
the $200k+ share of returns trends down from 1997 to 2016 (+1.2 to 0); age shares remove that trend.

| Pooled dN18 x post, without FL and TX, ref 2016 | none, 1997-2022 | age x year, 1997-2022 | age x year, 2011-2022 |
|---|---|---|---|
| Log returns | 1.58 (2.09) | 0.81 (1.25) | 0.54 (0.72) |
| Log AGI | 1.03 (4.21) | 2.06 (3.06) | 2.09 (2.35) |
| Log $200k+ returns | 8.30 (5.64) | 5.61 (4.96) | 3.85 (3.27) |
| Log $200k+ AGI | 9.31 (6.31) | 6.01 (5.11) | 6.03 (3.90) |
| $200k+ share (pp per 1%) | -0.85 (0.45) | 0.23 (0.44) | 0.22 (0.33) |
| Tax deducted, net of mechanical (42 states) | -29.1 (9.0) | -22.3 (7.8) | -14.2 (5.8) |

- **With Florida and Texas, 2017 = 0:** log returns trend up from -4.7 (1997) to -1.2 (2010), sit at -1.0 (0.19) in 2016 (the FL / TX
  TY2017 jump), then +0.0 to +0.7 in 2018-21 and +1.8 (0.45) in 2022; pooled 3.3 (1.0) picks up the pre-trend.
- **State income tax deducted:** the net-of-mechanical amount rests on a downward pre-trend (+5 to +9 in 2006-09, 0 by 2016);
  returns deducting, net, are zero (-1.0 (6.4)). Two SOI breaks: the sales-tax option from TY2004, and a 33-72% drop from 2009 to
  2010 in returns deducting in the states without a wage income tax (WA, NV, TX, SD, WY, FL, TN; a few % elsewhere).
- **Inference:** about 25 event-time coefficients against 49 clusters; fixest reports the clustered VCOV as not positive semi-definite,
  so the pre-period Wald p-values (0.00 everywhere) are unreliable. Standard errors widen with distance from the reference year.
- **Check of the source:** on 2011-2022 Historic Table 2 equals the county files' state rows (median ratio 1.0001; identical pooled log returns +1.53 (1.04)).

![State event studies TY1997-2022](66_state_es_1997_main.png)

## How
- **Outline:** `Historic Table 2 TY1997-2022 (build/soi/14, classes summed; $200k+ = classes from $200,000, nominal) -> state x year logs -> y ~ i(year, dN18) | state + year`.
- **Choices:** dN18, w16 (2016 returns from the county files' state rows) and 2017 age shares (population-weighted county shares) from
  the dashboard's state panel; DC included; without FL and TX, ref 2016 (variant `fltx_ref2017`: with them, ref 2017); controls none
  or age shares x year; SE by state; no persons outcome (exemptions missing 1997-2001); mechanical change = state sums of script 65's
  county D17, D18, N17, N18 (42 states with a simulated deduction).
- **Inputs:** `data/built/soi/ht2_state_bins.csv` (now with `sit_n` = N18425; other columns unchanged on the rerun),
  `data/built/dashboard/units_state.rds`, `data/built/acs_itemizer/county_mech_sit.csv`; not in git.
- **Scripts:** `code/build/soi/14_ht2_bins.py`, `code/designs/acs_itemizer/66_state_es_1997.R` (and `... fltx_ref2017`).
- **Check:** US returns TY1997 123.06m, TY2017 152.46m; pooled log returns, no controls, 1997-2022 1.58 (2.09).

## Open
Florida and Texas: see 2026-12-17-hurricane-counties. The 2009-10 break in the no-tax states' deduction series needs a decision
(drop those states from the tax outcomes or start them in 2010).
