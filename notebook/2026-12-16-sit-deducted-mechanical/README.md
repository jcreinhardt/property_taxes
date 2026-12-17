---
date: 2026-12-16
title: State and local income taxes deducted, with the mechanical 2018 drop simulated on ACS household heads and netted out
question: How does the itemized state and local income tax deduction respond to the rate shock once the drop caused by the higher standard deduction and the cap is netted out?
status: current
code: property_taxes 24a8483 (branch claude/state-1997-hurricane-counties, merged into main with this entry)
tags: SOI, county, SALT, itemisation, simulation, ACS, event study
---

## Answer
Raw, the deducted amount falls more in harder-hit counties (-28 to -46 per 1% without controls), which is mostly mechanical: places
with high state income taxes lost more itemisers. A simulation of 2018 law on 2017 behaviour (ACS household heads) reproduces the
national drop (-0.51 vs actual -0.61 in logs; returns deducting -0.86 vs -0.98) and the cross-county pattern (corr 0.75, within
states 0.68). Net of it, the coefficient is still -12 to -16: per 1% fall in the net-of-tax rate, harder-hit counties deducted
12-16% more than 2017 behaviour predicts (within-state SD of dN18 x 100 about 0.2). Returns deducting, net, are near zero (-10 to +9).
This runs opposite to the returns and $200k+ results, but its size suggests simulation error rather than where filers went. Read with care: this is deducted tax, local income taxes are missing from the simulation (NY and MD 2017
levels 0.45 and 0.53 of SOI), and pre-trends reject.

| Pooled dN18 x post (2,541 counties) | year FE | year FE + inc, age | state x year FE | state x year + inc, age |
|---|---|---|---|---|
| Amount deducted: raw | -44.5 | -21.2 | -46.0 | -9.4 |
| net of the simulated change | -16.0 (4.6) | -15.1 (6.3) | -16.0 (3.4) | -12.5 (2.7) |
| simulated change x year as a control | -19.2 | -17.3 | -28.6 | -10.7 |
| Returns deducting: raw | -35.6 | -16.4 | -30.9 | +2.2 |
| net of the simulated change | +8.9 | -4.9 | +8.3 | -9.9 |

- **Sign:** dN18 is negative where the tax increase was larger, so a negative coefficient = larger deduction where the increase was larger.
- **Simulation fit:** itemiser share 34.6% -> 14.3% simulated vs SOI 31.0% -> 11.5%; 2017 level $220bn vs SOI $367bn (median state
  ratio 0.77); state log changes corr 0.77 (amount) / 0.82 (returns); corr(m_sit, dN18) -0.59.
- **Full raw sample** (2,776 counties): -28.1 / +0.6 / -46.0 / -8.6; the 237 counties without a simulated deduction (TN, WA, SD, AK,
  WY, NV, NH; dN18 about 0) explain why the raw coefficient moves to -44.5.

![Amount deducted: raw, net, control](64_es_sit_mech_amount.png)
![Simulated vs actual](65_mech_vs_actual.png)

## How
- **Outline:** `ACS 2017 heads (designs/acs_itemizer/02 heads.parquet) -> item18 = item17 & min(sit + pt, 10k) + mi18 + ch > std18 -> PUMA totals D (sum hhwt x item x sit), N (returns with sit > 0) -> county via 2010 tract-PUMA file and ACS 2013-17 tract population -> m = log(X18 / X17) -> county event studies of log A18425 / N18425`.
- **Choices:** 2017 behaviour held fixed; local income taxes not simulated; mortgage interest under the $750k cap; PUMA -> county
  weights by tract population (tract counts for AK, HI); codes 46113 -> 46102, 51515 -> 51019; net = outcome - m x (year >= 2018);
  ctrl = m x year with free coefficients; TY2011-2022, ref 2016, without FL and TX, 2016-return weights, SE by state; zeros missing in logs.
- **Inputs:** `data/built/acs_itemizer/county_mech_sit.csv` (script 65), heads.parquet (script 02), `data/built/soi/county_agi_excel.csv.gz`; not in git.
- **Scripts:** `code/designs/acs_itemizer/64_county_es_sit_deducted.R`, `65_mechanical_sit_deduction.R`.
- **Check:** national simulated log change -0.508 (amount), -0.863 (returns); net amount, year FE -16.0 (4.6).

## Open
Add local income taxes to the simulation before reading the net residual as behaviour.
