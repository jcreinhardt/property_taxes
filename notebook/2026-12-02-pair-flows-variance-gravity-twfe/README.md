---
date: 2026-12-02
title: State-to-state flows: how stable they are, how well gravity fits, and whether they follow the tax-change differential
question: How much of the variation in SOI state-to-state flows is permanent, and do pair flows respond to the 2017-18 change in the effective state income tax rate?
status: current
code: property_taxes, branch claude/migration-flow-stability-e54754 (scripts 26-29 of code/designs/exposure_did)
tags: migration, SOI, state, dyads, gravity, TWFE, SALT
---

## Answer
Pair flows are almost entirely permanent, and the little that moves over time does not follow the tax change.
Migration years 2012-19 (SOI files 1112-1819), 2,509 ordered pairs.

- **Level vs change:** 96.6% of the variance of pair flows (returns) is between pairs, 3.4% within pair over time
  (flow-weighted 94.8 / 5.2). Of the within-pair variance of log flows, 64% is a national year effect (73% flow-weighted;
  the 2015 and 2017 files alone are −0.34 and +0.28 log points), 6% origin × year, 10% destination × year, 20%
  pair-specific (9 / 9 / 9 flow-weighted).
- **Gravity:** log flows on log populations and year effects give R² 0.61; with log distance 0.69 (population
  elasticities 0.8, distance −0.53 OLS, −0.66 PPML); with a cubic in log distance 0.75; pair + year fixed effects 0.994.
  Year-specific coefficients add nothing. The residuals correlate with the pair's tax-change differential at −0.06
  (unweighted) and −0.11 to −0.18 (flow-weighted) in every year from 2012, with no change in 2018.
- **Pair event study** (log flow on pair + year effects and year × differential, destination − origin, in pp; 2017 = 0):

| log points per pp | 2018 | 2019 | pooled 2018-19 |
|---|---|---|---|
| unweighted | −0.002 (0.013) | −0.023 (0.017) | −0.001 (0.024) |
| flow-weighted | +0.014 (0.014) | −0.007 (0.019) | −0.031 (0.026) |
| log odds of moving, flow-weighted | +0.008 (0.013) | −0.020 (0.017) | −0.044 (0.024) |

  The flow-weighted pre-period is not flat (2012 +0.09 (0.05), 2013 +0.07 (0.04)). Figure: `c29_pair_twfe_tax_change.png`.
- **Groups:** the nine no-income-tax states gain 0.4-0.8% of their filing population per year in 2012-19 (0.66 in 2016,
  0.54 in 2018, 0.61 in 2019) and 0.9 in 2021-22; the other 41 states + DC lose 0.10-0.21% (0.14 in 2018, 0.16 in 2019,
  0.26 in 2021). No break in 2018-19.

This does not rule out a response of the stock (see 2026-12-09-state-stock-income-source-elasticities): flows are
returns, not income.

## How
- **Outline:** `state_dyads.csv -> balanced pairs 2012-19 -> (26) variance shares; (28) gravity, OLS in logs and PPML;
  (29) feols(log flow ~ i(year, differential, ref = 2017) | pair + year)`.
- **Choices:** file YYZZ is labelled by its second year; pairs present in all files only; treatment = pair differential
  (destination − origin) of r_net(2018) − r_net(2017), the effective state income tax rate after the federal deduction
  in pp of AGI (script 19; mean 0.59 pp, SD 0.32 across states; pair SD 0.45), 50 states, 2,417 pairs; SE clustered by
  origin and destination; weights: none and the pair's flow; distance between 2010 centres of population; the
  "subsidy" variant uses only the lost federal subsidy. The 2017 file (1617) codes about 30% too many movers.
- **Inputs:** `data/built/soi/state_dyads.csv` (producer removed from the tree, in commit 73f3a8e),
  `data/SOI/migration_state/stateoutflowYYZZ.csv`, `data/external/cenpop/CenPop2010_Mean_ST.txt` (downloaded by script
  28), `data/built/exposure/state_income_tax_rates.csv`, script 20's net-migration panel,
  `output/designs/exposure_did/c19_net_rate_change_rates.csv` (tracked). `data/` is not in git.
- **Scripts:** `code/designs/exposure_did/26_flow_variance_decomposition.R`, `27_net_migration_by_income_tax.R`,
  `28_gravity_fit.R`, `29_pair_twfe_tax_change.R`; outputs `output/designs/exposure_did/c26_*` to `c29_*`.
- **Check:** between-pair share 96.61%; gravity R² 0.614 / 0.694 / 0.749; pooled unweighted pair coefficient
  −0.0011 (0.0238).

## Open
Nothing planned on flows.
