---
date: 2026-12-09
title: Stock of filers and income by source: elasticities to the cap-induced change in the net-of-tax rate
question: Does the number of filers, the number of high-income filers, and income by source in a state respond to the 2017-18 change in the effective state income tax rate?
status: current
code: property_taxes, branch claude/migration-flow-stability-e54754 (scripts 30-33 of code/designs/exposure_did)
tags: SOI, state, Historic Table 2, stock, high income, income sources, net-of-tax elasticity, SALT, TWFE
---

## Answer
Without Florida and Texas (see 2026-12-09-fl-tx-ty2017-return-jump), states where the cap lowered the net-of-tax rate
more lose returns and, above all, capital and business income. The return-weighted estimates are robust to region ×
year effects and controls; the unweighted ones are a third to a half smaller and mostly insignificant. All numbers are
elasticities with respect to the net-of-tax rate, 2016 = 0, SE clustered by state.

| 48 states, weighted by 2016 returns | 2017 | 2018 | 2019 | 2022 |
|---|---|---|---|---|
| returns, AGI $1m or more | 0.2 (2.5) | 6.4 (3.9) | 9.4 (5.1) | |
| returns, AGI $500k or more | 0.9 (2.4) | 3.9 (4.5) | 6.1 (6.0) | |
| returns without wages, AGI $500k or more | 4.4 (2.1) | 11.1 (3.0) | 15.5 (3.0) | 36.9 (7.6) |
| returns with wages, AGI $500k or more | 0.3 (2.6) | 2.6 (5.1) | 4.5 (6.8) | 12.9 (9.1) |

Income by source, all returns, pooled coefficient on treatment × (year ≥ 2018), TY2012-22:

| Source (share of income 2016) | Baseline | Region × year | Controls | Both | Unweighted baseline |
|---|---|---|---|---|---|
| Total income | 5.1 (4.1) | 6.0 (1.5) | 4.2 (4.1) | 5.7 (1.3) | 3.2 (3.7) |
| Wages (69%) | 2.3 (4.4) | 3.2 (1.7) | 1.6 (4.4) | 3.1 (1.6) | 1.4 (3.4) |
| Capital gains (6%) | 26.5 (7.6) | 22.3 (6.3) | 24.5 (6.9) | 21.5 (5.7) | 11.1 (6.9) |
| Partnership / S-corp (6%) | 19.1 (6.2) | 15.2 (5.1) | 16.2 (5.2) | 14.3 (4.6) | 7.8 (8.0) |
| Business (3%) | 11.7 (3.6) | 13.0 (4.2) | 10.1 (3.2) | 12.3 (3.7) | 1.2 (5.0) |
| Dividends (2%) | 8.5 (3.8) | 7.3 (2.7) | 7.6 (3.5) | 7.3 (2.6) | 4.1 (4.3) |
| Interest (1%) | 7.0 (3.3) | 7.4 (3.3) | 6.3 (2.9) | 7.7 (3.3) | 4.8 (4.2) |
| IRA + pensions (9%) | 3.3 (1.9) | 3.5 (1.4) | 3.2 (2.0) | 3.4 (1.4) | 5.0 (2.0) |
| Social Security (3%) | 5.7 (1.5) | 5.3 (1.5) | 5.4 (1.5) | 5.1 (1.3) | 3.5 (1.8) |

- **All returns:** with all 50 states and 2017 as base, log returns fall by 0.037 (0.011) per pp of the rate change
  (weighted; −0.012 (0.015) unweighted); without Florida and Texas −0.019 (0.013) and −0.003 (0.016). As an elasticity
  (2016 = 0, shift dummies for FL and TX) 2.9 (1.2) by 2019 weighted, 2.3-2.9 across robustness specs; unweighted 1.6,
  and 0.5 with region × year effects.
- **Who responds:** returns without wages and capital / business income; wages barely move. The effects grow through
  2022 (capital gains 28.5 (10.7), partnership / S-corp 26.8 (7.1), business 16.5 (7.3) in 2022).
- **Pre-trends:** capital gains (−13 to −23 in 2013-15 in every spec), Social Security, returns without wages in all
  classes (a line from 2012) and elderly returns trend before the cap. Weighted $1m+ returns are −5 to −6 in 2013-15.
- **Elderly and charity:** returns with a primary taxpayer aged 60 or more and AGI of $500k or more: 5.2 (2018),
  8.2 (2019), 19.7 (2022). Itemised contributions are unusable for all classes (itemisers 31.0% → 11.5% of returns in
  2018) and noisy above $500k.
- **Not shown:** that people moved. The data record income at the filer's address; see Open.

Figures: `c33_state_income_sources_robust.png` (sources, four specs), `c30_state_stock_twfe_highagi_fltx.png`
(high-income returns with and without Florida and Texas).

## How
- **Outline:** `SOI Historic Table 2 by state x AGI class x tax year -> log outcome ->
  feols(y ~ i(year, dN, ref = 2016) | state + year, cluster = ~state)`; pooled version `dN x (year >= 2018)`.
- **Choices:**
  - Treatment dN = log((100 − r_net 2018) / (100 − r_net 2017)), r_net = effective state income tax rate after the
    federal deduction in pp of AGI (script 19); mean −0.0061, range −0.0128 to −0.0002. The pp version is
    dR = r_net(2018) − r_net(2017), mean 0.59 pp; elasticity ≈ −100 × the pp coefficient.
  - Sample: 50 states (no DC) or 48 without FL and TX; TY2012-19 or TY2012-22; tax year t is processed in t + 1.
  - Weights: the state's TY2016 returns (all classes), and unweighted, side by side.
  - Reference year 2016, not the project's usual 2017 (2017 is contaminated by FL and TX; script 30 also has 2017).
  - Robustness: four Census regions × year effects; controls unemployment rate and real GDP growth; population,
    per-capita income and house prices left out.
  - Income sources: A02650 total, A00200 wages, A01000 capital gains, A26270 partnership / S-corp, A00900 business,
    A00600 dividends, A00300 interest, A01400 + A01700 (A01750 in 2018) IRA + pensions, A02500 Social Security; states
    with a non-positive amount in any year dropped from that regression (Montana, business income above $500k).
  - High income: top class (AGI ≥ $1m) and top two (≥ $500k). ELDERLY exists from TY2015.
  - Regressions with the FL / TX shift dummies give the fixest warning that the VCOV was not positive semi-definite
    and was fixed (a dummy for one state is one cluster).
- **Inputs:** `data/built/soi/ht2_state_bins.csv` (`code/build/soi/14_ht2_bins.py`), `data/SOI/state_returns/` (raw
  files `12in54cmcsv.csv` to `22in55cmcsv.csv`), `data/built/exposure/state_controls.csv`
  (`code/build/soi/13_state_controls.R`), none in git; `output/designs/exposure_did/c19_net_rate_change_rates.csv` (tracked).
- **Scripts:** `code/designs/exposure_did/30_state_stock_twfe_tax_change.R`, `31_state_stock_by_wage_income.R`,
  `32_state_stock_elderly_charity.R`, `33_state_income_sources.R`; outputs `output/designs/exposure_did/c30_*` to `c33_*`.
- **Check:** pooled dR coefficient, all returns, 50 states, weighted: −0.0366 (0.0106); $1m+ returns without FL and
  TX, weighted, 2019: 9.36 (5.13); capital gains pooled, weighted baseline: 26.5 (7.6).

## Open
- State pass-through entity taxes (SALT-cap workarounds: Connecticut 2018, most high-tax states by 2021-22) are
  deducted at the entity level and lower reported partnership / S-corp income in the high-treatment states. This may
  explain part of the 2020-22 rise; magnitude not checked.
- S-corp and partnership income from a business in one state is taxed there whether or not the owner moves, so the
  response should come from owners of multistate firms, fund partners and sellers of businesses, or from reporting
  rather than moves. Not tested.
- The high-income results in the script 30 robustness tables and 2022 extension use all 50 states with shift dummies
  and still carry the Florida / Texas 2016 dip.
