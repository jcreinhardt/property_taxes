---
date: 2026-12-09
title: Florida and Texas: a jump in tax returns in tax year 2017 that is not migration
question: Why does the stock of filers in the no-income-tax states spike in 2017, and does it drive the stock regressions?
status: current
code: property_taxes, branch claude/migration-flow-stability-e54754 (figure from script 30; the tables below came from ad hoc scripts that were not kept)
tags: SOI, state, Historic Table 2, Florida, Texas, data anomaly, high income
---

## Answer
In tax year 2017 (returns processed in 2018) returns rise 5.3% in Florida and 3.3% in Texas, the two largest increases
of the 50 states (median income-tax state 1.1%, the other seven no-income-tax states 1.2%). The two states are 84% of
the no-income-tax group's increase. It is not the cap (it precedes it) and it distorts every return-weighted stock
regression that includes the two states. Figure: `c30_state_stock_groups.png`.

| Growth (%) | FL | TX | median, 41 income-tax states |
|---|---|---|---|
| all returns 2016 / 2017 / 2018 | 0.4 / 5.3 / 0.5 | −0.3 / 3.3 / 1.0 | −0.1 / 1.1 / 0.5 |
| returns with AGI of $1m or more 2016 / 2017 / 2018 | −13.6 / 51.3 / 2.0 | −15.8 / 38.2 / 4.3 | 0.4 / 10.0 / 10.6 |
| AGI 2017 | 21.3 | 13.7 | 5.5 |

- **All returns:** a level shift in 2017 that stays (2018 growth is normal).
- **High-income returns:** a dip in 2016 followed by a surge in 2017, so with 2016 as the base year the two states look
  like a large pre-cap increase in the low-treatment group.
- **What it is not:** filing status (FL + TX 2017: single +4.6%, joint +4.7%, shares unchanged; individuals on the
  returns +3.7%); retirement withdrawals (rise with the general jump, not beyond it); migration (the SOI flow files
  show no matching inflow).
- **What stands out:** itemising returns +13.1% (income-tax states +2.3%), returns from a paid preparer +5.6% (+0.8%),
  returns with a primary taxpayer aged 60 or more +7.0% (+3.3%), returns with capital gains +11.2% (+4.8%).
- **Cause not established.** Hurricanes Harvey (Texas, August 2017) and Irma (Florida, September 2017), through
  disaster relief and filing extensions, would fit the timing and the itemisers; this was not checked.

Consequence for the regressions (script 30, elasticity of $1m+ returns, weighted, 2016 = 0): the 2017 coefficient is
14.7 (6.4) with all 50 states, 14.2 (7.1) with a level-shift dummy for each state from 2017, and 0.2 (2.5) without the
two states. The dummies do not fix the high-income outcomes because the anomaly there is a 2016 dip, not a 2017 shift;
dropping the two states does.

## How
- **Outline:** `ht2_state_bins.csv -> returns by state x tax year (all classes; lo >= 1e6) -> growth rates`; filing
  status, preparer, elderly, itemiser and capital-gain counts from the raw state files (fields MARS1/2/4, PREP, ELDERLY,
  N04470, N01000, N2).
- **Choices:** tax year t = returns processed in t + 1; 50 states, DC left out; no-income-tax states AK FL NV NH SD TN
  TX WA WY; medians across states, group rows are pooled sums.
- **Inputs:** `data/built/soi/ht2_state_bins.csv` (`code/build/soi/14_ht2_bins.py`), `data/SOI/state_returns/`
  (raw Historic Table 2 files); not in git.
- **Scripts:** `code/designs/exposure_did/30_state_stock_twfe_tax_change.R` (group plot `c30_state_stock_groups.*`,
  comparison `c30_state_stock_twfe_highagi_fltx.*`).
- **Check:** FL returns +5.3%, TX +3.3% in TY2017; $1m+ returns FL −13.6% then +51.3%, TX −15.8% then +38.2%.

## Open
Find the cause (IRS disaster-relief filings, SOI processing-year cut-offs) before using Florida and Texas in any
state-level stock outcome around 2016-17.
