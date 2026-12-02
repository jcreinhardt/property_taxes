---
date: 2026-11-12
title: Itemisation shares by state, TY2017 and TY2018 (SOI)
question: What share of returns itemised in NY, CT and NJ in 2017, and which states have the highest itemisation share?
status: current
code: property_taxes, branch claude/tax-rate-appraisal-variation-3db049 (committed and merged into main 2026-12-01); no new script, computed from the output of code/build/soi/11_state_salt_panel.R
tags: SOI, itemisers, state, SALT
---

## Answer
In TY2017, 42.2% of returns itemised in New Jersey, 41.8% in Connecticut and 35.4% in New York, against 31.0% nationally
(50 states + DC). Maryland was highest at 46.7%. After the TCJA (TY2018) the shares fell to 35–40% of their 2017 level: NJ 17.0%, CT 15.1%, NY 12.4%, US 11.5%.

| Rank 2017 | State | TY2017 | TY2018 |
|---|---|---|---|
| 1 | MD | 46.7% | 24.0% |
| 2 | NJ | 42.2% | 17.0% |
| 3 | CT | 41.8% | 15.1% |
| 4 | DC | 40.9% | 22.3% |
| 5 | VA | 38.1% | 17.7% |
| 6 | MA | 37.8% | 14.7% |
| 7 | OR | 37.5% | 14.6% |
| 8 | UT | 36.3% | 14.8% |
| 9 | CA | 35.7% | 17.7% |
| 10 | MN | 35.5% | 11.3% |
| 11 | NY | 35.4% | 12.4% |
| 12 | GA | 33.9% | 13.8% |
| 47–51 | WY, TN, ND, SD, WV | 22.2, 20.3, 19.8, 18.2, 17.4% | 6.5, 6.7, 5.6, 5.3, 4.3% |

In 2018 MD (24.0%) and DC (22.3%) stay on top, followed by CA and VA (17.7%).

2017 counts (itemising returns / all returns):
- NJ 1.87m of 4.44m;
- CT 0.74m of 1.77m;
- NY 3.43m of 9.69m;
- US 47.0m of 151.7m.

## How
- **Outline:** share = returns with itemised deductions (`N04470`) / all returns (`N1`), summed over AGI stubs, from the SOI state files (Historic Table 2) by state × tax year.
- **Choices:** years are tax years of the return; national figure = 50 states + DC.
- **Inputs:** `data/built/exposure/soi_state_salt_panel.csv` (gitignored; columns `n1`, `n_item`), built by `code/build/soi/11_state_salt_panel.R` from `data/SOI/state_returns/` (gitignored SOI downloads).
- **Scripts:** none; this is a one-line `data.table` computation of `100 * n_item / n1` for `ty %in% c(2017, 2018)`.
- **Check:** NJ 2017 1,874,500 / 4,437,890 = 42.2%; US 2017 47,017,260 / 151,670,240 = 31.0%.

## Open
Nothing.
