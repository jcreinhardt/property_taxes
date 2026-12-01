---
date: 2026-11-17
title: Both sides of the line, signed distance × side as the instrument: balance by density cutoff and window
question: Is the border instrument balanced when both sides enter with distance signed by side, and how does balance trade off against district coverage across density cutoffs and distance windows?
status: current
code: property_taxes, branch claude/academic-presentation-refs-a6c211 (merged into main 2026-12-01)
tags: border, IV, balance, density, school districts
---

## Answer
**Definitions.** Z = distance / 10 mi, negative on the low-tax side and positive on the high-tax side; high = 1 on the high-tax side.

**Z alone** (no FE, density < 1,000 per sq mi, 50 mi, 10,478 tracts in 68 pairs):
- Every control is within ±0.013 SD per 10 mi; owner share −0.009 (p 0.03) is the only failure.
- But signed distance alone has no first stage for the cross-border gap (see the 2SLS entry). The gap is high next to the line on both sides.

**Z, high and Z × high** (the instrument set used for the 2SLS), no FE. Each cell gives the number of the 14 controls whose joint F of all three terms is significant at 5%, then the share of the 13,856 F-33 districts covered (≥ 50% of the district's population in sample tracts):

| Density < | 25 mi | 50 mi | 100 mi | 200 mi |
|---|---|---|---|---|
| 500 | 3, 10.0% | 5, 16.0% | 9, 22.4% | 6, 24.3% |
| 1,000 | 2, 12.7% | 1, 20.4% | 11, 28.1% | 6, 30.4% |
| 2,000 | 7, 15.7% | **1, 24.8%** | 11, 33.9% | 6, 36.7% |
| 5,000 | 8, 20.0% | 2, 30.9% | 11, 41.8% | 7, 45.7% |

- **50 mi is the window that balances.** At density 1,000–5,000, 1–2 of 14 controls fail; chance alone gives about 0.7. At 25 mi the failures are year built, household size and children: the Z × high slope. At 100 mi it is 9–11 failures everywhere.
- **Density < 2,000 within 50 mi** (14,830 tracts, 69 pairs, 3,435 districts):
  - Only median year built fails (F 3.2, p 0.022); median age is next (p 0.098).
  - The first stage on the own effective rate has F 22.2 and is almost all the side jump (+0.69 SD).
- **Pair FE changes the picture.** With pair FE (the 2SLS has pair × year FE), the 25 mi samples get worse: 8–11 failures at density 1,000–5,000, from tracts nearer the line being poorer and older-housing on both sides. 50 mi stays at 1–5.
- **Testing only the two slopes** (Z, Z × high) is enough if high × year is a control rather than an instrument. The counts are similar: 1–2 failures at 50 mi with no FE for density 1,000 and above, 5 at density 500.

![balance](c59_both_sides_balance_2000_50.png)

## How
- **Outline:**
  - both-sides tract files → covariates in SD units → x = b1 Z + b2 high + b3 Z × high (± pair FE) → joint Wald F per covariate.
  - Coverage via the population rule of `nb_panels`.
- **Choices:**
  - Samples are density cutoffs on tract density, with no rural-pair rule.
  - Covariates: the 14 slide controls (37 without log population); the effective rate is reported as the first stage.
  - SDs over the low side, all pairs, within 50 mi (as 23 / 37).
  - SE by county; joint F = fixest Wald / q.
  - The high-side file reaches 398 mi, but windows stop at 200.
- **Inputs:** `data/built/geo/{low,high}_side_balance_tracts.rds`, `iv_tract_side.rds` (T = 30), `data/built/census_finances/district_finance.rds` (laptop only).
- **Scripts:** `code/designs/border_rd/48_both_sides_balance.R` → `output/designs/border_rd/c59_both_sides_balance{,_signed,_grid}.csv`, `.txt`.
- **Check:** density 1,000 / 50 mi has 10,478 tracts; the Z-alone coefficient on owner share is −0.009; density 2,000 / 50 mi has joint F 3.2 for year built.

## Open
Outcomes on these samples: [2026-11-17-both-sides-2sls](../2026-11-17-both-sides-2sls/README.md).
