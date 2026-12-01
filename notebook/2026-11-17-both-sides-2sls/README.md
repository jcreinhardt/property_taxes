---
date: 2026-11-17
title: Both sides of the line, the cross-border rate gap instrumented by signed distance × side (2SLS event studies)
question: With both sides of the border and distance signed by side, what are the first stage and the 2SLS event-study coefficients for local outcomes, and how do they change with the density cutoff and the distance window?
status: current
code: property_taxes, branch claude/academic-presentation-refs-a6c211 (merged into main 2026-12-01)
tags: border, IV, 2SLS, diff-in-disc, school finance, density
---

## Answer
**Setup.** G is the largest cross-state gap in 2016 tract effective rates within a 30-minute drive (pp), as in [2026-11-10-low-side-gap-2sls](../2026-11-10-low-side-gap-2sls/README.md), now computed for both sides. Z = distance / 10 mi, negative on the low side and positive on the high side; high = 1 on the high-tax side.

**First stage.** Signed distance alone does not move G (F 2.8–3.6 in every sample), because G is high next to the line on both sides: 1.26 pp on the low side and 0.91 on the high side within 5 mi, about 0 beyond 20 mi. It does predict the own 2016 rate (F 30–263). With the side terms, the first stage is strong:

| Sample (tracts, pairs) | Z | High | Z × high | F (all 3) | F (slopes) |
|---|---|---|---|---|---|
| Rural 45% pairs, 50 mi (17,006, 53) | +0.31 (0.06) | −0.39 (0.22) | −0.50 (0.08) | 19.2 | 22.3 |
| Density < 1,000, 50 mi (10,478, 68) | +0.16 (0.02) | −0.16 (0.06) | −0.26 (0.02) | 59.6 | 89.3 |
| Density < 2,000, 50 mi (14,830, 69) | +0.20 (0.02) | −0.19 (0.08) | −0.34 (0.03) | 57.9 | 85.0 |
| Density < 1,000, 25 mi (6,628, 68) | +0.45 (0.04) | −0.22 (0.08) | −0.76 (0.05) | 68.1 | 101.7 |
| Density < 1,000, 200 mi (15,462, 68) | +0.05 (0.01) | −0.13 (0.04) | −0.06 (0.01) | 33.0 | 45.0 |

Most of the first stage comes from the two slopes. The low-side-only design has F 20.9.

**Event studies** (2SLS per pp of G, unit FE + pair × year FE; 2017 = 0):
- **School finance is flat in every sample.** No sample has more than one significant post-2017 year for spending per pupil or property tax per pupil.
  - Mean post-2017 coefficients: spending per pupil −0.003 to +0.010, property tax per pupil −0.03 to +0.06.
  - At density < 2,000 within 50 mi, spending per pupil is −0.001 (RMS SE 0.010), so effects beyond about ±2% per pp of gap are ruled out.
- **Assessed values, prices and move-outs are flat.** Move-outs swing in sign across samples (−0.15 to +0.36 %/yr).
- **What moves is a pre-existing drift.** Log population is −0.005 to −0.022 and ACS home value −0.008 to −0.024 per pp after 2017, with up to 5–6 significant years. Both are significant in 2–4 pre-2017 years in the same samples: a straight-line decline from 2012, no break at 2017.
- **Sales turnover is the exception.** Sales per 100 parcels are +0.16 to +0.20 after 2017 in most samples, significant in 0–2 of 7 post years (5 at density 5,000 / 25 mi).
- **Significant cells** (20 outcomes, post-2017 / pre-2017): density 500 / 50 mi 2 / 3; 1,000 / 50 mi 6 / 7; 2,000 / 50 mi 10 / 8; 5,000 / 25 mi 23 / 17.

The figure shows the density < 2,000, 50 mi sample, the one with the best balance ([2026-11-17-both-sides-balance](../2026-11-17-both-sides-balance/README.md)).

![event studies](c60_both_sides_2sls_2000_50.png)

## How
- **Outline:** both-sides tract files → G (xabs) from the CSDS drive-time matrix → G × year instrumented by (Z, high, Z × high) × year; outcome panels from `nb_panels.R`.
- **Choices:**
  - The high-side dummy is an excluded instrument; making it a control was not run.
  - Unit FE + pair × year FE; SE by county; 2017 = 0.
  - Districts and counties take population-weighted instruments and G, entering when ≥ 50% of their population is in the sample.
  - The per-year F (F_own) is the joint Wald test of that year's three instruments in the first stage of G × that year.
  - Samples: rural 45% pairs (44's rule, applied to both sides), or a tract density cutoff with no pair rule.
- **Caveat:** fixest "fixed" non-positive-semi-definite clustered VCOVs for many outcomes, so the SEs are approximate.
- **Inputs:**
  - `data/built/geo/{low,high}_side_balance_tracts.rds`
  - `data/built/corelogic/tract_year.rds`
  - `data/external/csds_ttm/tract_drive_le90.parquet`
  - the `nb_panels.R` panels (CoreLogic, ACS, Data Axle move-outs, F-33, CoG)
  - All of these are on the laptop only.
- **Scripts:** `code/designs/border_rd/49_both_sides_2sls.R` → `output/designs/border_rd/c60_both_sides_{first_stage,2sls}.csv`, `.txt`.
- **Check:** rural pairs, joint F 19.2; density 2,000 / 50 mi, spending per pupil post mean −0.001; signed Z alone on G in rural pairs, F 3.6.

## Open
- High × year as a control (slopes-only identification) was not run for the outcomes.
- The talk still shows the low-side design.
