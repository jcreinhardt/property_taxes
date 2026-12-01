---
date: 2026-11-10
title: Low-tax side, distance to the line instrumenting the cross-border rate gap (2SLS event studies for the talk)
question: If distance to the state line instruments the tax competition a low-side tract faces, do local outcomes move after 2017, and is distance balanced without pair FE?
status: current
code: property_taxes, branch claude/academic-presentation-refs-a6c211 (merged into main 2026-12-01)
tags: border, IV, 2SLS, balance, school finance, slides
---

## Answer
No outcome moves after 2017. The instrument is strong, and distance is balanced without pair FE.
- **Endogenous variable.** G_i is the largest absolute gap between the tract's 2016 effective rate and that of any tract in another state within a 30-minute drive (0 if there is none). It is in pp, and sits on the "outcomes" slides of `text/slides/talk.tex`.
- **First stage.** G_i on distance / 10 mi with pair FE: **−0.243 (SE 0.053), F 20.9**, 5,394 tracts in the 42 rural pairs.
  - G is 1.26 pp within 5 miles of the line and 0 beyond 20 miles.
  - Year-by-year F: median 21 for tracts, 14 for districts, 31 for counties.
- **Event studies.** 2SLS per pp of G, unit FE + pair × year FE. No post-2017 year is significant for any of the 20 outcomes (tract prices, bills, assessed values, rates, turnover, ACS, move-outs, F-33, CoG).
  - Spending per pupil in 2023: −3.6% (95% CI −7.5 to +0.4). This is on the slide.
- **Pooled post-2017 2SLS** for the district outcomes (`c58`):

  | Outcome | Coefficient (SE) |
  |---|---|
  | Spending per pupil | −0.015 (0.011) |
  | Property tax per pupil | −0.069 (0.037) |
  | Local revenue per pupil | −0.063 (0.040) |
  | Property tax, districts by county | −0.094 (0.059) |

  None is significant, and none fails the joint pre-test (p 0.38–0.86).
- **Balance without pair FE** (`c49`, the slide's x_i = βZ_i + ε_i). Low side within 50 miles, density < 1,000 per sq mi (4,842 tracts, 57 pairs).
  - All 15 controls are within 0.051 SD per 10 mi; 1 is significant at 5%, and none after a Holm correction.
  - With pair FE: 3 significant, max 0.047.
  - The rural-45% sample is also balanced (max 0.095, log income).
- **The district gap is a weak instrument (`c56`).** Gaps between the tract's own school district and districts within 30 minutes have a weak first stage:

  | District gap | First-stage F |
  |---|---|
  | Largest absolute | 8.0 |
  | Own − lowest | 0.8 |
  | Highest − own | 10.1 |

  The gap is U-shaped in distance, so the deck keeps the cross-state tract gap.

## How
- **Outline:** low-side tracts → G_i from the CSDS tract drive-time matrix and 2016 tract rates → 2SLS of outcome × year on G × year, instrumented by distance × year.
- **Choices:**
  - Event studies: rural pairs (no metro ≥ 0.5m with ≥ 45% of its population in the window, `c22_low_side_metro_pairs.csv`), low side, within 50 mi; unit FE + pair × year FE; SE by county; 2017 = 0.
  - Districts and counties take population-weighted G and distance, entering when ≥ 50% of their population is in the sample.
  - The balance slide uses density < 1,000 per sq mi instead, with no FE.
  - Covariates in SD units over the low side, all pairs, within 50 mi.
- **Inputs:**
  - `data/built/geo/low_side_balance_tracts.rds`
  - `data/built/corelogic/tract_year.rds` (2016 eff50, tracts with ≥ 50 parcels)
  - `data/external/csds_ttm/tract_drive_le90.parquet`
  - the panels of `nb_panels.R`
  - All of these are on the laptop only (`data/` is gitignored).
- **Scripts:**
  - `code/designs/border_rd/44_near_border_2sls.R` (`GAP=xabs` → `c54`; `GAP=dist|distlow|disthigh` → `c56`)
  - `47_near_border_2sls_pooled.R` (`c58`)
  - `37_balance_without_pair_fe.R` (`c49`)
  - Slide figures: `code/paper/slides_fig_border_iv.R`
- **Check:** first stage −0.2431 (SE 0.0532); spending per pupil 2023 −0.0357 (0.0202); `c49` density sample with no FE: max |b| 0.051.

## Open
The both-sides version with signed distance × side is in [2026-11-17-both-sides-2sls](../2026-11-17-both-sides-2sls/README.md).
