---
date: 2026-11-10
title: Moretti & Wilson dyad elasticity by sample split (post-itemisation rate-change differential, 2018-20 vs 2015-17)
question: In the Moretti & Wilson dyad design (pair + year FE, Diop & Green controls allowed), does the migration elasticity with respect to the change in the post-itemisation state income tax rate differential differ across sample splits, comparing 2018-2020 with 2015-2017?
status: current
code: property_taxes, branch claude/tax-rate-appraisal-variation-3db049 (committed and merged into main 2026-12-01)
tags: migration, Moretti-Wilson, SOI, ACS, heterogeneity, elasticity, SALT
---

## Answer
The splits show no heterogeneity that can be told apart from noise. In the SOI the elasticity is positive and significant
for all dyads and in 7 of the 8 split groups (all but CA NY FL TX origins), at similar sizes. In the ACS no split's 95% CI excludes zero, and above $200k the AGI
classes rest on 142–471 state pairs with flows both before and after.

The elasticity is the flow elasticity b / 0.0125, with 95% CIs. b is in log points of the out-migration odds per pp of
(DR_o − DR_d). A positive value means pairs where the origin's rate rose more than the destination's saw relatively more
out-migration after 2017.

| Split (SOI returns, 40) | Elasticity [95% CI] | Dyad-years |
|---|---|---|
| All dyads | 3.16 [1.96, 4.37] | 14,675 |
| Adjacent / not adjacent | 1.77 [0.24, 3.31] / 3.27 [2.01, 4.53] | 1,260 / 13,415 |
| Origin CA NY FL TX / other 46 | 2.30 [−0.87, 5.47] / 2.66 [1.42, 3.91] | 1,176 / 13,499 |
| Destination without / with income tax | 5.37 [2.73, 8.02] / 2.93 [1.53, 4.33] | 2,641 / 12,034 |
| Origin 2017 rate above / below median | 3.99 [2.25, 5.73] / 2.16 [0.85, 3.48] | 7,346 / 7,329 |

| Split (ACS household heads, 41: the user's figure) | Elasticity [95% CI] | Dyad-years | Pairs pre and post |
|---|---|---|---|
| All states | 2.50 [−1.75, 6.75] | 9,452 | 2,094 |
| Adjacent / non-adjacent | 7.07 [−0.12, 14.27] / 2.02 [−2.61, 6.65] | 1,046 / 8,406 | 210 / 1,884 |
| Origin 2017 rate above / below median | 3.00 [−3.29, 9.28] / 5.90 [−0.41, 12.20] | 4,714 / 4,738 | 1,050 / 1,044 |
| AGI < 100k / 100–200k / 200–300k | 2.07 [−2.10, 6.25] / 4.67 [−1.58, 10.93] / 3.24 [−5.20, 11.68] | 8,932 / 4,938 / 1,799 | 1,989 / 1,204 / 471 |
| AGI 300–400k / 400–500k / ≥ 500k | 10.51 [−2.20, 23.22] / −9.20 [−28.31, 9.91] / 7.88 [−12.04, 27.80] | 662 / 601 / 507 | 188 / 162 / 142 |
| Head under 65 / 65+ | 1.78 [−2.59, 6.15] / 5.51 [−1.26, 12.28] | 9,127 / 4,342 | 2,039 / 1,058 |
| Owner / renter | 1.88 [−3.33, 7.08] / −0.70 [−5.37, 3.97] | 6,747 / 8,538 | 1,588 / 1,920 |

Other ACS splits in 40 also all have CIs that include zero:
- imputed 2017 itemisers 1.60 vs non-itemisers 0.95;
- by SOI AGI class: < 25k −3.24, 25–50k −1.00, 50–75k 5.51, 75–100k −2.75, 100–200k 4.23, ≥ 200k 0.53;
- by age: < 45 0.17, 45–64 −2.21;
- married 0.34 vs not 0.59; with children 1.29 vs without 2.31;
- big-four origins 1.37 vs others 3.80; destinations without an income tax −3.64 vs with 2.32.

What this does not show:
- **COVID years:** the post window contains COVID-era moves in both sources (SOI files 1920 and 2021, ACS survey 2021).
- **Top incomes:** the regressor is a state-level rate change, so no split measures a top-income response.

![ACS splits (41)](41_mw_heterogeneity_acs.png)

![SOI and ACS, all splits (40)](40_mw_heterogeneity.png)

## How
- **Outline:** `dyad panels (06) + 12's DIFF by state -> lo_odt = log(flow / (origin returns - all interstate leavers)) ~ Post x (DIFF_o - DIFF_d) + D&G controls | pair + year, three-way SE, pre 2015-17 vs post 2018-20, one pooled regression per split`. This is 34's pair + year FE column with the post window widened.
- **Choices:**
  - **Specification:**
    - Pair + year FE only, as the user asked, with Diop & Green controls (ln income, ln population, HPI level and change, unemployment and GDP growth of origin and destination; no-sales-tax destination).
    - Unweighted dyad-years, as in 34. Zero flows are dropped, so each split keeps its own positive dyad-years.
    - SE clustered by pair, origin-year and destination-year.
  - **Regressor:** DIFF = TY2018 − TY2017 change in 12's schedule-based post-itemisation state income tax rate, in pp of AGI, fixed over years.
  - **Elasticity:** b / 0.0125, 34's conversion (1 pp = 1.25 log points of the net-of-tax rate).
  - **Years:**
    - The user chose post = 2018–20 ("two post-treatment years"); the earlier session versions were dropped.
    - SOI years are Diop & Green labels (t = file t(t+1)): pre = files 1516–1718, post = 1819, 1920, 2021.
    - ACS t = survey year − 1. There is no 2019, because the 2020 survey is dropped, so post = surveys 2019 and 2021.
  - **Split definitions:**
    - The user chose 41's splits; script 40's splits were the assistant's.
    - Adjacency comes from the touching state pairs in `border_points/pairs.csv` (210 ordered dyads).
    - The origin 2017 rate median is the unweighted median of LEVEL over the 50 states (2.90 pp). The 25 states above it include CA, NY, CT, MA, IL, OR, HI and MN, but not NJ or MD.
    - Household splits rebuild ACS flows and origin stayers within the group. Characteristics are measured at the survey, so tenure is after the move.
    - 41's AGI is `agi` in survey-year dollars; 40's AGI classes are the SOI real-AGI `stub` 1–5, with 6–8 pooled.
  - **Sample:** 50 states, no DC (the label "other 46 + DC" in the 40 outputs means the other 46).
- **Inputs:**
  - `data/built/soi/dg_dyad_panel_{soi,acs}.csv` (gitignored; `acs_itemizer/06_diop_green_replication.R`, from `build/soi/10`'s `state_dyads.csv` and `build/soi/13`'s `state_controls.csv`).
  - `data/built/exposure/soi_state_salt_panel.csv` (gitignored; `build/soi/11`), which gives origin returns.
  - `data/built/acs_itemizer/heads_hyp.parquet` (gitignored; `acs_itemizer/19`, carrying 02's calibrated `item17`).
  - `data/built/geo/border_points/pairs.csv` (gitignored; `designs/border_parcel/00_points.R`).
  - `output/designs/acs_itemizer/12_rates_states.csv` (tracked; `12_post_itemisation_rates.R`, identical to main's).
- **Scripts:** `code/designs/acs_itemizer/40_mw_heterogeneity.R` → `40_mw_heterogeneity.{csv,txt}` and `figures/40_mw_heterogeneity.png`; `41_mw_heterogeneity_acs_figure.R` → `41_mw_heterogeneity_acs.csv` and `figures/41_mw_heterogeneity_acs.{png,pdf}`.
- **Check:**
  - The ACS flows rebuilt from the heads match 06's panel (17,265 of 17,265 positive dyad-years, correlation 1.0000).
  - All dyads: SOI b = 0.0395 (0.0077) on 14,675 dyad-years; ACS b = 0.0313 (0.0271) on 9,452, which equals 34's ACS "post 2018 + 2020" row.
  - With post 2018–19, the SOI gives 0.032 (0.007), as in 34.

## Open
- Within ACS splits above $200k, the pair FE leave fewer than 500 pairs to identify b; these cuts cannot detect heterogeneity.
