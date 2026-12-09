---
date: 2026-11-06
title: TCJA exposure at boundary points (T_b) does not sort the post-2017 border changes: TWFE, median and tercile splits across 273 outcome series
question: Taking T_b, the jump at a boundary point in the TCJA change of the after-deduction effective property tax rate, does the change in the border discontinuities since 2017 differ between more and less exposed points (TWFE on T_b × year; top vs bottom third; above vs below the median), for the main and all other outcomes?
status: current (replaces the treatment and exposure split of 2026-11-04-border-gap-narrowing-share)
code: property_taxes, branch claude/tax-rate-appraisal-variation-3db049 (committed and merged into main 2026-12-01)
tags: border, RD, SALT, TCJA, treatment, dose-response, TWFE, measurement error, reliability, neighbour pairs
---

The point × year discontinuities are those of `2026-11-05-border-point-year-rds`. The treatment build and its SOI benchmarks
are in `code/build/exposure/` (README rows `bouchet/salt_billrank17.R`, `13`, `14`) and `text/data_exploration/dataaxle.md` §4.53
(second 4.50).

## Answer
No. The post-2017 narrowing is common to more and less exposed points. Across 273 outcome × treatment series, about as many show
2+ significant post-2017 years as chance and pre-period noise would give. Three small patterns survive both the median and the
tercile split, none of them in rates, bills or prices.

**The treatment is small and, for two of its three versions, noisy.** The final T_b is the bill-rank version: within each ZIP,
the top x_L of owner parcels by 2017 bill itemise, with x_L = SOI returns deducting real estate tax / ACS owner households
(TY2017, TY2018). The rate is the federal marginal rate at the same income rank, and the 2018 saving counts only the part of the
bill still under the $10k cap after state income tax. Owner-occupied means homestead flag or owner code 'O'. T_b is the
jump at the point, high minus low side, in pp of market value, on the sign half, at each point's own bandwidth. T1-T3 are the
three market values: 2017 sale, indexed last sale, and AV / assessment fraction.

| version | points | median | p10 to p90 | share > 0 | reliability (own / 3× bandwidth) |
|---|---|---|---|---|---|
| T1: 2017 sale | 2,510 | 0.020 | −0.13 to 0.23 | 60% | 0.50 / 0.63 |
| T2: indexed last sale | 2,667 | 0.019 | −0.18 to 0.26 | 56% | 0.63 / 0.77 |
| T3: AV / fraction | 3,573 | 0.010 | −0.07 to 0.11 | 59% | 0.96 / 0.99 |

Reliability = 1 − mean(se_b²) / Var(T̂_b), the share of the cross-point spread that is not sampling noise by the points' own
sandwich SEs. A regression on T̂ is attenuated by that factor. The median T_b is 3-7% of the 2017 gap of about 0.31 pp. Each side's
after-deduction rate rose by about 0.08-0.09 pp under 2018 law (national series of `build/exposure/10`); T_b is the small extra
rise on the high side.

**Above vs below the median of T_b (final, 2026-11-06).** 29 of 273 series have 2+ significant post-2017 years; at 5% per year,
chance alone gives about 12. Many of the 29 sit as far from zero before 2017. Those with a flat pre-period (mean pre → mean post,
significant post years):

| outcome | T | pre → post | sig. post years |
|---|---|---|---|
| white share, cross-border tract pairs | T1 / T2 | −0.004 → −0.010 / +0.001 → −0.008 | 4 / 4 |
| within-parcel log AV change since 2017, roll | T3 | −0.005 → +0.058 (2024 +0.131, SE 0.045) | 2 (log assessor MV +0.047, 1 sig. pre year) |
| log local revenue per pupil, cross-border district pairs | T1 / T3 | 0.000 → +0.041 / +0.025 → +0.037 | 2 / 2 |
| assessor MV / price, sales | T1 | +0.012 → +0.047 | 4 |
| log bill (t−1), sales | T3 | +0.019 → −0.075 | 2 |
| ACS owner share, tracts as point units | T2 | +0.001 → +0.014 | 3 |
| HMDA Black buyer share | T3 | +0.011 → +0.030 | 2 (1 sig. pre year) |

- **Effective rate:** T3 is −0.05 after 2017 but −0.06 before (2024 −0.090, SE 0.051), so there is no break. T1 and T2 are ≈ 0.
- **Log price:** nothing in any version.
- **Sale and turnover:** +0.4 to +0.6 pp in T2 and T3, 2 of 7 years significant.
- **Top vs bottom third (2026-11-05/06):** 28 of 273 series have 2+ significant years. T3 eff_rate is −0.12 by 2024 but
  −0.12 to −0.15 in 2012-14. Three results hold in both splits: the tract-pair white share (about −1 pp), the T3 roll AV / MV
  rise (+0.12 to +0.18 by 2024), and T3 district-pair local revenue (+0.04 to +0.05).

**First treatment version (2026-11-05).** T was imputed from value-matched ACS owners, one per parcel, with county-calibrated
itemisation (the `salt` family of `10`; T1 1,416 points, median 0.017; T2 2,564, 0.012; T3 3,633, 0.008). Reliability at the
own bandwidth was 0.26 / 0.66 / 0.94.
- **TWFE** (user's model): δ_bt = a_b + l_t + Σ_k β_k (T_b × 1[t = k]), with point and year FE, equal weights and SE by state
  pair. A full levy offset implies β ≈ −1 for the effective rate after 2017. The mean post-2017 β was +0.16 (T1), −0.12 (T2) and
  +0.01 (T3), against pre-period means of −0.22, −0.52 and −0.48. T2 has a pre-trend (−0.66 to −0.83 in 2012-14).
- **Median split (BIN=1 and `11c`):** T1 gave a wider log gap (+0.06 to +0.09 in 2020 and 2022-24, significant in 2020) and lower
  high-side prices (−0.07 to −0.10 in 2022-24, borderline), which is the capitalisation sign. But T1 was three-quarters noise.
  T2 and T3 had pre-trends of −0.1 to −0.25 in 2012-14.
- **Other designs in `11`:** the dose-response has post slopes ≈ 0 (T2 pre-period −0.44, SE 0.14). The IV of the post change on
  effnet, instrumented by T_b, has first-stage F 0.003-1.8. Balance fails for T3: per pp of T3, lot +4.4 (SE 1.1), bedrooms +2.5
  (1.0) and living area +1.2 (0.46); T2 relates to year built (+19.8, SE 8.2).
- **Why it was replaced:** the user proposed bill-rank itemisation. An intermediate dollar-weighted ZIP factor raised reliability
  to 0.60 / 0.77 / 0.99 and was superseded the same day by the bill-rank version.

**Approach dropped:** `09` built a roll-based treatment at 1,000 random points, with one rank-matched ACS owner per parcel and a
county itemiser calibration. It was tested on 20 points (`p09_corelogic_test20_*`) and dropped when the user asked to build the
treatment interactively.

![Above minus below median, main outcomes](K_half_difference.png)

## How
- **Outline:**
  - **Treatment:** Bouchet `build/exposure/bouchet/salt_base17.sql` (2017 border roll, owner flag, three market values) →
    `salt_parcels17.R` → `salt_billrank17.R` (`salt17/salt_billrank17.parquet`) → `10_point_year_rd.R` in SALT-only mode
    (`SVARS=db_1:db_2:db_3`, `SALTF=.../salt_billrank17.parquet`, bandwidth multipliers 1×, 2×, 3× and a fixed 25 km) →
    `salt_billrank_hsoc_points.csv`.
  - **Contrasts:** `11d` with `BW=x1` (top vs bottom third) and `SPLIT=median`, on every outcome file of `2026-11-05`.
  - **First version:** `12_twfe_event_study.R` (`BIN=0/1`), `11c_event_studies_by_exposure.R` and `11_pointyear_designs.R`
    B-E, on the `salt` family of `pointyear_rd.csv`.
- **Choices:**
  - **Treatment design (user's choices):**
    - levels in pp, not logs;
    - itemisers = top x_L by bill within the ZIP, with x_2018 from TY2018 SOI (behaviour included, user's choice);
    - cap-aware 2018 saving, option (b): m · min(B, max(0, $10k − state income tax));
    - no sales tax;
    - owner rule homestead flag OR code 'O' (owner share of parcels 0.707, was 0.589 under flag-where-delivered).
  - **Halves:** T_b on the sign half, outcomes on the estimation half. T_b is at the own bandwidth (x1) in all contrasts.
    Terciles and medians are cut separately for T1, T2 and T3 over each treatment's own points.
  - **Contrasts:** a plain mean per group; the difference is an OLS of the point's change on the group dummy, SE by state pair.
    Neighbour pairs take T_b from their grid point; Altos rent uses medians with a pair bootstrap.
  - **TWFE:** T_b and each outcome-year winsorised at 1/99%. The user's model has no gap control, at the user's instruction.
  - **Significance tally:** years with |diff / SE| > 1.96 among the post-2017 years of each series (5-7 years; SEDA has one).
- **Inputs (gitignored):**
  - `data/built/corelogic/border_units/pointyear/salt_billrank_hsoc_points.csv`, copied from Bouchet scratch
    `/nfs/roberts/scratch/pi_csl53/jr2728/pointyear/`.
  - The earlier treatment files `salt_billrank_points.csv`, `salt_zipdw_points.csv`, `salt_zip_points.csv` and
    `salt_bandwidths.csv`, in the same folder.
  - The outcome files listed in `2026-11-05-border-point-year-rds`.
  - Bouchet scratch `salt17/` holds the parcel-level treatment; it is not on the laptop.
- **Scripts:** `code/designs/border_parcel/11d_event_studies_by_tercile.R`, `12_twfe_event_study.R`, `11c_event_studies_by_exposure.R`,
  `11_pointyear_designs.R`, `09_salt_treatment_roll.R` / `09a_acs_owners17.R` (dropped), and `code/build/exposure/bouchet/salt_*`.
  The reliability tables (`pointyear/J_treatment_reliability*.csv`) and histograms (`H_treatment_histogram*.png`) came from
  uncommitted scratch scripts implementing the formula above.
  Outputs: `output/designs/border_parcel/pointyear/{K,L1,L2,L3,M1,M2}_{event_studies_by_half,half_difference,event_studies_by_tercile,tercile_difference}.*`,
  `nbpairs/nb_{district,tract}_*`, `G_twfe_*`, `I_*`, `B_*`-`E_*`.
- **Check:** T3 at x1 has 3,573 points, median 0.0105 and reliability 0.963. `K_half_difference` T3 eff_rate 2024 is −0.090
  (SE 0.051). `nb_tract` T2 white share 2023 is −0.014 (SE 0.006).

## Open
The surviving patterns (tract-pair white share, T3 roll assessed values, district-pair local revenue) come from many cells
and were not followed up. T1 and T2 stay noisy at the own bandwidth.
