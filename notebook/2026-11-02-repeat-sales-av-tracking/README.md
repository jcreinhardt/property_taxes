---
date: 2026-11-02
title: Repeat sales: how assessed values track prices and reset after a sale, and the within-district change in effective rates
question: How much of the variation in households' effective property tax rates is appraisal error (assessments tracking prices badly), measured parcel by parcel with repeat sales, and how do assessments reset after a sale?
status: superseded by 2026-11-03-repeat-sales-av-tracking-full (full data; the within-district shares here are biased down by the 1/50 subsample, see that entry)
code: property_taxes 60b9940 + uncommitted code/designs/assessment_lag/02, code/build/corelogic/som/m_sale_roll* (branch claude/tax-rate-appraisal-variation-3db049)
tags: assessment, repeat sales, tracking, sales chasing, acquisition value, effective rates, school districts, CoreLogic
---

Builds on `2026-11-02-effective-rate-variance-assessment` (district-level decomposition; it could not measure tracking or the
within-district *change* in a household's ratio). **All numbers below are from a 1/50 parcel subsample** (`hash(clip) % 50 = 0`:
904,683 sample sales, 207,124 consecutive-sale pairs); the full-data file was pulled on SOM but its copy to the laptop was cut off
(see Open). Standard errors are correspondingly ~7 times larger than the full data will give.

## Answer
**Tracking.** Between two consecutive arm's-length sales of the same SFR/condo, the assessed value on the roll of the sale year moves
0.44 (SE 0.01) log points per log point of price change (R² 0.14); 0.40 within state × (t0, t1), **0.39 within school district × (t0, t1)**
(what two identical households in the same district experience: the district revaluation cycle is removed and the slope hardly moves).
By years between sales: 0.25 (1–2), 0.48 (3–5), 0.56 (6+). With the roll of the year *before* each sale (ofs −1) the slope is 0.30 overall
and 0.01 for 1–2-year gaps (the pre-sale roll has not seen the earlier sale yet). The assessor's market value, where delivered, tracks
slightly better (0.48; 0.63 at 6+ years). So d log(AV/price) moves −0.56 per log point of price change: half or more of a price change
shows up in the ratio, not in the assessment.

**By state** (slope of d log AV on d log price, no FE / within district × year pair): MD 0.15 / 0.12, MO 0.16, NY 0.17 / 0.16, NJ 0.20 / 0.13,
PA 0.20 / 0.17, CT 0.24 / 0.17, WI 0.33 / 0.19, OH 0.36 / 0.17, TX 0.36 / 0.20, MI 0.39 / 0.26, FL 0.45 / 0.41, CA 0.45 / 0.59, OR 0.49 / 0.52,
GA 0.53 / 0.41, AZ 0.56 / 0.38, WA 0.57 / 0.42, OK 0.74 / 0.85, DE 0.81 / 0.80. Low slopes in the levy-offset states of the Northeast and
Midwest (infrequent revaluations: the within-district slope falls further because revaluation timing is district-level), high slopes where
assessments reset at sale (CA, OK, KY) or are annual (DE's slope is high because its base-year values are tiny and noisy, not because they track).

**Reset after a sale** (median AV/price and COD by roll offset −1, 0, +1, +2; share of sales within 5% of the modal ratio at +1):
CA 0.65, 0.70, **1.00, 1.02**; COD 31, 30, **4.4**, 4.2; 88% at the price — full acquisition-value reset. KY 0.80, 0.86, 1.00, 1.00; COD 25, 22, 6.6, 9.1;
84%. OK 0.09, 0.09, 0.11, 0.11; COD 25, 24, 12, 18; 59% (reset to 11% of price, then capped). SC 0.65, 0.70, 0.98, 0.99; COD 47, 44, 26, 24 (point-of-sale
reassessment). GA 0.31, 0.34, 0.39, 0.41; COD 24, 22, 14, 22. FL 0.60, 0.66, 0.83, 0.87; COD 26, 24, 14, 16 (reset to just value less the cost-of-sale
allowance, then Save-Our-Homes cap). TX 0.79, 0.85, 0.95, 1.01; COD 23, 21, 17, 17 (partial sales chasing). No reset: NY 0.54–0.63 with COD 60;
PA 0.49–0.58, COD 50; AL COD 45; IL COD 38–43; MA 0.78, 0.83, 0.89, 0.96 with COD 14 → 9 (annual revaluation catching up, not reset);
NJ 0.76 → 0.88, COD 29 → 24; MI 0.39 → 0.49 (the AV field is the SEV, which does not reset; the taxable value does).
Modal ratio at +1 recovers the statutory fraction where mv is missing: CT 0.64 (statute 0.70, below it because the roll lags rising prices),
MA 0.89, ME 0.86, NH 0.94, RI 0.90, VT 0.94, DE 0.21; and matches AV/mv where delivered (MI 0.46 vs 0.50, OH 0.31 vs 0.35, IL 0.28 vs 0.33,
AZ 0.07 vs 0.10, CO 0.07, MO 0.16 vs 0.19, TN 0.22 vs 0.25, GA 0.39 vs 0.40, NM 0.31 vs 0.33, OR 0.62, UT 0.55, WV 0.51 vs 0.60).

**Within-district change in the effective rate.** Per pair, d log(bill/price) = d log(bill/AV) + d log(AV/price). SD of d log eff 0.55 overall,
0.52 within state × (t0, t1), **0.36 within district × (t0, t1)**. Covariance shares nominal / ratio: 0.29 / 0.71 overall, 0.29 / 0.71 within state-pair,
**0.30 / 0.70 within district-pair** (R² of d log eff on d log ratio 0.66 within district; corr(d nominal, d ratio) −0.07 within district vs −0.30 overall).
Of var(d log(AV/price)), 35% is within district × (t0, t1) (65% is district-level: revaluation timing); of var(d log eff) 43% is within. In mv states
the ratio part is appraisal (cov share of d log(mv/price) 0.61; 0.58 within district) not caps (0.06; 0.09). Within-district shares by state:
the idiosyncratic share of var(d log ratio) is 0.79 FL, 0.72 NV, 0.61 MD, 0.52 GA, 0.50 AL/NC, 0.36 CA, 0.33 TX, but 0.04–0.15 in ME, NH, RI, CT, NJ, VT, NY, DE, MA
(there the change in a household's ratio is almost entirely its district's revaluation cycle).

**District dispersion of the tracking error** (SD of d log AV − d log price over pairs; 798 districts with ≥ 50 pairs): p10/p25/p50/p75/p90 = 0.25 / 0.33 / 0.43 / 0.54 / 0.66;
after removing district × (t0, t1) means 0.14 / 0.19 / 0.28 / 0.37 / 0.45. Correlation with the district COD of `01`: 0.43 (2019), 0.51 (pooled); with the pooled
within-district SD of log(AV/price) 0.62. District slopes: median 0.41 (p10 0.06, p90 0.78), uncorrelated with COD (−0.18). State medians of the district SD:
SC 1.23, AL 0.56, GA 0.55, FL 0.52, CA 0.52, TN 0.51, NC 0.48 … WA 0.29, MA 0.27, CO 0.27, IL 0.25, RI 0.23, CT 0.19.

What this does not show: non-sellers (everything is conditional on two sales, and sales-chasing states reset at the *first* sale, which the 1–2-year
slopes pick up); the ratio uses the sale-year roll, which precedes the sale by up to a year, so part of the "error" is within-year price growth.

![beta by state](a02s_beta_by_state.png)

## How
- **Outline:** SOM `m_sale_roll.sql` (every sale of `hedonic/sales_attr.parquet` joined to `cl.tax` of tax years y−1..y+2, one scan per roll year, max over duplicate
  clip rows, 4 min on 16 CPUs) → `m_sale_roll_wide.sql` (one row per sale with the four offsets; pic 10/11, no new construction, no distress, price 10k–20m; 51.1m
  sales, 3.1 GB) → laptop: tract → district as in `01` → trim → reset table by state × offset; consecutive sample sales per clip → pairs → fixest / data.table.
- **Choices:** av, bill > 0 at ofs 0, AV/price 0.01–5, eff 0.05–10%, log(AV/price) trimmed at state × year 1/99 percentiles (ofs 0; each offset's ratio trimmed at
  state × year × offset 1/99 for the reset table). Pairs = consecutive *sample* sales of a clip (one sale per clip-year), gap ≥ 1; pre-sale valuation = roll of the
  sale year (ofs 0), robustness ofs −1. COD = mean |r − median| / median × 100; "clean fraction" = median AV/price at +1 rounded to 2 decimals. SE clustered by district.
  FE: district × t0 × t1 (within = demeaned by that cell). District dispersion needs ≥ 50 pairs. Subsample: `hash(clip) % 50 = 0` on the cluster (`SAMPLE` variable).
- **Inputs:** `data/built/corelogic/sale_roll_s50/sale_wide.parquet` (the 1/50 subsample, 62 MB, laptop only; full file `~/ptax_explore/sale_roll/sale_wide.parquet` on SOM,
  md5 not yet verified on the laptop), `output/designs/assessment_lag/a01_district_year.parquet`, `a01_levy_tracking.csv` (from `01`), `data/built/geo/iv_tract.parquet`,
  `data/external/tract_rel/tab20_tract20_tract10_natl.txt`.
- **Scripts:** `code/build/corelogic/som/m_sale_roll.sql`, `m_sale_roll_year.sql`, `m_sale_roll_wide.sql`, `m_sale_roll.sbatch` (SOM jobs 3913349 / 3913351 full, 3913350 / 3913352
  subsample); `code/designs/assessment_lag/02_repeat_sales_tracking.R` (`SAMPLE_WIDE=data/built/corelogic/sale_roll_s50/sale_wide.parquet Rscript …` writes `a02s_*`;
  without the variable it reads `sale_roll/sale_wide.parquet` and writes `a02_*`). 12 s on the subsample.
- **Check:** 207,124 pairs; beta 0.441 (0.009) overall, 0.387 (0.018) within district × t0 × t1; within-district cov share of the ratio 0.70; CA COD at +1 4.4.

## Open
- **Full-data run:** the laptop copy of `sale_wide.parquet` stopped at 2,995,568,640 of 3,110,268,609 bytes (kept as `sale_roll/sale_wide.parquet.partial`); the SOM host
  stopped resolving before it could be resumed. Resume with `rsync --partial --append -e ssh som:/home/jr2728/ptax_explore/sale_roll/sale_wide.parquet
  data/built/corelogic/sale_roll/sale_wide.parquet.partial`, compare `md5sum` with SOM, rename, run `Rscript code/designs/assessment_lag/02_repeat_sales_tracking.R`
  (writes `a02_*`), then replace the subsample numbers here with a new entry. Expected ~10m pairs.
- The 1–2-year slopes mix tracking with the reset after the first sale; a cleaner tracking measure restricts to pairs whose first sale was ≥ 2 rolls before t0 or to
  non-reset states. The revaluation-event design (county steps ≥ 5%) is the natural next step, now with parcel-level ratios before and after each revaluation.
- Pairs are consecutive within the sample, not within all deeds (an intervening distress or new-construction sale is skipped over).
