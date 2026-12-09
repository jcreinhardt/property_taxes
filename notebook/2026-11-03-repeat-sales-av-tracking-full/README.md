---
date: 2026-11-03
title: Repeat sales on the full data: AV tracking, post-sale resets and the within-district change in effective rates
question: How much of the variation in households' effective property tax rates is appraisal (assessments tracking prices badly), measured parcel by parcel with repeat sales on all 45m sales, and how do assessments reset after a sale?
status: current (supersedes 2026-11-02-repeat-sales-av-tracking, the 1/50 subsample)
code: property_taxes 60b9940 + uncommitted code/designs/assessment_lag/02, code/build/corelogic/som/m_sale_roll* (branch claude/tax-rate-appraisal-variation-3db049)
tags: assessment, repeat sales, tracking, sales chasing, acquisition value, effective rates, school districts, CoreLogic
---

Full-data rerun of [2026-11-02-repeat-sales-av-tracking](../2026-11-02-repeat-sales-av-tracking/README.md): 45,331,964 arm's-length
SFR/condo sales 2012–2024 joined to the rolls of tax years y−1..y+2 (37.7m with an assessor market value, 44.8m with a district),
**10,406,960 consecutive-sale pairs** (10.29m with a district, 8.65m with mv). The subsample's slopes, resets and covariance shares all
reproduce within a few hundredths; its **within-district variance shares were wrong by a factor of two** (small-cell bias, see below).

## Answer
**Tracking.** Between two consecutive sales of the same parcel the sale-year roll's assessed value moves **0.435 (SE 0.007)** log points per
log point of price change (R² 0.14); 0.396 within state × (t0, t1), **0.391 (0.009) within school district × (t0, t1)**. By years between
sales 0.25 (1–2), 0.48 (3–5), 0.53 (6+); within district 0.25 / 0.46 / 0.50. With the roll of the year *before* each sale (ofs −1) the slope
is 0.30 overall and **0.02 for 1–2-year gaps** (the pre-sale roll has not seen the earlier sale), 0.37 at 3–5 and 0.45 at 6+. The assessor's
market value, where delivered, tracks a little better: 0.47 (0.39 within district; 0.23 / 0.51 / 0.60 by gap) against 0.44 for AV on the
same pairs. So d log(AV/price) moves −0.57 per log point of price change: more than half of a price change lands in the ratio.

**By state** (slope, no FE / within district × year pair; states with ≥ 15k pairs): MO 0.16 / 0.12, NJ 0.16 / 0.13, MD 0.20 / 0.20, NY 0.21 / 0.22,
PA 0.22 / 0.17, KS 0.25 / 0.12, ME 0.26 / 0.19, IN 0.29 / 0.22, IL 0.30 / 0.29, CT 0.31 / 0.28, MA 0.33 / 0.20, OH 0.35 / 0.28, AL 0.35 / 0.32,
UT 0.35 / 0.14, TX 0.39 / 0.26, KY 0.41 / 0.40, MI 0.42 / 0.34, CA 0.43 / 0.57, FL 0.43 / 0.42, OR 0.45 / 0.45, MN 0.47 / 0.39, VA 0.48 / 0.46,
CO 0.49 / 0.39, GA 0.50 / 0.42, SC 0.50 / 0.46, NC 0.52 / 0.49, TN 0.52 / 0.48, NV 0.52 / 0.41, AR 0.56 / 0.55, AZ 0.56 / 0.44, WA 0.56 / 0.42,
LA 0.57 / 0.56, NE 0.64 / 0.61, DE 0.68 / 0.67, OK 0.75 / 0.80. The subsample's state slopes were within ±0.07 of these (DE 0.81 → 0.68 is the
one larger move; 22k pairs). Low slopes in the infrequently revaluing Northeast / Midwest, high where assessments reset at sale (CA, OK, KY)
or are annual. Within-district slopes are lower than the raw ones almost everywhere (revaluation timing is district-level), except CA and OK
where the reset is parcel-level.

**Reset after a sale** (median AV/price and COD at roll offsets −1, 0, +1, +2; share of sales within 5% of the modal ratio at +1):
CA 0.65, 0.70, **1.00, 1.02**; COD 30.9, 29.5, **4.4**, 4.2; 88% at the price. KY 0.80, 0.86, 1.00, 1.00; COD 24.9, 22.5, 6.8, 9.2; 84%.
OK 0.09 → 0.11; COD 25.0, 24.2, 11.7, 17.7; 59% (reset to 11% of price, then capped). SC 0.64, 0.71, 0.98, 0.99; COD 46.9, 43.4, 25.2, 24.2; 57%.
FL 0.60, 0.66, 0.83, 0.87; COD 25.5, 23.6, 13.5, 15.9 (just value less the cost-of-sale allowance, then the cap). GA 0.31 → 0.41, COD 24.5 → 13.8 → 21.5.
TX 0.79, 0.85, 0.95, 1.01; COD 23.1, 21.1, 17.1, 17.3 (partial sales chasing). NM 0.24 → 0.31, COD 39.8 → 25.9 and LA COD 27.8 → 18.8 (partial
resets not visible on the subsample). No reset: NY 0.54–0.63 with COD 63 → 59; PA 0.49–0.58, COD 52 → 49; AL COD 44 → 49 (rises); IL 43 → 36;
DE 51–53; MA 0.78 → 0.96 with COD 14.9 → 9.2 (annual revaluation catching up); NJ 0.76 → 0.88, COD 30 → 24; MI 0.39 → 0.49, COD 21.7 → 18.2
(the AV field is the SEV; the taxable value, not delivered, is what resets).
Modal ratio at +1 recovers the statutory fraction where mv is missing: CT 0.63 (statute 0.70, below it because the roll lags rising prices),
MA 0.89, ME 0.86, NH 0.94, RI 0.90, VT 0.94, DE 0.21; and matches AV/mv where delivered (MI 0.46 vs 0.50, OH 0.31 vs 0.35, IL 0.28 vs 0.33,
AZ 0.07 vs 0.10, CO 0.07, MO 0.16 vs 0.19, TN 0.22 vs 0.25, GA 0.39 vs 0.40, NM 0.31 vs 0.33, OR 0.63 vs 0.62, UT 0.55, WV 0.52 vs 0.60).
In NY (0.59 vs 0.78), PA (0.54 vs 1.00), MN (0.82 vs 0.94) and NV (0.26 vs 0.35) the delivered "market value" is itself stale.

**Within-district change in the effective rate.** Per pair, d log(bill/price) = d log(bill/AV) + d log(AV/price). SD of d log eff 0.545
overall, 0.522 within state × (t0, t1), **0.49 within district × (t0, t1)** (0.50 degrees-of-freedom corrected) — not the 0.36 of the subsample.
Covariance shares nominal / ratio: 0.28 / 0.72 overall, 0.29 / 0.71 within state-pair, **0.27 / 0.73 within district-pair** (R² of d log eff on
d log ratio 0.56 / 0.60 / 0.69; corr(d nominal, d ratio) −0.29 overall, −0.09 within district). Of var(d log(AV/price)) among pairs with a district,
**72% is idiosyncratic** (within district × (t0, t1), df-corrected over 552,673 cells; plug-in 68%) and 28% is the district's revaluation
timing; of var(d log eff) 85% is within (plug-in 80%). By gap the idiosyncratic share of the ratio change is 0.78 (1–2 years), 0.72 (3–5), 0.64 (6+).
In mv states the ratio part is appraisal, not caps: covariance share of d log(mv/price) 0.61 (0.63 within district), of d log(AV/mv) 0.07.
By state (df-corrected idiosyncratic share): SC 0.20, PA 0.49, NY 0.53, NJ 0.58, AZ 0.62, DE 0.63, UT 0.64, NM 0.65, MT 0.66, NH 0.75, CT 0.75,
CO 0.77, … MA 0.84, CA 0.84, IL 0.86, VT 0.86, MI 0.87, OH 0.90, GA 0.90, FL 0.92, TX 0.92, KY 0.93, AL 0.96, MS 0.96. Even in the cyclical
Northeast the household's ratio change is mostly its own, not its district's cycle; the subsample's 0.04–0.15 for ME, NH, RI, CT, NJ, VT, NY,
DE, MA was an artefact (see How).

**District dispersion of the tracking error** (SD of d log AV − d log price over pairs; 8,730 districts with ≥ 50 pairs): p10 / p25 / p50 / p75 / p90
= 0.31 / 0.37 / **0.46** / 0.55 / 0.65; after removing district × (t0, t1) means 0.24 / 0.30 / 0.37 / 0.45 / 0.54. Correlation with the district COD of
`01`: 0.49 (2019), 0.30 (pooled); with the pooled within-district SD of log(AV/price) 0.56. District slopes: median 0.33 (p10 0.07, p90 0.63),
uncorrelated with the COD (−0.19). State medians of the district SD: SC 1.23, AL 0.62, CA 0.58, GA 0.57, AR 0.57, TX 0.56, MT 0.56, KY 0.55,
OK 0.55, FL 0.55, TN 0.54 … WA 0.41, IL 0.38, MI 0.38, NJ 0.37, AZ 0.36, NH 0.33, MA 0.32, RI 0.30, CT 0.28.

**What changed from the subsample.** Slopes, resets, covariance shares and the district SD quantiles are the same to ±0.03. The within-district
*variance shares* double: the subsample had 207k pairs in 105k district × (t0, t1) cells (two pairs per cell), and demeaning a cell of n pairs keeps
only (n − 1)/n of its within variance, so its plug-in shares (0.35 of the ratio change, 0.43 of the rate change idiosyncratic) were half the truth.
The df-corrected shares on the subsample are 0.71 and 0.88, the full data's 0.72 and 0.85. The conclusion flips from "the household's ratio change
is its district's revaluation cycle" to "it is mostly the parcel's own appraisal error". Nothing else moved.

What this does not show: non-sellers (everything is conditional on two sales, and sales-chasing states reset at the first sale, which the 1–2-year
slopes pick up); the ratio uses the sale-year roll, which precedes the sale by up to a year, so part of the "error" is within-year price growth.

![beta by state](a02_beta_by_state.png)
![reset profiles](a02_reset_profiles.png)

## How
- **Outline:** SOM `m_sale_roll.sql` (every sale of `hedonic/sales_attr.parquet` joined to `cl.tax` of tax years y−1..y+2) → `m_sale_roll_wide.sql` (one
  row per sale with the four offsets; pic 10/11, no new construction, no distress, price 10k–20m; 51.1m sales, 3.1 GB, md5 a8c2a116…; laptop copy
  completed 2026-11-03 by `rsync --append`) → laptop: tract → district as in `01` → trim → reset table by state × offset → consecutive sample
  sales per clip → pairs → fixest / data.table. 3.7 min, ≤ 12 GB RAM.
- **Choices:** as in the subsample entry: av, bill > 0 at ofs 0, AV/price 0.01–5, eff 0.05–10%, log(AV/price) trimmed at state × year 1/99
  percentiles (each offset's ratio at state × year × offset 1/99 for the reset table). Pairs = consecutive sample sales of a clip (one sale per
  clip-year), gap ≥ 1; pre-sale valuation = roll of the sale year (ofs 0), robustness ofs −1. COD = mean |r − median| / median × 100; clean
  fraction = median AV/price at +1 rounded to 2 decimals. SE clustered by district. FE district × t0 × t1. District dispersion needs ≥ 50 pairs.
  **Within shares** reported both plug-in (SSW / N) and df-corrected (SSW / (N − G), G = number of district × (t0, t1) cells); quote the corrected one.
- **Memory:** the laptop disk has ~1 GB free, so DuckDB must not spill: the sale table is a view over the parquet, the long ratio table is one
  compact table (FLOAT, 180m rows) with the quantile / median passes run state by state, the pair window runs only over parcels with ≥ 2 sales,
  and the unpivot is a UNION ALL of four scans (a LATERAL join materialises its whole left input). Memory limit 12 GB, 6 threads.
- **Inputs:** `data/built/corelogic/sale_roll/sale_wide.parquet`, `output/designs/assessment_lag/a01_district_year.parquet`, `a01_levy_tracking.csv`
  (from `01`), `data/built/geo/iv_tract.parquet`, `data/external/tract_rel/tab20_tract20_tract10_natl.txt`.
- **Scripts:** `code/build/corelogic/som/m_sale_roll.sql`, `m_sale_roll_year.sql`, `m_sale_roll_wide.sql`, `m_sale_roll.sbatch` (SOM jobs 3913349 / 3913351);
  `code/designs/assessment_lag/02_repeat_sales_tracking.R` (`Rscript code/designs/assessment_lag/02_repeat_sales_tracking.R` → `a02_*`;
  `SAMPLE_WIDE=data/built/corelogic/sale_roll_s50/sale_wide.parquet` → `a02s_*`, 12 s). Outputs: `a02_reset_by_state.csv`, `a02_reset_by_state_year.csv`,
  `a02_tracking_beta.csv`, `a02_tracking_beta_by_state.csv`, `a02_decomposition.csv`, `a02_decomposition_by_state.csv`, `a02_district_tracking_sd.csv`,
  `a02_district_tracking_summary.csv`, `a02_state_table.csv`, `a02_beta_by_state.png`, `a02_reset_profiles.png`.
- **Check:** 10,406,960 pairs; beta 0.435 (0.007) overall, 0.391 (0.009) within district × t0 × t1; within-district cov share of the ratio 0.73;
  df-corrected idiosyncratic share of d log(AV/price) 0.72 over 552,673 cells; CA COD at +1 4.4; 8,730 districts with ≥ 50 pairs, median SD 0.457.

## Open
- The 1–2-year slopes mix tracking with the reset after the first sale; a cleaner tracking measure restricts to pairs whose first sale was ≥ 2 rolls
  before t0 or to non-reset states. The revaluation-event design (county steps ≥ 5%) is the natural next step, now with parcel-level ratios before
  and after each revaluation.
- Pairs are consecutive within the sample, not within all deeds (an intervening distress or new-construction sale is skipped over).
- SC's district SD of 1.23 (point-of-sale reassessment with the 15% cap) and AL's rising COD after a sale deserve a look before either state is used.
