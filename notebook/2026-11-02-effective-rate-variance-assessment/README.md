---
date: 2026-11-02
title: How much of the variation in effective property tax rates is assessment rather than nominal rates?
question: Can variation in effective tax rates caused by appraisals tracking the market badly be measured and used, with school districts as the jurisdiction?
status: current
code: property_taxes 60b9940 + uncommitted code/designs/assessment_lag (branch claude/tax-rate-appraisal-variation-3db049)
tags: assessment, effective rates, variance decomposition, levy limits, school districts, CoreLogic
---

## Answer
Identity on 48.5m arm's-length SFR/condo sales 2012–2024 joined to the same-year roll: log(bill/price) = log(bill/AV) + log(AV/price),
"nominal rate" + "assessment ratio". Sale-weighted, the SD of the log effective rate is 0.69. Where that variance sits and what carries it
(covariance shares of the two parts, summing to 1 at each level):

| level | share of var | SD | nominal rate | assessment ratio | of which appraisal (mv/price) / caps (AV/mv), mv states |
|---|---|---|---|---|---|
| year | 4% | 0.13 | 0.33 | 0.67 | 0.56 / 0.06 |
| state within year | 39% | 0.44 | 0.37 | 0.63 | 0.06 / 0.70 (statutory fractions) |
| district within state-year | 14% | 0.26 | **0.71** | 0.29 | 0.18 / 0.10 |
| tract within district-year | 5% | 0.15 | 0.50 | 0.50 | 0.44 / 0.03 |
| within tract | 38% | 0.43 | 0.27 | **0.73** | **0.62** / 0.07 |

- **Between districts within a state, effective-rate differences are mostly nominal rates** (71%); the assessment ratio carries 29%.
- **Within districts, they are mostly assessment** (73% within tract, 50% between tracts), and in states that deliver the assessor's market
  value this is genuine appraisal error (62%), not caps or exemptions (7%). Within-tract SD of log(AV/price) is 0.38 among sold homes.
- **Districts differ a lot in appraisal quality.** 2019, districts with ≥ 30 sales: COD (IAAO coefficient of dispersion of AV/price) quartiles
  18.7 / 25.0 / 32.1 (p10 14.4, p90 39.0; IAAO standard ≤ 15 for residential); median within-district SD of log(AV/price) 0.40 vs 0.17 for log(bill/AV).
  State medians run from MA 13.5, RI 15, NH 17, CT 17, AZ 18, WA 19, NJ 19 to PA 30, IN 30, OK 32, MO 34, WV 38, MS 39, AL 51.
  Regressivity everywhere: median PRD 1.048, median slope of log ratio on log price −0.16.
- **Changes in district mean effective rates are not explained by changes in assessment ratios, because nominal rates offset them.**
  Across districts (≥ 50 sales in both years), 2013→2019: SD of Δ log eff 0.21; covariance shares nominal 0.68 / ratio 0.32, but the R² of
  Δ log eff on Δ log ratio is only 0.04 and corr(Δ nominal, Δ ratio) = −0.81 (within state: 0.62 / 0.38, R² 0.13, corr −0.60).
  2019→2023: 0.56 / 0.44, R² 0.19, corr −0.53. Year-to-year means: 0.59 / 0.41, R² 0.18. In mv states the appraisal part carries 0.35–0.49 and caps ≈ 0.
- **Levy offset: when the roll rises the nominal rate falls almost one for one.** Δ log(bill/AV) on Δ log(AV per parcel), district panel,
  state × year FE: −0.86 (0.02), within R² 0.51; long differences −0.72 to −0.85. By state: MI, SC, WI, VT ≈ −1.0; NJ −0.93; OH −0.83; PA, MA −0.80;
  NY −0.78; IL −0.41; IN −0.37; TX, FL −0.18; CA −0.12; OR, WV −0.09; LA, OK 0. The district's mean effective rate does not move with its roll (+0.04).
  So district-level appraisal lag changes who pays within the district, not how much the district pays on average, except in the fixed-rate states.
- **Tracking of prices by the roll is slow but hard to measure at this level.** Δ log(AV per parcel) on the district hedonic index: 0.03/0.05/0.05/0.03
  at lags 0–3 (yearly); long differences 0.07 (2013–18) to 0.19 (2013–23). The sales-based district mean log(AV/price) falls −0.17 to −0.22 per
  unit of Δ hedonic index and mean log(bill/price) −0.21 to −0.31. Both are attenuated by noise in the district index (≥ 50–100 sales a year), so
  they bound tracking rather than estimate it; a parcel-level repeat-sales design is needed.
- **Revaluations are discrete.** Of 31,330 county-years, 25% change roll AV per parcel by < 1%, 40% by 1–5%, 27% by 5–15%, 7% by ≥ 15%.

What this does not show: anything about non-sellers (the ratio is observed only at sale, and AV predates the sale by up to a year, so part of
the within-district dispersion is within-year price growth and sale-price noise); the within-district *change* in a household's ratio.

**Additions, same day (ZIP level, timing, assessing unit; `a01_variance_levels_zip.csv`, `a01_timing.csv`, `a01_assessing_unit.csv`).**
- ZIP level: cells = tract × ZIP. ZIP within state carries 15.7% of the variance (nominal 0.68 / ratio 0.32), about the same as
  district within state (14.0%); ZIP within county 5.9% (0.73 / 0.27); ZIP within district 3.0% (0.52 / 0.48); county within state
  10.2% (0.65 / 0.35); district within county 3.9% (0.88 / 0.12); tract within ZIP 3–4% (≈ 0.5 / 0.5); within tract 37% (0.27 / 0.73).
  So the *level* of the assessment ratio differs between areas of the same district only a little (ZIP + tract ≈ 3% of total variance,
  SD ≈ 0.08 log points); the appraisal variance is idiosyncratic within tracts (≈ 27% of the total). Differences between assessors
  show up as dispersion (COD 19–32 across districts), not as area means.
- Timing (district panel, state × year FE, lead / same year / lag): Δ log(bill/AV) on Δ log(AV/parcel) 0.01 / −0.84 / 0.00; Δ log(AV/parcel)
  on Δ log(bill/AV) −0.12 / −0.66 / −0.11. The offset is a same-year link from the roll to the rate; the roll's response to last year's
  rate change is a tenth of that, so feedback from tax hikes to assessed values is small but not zero.
- Assessing unit (county-years with ≥ 10 tracts of ≥ 100 parcels, tract step = |Δ log AV/parcel| > 5%): 47% of 12,259 county-years have
  no stepping tract, 20% all tracts step (county-wide revaluation), 33% some. PA 92% none; NJ 81% none / 18% some; NY 69 / 28; WI 60 / 36;
  OH 68 none / 20 all; WA 51% all, GA and TX 43% all; CA 70% some (turnover-driven under Prop 13, not revaluation). The data do not say
  who assesses; county-wide steps point to county assessment, partial steps to towns / municipalities or annual market tracking.

![variance by level](a01_variance_levels.png)

## How
- **Outline:** `kpanel/sales_YYYY.parquet` (SOM k_panel: arm's-length sales joined to the same tax year's roll: price, bill, AV, assessor mv, tract)
  → tract → school district (`geo/iv_tract.parquet`; 2020-vintage tracts from 2021 rolls via the largest-overlap 2010 tract in
  `external/tract_rel`) → tract-year sufficient statistics → nested ANOVA; district-year IAAO metrics; district roll panel from
  `kpanel/roll_tract_YYYY` with `price_indices_district_year` (hedonic) → fixest.
- **Choices:** SFR/condo (pic 10, 11), no new construction, price > 10k, bill and AV > 0, eff 0.05–10%, AV/price 0.01–5, log(AV/price) trimmed at the
  state-year 1/99 percentiles. Sale-weighted decomposition (each sale one observation). Covariance shares cov(log eff, part)/var(log eff).
  COD = mean |ratio − median| / median; PRD = mean ratio / (ΣAV/Σprice); PRB slope = regr_slope(log ratio, log price). Changes: districts with
  ≥ 50 sales in both years, unweighted. Roll panel: residential parcels (pic 10/11/21/22), district-years with ≥ 200 parcels and |Δ log parcels| < 0.1;
  tracking regressions need ≥ 50 (yearly) / 100 (long differences) index sales; SE clustered by district. Upstate NY is missing from the 2019 roll
  (data notes §4.7, `ny_zip.sql`), so 2018 is the alternative pre-COVID end point.
- **Inputs:** `data/built/corelogic/kpanel/{sales,roll_tract}_2012..2024.parquet` (SOM `code/build/corelogic/som/k_panel.sbatch`),
  `data/built/corelogic/price_indices/price_indices_district_year.parquet` (SOM `l_price_indices.sbatch`, 2026-10-31), `data/built/geo/iv_tract.parquet`
  (`code/build/geo/05_iv_tract_data.R`), `data/external/tract_rel/tab20_tract20_tract10_natl.txt`. All gitignored, laptop only.
- **Scripts:** `code/designs/assessment_lag/01_ratio_variance_decomposition.R` → `output/designs/assessment_lag/a01_*` (variance_levels, changes,
  district_year.parquet, state_year, levy_tracking, levy_tracking_longdiff, revaluation_steps, variance_levels_zip, timing, assessing_unit, two figures). ~20 s on the laptop.
- **Check:** 48,470,377 sales (40,285,905 with mv); total SD of log eff 0.694, within-tract share 0.384, within-tract ratio covariance share 0.73;
  levy offset −0.857 (0.022) on 103,382 district-years; 2019 COD median 25.0.

## Open
- Pin the tracking elasticity with a parcel-level repeat-sales design: pull sales joined to the roll at both sale dates (needs a cluster query:
  `sales_attr.parquet` on SOM has clip and price, the roll gives AV by year), then Δ log AV vs Δ log price by district and by time since the last revaluation.
- Revaluation-event design: detect revaluation years per county (the ≥ 5% steps above), event-study of within-district effective-rate dispersion
  and of who gains, using cumulative price growth since the last revaluation as the size of the shock.
- Separate assessment-cap states (CA, FL, MI, OR, AZ, TX homestead) where AV/mv is the channel; the decomposition above pools them.
- The variation usable for identification is within-district: appraisal error that differs by tract and by home, times the levy offset.
  Its exogeneity to household outcomes is the question (appraisal error correlates with price level, PRB −0.16, and with neighbourhood).
