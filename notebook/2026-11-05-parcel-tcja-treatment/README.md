---
date: 2026-11-05
title: Parcel-level TCJA deduction treatment on the 2017 border roll (household draws, ZIP factor, bill rank) and the noise in its border jump
question: For every owner-occupied home near a state line, how much did the TCJA raise its after-deduction effective property tax rate (2018 vs 2017 law, 2017 incomes and bills), and how much of the treatment's jump at a boundary point is measurement error?
status: current
code: property_taxes, branch claude/tax-rate-appraisal-variation-3db049 (committed and merged into main 2026-12-01)
tags: SALT, TCJA, treatment, parcel, border, measurement error, reliability, TAXSIM, SOI, ACS, Bouchet
---

Companions: `2026-11-04-after-deduction-effective-rates` (same object on a national sale sample),
`2026-11-05-itemisation-soi-benchmark` (SOI checks of the current version), `2026-11-05-border-point-year-rds` and
`2026-11-06-border-salt-exposure-splits` (the point RDs and the designs that use the treatment).

## Answer
**Current version: bill-rank itemisation with the cap.** In each ZIP the owner parcels with the largest 2017 bills itemise,
up to the ZIP's SOI share of owners deducting real estate tax (2017 and 2018 shares separately). Each gets the income at the
same rank, a federal marginal rate from TAXSIM, and under 2018 law only the part of its bill that still fits under $10k after
state income tax. Treatment = effective rate x (saving per dollar of bill under 2017 law - under 2018 law), in pp of market
value. On 26.0m owner-occupied SFR and condo parcels within 35 mi of a state line (13,858 ZIPs):

| | 2017 law | 2018 law |
|---|---|---|
| parcels itemising | 54.0% | 20.6% |
| itemisers' share of all owner bills | 82% | 46% |
| itemisers' mean marginal rate | 0.222 | 0.240 |
| deductible share of an itemiser's bill | 1 | mean 0.41; none for 33% (state income tax alone ≥ $10k), all for 21% |
| saving per dollar of bill, parcel mean / bill-weighted | 0.120 / 0.200 | 0.017 / 0.026 |

With market value option 3 the treatment averages +0.22 pp (median +0.06) on a mean effective rate of 1.76%: NJ +0.42,
CT +0.35, IL +0.32, PA +0.25, NH +0.20, MA +0.19, MD +0.15, VA +0.14, TX +0.13, FL +0.08, TN +0.04. NY's +1.14 is an
artefact of option 3 (see below).

**The noise in the border jump decided between three versions.** T_b is the jump of the parcel treatment at a boundary
point (high-rate minus low-rate side, local linear, IK bandwidth, sign half of the parcels). Reliability is the share of the
spread of T_b across points that is not sampling noise, 1 - mean(se^2) / Var(T_b), at the point's own bandwidth / 3x it:

| version | T1: 2017 sale price | T2: indexed last sale | T3: AV / assessment fraction |
|---|---|---|---|
| household draws, county-calibrated (2026-11-04) | 0.26 / 0.38 | 0.66 / 0.76 | 0.94 / 0.98 |
| ZIP factor, dollar-weighted (2026-11-05) | 0.60 / 0.80 | 0.77 / 0.91 | 0.99 / 1.00 |
| bill rank with the cap (current) | 0.50 / 0.63 | 0.63 / 0.77 | 0.96 / 0.99 |
| current: points; median T_b, pp (p10 to p90), 1x | 2,510; 0.020 (-0.13 to 0.23) | 2,667; 0.019 (-0.18 to 0.26) | 3,573; 0.010 (-0.07 to 0.11) |

- **Most of the noise is the point RD, not the imputation.** T1 rests on the few 2017 sales near a point; T3 uses every
  owner parcel. Wider bandwidths remove much of the rest. The bill rank is noisier than the ZIP factor because the saving
  now varies from parcel to parcel inside a window (itemiser or not, capped or not).
- **Income imputation matters little for the jump.** On 2017 border sales the high side's prices are 3.5% lower while its
  effective rates are 0.35 log points higher (correlation of the two gaps across 90 pairs -0.06), so T_b is driven by the rate
  gap and each side's state income tax law.
- **Why the first two versions went.** Household draws (one ACS owner per parcel, TAXSIM decides itemisation): 43% itemise
  under 2017 law, 11% under 2018, saving 8.5% and 1.0% of bills. But itemisers hold most property-tax dollars (SOI TY2017:
  $5,621 per return deducting real estate tax vs an average ACS owner bill of $2,540), so averaging over owners understated
  the saving. The dollar-weighted ZIP factor fixed the level (F 0.13 in 2017 and 0.059 in 2018 on average over owners,
  against 0.11 and 0.048 for share x marginal rate), but it is one number per ZIP and applies the bracket rate to the whole
  bill under the cap. The bill rank puts the deduction on the big bills and handles the cap.
- **T3 is precise but wrong in New York:** assessment fractions differ across NY towns, so NY's mean option-3 effective rate is
  5.1-5.9% (first and final run) against 1.9% on 2017 sales. No reliability number can detect that.
- **Reliability is model-based:** it uses each point's robust standard error, the sampling error around the point's own
  expected jump at that bandwidth, not a comparison with a true value.

## How
- **Outline:** Bouchet `salt_base17.sql` (2017 border roll) -> `salt_parcels17.R` (owner parcels, three market values, one
  ACS owner each, TAXSIM-grid savings) -> `salt_zip17.sql` (situs ZIP, ZIP factor) -> `salt_billrank17.R` (current treatment)
  -> point RDs on the sign half (`designs/border_parcel/10_point_year_rd.R`, treatment outcomes only) -> reliability by version.
- **Choices:**
  - Parcels: SFR and condo on the 2017 roll within 35 mi of a state line (user, 2026-11-04), with a boundary point, bill > 0
    and AV > 0 (37.1m). B = 2017 bill.
  - Owner-occupied = homestead flag OR owner code 'O' (user, 2026-11-05): 70.7% of parcels. The earlier rule (the flag alone in
    counties with any flagged parcel) counted 0.58 of ACS owners there. Other parcels get no treatment (landlords deduct on Schedule E).
  - Market values, all three kept (user, 2026-11-04: "so that we can choose"): MV1 2017 arm's-length price (4.4% of parcels);
    MV2 last arm's-length sale before 2017 x FHFA tract HPI (36.4%; none in CT); MV3 AV / f, f = the assessment cell's median
    AV / assessor market value (>= 30 parcels), else county, else median AV / 2017 price of cell, county, state (100%).
  - x_L = SOI N18500 (TY L) / ACS 2013-17 owner units of the ZCTA, capped at 1; the 2018 share is as observed, behaviour
    included (user's choice, 2026-11-05).
  - Rank by bill within the 2017 situs ZIP, ties at random (seed 20261105); highest bill gets highest owner income. Within ZIP
    rather than tract was the assistant's recommendation; the user did not rule on it.
  - Income: the ZIP's PUMA ACS 2017 owners, by income rank among all households of the PUMA (user agreed), mapped onto the
    county's TY2017 SOI AGI distribution, linear within bins, Pareto above $200k with alpha = m / (m - 200k) from the top bin mean.
  - State income tax from the TAXSIM state grid (2017 law); marginal rate from the federal grid, trilinear in AGI, SALT = state
    income tax + B and the ZIP's mean mortgage interest per itemiser (A19300 / N04470, TY2017). Incomes at 2017 levels under both laws.
  - 2018 deductible share c18 = min(1, max(0, $10k - state income tax) / B), the user's "option (b)" (2026-11-05); no sales tax
    (user, 2026-11-03 and 2026-11-05). Treatment db_k = eff_k (I17 m17 - I18 m18 c18), eff_k = 100 B / MV_k.
  - Household-draw version: one ACS owner per parcel by MV3 rank in the PUMA; a county constant on state income tax and
    mortgage interest set so owner itemisation matches SOI itemisers / returns / ACS owner share (median 1.34, p10-p90
    0.93-2.30; 24% of counties miss by more than 2 points). Its and the ZIP factor's reliabilities use the old owner rule.
  - T_b on the sign half of the parcels (md5 parity), outcomes on the other half, so 2017 noise does not enter both.
- **Inputs:** Bouchet `corelogic.db`, read-only, via `salt_base17.sql` (job 32051560) on the border_parcel 35-mi roll pulls
  (scratch `border_parcel/roll_{2016,2017}.parquet`) and `units_corelogic_points.parquet`. Uploaded to `~/ptax_explore/salt17/in/`:
  `salt_{fed,state}_grid.parquet` (`11`), `acs17_owners_ranked.parquet`, `soi17_county_cdf.parquet` (`12`),
  `zip_deduction_factor.parquet` (`13`), tract-PUMA 2010, SOI `17incyallagi.csv`, and two files made by one-line DuckDB
  commands with no script: `fhfa_tract_hpi.parquet` (from `data/external/fhfa/hpi_at_tract.csv`) and `acs17_puma_ownshare.csv`
  (ACS 2017 owner share of household heads by PUMA). Final chain 2026-11-05: jobs 32208991 (`salt_parcels17`, 10.6 min),
  32208994 (`salt_zip17`), 32208997 (`salt_billrank17`, 2.5 min), 32209003 (point RDs). Per-parcel files exist only in
  Bouchet scratch `/nfs/roberts/scratch/pi_csl53/jr2728/salt17/`; `billrank_{zip,state}.csv` copied to `data/built/exposure/`
  (gitignored). `output/build/exposure/salt17/*.csv` are from the first run (2026-11-04, old owner rule).
- **Scripts:** `code/build/exposure/11_salt_grids.R`, `12_salt_acs_soi.R`, `13_zip_deduction_factor.R`, `bouchet/salt_base17.sql`,
  `salt_parcels17.R`, `salt_zip17.sql`, `salt_billrank17.R` (each with an `.sbatch`). The reliability tables
  `output/designs/border_parcel/pointyear/J_treatment_reliability.csv` and `J_treatment_reliability_billrank_hsoc.csv` (current)
  were made by a scratch script that is not in `code/`.
- **Check:** `billrank_state.csv`, row ALL: 26,004,473 parcels, I17 0.540, I18 0.206, c18 0.409, bill-weighted saving
  0.200 / 0.026; reliability of T3 at the own bandwidth 0.963.

## Open
- Which market value the designs should use is not settled (T2 was suggested for the point regressions; T3 is most precise
  but wrong in NY).
- A split-half check of the reliability (two random halves of the sign half, Spearman-Brown) was proposed, not run;
  cross-fitting instead of the half split likewise.
- Without sales tax, 2018 deductibility is overstated in states without an income tax (see the SOI benchmark entry).
