---
date: 2026-11-05
title: Point × year border RDs with their own bandwidths: the effective-rate gap steps down in 2018, on levy-driven lines; other outcomes flat
question: With a separate border RD at every signed boundary point, year and outcome (10,000 nearest units per side within 50 km), what does the average high-minus-low discontinuity look like over time, relative to 2017, for all outcomes, and separately where both states' local governments set levies rather than rates?
status: current
code: property_taxes, branch claude/tax-rate-appraisal-variation-3db049 (committed and merged into main 2026-12-01)
tags: border, RD, parcel, point-wise, event study, levy, bills, roll, HMDA, Altos, Data Axle, ACS, F-33, SOI
---

Design note: `text/notes/border_parcel_rd_design.md`; estimand: `text/notes/border_estimand.md`. The earlier point-wise design with
one fixed bandwidth per outcome and density weights is `2026-11-03-border-parcel-event-studies`; this one gives each point, year
and outcome its own bandwidth and weights points equally. The TCJA-exposure splits on the same fits are in
`2026-11-06-border-salt-exposure-splits`.

## Answer
**Main outcomes.** Uniform mean over boundary points of (discontinuity in year t − the point's 2017 discontinuity), high-rate
minus low-rate side. Outcomes come from the estimation half of the parcels, side signs from the other half. SE clustered by
state pair. `sale` and `turnover` are within-parcel changes since 2017, in pp.

| outcome | 2017 level | 2012 | 2014 | 2016 | 2018 | 2020 | 2022 | 2024 |
|---|---|---|---|---|---|---|---|---|
| effective rate at sale, pp | 0.310 | −0.034 (0.044) | −0.019 (0.031) | −0.003 (0.022) | **−0.045 (0.022)** | −0.043 (0.023) | **−0.103 (0.026)** | **−0.116 (0.030)** |
| log effective rate | 0.249 | −0.028 (0.032) | −0.019 (0.024) | −0.008 (0.019) | **−0.043 (0.019)** | −0.029 (0.018) | **−0.048 (0.018)** | −0.037 (0.023) |
| log bill (t−1) of sold homes | 0.235 | −0.051 (0.071) | **−0.095 (0.039)** | −0.016 (0.029) | **−0.068 (0.023)** | **−0.084 (0.029)** | **−0.078 (0.024)** | −0.076 (0.038) |
| log sale price | −0.056 | −0.009 (0.026) | +0.015 (0.023) | +0.007 (0.017) | +0.002 (0.021) | −0.012 (0.019) | +0.004 (0.021) | −0.023 (0.028) |
| assessment ratio AV / price | 0.033 | −0.026 (0.029) | −0.017 (0.015) | −0.018 (0.010) | −0.010 (0.009) | −0.007 (0.011) | **−0.029 (0.013)** | −0.023 (0.014) |
| sale, pp | | | +0.2 (0.1) | −0.1 (0.1) | −0.1 (0.1) | +0.1 (0.1) | +0.2 (0.1) | +0.1 (0.2) |
| turnover, pp | | | 0.0 (0.2) | −0.3 (0.2) | **−0.3 (0.1)** | 0.0 (0.2) | +0.2 (0.2) | +0.1 (0.2) |

Effective rate: 1,666 (2012) to 3,084 (2017) points in 78 state pairs.

- **The effective-rate gap is flat before 2017 and steps down in 2018.** It falls 0.045 pp in 2018 and 0.12 pp by 2024, about
  37% of the 2017 gap. In logs it is one step of about −0.04 (15% of the 0.25 log-point gap) that does not grow afterwards.
  Levels: 0.25-0.33 pp through 2017, 0.20 pp by 2024; logs 0.19-0.25 through 2017, 0.20-0.23 after.
- **On sold homes the step runs through bills**, which fall 7% relative to the low side in 2018 and stay 3-8% lower. Prices do
  not move. The 2014 bill value (−0.095) is the one pre-period outlier.
- **Smaller than the density-weighted version** (−0.32 pp by 2024 on a 0.73 pp gap in `2026-11-03`), because dense Northeast
  lines have bigger gaps and weigh less here.
- **The TCJA's own mechanical effect is tiny.** The after-deduction rate at the law in force (`effnet`) and with 2017 law kept
  (`effnet_cf`) track the gross rate: −0.037 vs −0.037 (2018), −0.099 vs −0.098 (2022), −0.108 vs −0.112 (2024). The deduction
  change moved the after-deduction gap by at most 0.006 pp.
- **Nominal rate on market value:** the mean is driven by a few extreme points (SE ~1 pp). The median over points is 0 before 2017
  and −0.07, −0.11, −0.19 pp in 2022-24 (497-1,021 points, 40 pairs).
- **Why the half split matters.** With side signs and outcomes on the same parcels (first run, `pointyear_allhalves/`), 2017 noise
  makes an inverted V: 2016 −0.024 and 2018 −0.062 vs −0.003 and −0.045 on the half split, and 2012-14 at −0.05 to −0.08. That is
  about 0.02 pp, a third of the 2018 step.

**Levy- vs rate-driven states.** States are classified by their levy offset: the slope of d log(bill/AV) on d log(AV per parcel)
across district-years, from `designs/assessment_lag/01`. A state is levy-driven at ≤ −0.7 (28 states) and rate-driven at ≥ −0.3
(MS, TX, FL, CA, WV, OR, LA, OK); the rest are unassigned. Change of the effective-rate gap since 2017, in pp:

| both sides | points (pairs) | 2017 gap | 2013 | 2016 | 2018 | 2020 | 2022 | 2024 |
|---|---|---|---|---|---|---|---|---|
| levy-driven | 1,249 (29) | 0.39 | −0.10 (0.06) | −0.05 (0.03) | **−0.08 (0.02)** | **−0.10 (0.03)** | **−0.18 (0.04)** | **−0.21 (0.05)** |
| rate-driven | 154 (4: CA-OR, LA-MS, LA-TX, OK-TX) | 0.38 | +0.02 (0.13) | 0.00 (0.09) | −0.05 (0.09) | −0.08 (0.11) | −0.22 (0.14) | −0.08 (0.05) |
| mixed | 325 (11) | 0.27 | +0.15 (0.06) | +0.08 (0.03) | 0.00 (0.04) | −0.02 (0.05) | −0.06 (0.04) | +0.01 (0.04) |

The narrowing sits on levy-driven lines: −0.21 pp by 2024, more than half of their 2017 gap. In logs it is −0.04 to −0.09,
significant from 2019. Bills of sold homes fall about 6% there from 2020 (individual years mostly within 2 SE) and prices do not
move. There is a mild pre-trend (−0.03 to −0.05 in 2015-16), so part of the decline may be the pre-2017 rise reversing.
Rate-driven lines are only four pairs, and their year-to-year swings are ±0.2. Mixed lines are flat after 2017 after a positive pre-period.

**Other outcomes, all points (no break unless stated):**
- **Sale-year bill.** The effective rate on the sale-year bill falls −0.047 (0.018) in 2018 to −0.108 (0.029) in 2024, with all
  7 post years significant and 2012-16 flat. Log AV (t−1) is −0.04 to −0.07 after 2017, but it was −0.05 to −0.11 before.
- **Other sale outcomes.** Assessor MV / price, the exemption residual, the homestead share and the characteristics of sold homes
  are flat. The repeat-sales index is −0.03 to −0.10 (2021 −0.100, SE 0.044) on a noisy pre-period (±0.11).
- **Yearly roll, all balanced parcels.** Unlike sold homes' bills, the within-parcel change in log bill since 2017 does not step
  down: −0.002 (0.006) in 2018, −0.015 (0.007) in 2020, −0.021 (0.011) in 2021 and 0.000 (0.014) in 2024. Within-parcel log
  AV is flat, and log assessor MV is +0.084 (0.042) by 2024. The roll covers the balanced panel only, so states with roll gaps
  drop out.
- **HMDA buyers** (income, loan, Black, Asian, Hispanic share): flat. Income −0.03 in 2019-22, not significant.
- **Altos log asking rent, median over points:** the 2017 gap is −0.04, and the change stays within ±0.025, with no post-2017 year significant.
- **Data Axle household turnover**, within address (3,206-3,258 points): within ±0.3 pp, and only 2018 significant (+0.2).
- **ACS tracts as point units** (floor 10 per side, about 2,100 points): nothing moves. The BA share is −0.006 (3 of 6 post years
  significant), and home values have a pre-trend.
- **SOI ZIPs as point units** (about 2,190 points): the itemiser-share gap is +0.009-0.010 in every post year, but +0.005-0.007
  before too, so a trend. Returns are flat.
- **School districts as point units** (floor 5 per side, user's choice; 434-623 points). Property tax per pupil averages −0.044
  after 2017 (2019 −0.075, SE 0.038; 2023 −0.060, SE 0.041). Local revenue per pupil drifts up to +0.12 in 2023 (SE 0.08), with
  only 2020 significant (+0.094, SE 0.035). The FRL share is −0.022 (SE 0.009) in 2018.
- **Cross-border neighbour pairs** (1,635 touching district pairs, 3,150 tract pairs; high minus low value, 2017 subtracted).
  District property tax per pupil is −0.003 to −0.016 (n.s.) and local revenue +0.01 to +0.03 (2020 +0.030, SE 0.014). State
  revenue (5 of 5) and tract home values (4 of 4) have significant pre-period years, and nothing breaks after 2017.

![Main outcomes](A_event_studies_uniform.png)
![By levy type](F_event_studies_by_levy_type.png)

## How
- **Outline:** Bouchet pull (`2026-11-03` entry) → `00` (md5 half split; side and D_b from half 0) → `10_point_year_rd.R`
  per signed point × year × outcome → `pointyear_rd*.csv` → `11` (A: event studies) and `11b` (levy split). Other sources run
  on the laptop: `10b` for Altos, Data Axle and the area units of `01b`, and `12_neighbour_pairs.R`. The all-points series for those
  are `11d`'s `*_discontinuity_over_time` files.
- **Choices:**
  - **Window:** up to 10,000 nearest units per side within 50 km of the point, in the plane of arc position × perpendicular
    distance, same state pair and line piece (user: "50km and 10000 intersected"). Sale-event windows are redrawn each year.
  - **Estimator:** local linear fit, triangular kernel, closed-form Imbens-Kalyanaraman (2012) bandwidth per point × year ×
    outcome (accepted by the user), capped at the window radius, HC1 SE. rdrobust (mserd) on a random 0.3% of fits (`est_rdr`)
    for validation; the comparison was not tabulated in the session.
  - **Floors:** ≥ 50 units per side for parcels, 10 for tracts and ZIPs, and 5 for districts (user: "Floor of 5").
  - **Halves and signs:** parcel outcomes on the estimation half (md5 parity 1), side signs on half 0. Area units, Altos and Data
    Axle use the same point signs.
  - **Aggregation:** uniform mean over points of δ_bt − δ_b,2017, over points with both years; SE clustered by state pair.
    Altos rent uses the median over points, with a pair bootstrap SE (499 draws, seed 11; user: "Use medians"). Figures have
    white backgrounds (user).
  - **Outcomes:**
    - effnet = eff_rate × (1 − σ_L), with σ_L = the parcel's saved share of its bill from the 2017 imputation
      (`salt_parcels17`), the 2017-law σ through 2017 and the 2018-law σ after; 0 for non-owner-occupied parcels.
    - nominal_mv = f_j (a + slope AV) / AV.
    - Roll outcomes on the balanced parcels of the sale/turnover panel.
    - HMDA: one-to-one match, owner-occupied first-lien purchases of 1-4 family site-built homes; first race and ethnicity
      reported.
  - **Levy split:** cut-offs −0.7 and −0.3 are the assistant's (a looser −0.45 rate cut-off would add GA, IL and IN; not run).
  - **Neighbour pairs:** polygons in two states whose 25 m buffers overlap. Each pair is placed at the grid point nearest its
    shared edge and dropped if that point is unsigned (820 district and 972 tract pairs dropped). Each pair has weight 1.
- **Inputs (gitignored; cluster files are not on the laptop):**
  - Bouchet `~/ptax_repo/data/built/corelogic/border_units/{units,events,units_corelogic_points}*.parquet` and roll files
    `/nfs/roberts/scratch/pi_csl53/jr2728/border_parcel/roll_YYYY.parquet`, from the 2026-11-04 pull.
  - Bouchet `~/ptax_repo/data/built/geo/border_points/points_sign.parquet`: post-fix, 3,831 signed points. **The laptop's
    `data/built/geo/border_points/points_sign.parquet` is the older pre-fix file (4,129 signed).** Laptop runs used a copy of
    Bouchet's file (`SIGNF=<scratchpad>/points_sign_bouchet.parquet`), which has since been deleted. Re-copy it before rerunning.
  - Bouchet scratch `salt17/salt_parcels17.parquet` (effnet), and the HMDA match `~/ptax_explore/hmda_match/hmda_cl_match_1to1.parquet`
    with `/home/jr2728/hmda/hmda.duckdb` (built by another session; READ_ONLY).
  - Bouchet jobs: `pyrd_32068377` (all halves), `pyrd_32169582` + `pydes_32169583` (half split, the headline), `pyrd_32223102`
    (ev2 + roll), `pyrd_32223377` (hmda + rs). Results copied to `data/built/corelogic/border_units/pointyear/{pointyear_rd.csv,
    pointyear_rd_allhalves.csv.gz, pointyear_rd_more.csv, pointyear_rd_hmda_rs.csv}`.
  - Laptop: `data/built/{altos,dataaxle,acs,district,soi}/border_units/pointyear_rd_<src>.csv` and `nbpairs_{district,acs}.csv`.
    The area units come from `01b` (ACS 5-year, F-33 + SEDA, SOI ZIP), Altos and Data Axle from their unit files
    (`2026-11-04-border-household-turnover`).
- **Scripts:** `code/designs/border_parcel/10_point_year_rd.R` (+ `.sbatch`), `pyrd_fns.R`, `11_pointyear_designs.R`
  (+ `.sbatch`), `11b_levy_vs_rate_states.R`, `10b_point_year_rd_local.R`, `01b_area_units.R`, `12_neighbour_pairs.R`,
  `11d_event_studies_by_tercile.R`. Outputs: `output/designs/border_parcel/pointyear/A_*`, `F_*`, `{K,L1,L2,L3,M1,M2}_discontinuity_over_time.*`;
  `pointyear_allhalves/A_*`; `nbpairs/nb_*_discontinuity_over_time.*`.
- **Check:** `pointyear_rd.csv` has 601,528 rows and 426,426 fits with an estimate (ev 281,569; ind 106,028; salt 30,022; chr
  8,807) at 3,787 points. The 2017 eff_rate level is 0.310 (3,084 points, 78 pairs), its 2024 change −0.116 (SE 0.030), and the
  levy-driven 2024 change −0.214 (SE 0.048).

## Open
- Sold homes' bills step down in 2018 but the roll's within-parcel bills do not. That could be composition of sellers or roll
  coverage (balanced panel only, NY missing at least at one NY-PA point checked); it has not been resolved.
- Cross-fitting (signs and outcomes on swapped halves, averaged) was mentioned as a way to use all parcels; not run.
