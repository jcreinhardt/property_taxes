---
date: 2026-11-04
title: How much of the cross-border rate gap closed, point by point; the first (sales-based) TCJA treatment and its exposure split
question: If we look at how much the gap narrowed as a fraction of the original gap, what does that distribution look like across boundary points; how much does the TCJA alone widen the after-deduction gap (2018-law gap / 2017-law gap); and do points above and below the median of that ratio narrow differently?
status: current for the narrowing share (exploratory, pre-fix side signs); the treatment and the exposure split are superseded by 2026-11-06-border-salt-exposure-splits
code: property_taxes, branch claude/tax-rate-appraisal-variation-3db049 (committed and merged into main 2026-12-01)
tags: border, parcel, gap narrowing, SALT treatment, exposure split, exploratory
---

Companion entries: `2026-11-03-border-parcel-event-studies` (the full-data point-wise event studies these numbers come from) and
`2026-11-06-border-salt-exposure-splits` (the treatment as finally built).

## Answer
**Narrowing as a share of the initial gap.** Most boundary points narrowed. The typical point closed about 40% of its 2016-17
effective-rate gap by 2022-24, or about a quarter in logs. Each point's own local fits on all parcels, weighted by 2016 density:

| | effective rate (pp) | log effective rate |
|---|---|---|
| points (base gap > 0.25 pp / > 0.10 log, ≥ 30 effective units per side in every year used) | 179 | 182 |
| mean gap 2016-17 → mean gap 2022-24 | 1.07 → 0.64 | 0.67 → 0.49 |
| change in the mean gap as a share of the base | −40% | −26% |
| median share by point (p10 to p90) | −40% (−80% to +11%) | −23% (−90% to +48%) |
| points that narrowed / closed more than half / reversed sign | 83% / 35% / 3% | 73% / 30% / 9% |
| slope of the change on the 2013-15 gap | −0.45 | −0.22 |

Noise in the base gap pushes the per-point shares toward −1, because the base is in both numerator and denominator. The last
row measures the base in other years (2013-15) and gives about the same answer, so the narrowing is not that artefact. In pp
part of it is mechanical: border effective rates fell by about a quarter from 2017 to 2024 (1% sample means 1.36% → 1.02%), which
shrinks a constant proportional gap by the same share. The log column removes that part.

**The raw gap (05c).** The yearly aggregated discontinuity, not differenced against 2017 (density weights, all parcels, post-fix
full run): 0.90 pp in 2012, 0.70 in 2016, 0.73 in 2017, 0.66 in 2018, 0.51 in 2021 and 0.41 in 2024. In logs it is 0.49-0.55
in 2013-17 and falls from 0.45 (2018) to 0.35 (2024). Uniform weights: 0.56 pp in 2017, 0.32 in 2024; pooled `07`: 0.61 → 0.31.
In pp the gap was already falling before 2017; in logs it is flat until 2017 and breaks in 2018.

**First TCJA treatment (08, 08b).** On 2017 arm's-length sales, at 321 boundary points with ≥ 30 sales per side within 8 km.
T_b is the after-deduction gap under 2018 law minus the gap under 2017 law, same sales, same imputed owners.

| at the point | p10 | p25 | median | p75 | p90 |
|---|---|---|---|---|---|
| 2017 gross effective-rate gap, pp | −0.08 | 0.15 | 0.44 | 0.94 | 1.76 |
| T_b, pp | −0.05 | −0.01 | 0.03 | 0.08 | 0.16 |

T_b averages 0.044 pp, is positive at 66% of points and correlates 0.58 with the gross gap (+0.055 pp per pp of gap).
The ratio of the 2018-law gap to the 2017-law gap has a median of 1.05-1.06 and an interquartile range of about 1.00-1.12. It is
above 1 at 71-76% of points, and 1.064 pooled across points (252 / 202 / 145 points with a 2017-law gap above 0.10 / 0.25 /
0.50 pp). So the deduction changes alone widened the after-deduction gap by about 5%, while the observed log gap narrowed by
about a quarter. A levy response on the high side would have to more than offset the lost deduction to produce that.

**Exposure split (08c).** Points with a positive 2017-law gap (272 in 2017, 49 state pairs), split at the median ratio. More
minus less exposed, change of the log gap since 2017: +0.06 (2018), +0.06 (2019), +0.01 (2020), +0.05 (2021), +0.14 (SE 0.07,
2022), −0.06 (2023), +0.07 (2024). In pp only 2022 is significant (+0.29, SE 0.13). The pre-period swings by as much (log
2015 +0.26, SE 0.13). The sign, exposed points narrowing less, is the capitalisation sign, but nothing here separates it from noise.

Why the treatment and split are superseded: side signs and outcomes came from the same parcels (the half split was broken in that
run, so 2017 noise enters both); the treatment uses sales only, at 321 points, with 10 noisy ACS draws per sale. The roll-based
bill-rank treatment at 2,500-3,600 points on independent halves replaced it.

![Narrowing share](p05d_gap_narrowing_share.png)

## How
- **Outline:** narrowing share: point × year discontinuities of `03` (all parcels, fixed h_B) → base = mean 2016-17, post =
  mean 2022-24 → share = (post − base) / base. Treatment: 2017 sales within 15 mi → nearest boundary point on the same line piece
  → ≤ 100 random sales per side within 8 km → after-deduction rates under both laws → local linear RD per law → T_b and ratio →
  split at the median ratio → density-weighted mean change of the point discontinuities by group.
- **Choices:**
  - Narrowing share: floors 0.25 pp (eff_rate) and 0.10 (log_eff) on the base gap, ≥ 30 effective units per side in 2016, 2017
    and 2022-24; quantiles weighted by 2016 density. These floors and 08b's (0.10 / 0.25 / 0.50 pp on the 2017-law gap) were the
    assistant's; after the user asked why, the split (08c) keeps every point with a positive 2017-law gap.
  - Treatment: bill of 2016 over the 2017 price (as the eff_rate outcome); 10 value-matched 2017 ACS owners per sale (K = 10),
    TAXSIM 2017 vs 2018 law on 2017 dollars; 8-km triangular kernel; ≥ 30 sales per side; no shrinkage; seed 20261104.
  - Split: median of the ratio over points with d_net17 > 0; groups weighted by 2016 density; point deltas with ≥ 10
    effective units per side; SE of the group difference clustered by state pair.
- **Inputs (all gitignored, laptop):**
  - point × year deltas from the pre-fix SOM run of `03` (`fits_corelogic.parquet` on SOM), pulled to a CSV in a session
    scratchpad (`PTDELTA`, since deleted) and to `data/built/corelogic/border_units/treat17/pt_delta_eff.csv`;
  - `data/built/corelogic/border_units/treat17/sales17.parquet`: 811,943 sales of 2017 within 15 mi, 105 pairs, from the SOM pull
    (query `~/ptax_explore/treat17/ext.sql`, run on the SOM login node in 11 s with the user's approval);
  - `treat17/salt_parcels17.parquet` (08's imputed sales);
  - `data/built/geo/border_points/points.parquet` and `points_sign.parquet` (the laptop copy of 2026-11-04 14:37 local, pre-fix).
  - The raw-gap levels quoted above are the `level` column of `output/designs/border_parcel/p05_corelogic_event_studies.csv` (post-fix
    Bouchet run); the `p05c_corelogic_gap_levels.csv` on disk is the pre-fix run (2017: 0.736 pp vs 0.730).
- **Scripts:** `code/designs/border_parcel/05c_gap_levels.R corelogic`, `PTDELTA=... 05d_gap_narrowing_share.R`,
  `08_salt_treatment_points.R` (sources `code/build/exposure/10_parcel_net_rate.R` as a library), `08b_treatment_ratio.R`,
  `08c_exposure_split.R`. Outputs `output/designs/border_parcel/p05c_*`, `p05d_*`, `p08_*`, `p08b_*`, `p08c_*`.
- **Check:** 179 points with mean base gap 1.069 pp and share of means −0.404; 321 treatment points, ratio median 1.050 at the
  0.25 pp floor (202 points); 08c log_eff 2022 difference +0.145 (SE 0.066).

## Open
The narrowing share was not rerun on the post-fix half-split fits; with independent signs it should be recomputed on the
estimation half (03b's `p03_corelogic_point_deltas.csv` has the deltas).
