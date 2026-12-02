---
date: 2026-11-04
title: Parcel-level border event study of Data Axle household turnover (full data, point-wise aggregate and pooled RD)
question: At state borders, does the yearly household turnover of residential addresses (primary Data Axle family changes vs the previous file) jump at the line in 2017, and does that discontinuity move after 2017 relative to 2017?
status: current
code: property_taxes 60b9940 + uncommitted code/designs/border_parcel/00-07, bp_common.R (worktree pensive-bell-8a123e); no code changed for this run
tags: border, RD, parcel, event study, Data Axle, turnover, migration, household
---

Data Axle run of `designs/border_parcel` (same scripts as the CoreLogic runs; companion entries
`2026-11-03-border-parcel-event-studies` and `2026-11-04-border-parcel-pooled-diff-in-disc`). Units are addresses, not parcels.

## Answer
**No response of household turnover at the border after 2017.** The high-rate side has somewhat higher turnover at the line in
2017 (+1.1 pp on a base of 11.2%, density weights), and the yearly differences vs 2017 are a few tenths of a pp, of either sign,
before and after 2017.

Units: 59,427,699 border addresses → 57,338,724 with coordinates → **49,726,863 kept** (within 30 mi of their own line and not
beyond a line end; 95 pairs, 5,365 boundary points with addresses, 4,129 with a CoreLogic 2017 sign). Halves (md5 parity)
24.86m / 24.87m.

Point-wise aggregate (`03`/`05`): one CTY bandwidth per outcome, **h_B = 5.6 km for the level, 4.9 km for the within-address
change** (pilot 20 km; varying-h median 2.0 / 2.1 km). Support (≥ 200 address-years per side within h in 2016-17): 1,392 of 4,129
signed points for the level (6,943 km of boundary kept, 15% of the density dropped), 783 for the change (3,900 km, 24% dropped).
**2017 level discontinuity (high minus low side), all addresses:** density weights **+1.14 pp (HAC SE 0.43; county-cluster
0.04)**, RBC +1.48 (0.82); uniform per km +0.52 (0.25), RBC +1.01 (0.57).

Yearly differences vs 2017, all addresses, conventional estimate, pp, **HAC-along-the-boundary SE** (Bartlett 30 km; the
county-cluster SE is 4-10x smaller and not used), and the pooled rdrobust RD of `07` (10% of addresses, county-cluster SE):

| year | change, density w. | change, uniform w. | level, density w. | level, uniform w. | pooled 07, change (RBC) |
|---|---|---|---|---|---|
| 2013 | −0.29 (0.28) | −0.31 (0.27) | +0.11 (0.20) | −0.12 (0.31) | −0.39 (0.55) [−0.29] |
| 2014 | +0.65 (0.31) | +0.18 (0.23) | +0.43 (0.21) | −0.03 (0.28) | −0.54 (0.27) [−0.50] |
| 2015 | +0.77 (0.40) | +0.21 (0.24) | +0.24 (0.25) | −1.06 (0.91) | +0.29 (0.32) [+0.40] |
| 2016 | +0.53 (0.24) | +0.14 (0.25) | +0.34 (0.21) | +0.04 (0.28) | −0.23 (0.61) [−0.10] |
| 2018 | +0.37 (0.23) | +0.34 (0.20) | +0.43 (0.18) | +0.13 (0.27) | −0.26 (0.52) [−0.24] |
| 2019 | −0.25 (0.25) | +0.02 (0.20) | −0.18 (0.17) | −0.13 (0.27) | −0.37 (0.24) [−0.40] |
| 2020 | −0.11 (0.15) | −0.06 (0.21) | −0.01 (0.15) | −0.33 (0.56) | −0.35 (0.23) [−0.39] |
| 2021 | −0.61 (0.28) | −0.01 (0.24) | −0.33 (0.20) | −0.14 (0.30) | −0.35 (0.33) [−0.30] |
| 2022 | −0.23 (0.35) | −0.27 (0.25) | −0.33 (0.21) | −0.04 (0.43) | +0.25 (0.35) [+0.30] |
| 2023 | −0.60 (0.31) | −0.17 (0.26) | −0.44 (0.24) | −0.21 (0.29) | −0.21 (0.26) [−0.24] |

RBC versions of the point-wise change (density): 2013 −2.6, 2014 +1.0, 2015 +0.9, 2016 +0.0, 2018 +0.3, 2019 −1.4, 2020 +0.1,
2021 −1.1, 2022 −0.6, 2023 −0.4 pp (HAC 0.6-1.3), all |t| < 2. Uniform-band critical value 2.56 (change) / 2.68 (level).

**Verdict (flat pre / moves post):** uniform weights: flat before and after (all |t| ≤ 1.7). Density weights, within-address
change: 2014-16 sit +0.5 to +0.8 pp above 2017 (t ≈ 2) and 2021 / 2023 −0.6 pp below (t ≈ −2): a steady downward drift of the
high-side excess over the whole decade (about −0.15 pp a year), already under way before 2017, so the pre-period is not flat and
the post-2017 negatives are not a break. Pooled RD (`07`): 2017 level +0.68 pp (0.64) at h = 5.8 km, pre slope +0.03 pp/yr
(t 0.3), mean change 2018-19 −0.31 pp (t −0.8), 2020-23 −0.16 pp (t −0.5): flat pre, no move, no flag. The 2016 and 2018 spikes
of the national turnover rate (14-month files, `dataaxle.md` §4.51) cancel in the high-minus-low difference: 2016 and 2018 are
not outliers in any column. This agrees with the tract-level migration nulls (`2026-10-21-migration-nulls`).

## How
- **Outline:** `units_dataaxle.parquet` → `00_points.R dataaxle` (nearest own-state line, d, s, 30-mi and end-of-line cuts, md5
  half, 2016 density weights; sides from `points_sign.parquet`) → `02_bin.R dataaxle` (binned moments, level `hh_turnover` and
  within-address change vs 2017 `hh_turnover_d`, 2013-2023) → `03_rd.R dataaxle` (h_B, fits at 5-km points, aggregates, county
  scores) → `05_event_studies.R dataaxle` (table + HAC) → `05b_event_study_figure.R dataaxle` (figure: all addresses, HAC CIs)
  → `USAMPLE=0.1 07_pooled_diff_in_disc.R dataaxle`.
- **Choices:** the side and sign are the full CoreLogic ones (`data/built/geo/border_points/points_sign.parquet`, higher 2017
  effective rate), not re-estimated from Data Axle; turnover = 1 if the primary `family_id` differs from the previous annual file
  (NA where the address has 0 or ≥ 2 primary families or is missing in t−1); event-study coefficients from the fixed-h fits;
  headline sample = all addresses (the 05 console table prints the estimation half); headline SE = Bartlett HAC over boundary
  points (30 km); `07` on a 10% random subsample of addresses (`md5_number(uid) % 10000 < 1000`: 4,968,999 addresses, 4,957,511
  with a side — 96% from the nearest signed point, 4% the line's mode; 89 pairs, 1,403 counties; 53% high side) because the full
  50m addresses do not fit in R on the laptop; no fit was further subsampled.
- **Run times (laptop, 12 GB DuckDB):** 00-05 by the previous session (outputs 14:48-14:53; 02 under 3 min, 03 under 2 min, 05
  20 s); 05b 1 s; 07 9.7 min (21 rdrobust fits, ~26 s each on ~4m rows, 4.2 GB RSS).
- **Inputs:** `data/built/dataaxle/border_units/units_dataaxle.parquet` (Bouchet `code/build/dataaxle/n_border_addresses.sql`,
  job 31838439; copy on the laptop, not in git), `data/built/geo/border_points/{points,points_sign}.parquet` (00 A and the
  CoreLogic 00 C). Intermediates in `data/built/dataaxle/border_units/` (`units_dataaxle_points`, `points_dataaxle`,
  `bins_ind_dataaxle` 3.5 GB, `fits_dataaxle`, `scores_dataaxle`).
- **Outputs:** `output/designs/border_parcel/p00_dataaxle_assignment.csv`, `p02_dataaxle_bins.csv`, `p03_dataaxle_*`,
  `p05_dataaxle_{event_studies.csv,hac.csv,event_studies.png}`, `p07_dataaxle_{pooled,summary}.csv`, `p07_dataaxle_event_studies.png`.
  The 2017-level HAC SEs (not written by 05) come from the 2017 point fits of `fits_dataaxle.parquet` with 05's `hac_se`.
- **Check:** n_kept 49,726,863; h_B 5.59 / 4.87 km; 2017 level (density, all) 0.01144; 2023 change (density, all) −0.0060 (HAC 0.0031).

## Open
The density-weighted drift (high-side excess turnover falling ~1.3 pp from 2014-15 to 2021-23; 2013 at −0.3 does not fit it) is a trend, not a 2017 event;
whether it lines up with the narrowing rate gap of the CoreLogic run is for the full CoreLogic `p05`.
