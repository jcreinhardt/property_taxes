---
date: 2026-11-04
title: Pooled parcel-level border RD by year (CTY pre-aggregation): the simple estimator next to the point-wise aggregate
question: With every parcel within 30 mi of its state line pooled by signed distance, what are the yearly discontinuities in the effective rate, assessment ratio, nominal rate, bill, price, sales and turnover, and how do they move relative to 2017?
status: current (1% clip-hash sample; the full-data run follows the same recipe once data/built/corelogic/border_units/ is complete)
code: property_taxes 60b9940 + uncommitted code/designs/border_parcel/07_pooled_diff_in_disc.R (worktree pensive-bell-8a123e; 00-06 and bp_common.R by the companion session)
tags: border, RD, parcel, event study, rdrobust, pooled
---

The pooled-by-distance ("pre-aggregation") estimator of Cattaneo, Titiunik & Yu (2025) on the parcel files of
`designs/border_parcel`: one rdrobust local-linear RD per outcome x year on all parcels (sale events) within 30 mi of their line.
It targets the density-weighted boundary average (the weights are the parcels' own density at the line), the same object the
tract-level `border_rd/39` approximates; the point-wise aggregate of `03`/`05` with weights fixed in advance is the headline
design, this is its check. Companion entry: `2026-11-03-border-parcel-event-studies`.

## Answer (1% sample: hash(clip) % 100 = 0; a pipeline check with the 1% precision, NOT a result)
Run time 1.4 min for 194 fits (no fit above the 12m-row subsampling threshold). Units: 412,801 parcels within 30 mi, of which
**354,588 get a side** (55 of 106 pairs: at 1% only 620 of 7,734 boundary points have a 2017 sign, so 65% of parcels take the
nearest signed point within 30 km, 20% the line's modal high-rate state, 0.5% the pair's, 14% drop); 189,499 sale events of
139,372 parcels; 1,229 county clusters.

2017 level discontinuities (higher-2017-rate side minus lower, pair-demeaned; conventional estimate [county-cluster SE], MSE-optimal h in km):

| outcome | 2017 jump [SE] | h (km) | n_eff | difference vs 2017, mean 2018-19 [t] | mean 2020-24 [t] | flag |
|---|---|---|---|---|---|---|
| effective rate at sale (pp) | +0.58 [0.15] | 15.8 | 5,173 | −0.14 [−0.7] | −0.26 [−1.5] | no |
| assessment ratio AV/price | +0.07 [0.04] | 11.6 | 4,023 | −0.03 [−0.5] | −0.05 [−0.8] | no |
| nominal rate (pp, strict rule) | +0.53 [1.46] | 16.0 | 2,469 | −0.57 [−0.2] | −0.29 [−0.1] | no (pre-trend t 2.4) |
| log bill (t−1) | +0.34 [0.14] | 20.1 | 4,847 | −0.09 [−0.5] | −0.21 [−1.1] | no |
| log sale price | −0.12 [0.09] | 15.4 | 5,520 | +0.02 [0.2] | −0.02 [−0.1] | no |
| arm's-length sale (share; within-parcel change) | +0.001 [0.003] | 12.6 | 119,377 | −0.002 [−0.5] | −0.000 [0.0] | no |
| turnover | — | — | — | — | — | not fitted: the 1% units file has 0 turnovers (the 1% laptop pull had no deeds file; `01` coalesces to 0) |

Yearly differences vs 2017 of the effective rate (pp, conventional [SE]): 2013 +0.02 [0.24], 2014 −0.00 [0.23], 2015 −0.30 [0.19],
2016 −0.11 [0.20], 2018 −0.17 [0.20], 2019 −0.11 [0.21], 2020 −0.18 [0.19], 2021 −0.26 [0.18], 2022 −0.23 [0.17], 2023 −0.27 [0.17],
2024 −0.36 [0.16]; robust bias-corrected versions within 0.03 pp. The direction (the gap closes after 2017, −0.3 pp by 2024, with
flat sales, prices and ratios) matches the tract-level `border_rd/39` (−0.38 pp by 2023-24) but at 1% nothing is significant; the
pre-period is flat for every outcome except the nominal rate (pre slope +0.73 pp/yr, t 2.4, on 2,469 effective events) and log AV
(−0.08/yr, t −3.7). The 2017 effective-rate jump of +0.58 pp (0.15) is below the point-wise +0.82 pp (0.03) of `03`: the pooled
fit uses all parcels (including the sign half that set the side) with an MSE-optimal 16 km rather than the 7 km of `03`, and the
pair-demeaning at 30 mi; the SE is 5x larger because the pooled county-cluster variance is honest about between-pair
heterogeneity where the point-wise cluster scores are not pooled across pairs.

No subsampling at 1%; variant (5) (nominal rate under the loose quality rule) was skipped: the events file carries `nominal`
only where the strict rule (n >= 30, 80% within 2%) holds (`nominal_ok` flags it) and no fit-quality share, so the loose-rule
values would have to be added to `01` first.

## How
- **Outline:** `units_<src>_points.parquet` (00: pair, line piece, arc position s, unsigned distance d) + `points_sign<sfx>.parquet`
  (00 C: `hi_state` per 5-km point from the sign half's 2017 rates) -> side H and signed r (km) per parcel -> for each outcome x
  year `rdrobust(y - mean_pair(y), r, c = 0, kernel = "triangular", bwselect = "mserd", cluster = county, vce = "hc1")` -> levels,
  differences vs 2017, summary, figure.
- **Choices:** side from the nearest signed point on the parcel's line within 30 km along the arc, else the line's modal `hi_state`,
  else the pair's (counts printed; at full data almost all parcels should be "point"); r in km, positive on the high side; outcome
  demeaned within pair (x year) over the whole 30-mi sample (not within the window, which is not known before the bandwidth is
  chosen); one MSE-optimal h per outcome x year, equal on both sides; county clusters (no clustering below 20 counties; never
  triggered); indicators: the event-study coefficient is the RD of the within-parcel change y_t − y_2017; sale-event outcomes: the
  difference of the two level RDs with SE = sqrt(se_t^2 + se_2017^2) (disjoint sellers, no covariance term), conventional and
  robust bias-corrected alike; fits over 12m rows (about 2 min of rdrobust) would run on a random 1m-row subsample and be flagged
  (`subsampled`); summary as `border_rd/39`: weighted (1/se^2) linear slope of the level discontinuity 2013-17, mean difference
  2018-19 and 2020-24 with SE = sqrt(mean se^2), flag = |pre t| < 2 and |post t| > 2.
- **Inputs:** `data/built/corelogic/border_units_1pct/{units_corelogic_1pct_points.parquet, units_corelogic_1pct.parquet,
  events_corelogic_1pct.parquet}` (00/01 of the companion session on the SOM 1% pull `m_border_parcels.sbatch`, laptop tail
  `13_border_tail_local.R`; not in git), `data/built/geo/border_points/points_sign_1pct.parquet` (00 C). Full data: the same files
  without the `_1pct` suffix.
- **Scripts:** `code/designs/border_parcel/07_pooled_diff_in_disc.R corelogic_1pct` (1.4 min). Outputs
  `output/designs/border_parcel/p07_corelogic_1pct_{pooled,summary}.csv`, `p07_corelogic_1pct_event_studies.png`.
- **Check:** 354,588 parcels with a side; eff_rate 2017: +0.5822 (0.1501), h 15.8 km, n_eff 5,173; sale 2017 level +0.0008
  (0.0032), h 12.6 km; eff_rate difference 2024 vs 2017 −0.3618 (0.1601).

## Open
- Full-data run on SOM (no bandwidth to copy the pull to the laptop): the repository mirror `~/ptax_repo` with the inputs of 00/01
  written there, rdrobust 4.1.1 installed in `~/R/library` (with the archived MASS 7.3-60: the module's R 4.3.2 has no MASS and
  current MASS needs R >= 4.4; `R_LIBS_USER=~/R/library:~/R/x86_64-pc-linux-gnu-library/4.3`), batch job on `gpunormal` (8 CPUs,
  60 GB, 3 h, `--requeue`; `~/ptax_explore/p07/p07.sbatch`, submitted by `p07_wait.sh` once the inputs exist). The SOM copy of R
  reproduces the laptop's 1% numbers to 4 decimals (eff_rate 2017 +0.5823 [0.1500] vs +0.5822 [0.1501]; 3.1 min). Expected
  1-1.5 h: 169 event fits of ~0.5m rows plus 50 indicator fits, which at ~25m parcel-years each are subsampled to 1m rows
  unless `NFULL`/`NSUB` are raised — a bandwidth chosen on a subsample and a fixed-h fit on all rows would keep the full
  precision at little cost.
- Turnover needs the deeds in the units file (the full SOM pull carries them; the 1% laptop tail did not).
- The loose-rule nominal variant needs `01` to export the quality share or the loose-rule rate.
- Compare with `05` (point-wise aggregate, fixed h, density weights) on the full data: the two should agree in sign and size once
  the point-wise support rule keeps most of the boundary.
