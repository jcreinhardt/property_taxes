---
date: 2026-11-02
title: Spatially adaptive border RD: local bandwidths along the boundary, what they buy in precision, and how much the rate gap varies along a boundary
question: The boundary is a curve; tract density and outcome variance vary along it (metro cores vs rural stretches). If the RD picks its bandwidth locally along the boundary instead of pooling each pair at one perpendicular bandwidth, how much precision does it gain, do the point estimates move, how much does the 2017 rate discontinuity vary within a pair, and what do the grouped contrasts of the estimand note look like under the adaptive estimator?
status: current
code: property_taxes 60b9940 + uncommitted designs/border_rd/41_adaptive_bandwidth_rd.R, three iterations the same night (worktree claude/tax-rate-appraisal-variation-3db049)
tags: border, RD, bandwidth, spatial, precision, difference in discontinuities, triple difference
---

Builds on [2026-11-02-border-yearly-rd-all-outcomes](../2026-11-02-border-yearly-rd-all-outcomes/README.md) (the pooled
fixed-h yearly RDs of `39`, the comparison benchmark), [2026-11-02-border-trend-balance](../2026-11-02-border-trend-balance/README.md)
(the own-state tract tables of `tb_build.R`) and the estimand note `text/notes/border_estimand.md` (boundary points β,
the discontinuities D and Δ_n, the change δ_n, pair blocks, the ATT contrast between high- and low-gap pairs, weights).

## Answer
Each pair's boundary is cut into points every 10 km (2,774 points on 27,446 km, 78 pairs with data) and a local linear RD
is run at every point with a product kernel (triangular in signed distance × triangular in distance along the boundary),
with the bandwidths chosen per outcome on the 2017 level: (a) fixed 15 mi × 30 km, (b) nearest-neighbour (widen along
the boundary 30 → 200 km, then across it 15 → 30 mi, until ≥ 30 or 60 effective tracts per side), (c) local MSE-optimal
perpendicular bandwidth (rdrobust mserd inside (b)'s along-window, 3–60 mi). Pair estimates are weighted averages of the
local fits; across pairs inverse-variance, DerSimonian-Laird, equal and population weights. 11 core outcomes, levels and
changes vs 2017, 1.48 million local fits.

**1. Precision.** The gain depends entirely on what the weights are allowed to do. With inverse-variance weights within
and across pairs the standard error of the all-boundary aggregate (stacked HC1, tracts treated as independent) falls to
0.61 of `39`'s (HC1; median over the 11 outcomes, rule b30; 0.49 for rule a, 0.71 for c) for 2017 levels and 0.51 for the
changes vs 2017 — but one fit per pair at h = 15 aggregated the same way already gives 0.72 / 0.63, and the inverse-variance
weights change the estimand: the 2017 rate discontinuity is 0.31 pp instead of 0.83, because the precise segments are the
low-rate, low-variance Southern boundaries. Under population weights within and across pairs, which is what `39`'s tract
pooling amounts to (the pooled-per-pair version reproduces `39`: 0.896 vs 0.828 pp in 2017, −0.380 vs −0.377 pp by 2023),
the adaptive rules buy **nothing at the all-boundary level**: SE ratio 0.93 for levels and 1.05 for changes (b30; b60 0.93 /
1.01; a 0.90 / 1.07; c, which picks narrow perpendicular bandwidths, 1.52 / 1.58). Within pairs the picture is better:
the pair-level SE of the adaptive aggregate is 0.73–0.82 of the pooled per-pair fit's (b30, median across pairs, 89–97% of
pairs gain; with population point weights 0.78–0.85), because the pooled fit's residual carries the along-boundary variation
of the level (NYC vs upstate) that the local fits absorb. That within-pair gain does not survive aggregation across pairs
because the across-pair variance is dominated by heterogeneity between pairs, not by the within-pair sampling error: the
between-pair empirical SE of the population-weighted aggregate is 1.1–1.2 times `39`'s county-clustered SE for the pooled
rule and 0.95 / 0.77 (levels / changes) for b30.

| SE ratio vs `39` (main, h = 15), median over 11 outcomes | 2017 level | changes vs 2017 (median 2018+) |
|---|---|---|
| inverse-variance within and across pairs, b30 (HC1 / HC1) | 0.61 (range 0.18–0.87) | 0.51 (0.17–0.94) |
| same, one pooled fit per pair at h = 15 | 0.72 | 0.63 |
| population within and across pairs, b30 (HC1 / HC1) | 0.93 (0.73–1.05) | 1.05 (0.97–1.11) |
| population, rule c (local MSE-optimal) | 1.52 | 1.58 |
| population, pooled per pair | 1.01 | 1.15 |
| population, b30: between-pair empirical SE / `39` county-cluster SE | 0.95 | 0.77 |
| per pair, b30 / pooled per-pair fit (stacked HC1, median across pairs) | 0.73–0.82 by outcome | 0.74–0.82 |

Outcomes that gain most within pairs: nominal rate, assessment ratio, pupils, spending per pupil (rule a ratios 0.38–0.53:
district-level outcomes are constant within a district, so a local window with one district per side fits perfectly, SE → 0;
their inverse-variance weights are floored at 10% of the median SE and should be read with equal or population weights).

**2. Point estimates.** Population-weighted b30 vs `39`: 2017 levels within 1.8 SE of `39` for all 11 (nominal rate 0.03 vs
0.29 log, t −1.8; assessment ratio 0.45 vs 0.25, t 1.5; rate 0.72 vs 0.83 pp, t −0.8); changes within 1.5 SE except
population (max |t| 2.9) and owner share (2.6), both tiny in SD units. The one material move is the **rate narrowing**:
−0.234 pp by 2023 under b30 (between-pair SE 0.098) against −0.377 (`39`) and −0.380 for the pooled-per-pair fits
aggregated the same way, i.e. the difference comes from re-weighting *within* pairs along the boundary (the local fits
down-weight the dense metro ends where the narrowing is largest), not from the pair weights. The inverse-variance version
is −0.093 (Southern boundaries) and the DL random-effects version −0.138.

**3. Along-boundary variation of D(β, 2017).** The 2017 rate discontinuity varies along a boundary about as much as between
boundaries: length-weighted between-pair SD of the pair means 0.55 pp, within-pair SD of the local estimates 0.43 pp raw and
0.34 net of sampling noise (b30; on the 2,183 points with ≥ 10 effective tracts per side 0.51 between vs 0.27 / 0.22
within). The local sign is opposite to the pair's on 4.8% of boundary length (0.9% significantly so; 18% of pairs have
some), and on the densest stretches (rule a, 10,019 km) 15%. NJ-NY is the extreme case: +1.1 pp at the New York end,
−0.9 pp 65 km north, 45% of its length with the opposite sign (length-weighted mean of the local fits 0.07 pp, pooled per-pair fit 1.1 pp);
NJ-PA runs from −0.1 to +3.1, IL-IN from +0.2 (Chicago end) to +2.9, OK-TX from −1.1 to +1.7. Pair blocks therefore
average over a treatment that is far from constant within the block; the between-pair component is only slightly larger
than the within-pair one.

**4. Grouped contrast (above vs below-median 2016-17 gap) under the adaptive pair estimates** (rule b30, inverse-variance
within pair; mean of 2020-24; SE = between-pair dispersion; `40`'s contrasts with equal pair weights alongside):

| outcome | equal | inverse-variance | DL random effects | population | `40` h = 15 | `40` outcome-specific h |
|---|---|---|---|---|---|---|
| effective rate, pp | −0.123 (0.077) | −0.148 (0.046) | −0.123 (0.056) | −0.178 (0.123) | −0.227 (0.066) | −0.151 (0.079) |
| log spending per pupil | −0.022 (0.022) | −0.088 (0.042) | −0.030 (0.019) | −0.037 (0.025) | −0.037 (0.021) | −0.034 (0.023) |
| log median sale price | +0.041 (0.054) | +0.062 (0.029) | +0.045 (0.031) | +0.063 (0.042) | +0.047 (0.065) | +0.030 (0.071) |
| hedonic price index | +0.014 (0.057) | +0.056 (0.029) | +0.040 (0.033) | +0.069 (0.041) | −0.007 (0.067) | −0.037 (0.080) |
| log assessment ratio | +0.008 (0.070) | −0.042 (0.054) | −0.020 (0.053) | −0.072 (0.071) | −0.012 (0.062) | +0.076 (0.059) |
| owner share | +0.019 (0.008) | +0.011 (0.005) | +0.012 (0.006) | +0.012 (0.006) | +0.011 (0.008) | +0.008 (0.011) |
| log home value, income, population, pupils, nominal rate | all within ±0.03 and < 1.5 SE | | | | | |

The rate contrast is the same as `40`'s in sign and size (high-gap pairs narrowed 0.12–0.18 pp more by 2020-24) and is
now 2.2–3.2 SE under the precision-weighted versions; the DL between-pair variance for the rate change is τ² = 0.034
(high group) / 0.010 (low), i.e. a between-pair SD of 0.18 / 0.10 pp, so the effect is heterogeneous and the fixed
inverse-variance SE (0.013) is not usable. Prices: the sale-price and hedonic contrasts are +0.04 to +0.07 log under the
precision weights (t 1.2–2.1, pre-2017 means +0.02 or less), where `40` had +0.05 (t 0.7) and −0.01. Spending per pupil
−0.03 to −0.04 (t 1.5–2.1). The owner-share contrast (+1.1 to +1.9 pp) sits on a pre-2017 mean of +0.4 to +0.9 pp, so it is a
trend. Home value, income, population, pupils, nominal rate: nothing.

**5. All 40 outcomes of `39`** (`OUTCOMES=all`, 5.1 M local fits, 10 min): the same picture. Population weights within
and across pairs, b30: median SE ratio vs `39` 0.95 for 2017 levels (32 of 40 below 1) and 1.08 for changes; inverse-variance
0.62 / 0.64. No 2017 level differs from `39` by more than 2 SE; three change series exceed 2.5 SE in some year (population,
owner share, the repeat rent index). Grouped contrasts under DL weights with a flat pre-period (|t| < 2) and a 2020-24 mean
beyond 2 between-pair SEs: only the effective rate (−0.123, SE 0.056) and owner share (+1.2 pp, SE 0.6, on a +0.4 pp pre
mean); nothing among the remaining 38.

![local D along three boundaries](c53_profiles_D.png)
![SE ratios](c53_se_ratio.png)

## How
- **Outline:** `TIGER cb 2020 pair lines (build/geo/06-07 construction) → points every 10 km with arc position and length; tracts within 60 mi (own-state assignment, tb_build.R) projected to their foot point → for each pair, outcome and bandwidth rule: local WLS at each point (y on side, r, r × side; weights tri(r/h_perp) tri(a/h_along)) by year for the level and the within-tract change vs 2017 → pair aggregates (inverse-variance / length / population point weights; stacked SE) → all-boundary aggregates (inverse-variance, DL, equal, population pair weights) vs 39's pooled RD recomputed with HC1 and county-cluster SEs → D variation, grouped contrasts`.
- **Choices:**
  - Boundary points: linestrings of the pair's shared boundary merged, fragments < 2 km dropped, points at 5, 15, 25 … km;
    along-distance a_ik = planar distance (EPSG 5070) between the tract's foot point and the point (tracts beyond the end of a
    line all project to its end point: the NYC end of NJ-NY).
  - Rule b: grid h_along ∈ {30, 45, 60, 80, 100, 130, 160, 200} km, then h_perp ∈ {15, 20, 25, 30} mi; stop at the first
    cell with Kish effective n ≥ N_min on both sides (2017 non-missing tracts); if never met, the largest cell (flagged
    `met`). Rule c: rdrobust mserd with the along-kernel as `weights` and county clusters, inside (b, 60)'s window, capped
    [3, 60] mi, falls back to 15. A point is estimated if ≥ 5 tracts with positive weight per side. 68% of b30 points sit
    at h_along = 200 km and 72% at h_perp > 15 mi; only half reach Kish 30 per side at all (most boundary length is rural);
    rule a has an estimate on 36% of points (37% of length). Rule c h_perp median 11.9 mi (q10 5.4, q90 18.5).
  - SEs: HC1 per fit; county-cluster per fit kept but **identically zero when a side has one county** (WLS scores sum to
    zero within side) and biased down with few, so the working SE is the stacked HC1 (the pair aggregate is linear in y;
    its score by tract sums the local fits' influence × residual, which handles the overlap of windows); the stacked
    county-cluster SE is reported alongside with `g_min` (counties on the thinner side). Across pairs: delta-method SE
    from the pair SEs and the between-pair empirical SE (the one quoted for the contrasts). Inverse-variance weights floor
    the SE at 10% of the median (district outcomes).
  - Population weights: 2017 ACS tract population with positive kernel weight (points), within 15 mi (pairs).
  - Comparison with `39`: its main run re-estimated here for the 11 outcomes with rdrobust at h = 15, pair-demeaned, with
    `vce = "hc1"` and no cluster (HC1 benchmark) and with county clusters (equals c51). Ratios HC1/HC1 and cluster/cluster.
  - Groups: `c52_pair_groups.csv` of `40` (75 pairs, median of the 2016-17 gap within 15 mi); DL τ² per group; contrast =
    difference of group means, SE = sum of the group variances.
  - D variation: effective rate, 2017, local estimate per point; within-pair SD length-weighted around the length-weighted
    pair mean, noise-adjusted by subtracting the mean squared HC1 (or cluster) SE.
- **Inputs:** `data/built/geo/iv_tract_side_ownstate.rds`, `iv_tract_nb.rds`, `iv_tract.parquet` (lat/lon), `border20_sides.geojson`,
  `~/Library/Caches/tigris/cb_2020_us_state_500k.shp`, the outcome panels of `yr_panels.R` (CoreLogic `tract_year.rds`, price
  indices parquet, ACS, F-33), `output/designs/border_rd/c51_yearly_rd_all_outcomes.csv` (39), `c52_pair_groups.csv` and
  `c52_grouped_diff_in_disc.csv.gz` (40). Data files gitignored; the per-point fits are cached in `output/designs/border_rd/parts/`
  (gitignored, 65 MB gz).
- **Scripts:** `code/designs/border_rd/41_adaptive_bandwidth_rd.R` (`OUTCOMES=core`; `OUTCOMES=all` for the 40 series of 39,
  outputs suffixed `_all`; `REUSE=1` reuses the cached fits; `PAIRS=` for a test) → `c53_adaptive_bandwidth_rd.txt`,
  `c53_se_ratios.csv`, `c53_all_boundaries.csv.gz`, `c53_bandwidth_summary.csv`, `c53_D_variation{,_pairs}.csv`,
  `c53_grouped_contrasts{.csv.gz,_summary.csv}`, `figures/c53_{profiles_bandwidths,profiles_D,se_ratio,grouped_contrasts}.png`.
  Runtime 2.8 min on 6 laptop cores for the core outcomes (1.48 M local fits; 14 s with `REUSE=1`).
- **Check:** 78 pairs, 2,774 points; rate 2017 all-boundary aggregate, b30, population weights 0.720 pp (HC1 0.022,
  between-pair 0.127) vs 39's 0.828 (0.135); 2023 change −0.234 (0.098) vs −0.377; pooled-per-pair population-weighted
  0.896 / −0.380; D variation b30 between 0.548, within 0.427 (adj 0.339), sign disagreement 4.8% of length; rate contrast
  2020-24 b30 DL −0.123 (0.056).

## Open
- The within-pair precision gain (SE × 0.75) is real but the across-pair variance is between-pair heterogeneity; the
  estimator buys precision only for pair-level questions (profiles of D and δ along a boundary), not for the all-boundary
  aggregate. A one-step version with pair × segment blocks and pair-clustered SE would make that explicit.
- District-keyed outcomes should be run at the district level (one observation per district at its mean distance); the
  tract-level local fits are degenerate where a window holds one district per side.
- The county-cluster SE is not usable inside local windows; a spatial HAC (kernel in distance between tracts) is the right
  replacement for the stacked HC1.
- The NJ-NY local profile (sign flip between the NYC end and upstate) says the "high side" of a pair is not fixed along
  the boundary; a point-level treatment definition (local sign of D) with contiguous segment blocks is the next step of the
  estimand note's block discussion.

### Addition, same night: spatial HAC standard errors, boundary end points, segment blocks, district units (`41` rerun; `c53_*` overwritten)

Four changes to `41_adaptive_bandwidth_rd.R`, all outputs regenerated (main run `ENDFIX=1`, core outcomes, 77 pairs,
2,773 points, 36,351 tracts and 5,667 districts within 60 mi, 1.94 M local fits, 7.0 min on 6 cores; the `_all` outputs
above are from the first iteration and were not rerun with HAC).

**1. Spatial HAC.** Conley SEs (Bartlett kernel in planar distance between units, 30 km main, 60 km check) on the WLS
scores of every local fit and on the stacked scores of the pair and all-boundary aggregates (the aggregate is linear in
y, so the stacked score by unit is exact; cross-pair correlation is ignored in the adaptive aggregates and included in
the `39` replica, which puts one kernel over all 16k tracts within 15 mi). For `39`'s pooled RD (replica 0.846 pp, c51
0.828) the SE types line up: HC1 0.023, county-cluster 0.135, HAC30 0.144, HAC60 0.167. For the adaptive aggregate (b30,
population weights) they do not: HC1 0.022, HAC30 0.039, HAC60 0.036, county-cluster 0.057, between-pair empirical
0.128. The reason is what the residuals contain: the pooled regression's residuals carry each pair's deviation from the
common discontinuity and slopes, which is spatially clustered and which HAC and county clustering both pick up; the
pair-specific local fits remove it, so their stacked HAC is a within-pair, conditional-on-pair SE. The comparable
number for the adaptive estimator is therefore the between-pair empirical SE: 0.128 / 0.144 = 0.89 for the rate (median
0.89 over the 11 outcomes; 0.80 for the changes vs `39`'s county-cluster SE). The nominal HAC30/HAC30 ratios (b30: 0.11
levels / 0.18 changes with inverse-variance weights, 0.28 / 0.41 with population weights; pooled per pair 0.45 / 0.58)
overstate the gain for that reason and should not be quoted on their own. Within pairs the HAC and HC1 ratios agree:
adaptive / pooled-per-pair 0.68–0.76 (HAC30, inverse-variance point weights) and 0.74–0.82 (population point weights),
84–96% of pairs gaining. Inverse-variance and DL weights now use the HAC30 pair SEs (floored at 10% of the median);
contrast SEs from the HAC30 pair SEs are 2–3 times smaller than the between-pair ones (rate contrast: 0.013 vs 0.036
inverse-variance, 0.019 vs 0.055 DL), and the between-block ones remain the ones to quote.

**2. Boundary end points.** 2,213 of 38,348 tracts have a line end as their foot point; 1,690 (4.4%, 4.0% of
population) lie more than 5 km beyond the end along the line's tangent and are dropped: NJ-NY 994 (25% of its population:
New York City and Hudson County), IL-IN 232 (11%: Chicago, the line ends at Lake Michigan), MD-VA 105, MI-OH 68, NM-TX 63,
DE-NJ 58 (76% of its population), 22 pairs in all; 166 of 5,960 districts (NJ-NY 44 = 55% of its pupils, DE-NJ 20,
MI-OH 27). The fix changes nothing material (population weights within and across pairs; between-pair SE):

| effective rate, pp | 2017 level | 2023 change vs 2017 |
|---|---|---|
| `39` (c51) | 0.828 | −0.377 |
| pooled per pair, end-point tracts kept / dropped | 0.896 / 0.869 | −0.380 (0.127) / −0.368 (0.133) |
| adaptive b30, kept / dropped | 0.757 (0.120) / 0.733 (0.128) | −0.262 (0.092) / −0.253 (0.098) |
| pooled per pair without NJ-NY, kept / dropped | 0.896 / 0.832 | −0.343 (0.152) / −0.338 (0.154) |
| adaptive b30 without NJ-NY, kept / dropped | 0.763 / 0.751 | −0.270 (0.111) / −0.267 (0.112) |

The 0.1 pp gap between the adaptive and the pooled narrowing is neither the New York City end nor NJ-NY: it is the
within-pair weighting (local fits aggregated by population within the window against one pooled fit per pair) across
all pairs, and it is well inside one between-pair SE (in 2020 the two are −0.131 and −0.188).

**3. Segment blocks.** Each pair's line cut into ~100 km pieces (round(L / 100) equal cuts), merged with a neighbour
while a piece has Kish n < 30 per side among tracts within 15 mi (triangular weights). At that threshold only 9 of 90
pairs keep two segments (IL-IN, IL-MO, IN-KY, KS-MO, MD-PA, MD-VA, NC-SC, NJ-PA, OH-WV; 99 segments, 85 with a local D,
median length 279 km); the segment's D̄ (length-weighted mean of the local b30 D over its points) puts 8 of 82 segments
(9.8%) in a different group from their pair under `40`'s groups (AZ-CA, CT-RI, IA-NE, IA-WI, IN-MI, IN-OH, KS-MO's
second segment, and NJ-NY, whose tract-mean gap of 1.98 pp in `40` is the New York City end while its length-weighted
local D along the line is 0.14 pp) and 2 of 85 (2.4%) under the pair's own length-weighted local D (KS-MO's second
segment, 0.42 vs 0.41 pp for the pair; CA-NV, a single segment that sits between the segment and the pair medians). The within-pair variation of D documented above
lives mostly on stretches that cannot carry a 100 km block of 30 effective tracts per side. Segment-block contrasts
(SE between segments | clustered by pair; rule b30; 2020-24 mean): rate equal −0.181 (0.067 | 0.071), DL −0.151
(0.056 | 0.060), population −0.308 (0.164 | 0.168); spending per pupil equal −0.020 (0.021 | 0.022), DL −0.026 (0.019 |
0.020), population −0.045 (0.020 | 0.022); sale price equal −0.001 (0.054), DL +0.007 (0.039), population +0.051
(0.054); hedonic index equal +0.021 (0.051), DL +0.016 (0.033), population +0.031 (0.048); owner share equal +0.013
(0.008), DL +0.010 (0.006). Against pair blocks with `40`'s groups (equal / DL / population: rate −0.090 (0.069) /
−0.115 (0.055) / −0.202 (0.123); spending −0.018 (0.022) / −0.028 (0.019) / −0.038 (0.025); sale price +0.029 (0.053) /
+0.036 (0.032) / +0.064 (0.044); hedonic +0.010 (0.057) / +0.031 (0.035) / +0.071 (0.042); owner share +0.017 (0.008) /
+0.011 (0.006) / +0.010 (0.005)) and with pairs grouped by their own local D (rate −0.170 (0.064) / −0.141 (0.052) /
−0.248 (0.137); sale price and hedonic within ±0.02; spending −0.008 / −0.016 / −0.029). The rate contrast is the one
robust result (−0.09 to −0.31 pp, 2.3–2.8 between-block SEs for the DL and equal versions); the price contrasts of the
first iteration (+0.04 to +0.07 under precision weights) fall to +0.01 to +0.04 with the local-D grouping and the segment
blocks, i.e. they depended on `40`'s grouping. Clustering by pair adds almost nothing to the between-segment SE because
almost every segment is its own pair. With the threshold lowered to Kish n ≥ 15 per side (`SEGK=15`, 2.4 min
rerun with rules pooled and b30, suffix `_pooledb30_segk15`): 16 of 90 pairs keep two or more segments, 110 segments (96
with a local D, median 220 km), 4 pairs split against their own local-D group, 9.7% of segments against `40`'s groups;
the contrasts are unchanged (rate equal −0.172 (0.060 | 0.068), DL −0.145 (0.050 | 0.058); spending equal −0.023
(0.020 | 0.023), DL −0.030 (0.018 | 0.020), population −0.051 (0.020 | 0.022); sale price DL +0.009 (0.037); hedonic DL
+0.022 (0.030); owner share DL +0.007 (0.005)). Finer blocks than that need a narrower perpendicular window or a lower
Kish floor than the estimand note's 30 per side.

**4. District units.** Pupils, current spending, property tax and total revenue per pupil with districts as
observations (population-weighted centroid of the district's tracts; pair and side from its tracts within 60 mi; weights
= 2017 pupils × kernel; HAC as above; 5,667 districts). With pupil weights the Kish n never reaches 30 per side, so rule
b30 sits at its widest window (30 mi × 200 km) everywhere and is close to a pooled per-pair fit at h = 30. 2017 levels
(DL across pairs, HAC30 within): pupils −0.18 log (between-pair SE 0.16) against −0.32 (0.16) with tracts; spending per
pupil +0.055 (0.022) with both units; property tax per pupil +0.29 (0.11); total revenue +0.04 (0.02). 2020-24 mean
changes: spending −0.006 (0.013) vs tract −0.004 (0.010); property tax −0.024 (0.027); pupils and total revenue 0.
Grouped contrasts (pair blocks, `40`'s groups; equal / DL / population, between-pair SE): spending −0.014 (0.026) /
−0.014 (0.025) / −0.014 (0.030) against −0.018 / −0.028 / −0.038 with tracts and `40`'s −0.037 (0.021); property tax
−0.075 (0.067) / −0.076 (0.063) / −0.093 (0.075) against `40`'s −0.117 (0.042); pupils +0.036 (0.026) / +0.007 (0.017)
/ +0.024 (0.024); total revenue +0.017 (0.036) / +0.006 (0.029) / +0.024 (0.043). Segment blocks: spending −0.036
(0.027 | 0.028) / −0.033 (0.024 | 0.025) / −0.066 (0.024 | 0.026); property tax −0.063 (0.058) / −0.078 (0.054) /
−0.100 (0.043 | 0.045). The district-level spending contrast is half the tract-level one and not significant; the
tract-level version counts each district once per tract it covers and its precision was partly the degenerate
within-district fit.

- **Scripts / outputs added:** `41` (`ENDFIX`, `RULES`, `SEGK`, district units) → `c53_endpoints.csv`, `c53_segments.csv`,
  `c53_adaptive_bandwidth_rd_rate_noendfix_pooledb30.txt` (+ its `_rate_noendfix_pooledb30` tables), the `_pooledb30_segk15` tables, all `c53_*` tables now
  with `se_hac30` / `se_hac60` columns and `unit`, `blocks` (pairs (40's groups) / pairs (local D) / segments) in the
  contrast files; per-point and per-segment fits in `parts/` (gitignored). Runtimes: main 7.0 min, no-end-fix rate run
  35 s, Kish-15 segment run 2.4 min.
- **Check (this iteration):** tracts dropped by the end-point rule 1,690 (NJ-NY 994); `39` replica rate 2017 0.846,
  HAC30 0.144; adaptive b30 population-weighted 0.733 (HAC30 0.039, between-pair 0.128), 2023 change −0.253 (0.098);
  without NJ-NY −0.267; segments 99 / 85 with D, 9 pairs with two; segment-block rate contrast 2020-24 equal −0.181
  (0.067); district-unit spending contrast DL −0.014 (0.025).

### Addition, same night (iteration 3): all 40 outcomes under the HAC code, dose-response in the local rate gap, precision summary

**1. The 40 outcomes of `39` rerun under the iteration-2 code** (`OUTCOMES=all`, ENDFIX=1, 5.57 M local fits, 21.1 min on 6
cores; `c53_*_all` outputs; flags in `c53_flags_all.csv`, `c53_flags_dose_all.txt`). Flat pre (|t| of the 2013-17 slope of
the δ series < 2, δ(2017) = 0 included with the median pre-year weight) and moves post (|t| > 2 in 2018-19 or 2020-24),
between-block SEs, rule b30:

| series (b30, tract units) | flat pre | moves | pass | passing outcomes |
|---|---|---|---|---|
| all-boundary δ, DL weights | 26 of 40 | 4 | 2 | effective rate (−0.113 pp 2020-24, t −4.3), ACS housing units (−1.3%, t −2.8; not in 39's or 40's list) |
| all-boundary δ, population weights | 24 | 5 | 2 | effective rate (−0.223, t −2.7), SEDA free-lunch share (−1.9 pp 2018-19, t −3.5; in 39's list) |
| grouped contrast, DL, pair blocks (40's groups) | 28 | 2 | 0 | — (rate −0.115, t −2.1, but pre slope −0.024/yr, t −2.2) |
| grouped contrast, DL, pair blocks (local D) | 27 | 3 | 0 | — |
| grouped contrast, DL, segment blocks | 29 | 4 | 2 | share BA+ (−0.6 pp 2018-19, t −2.2), state-aid share (−1.2 pp 2018-19, t −2.0): both 2018-19 only, 0 afterwards |
| grouped contrast, equal, pair blocks (40's groups) | 27 | 2 | 0 | — |
| grouped contrast, equal, pair blocks (local D) | 30 | 4 | 2 | effective rate (−0.170, t −2.7), state-aid share (2018-19 only) |
| grouped contrast, equal, segment blocks | 27 | 4 | 2 | effective rate (−0.181, t −2.6), state-aid share (2018-19 only) |

Against the earlier lists: `39` passed the rate, pupils, spending per pupil, both Altos rent indices and the free-lunch
share; `40`'s rate-gap contrast passed the rate, property tax per pupil and seven F-33 items (not in this set). Under the
adaptive estimator only the rate survives everywhere; pupils (+1.2%, t 0.9 under population weights; DL version has a
pre-trend), spending per pupil (−1.7%, t −1.3 population; DL +0.008/yr pre slope), asking rents (−0.8%, t −0.5) and the
repeat rent index (pre-trend) do not move; property tax per pupil's contrast is −0.09 (t −1.1 to −1.2) with a flat pre.
The DL rate contrast fails only on the pre slope (the contrast drifts −0.02 pp/yr before 2017 under DL weights, which
is the IV-weighted pre-trend of the dense pairs; the equal-weight version is flat).

**2. Dose-response in the local treatment** (`c53_dose_bins.csv`, `c53_dose_summary.csv`, `c53_dose_slopes.csv`,
`figures/c53_dose_response.png`). Points of rule b30 with a local D(β, 2017) and Kish n ≥ 10 per side: 2,182 points, 67
pairs; length-weighted quartile cuts 0.13 / 0.42 / 0.85 pp (bin means −0.01, 0.27, 0.64, 1.40 pp); 207 points with D < 0;
within-pair (pair-demeaned, length-weighted) quartile cuts −0.09 / 0 / 0.07 (bin means −0.26, −0.03, 0.02, 0.27). Per
bin the length-weighted and DL means of the local 2017 level and δ̂_k(t); SE from the between-point dispersion clustered
by pair. The rate narrowing scales with the local gap: 2020-24 δ by quartile −0.04, −0.08, −0.15, −0.25 pp (SE 0.07,
0.04, 0.05, 0.08; pre slopes within ±0.01/yr), −0.15 to −0.17 pp per pp across bins, −0.19 (0.07) across points, and
**−0.40 (0.07) per pp within pairs** (pair FE; within-pair bins −0.20 DL to −0.29 length-weighted), i.e. along a given
boundary the segments with the larger local gap narrowed by more. Levels in 2017 scale with the local gap within pairs
where they barely do across pairs: log home value −0.23 (0.05) per pp within vs −0.11 (0.05) across points; log income
−0.21 (0.05) vs −0.04 (0.04); sale price −0.38 (0.07) vs −0.14 (0.08); owner share −7.2 pp (1.9) vs −5.1 (1.9); nominal
rate +0.45 (0.09) vs +0.02 (0.27); assessment ratio +0.07 (0.10) within vs +0.58 (0.29) across (the across-pair ratio
differences are state assessment regimes, the within-pair rate differences are nominal rates). Changes 2020-24 per pp of
local D: sale price +0.06 (0.06) across points, **+0.11 (0.05) within pairs** (top within-pair quartile +0.013 to +0.029
with a −0.007/yr pre slope); hedonic index +0.05 (0.04) / +0.07 (0.03) within (but the within top bin has a −0.009/yr pre
slope, so it is a reversal); spending per pupil −0.014 (0.016) / −0.044 (0.026) within; owner share +0.3 pp (0.4) /
−1.3 (0.8) within; home value +0.6% / −3.9% (1.6) within; pupils, income, population, assessment ratio, nominal rate:
nothing. The bin with D < 0 (local sign opposite to the pair's, 207 points in 13 pairs) has a rate level of −0.15 pp and
a 2020-24 change of −0.08 (0.13): no reversal of the narrowing where the local gap runs the other way. The level
dose-response of the rate on itself is 1.00 by construction under length weights (0.94–0.97 under DL), the sanity check.

![dose-response bins](c53_dose_response.png)

**3. Precision summary, core outcomes** (`c53_precision_summary.csv`; 2020-24 means; δ: `39` pooled with county-cluster
SE, adaptive b30 with population and DL pair weights and the between-pair SE; contrast: `40` h = 15 equal pairs with
county-cluster SE, adaptive pair blocks (40's groups and own local D) and segment blocks under DL with between-block SE):

| outcome | δ 2020-24: 39 | adaptive, population | adaptive, DL | contrast: 40 | pair blocks (40's) | pair blocks (local D) | segments |
|---|---|---|---|---|---|---|---|
| effective rate, pp | −0.320 (0.089) | −0.223 (0.083) | −0.113 (0.026) | −0.227 (0.066) | −0.115 (0.055) | −0.141 (0.052) | −0.151 (0.060) |
| log spending per pupil | −0.033 (0.017) | −0.017 (0.013) | −0.004 (0.010) | −0.037 (0.021) | −0.028 (0.019) | −0.016 (0.019) | −0.026 (0.020) |
| log pupils | +0.029 (0.013) | +0.012 (0.013) | −0.002 (0.007) | +0.021 (0.020) | −0.005 (0.014) | −0.008 (0.014) | −0.003 (0.014) |
| log median sale price | +0.057 (0.037) | +0.024 (0.029) | +0.010 (0.020) | +0.047 (0.065) | +0.036 (0.032) | −0.007 (0.041) | +0.007 (0.040) |
| hedonic price index | +0.045 (0.038) | +0.002 (0.025) | −0.003 (0.017) | −0.007 (0.067) | +0.031 (0.035) | +0.010 (0.035) | +0.016 (0.034) |
| log assessment ratio | −0.093 (0.058) | −0.056 (0.043) | −0.026 (0.024) | −0.012 (0.062) | −0.009 (0.049) | −0.031 (0.047) | −0.039 (0.048) |
| log nominal rate | −0.008 (0.054) | +0.004 (0.026) | +0.001 (0.020) | +0.025 (0.072) | +0.005 (0.043) | 0.000 (0.042) | +0.006 (0.040) |
| log home value | −0.009 (0.017) | −0.015 (0.013) | −0.009 (0.008) | −0.009 (0.021) | +0.005 (0.016) | −0.001 (0.016) | 0.000 (0.017) |
| log income | −0.016 (0.015) | −0.007 (0.011) | −0.003 (0.009) | +0.016 (0.020) | +0.004 (0.017) | +0.007 (0.017) | +0.005 (0.017) |
| log population | −0.008 (0.007) | −0.018 (0.006) | −0.010 (0.005) | −0.022 (0.036) | +0.003 (0.010) | −0.001 (0.010) | −0.004 (0.010) |
| owner share | −0.003 (0.003) | +0.002 (0.003) | −0.002 (0.003) | +0.011 (0.008) | +0.011 (0.006) | +0.010 (0.006) | +0.010 (0.005) |

What the estimator changed: nothing in sign; the rate narrowing is 0.7 (population) to 0.35 (DL) of `39`'s because the
local fits re-weight within pairs and the DL weights sit on the low-variance Southern pairs; the pupils and spending
effects of `39` (t 2.2 and −2.0) are 0.9 and −1.3 t under the adaptive estimator and 0 under DL; the price gain of `39`
(+0.057, t 1.5) is +0.024 (t 0.8); the rate-gap contrast is the only one that holds across all blockings (t −2.1 to −2.7
against `40`'s −3.4, with `40`'s SE being the county-cluster one); the spending contrast is −0.016 to −0.028 (t 0.8–1.5)
against `40`'s −0.037 (t −1.8); the price contrasts are 0 with local-D or segment blocks. The adaptive SEs are 0.6–0.9 of
`39`'s for the δ series under population weights (the estimand-preserving one) and 0.3–0.6 under DL (a different
estimand), and 0.5–0.9 of `40`'s for the contrasts.

- **Check (iteration 3):** flags all-boundary δ DL 2 of 40 (eff, lhu); population 2 (eff, perfrl); equal-weight contrasts
  with local-D pair blocks 2 (eff, aid_sh); dose-response 2,182 points / 67 pairs, rate δ 2020-24 per pp of local D −0.187
  (0.066) across points, −0.400 (0.073) with pair FE; sale-price level −0.384 (0.069) per pp within pairs; precision table
  rate: 39 −0.320 (0.089), adaptive population −0.223 (0.083), DL −0.113 (0.026).

### Addition, same night (iteration 4): the within-pair dose-response with an independent treatment measure

The within-pair slope of the rate narrowing on the local D (−0.40 pp per pp above) shares sampling error between the
binning variable (the local 2017 rate discontinuity) and the outcome (the rate's δ anchored at 2017). Three fixes at the
same b30 points (2,182 with Kish n ≥ 10 per side, 67 pairs; `c53_dose_independent.{csv,txt}`, `c53_D_reliability.csv`):
(a) D from the 2014-16 levels (mean of three yearly local fits, no year in common with δ); (b) a split sample by a
deterministic hash of the tract id, half A giving D(β, 2017) and half B the rate's δ series (HC1 SEs; for the other
outcomes the δ is the full-sample one, so half the tracts are shared but the noise is in a different variable);
(c) D from the nominal rate (bill / AV) 2016-17. Point-level slopes of the 2020-24 mean local δ on D, SE clustered by pair:

| per pp of local D, within pairs (pair FE), length \| DL weights | current (2017, same sample) | (a) 2014-16 | (b) split sample | (c) nominal rate |
|---|---|---|---|---|
| effective rate, pp | −0.40 (0.07) \| −0.32 (0.07) | −0.25 (0.07) \| −0.21 (0.06) | **−0.26 (0.10) \| −0.27 (0.10)** | −0.10 (0.10) \| −0.03 (0.08) |
| log median sale price | +0.11 (0.05) \| +0.13 (0.02) | +0.05 (0.04) \| +0.10 (0.02) | +0.10 (0.05) \| +0.13 (0.02) | −0.01 (0.05) \| +0.04 (0.04) |
| hedonic index | +0.07 (0.03) \| +0.08 (0.02) | +0.04 (0.03) \| +0.07 (0.02) | +0.06 (0.02) \| +0.08 (0.02) | +0.00 (0.04) \| +0.04 (0.03) |
| log spending per pupil | −0.044 (0.026) \| −0.039 (0.022) | −0.036 (0.025) \| −0.031 (0.021) | −0.031 (0.026) \| −0.027 (0.021) | −0.050 (0.027) \| −0.043 (0.024) |
| owner share | −0.013 (0.008) \| −0.007 (0.006) | −0.013 (0.008) \| −0.007 (0.006) | −0.013 (0.010) \| −0.008 (0.006) | +0.006 (0.010) \| +0.004 (0.006) |
| across points (no FE), rate | −0.19 (0.07) \| −0.18 (0.06) | −0.13 (0.06) \| −0.14 (0.05) | −0.17 (0.08) \| −0.23 (0.05) | +0.03 (0.03) \| +0.04 (0.02) |

About a third of the within-pair rate slope was shared sampling error: the split-sample and the 2014-16 versions give
**−0.21 to −0.27 pp per pp** (2.6–3.6 SE), which is the number to quote (the split sample is the clean design; the 2014-16
version confirms it with the full sample). The price and spending slopes barely move (sale price +0.10 to +0.13, hedonic
+0.06 to +0.08, spending −0.03 within pairs under (b)), because their noise is in a different variable from D's. The
nominal-rate version (c) is a different treatment: across pairs the nominal-rate discontinuity is uncorrelated with the
effective-rate one (r = 0.01; within pairs 0.46), and on it the rate narrowing is 0 (−0.03 to −0.10), i.e. the
narrowing follows the effective-rate gap (assessment and price), not the statutory-rate gap.

Reliability of the local D by Kish-n class (min of the two sides; raw \| within pair): correlation of the 2014-16 and
2017 versions 0.91 \| 0.68 (10-30, 906 points), 0.94 \| 0.90 (30-60, 1,149), 0.96 \| 0.97 (60+, 127), 0.94 \| 0.87
overall; between the two half-samples 0.85 \| 0.49, 0.89 \| 0.86, 0.98 \| 0.98, 0.88 \| 0.78 overall; SD of D(2017)
0.58 pp against a mean half-sample SE of 0.19. Within-pair variation of D is reliable above 30 effective tracts per side
and only half reliable in the 10-30 class, which is where the sampling-error share of the current slope comes from.

- **Check (iteration 4):** rate within-pair slope (b) −0.259 (0.098) length / −0.268 (0.098) DL; (a) −0.252 (0.069) /
  −0.206 (0.064); cor(D_2014-16, D_2017) 0.935 overall, cor(half A, half B) 0.884; nominal-rate D vs effective-rate D
  r = 0.008.
