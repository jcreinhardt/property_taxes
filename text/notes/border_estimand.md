# The border estimand: what we are estimating when we compare discontinuities across boundaries

*2026-11-02. Working note for the state-border designs (code/designs/border_rd/37–40).*

## 1. Objects

- **Space and time.** A location is `s = (x, y)`. `B` is the set of state-boundary points. Each location has a nearest boundary
  point `β(s) ∈ B`, a signed distance `r(s)` to it, and a state pair `p(s)`. Years `t ∈ {2012, …, 2024}`; the reference year is 2017.
- **The tax rate surface.** `τ(s, t)` is the effective property tax rate (bill / value) at `s` in `t`. It is a function on the plane
  that jumps along `B`.
- **The treatment: the rate discontinuity.** At a boundary point `β` define the two one-sided limits and their difference
  `D(β, t) = τ(β⁺, t) − τ(β⁻, t)`, where the `+` side is the side with the higher rate in 2017, so `D(β, 2017) ≥ 0` by convention and
  `H(s) ∈ {0, 1}` marks the high side. `D(·, 2017)` is the pre-period treatment intensity; `D(·, t)` for `t > 2017` is itself an outcome
  (the gap narrowed).
- **Outcomes.** `Y_n(s, t)` for outcomes `n = 1, …, N` (prices, assessment ratios, bills, revenue and spending per pupil, pupils,
  test scores, income, tenure, population, moves, rents …). Each has its own boundary discontinuity
  `Δ_n(β, t) = Y_n(β⁺, t) − Y_n(β⁻, t)` and its change since the reference year, `δ_n(β, t) = Δ_n(β, t) − Δ_n(β, 2017)`.
  `δ_n(β, t)` is the difference in discontinuities at one boundary point.
- **A measure on the boundary.** Averages over `B` need a weight `w(β)`: boundary length, population or parcels within a bandwidth,
  or equal weight per state pair. The estimand depends on it; so does the question (households vs jurisdictions).

## 2. Estimands

**Continuous (postponed).** The averaged marginal effect of the initial gap on the change in the outcome discontinuity,

    θ_n(t) = ∫ ∂E[δ_n(β, t) | D(β, 2017) = d] / ∂d  dF_w(d),

identified under the assumption that the change in the discontinuity absent the gap effect is the same at every level of `D`
("parallel changes across treatment levels"; with a linear specification `δ_n(β, t) = a_n(t) + θ_n(t) D(β, 2017) + e_n(β, t)`,
`E[e | D] = 0`). Pre-period `θ_n(t)`, `t < 2017`, must be zero. The linear version is estimable by the across-pair regression of
`δ̂_n(p, t)` on `D̄_p` (37b / 38 already run it); non-linear versions bin `D` (dose-response). Left for later.

**Discrete.** Group boundaries by the 2017 gap: `G(β) = 1{D(β, 2017) > m}` with `m` the median over `B` under `w`. The estimand is the
effect on the change in the outcome discontinuity of being a high-gap boundary,

    ATT_n(t) = E[δ_n(β, t) | G = 1] − E[δ_n^{(0)}(β, t) | G = 1],

where `δ_n^{(0)}` is the change the high-gap boundary would have shown with a low gap. Identification: parallel changes in
discontinuities across groups, `E[δ_n^{(0)}(β, t) | G = 1] = E[δ_n(β, t) | G = 0]`, so `ATT_n(t) = E[δ_n | G = 1] − E[δ_n | G = 0]`.
This is a triple difference (side × year × group) on boundary limits, and it is weaker than the assumption the single-pair design
needs (parallel trends across the line within each pair): common post-2017 shocks to "the high-rate side of a state line" cancel.

**Block assignment.** `D(β, 2017)` varies along a boundary (NJ–NY differs between the New York suburbs and upstate). Assigning
boundary points individually to groups would split pairs, make `G` a function of local noise in `τ`, and leave nothing to cluster
on. So the block is the state pair: `D̄_p = ∫_{B_p} D(β, 2017) w(β) dβ / ∫_{B_p} w`, `G_p = 1{D̄_p > m}`, inference at the pair level
(≈ 75 pairs with enough tracts on both sides, ≈ 37 per group). Finer contiguous blocks (pair × metro segment) are possible but
reduce the number of clusters below what pair-level inference tolerates.

**What ATT_n(t) is and is not.** It is the extra change at the line in high-gap pairs relative to low-gap pairs. It is not the
effect of the rate gap on levels (sorting in levels is the equilibrium we condition away by differencing against 2017), and it is
not the effect of the SALT cap unless the gap is the cap's bite: 40 of 75 pairs have the high-rate side also as the high-exposure
side, so the same estimand with `G` defined on the exposure gap is the cap version, and the two should be reported together.

## 3. Estimation of ATT_n(t)

**Step 1, discontinuities per pair and year.** For each outcome `n`, pair `p` and year `t`, a local-linear RD at the line with a
bandwidth `h_n` chosen once per outcome (MSE-optimal on the pooled 2017 level, or on the 2013–17 change) and held fixed across
pairs, years and groups: the outcome's conditional variance in distance is what sets `h_n`, and a common `h_n` keeps the series
comparable. Estimate the change directly rather than as a difference of levels: run the RD on the within-tract change
`Y_n(i, t) − Y_n(i, 2017)`, which removes tract effects and gives the right standard error. This yields `δ̂_n(p, t)` with standard
error `σ̂_n(p, t)` (clustered by county within the pair, or heteroskedasticity-robust).

**Step 2, aggregate within group and contrast.**

    ATT̂_n(t) = Σ_{p: G_p = 1} ω_p δ̂_n(p, t) / Σ_{G_p = 1} ω_p  −  Σ_{p: G_p = 0} ω_p δ̂_n(p, t) / Σ_{G_p = 0} ω_p.

The weights are the choice to make explicit:
- `ω_p = 1 / σ̂_n(p, t)²` (inverse variance) is the efficient estimator if `δ_n(p, t)` is the same for every pair in the group.
  When effects are heterogeneous it changes the estimand: precise pairs are the dense, populous ones, so it is close to
  tract-weighting and is dominated by NJ–NY, NJ–PA, IL–IN. Use it as the precision benchmark and, for inference under
  heterogeneity, add a between-pair variance component (random-effects meta-analysis: `ω_p = 1 / (σ̂_p² + τ̂²)`).
- `ω_p = population_p` (or parcels) answers the household question; `ω_p = 1` the jurisdiction question. Report both next to the
  inverse-variance estimate; disagreement between them is itself informative (it says the effect differs by pair size).
- Variance of the contrast: `Σ ω_p² σ̂_p² / (Σ ω_p)²` in each group, summed (the two groups are disjoint sets of pairs), plus `τ̂²`
  terms under random effects; or, equivalently and more simply, the one-step regression below with standard errors clustered by pair.

**One-step equivalent.** On tract-level data within `h_n` of the line,

    ΔY_n(i, t) = μ_{p, t} + γ_n(t) H_i + ATT_n(t) H_i G_p + f_t(r_i) H_i + g_t(r_i) (1 − H_i) + e_{i, t},

for each `t ≠ 2017`, with `ΔY` the within-tract change since 2017, `f_t, g_t` linear in distance (the local-linear part), kernel
weights in distance times the pair weight `ω_p / n_p`, and standard errors clustered by pair. `γ_n(t)` is the low-gap group's
difference in discontinuities, `ATT_n(t)` the contrast. With a uniform kernel and no distance terms this collapses to the triple
difference of cell means.

**Pre-test and adjustments.** `ATT_n(t)` for `t = 2013, …, 2016` is the balance test in changes: it must be flat. Where it is not
(home value and income are, from 37/38: they were already diverging faster across the line in high-gap pairs), the options are
(i) a pair-specific linear pre-trend removed before aggregation, (ii) the density-selected pairs, where the pre-trend is absent,
(iii) conditioning on pair covariates `X_p` (density, metro, region, 2017 levels) by regression adjustment of `δ̂_n(p, t)` on `X_p`
within group, or by reweighting low-gap pairs to the high-gap covariate distribution (a propensity of `G_p` given `X_p`, 75
observations, so coarse). Report the pre-slope of the contrast next to every post estimate.

**Multiple outcomes.** `N` outcomes × `T` years × groupings: control the family-wise rate (Holm across outcomes within a year, or
a pre-registered index per theme: public finance, public goods, schooling, sorting, Tiebout) and read the flat-pre / moves-post
pattern across the whole set rather than single cells.

## 4. What is already in place

37 (trend balance), 38 (weights; pooled signed-gap design), 39 (yearly discontinuities, all outcomes) and 40 (grouped
difference in discontinuities with outcome-specific `h_n`, equal and tract weights, balance in changes by group) implement
steps 1–2 with pair-level blocks and `m` the median of `D̄_p`. Not yet done: inverse-variance and population weights in 40's
contrast, the random-effects variance, the covariate adjustment, and the continuous estimand beyond the linear slope.
