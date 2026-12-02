# Parcel-level border event studies: outcomes, model, estimator, compute

*2026-11-03. Design note for the next generation of the state-border designs. CoreLogic parcel-level outcomes only;
HMDA, Data Axle, Altos, ACS, F-33 and SEDA follow the same template at their own unit later. Companion to
`border_estimand.md` (the estimand and the aggregation across boundary points).*

## 1. Units

Nothing is pooled to tracts. Three unit types, all keyed by parcel `i` (CoreLogic `clip`) with a fixed location:

- **Parcel-year** `(i, t)`, `t = 2012 … 2024`: for the sale and turnover indicators. Universe = every residential parcel
  (pic 10, 11; condos included, no new construction in the year of completion) within 30 miles of a state line.
- **Sale event** `(i, t)`: parcel-years with an arm's-length residential sale (one per parcel-year, the earliest deed's price).
  Carries the roll values of tax year `t − 1` and `t`.
- **Repeat-sale pair** `(i, t0, t1)`: consecutive sale events of a parcel. Only for the repeat-sales price index.

Location: the parcel's own coordinates (`parcel_level_latitude / longitude`, present for ~99% of parcels). Each parcel gets its
**boundary points** `β_k` within reach (a deterministic grid along every state line at spacing ≈ `h_B / 3`, about 5 km; the 10 km grid of `border_rd/41` is the coarse version), its
**signed perpendicular distance** `r_i` to the state line (positive on the side with the higher 2017 effective rate at that
point, `H_i = 1[r_i > 0]`), its along-boundary position `s_i`, and its state pair. Neighbourhoods of adjacent points overlap; the inference in §4 accounts for it.

## 2. Outcomes and how to build them

All from one cluster pull (`m_border_parcels.sql`, below). `bill_t`, `av_t`, `mv_t` are the roll of tax year `t`; `p_t` the price.

| # | outcome | unit | construction | why this form |
|---|---|---|---|---|
| 1 | **effective rate at sale** `e_it` | sale event | `bill_{t−1} / p_t`, in percent; trimmed to 0.05–10% and at the state-year 1/99 percentiles of `log e` | the roll of `t − 1` was set before the sale, so the bill is not yet reset to the price (CA, KY, OK, SC, FL, GA, TX reset at `t` or `t + 1`); `p_t` is the market value the household actually faces. Alternative `bill_t / p_t` kept as a column for the no-reset states |
| 2 | **assessment ratio at sale** `a_it` | sale event | `av_{t−1} / p_t`; and `mv_{t−1} / p_t` where the assessor's market value is delivered | the pre-sale valuation against the price; `log e = log(bill/av) + log a` by construction |
| 3 | **nominal rate at sale** `ν_it` | sale event | the tax-area cell's median-regression slope of `bill` on `av` **in the sale year `t`**, `ν_{c(i), t}` (cell × homestead group, `build/corelogic/12`): a sale does not change the cell's statutory rate, so the same-year rate is the right one and avoids the lag; `ν_{c(i), t−1}` is kept as a secondary column for the decomposition of outcome 1. **Restricted to cells where the fit works**: ≥ 30 fitted parcels and ≥ 80% of them within 2% of the fitted bill (`|bill − a − ν·av| / bill < 0.02`); otherwise NA | the parcel's own `bill/av` includes exemptions and flat charges; the cell slope is the statutory rate the jurisdiction set. The quality rule keeps the decomposition `log e = log ν_{t−1} + log a + log(bill_{t−1} / (a + ν_{t−1}·av_{t−1}))` honest (the last term is the parcel's exemption residual, also kept as an outcome) |
| 4 | **log bill, log AV at sale** | sale event | `log bill_{t−1}`, `log av_{t−1}` | the levels behind 1 and 2: whether a rate gap closes through bills or through prices |
| 5 | **arm's-length sale** `s_it` | parcel-year | 1 if the parcel has an arm's-length residential sale in `t` (`primary_category_code = 'A'`, not interfamily, price > 10k), else 0; parcel-years before the parcel's first roll appearance are NA | the sales rate; its discontinuity in `t` is the difference in the probability of selling |
| 6 | **turnover** `u_it` | parcel-year | 1 if any owner-transfer deed in `t` (arm's-length or not: foreclosure, interfamily, quitclaim …), else 0 | all ownership changes |
| 7 | **log sale price** `log p_it` | sale event | arm's-length, price 10k–20m, no new construction, no distress | the raw price discontinuity; composition not held fixed |
| 8 | **repeat-sales price index** | repeat pair | side × year effects `θ_{H,t}` from `log p_it = α_i + θ_{H_i,t} + (slope terms) + ε` on parcels with ≥ 2 sales in the window; the discontinuity in `t` is `θ_{1,t} − θ_{0,t}`, identified only relative to 2017 (parcel effects absorb side-specific levels) | the price change of the same house: the BMN index by side, with the event-study normalisation built in |
| 9 | **hedonic price index** | sale event | `log p_it = X_i β_t + θ_{H_i,t} + (slope terms) + ε` with year-specific coefficients on living area, age, lot, beds, baths, type, missing dummies (the `l_price_indices.R` hedonic form) | the price of a fixed bundle; `β_t` lets the price of characteristics drift, so the side effect is net of what sells on each side in each year |

Outcomes 1–4 and 7 exist only in sale years, so their yearly discontinuities are discontinuities among sellers; outcome 5 is
the selection equation and is reported next to them.

## 3. The model

*Revised 2026-11-03 to follow the `boundary-rd` skill (Cattaneo, Titiunik & Yu 2025 post-aggregation): the first draft used
pointwise, year-specific MSE-optimal bandwidths and bandwidth-dependent weights, which bias the aggregate and its intervals.*

**Evaluation points.** A deterministic grid of boundary points `β_k` along every state line with spacing about `h_B / 3`
(5 km for the bandwidths we expect; never random sampling, which only adds Monte Carlo noise). Each unit enters the local fit
of every point within the along-boundary kernel, so neighbourhoods overlap; the unit's perpendicular signed distance `r_i`
and its along-boundary position `s_i` (arc length of its foot point) are computed once on an equal-area projection (Albers)
with a k-d tree against the boundary segments.

**Local fit at a point.** For outcome `n`, point `b`, year `t`, a local-linear fit in the perpendicular distance with a kernel
in both directions:

    Y_it = α_bt + δ_bt H_i + β⁻_bt r_i (1 − H_i) + β⁺_bt r_i H_i + ε_it,
    weight K(r_i / h_n) · K((s_i − s_b) / h_n),  K triangular,

so `δ_bt` is the discontinuity at `b` in `t` and the curve `δ_{·t}` is the effect along the boundary. The **event-study
coefficient** is `Δ_bt = δ_bt − δ_b,2017`; for parcel-year indicators the fit is run on the within-parcel change
`Y_it − Y_i,2017` directly (the differenced surface is smoother, a larger `h` works, and parcel clustering is built in).

**Aggregate.** With weights `w(b)` fixed in advance (§4),

    Δ_t = Σ_b w_b Δ_bt / Σ_b w_b,

the weighted boundary-average treatment effect of CTY. The gap contrast of `border_estimand.md` §3 regresses `Δ_bt` on the
point's own 2017 rate discontinuity `D_b`, measured on an independent 50% half of the parcels (so that the noise in `D_b` is
not the noise in `Δ_bt`): linear, by quartile of `D_b`, and above / below the median. No point is assigned to a state-pair
group; each carries its own `D_b`. Segments without support on both sides (water, empty land, fewer than 30 units within
`h_n` on a side in the reference year) are dropped from the aggregate and the dropped length is reported as part of the
estimand.

## 4. The estimator

**Bandwidth: one per outcome, the same at every point and in every year.** The target is the aggregate `Δ_t`, not the
pointwise `δ_bt`. Pointwise-optimal bandwidths (rate `n^{−1/6}`) leave a bias that does not average out along the boundary
while the variance does, so the averaged estimate has bias of order `n^{−1/3}` against a standard error of order `n^{−5/12}`
and naive intervals undercover. The aggregate wants the one-dimensional rate `n^{−1/5}`: CTY's

    h_B = ( V̄_B / ( (2p + 2) · B̄_B² · n ) )^{1/(2p+3)},   p = 1,

with `V̄_B` and `B̄_B` the weighted boundary averages of the local variance and bias constants (pilot quantities from the
binned sums, smoothed along arc length). `h_{B,n}` is chosen once per outcome on the pooled 2016–17 level (sides may differ,
`h⁻_n`, `h⁺_n`, but each is fixed across points and years), and **held fixed across all years**: the pre-period placebos must
target the same object as the post-period estimates. As a robustness check, the spatially varying rule of the skill's §3,
`h(b)³ = w(b) V(b) / (4 n S |B(b)|)` solved by fixed-point iteration on `S` with the inputs smoothed along arc length.
Pointwise MSE-optimal bandwidths (per point, side and year) are computed only to draw the curve `δ_bt`, never aggregated.
Reference implementation: `rd2d` (CRAN) with a single `h_B` on the effective rate for a handful of pairs; our closed form
must reproduce it before anything else is run.

**Weights are the estimand, fixed at baseline.** `w(b)` = the 2016 density of units per km of boundary at `b`, estimated with
its own fixed kernel (not the RD bandwidth), for the "average border household" estimand; uniform per unit of length as the
"average border point" estimand, reported alongside. Never units within the RD bandwidth (∝ `f·h²`, depends on the tuning),
never post-2016 density (migration is an outcome), and inverse-variance weights only for the test that `δ_bt = 0` everywhere.

**Sufficient statistics on bins.** Within a point and side the local-linear fit needs only `Σ K`, `Σ K r`, `Σ K r²`,
`Σ K y`, `Σ K r y`, `Σ K y²`. Bin units by (point, side, 0.1-mile perpendicular bin, 1-km along-boundary bin, year) in one
DuckDB `GROUP BY` and store `n`, `Σr`, `Σr²`, `Σs`, and per outcome `Σy`, `Σry`, `Σy²`, `n_y`. Every fit for any `h` is a
weighted sum over bins; the parcel data are touched once. With `h` shared across years and outcomes, the **hat weights do
not depend on Y**: the sparse (points × bins) weight matrix is built once per outcome type and all years, outcomes and
placebos are one sparse matrix product.

**Inference.** The aggregate is linear in the data, `Δ̂_t = Σ_i ω_i Y_it` with `ω_i = Σ_b w_b ω_bi`, so its variance is
`Σ_c (Σ_{i∈c} ω_i ε̂_it)²` over clusters `c` = county pairs (parcels nested in them; this is CTY's double-integral formula
and it handles the overlap of neighbourhoods). Robust bias correction: estimate with `p = 1` at `h_B`, build the t-statistic
with `q = 2` at the same `h_B`. A multiplier bootstrap on `ω_i ε̂_i` gives uniform bands for the curve `δ_bt` and for the
event-study path `Δ_t, t = 2013 … 2024` jointly, which is also the multiple-testing control across years. Honest
(Armstrong–Kolesár) intervals with a curvature bound calibrated from the pre-period placebo jumps as a check.

**Index outcomes** (8, 9, 11, 12). The parcel or unit effects cannot be binned away, so these run per point with `fixest`:
`log p ~ r:H:year | uid + H^year` (hedonic: `+ X:year`) on the units within `h_{B,n}` of the point and the along-boundary
kernel, weights as above. One fit per point gives all years; ~2,800 fits of 2k–50k rows, under a second each. The
discontinuity path `θ_{1,t} − θ_{0,t}` is identified relative to 2017 by construction. Aggregation and inference as above
with `ω` taken from the fixest hat matrix of the `H × year` terms (or, simpler, the between-point variance with county-pair
clusters and the bootstrap over points).

## 5. Compute budget

**Cluster pull (SOM, one batch job, the only expensive step).** `m_border_parcels.sql`:
1. Parcels within 30 miles of a state line: from the 2016 roll's coordinates and the TIGER state lines (DuckDB spatial;
   or the parcel's tract from the existing `iv_tract_side_ownstate` list of border tracts, then exact distance from the
   coordinates). The 1% building sample (`border1`, 248k parcels within its rule) implies **≈ 25m parcels** in full.
2. Parcel file (one row per parcel): clip, lat, lon, state, fips, tract, tax-area cell, pic, living area, lot, year built,
   beds, baths; nearest point, `r`, side; and two 13-bit masks: arm's-length-sale years and any-deed years. ≈ 25m rows,
   ~2 GB in parquet.
3. Sale-event file: every arm's-length residential sale 2012–2024 of those parcels with `bill, av, mv, hs, cell` at `t − 1`
   and `t`, the cell's median-regression slope and fit quality at `t − 1` (from the cell fits; the fits themselves are a
   per-cell-year job that already exists for 2016 and extends to 2012–2024 on the same fit-sample logic), price, deed flags.
   ≈ 7m sales (a quarter of the 45m national arm's-length sales), ~0.5 GB.
4. Repeat pairs are derived on the laptop from 3.
Runtime: one scan per roll year over `cl.tax` restricted to the parcel list (the `m_sale_roll` pattern took 4 min per
year on 16 CPUs), plus the deed scan and the cell fits: **about 1–2 hours** of a 16-CPU / 128 GB job.

**Laptop.** The binning query over 25m parcels × 13 years (parcel-year indicators are expanded from the bit masks inside
the query, never stored) and 7m sale events: DuckDB, 2–5 minutes, in memory if the 12 GB limit and the per-state loop of
`assessment_lag/02` are kept. The RD fits on the binned table: 2,800 points × 2 sides × 13 years × 9 outcomes × a pilot and a
final bandwidth ≈ 1.3m two-parameter fits, vectorised in data.table, **under a minute**. Repeat-sales and hedonic fits as
above, **5–10 minutes**. Aggregation, dose-response, figures: seconds. A full rerun with a changed bandwidth rule or outcome
definition is therefore a coffee break, not an overnight job; the bottleneck is the one-time pull.

**Disk.** The laptop has ~1 GB free; the pull adds ~3 GB and the binned table ~3 GB. `data/corelogic/corelogic.db` (23 GB,
an unused deed extract) has to go first, or the files stay on SOM and the binning runs there (also fine: it is one query).

## 6. Choices still open

- Distance: planar perpendicular distance to the nearest state-line segment (fine at 30 mi) vs. great-circle; road distance is
  not needed at parcel level.
- Grid spacing `h_B / 3` is set after `h_B` is known (5 km is the planning value); coastal and sparse segments without 30 units
  on a side are dropped from the aggregate and their boundary length reported.
- Whether the 2017 reference for the sale-event outcomes should be the 2016–17 average (2017 alone is one year of sales per
  point; with the floor at 30 sales the reference discontinuity is noisy). The repeat-sales index does not have this problem;
  for the effective rate at sale the parcel's own previous sale is a candidate baseline (the differenced-surface form of §3).
- Nominal-rate quality threshold (80% within 2%) to be calibrated on the 2016 cell fits before it is fixed.

## 7. Altos rental listings (unit level; Bouchet only)

Unit = a rental listing `u` (`unit_id` = address + unit hash; UUID from 2018, so links across the 2017/2019 id break go
through the address string, coordinates, type and bedrooms, as in `build/altos/03`). Location = the listing's coordinates.
The unit × month median asking rent (`altos_unit_month.parquet`, ~200m rows on Bouchet) collapses to **listing-years**:
unit × year with the median monthly rent over the months listed, type, beds, baths, floor size, year built.

| # | outcome | unit | construction |
|---|---|---|---|
| 10 | **log asking rent** | listing-year | `log` of the unit-year median rent (200–20,000 $/month); the raw rent discontinuity, composition not held fixed — the mirror of 7 |
| 11 | **repeat-listing rent index** | repeat listing pair | `log rent_ut = α_u + θ_{H_u,t} + (slope terms) + ε` on units listed in ≥ 2 years in the window; discontinuity `θ_{1,t} − θ_{0,t}` relative to 2017 — the mirror of 8 (Bailey-Muth-Nourse by side; exact-zero changes dropped as in `03`) |
| 12 | **hedonic repeat-listing index** | repeat listing pair | the same within-unit model with the year effects interacted with the unit's observables: `log rent_ut = α_u + θ_{H_u,t} + X_u γ_t + ε`, `X` = type, beds, baths, log floor size, age; the side × year effects are then the rent change of a reference unit, and `γ_t` absorbs the drift in what repeat listings are — the mirror of 9 |

Caveats carried from the Altos notes (§4.41 of the data notes): coordinate coverage falls to 47–66% in 2018–20 (a listing
without coordinates cannot be assigned to a point; report the share by side and year), apartments' share rises after 2018,
and 2017 → 2019 repeat links are address-based.

## 8. Data Axle households (address level; Bouchet only)

Unit = an address `a` (the Data Axle address key: street, number, unit, ZIP; `location_id`). Location = the address's
coordinates (re-geocoded for 8–9% of addresses in 2017 → 19 and 29% in 2020 → 21: use the modal coordinate over the years,
and keep the address if its coordinates never move by more than 500 m, else NA). One file per year (annual files; the file
timing of the `dataaxle` skill applies).

| # | outcome | unit | construction |
|---|---|---|---|
| 13 | **household turnover** | address-year | 1 if the **primary** `family_id` at the address in file `t` differs from the primary `family_id` at the same address in file `t − 1` (the address-level move-out of the data notes §3; 98% agreement with a surname change), 0 if the same, NA if the address is absent from either file. Addresses must be good addresses (street, number, `dpbc`) |

Restricted to residential addresses (the family record's dwelling type where available) within 30 miles of a state line.
Ownership and length-of-residence resets are not needed for the turnover indicator.

## 9. One file format, one estimator

Every source delivers two tables, so that `border_parcel/02_bin.R` and `03_rd.R` run unchanged on all of them:

- `units_<source>.parquet` — one row per unit: `uid` (string), `lat`, `lon`, `st`, `fips`, `tract`, the covariates for the
  hedonic (`type`, `beds`, `baths`, `sqft`, `year_built`, `lot`; NA where not applicable), and the indicator outcomes as
  year columns `ind_<name>_<year>` (0/1/NA) for `name ∈ {sale, turnover, hh_turnover}`.
- `events_<source>.parquet` — one row per unit-year with a measured outcome: `uid`, `year`, and the outcome columns
  (`eff_rate`, `eff_rate_t`, `ratio`, `ratio_mv`, `nominal` (year `t`), `nominal_ok`, `nominal_lag` (year `t − 1`), `exempt_resid`, `log_bill`, `log_av`, `log_price` for
  CoreLogic; `log_rent` for Altos). Repeat pairs are built from events by `uid` order.

Assignment to boundary points, signed distance and side are added to `units_*` by `00_points.R` (one function, KD-tree on
planar coordinates per state pair, exact perpendicular distance to the TIGER state-line segments), the same for all sources.

## 10. Treatment two: the after-deduction effective rate under pre- and post-TCJA rules (revised 2026-11-04)

*Replaces the first version of this section (cell-averaged marginal values on 2016 sales, `build/exposure/08-09`), which
averaged over income bins without matching on the house and reported marginal rather than average after-deduction rates.*

**Object.** For a parcel with market value `V` and bill `B`, owned by household `h`, the after-deduction bill under the federal
law of year `L` is `B − s_L(h, B)`, with the saving `s_L = T_L(SALT_h) − T_L(SALT_h + B)`, `T_L` federal income tax under law
`L`, `SALT_h` the household's other deductible state and local taxes (its state income tax). It is zero for a non-itemiser,
about `m·B` for an itemiser with marginal rate `m`, less if `B` pushes the household across the standard deduction or, under
2018 law, the $10k cap. The **after-deduction effective rate** is `e^net_L = (B − s_L) / V`. TAXSIM 35 computes `T_L` with
itemisation, the cap (2018 law), the AMT and phase-outs, so `s_L` needs two federal runs per household and law.

**(a) Matching parcels to hypothetical owners.** For parcel `i` in year `y` (PUMA from its tract, 2010 or 2020 vintage to match
the ACS year), the **K = 20 owner-occupier households of ACS year `y` in the same PUMA with the closest self-reported house
value** (`|log valueh − log V|`), weighted by `hhwt`, reweighted within income stub to the filing-status mix of the parcel's
SOI cell (ZIP × AGI stub if uncensored, else county, else state; SOI year `min(y, 2022)`). Each draw brings income by source,
filing status, dependents, age and imputed mortgage interest (`build/acs/02`).

**(b) Imputation.** Per draw: one TAXSIM run with its own state under law `y` gives AGI and state income tax `S`; `S` is
rescaled by `κ` = SOI cell mean of state and local income tax deducted / mean `S` among itemising draws of the PUMA × stub
(sales-tax deductions ignored). Then, federal-only, `T_L(κS + mortgage + other)` with and without the parcel's own `B`
(TAXSIM's `proptax` field carries `κS + B`, `mortgage` the draw's interest). Per parcel, draw-weighted means of: saving
`s_L`, itemiser probability (with `B`), marginal federal rate (`frate`, with `B`), and `e^net_L`.

**Outputs.** (a) Time series: a random sample of 20,000 arm's-length sales per year 2012–2024 (`V` = price, `B` = same-year
bill), law of the year (pre-TCJA rules through 2017, post-TCJA from 2018), ACS of the year (2023 households for 2024, which
lacks the mortgage imputation): mean `e`, `e^net`, `s`, itemiser share, marginal rate, by year, nationally and by state.
(b) Treatment: every 2017 parcel (2017 roll: `B`, `V` = assessor market value, else AV / statutory fraction, else the
repeat-sales-indexed last price) with ACS 2017 draws, under 2017 law and 2018 law (2017 incomes, pure rule change):
`Δe^net_i = e^net_2018 − e^net_2017`, decomposed into the itemisation channel and the cap. Its 2017 discontinuity at each
boundary point, `D^SALT_b`, is the second treatment.

**(c) Measurement error.** `Δ̂_i = E[Δe^net | V_i, B_i, PUMA, SOI cell, state law]` is a conditional-mean prediction, so the
error `Δ_i − Δ̂_i` is of **Berkson** type: uncorrelated with `Δ̂_i` by construction. In a regression of an outcome on `Δ̂`,
Berkson error does not attenuate the slope (it moves into the residual), and the discontinuity of `E[Δ̂]` at the line equals
that of `E[Δ]` as long as the prediction is unbiased on each side. Four things can break this, and each has a check:
1. **The conditioning model differs from the truth in a way that jumps at the line.** The house-value → income mapping is
   estimated within PUMA (PUMAs do not cross state lines) and the filing mix and state-tax level within SOI cells (side-
   specific), so genuine cross-border differences in who owns a $400k house are captured; what is not captured is
   within-PUMA sorting by income at a given house value that differs at the line. Check: discontinuity in the imputed AGI
   against the discontinuity in SOI ZIP mean AGI per return at the same points.
2. **Cell-level noise that does not average out.** The SOI cell values and `κ` are shared by all parcels of a ZIP stub, the
   draws by all parcels of a PUMA value band, so their sampling error is common within a point's neighbourhood: classical
   error at the point level, attenuating the dose-response on `D^SALT_b`. Splitting parcels into halves does not help, because
   the noise sits in the cells, not the parcels. Fix: instrument `D^SALT_b` with the jump in the independent simulated
   instrument of `build/exposure/06` (ACS only, no SOI) and report the reliability ratio.
3. **Mechanical correlation with the outcome.** `Δ̂_i` is proportional to `B_i / V_i`, and the effective-rate outcomes are built
   from the same bills and values. Noise in `B_2017 / V` then appears in treatment and outcome, with mean reversion after
   2017. Fix: build the treatment from the 2016 roll or from the half of the parcels not used for the outcome.
4. **Behaviour in the inputs.** Draws, `κ` and filing mix are pre-period (2017 ACS, SOI 2016–17), so post-2017 responses do not
   enter the treatment.
