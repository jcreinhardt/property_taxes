# SALT cap and interstate migration: estimated migration elasticities from the SOI state-to-state flows

2026-11-09. Code `code/designs/acs_itemizer/06, 10, 12, 16–18`; outputs `output/designs/acs_itemizer/18_post_logntr.{txt,csv}`
(headline), `17_post_diff.txt`, `16_es_diff.txt`, `12_rates_states.csv`. Background and the Diop & Green replication:
`text/reports/2026-11-06_acs_itemizer_migration.md` §4.5–5.1 and `notebook/2026-11-06-acs-itemizer-migration`.

## Revision (script 31, Moretti & Wilson form): pair fixed effects change the answer

Estimated as Moretti & Wilson (2017) estimate it, with the out-migration log odds ratio log(P_odt / P_oot) as outcome,
origin-destination **pair** and year fixed effects, the cap-induced change in the log net-of-tax differential
[Δln(1 − τ_d) − Δln(1 − τ_o)] × Post as regressor (2015–17 vs 2018–19) and three-way clustering, the SOI dyads give
η = 3.97 (0.91) per log unit; flow elasticity η(1 − P) = 3.96; **per-year stock elasticity 0.11 (95% CI 0.06 to 0.16)**
counting out-migration only, 0.22 (0.12 to 0.33) under their convention of a symmetric in-migration response (gross flow /
stock = 0.057). With their controls 0.09 (0.05 to 0.12). Other 46 origins 0.06 (0.02 to 0.11); big-four dyads 0.05
(0.02 to 0.07), 0.02 (−0.00 to 0.04) with controls. Event study, base 2017: pre-period coefficients within ±1.1 (SE
1.4–1.9), 2018 +1.8 (1.3), 2019 +5.6 (1.7).

What produces the difference from the ±0.5 intervals below is the pair fixed effect, not the log: on the same sample,
Post × x gives +3.97 (0.91) in log odds with pair + year FE and +3.88 (15.0) with origin + year FE and the regressor's main
effect (Diop & Green's fixed effects); in rates per 1,000 the same contrast is +3.52 (1.37) against +3.49 (10.4). Pair fixed
effects absorb the permanent CA/NY → FL/TX flows and cut the three-way standard error tenfold without moving the point
estimate; the coefficient is the same in the small, medium and large terciles of dyad size (3.8, 4.0, 4.0). The dyad
design's headline is therefore a per-year stock elasticity of about 0.1 (0.05–0.16), one 2019 coefficient at three SE
on a flat pre-period. The ACS individual-level design (origin × year FE, the head's own exposure) gives 0.00 ± 0.14, which
contains 0.1 but sits at its edge; that design does not use the cross-state variation the dyad design uses, and the two
are not estimates of the same parameter for the same population.

**ACS replication of the Moretti & Wilson form (script 32).** Same regression on ACS household-head flows (origin =
state a year ago, stayers = origin heads minus interstate out-movers, 22% of dyad-years have zero flow and drop; their
year = survey year − 1, so there is no 2019): η = 3.59 (2.68) with Post = 2018 and 4.41 (2.58) with Post = 2018 + 2020;
stock elasticity per year 0.09 (−0.04 to 0.22) and 0.11 (−0.02 to 0.23). Event study: 2011 −5.2 (2.9), 2012 −9.5 (3.5),
2013–16 −2.4 to −0.6, 2018 +1.8 (2.8), 2020 +5.2 (4.3). The point estimates match the SOI's (0.09–0.11 against 0.11), the
standard errors are three times larger (sampled flows), and the ACS pre-period is not flat.

**Diop & Green's specification with the log-odds outcome (script 33).** Time-varying ΔSALT, their controls, origin + year
FE, outcome log(flow / stayers), base 2017, all dyads: SOI 2018 +7.5 (White 1.6 | three-way 3.4), 2019 +8.6 (1.6 | 3.3) per
unit ΔSALT on a pre-period within ±1.4; ACS 2018 +8.0 (2.2 | 3.4), 2020 +7.7 (2.3 | 3.4), pre-period within ±1.6; Post ×
ΔSALT +6.1 (1.2 | 2.6) SOI, +7.6 (2.2 | 3.1) ACS. In log odds the two sources agree to the decimal; the ΔSALT main effect
is +10.7 and +10.2. These are per-unit coefficients on the time-varying regressor and carry its 2018 halving (scripts 27–30).

**Log odds on the post-itemisation rate-change differential, Diop & Green controls, three-way SE (script 34).** Per pp of
(ΔR_o − ΔR_d), base 2017, all dyads. SOI: with origin + year FE 2018 +0.013 (0.064), 2019 +0.051 (0.067), Post +0.023
(0.069), stock elasticity per year 0.05 (−0.25 to +0.36); with pair + year FE 2018 +0.011 (0.010), 2019 +0.043 (0.013),
Post +0.032 (0.007), stock 0.07 (0.04 to 0.10), pre-period −0.04 to −0.01. ACS: origin + year FE Post (2018) +0.032
(0.066), stock 0.06 (−0.19 to +0.31); pair + year FE +0.044 (0.031), stock 0.09 (−0.03 to +0.20), 2020 +0.037 (0.041);
ACS pre-period 2012 −0.09 (0.04). The pair-FE SOI estimate is the same as the Moretti & Wilson-form result above
(0.07–0.11 per year); with Diop & Green's fixed effects the interval is ±0.3 and uninformative.

**Check of the fixed-effect standard errors (script 35A).** On the 2015–19 SOI log odds the Post × ΔR coefficient is
+0.023 with origin + year FE and +0.032 with pair + year FE; the residual SD is 0.84 against 0.08 (R² 0.57 vs 0.996)
because the permanent dyad component of the log odds (levels from −10 to −3) is left in the residual by the first set and
absorbed by the second. That component is fully serially correlated, so the pair cluster carries it: SE by single cluster
dimension 0.005 (pair), 0.033 (origin-year), 0.045 (destination-year), 0.069 three-way, against 0.003 / 0.006 / 0.006 /
0.007 with pair FE. A long difference across the 2,435 dyads (mean log odds 2018–19 minus 2015–17 on ΔR, differenced
controls, origin FE, two-way origin + destination SE) gives +0.033 (0.008), the pair-FE answer, so the implementation is
right and the difference is the estimand: without pair FE the regression mixes the cross-sectional level relation with
the change, and its three-way standard error reflects that.

**Other outcomes under the pair-FE design (script 37, subagent).** Same treatment (ΔR_o − ΔR_d), pair + year FE,
three-way SE, all dyads, Post 2018–19 vs 2015–17. SOI: log AGI per out-migrating return +0.027 (0.009) per pp, placebo
+0.004 (0.006), 2019 +0.033 (0.014); log exemptions per return −0.000 (0.002); log AGI outflow +0.062 (0.016), 2019
+0.082 (0.028); out-migration log odds +0.041 (0.010); net AGI outflow per 1,000 of origin AGI +0.122 (0.051) but with a
placebo of +0.100 (0.030) and a rising pre-period, so not credible. ACS cells (Post 2018 + 2020): log mean AGI of movers
+0.046 (0.022), placebo +0.011; shares above 100k / 200k unchanged (+0.004 (0.009), +0.002 (0.005)); itemiser share,
age, children unchanged; married share +0.021 (0.009); log rates of 100k+ and 200k+ movers +0.098 (0.040) and +0.070
(0.049) with pre-trends. So where the number of movers responds (2019), the movers are also richer: AGI per mover up
2.7% per pp of the differential, household size flat, total AGI outflow up 6%, about 1.5 times the count response.

**Individual-level clustering correction (script 38).** The ACS individual-design intervals quoted below used a
destination-year cluster that is outcome-defined at the head level; with origin-year clustering the per-year stock
elasticity is 0.00 (−0.07 to +0.07), with origin clustering (−0.02 to +0.02). See the individual-exposure report.

## Headline

The per-year elasticity of a state's stock of tax returns with respect to its net-of-tax rate, ε = d ln N / d ln(1 − τ),
identified from the 2018 SALT cap on the SOI state-to-state migration files, is **0.04 (95% CI −0.12 to +0.19) for the
46 states outside NY, CA, FL and TX** and **0.4 (−0.3 to +1.1) on the dyads involving those four states**, net flows,
three-way clustered. Gross out-migration gives 0.04 (−0.08 to +0.17) and 0.2 (−1.2 to +1.6). Nothing is distinguishable
from zero; outside the four big states the bounds exclude the stock elasticities of Moretti & Wilson (0.40) and Drukker
(0.59), and are uninformative for the four. (Moretti & Wilson's 1.8 and Kleven et al.'s 1.5–2 are flow elasticities; for a
population that moves 2% a year they correspond to stock elasticities of 0.04–0.05, which no design here can exclude.) The four-state dyads are
not significantly different from the rest (p = 0.35–0.78). ACS household-head flows give the same numbers.

Sign convention: ε here is positive when a lower net-of-tax rate reduces the stock. The regression coefficient (out-migration
on the change in ln(1 − τ)) is negative; ε = −(n_d × b / 10). Kleven, Landais, Muñoz & Stantcheva (2020) report the same
object as a positive number (τ* = (1 − g) / (1 − g + a·e + ε)).

## Estimates (per year, pre-period 2015–17, post 2018–19, SOI unless noted)

| sample | flow | b: per 1,000 origin returns per log point (3-way SE \| White SE) | ε = −n_d b / 10 | 95% CI (3-way) |
|---|---|---|---|---|
| all 2,450 dyads | gross out | −0.029 (0.056 \| 0.030) | 0.14 | −0.40 to +0.68 |
| all 2,450 dyads | net out | −0.039 (0.040 \| 0.023) | 0.19 | −0.19 to +0.57 |
| 380 dyads touching NY CA FL TX | gross out | −0.044 (0.142 \| 0.059) | 0.22 | −1.15 to +1.58 |
| 380 dyads touching NY CA FL TX | net out | −0.085 (0.074 \| 0.051) | 0.41 | −0.30 to +1.12 |
| 2,070 other dyads | gross out | −0.010 (0.014 \| 0.033) | 0.04 | −0.08 to +0.17 |
| 2,070 other dyads | net out | −0.008 (0.017 \| 0.013) | 0.04 | −0.12 to +0.19 |
| ACS, all dyads | gross / net | −0.014 (0.039) / −0.033 (0.058) | 0.07 / 0.16 | −0.30 to +0.44 / −0.40 to +0.72 |
| ACS, big-four dyads | gross / net | −0.054 (0.079) / −0.083 (0.113) | 0.27 / 0.41 | −0.49 to +1.02 / −0.68 to +1.50 |
| ACS, other dyads | gross / net | +0.004 (0.026) / −0.005 (0.018) | −0.02 / 0.02 | −0.24 to +0.21 / −0.14 to +0.18 |

Pooled test of big-four vs other dyads (Post × T × big-four, same clustering): extra effect −0.047 (0.167) gross, −0.068
(0.072) net on the SOI; p = 0.78 and 0.35 (ACS 0.68 and 0.55).

Event-study versions (script 16, base 2017, year-by-year): no 2018 coefficient anywhere; 2019 net on the big-four dyads
+0.137 (0.069, White) per 1,000 per pp of the rate change, continuing a pre-period that rises from −0.21 (2011) to +0.07
(2016); other dyads within ±0.04. ACS: 2020 (COVID) jump on the big-four dyads only.

## Specification

Diop & Green (2026) dyad regression with their controls, converted to rates and to a tax-price treatment:

y_odt = β₀ T_od + β₁ Post_t × T_od + θ NoSalesTax_d + X_ot'φ_o + X_dt'φ_d + ψ_o + λ_t + ε_odt

- **Unit:** ordered origin × destination state pair (50 states, no DC; 2,450 dyads) × year t, where t is Diop & Green's
  label = SOI file t/t+1 (moves between the TY t and TY t+1 returns; the project's other scripts label this t+1). Pre
  2015–17, post 2018–19 (SOI); ACS survey years 2016–18 and 2019, 2021 mapped to t = s − 1 (no 2019 because the 2020 ACS is
  unusable).
- **Outcomes:** out-migration and net out-migration (out minus the reverse flow) per 1,000 returns of the origin in TY t
  (Historic Table 2 N1, the pre-move stock); ACS flows = hhwt-summed household heads with `migplac1` → `statefip`, same
  SOI denominator.
- **Treatment T_s** = 100 × [ln(1 − τ_s,2018) − ln(1 − τ_s,2017)], log points, with τ_s,y the post-itemisation state income
  tax rate: for each SOI AGI bin b, the state's year-y schedule applied to its residents (TAXSIM state tax of the ACS heads
  of state s, survey year y, in bin b, over bin AGI; thin bins filled from the 2016–18 pool, then the state's 200k+ pool)
  minus the federal value of the state income tax deducted in that bin (SOI A18425 × 2017 or 2018 bracket MTR by bin; 2018
  deduction scaled by A18460 / total SALT claimed, the $10k cap pro rata) over bin AGI; AGI-weighted over bins 2–10.
  NY −2.12, CA −1.98, CT −1.64, MD −1.43, OR −1.43, NJ −1.38; FL −0.20, TX −0.06. Dyad regressor T_o − T_d. (Script 12;
  the same with the 2017 level, the 2018−2017 pp change and Diop & Green's ΔSALT are in 15, 16/17 and 10.)
- **Controls** (Diop & Green Table A.1, `build/soi/13`): ln per-capita income, ln population, FHFA HPI level and % change,
  unemployment rate, real GDP growth, origin and destination, year t; no-sales-tax destination dummy. Origin and year FE
  (Post absorbed).
- **SE:** three-way clustered by origin-destination pair, origin × year, destination × year (Moretti & Wilson 2017; Agrawal
  & Foremny 2019; Drukker 2025). Diop & Green use White SEs, which are half the three-way SEs on the big-four samples.
- **Elasticity:** an origin with n_d destinations in the sample loses n_d × b × mean_d(T_o − T_d) / 1,000 of its stock per
  year while its net-of-tax rate relative to those destinations changed by mean_d(T_o − T_d) / 100, so ε = −n_d b / 10
  with n_d = 49 (all dyads; the four big origins) or 45 (other origins). One year, not cumulated. For the exposed
  households alone (returns with SALT above $10k, 12–13% of returns), multiply by the ratio of their mean AGI to the
  average return's, about 3.5, if all extra movers are exposed.

## What this supersedes and why

- Diop & Green's Figure 10 reproduces on 2011–19 with their controls (out +18.3 (7.5) / +23.7 (8.1), net +21.3 (4.2) /
  +35.3 (5.4) in 2018–19 vs their +18.4 / +25.2 and +21.1 / +36.2). Their regressor, ΔSALT = itemised state income tax /
  AGI, halves in TY2018 when the itemiser pool shrinks, so their post coefficients double mechanically; held at TY2017,
  the 2018–19 net coefficients equal the 2015–17 ones. Their gross result exists only with their controls; the levels
  outcome weights the big states; White SEs ignore the destination-year shocks that carry the FL/TX inflow.
- With rates, a fixed treatment, base 2017 and three-way clustering, the cap shows no out-migration response outside the
  four big states, and an imprecise 0.2–0.4 per-year stock elasticity on the CA/NY/NJ/CT → FL/TX dyads that sits on a
  pre-trend and is not statistically different from the other dyads.
- Earlier conversions in `2026-11-06_acs_itemizer_migration.md` §5.1 use the paper's ΔSALT, an income-weighted k and
  two-year cumulation; they are superseded by the table above. ACS cell designs (same report §4.2) give the same
  pre-COVID null and a large 2021 effect.

## Permutation placebo for the Diop & Green regression (script 23)

500 draws of their Figure 10 regression (time-varying ΔSALT, their controls, White SE, 2011–19) with (A) the flows reshuffled
across dyads within each year and (B) the SALT series reshuffled across states. The permutation nulls are centred on zero
(SD 6 for out-migration, 7–12 for net) and the actual 2019 coefficients (+23.7 out, +35.3 net) lie outside both (one-sided
p ≤ 0.002 in every case; net 2018 p = 0.03 under A): the jump is not an artefact of the dyad-flow structure or of which state
carries which SALT path. Two further findings: the White-SE test is badly oversized under the null for net flows (|t| > 1.96
in 16–19% of flow permutations and 40–50% of treatment permutations against 5% nominal; 4–15% for gross), so their
t-statistics overstate precision by 1.4× to 2.5×; and with ΔSALT fixed at TY2017 the 2018 coefficients sit inside the
permutation distribution (two-sided p 0.27–0.35) and 2019 is borderline (0.05–0.07). The signal in their data is real but
small once the regressor is held fixed, and their inference is too confident. Figure `23_dg_permutation.png`. The event-study view (`23b`, their exact specification, flows reshuffled within year, 300 draws) puts the permuted
2.5–97.5% band at about ±8 (gross) and ±16 (net) in the pre-period and ±12 / ±22 in 2018–19; the actual pre-period coefficients
sit inside it (two-sided permutation p 0.2–0.98), and 2018–19 outside: gross +18.3 and +23.7 (p < 0.01), net +21.3 (p = 0.07)
and +35.3 (p = 0.007). Figure `23b_dg_permutation_es.png`.

## Why ΔSALT "works" and the effective-rate treatments do not (script 25)

The four regressors are interchangeable: across dyads the 2017 values of ΔSALT, the post-itemisation rate-change
differential and the log net-of-tax change correlate 0.95 (the last two 1.00). Standardised to one SD of the 2017
cross-dyad distribution, the 2019 coefficient of the same regression (their controls, origin + year FE) is:

| net out-migration, 2019 | base 2011, levels (White t \| 3-way t) | base 2017, levels | base 2011, rates | base 2017, rates |
|---|---|---|---|---|
| ΔSALT time-varying (theirs) | +0.77 (6.5 \| 3.7) | +0.62 (5.0 \| 3.2) | +0.22 (6.8 \| 2.8) | +0.19 (5.3 \| 2.4) |
| ΔSALT fixed at 2017 | +0.35 (5.5 \| 3.0) | +0.18 (2.4 \| 1.7) | +0.08 (5.0 \| 2.1) | +0.04 (2.0 \| 1.0) |
| rate-change differential (12) | +0.42 (6.0 \| 3.5) | +0.21 (2.6 \| 1.9) | +0.11 (5.6 \| 2.4) | +0.05 (2.1 \| 1.1) |
| log net-of-tax change (18) | +0.42 (6.0 \| 3.5) | +0.21 (2.6 \| 1.9) | +0.11 (5.6 \| 2.4) | +0.05 (2.1 \| 1.1) |

(k households per dyad or per 1,000 origin returns, per SD.) The 2018 coefficient with base 2017 is 0.02–0.03 (t 0.3–0.5)
for the three fixed regressors against +0.32 (3.2 | 2.6) for the time-varying one; gross out-migration is below two SE for
the fixed regressors in every cell and 2.2–2.9 for the time-varying one. So the effective-rate treatments reproduce the
ΔSALT pattern exactly when put into their design (base 2011, levels, White SE: t ≈ 6 for net); what turns t = 6 into t = 1
is, in order, the base year (2011 → 2017 halves the coefficient and the t: the 2012–17 drift), the three-way clustering
(halves the t again), rates in place of levels (removes the big-state weight), and the Post average over 2018–19 (2018 is
zero). The time-varying regressor alone adds a factor of two to the coefficient because its dispersion halves in 2018
(SD 0.0218 in 2017, 0.0122 in 2019) while its ranking is unchanged (correlation 0.95 with its 2017 values).

## The halving regressor, shown directly (script 27)

The permutation test imposes a zero true effect, so it cannot show the inflation: zero doubled is zero. With a non-zero
underlying association it appears at once. (A) Real flows, pre-TCJA years 2011–17 only, base 2013, ΔSALT fixed at 2017
versus the same regressor multiplied by 0.47 from 2014 on (the TY2018 fall of SALT / AGI), a fake cap in a year when
nothing happened: the fixed regressor gives net coefficients of −4.6, +0.7, +7.2, +1.8 for 2014–17 and out-migration within
±3; the halved one gives net +4.8, +16.0, +29.8, +18.5 and out-migration +24.4, +29.0, +35.4, +29.3 (SE 6–10), a "jump" of
the paper's size produced by the regressor alone. (B) Simulated net flows with a constant slope of 14.6 on the 2017 ranking
in every year (fitted values plus reshuffled residuals): regressed on the fixed regressor, every year coefficient is
within ±1.3 of zero; regressed on the actual time-varying ΔSALT, 2018 is +8.9 (2.4) and 2019 +10.1 (2.1), against the
+11.4 implied by the regressor falling to 56% of its 2017 dispersion. Figure `27_mechanical_halving.png`.

## Rank instead of level (script 28)

The cleanest illustration: their specification, base 2017, with ΔSALT replaced by its percentile rank across the 2,450
dyads within each year. The rank is as time-varying as the regressor itself and keeps its ordering (rank correlation with
the 2017 values 0.95 in 2018–19, 0.98–1.00 before) but has no scale. Per full range of the regressor, k households per
dyad: time-varying ΔSALT (per 2017 SD) gives out-migration +0.4 (0.2) and +0.5 (0.2) in 2018–19 and net +0.3 (0.1) and
+0.6 (0.1) on a flat / rising pre-period; the within-year rank gives out-migration −0.1 (0.3) and +0.2 (0.3), net +0.1 (0.2)
and +0.6 (0.2) against +0.3 in 2016, and the rank of the fixed 2017 ΔSALT is identical to the time-varying rank in every
year (+0.1 / +0.3 out, +0.1 / +0.5 net). The ordering of dyads by ΔSALT carries no post-2017 break in gross flows and a
2019-only net movement of the 2016 size; the break in the paper's figure is the scale of the regressor, which the rank
removes. Figure `28_es_rank.png`.

## ΔSALT standardised within year (script 29)

A rank discards the spacing between dyads; a within-year z-score keeps it and removes only the year's scale. The SD of
ΔSALT across the 2,450 dyads is 0.020–0.022 in every year 2011–17 and 0.012 in 2018–19 (mean SALT / AGI of the five
highest states 5.3–5.8% through 2017, then 3.2%; of the other 45, 2.4–2.5%, then 1.1%). Their specification, base 2017,
per SD of the regressor, k households per dyad (White | three-way SE):

| | 2016 | 2018 | 2019 |
|---|---|---|---|
| raw time-varying ΔSALT, out-migration | +0.07 (0.12) | +0.40 (0.17 \| 0.17) | +0.51 (0.18 \| 0.20) |
| raw time-varying ΔSALT, net | +0.11 (0.07) | +0.32 (0.10 \| 0.12) | +0.62 (0.13 \| 0.19) |
| z-scored within year, out-migration | +0.06 (0.12) | −0.03 (0.11 \| 0.08) | +0.05 (0.12 \| 0.10) |
| z-scored within year, net | +0.11 (0.07) | +0.03 (0.06 \| 0.07) | +0.21 (0.08 \| 0.11) |
| fixed 2017 ΔSALT, out-migration | +0.06 (0.12) | +0.02 (0.11 \| 0.07) | +0.10 (0.11 \| 0.09) |
| fixed 2017 ΔSALT, net | +0.12 (0.07) | +0.03 (0.06 \| 0.07) | +0.18 (0.08 \| 0.11) |

The z-scored and the fixed regressor give the same path in every year; the raw regressor adds +0.26 to +0.24 to the net
coefficients in 2018–19, which is exactly β₂₀₁₇ × (SD₂₀₁₇ / SD_t − 1), the path a constant gradient would trace with a
regressor whose dispersion fell to 55%. What remains after standardising is one 2019 net coefficient of +0.21 per SD
against +0.11 in 2016 and no gross out-migration movement. Figures `29_es_zscore.png`, `29_dsalt_dispersion.png`.

## Fake cap in 2015 (script 30)

Their specification on the real pre-TCJA flows 2011–17 only, base 2015, with the regressor's dispersion path moved two
years earlier: x_t = ΔSALT_t × SD(ΔSALT_{t+2}) / SD(ΔSALT_2017), so 2016 and 2017 carry the observed 2018–19 collapse
(factors 0.55 and 0.56) and 2011–15 are unchanged (0.95–1.0). Nothing happened in 2015. Results, k households per dyad per
unit (White | three-way SE):

| | 2014 | 2016 | 2017 |
|---|---|---|---|
| rescaled ΔSALT (fake cap), out-migration | −0.5 (4.2) | +27.3 (8.8 \| 12.7) | +20.4 (7.1 \| 7.1) |
| rescaled ΔSALT, net | −4.8 (2.3) | +22.5 (5.1 \| 7.2) | +12.5 (4.0 \| 5.3) |
| ΔSALT as observed, out-migration | −0.9 (4.2) | +2.7 (5.5) | −0.4 (4.8) |
| ΔSALT as observed, net | −4.9 (2.2) | +6.1 (3.2) | +1.0 (2.7) |
| ΔSALT fixed at 2017, out-migration | −2.1 (4.1) | +3.0 (5.5) | +0.2 (4.8) |
| ΔSALT fixed at 2017, net | −5.3 (2.2) | +6.5 (3.2) | +1.1 (2.7) |

The rescaled regressor produces, in years when the law did not change, a post-"cap" pattern of the size the paper reports
for 2018–19 (+27 and +20 gross, +23 and +13 net, White t 2.9–4.4), while the observed and the fixed regressor show the
2016 bump and nothing else. The paper's event study is reproduced by the regressor's scale alone. Figure
`30_fake_cap_2015.png`.

## ACS individual-level check (scripts 19–21, same day)

Hypothetical itemiser status from the rank of itemisable expenses (1.70 × state income tax + 1.15 × property tax + mortgage
interest vs the 2017 standard deduction; multipliers fitted to the SOI 2017 itemiser share and deduction aggregates; 33.5%
of households) and each head's own cap-induced change in the effective SALT rate, T (pp of AGI; federal deduction value
lost under the 2018 rules). P(interstate move) on T × Post with origin × year FE, two-way clustered origin-year and
destination-year: +0.000 (0.088) pp per pp of AGI for 2018–19 vs 2015–17, −0.009 (0.075) in the high-SALT origins, flat
year coefficients 2012–21; a head losing 1 pp of AGI changes its move probability by 0.00 ± 0.17 pp (±8% of the 2.1% rate).
Destination choice of movers: Post × T × DIFF_d −0.02 (0.16), Post × T × no-income-tax −0.03 (0.18); exposed movers chose
high-rate destinations before and after. The itemiser dummy alone shows a 2012–21 trend (owners' mobility converging to
renters'), not a cap effect. Details: `text/reports/2026-11-06_acs_itemizer_migration.md` §4.6–4.7.

## Caveats for the next session

- Two post years only; 2020+ (COVID) is excluded on purpose; ACS 2020 is missing. The 2021 ACS and the 2020–22 SOI files
  show large movements that this design cannot separate from remote work.
- The treatment is the all-returns average; the exposed households' net-of-tax change is roughly 3.5× larger and their
  flows are not observed separately in the SOI state files (no AGI breakdown of flows), so the exposed-group elasticity is a
  scaling, not an estimate.
- Three-way clustering with 250 origin-year and 250 destination-year clusters in a five-year window; the big-four results
  rest on FL and TX in two years. Pair-only clustering gives SEs a tenth of the three-way ones on those samples.
- The pre-period 2015–17 avoids the 2011–16 drift in the big-four net flows; with 2011–17 the other-dyad net elasticity is
  0.22 (0.04 to 0.40) under three-way clustering, the only entry outside the big four that excludes zero (script 17), and
  it is the pre-trend.
