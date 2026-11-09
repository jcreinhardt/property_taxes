# SALT cap and interstate migration: estimated migration elasticities from the SOI state-to-state flows

2026-11-09. Code `code/designs/acs_itemizer/06, 10, 12, 16–18`; outputs `output/designs/acs_itemizer/18_post_logntr.{txt,csv}`
(headline), `17_post_diff.txt`, `16_es_diff.txt`, `12_rates_states.csv`. Background and the Diop & Green replication:
`text/reports/2026-11-06_acs_itemizer_migration.md` §4.5–5.1 and `notebook/2026-11-06-acs-itemizer-migration`.

## Headline

The per-year elasticity of a state's stock of tax returns with respect to its net-of-tax rate, ε = d ln N / d ln(1 − τ),
identified from the 2018 SALT cap on the SOI state-to-state migration files, is **0.04 (95% CI −0.12 to +0.19) for the
46 states outside NY, CA, FL and TX** and **0.4 (−0.3 to +1.1) on the dyads involving those four states**, net flows,
three-way clustered. Gross out-migration gives 0.04 (−0.08 to +0.17) and 0.2 (−1.2 to +1.6). Nothing is distinguishable
from zero; the bounds exclude the 0.6–2 of the star-scientist, foreign-footballer and Drukker (2025) literature for the
general population of returns outside the four big states, and are uninformative for the four. The four-state dyads are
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
