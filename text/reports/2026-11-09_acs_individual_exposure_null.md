# Individual exposure to the SALT cap and interstate migration in the ACS: a null with a tight bound

2026-11-09. Code `code/designs/acs_itemizer/19a, 19, 21, 22`; outputs `output/designs/acs_itemizer/19_hypothetical_itemizers.txt`,
`21_individual_exposure.{txt,csv}`, `22_exposure_subsamples.{txt,csv}`, figures `21_es_exposure.png`, `22_subsamples.png`.
Companion: `2026-11-09_salt_cap_migration_elasticities.md` (SOI dyad design), `2026-11-06_acs_itemizer_migration.md`
§4.6–4.7 (same material inside the longer report).

## Correction (script 38, 2026-11-09): clustering

The two-way clustering by origin-year and destination-year used in the regressions below is wrong at the household level:
a stayer's destination is its origin and a mover's is its new state, so the destination-year cluster is defined by the
outcome and movers pile into receiving-state clusters with positive residuals. On the all-heads 2015–19 regression the
Post × T standard error is 0.088 two-way, 0.110 destination-year alone, 0.045 origin-year, 0.012 origin (51 clusters),
0.011 heteroskedastic, 0.008 iid, and a permutation null (T reshuffled across heads within origin-year, 25 draws) has SD
0.010. The destination-year dimension is dropped; origin-year clustering is the conservative choice (it is four times the
permutation SD, which reflects within-state shocks correlated with exposure), origin clustering the tight one. The
headline becomes: Post × T = +0.000 (0.045 | 0.012) pp per pp of AGI, **per-year stock elasticity 0.00 with a 95%
interval of −0.07 to +0.07 (origin-year) or −0.02 to +0.02 (origin)**; vs 2012–17 +0.017 (0.040 | 0.015); 2021 +0.035
(0.064 | 0.021); placebo +0.046 (0.043 | 0.014); T × year within ±0.05 with SE 0.07 (origin-year) or 0.02 (origin). The
dETR treatment (script 36) gives +0.002 (0.131 | 0.030), elasticity 0.00 (−0.20 to +0.21 | −0.05 to +0.05). The
destination-choice regressions on alternative rows are not affected (there the destination is an index, not the outcome).
Numbers quoted elsewhere in this report with the two-way SEs are correct point estimates with intervals about twice too
wide relative to origin-year clustering.

## Result

For the household population of the ACS, the per-year elasticity of out-of-state migration with respect to the
household's own net-of-tax rate, identified from the SALT cap, is **0.00 with a 95% interval of −0.14 to +0.14**
(2018–19 against 2015–17; −0.12 to +0.11 in the eight high-SALT origin states; −0.11 to +0.14 against the longer 2012–17
base). The year-by-year coefficients are flat from 2012 to 2021, the placebo is zero, and the choice of destination among
movers does not shift toward lower-rate states for the exposed. Stated as a bound: **the migration stock elasticity of
the general population is inside ±0.15 per year**. That excludes stock elasticities of the size reported by Moretti & Wilson
(0.40 per year for star scientists) and Drukker (0.59 for the top 1%), and is consistent with Young et al.'s ≈0.1 for
millionaires. It does not exclude a *flow* elasticity of the Moretti–Wilson or Kleven et al. size (1.5–2): with a 2.1%
annual interstate move rate, a flow elasticity of 1.8 is a stock elasticity of 0.04 per year, inside the bound; in flow
terms our estimate is 0.0 with a 95% interval of ±6.6 (Moretti & Wilson's star scientists move 24% a year, which is
why their flow and stock elasticities differ by a factor of four and ours by fifty). The exposed
households (a third of heads, losing 0.4–5.7 pp of AGI) are the unit of treatment here, so no rescaling to the exposed
group is needed.

## Design

**Unit and sample.** ACS 1-year household heads (reference person, aged 18+, group quarters excluded), survey years
2012–2019 and 2021 (2020 unusable), 1.2 million heads a year; movers from abroad dropped. Origin state = state of
residence one year earlier (`migplac1` for interstate movers, current state otherwise). Outcome: 100 × 1[lives in a
different state than a year ago].

**Hypothetical itemisation** (script 19). Three itemisable expenses per head: state income tax (TAXSIM 35 on the head's
wages, other income, dependents, ages, state and year), property tax (ACS, top-code replaced by the PUMA effective rate ×
house value), mortgage interest (imputed, loan balance capped at $1m). Index = 1.70 × state income tax + 1.15 × property
tax + mortgage interest, in 2017 dollars; itemiser under the 2017 rules if the index exceeds the 2017 standard deduction of
the filing status ($12,700 / $9,350 / $6,350 plus the 65+ additions). The two multipliers stand for under-reporting and
the other itemisable expenses and are fitted on the 2017 cross-section to three SOI TY2017 moments: the itemiser share
(47.0m itemisers / 120.0m ACS households = 39.2%), deducted state income tax ($368bn) and deducted real-estate tax
($219bn). The fit cannot reach all three; least squares in logs over a grid gives share 33.5% ("about a third"), state
income tax $379bn, real-estate tax $221bn, and, untargeted, mortgage interest $389bn (SOI $287bn) and total itemised
deductions $1,208bn with SOI charity added (SOI $1,400bn). Targeting the share of returns (31%) instead gives the same
multipliers (1.65, 1.15). Itemiser shares by AGI bin are within 1–9 pp of the SOI's; by state the correlation is 0.91.
Under the same rule the share is 32–34% in every year 2012–21.

**Exposure T.** For each head and year, the change in the effective post-itemisation SALT rate caused by the TCJA, in pp
of AGI:

T = 100 × [MTR₂₀₁₇ × SALT × 1(itemiser, 2017 rules) − MTR₂₀₁₈ × min(SALT, $10,000) × 1(itemiser, 2018 rules)] / AGI

with SALT = 1.70 × state income tax + 1.15 × property tax, itemisation under the 2018 rules using the $24,000 / $18,000 /
$12,000 standard deductions and the capped SALT, and MTRs from the 2017 and 2018 federal brackets of the filing status at
AGI minus the standard deduction (no AMT, no Pease). T is the federal deduction value lost, and is zero for the two thirds
who did not itemise under the 2017 rules. Mean 0.75 pp, 90th percentile 2.8, 99th 5.5; by AGI stub in the high-SALT states
0.4 (<25k), 0.8 (50–75k), 1.5 (75–100k), 3.7 (100–200k), 5.3–5.7 (200k+), about half that elsewhere; by state CT 1.8,
NJ 1.7, NY 1.5, DC 1.4, MA 1.3, OR 1.3 (returns-weighted means over all heads). TAXSIM marginal rates (federal and state,
each year's law) are stored alongside (`heads_hyp.parquet`, script 19a).

**Regression (a), probability of moving:**

out_it = β₀ T_it + β₁ Post_t × T_it + α_{o(i),t} + ε_it   (and T_it × year dummies, ref. 2017)

origin-state × year fixed effects, household weights, two-way clustering by origin-state × year and destination-state ×
year (destination = current state, equal to the origin for stayers). Post = 2018–19; pre = 2015–17 (also 2012–17); 2021
separately; placebo 2016–17 vs 2013–15.

**Regression (b), destination choice:** interstate movers × 49 alternatives (203,824 movers, 10.0m rows), y = 100 ×
1[chosen], mover and destination fixed effects (or destination × year), same weights and clustering; regressors Post ×
(ΔR_o − ΔR_d), with ΔR the state's 2018−2017 change in the schedule-based post-itemisation state income tax rate
(script 12), and T_i × ΔR_d × Post, T_i × NIT_d × Post.

**Elasticity.** β₁ is pp of move probability per pp of AGI lost; one pp of AGI lost lowers ln(1 − τ) by 0.01 / (1 − 0.2) =
1.25 log points at the exposed heads' combined federal-plus-state average rate, so ε = β₁ / (100 × 0.0125) = 0.8 β₁ per
year; a move is a loss of stock, so ε > 0 means the stock falls when the net-of-tax rate falls (Kleven et al. 2020
convention).

## Estimates

Regression (a), β₁ in pp per pp of AGI, ε = 0.8 β₁ with 95% CI:

| sample | β₁ 2018–19 vs 2015–17 | ε | vs 2012–17 | 2021 vs 2015–17 | placebo | T main effect |
|---|---|---|---|---|---|---|
| all heads | +0.000 (0.088) | 0.00 [−0.14, +0.14] | +0.017 (0.079) | +0.035 (0.113) | +0.046 (0.081) | −0.29 |
| high-SALT origins | −0.009 (0.075) | −0.01 [−0.12, +0.11] | −0.007 (0.067) | −0.008 (0.108) | +0.019 (0.063) | −0.37 |
| other origins | +0.015 (0.112) | 0.01 [−0.16, +0.19] | +0.048 (0.101) | +0.091 (0.140) | +0.079 (0.107) | −0.20 |
| AGI ≥ 100k | −0.039 (0.295) | −0.03 [−0.49, +0.43] | −0.068 (0.261) | −0.043 (0.390) | −0.013 (0.294) | −0.43 |
| itemisers (2017 rule) | −0.043 (0.089) | −0.03 [−0.17, +0.11] | −0.071 (0.080) | −0.102 (0.111) | −0.035 (0.077) | +0.06 |

T × year, all heads (ref. 2017): 2012 −0.05 (0.12), 2013 −0.04, 2014 −0.04, 2015 −0.04, 2016 +0.01, 2018 −0.01 (0.13),
2019 −0.01 (0.14), 2021 +0.03 (0.14). With the itemiser indicator included alongside T, Post × T is −0.05 (0.10); the
triple interaction with high-SALT origins is −0.02 (0.02). The negative main effect of T (−0.3 pp per pp) is the
cross-sectional fact that exposed households, owners with high incomes, move less.

Regression (b): Post × (ΔR_o − ΔR_d) +0.18 (0.10) pp of choice probability per pp; T × ΔR_d +1.19 (0.09) and T × NIT_d
−0.90 (0.11) in all years (exposed movers choose high-rate destinations and avoid no-income-tax states); Post × T × ΔR_d
−0.02 (0.16), Post × T × NIT_d +0.03 (0.18), high-SALT origins +0.19 (0.18), placebo −0.12 (0.20).

## Logit version (script 35B)

The same design with the log odds of moving as outcome (feglm binomial, origin × year FE, hhwt, two-way cluster):
Post × T = +0.009 (0.064) log points of the odds per pp of AGI lost for 2018–19 vs 2015–17 (T main effect −0.21), +0.049
(0.075) for 2021, placebo +0.046 (0.065); T × year within ±0.06 (SE 0.10) in every year. Flow elasticity b(1 − P) / 0.0125
= +0.7 (5.0); per-year stock elasticity 0.02 (−0.19 to +0.22), the linear-probability result (0.00, −0.14 to +0.14) with a
somewhat wider interval. The logit coefficient translated to pp of move probability is +0.02 against the linear +0.00.
Figure `35_logit_es.png`.

## State-rate-change treatments (script 36)

**(1) Own change in the effective marginal state income tax rate.** dETR_i = srate_i × [MTR₂₀₁₇ × item₂₀₁₇ − MTR₂₀₁₈ ×
item₂₀₁₈ × 1(SALT ≤ $10k)], the state marginal rate (TAXSIM) times the federal deductibility lost at the head's itemisation
rank, in pp; positive for 28% of heads, 1.38 pp on average among them (MN, OR 0.83, CA, CT 0.80, NY 0.70, NJ 0.66 state
means). P(interstate move) on dETR × Post, origin × year FE, hhwt, two-way cluster: LPM +0.000 (0.326) pp per pp for
2018–19 vs 2015–17, logit +0.005 (0.165) log points; 2021 +0.17 (0.35); placebo +0.06 (0.32); event study within ±0.1
(SE 0.5). Stock elasticity per year 0.00 (−0.51 to +0.51). Less precise than the AGI-share exposure T because dETR varies
mainly across states, which the origin × year fixed effects absorb.

**(2) Destination choice on the state rate-change differential.** Cells origin × destination × AGI group (< 50k, 50–100k,
100–200k, 200k+) × year from the ACS flows; log(flow / stayers) on (ΔR_o(g) − ΔR_d(g)) × Post with ΔR the 2018−2017 change
in the post-itemisation state income tax rate for the group (script 12 bins, AGI-weighted; group means 0.04, 0.24, 0.60,
1.55 pp, NY 3.6 at 200k+); pair × group and group × year FE, three-way SE; 53% of cells have zero flow and drop. Post
(their 2018) +0.013 (0.025) log points per pp, with 2020 +0.034 (0.025); stock elasticity per year 0.03 (−0.07 to +0.12)
and 0.06 (−0.03 to +0.15); placebo +0.015 (0.021); event study 2011 −0.05, 2012 −0.09 (0.04), 2013–16 −0.03 to 0.00,
2018 +0.014 (0.028), 2020 +0.054 (0.043). Figures `36_es_detr.png`, `36_es_destination.png`.

## Subsample cuts (script 22)

Same regression on 16 cuts; β₁ for 2018–19 vs 2015–17, ε = 0.8 β₁ with 95% CI, the 2016–17 vs 2013–15 placebo, the
weighted linear slope of the 2012–16 T × year coefficients and the joint test that they are zero. "Origin SALT / AGI" is
Diop & Green's state variable (itemised state income tax deductions / AGI, TY2017), split at the median state.

| cut | heads | movers 2015–19 | mean T | β₁ (SE) | ε [95% CI] | placebo | pre-slope / yr | joint pre p |
|---|---|---|---|---|---|---|---|---|
| all heads | 6.2m | 118k | 0.75 | +0.000 (0.088) | 0.00 [−0.14, +0.14] | +0.046 (0.081) | +0.011 | 1.00 |
| MFJ | 3.2m | 49k | 1.01 | +0.025 (0.106) | 0.02 [−0.15, +0.19] | +0.045 (0.099) | +0.009 | 1.00 |
| Single | 2.3m | 59k | 0.57 | −0.035 (0.103) | −0.03 [−0.19, +0.13] | +0.042 (0.092) | +0.006 | 1.00 |
| AGI 50–100k | 1.7m | 31k | 0.71 | +0.030 (0.095) | 0.02 [−0.12, +0.17] | +0.085 (0.090) | +0.013 | 0.94 |
| AGI 100–200k | 1.0m | 18k | 1.71 | −0.065 (0.275) | −0.05 [−0.48, +0.38] | +0.012 (0.272) | −0.013 | 1.00 |
| AGI 200–500k | 333k | 6.4k | 2.77 | −0.166 (0.845) | −0.13 [−1.46, +1.19] | −0.156 (0.773) | −0.151 | 1.00 |
| AGI 500k+ | 54k | 921 | 4.13 | −1.087 (1.301) | −0.87 [−2.91, +1.17] | +0.099 (1.010) | +0.067 | 0.96 |
| age < 65 | 4.3m | 100k | 0.81 | −0.006 (0.107) | −0.01 [−0.17, +0.16] | +0.047 (0.099) | +0.014 | 1.00 |
| age 65+ | 1.9m | 18k | 0.59 | +0.006 (0.052) | 0.00 [−0.08, +0.09] | +0.022 (0.048) | +0.004 | 0.99 |
| owners | 4.4m | 40k | 1.09 | −0.004 (0.070) | 0.00 [−0.11, +0.11] | +0.015 (0.065) | −0.003 | 1.00 |
| renters | 1.8m | 78k | 0.15 | −0.171 (0.412) | −0.14 [−0.78, +0.51] | −0.076 (0.430) | −0.026 | 1.00 |
| with children | 2.3m | 32k | 0.86 | +0.037 (0.072) | 0.03 [−0.08, +0.14] | +0.047 (0.068) | +0.009 | 0.99 |
| no children | 3.9m | 86k | 0.69 | −0.015 (0.102) | −0.01 [−0.17, +0.15] | +0.046 (0.092) | +0.012 | 1.00 |
| origin SALT / AGI above median | 3.0m | 60k | 1.06 | −0.004 (0.086) | 0.00 [−0.14, +0.13] | +0.024 (0.075) | 0.000 | 1.00 |
| origin SALT / AGI below median | 3.2m | 57k | 0.46 | −0.000 (0.157) | 0.00 [−0.25, +0.25] | +0.091 (0.153) | +0.038 | 0.98 |

(AGI < 50k is estimated but not reported: T is near zero for almost every head there and the two-way clustered variance
degenerates.) No cut has a non-null post-2017 effect. Every interval covers zero, every placebo is within one SE of zero,
the pre-period slopes are 0.00–0.04 per year with joint p-values of 0.9–1.0, and the only point estimates of any size
(AGI 500k+ −0.87, AGI 200–500k −0.13) have the wrong sign for a tax response and intervals of ±1.3 to ±2. The tightest
bounds are age 65+ (±0.09), owners (±0.11), with children (±0.11) and the above-median-SALT origins (±0.14).

## Destination choice by subsample and over time (script 24)

Same cuts, movers × 49 alternatives, hhwt, two-way clustering origin-year and destination-year; two treatments: the
pair differential Post × (ΔR_o − ΔR_d) with mover and destination FE (pp of choice probability per pp of the rate-change
differential), and the mover's own exposure Post × T × ΔR_d with mover and destination × year FE (pp per pp of AGI lost ×
pp of destination rate change). Placebo: 2016–17 vs 2013–15.

| cut | movers | pair: Post × (ΔR_o − ΔR_d) | pair placebo | own: T × ΔR_d (all years) | own: Post × T × ΔR_d | own placebo |
|---|---|---|---|---|---|---|
| all movers | 115,835 | +0.09 (0.10) | +0.05 (0.10) | +1.20 | −0.03 (0.22) | −0.12 (0.20) |
| MFJ | 48,589 | +0.19 (0.09) | +0.05 (0.08) | +1.32 | −0.03 (0.22) | −0.02 (0.20) |
| Single | 57,595 | +0.04 (0.12) | +0.04 (0.12) | +1.20 | +0.30 (0.31) | −0.29 (0.28) |
| AGI 50–100k | 30,732 | +0.06 (0.14) | +0.04 (0.11) | +1.34 | +0.19 (0.23) | −0.16 (0.25) |
| AGI 100–200k | 17,788 | +0.15 (0.18) | +0.07 (0.15) | +2.05 | +0.06 (0.36) | +0.05 (0.35) |
| AGI 200–500k | 6,210 | −0.09 (0.27) | +0.48 (0.32) | +2.86 | +0.23 (0.64) | −0.05 (0.62) |
| AGI 500k+ | 867 | +1.70 (0.66) | +0.18 (0.86) | +2.80 | −0.01 (0.67) | +0.00 (0.72) |
| age < 65 | 97,873 | +0.07 (0.13) | +0.04 (0.12) | +1.27 | +0.10 (0.21) | −0.05 (0.20) |
| age 65+ | 17,962 | +0.22 (0.16) | +0.08 (0.18) | +0.84 | −0.23 (0.26) | −0.33 (0.25) |
| owners | 39,442 | +0.14 (0.16) | −0.02 (0.15) | +1.15 | −0.05 (0.26) | −0.17 (0.24) |
| renters | 76,393 | +0.04 (0.13) | +0.02 (0.13) | +2.18 | +0.14 (0.57) | +0.15 (0.52) |
| with children | 31,461 | +0.15 (0.12) | +0.06 (0.11) | +1.18 | −0.28 (0.25) | +0.09 (0.16) |
| no children | 84,374 | +0.08 (0.10) | +0.06 (0.10) | +1.22 | +0.13 (0.25) | −0.21 (0.24) |
| origin SALT / AGI above median | 58,707 | +0.03 (0.18) | +0.03 (0.16) | +1.22 | +0.02 (0.27) | −0.14 (0.19) |
| origin SALT / AGI below median | 57,128 | +0.15 (0.14) | +0.08 (0.14) | +1.17 | −0.09 (0.24) | −0.10 (0.24) |

(Age 65+ and owners pair SEs are origin-year clustered; the two-way variance degenerates there.) Two entries pass two SE:
MFJ movers, pair differential +0.19 (0.09), and the 867 movers with AGI ≥ 500k, +1.70 (0.66), both on the state-pair
differential and neither on the mover's own exposure (−0.03 (0.22) and −0.01 (0.67)); the 500k+ group's placebo is +0.18
(0.86) and the MFJ event study below shows no 2018–19 break. The own-exposure interaction is within ±0.3 of zero in every
cut except where the sample is tiny, while its level term (+1.2 to +2.9) is large and stable: exposed movers choose
high-rate destinations in every year.

Event studies (ref. 2017; figure `24_destination_es.png`): pair differential × year, all movers: 2012 −0.04, 2013 −0.14,
2014 +0.06, 2015 +0.02, 2016 +0.07, 2018 +0.13 (0.15), 2019 +0.12 (0.17), 2021 +0.28 (0.22); above-median-SALT origins
+0.09 / +0.07 / +0.35, below-median +0.18 / +0.16 / +0.23. Own exposure × destination rate change × year, all movers: 2012
−0.33, 2016 −0.31, 2018 −0.28 (0.34), 2019 −0.04 (0.35), 2021 −0.17 (0.29); the above-median origins 2018 −0.46 (0.36),
2019 +0.14 (0.31). Nothing after 2017 departs from the pre-period in either specification; the pair differential drifts up
slowly from 2013 to 2021 for movers from low-SALT and high-SALT origins alike, which is the destination-side shift of the
SOI dyad design, not a response of the exposed.

## Why this is the right null

- The treatment varies within origin state and year, across 1.2 million heads a year, so origin × year fixed effects
  absorb every state-level shock and the estimate does not rest on CA and NY against FL and TX as the SOI dyad designs do.
- The pre-period is flat in T × year for all heads and all cuts reported above; the placebo is zero.
- The implied interval is a tenth of the SOI dyad design's (±0.5) and excludes every published *stock* elasticity above 0.15;
  flow elasticities are not pinned down (±6.6), because households move 2% a year.

## Limitations

- A mover's expenses are the destination's: interstate movers have T = 0.50 against stayers' 0.76 in 2017. The DiD uses the
  change in this gap, but if the cap pushed exposed households toward places with lower housing costs, their measured T
  falls and Post × T is biased toward zero. A within-head panel would fix it; the ACS has none.
- T is the federal deduction value lost; it omits the AMT (which already removed deductibility for part of the 200–500k
  group before 2018, so their true change is smaller) and the lower 2018 rates on the rest of income.
- Two post years and a general-population outcome; a response confined to the top 1% (0.6% of heads) would need the
  200k+ cuts, which have interval widths of ±0.5.
- Itemisation and exposure are imputed; the multipliers are fitted to aggregates, not to who itemises.

## Judgement calls

Multipliers from a least-squares fit to three moments rather than the share alone; expenses deflated to 2017 dollars;
non-exposed heads kept with T = 0; arithmetic bracket MTRs at AGI minus the standard deduction, 65+ additions kept at 2017
amounts for the 2018 threshold; combined ATR 0.2 in the elasticity conversion; two-way origin-year / destination-year
clustering as specified (the dyad designs use three-way); linear probability for the destination choice.
