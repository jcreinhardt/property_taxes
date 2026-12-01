# Interstate migration and the SALT cap in the IRS SOI state files: Diop & Green revisited, the role of CA NY FL TX, movers' income, and migration elasticities

Jakob Reinhardt, 6 November 2026. Scripts `code/designs/exposure_did/20-22` (shared panel builder `soi_state_panels.R`);
outputs `output/designs/exposure_did/c20_*`, `c21_*`, `c22_*`; notebook entry `notebook/2026-11-06-soi-state-migration-elasticities`.

## Summary

1. **Diop & Green (2026) reproduce in levels, not in rates.** On the 2012–2022 SOI state-to-state files their Post × HighSALT
   DiD (six states CA NY CT PA MA IL vs the rest; their post period is files 1819 + 1920) gives +0.42–0.44 thousand out-migrant
   households per dyad-year (SE 0.20–0.25; theirs 0.63, SE 0.28) and +0.45–0.46 for net out-migration (theirs 0.48). The
   event-study version shows why: the six states' flows rise on a straight line through the 2010s (+0.13k per dyad per year
   in levels, +1.5% per year in logs); the two pre-COVID post-cap files (2018, 2019) sit *below* that line, and the jump is in
   the 2020–22 files. In logs or per origin return the 2018–19 effect is +2.8% (SE 1.5) relative to 2013–16 and −2.6% relative
   to the trend; nothing.
2. **The result is CA, NY, FL and TX.** Dropping only the 12 dyads among the four leaves 85% of the levels effect (those pairs
   are large but few). Dropping every dyad that touches one of the four (2,070 dyads among the other 46 states; treated = CT
   PA MA IL) leaves a fifth of it in levels (+0.08–0.12k, SE 0.06–0.11, on a pre-trend of +0.05/yr) and zero in logs (+1.5%, SE
   1.5, in 2018–19; −0.0% in 2020–22) and in rates (+0.005 per 1,000 returns, SE 0.015). The ΔSALT (continuous) version
   behaves the same way.
3. **Other SOI patterns.** (i) Leavers from the six states are not richer relative to stayers in 2018–19 (log AGI ratio −0.001,
   SE 0.013) but are 12% richer in 2020–22 (SE 3%); the net AGI outflow of the six states (% of stayers' AGI) is on trend in
   2018–19 and +0.4 pp above it in 2020–22. (ii) Leavers from the six states became slightly larger households after 2017
   (+1.2% exemptions per return, SE 0.3%; +3.3% in 2020–22). (iii) The share of leavers going to no-income-tax states rose on a
   pre-existing trend, not faster. (iv) The six states' share of the national returns with AGI ≥ $1m fell from 43.2% (TY2016)
   to 41.6% (TY2017–18), 40.9% (2019) and 37.9% (2022); in an event study the count of ≥ $1m returns in the six states is
   −5.6% (SE 1.9) in TY2018–19 and −14% (SE 5.5) in 2020–22 relative to 2013–16, the ≥ $200k count −3.0% and −9.7%. These
   stock changes are consistent with migration but also with slower income growth; they survive the big-four exclusion only
   partly (≥ $1m: −2.0% and −7.8% relative to the trend among the other 46 states).
4. **Elasticities.** The policy-relevant parameter is the stock elasticity η = d log N / d log(1 − τ) (number of taxpayers of the
   group in the state, average tax rate), which enters the top-rate formula 1/(1 + a·e + η). Flow data identify the elasticity of
   the out-migration probability (Moretti & Wilson's log-odds form), which converts to a stock elasticity per year by the
   out-migration rate (≈ 3% of returns). **Estimated in Moretti & Wilson's own form** — the log odds of moving o → d on the
   cap-induced log change in the net-of-tax differential, dyad + year FE, so the coefficient is their η and the elasticity of the
   moving probability is e = η(1 − P) with P = 0.030 (their eq. 4) — e is **0.3 (SE 2.2)** in the pre-COVID files, 4.8 (2.5) on
   their post files (1819 + 1920) and 7.8 (3.3) in the 2020–22 files; 2SLS of the realised net-of-tax differential on the cap
   change gives 0.4, 5.2 and 8.0 (first stage 0.8–1.0: the cap is the realised differential change). Among the 46 states without
   CA NY FL TX the estimate is −4 to −7 (wrong sign, SE 3–4). The state-level out-migration rate tells the same story: −9.4 (1.8)
   relative to 2013–16 but +1.1 relative to the pre-trend before COVID, −20 (3) from 2020. The implied stock elasticity is
   ≈ 0 pre-COVID and 0.2–0.25 per year from 2020 (e × out-rate). These are elasticities of *all filers* with respect to the
   realised (state-average) change in the net-of-tax rate; the literature's 0.1–1.8 are for top earners with their own tax
   change in the denominator (per itemiser the denominator is three times larger, the elasticities a third), so the SOI state
   files bound the all-filer response but cannot deliver the top-income parameter the optimal-tax formula asks for.

Throughout: SOI file (y−1)(y) is labelled y (the address change between the TY(y−1) and TY(y) returns, moves during ≈ y);
Diop & Green label the same file y−1. Their post period "2018–2019" is therefore files 1819 and 1920, i.e. our 2019 and 2020,
and includes the first COVID year. File 1617 (our 2017, the reference year) codes ≈ 30% more returns as movers than adjacent
files in every state (notebook 2026-10-27-diop-green-reconciliation), so every event-study series is a level shift against
2017; all post-period cells below are **differences from the 2013–16 mean**, with a second number **relative to the linear
2012–17 trend** where it matters.

## 1. Reproducing Diop & Green's event-study DiDs

**Their designs.** State-to-state flows 2001–2019 in thousands of households (SOI returns), (a) Table 9: Post × HighSALT with
state-year controls (per-capita income, population, HPI, unemployment, GDP growth of origin and destination, no-sales-tax dummy),
no state fixed effects, White SEs on 46,256 dyad-years; (b) Tables 6–7: ΔSALT = SALT_o − SALT_d with SALT = itemised state and
local income tax deductions / AGI, Post × ΔSALT and ΔSALT × year with origin + year FE and the same controls. Outcomes: gross
out-migration and net out-migration (out − in) per directed dyad.

**Ours.** The same flows for files 1112–2122 (50 states, DC and foreign excluded, 2,450 directed dyads × 11 years; 69 dyad-years
suppressed below 20 returns set to missing), two variants: (A) their form with the SOI stand-ins for their controls (log returns
and log AGI per return of origin and destination at TY y−1; HPI, unemployment and GDP growth are not in the repository), White
SEs; (B) dyad + year fixed effects, SE clustered by origin (two-way origin + destination in the csv). Outcomes in their units
(thousands per dyad) and in ours (log out-migrants; out-migrants per 1,000 origin returns, weighted by 2016 origin returns).
Treatments: HighSALT; ΔSALT time-varying (theirs) and fixed at TY2017. Their time-varying ΔSALT halves in 2018 for every dyad
because TCJA cut the itemiser pool from 31% to 11% of returns, so its post-2017 coefficients double mechanically
(notebook 2026-10-27-diop-green-table7-replication); the fixed-2017 version is the one to read.

**The 2×2 (their Table 9), thousand households per dyad-year.**

| Post × HighSALT | post = files 1819+1920 (theirs) | post = 2018–19 files | post = 2020–22 files |
|---|---|---|---|
| D&G Table 9, 2001–2019, with controls | out **0.633** (0.280), net **0.481** (0.158) | | |
| (A) their form, SOI controls, 2012– | out 0.440 (0.245), net 0.454 (0.131) | 0.252 (0.228), 0.243 (0.110) | 0.736 (0.234), 0.759 (0.137) |
| (B) dyad + year FE | out 0.424 (0.203), net 0.457 (0.242) | 0.252 (0.128), 0.244 (0.142) | 0.709 (0.330), 0.763 (0.382) |
| (B) log out-migrants | 0.072 (0.047) [A]; (B) ≈ 0.05 | 0.034 (0.021) | ≈ 0.05 (0.04) |

The net result reproduces almost exactly without their controls (0.45–0.46 vs 0.48); the gross result is two thirds of theirs
(0.42–0.44 vs 0.63) and loses significance with origin clusters. Moving the post window to the two pre-COVID post-cap files
halves both (0.25); the 2020–22 files give 0.7–0.8.

**Event studies (ref 2017), variant B.** Cells: 2018–19 mean minus 2013–16 mean (SE) | 2020–22 mean minus 2013–16 mean (SE)
| pre-period slope per year | the two post means relative to the 2012–17 trend.

| HighSALT × year | 2018–19 | 2020–22 | slope | vs trend 18–19 | vs trend 20–22 |
|---|---|---|---|---|---|
| out-migration, k per dyad | +0.40 (0.17) | +0.86 (0.11) | +0.135 | −0.29 | −0.17 |
| net out-migration, k per dyad | +0.31 (0.11) | +0.83 (0.27) | +0.130 | −0.28 | −0.08 |
| log out-migrants | +0.028 (0.015) | +0.054 (0.038) | +0.015 | −0.026 | −0.038 |
| out-migrants per 1,000 origin returns | +0.030 (0.021) | +0.067 (0.027) | +0.011 | −0.006 | +0.003 |

| ΔSALT (fixed TY2017) × year, per unit ΔSALT | 2018–19 | 2020–22 | slope | vs trend 18–19 | vs trend 20–22 |
|---|---|---|---|---|---|
| out-migration, k per dyad | +2.2 (2.4) | +7.8 (1.5) | +0.96 | −2.0 | +1.2 |
| net out-migration, k per dyad | +4.3 (1.3) | +15.7 (2.8) | +1.92 | −4.1 | +2.5 |
| log out-migrants | −0.09 (0.27) | +1.01 (0.51) | −0.09 | +0.39 | +1.71 |
| (theirs, time-varying ΔSALT, variant A, net) | +11.3 (4.1) | +42.1 (7.4) | +1.8 | | |

Year by year (variant B, net, thousands per dyad, HighSALT): 2012 −0.78, 2013 −0.65, 2014 −0.55, 2015 −0.72, 2016 −0.38,
2017 0, 2018 −0.28, 2019 −0.26, 2020 +0.15, 2021 +0.39, 2022 +0.22 (SE 0.1–0.3). Log out-migrants: 2012 −0.067, 2014 −0.031,
2016 +0.009, 2018 +0.012, 2019 +0.008, 2020 +0.051, 2021 +0.042, 2022 +0.015. The six states' relative out-migration rises
steadily from 2012; the 2018 and 2019 files are on or under that line; the 2020 and 2021 files are above it in levels and
marginally in logs (SE 0.04). Their Table 7 "2018" and "2019" coefficients are our 2019 and 2020 files, and the "2019" one is the
COVID file. Their 2001 reference and the GFC-era negative coefficients hide the 2010s drift that a 2012-start sample shows.

![HighSALT × year, three samples](../../output/designs/exposure_did/figures/c20_dg_event_high6.png)

## 2. Without CA, NY, FL and TX

Two exclusions. **Strict:** drop the 12 directed dyads among the four (2,438 dyads left; CA and NY stay in the treated group,
with their flows to the other 46 states). **Broad:** drop every dyad with one of the four as origin or destination (2,070 dyads
among the other 46 states; treated = CT PA MA IL vs 42 controls).

| Post × HighSALT, k per dyad-year | all 2,450 dyads | strict (−12 dyads) | broad (other 46 only) |
|---|---|---|---|
| (A) their form, their post files: out / net | 0.440 (0.245) / 0.454 (0.131) | 0.374 (0.209) / 0.383 (0.110) | 0.109 (0.129) / 0.083 (0.049) |
| (B) dyad FE, their post files: out / net | 0.424 (0.203) / 0.457 (0.242) | 0.358 (0.170) / 0.386 (0.209) | 0.094 (0.040) / 0.083 (0.053) |
| (B) post 2018–19: out / net | 0.252 (0.128) / 0.244 (0.142) | 0.221 (0.110) / 0.218 (0.127) | 0.067 (0.027) / 0.053 (0.033) |

| HighSALT × year, variant B, 2018–19 [2020–22] minus 2013–16 | all | strict | broad |
|---|---|---|---|
| out-migration, k per dyad | +0.40 (0.17) [+0.86] | +0.35 (0.14) [+0.68] | +0.12 (0.11) [+0.20 (0.10)]; vs trend −0.14 [−0.19] |
| net, k per dyad | +0.31 (0.11) [+0.83] | +0.28 (0.08) [+0.65] | +0.08 (0.06) [+0.15 (0.08)]; vs trend −0.16 [−0.22] |
| log out-migrants | +0.028 (0.015) [+0.054] | +0.028 (0.015) [+0.051] | +0.015 (0.015) [−0.000 (0.027)]; vs trend −0.03 [−0.08] |
| per 1,000 origin returns | +0.030 (0.021) [+0.067] | +0.020 (0.022) [+0.039] | +0.005 (0.015) [+0.002 (0.018)] |
| ΔSALT17, net, k per dyad | +4.3 (1.3) [+15.7] | +3.5 (0.9) [+11.2] | +0.8 (0.5) [+1.5 (0.9)]; vs trend −0.7 [−0.9] |

- The 12 pairs among the four carry only 15% of the levels effect: they are the largest dyads (NY→FL 45k returns in 2017)
  but they are 12 of 2,450. The remaining 85% is CA and NY (and FL/TX as destinations) in their pairs with the other 46.
- Once every dyad touching the four is gone, CT PA MA IL vs the other 42 show a fifth of the levels effect (0.08–0.12k per
  dyad-year, marginal, and below their own pre-trend) and nothing in logs or rates, in 2018–19 or in 2020–22. In the broad
  sample the log coefficients are 2018 +0.005, 2019 −0.008, 2020 −0.001, 2021 −0.017, 2022 −0.033 (SE 0.013–0.031).
- So Diop & Green's result is a levels result about the four big states, and within those it is the 2020-file acceleration of
  CA/NY → everywhere (notebook 2026-10-29-state-did-big-four). As a test of a tax-induced migration response among the states
  with the same lost subsidy outside the four (CT, MD, MA, NJ lost 0.7–0.9 pp of AGI, the same as CA), it is a null.

![ΔSALT17 × year, three samples](../../output/designs/exposure_did/figures/c20_dg_event_dsalt.png)

## 3. What else the state files show

State-year panel 2012–2022 (`21_soi_mover_trends.R`): AGI and exemptions of out-migrants, in-migrants and non-migrants from
the migration files; returns by AGI bracket from Historic Table 2 (TY = y). Event studies `y ~ HighSALT × year | state + year`,
2016-return weights, SE by state; D_sub (lost subsidy, pp of AGI) as the continuous alternative; samples all 50 / the 46 without
CA NY FL TX. Cells as above.

| six high-SALT states vs the rest | 2018–19 | 2020–22 | slope | vs trend 18–19 / 20–22 |
|---|---|---|---|---|
| log AGI per return, out-migrants / non-migrants | −0.001 (0.013) | **+0.120 (0.034)** | 0.000 | +0.01 / +0.13 |
| log AGI per return, in-migrants / non-migrants | −0.030 (0.023) | −0.036 (0.041) | −0.006 | 0.00 / +0.01 |
| net AGI outflow, % of non-migrants' AGI | +0.39 (0.13) | **+1.47 (0.28)** | +0.155 | −0.30 / +0.40 |
| log AGI per return, movers to no-income-tax states / other movers | +0.02 (0.04) | +0.04 (0.05) | −0.007 | +0.06 / +0.10 |
| share of leavers going to no-income-tax states, pp | +0.33 (0.29) | +1.10 (0.46) | +0.20 | −0.42 / −0.16 |
| log exemptions per return, out-migrants / non-migrants | **+0.012 (0.003)** | **+0.033 (0.010)** | +0.003 | 0.00 / +0.01 |
| log returns with AGI ≥ $200k | **−0.030 (0.009)** | **−0.097 (0.022)** | +0.002 | −0.03 / −0.10 |
| log returns with AGI ≥ $500k | −0.016 (0.021) | −0.068 (0.056) | +0.007 | −0.03 / −0.10 |
| log returns with AGI ≥ $1m | **−0.056 (0.019)** | **−0.137 (0.055)** | +0.005 | −0.06 / −0.15 |
| same, other 46 states only: ≥ $200k / ≥ $1m | −0.052 (0.008) / −0.074 (0.016) | −0.109 (0.020) / −0.160 (0.031) | −0.010 / −0.011 | −0.01 / −0.02; −0.04 / −0.08 |

- **Who leaves.** In 2018–19 the leavers from the six states are no richer relative to stayers than before (the raw log ratio
  is −0.07 for NY and −0.12 for CA in 2017, −0.02/−0.04 and −0.10/−0.09 in 2018–19), and no richer than the leavers from other
  states. From the 2020 file the leavers' relative income jumps: NY +0.14 (2020), +0.29 (2021); CA +0.03, +0.19; CT, NJ, IL, MA
  all +0.15 to +0.30 in 2021. The net AGI outflow of the six states (1.1% of stayers' AGI in 2017, 0.8% in 2018–19) rises to
  1.2–1.6% in 2020–22, +0.4 pp above its trend; among the other 46 states the same series is on trend.
- **Household size.** Leavers from the six states carry more exemptions per return after 2017 (+1.2%, +3.3% in 2020–22,
  precise): families rather than singles, the group for which the cap binds (owners with property tax and two incomes).
- **Destinations.** The share of leavers going to the nine no-income-tax states is 27% in both groups and rises by a quarter of a
  point per year in the six states throughout; no acceleration after 2017. Movers from the high-loss states to those states are
  a little richer than their other movers after 2017 (D_sub version +0.07 (0.045), +0.12 (0.06) per pp of lost subsidy, above
  trend), which is the one place where a tax-motivated composition shift shows.
- **Stocks of top-bracket returns.** The six states' share of the national count of ≥ $1m returns: 43.2% (TY2016), 41.6%
  (2017), 41.6% (2018), 40.9% (2019), 40.4%, 39.7%, 37.9% (2020–22); ≥ $200k: 38.5% → 37.8% → 37.3% → 35.3%; all returns 30.2% →
  29.1%. In the event study the six states' counts of ≥ $1m returns are 5.6% lower in TY2018–19 and 14% lower in 2020–22 than
  their 2013–16 relation to the other states, with no pre-trend. Two cautions. First, bracket counts move with income growth,
  not only with migration: the national ≥ $1m count rose 44% in TY2021 and fell 8.5% in TY2022, and the FL and TX counts jumped
  +51% and +38% in TY2017 (CA +16%, NY +10%), before the cap applied. SOI classifies returns by the address on the return as
  filed, so TY2017 returns filed in 2018 already carry early-2018 addresses; whether that jump is early movers or something
  else in the TY2017 files is open. Second, among the 46 states without the big four the ≥ $1m count effect is −7% (SE 1.6)
  relative to 2013–16 but only −2% relative to the trend in 2018–19 and −8% in 2020–22, so the high-loss states outside the four
  were losing top-bracket share slowly before the cap.

![raw series](../../output/designs/exposure_did/figures/c21_mover_trends.png)

## 4. Migration elasticities

### 4.1 How the literature defines them

- **Stock elasticity** η = d log N_s / d log(1 − τ_s): the percentage change in the number of taxpayers of the relevant group
  located in jurisdiction s per percent change in their net-of-tax rate, τ the *average* tax rate (location is an extensive-margin
  choice, so the ATR, not the MTR, is the price; Kleven, Landais, Muñoz & Stantcheva 2020, JEP). This is the parameter in the
  optimal-tax formulas: with migration the only response the revenue-maximising rate is 1/(1 + η) (Kleven et al. 2020); with a
  labour-supply elasticity e and Pareto parameter a the top rate is 1/(1 + a·e + η) (Lehmann, Simula & Trannoy 2014 extend
  Diamond–Saez to competing governments and work with the *semi-elasticity* of migration, the percentage change in the mass of
  taxpayers per unit of consumption, whose slope along the income distribution shapes the schedule). Estimates: Kleven, Landais,
  Saez & Schultz (2014) 1.6 for foreigners under the Danish scheme; Kleven, Landais & Saez (2013) ≈ 1 for foreign and 0.15 for
  domestic football players; Akcigit, Baslandze & Stantcheva (2016) ≈ 1 for foreign and ≈ 0 for domestic superstar inventors;
  Akcigit et al. (2018) 0.11 for inventors from the state and 1.23 for the others across US states; Agrawal & Foremny (2019) 0.85
  for the top 1% across Spanish regions (log stock ratio on the log net-of-average-tax-rate differential).
- **Flow elasticity** (Moretti & Wilson 2017): with extreme-value idiosyncratic preferences the log odds of moving from o to d,
  log(P_odt / P_oot), is linear in log(1 − τ_dt) − log(1 − τ_ot) with coefficient η_f, estimated with dyad and year fixed effects;
  the elasticity of the probability of moving w.r.t. the origin's net-of-tax rate is η_f(1 − P) ≈ η_f. They find 1.8 for star
  scientists (ATR at the 99th percentile), which converts to a stock change of ≈ 0.4% per year per 1% because the annual flow is
  a small share of the stock: stock elasticity per year ≈ out-rate × |η_out| + in-rate × η_in.
- **Semi-elasticities per percentage point of the tax rate** (Young & Lurie 2025: millionaire flows −0.07 to −0.12 per pp of the top
  rate, a population elasticity of 0.14 with respect to the *tax rate*, which lowers the revenue-maximising combined top rate from
  73% to 66%; Brülhart et al. 2022 for wealth taxes) and the **tax-price elasticity** of Drukker (2025): the elasticity of the
  top-1% population stock with respect to the tax price of SALT, 1 − (federal MTR × deductible share), −0.59 after the cap.
  Giertz & Tosun (2012) simulate fiscal federalism with migration elasticities of 0.3 and 1.
- The elasticity is a ratio of a reform effect (numerator, identified by the DiD) to the change in the tax incentive of the people
  who respond (denominator). Kleven et al. (2020, fn 2) stress that the denominator must be the tax change of the responding
  group; the same reduced-form effect gives an elasticity three times smaller if the denominator is the itemiser's loss instead
  of the state-average loss.

### 4.2 The denominator for the SALT cap

The cap did not change state tax rates; it removed the federal subsidy of state and local taxes for itemisers. The state-level
treatment of `19_net_rate_change_dyads.R`, D_sub = m₁₆·dd₁₆ − m₁₈·dd₁₈ (deducted state income taxes / AGI × the itemisers' federal
marginal rate, 0.28 → 0.24), is the increase in the state's average tax rate in pp of AGI: NY 1.18, CT 0.90, MD 0.86, CA 0.84, MA
0.68, PA 0.54, IL 0.37, FL 0.09, TX 0.03. In log net-of-tax units, x_s = log(1 − ATR₁₆ − D_sub/100) − log(1 − ATR₁₆) with ATR₁₆ =
federal income tax after credits / AGI + state collections / AGI at TY2016 (NY 22.3%, CA 21.0%, FL 14.6%): NY −0.0153, CT
−0.0115, CA −0.0107, NJ −0.0098, MA −0.0087, PA −0.0065, IL −0.0045, FL −0.0010, TX −0.0003; SD across states 0.0033; NY − FL
−0.0143. Two alternative denominators: per itemiser (D_sub / 2016 itemiser share: NY −0.0445, SD 0.0098, three times the state
average) and the TAXSIM cap burden of 2016 owner households (`z1_cap_inc`, NY −0.0104, SD 0.0029). The coefficient of a log
outcome on x × year is directly the elasticity with respect to the cap-induced change in the net-of-tax rate.

### 4.3 Estimates (`22_migration_elasticities.R`)

Cells: 2018–19 minus 2013–16 (SE) | 2020–22 minus 2013–16 (SE) | pre slope | the two post means relative to the 2012–17 trend.
Expected signs: out-migration < 0, in-migration and stocks > 0 (x < 0 where the loss is large).

**Dyad log-odds, Moretti & Wilson form** log(n_odt / nonmig_ot) ~ (x_d − x_o) × year | dyad + year, 2016 origin-return weights,
SE two-way origin + destination; dx > 0 when the origin lost more, so η_f > 0 means flows redirect toward the lower-loss state.

| sample | state-average x | per itemiser | TAXSIM owners |
|---|---|---|---|
| all 2,450 dyads | −0.6 (1.5) \| +7.1 (2.9) \| +0.0 \| +0.3 / +8.0 | −0.1 (0.5) \| +1.7 (1.1) \| +0.0 \| +0.0 / +1.7 | +2.3 (1.6) \| +13.1 (2.9) \| +0.7 \| +0.0 / +9.0 |
| strict (no dyads among the four) | −0.9 (1.5) \| +6.2 (2.9) | −0.2 (0.5) \| +1.3 (1.0) | +2.0 (1.6) \| +12.2 (2.9) |
| broad (no dyad with the four) | −5.9 (1.3) \| −5.0 (3.5) \| −1.2 \| +0.5 / +4.4 | −1.9 (0.5) \| −3.2 (1.2) \| −0.3 \| 0.0 / −0.4 | −1.8 (1.4) \| +3.1 (2.8) |
| 2×2 Post × dx, all dyads: post 2018–19 / their files / 2020–22 | 0.3 (2.2) / 4.9 (2.6) / 8.0 (3.5) | 0.2 (0.8) / 1.4 (0.9) / 2.0 (1.2) | |

**Moretti & Wilson's elasticity proper (E4).** Their equation (3) with the cap as the tax change: log(n_odt / nonmig_ot) ~ Post × dx
| dyad + year, so the coefficient is η (reduced form, η_rf); 2SLS instruments the realised differential log(1 − ATR_dt) − log(1 −
ATR_ot) (federal tax after credits + state collections, over AGI) with Post × dx (η_iv; the first stage is the share of the
cap-induced change that shows up in realised rates); e = η(1 − P) with P = 0.030, the returns-weighted out-of-state move
probability (their P = 0.06). SE two-way origin + destination. State-average x; the per-itemiser x gives η_rf a third as large
with a first stage of 0.23 (the realised state-average rate moves by the state-average loss), so its η_iv is the same number.

| sample | post | η_rf (SE) | first stage (SE) | η_iv (SE) | e_rf | e_iv |
|---|---|---|---|---|---|---|
| all 2,450 dyads | 2018–19 | 0.33 (2.18) | 0.81 (0.17) | 0.41 (2.65) | 0.32 | 0.39 |
| | their files 1819+1920 | 4.93 (2.55) | 0.92 (0.23) | 5.35 (2.53) | 4.79 | 5.19 |
| | 2020–22 | 8.01 (3.46) | 0.98 (0.33) | 8.20 (3.31) | 7.77 | 7.96 |
| strict (no dyads among the four) | 2018–19 | 0.04 (2.22) | 0.81 (0.17) | 0.05 (2.74) | 0.04 | 0.05 |
| | 2020–22 | 7.15 (3.47) | 0.96 (0.34) | 7.44 (3.42) | 6.94 | 7.22 |
| broad (no dyad with the four) | 2018–19 | −4.27 (2.97) | 0.62 (0.21) | −6.92 (4.29) | −4.14 | −6.71 |
| | 2020–22 | −3.33 (4.37) | 0.42 (0.27) | −7.85 (10.19) | −3.23 | −7.61 |
| TAXSIM-owner x, all dyads | 2018–19 / 2020–22 | 2.95 (2.36) / 13.75 (3.49) | 0.91 / 1.32 | 3.25 (2.28) / 10.40 (2.24) | 2.9 / 13.3 | 3.2 / 10.1 |

Pre-COVID the Moretti & Wilson elasticity for all filers is 0.3–0.4 with a 95% interval of about ±5 (±1.5 in per-itemiser units),
so their 1.8 for star scientists is not rejected but an all-filer response of that size would be at the edge; on their post files
it is 4.8–5.2 and in 2020–22 8, and it vanishes (turns negative) once the dyads with CA NY FL TX are dropped. The first stage with
the state-average x is 0.8–1.0: the cap is essentially the whole change in realised net-of-tax differentials over 2016–2022, so
η_rf and η_iv coincide and the elasticity is with respect to the realised state-average net-of-tax rate.

**Yearly elasticities, ours vs Diop & Green (E5).** e_t = η_t(1 − P) from x_sub × year on all dyads (ref 2017); Diop & Green's Table 7
out-migration coefficients (thousands per dyad per unit ΔSALT, ref 2001, their year t = our t+1) re-centred on our 2017, divided by
their mean dyad flow (1.297k) for a proportional change and by |k| = 0.201, the cap-induced log change in 1 − ATR per unit of
SALT17 (slope of x_sub on SALT17 across states); their post coefficients halved because the post-TCJA ΔSALT is half the 2017 one;
and their regressor ΔSALT17 in our log-odds form converted the same way.

| year (our label) | (a) ours, e_t (SE) | (b1) D&G Table 7 converted | (b1') post halved | (b2) ΔSALT17 in the log-odds form |
|---|---|---|---|---|
| 2014 | 4.6 (2.5) | −17 (17) | | 3.9 (2.6) |
| 2016 | 2.7 (2.3) | −15 (17) | | 2.0 (2.4) |
| 2018 | 1.0 (1.3) | −13 (18) | | 1.1 (1.4) |
| 2019 | 4.1 (1.6) | 48 (29) | 24 (14) | 4.3 (1.6) |
| 2020 | 9.9 (2.3) | 74 (31) | 37 (16) | 11.2 (2.4) |
| 2021 | 11.7 (3.0) | | | 13.8 (3.2) |
| 2022 | 8.4 (3.1) | | | 10.1 (3.4) |

Their regressor in our form gives the same series as ours (D_sub is 0.2 × SALT17 by construction); their published levels
coefficients, converted with the mean dyad flow, are 5–8 times larger because a levels regression loads on the largest dyads
(CA/NY → FL/TX, flows of 20–45k against a mean of 1.3k), so the proportional conversion overstates the response of a typical
dyad, and their White SEs give intervals of ±30.

**State rates and stocks** y ~ x_s × year | state + year, 2016-return weights, SE by state.

| outcome, state-average x | all 50 states | other 46 |
|---|---|---|
| log out-of-state rate | −9.4 (1.8) \| −19.6 (3.3) \| −2.6 \| +1.1 / −2.6 | −3.2 (1.8) \| −2.9 (4.3) \| −2.1 \| +4.7 / +10.4 |
| log in-from-other-state rate | −4.1 (2.8) \| +4.4 (5.4) \| +0.2 \| −4.0 / +3.9 | −3.8 (3.3) \| −5.3 (6.9) |
| net out-migration rate, pp (semi-elasticity per log point) | −15 (14) \| −72 (19) \| −10 \| +29 / −2 | −13 (24) \| −9 (42) |
| log returns, all (stock) | +3.1 (0.4) \| +5.0 (0.7) \| +0.3 \| +1.8 / +3.0 | +1.9 (0.8) \| +2.4 (1.4) |
| log returns AGI ≥ $200k (stock) | +4.3 (1.4) \| +11.0 (3.0) \| −0.1 \| +4.2 / +11.1 | +7.1 (1.8) \| +12.5 (3.7) \| +0.6 \| +4.7 / +8.7 |
| log returns AGI ≥ $1m (stock) | +8.8 (3.0) \| +17.8 (7.0) \| −0.9 \| +9.8 / +21.0 | +11.9 (2.4) \| +20.8 (5.5) \| −0.2 \| +11.8 / +21.3 |

| outcome, per-itemiser x (÷ ≈ 3) | all 50 states | other 46 |
|---|---|---|
| log out-of-state rate | −3.0 (0.6) \| −6.1 (1.3) \| −0.8 \| +0.3 / −0.7 | −0.2 (0.5) \| +1.3 (1.2) |
| log returns AGI ≥ $200k / ≥ $1m | +1.7 (0.5) / +3.4 (1.1) \| +3.8 (1.2) / +6.2 (2.6) | +3.0 (0.7) / +5.1 (0.9) \| +4.0 (1.4) / +6.9 (2.1) |
| 2×2 log out-rate: post 2018–19 / their files / 2020–22 | −3.0 (1.0) / −4.8 (1.2) / −6.1 (1.5) | −0.3 (1.0) / 0.0 (1.1) / +1.2 (1.6) |

Reading:

- **Flows, pre-COVID.** Relative to the 2013–16 level the out-migration rate of the high-loss states rose by 9.4% per percent
  of net-of-tax rate lost (state average) in the 2018–19 files; relative to the trend that series had followed since 2012 (−2.6
  per year, i.e. high-loss states' out-migration rising all decade) it rose by nothing (+1.1). In Moretti & Wilson's dyad form
  the elasticity is −0.6 (SE 1.5) in state-average units and −0.1 (SE 0.5) per itemiser: a 95% interval of roughly ±3 and ±1.
  Their 1.8 for star scientists is inside the per-itemiser interval; for the all-filer population an elasticity that large would
  have been visible. In-migration did not respond (−4, SE 3; wrong sign).
- **Flows, 2020–22.** The dyad elasticity is +7 (SE 3) in state-average units and +1.7 (1.1) per itemiser, essentially all of it
  beyond the trend; the state out-rate −20 (3), of which −2.6 is beyond trend (the trend itself is the decade-long rise of CA/NY
  out-migration). These are the pandemic-era CA/NY → FL/TX and CA/NY → everywhere moves; the strict exclusion changes little, the
  broad exclusion removes them (broad: −5.0 (3.5) and, per itemiser, −3.2 (1.2), the wrong sign).
- **Stocks.** The count of all returns in the high-loss states is 3–5% lower per log point (elasticity 3.1, 5.0; 1.8 and 3.0 beyond
  trend), but TY2017 and TY2019–21 return counts moved with filing (stimulus filers, the FL/TX TY2017 jump), so this is not a
  migration elasticity. Top-bracket counts give 4–12 (≥ $200k) and 9–21 (≥ $1m) in state-average units, 1.7–3.8 and 3.4–6.2 per
  itemiser, with flat pre-trends in the all-50 sample. Taken at face value these are large: NY's x = −0.015 and an elasticity of 9
  mean 14% fewer ≥ $1m returns by 2018–19 than the no-cap counterfactual. The flows cannot produce that (2,500 extra out-migrant
  returns per year among 55k ≥ $1m returns would be 4–5% a year, and the out-migration elasticity of all returns is zero beyond
  trend), so the top-bracket stock elasticities mix income growth with migration and should be read as upper bounds. Drukker's
  −0.59 with respect to the tax price (a 50% price rise ≈ the same policy) is the comparable top-1% number; a tax-price elasticity
  of −0.59 corresponds, for the itemisers' net-of-tax change here, to a net-of-tax elasticity of order 5–10, i.e. the same range.
- **Implied stock elasticity from flows.** With an out-migration rate of 3% of returns per year, e = 0.3 pre-COVID implies a
  stock elasticity of 0.01 per year; e = 8 in 2020–22 implies 0.24 per year (the state-level out-rate series gives the same 0.2–0.25
  from 2020 and ≈ 0 beyond trend before). Young & Lurie's 0.14 (population of millionaires per
  percent of the *tax rate*) and Agrawal & Foremny's 0.85 (top 1%, long run) sit in this range; Moretti & Wilson's 0.4 per year
  is above the trend-free estimate.
- **Realised-rate OLS** (the net-of-tax differential from realised federal + state tax / AGI, 2012–19) gives the wrong sign in every
  specification (dyads −2.5 (1.1); top-bracket stocks −5 to −12): a progressive tax makes the realised ATR rise with income
  growth, and growing states gain people, so the panel OLS on realised rates is not usable for this question.

### 4.4 What the SOI state files can and cannot deliver

The optimal-tax formula wants η for top earners with respect to their own net-of-tax rate. The migration files report flows of
all returns and their total AGI, not flows by income bracket, so the only top-income objects are the bracket counts of Historic
Table 2, whose changes are dominated by income growth. The state files therefore bound the *all-filer* response to the
*state-average* tax change (pre-COVID: out-migration elasticity 0 ± 2 beyond trend; dyad form 0 ± 3; per itemiser 0 ± 1) and
show a 2020–22 response concentrated in CA NY FL TX. A top-income elasticity needs microdata or the county/ZIP files by AGI
bracket (county migration files have no bracket split either; the IRS public-use file and the ACS top-1% approach of Drukker
2025 are the routes).

![elasticity event studies](../../output/designs/exposure_did/figures/c22_elasticities.png)
![yearly elasticities, ours vs D&G](../../output/designs/exposure_did/figures/c22_mw_yearly.png)

## Data notes

- File 1617 (our 2017) codes ≈ 30% more movers than adjacent files in every state; proportional, so year FE absorb it in logs,
  but it inflates the 2017 reference of every event study in levels. Hence the differences from the 2013–16 mean above.
- SOI suppresses dyads below 20 returns with the value −1 (69 dyad-years, all among DE MT ND RI SD VT WY). Set to missing here.
- TY2017 return counts jump in FL (+5.3%, ≥ $1m +51%) and TX (+3.3%, +38%) against +1–2% elsewhere; the national ≥ $1m count
  rises 44% in TY2021 and falls 8.5% in TY2022. Bracket counts are not a clean stock of taxpayers.
- Diop & Green's SALT variable is itemised state and local *income* tax deductions / AGI (their moments match that, not income +
  property); it halves in 2018 for every state when the itemiser pool shrank.

## Judgment calls

- Reference year 2017 as in the project; because of the 1617 file every post cell is reported as the difference from the
  2013–16 mean and as the deviation from the 2012–17 linear trend of the coefficients.
- Their controls replaced by the SOI stand-ins available in the repository (log returns, log AGI per return of origin and
  destination); variant B (dyad FE) is the preferred specification. Their post period mapped to files 1819 + 1920; the
  pre-COVID post files (1718, 1819) and 2020–22 reported alongside.
- Suppressed dyad flows (−1) set to missing (earlier scripts 16 and 19 carried the −1 as a count; 69 of 26,950 rows).
- Elasticity denominators: D_sub of script 19 (statutory m = 0.28/0.24; income taxes only), per itemiser = D_sub / 2016 itemiser
  share, and the TAXSIM owner-household burden; ATR₁₆ from Historic Table 2 federal tax after credits plus STC collections.
- Dyad log-odds weighted by 2016 origin returns with two-way clustered SEs; state rates weighted by 2016 returns (project rule).
- Moretti & Wilson's P taken as the returns-weighted out-of-state move probability pooled over 2012–2022 (0.030), so e = 0.97 η; the
  2SLS realised differential uses federal tax after credits + state collections over AGI (no TAXSIM 99th-percentile rate as in theirs).
- Top-bracket stocks at TY = y, i.e. the stock after the moves of file (y−1)(y).
- Report placed in `text/reports/`; numbers also in the notebook entry.
