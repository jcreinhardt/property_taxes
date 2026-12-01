# The SALT cap and interstate migration with imputed itemisers in the ACS microdata

Report, 2026-11-06. Code `code/designs/acs_itemizer/01–06` (and `code/build/soi/13`), outputs `output/designs/acs_itemizer/`, data
`data/built/acs_itemizer/`. Notebook entry `notebook/2026-11-06-acs-itemizer-migration`.

## Summary

1. **PUMA itemiser shares.** The SOI ZIP × AGI-stub files crosswalk cleanly to 2010 PUMAs (ZCTA → tract housing-unit
   shares → PUMA; 2,351 PUMAs, 99.99% of returns). The TY2016 itemiser share ranges from 14% to 51% across PUMAs
   (5th–95th percentile) and from 6% to 94% across AGI stubs within a PUMA, so the calibration has to be by PUMA × stub,
   not by PUMA.
2. **Imputation.** A plain sum of the three items ranked within PUMA is not the best design; four changes matter and are
   implemented. (i) The decision index is the itemisable total *minus the standard deduction of the filing status*, not the
   raw sum: a single filer with $8k of deductions itemises, a couple with $11k does not. (ii) Ranking and calibration are
   within PUMA × AGI stub, which uses the SOI's steep income gradient and makes the within-cell ranking a much smaller
   job. (iii) The relative weights of the three items are chosen so that the imputed itemisers claim property tax,
   mortgage interest and state income tax in the same proportions as the SOI's itemisers do, stub by stub. The data want a
   low weight on property tax (0.2) and mortgage interest (0.4) relative to state income tax: with equal weights 97% of the
   imputed low-income itemisers are owners against 67% in the SOI. (iv) State income tax is recomputed for every head with
   TAXSIM (each year's law, wages plus other income, dependents, ages) instead of the wage-only interpolation of
   `build/acs/02`; this doubles the state tax of the 200k+ group and brings the cap burden into line with the full TAXSIM run
   of `build/exposure/06` (correlation 0.98, 97.5% agreement on who is bitten). The imputed household itemiser share is
   33–36% in every year 2012–21 (SOI: 45m itemisers / 126m households = 36%). 8.1% of 2016 households are bitten by the cap
   (NJ 24%, CT 22%, NY 17%, CA 15%; 74% of the 200–500k stub, 92–96% above 500k), and their net-of-tax rate falls by 0.7%
   (100–200k) to 4.5% (1m+).
3. **Design.** The household-level treated-vs-control comparison the plan asks for cannot measure *out*-migration: the
   ACS observes a mover at the destination with the destination's housing, and interstate movers are renters in 73% of
   cases against 36% of stayers, so a mover's own imputed status says where they landed, not what they left. Two designs
   survive: (a) a **cell design** for out-migration — origin state (residence a year ago) × AGI stub × age × marital
   status cells, each cell's exposure measured on its 2015–17 stayers, out-of-state rate by cell and year, DiD with cell,
   cell-type × year and (optionally) origin × year fixed effects; (b) the household-level design on the **destination
   side** — did cap-bitten households in low-tax states more often arrive from high-SALT states after 2018?
4. **Results and elasticities.** Pre-COVID the evidence for a response is weak and rests on cross-state variation that
   was already trending. Across states, the 2018–19 out-of-state rate rises by 13.5 (SE 6.2) pp per log point of the cap's
   net-of-tax change (flow elasticity −7.3, 95% CI −13.9 to −0.8), with 2019 the only significant year and the flow going
   to the nine no-income-tax states (−5.8 (2.6); FL + TX −4.9 (1.8)). With origin × year fixed effects — the exposed cells
   against the unexposed cells of the same state — the estimate is −8.8 (5.9) overall and +4.5 (13.0) inside the eight
   high-SALT states; the 2016–17 placebo is −7.4 (6.7) across states, and the exposed high-SALT cells' out-migration rose
   from 1.5% to 1.9% between 2012 and 2016 before the cap. From 2021 the response is large and robust to every
   specification (−22 (10) within state, −50 (18) across; elasticities −12 and −27), as in the project's SOI results. The
   destination-side design shows nothing interpretable: the treated-control gap in recent arrivals is the same in the
   placebo as after 2018. Translated to stocks, the across-state 2018–19 estimate implies that the 500k+ cells in
   high-SALT states (net-of-tax rate −3.8%) lost an extra 0.5 pp of households per year, 1% of the stock after two years,
   a stock elasticity of about 0.27 — half of Drukker's (2025) 0.59 for the top 1%. Net of the linear 2012–17 trend the
   across-state estimate is zero and the within-state 2019 estimates (−10 overall, −7.6 to no-income-tax states) are 1.2–1.7
   SE from zero. This is consistent with the prior that the pre-COVID response, if any, is small and goes to Florida and
   Texas; it is not evidence for a sizeable elasticity before 2020. The papers' own event studies, re-estimated on this
   data (§4.4), say the same: Drukker's state-pair stock regression gives his point estimate (−0.65 vs −0.59) with a
   standard error of 0.56 and a pre-period that swings ±0.6; Diop & Green's dyad regression reproduces their net
   out-migration jump on ACS flows (+18 in our 2019, +44 in 2021), but with ΔSALT held at its 2017 value 2018–19 equal
   2015–17 and only 2021 rises, and gross out-migration never moves. Their paper replicates to the letter on 2011–2019
   with their controls (§4.5: Figure 10 out-migration +18.3 (7.5) / +23.7 (8.1) against their +18.4 / +25.2, net +21.3
   (4.2) / +35.3 (5.4) against +21.1 / +36.2); the gross result exists only with their controls, the post-2017 jump halves
   when the regressor is held at its 2017 value (net +8.8 and +15.9 against +12.8 in 2016), and the pre-period drifts.

## 1. Data

- **ACS 1-year microdata 2012–2021** (IPUMS extract `usa_00004`, in `data/database.db`), household heads in households
  (gq 1–2), 12.2m heads. 2010 PUMAs through 2021; 2022+ use 2020 PUMAs and are left out; 2020 (experimental weights,
  25% fewer households) is left out of the regressions. Migration: `migrate1` (same house / within state / other state /
  abroad), `migplac1` (state a year ago). Housing: `proptx99` (bins, top-coded at $10k before 2018), `valueh`,
  `mortamt1/2`, `taxincl`, `insincl`; the mortgage-interest imputation of `build/acs/03` (balance from the payment at the
  year's Freddie Mac rate, first-year interest) is reused. Income: head + spouse `inctot` as the AGI proxy, `incwage`.
- **SOI** ZIP × AGI-stub files TY2011–22 (`returns_zipcode_agi`), state × 10-stub file (`returns_state`): returns,
  itemisers (N04470), claimants and amounts of real-estate tax, state income tax, mortgage interest, charity, total SALT.
- **Crosswalks:** Census ZCTA–tract relationship 2010 (housing units of each piece), tract–PUMA 2010.
- **TAXSIM 35** via `usincometaxes` (WebAssembly; 7,500 households/s on the laptop, 30 min for all heads).
- **PUMA effective property-tax rates** from CoreLogic (`build/exposure/06`) for the top-coded property tax.

## 2. Step 1: PUMA itemiser shares from the SOI (`01_soi_puma_itemizers.R`)

Each ZIP (= ZCTA) is split over 2010 tracts by its housing units, tracts map to PUMAs; 71% of ZCTAs lie in one PUMA. SOI
cells with fewer than 20 returns are blank in the source and drop out; PUMA × stub shares come from the ZIPs that report.
Checks: the PUMA-aggregated shares by stub reproduce the state file to within 0.3 pp (6.0 / 19.2 / 38.7 / 53.5 / 76.3 /
94.0% for the six stubs in TY2016). Cell sizes are comfortable up to the 100–200k stub (median 7,200 returns) and thin in
the 200k+ stub (median 1,700, 10th percentile 480), so PUMA × stub cells with fewer than 1,000 returns use the state × stub
share (this affects 13% of heads, nearly all in the top stub). The ZIP file stops at 200k+; the state file's 200–500k,
500k–1m and 1m+ shares (94 / 96 / 97%) are so close that the PUMA 200k+ share is used for all three ACS top bins.

## 3. Step 2: imputing who itemises (`02_impute_itemizers.R`)

### 3.1 Is there a better design than ranking on the sum?

Yes, in four respects, all implemented; a fifth is a limitation that no weighting fixes.

1. **Subtract the standard deduction.** Under 2017 law a household itemised if SALT + mortgage interest + charity +
   other exceeded $6,350 (single), $9,350 (head of household) or $12,700 (joint), plus $1,250–1,550 per person 65+. The
   economically relevant index is `items − standard deduction`, so a within-PUMA ranking on the raw sum puts a couple with
   $11k above a single filer with $8k although only the latter itemises. The index used here subtracts the filing-status
   standard deduction (filing status from marital status and own children).
2. **Calibrate within PUMA × AGI stub, not within PUMA.** Itemisation rises from 6% to 94% across the six SOI stubs
   while it varies from 14% to 51% across PUMAs; the stub carries more information than the place. Ranking within PUMA ×
   stub means the index only has to order households of similar income, where measurement error in the items matters
   most, and the cross-stub pattern (and whatever under-reporting differs by income) is taken from the SOI directly.
3. **Choose the relative weights from SOI moments.** Measurement error of different size in the three items makes the
   optimal index a weighted sum (the reliability-ratio logic: a noisier item deserves a smaller weight), and the ACS lacks
   charity altogether, which correlates with income. Neither the sizes of the errors nor their consequence for the ranking
   can be read off the ACS, but the SOI reports, by stub, the share of itemisers who claim real-estate tax, mortgage
   interest and state income tax. The weights (w_pt, w_mi) on property tax and mortgage interest relative to state income
   tax are chosen on a grid (0.2–2) to minimise the squared gap between those shares in the SOI and among the imputed
   2016 itemisers (stubs 2–6, 15 moments). The loss surface is smooth; the minimum is w_pt = 0.2, w_mi = 0.4 (loss 0.069
   against 0.200 at equal weights). The floor of the grid binds for property tax. The reason is visible in the moments:

   | stub (AGI) | owner share of itemisers: equal weights / chosen / SOI | mortgage-interest claimants: equal / chosen / SOI | state-income-tax claimants: equal / chosen / SOI |
   |---|---|---|---|
   | 25–50k | 0.96 / 0.76 / 0.70 | 0.88 / 0.66 / 0.59 | 0.69 / 0.75 / 0.61 |
   | 50–75k | 0.92 / 0.71 / 0.81 | 0.83 / 0.58 / 0.71 | 0.79 / 0.80 / 0.73 |
   | 75–100k | 0.91 / 0.81 / 0.86 | 0.83 / 0.73 / 0.76 | 0.84 / 0.84 / 0.78 |
   | 100–200k | 0.92 / 0.88 / 0.90 | 0.82 / 0.79 / 0.80 | 0.84 / 0.84 / 0.82 |
   | 200k+ | 0.91 / 0.90 / 0.92 | 0.71 / 0.70 / 0.76 | 0.84 / 0.84 / 0.84 |

   With equal weights almost every imputed itemiser below $100k is a mortgaged owner; in the SOI a third of the
   low-income itemisers are renters who itemise on state income tax, charity and medical expenses. The chosen weights
   move the low stubs toward the SOI and leave the top stubs, where everyone itemises, unchanged. So the plan's hunch is
   half right: a dollar of mortgage interest should count more than a dollar of property tax (0.4 vs 0.2), but both should
   count less than a dollar of state income tax, because that item is measured best (it is computed, not reported) and
   because it proxies for the missing charity. The three definitions agree for 86–90% of households; they disagree
   mostly in the 50–100k stubs, where the cap barely bites (1–3% of households), so the treatment group is insensitive to
   the choice (§3.3).
4. **Compute state income tax properly.** `build/acs/02` ran TAXSIM on a 100k sample and interpolated state tax on
   wages only, so non-wage income was ignored; at the top this halves state tax. All 12.2m heads now go through TAXSIM
   with each year's law, wages, other income, dependents, ages, and property tax and mortgage interest (for the states
   that allow itemising). Among 200k+ itemisers the imputed SALT rises from $19k to $24k against $42k in the SOI; the
   remaining gap is the open-ended SOI stub (the ACS top-codes income and under-samples the very rich) and SOI amounts
   that include prior-year balances. The arithmetic cap burden now matches the full TAXSIM run of `build/exposure/06` on
   the 861k 2016 owner heads: correlation 0.98, 12.1% vs 10.0% bitten, 97.5% agreement, mean burden $377 vs $331.
5. **What stays unfixable.** Charity (59–96% of itemisers claim it, $2–17k by stub) and medical deductions are not in
   the ACS; SOI returns are tax units while the ACS unit is the head's tax unit (a household's other filers are ignored,
   so the household itemiser share, 35%, exceeds the return share, 30%, by construction); property tax is top-coded at
   $10k before 2018 (replaced by max($10k, PUMA effective rate × house value), 3–5% of heads, exactly the bitten ones);
   mortgage interest assumes a fresh 30-year loan and overstates seasoned loans by about a quarter ($11.4k vs $8.8k in the
   100–200k stub).

### 3.2 Other choices

- Fixed TY2016 shares in every year ("would itemise under 2017 law"), with the ACS income deflated to 2016 dollars (CPI-U)
  before the stub is assigned. Without the deflation the household share drifts from 32% to 39% over 2012–21 as nominal
  income crosses fixed stub cut-offs; with it the share is 33–36% in every year. Calibrating each pre-2018 year to its own
  SOI shares on nominal stubs gives 36% (2012) to 35% (2017), the same picture.
- The 2018-law cap burden is arithmetic: lost deduction = max(std18, SALT + MI18 + charity) − max(std18, min(SALT, 10k) +
  MI18 + charity) for imputed itemisers, times the 2018 federal marginal rate on AGI − deductions (no AMT, credits or
  phase-outs); charity for imputed itemisers is the SOI state × stub mean per itemiser (needed because whether a household
  keeps itemising under the $24k standard deduction depends on it). `dcap_y` is the burden in % of AGI; `ntr_d` the change
  in log(1 − average tax rate), the object the migration literature uses.

### 3.3 Who is treated

| stub (AGI, 2016 $) | imputed itemisers | bitten by the cap | burden if bitten | Δ log net-of-tax rate if bitten |
|---|---|---|---|---|
| < 25k | 5% | 0.0% | $230 | −1.1% |
| 25–50k | 18% | 0.3% | $300 | −0.8% |
| 50–75k | 37% | 1.1% | $450 | −0.8% |
| 75–100k | 52% | 3.0% | $550 | −0.7% |
| 100–200k | 75% | 19.5% | $880 | −0.7% |
| 200–500k | 91% | 74% | $3,300 | −1.4% |
| 500k–1m | 98% | 92% | $13,800 | −3.2% |
| 1m+ | 97% | 96% | $32,600 | −4.5% |

By state (2016, all households): share bitten NJ 24%, CT 22%, DC 21%, MA 18%, NY 17%, CA 15%, MD 14%, VA 14%, OR 12%, MN
12%, IL 12%; mean Δ log net-of-tax rate DC/CT/NJ −0.33%, NY −0.26%, CA −0.23%, MA −0.18%; FL, TX, WA, NV, TN below −0.03%.
The equal-weight index gives the same treatment group: 8.1% bitten under both, 99.9% of households classified alike, correlation of the burdens 0.999 — the weights only reorder households in stubs the cap does not reach.

## 4. Step 3: migration designs

### 4.1 Why the household-level out-migration comparison is not identified

The ACS asks where the household lived a year ago but records income, tenure, property tax and mortgage payments at
the current address. Interstate movers observed in 2016 are owners in 27% of cases against 64% of stayers, imputed
itemisers in 31% vs 35%, bitten in 5.4% vs 8.2%, at the same mean income. Classifying a mover by destination housing
therefore mechanically assigns the control status to most households that left, whatever they were at the origin, and a
treated-vs-control out-migration rate is biased toward zero or below. Imputing a mover's origin status from the origin
cell's stayers does not help: if treated households move more, the mover's true probability of having been treated
exceeds the cell mean, and the imputation removes exactly the effect of interest. The "naive" comparison in
`04_household_level.txt` shows the pattern: bitten households have an out-of-state rate of about a third of the others
in every period. The itemisation threshold is also not where the treatment is: a household just above the 2017 cut-off
has SALT far below $10k and loses nothing, so a comparison "near the threshold" would compare untreated with untreated.

### 4.2 Cell design for out-migration (`03_cell_outmigration.R`)

- Heads aged 25+, 2012–19 (2021 as the COVID extension). Origin `o` = `migplac1` for interstate movers, the current state
  otherwise; movers from abroad excluded. Cell `g` = AGI stub (7: <25k … 200–500k, 500k+) × age (25–44, 45–64, 65+) ×
  married. 1,907 origin × cell combinations with at least 30 exposure heads, 17,163 cell-years, 51 origins.
- Exposure `E_og` = mean Δ log(1 − ATR) from the cap over the cell's 2015–17 same-house heads (also: burden in % of AGI,
  share bitten, the SOI-only excess SALT per return by state × stub, and the equal-weight variant). Across cells the SD of
  E is 0.41 log-% and 0.39 within state; the top cells of the eight high-SALT states (CA NY NJ CT MA MD IL DC) have
  E = −3.8% (500k+) and −1.6% (200–500k) against −1.7% and −0.7% elsewhere; cells below $100k have E ≈ 0 everywhere.
  Correlation with the SOI-only measure across cells: −0.85.
- Outcome: out-of-state rate of cell (o, g) in year t = hhwt-weighted share of heads who lived in o a year ago and now
  live elsewhere, overall and by destination (nine no-income-tax states; FL + TX; other). Mean 2012–17: 1.84% of heads (1.85% in the ≥ 100k cells).
- `r_ogt = α_og + λ_gt [+ μ_ot] + Σ_τ β_τ 1(t = τ) E_og + ε`, 2016 cell base as weights (project rule), SE clustered by
  origin state. "Across states" = cell + cell-type × year FE: the identifying variation is both within state across cells
  and across states within cell type. "Within state" adds origin × year FE, which removes everything the project's SOI
  designs have already shown to be a smooth pre-trend at state level.

**Raw rates** (% of heads leaving the state in the past year):

| | 2012 | 2013 | 2014 | 2015 | 2016 | 2017 | 2018 | 2019 | 2021 |
|---|---|---|---|---|---|---|---|---|---|
| AGI ≥ 100k, high-SALT origins | 1.47 | 1.51 | 1.67 | 1.88 | 1.89 | 1.76 | 1.96 | 1.98 | 2.53 |
| AGI ≥ 100k, other origins | 1.82 | 1.89 | 1.97 | 2.02 | 2.00 | 1.94 | 2.00 | 1.96 | 1.93 |
| AGI < 100k, high-SALT origins | 1.64 | 1.78 | 1.79 | 1.93 | 1.91 | 2.01 | 1.99 | 1.86 | 2.24 |
| AGI < 100k, other origins | 1.78 | 1.88 | 1.84 | 1.83 | 1.85 | 1.84 | 1.87 | 1.83 | 1.82 |

The exposed group's rate rises by 0.4 pp from 2012 to 2016, by 0.2 pp from 2017 to 2018–19, and by 0.8 pp by 2021.

**2×2 DiDs** (pp of out-of-state rate per log point of E; post = 2018–19; placebo post = 2016–17 on 2012–17):

| FE | period | all destinations | no-income-tax states | FL + TX | other states |
|---|---|---|---|---|---|
| across states | 2018–19 | **−13.5 (6.2)** | **−5.8 (2.6)** | **−4.9 (1.8)** | −7.7 (5.5) |
| across states | placebo 2016–17 | −7.4 (6.7) | −3.5 (2.6) | −2.0 (2.4) | −3.9 (6.5) |
| across states | 2021 | **−50.5 (18.1)** | **−18.6 (6.3)** | **−12.0 (4.4)** | **−31.8 (13.0)** |
| within state | 2018–19 | −8.8 (5.9) | −5.1 (3.2) | −4.8 (2.7) | −3.6 (5.1) |
| within state | placebo 2016–17 | +5.2 (7.4) | −1.4 (3.4) | −0.5 (2.6) | +6.6 (7.1) |
| within state | 2021 | **−22.2 (9.9)** | −6.3 (5.1) | −3.7 (3.8) | **−15.9 (7.3)** |

A negative coefficient is more out-migration where the cap cut the net-of-tax rate more. Other exposure measures give the
same picture (per % of AGI: +0.19 (0.09) across, +0.12 (0.08) within; per $k of SOI excess SALT per return: +0.004
(0.002) and +0.003 (0.002); equal-weight index: −13.6 (6.2) across, −8.8 (5.9) within).

**Event studies** (E_ntr, ref. 2017; across states / within state):

| | 2012 | 2013 | 2014 | 2015 | 2016 | 2018 | 2019 |
|---|---|---|---|---|---|---|---|
| all destinations, across | +12.8 (15.0) | +27.2 (9.8) | +15.9 (12.9) | −15.1 (8.4) | +5.6 (8.5) | −2.6 (9.0) | −8.9 (9.1) |
| all destinations, within | −3.5 (14.2) | +7.1 (10.7) | −1.7 (14.1) | −18.4 (7.9) | +2.2 (7.6) | −8.2 (10.0) | −14.1 (8.6) |
| no-income-tax states, across | +0.3 (5.2) | +6.4 (4.8) | +1.3 (3.9) | −3.2 (3.8) | −4.7 (4.8) | −3.3 (5.2) | **−8.4 (3.8)** |
| no-income-tax states, within | −3.5 (5.7) | +2.0 (5.2) | −1.0 (4.8) | −2.5 (4.0) | −5.3 (6.3) | −3.7 (5.6) | **−10.1 (4.4)** |

The pre-period is noisy and not flat (2013 and 2015 are 2–3 SE from zero in opposite directions); the only post
coefficient beyond two SE is 2019 for the no-income-tax destinations. Fitting a linear trend to the 2012–17 coefficients and extrapolating it: across states the pre-period slope is −4.6 per
year, the trend alone reaches −8.3 in 2018 and −12.8 in 2019, and the deviations are +5.6 and +4.0 (all destinations), −3.4
(2019, no-income-tax states) and −3.3 (2019, FL + TX) — the across-state "effect" is the pre-trend. Within state the slope is
−0.4 and the 2019 deviations are −9.9 (SE 8.6) for all destinations, −7.6 (4.4) for the no-income-tax states and −7.0 (4.2)
for FL + TX: the same size as the raw coefficients, 1.2–1.7 SE from zero.

**Subsamples** (2018–19, E_ntr, all destinations): AGI ≥ 100k cells −2.6 (7.4) within state, −12.8 (6.1) across; AGI ≥
200k −12.3 (17.6) within, −10.6 (6.5) across; high-SALT origins only (within state) +4.5 (13.0); other origins −6.0
(11.0). The within-state comparison of exposed against unexposed cells therefore carries no signal inside the eight
states where the cap mattered; the across-state estimate is driven by the exposed cells of those states against the same
cells elsewhere, i.e. by the state-level variation of Diop & Green and Drukker, on top of the 2012–16 rise in those cells'
out-migration. Movers in the exposed cells 2012–19 (unweighted heads): 4,243 interstate moves out of 241,934 heads in the 200k+ cells of the high-SALT states (6,060 of 327,277 elsewhere) and 8,576 of 554,400 in their 100–200k cells; the design is not short of movers, it is short of clean variation.

![cell event studies](../../output/designs/acs_itemizer/figures/03_es_cells.png)

### 4.3 Household-level design on the destination side (`04_household_level.R`)

`y_i ~ i(year, treated_i, ref 2017) | PUMA × year`, hhwt, SE by state; treated = bitten imputed itemiser; y = arrived from
another state in the past year, from one of the eight high-SALT states, from any other state. Samples: all heads; imputed
itemisers only (the narrow control: itemisers the cap did not touch); AGI ≥ 100k. By destination type.

- Arrivals of any origin: treated minus control falls by 0.4–0.9 pp in 2018–19 in every destination type — and by the
  same amount in the 2016–17 placebo. It is the mechanical effect of §4.1 (arrivals rent) plus a trend in the gap.
- Arrivals from high-SALT states into the nine no-income-tax states: 2018–19 −0.04 (0.14) pp against a placebo of −0.23
  (0.09); itemisers only +0.11 (0.14) against −0.07 (0.06); AGI ≥ 100k −0.18 (0.15) against −0.21 (0.10); 2021 +0.33
  (0.17), +0.26 (0.17), −0.17 (0.15). The event study has the treated-control gap rising from −0.46 in 2012 to zero in
  2017 and staying there. On a base of 0.78% of bitten households in no-income-tax states having arrived from a high-SALT
  state in the past year, nothing here is distinguishable from the pre-existing drift.

![in-migration event studies](../../output/designs/acs_itemizer/figures/04_es_inmig.png)

### 4.4 The papers' event studies, reproduced on the same data (`05_paper_event_studies.R`)

The figures in §4.2–4.3 are not the papers' figures and should not look like them. They regress a cell's **out-of-state
rate** (pp) on a **continuous within-state exposure** (log points of the net-of-tax change) with cell and cell-type × year
fixed effects, so a coefficient is "pp of out-migration per log point", the variation is exposed against unexposed cells,
and the pre-period is centred on 2017 by construction. The papers plot other objects:

| | Drukker (2025) Fig. 4 | Diop & Green (2026) Fig. 10 | §4.2 here |
|---|---|---|---|
| unit | state pair (1,275) × year | origin × destination dyad (2,450) × year | origin state × income-age-marital cell × year |
| outcome | ln of the relative **stock** of top-1%-AGI households | **flow** in thousands of households, gross and net | out-of-state **rate** of the cell, pp |
| treatment | post-2017 log tax-price ratio of SALT, state level | ΔSALT = income-tax deductions / AGI, origin − destination, time-varying | cell's Δ log net-of-tax rate, 2015–17 stayers |
| FE | state j, state k, year | origin, year | cell, cell-type × year (+ origin × year) |
| reference | 2017 (year 0 = 2018), 90% CI | 2001, White SE | 2017, SE by origin state |

Script 05 estimates the two papers' specifications on the ACS itemiser build (and Diop & Green's also on the SOI state
files), plus the project's own Figure 2 design.

**(A) Drukker Fig. 4.** Top 1% = heads at or above the national (weighted) 99th AGI percentile of the year ($382k in 2012,
$481k in 2017, $535k in 2021); τ_j = 1 − (2018-law deduction value) / SALT for the 2015–17 top-1% heads of state j, i.e.
the post-cap tax price of a dollar of SALT (TX 0.68, FL 0.80, CA 0.94, NY 0.94, NJ 0.94, CT 0.95; SD of ln τ 0.10 against
0.03 before the cap); ln(N_jt / N_kt) on ln(τ_j / τ_k) × year with state j, k and year FE, three-way clustered SE (pair,
j × year, k × year), ζ = 1 (his unadjusted columns), 2020 absent:

| | 2012 | 2013 | 2014 | 2015 | 2016 | 2018 | 2019 | 2021 | 2×2 DiD 2018–19 |
|---|---|---|---|---|---|---|---|---|---|
| top-1% stock | −0.20 (0.92) | +0.27 (0.98) | −0.63 (0.62) | −0.32 (0.92) | +0.51 (0.93) | −1.30 (0.79) | −0.13 (0.86) | −0.83 (0.83) | −0.65 (0.56) |
| minus the 65–75th-pct stock | −0.28 (0.95) | +0.28 (0.93) | −0.60 (0.62) | −0.22 (0.91) | +0.58 (0.90) | −1.39 (0.84) | −0.15 (0.86) | −0.81 (0.83) | −0.73 (0.56) |

The DiD point estimate is Drukker's (−0.59, his Table 4 unadjusted −0.35 to −0.59), but it is one standard error from
zero and the event study is noise: the pre-period swings ±0.6 and the 90% bands are ±1.4, against ±0.3 in his figure.
The reason is the sample: the top 1% is 75 heads per state-year at the median and 2–9 in the smallest states, so
ln(N_j / N_k) moves by tenths from sampling alone. The eight high-SALT states hold 50–55% of the top-1% households in
every year without a trend (52.6% in 2017, 49.7% in 2018, 53.4% in 2019, 50.7% in 2021). How his confidence bands get
that narrow on the same survey is not reproducible from the paper.

**(B) Diop & Green Fig. 10.** Flows between the 50 states (ACS: heads with `migplac1` ≠ `statefip`, hhwt; SOI: the state
migration files), in thousands per dyad, on ΔSALT + ΔSALT × year with origin and year FE, White SE, reference 2012 (their
first year is 2001); year = ACS survey year = second year of the SOI file, so their labels are one lower and their "2019" is
our 2020, which the ACS does not have. Coefficients in thousands of households per dyad per unit ΔSALT:

| net out-migration | 2014 | 2015 | 2016 | 2017 | 2018 | 2019 | 2020 | 2021 | 2022 |
|---|---|---|---|---|---|---|---|---|---|
| ACS, time-varying ΔSALT (paper) | +2.8 (2.1) | +5.0 (2.4) | +4.9 (2.3) | +4.0 (2.2) | +6.0 (2.6) | **+18.1 (4.2)** | — | **+43.5 (7.4)** | — |
| SOI, time-varying ΔSALT | +5.9 (1.8) | +1.2 (1.5) | +5.8 (2.1) | +11.2 (2.7) | +6.7 (2.2) | **+22.9 (4.2)** | +37.5 (5.5) | +51.7 (7.5) | +48.3 (7.7) |
| ACS, ΔSALT fixed at TY2017 | +2.9 (2.1) | +4.7 (2.3) | +5.3 (2.3) | +4.7 (2.2) | +6.6 (2.6) | +5.3 (2.3) | — | **+16.8 (3.8)** | — |
| SOI, ΔSALT fixed at TY2017 | +5.9 (1.8) | +1.3 (1.5) | +6.3 (2.1) | +12.0 (2.7) | +7.4 (2.2) | +9.0 (2.3) | +16.4 (3.0) | +22.3 (3.9) | +20.0 (3.8) |
| **gross out-migration**, ACS, time-varying | +0.6 (3.4) | +1.5 (3.5) | +1.8 (3.5) | +1.4 (3.5) | +2.2 (3.6) | −5.2 (5.8) | — | +7.0 (7.9) | — |
| gross, SOI, time-varying | +1.7 (5.2) | −1.0 (4.8) | +1.7 (5.3) | +4.4 (6.2) | +1.8 (5.4) | −11.9 (8.5) | −3.1 (9.1) | +1.2 (10.5) | −2.9 (11.3) |
| gross, ACS, fixed 2017 | +1.4 (3.3) | +2.4 (3.5) | +2.6 (3.5) | +2.3 (3.5) | +3.3 (3.6) | +2.6 (3.6) | — | +8.4 (4.5) | — |

(Diop & Green Table 7, their labels: net 2016 +8.1 (3.1), 2017 +2.8 (2.6), 2018 +16.3 (4.4), 2019 +31.4 (5.7); gross 2018
+16.9 (7.5), 2019 +23.7 (8.2).) The ACS reproduces the SOI files and the paper: net out-migration in the paper's
specification jumps in our 2019 (their 2018) to +18 against their +16, and in 2021 to +44. Two things make the picture.
First, the regressor: TCJA cut the itemiser pool from 31% to 11% of returns, so SALT / AGI measured on itemisers halves in
TY2018 (SD of ΔSALT 0.022 → 0.012) while the flows do not, and a coefficient per unit ΔSALT doubles mechanically; with
ΔSALT held at its 2017 value the ACS gives +6.6 and +5.3 in 2018–19, the same as 2015–17 (+4.7 to +5.3), and the first
real rise is 2021 (+16.8 (3.8)), exactly as in the SOI files (+9.0 in 2019, +16.4 in 2020, +22.3 in 2021). Second, gross
out-migration shows nothing in either data set at any point; their gross result comes from their population and income
controls (notebook 2026-10-27). So the papers' event studies and the §4.2 cell event studies agree once the objects are
the same: no gross out-migration response before 2020, a net response that is a 2010s drift plus a 2020+ jump.

**(C) The project's Figure 2 design** (`code/paper/fig2_mover_rates_acs.R`, with the new index): heads in the two 3-pp
percentile bands of the itemiser index just above the 2017 itemisation cutoff (treated; 51% imputed itemisers for MFJ)
against the two bands just below (control; 28%), within year × filing group; mover ~ i(year, treated, ref 2017) + age +
children | state × year + treated, SE by state. MFJ, interstate moves: every coefficient within ±0.05 pp (SE 0.09–0.10);
any move: 2018 +0.61 (0.26), 2019 +0.09 (0.27), 2021 +0.16 (0.23), pre-period within ±0.3. Childless singles: interstate
−0.14 (0.25) and −0.21 (0.17) in 2018–19 after +0.37 (0.18) in 2015; any move −0.2 to −0.6 after a pre-period of −0.2 to
−0.9. Nothing at the itemisation margin, as §4.1 predicts (the cap does not bite there, and movers' index is the
destination's).

![Drukker Fig. 4 on the ACS](../../output/designs/acs_itemizer/figures/05_drukker_fig4.png)

![Diop & Green Fig. 10 on ACS flows and SOI files](../../output/designs/acs_itemizer/figures/05_diop_green_fig10.png)

![Figure 2 design on the itemiser index](../../output/designs/acs_itemizer/figures/05_fig2_bands.png)

### 4.5 Diop & Green replicated to the letter, 2011–2019 (`06_diop_green_replication.R`)

Their specification, their controls, their sample, their standard errors: SOI state-to-state files, 50 states, all
ordered origin × destination dyads (2,450 per year, "duplicates" kept except in their no-duplicates columns), year t = SOI
file t/t+1 (our other scripts label it t+1), SALT = itemised state and local **income**-tax deductions / AGI by state and
tax year (this is the variant whose moments match their Table 1: mean 0.0245, SD 0.0149, max 0.068 against their 0.026,
0.015, 0.068; income + real-estate taxes would be 0.038), ΔSALT = origin − destination, White SEs, origin fixed effects,
and the Table A.1 controls for origin and destination: ln per-capita personal income and ln population (BEA SAINC1),
FHFA all-transactions house price index (annual mean) and its change, BLS unemployment rate, real GDP growth (BEA
SAGDP1), plus the no-sales-tax destination indicator; no-income-tax destination indicator in the interactions
(`build/soi/13_state_controls.R`). The one difference is the sample start, 2011 instead of 2001, so the reference year
of the ΔSALT × year terms is 2011; their coefficients are re-based to 2011 for comparison by subtracting their 2011 value.

**Table 7 / Figure 10** (thousands of households per dyad per unit ΔSALT, White SE):

| | 2012 | 2013 | 2014 | 2015 | 2016 | 2017 | 2018 | 2019 |
|---|---|---|---|---|---|---|---|---|
| out-migration, here | +0.9 (4.8) | +0.9 (4.6) | −0.5 (4.3) | +0.5 (4.7) | +3.3 (5.6) | +0.1 (4.8) | **+18.3 (7.5)** | **+23.7 (8.1)** |
| out-migration, theirs re-based | +0.9 (4.6) | +1.7 (4.4) | +0.4 (4.0) | +2.1 (4.5) | +6.0 (5.4) | +2.7 (4.7) | **+18.4 (7.5)** | **+25.2 (8.2)** |
| net out-migration, here | +1.3 (1.5) | +5.1 (1.8) | +0.8 (1.5) | +5.7 (2.1) | +11.8 (2.8) | +6.7 (2.2) | **+21.3 (4.2)** | **+35.3 (5.4)** |
| net out-migration, theirs re-based | +1.5 (2.1) | +5.7 (2.4) | +1.6 (2.1) | +6.5 (2.6) | +12.9 (3.1) | +7.6 (2.6) | **+21.1 (4.4)** | **+36.2 (5.7)** |

The other tables reproduce the same way (full output in `06_diop_green.txt`): Table 6 Post × ΔSALT +20.5 (5.3) for
out-migration against their +19.6 (5.3), +23.3 (3.5) for net against +24.5 (3.4); the triple interaction with
no-income-tax destinations +47.6 (18.9) against +86.2 (18.8); Table 2 column 1 SALT Origin +23.3 (17.3) against +23.3
(7.4) and SALT Destination −28.1 (2.1) against −23.7 (1.2); Table 9 DiD Post × HighSALT +0.41 (0.24) against +0.63
(0.28) for out-migration and +0.38 (0.13) against +0.48 (0.16) for net; the AGI tables (4, 5, 8, 10) likewise. So the
paper is what their data and specification give, and the 2001–2010 years change nothing after 2011.

What the replication adds (figure `06_fig10_variants.png`):

- **Their gross out-migration result is a controls result.** Without the controls the ΔSALT × year coefficients for
  gross flows are −10 and −1 in 2018–19 (notebook 2026-10-27, and §4.4); with their ln population, income, HPI,
  unemployment and GDP-growth controls for both ends of the dyad they become +18 and +24. The net result does not need
  the controls (+23 vs +25 in Post × ΔSALT either way).
- **The regressor halves in 2018.** TCJA cut the itemiser pool from 31% to 11% of returns, so SALT / AGI measured on
  itemisers falls from a mean of 0.028 to 0.013 and the SD of ΔSALT from 0.022 to 0.012 in TY2018–19 while the flows do
  not; a coefficient per unit ΔSALT doubles mechanically. With ΔSALT held at its TY2017 value, same controls, same
  everything: out-migration 2018 +3.6 (4.8), 2019 +7.2 (5.0); net 2018 +8.8 (2.2), 2019 +15.9 (2.9) — against 2016
  +12.8 (2.8) and 2017 +7.5 (2.2). Relative to 2017 the net effect is +1.3 in 2018 and +8.4 in 2019.
- **The pre-period is not flat in their own numbers.** Net out-migration on ΔSALT rises from +1.5 in 2012 to +6.5
  (2015), +12.9 (2016), +7.6 (2017) in their Table 7 (re-based), and here +5.7, +11.8, +6.7, all 2–4 SE from zero; their
  "no long-term trend before 2018" rests on the 2001 base, which sits where the 2010s drift started.
- **2020–21 (files 1920, 2021):** their specification +29.7 and +27.5 for out-migration, +46.4 and +42.7 for net;
  fixed-2017 ΔSALT +10.0 / +8.7 and +20.7 / +17.4. The 2020 file (their "2019") is the address change between the
  TY2019 and TY2020 returns, i.e. moves during 2020.
- **Clustering by origin** (50 clusters) halves the SEs of the year interactions instead of raising them: the White SEs
  are driven by the heteroskedasticity across dyads of very different size, not by within-origin correlation.
- **ACS flows, same specification and controls** (household heads, `migplac1` → `statefip`, hhwt; ACS survey year s is
  their year s − 1, and ACS 2020 is unusable, so their 2019 is missing): out-migration 2018 +12.9 (5.2) and 2020 +23.7
  (7.0); net 2018 +14.9 (4.1), 2020 +38.0 (7.1); with fixed-2017 ΔSALT +2.3 (3.2) / +7.6 (3.9) and +4.8 (2.3) /
  +15.4 (3.6), against 2015–17 values of +2.4 to +3.0 and +4.8 to +6.3. The ACS says what the SOI files say.

![Diop & Green Figure 10 replicated](../../output/designs/acs_itemizer/figures/06_fig10.png)

![Figure 10 variants](../../output/designs/acs_itemizer/figures/06_fig10_variants.png)

**Without the big four.** Same specification and controls on two subsamples: (i) no dyad with NY, CA, FL or TX as
origin or destination (46 × 45 = 2,070 dyads a year, 84% of the sample); (ii) only the 12 ordered dyads among the four
dropped (the six pairs seen from both ends; 2,438 dyads a year, 99.5% of the sample). Thousands of households per dyad
per unit ΔSALT, White SE:

| ΔSALT × year, SOI 2011–19 | 2015 | 2016 | 2017 | 2018 | 2019 | Post × ΔSALT (Table 6) |
|---|---|---|---|---|---|---|
| out-migration, all dyads | +0.5 (4.7) | +3.3 (5.6) | +0.1 (4.8) | **+18.3 (7.5)** | **+23.7 (8.1)** | +20.5 (5.3) |
| out-migration, no dyad touching the four | +1.2 (2.3) | +1.6 (2.7) | +0.8 (2.4) | +6.5 (3.9) | +7.3 (4.1) | +6.4 (2.7) |
| out-migration, only the 12 dyads among the four dropped | +0.5 (3.6) | +2.6 (4.3) | +0.1 (3.7) | **+14.9 (5.9)** | **+19.0 (6.2)** | +16.5 (4.1) |
| net, all dyads | +5.7 (2.1) | +11.8 (2.8) | +6.7 (2.2) | **+21.3 (4.2)** | **+35.3 (5.4)** | +23.3 (3.5) |
| net, no dyad touching the four | +1.4 (0.5) | +2.5 (0.7) | +1.6 (0.5) | **+4.6 (1.0)** | **+6.5 (1.2)** | +4.5 (0.8) |
| net, only the 12 dyads among the four dropped | +4.4 (1.4) | +9.2 (2.0) | +5.2 (1.7) | **+16.8 (3.2)** | **+27.4 (3.8)** | +18.3 (2.5) |

- **The 12 flows among the four are not the result.** Dropping them (0.5% of the dyads) takes a fifth off the
  coefficients (+18 / +24 → +15 / +19 for out-migration, +21 / +35 → +17 / +27 for net) and none of the significance.
  The CA/NY → FL/TX flows are the largest dyads, but the ΔSALT × year coefficient is driven by every flow out of (and
  into) the four states, not by the flows between them.
- **The four states are the result.** Removing every dyad that touches NY, CA, FL or TX cuts the out-migration
  coefficients from +18 / +24 to +6.5 (3.9) / +7.3 (4.1), on a pre-period of +0.8 to +1.6, and the net coefficients from
  +21 / +35 to +4.6 (1.0) / +6.5 (1.2), on a pre-period that was already +1.4 to +2.5 in 2015–17. Post × ΔSALT falls from
  +20.5 to +6.4 (out) and from +23.3 to +4.5 (net), i.e. to a fifth. The level effect of ΔSALT itself drops from 26.4 to
  7.9 (out) and from 12.7 to 2.3 (net), so the whole cross-sectional "taxes drive migration" result of their Tables 2–3 is
  the four states too. With ΔSALT held at its TY2017 value the remaining 46 states give +1.0 (2.4) / +1.3 (2.4) for
  out-migration and +2.1 (0.5) / +2.5 (0.6) for net against +3.0 (0.7) in 2016: nothing after 2017 that was not there
  before. Through 2021: +7.9 / +10.7 (out) and +7.0 / +7.6 (net), the same slow drift.
- **ACS flows agree:** without the four, 2018 +6.3 (2.9) / +4.2 (1.6) and 2020 +5.4 (3.2) / +3.2 (1.8), against +12.9 /
  +14.9 and +23.7 / +38.0 with them.

So their post-2017 effect is a statement about CA and NY losing households to FL and TX and to everywhere else,
measured in levels where those four states are 3–5 times the size of the average state; among the other 46 states the
relationship between ΔSALT and flows after 2017 is a continuation of its 2015–17 drift, about a fifth of the headline in
the paper's own units and nothing once the regressor is held fixed.

![Figure 10 without the big four](../../output/designs/acs_itemizer/figures/06_fig10_subsamples.png)

### 4.6 Hypothetical itemisers from the rank of itemisable expenses (`19_hypothetical_itemizers.R`, `20_itemizer_did.R`, 2026-11-09)

A second household-level design, as specified on 2026-11-09: assign every head a hypothetical itemiser status from its
position in the distribution of the three itemisable expenses, with two multipliers for under-reporting, then compare the
interstate moves of itemisers and non-itemisers before and after 2018.

**Construction.** Index = m_sit × state income tax (TAXSIM) + m_pt × property tax + mortgage interest; itemiser if the
index exceeds the 2017 standard deduction of the filing status. On the 2017 cross-section the multipliers are fitted by
least squares in logs to three SOI TY2017 moments: the itemiser share (47.0m itemisers over 120.0m ACS households, 39.2%),
deducted state income tax ($368bn) and deducted real-estate tax ($219bn). Result m_sit = 1.70, m_pt = 1.15: share 33.5%,
state income tax $379bn, real-estate tax $221bn; mortgage interest $389bn against the SOI's $287bn (untargeted); implied
itemised deductions of the imputed itemisers $990bn plus SOI charity per itemiser = $1,208bn against $1,400bn total. The
share and the two aggregates cannot be matched together: along the share-only curve (39%) real-estate tax runs to $480bn,
so the fit settles at a third of households, which is also what the returns-share target (31%) gives (1.65, 1.15, 33.2%).
Itemisers by AGI bin track the SOI (29 vs 38% at 50–75k, 49 vs 53% at 75–100k, 73 vs 76% at 100–200k, 92 vs 94% above
200k); by state the correlation is 0.91 with a 6 pp mean gap, the high-SALT states too high (NJ 53 vs 42%). The same rule
in every year, expenses in 2017 dollars, gives 32–34% itemisers 2012–21 (the cutoff is about the 52nd percentile of the
index). Marginal rates (TAXSIM, year's law, `19a_taxsim_mtr.R`) in 2017: federal 21.8% for itemisers vs 11.7% for
non-itemisers, state 4.9% vs 2.8%; both are in `heads_hyp.parquet` for every head and year.

**Result.** Out-of-state move rate, itemisers vs non-itemisers (pp, origin × year FE, hhwt, SE by origin state):

| | 2012 | 2014 | 2016 | 2018 | 2019 | 2021 | DiD 2018–19 vs 2015–17 | placebo 2016–17 vs 2013–15 |
|---|---|---|---|---|---|---|---|---|
| all origins | −0.39 (0.07) | −0.26 (0.07) | −0.03 (0.04) | +0.02 (0.05) | +0.10 (0.04) | +0.25 (0.07) | +0.13 (0.03) | +0.24 (0.05) |
| high-SALT origins | −0.21 (0.03) | −0.14 (0.11) | −0.04 (0.07) | −0.06 (0.11) | +0.16 (0.06) | +0.12 (0.13) | +0.09 (0.05) | +0.13 (0.05) |
| other origins | −0.48 (0.10) | −0.32 (0.08) | −0.02 (0.05) | +0.05 (0.06) | +0.06 (0.06) | +0.32 (0.08) | +0.14 (0.04) | +0.29 (0.06) |
| to no-income-tax states, all | −0.07 (0.03) | −0.03 (0.02) | −0.01 (0.03) | +0.02 (0.02) | +0.04 (0.03) | −0.05 (0.03) | +0.05 (0.02) | +0.04 (0.01) |

The itemiser − non-itemiser gap rises on a straight line from −0.39 pp in 2012 to zero in 2017 and keeps rising at the
same slope after: the 2018–19 DiD (+0.13) is half the placebo on the pre-period (+0.24), the slope is the same in the
high-SALT and the other origins, the triple difference itemiser × post × high-SALT origin is −0.05 (0.06), and the
AGI ≥ 100k heads in high-SALT origins give +0.15 (0.34). The dyad version (rates per 1,000 origin heads of the group,
dyad × group and dyad × year FE, three-way SE) gives +0.021 (0.008) for 2018–19 against a 2012–16 run of −0.076 → −0.004.
What the design measures is the convergence of owners' and renters' mobility over the 2010s (itemisers are 83% owners),
not the cap. The status of a mover is the destination's housing (22.7% of interstate movers are imputed itemisers against
35.1% of stayers), so the level of the gap is not interpretable either; only its change is, and that change is a trend.

![hypothetical itemisers vs non-itemisers](../../output/designs/acs_itemizer/figures/20_es_itemizers.png)

### 4.7 Individual cap exposure: probability of moving and choice of destination (`21_individual_exposure.R`, 2026-11-09)

Instead of the itemiser dummy, each head's own change in the effective post-itemisation SALT rate from the TCJA, T_i =
100 × [MTR₂₀₁₇ × SALT × item₂₀₁₇ − MTR₂₀₁₈ × min(SALT, $10k) × item₂₀₁₈] / AGI (pp of AGI), with SALT = 1.70 × state income
tax + 1.15 × property tax at the head's expense rank, itemisation under the 2017 and the 2018 rules (standard deductions
$12,700 / $24,000 for MFJ etc.), and the federal brackets of each year at AGI minus the standard deduction. T is positive for
33% of heads (mean 0.75 pp, 90th percentile 2.8, 99th 5.5); by AGI stub in high-SALT origins 0.4 (<25k) → 1.5 (75–100k)
→ 3.7 (100–200k) → 5.3–5.7 (200k+), half that elsewhere; by state CT 1.8, NJ 1.7, NY 1.5, DC 1.4, MA 1.3. Interstate
movers have T = 0.50 against 0.76 for stayers (destination housing again).

**(a) Probability of an interstate move.** 100 × 1[moved to another state] on T and Post × T (or T × year) with origin ×
year FE, hhwt, two-way clustering by origin-state-year and destination-state-year (destination = current state):

| pp of move probability per pp of AGI lost | 2018–19 vs 2015–17 | 2018–19 vs 2012–17 | 2021 vs 2015–17 | placebo 2016–17 vs 2013–15 | T main effect |
|---|---|---|---|---|---|
| all heads | +0.000 (0.088) | +0.017 (0.079) | +0.035 (0.113) | +0.046 (0.081) | −0.29 |
| high-SALT origins | −0.009 (0.075) | −0.007 (0.067) | −0.008 (0.108) | +0.019 (0.063) | −0.37 |
| other origins | +0.015 (0.112) | +0.048 (0.101) | +0.091 (0.140) | +0.079 (0.107) | −0.20 |
| AGI ≥ 100k | −0.039 (0.295) | −0.068 (0.261) | −0.043 (0.390) | −0.013 (0.294) | −0.43 |
| itemisers (2017 rule) only | −0.043 (0.089) | −0.071 (0.080) | −0.102 (0.111) | −0.035 (0.077) | +0.06 |

The year coefficients are within ±0.05 (SE 0.12–0.14) in every year 2012–2021; with the itemiser indicator included
alongside, Post × T is −0.05 (0.10); the triple interaction with high-SALT origins is −0.02 (0.02). Against a move rate of
2.1%, a head losing 1 pp of AGI (the 90th percentile of exposed heads loses 3.9) changes its move probability by 0.00 pp
with a 95% interval of ±0.17 pp, i.e. ±8% of the rate per pp. The dummy's trend in §4.6 does not appear here: the
exposure is concentrated on higher-income itemisers whose relative mobility did not drift, whereas the dummy contrasts
owners with renters.

**(b) Destination choice conditional on moving.** 203,824 interstate movers 2012–19 and 2021 × 49 alternatives (10.0m
rows), y = 100 × 1[chosen] (mean 2.04), hhwt, two-way clustered origin-year and destination-year:

| | coefficient (pp of choice probability) |
|---|---|
| Post × (DIFF_o − DIFF_d), mover + destination FE | +0.18 (0.10) |
| T × DIFF_d, mover + destination FE | +1.19 (0.09) |
| Post × DIFF_d | −0.27 (0.12) |
| Post × T × DIFF_d | −0.02 (0.16) |
| same with destination × year FE: Post × T × DIFF_d | −0.02 (0.16) |
| no-income-tax destination: T × NIT_d / Post × NIT_d / Post × T × NIT_d | −0.90 (0.11) / +0.19 (0.11) / +0.03 (0.18) |
| high-SALT origins, Post × T × DIFF_d (destination × year FE) | +0.19 (0.18) |
| placebo 2016–17 vs 2013–15, Post × T × DIFF_d | −0.12 (0.20) |

Exposed movers have always chosen high-rate destinations more and no-income-tax states less (T × DIFF_d +1.2, T × NIT_d
−0.9, both t > 8): the rich move between NY, NJ, CT, CA and MA. After 2018 that pattern does not change: the triple
interactions are zero with intervals of ±0.3 pp per pp × pp, in the full sample, the high-SALT origins and the placebo.
The one marginal entry, Post × (DIFF_o − DIFF_d) +0.18 (0.10) without the mover's own exposure, is the state-level
destination shift of §4.5 seen from the mover's side (destinations whose rate rose less gained share), and it does not
load on the movers who were exposed.

![individual exposure x year](../../output/designs/acs_itemizer/figures/21_es_exposure.png)

## 5. Step 4: elasticities

The cell regressions give the semi-elasticity of the annual out-migration flow: β pp of out-of-state rate per log point
of the net-of-tax rate. Dividing by the mean rate gives the flow elasticity ε_out = d log(out-rate) / d log(1 − ATR):

| specification | β (pp per log point) | ε_out | 95% CI |
|---|---|---|---|
| across states, 2018–19 | −13.5 (6.2) | −7.3 | −13.9 to −0.8 |
| within state, 2018–19 | −8.8 (5.9) | −4.8 | −11.0 to +1.5 |
| across states, placebo 2016–17 | −7.4 (6.7) | −4.0 | −11.2 to +3.2 |
| across states, 2021 | −50.5 (18.1) | −27 | −47 to −8 |
| within state, 2021 | −22.2 (9.9) | −12 | −23 to −1.5 |
| log-rate regression, across / within, 2018–19 | — | −11.7 (4.6) / −9.5 (4.1) | |

Flow elasticities are large numbers by construction (Kleven et al. 2020): the exposed 500k+ cells in high-SALT states had
E = −3.8%, so the across-state β implies +0.5 pp on an out-migration rate of about 2% per year, a 25% increase in the
flow. In stock terms that is −0.5% of the group per year, −1% after the two pre-COVID years, a stock elasticity of
0.27 with respect to the net-of-tax rate, rising to about 0.6 if the 2019 coefficient alone is used and far more from
2021. Drukker (2025) reports −0.59 for the 99th-percentile household's relative population stock with respect to the
relative tax price (2012–20, state level); Moretti & Wilson (2017) 1.8 for star scientists; Agrawal & Foremny (2019) 0.85
in Spain; Young & Varner (2011) and Young et al. (2016) near zero for millionaires. The pre-COVID ACS estimate here sits at
the low end and is not robust to the within-state comparison or to the placebo; the 2021 estimates are in Moretti–Wilson
territory but coincide with remote work.

**On the prior.** Nothing within the high-SALT states separates exposed from unexposed cells before 2020. What there is
runs from the exposed cells of CA NY NJ CT MA to FL and TX (FL + TX take −4.9 of the −13.5 across-state coefficient, the
nine no-income-tax states −5.8), it is visible only in 2019, and it sits on a rise in those cells' out-migration that
started in 2012. The 2021 ACS shows the same jump the SOI 2020–22 files show.

### 5.1 Elasticities from the Diop & Green event studies (`07_soi_elasticities.R`)

Their coefficient b_t is thousands of households per dyad per unit of ΔSALT (the SALT / AGI difference between origin
and destination). Three steps turn it into an elasticity with respect to the net-of-tax rate:

1. **The cap's change in each state's log net-of-tax rate**, from the SOI TY2017 state × AGI-stub file: lost federal
   tax = 2018 marginal rate × SALT above $10k per claimant, summed over stubs, divided by AGI net of federal tax (average
   rate 14.7%). NY −2.43 log points, CA −2.08, CT −1.96, NJ −1.83, MA −1.27, MD −1.25; TX, FL, WA, TN −0.1 to −0.2;
   returns-weighted mean −0.91. This is the ratio of aggregates, an income-weighted average of the household changes.
   The ACS imputation's household-weighted mean (build 02, non-movers 2015–17) is one eighth of it (NY −0.26, mean
   −0.10) because 92% of households have no change; the two rank the states the same (correlation 0.95).
2. **k = d(Δ log net-of-tax) / d(SALT / AGI)** across the 50 states, returns-weighted: −0.330 (SE 0.020, R² 0.85) on
   the income-weighted measure, −0.041 on the household-weighted one. A NY–FL dyad (ΔSALT 0.04) therefore has a
   net-of-tax differential change of −1.3 log points.
3. **Flow elasticity** ε = b / (k × F), F = the sample's mean dyad out-flow 2011–17 (1.382k households with all
   dyads, 0.815k without the big four), also the base for net flows; **stock semi-elasticity** per year for an origin
   with N returns = 49 b / (k N).

The valid conversion uses the coefficients on ΔSALT held at its TY2017 value, since k is defined on TY2017 SALT and the
paper's time-varying regressor halves in 2018 (its elasticities are about twice as large and are listed in the output
file). White SEs, k treated as fixed. Negative = more out-migration when the origin's net-of-tax rate falls.

| ΔSALT fixed at TY2017 | all dyads: b | ε (SE) | without NY CA FL TX: b | ε (SE) |
|---|---|---|---|---|
| out-migration, 2018 vs 2011 | +3.6 (4.8) | −7.8 (10.4) | +1.0 (2.4) | −3.9 (8.7) |
| out-migration, 2019 vs 2011 | +7.2 (5.0) | −15.8 (11.0) | +1.3 (2.4) | −4.7 (9.0) |
| out-migration, 2019 vs 2017 | +4.4 (5.3) | −9.6 (11.6) | +0.5 (2.5) | −1.8 (9.5) |
| out-migration, Post × ΔSALT | +3.3 (2.8) | −7.2 (6.2) | +0.6 (1.4) | −2.3 (5.3) |
| net out-migration, 2018 vs 2011 | +8.8 (2.2) | **−19.4 (4.9)** | +2.1 (0.5) | **−8.0 (2.0)** |
| net out-migration, 2019 vs 2011 | +15.9 (2.9) | **−34.9 (6.4)** | +2.5 (0.6) | **−9.2 (2.3)** |
| net out-migration, 2019 vs 2017 | +8.4 (3.4) | **−18.4 (7.6)** | +0.6 (0.7) | −2.4 (2.7) |
| net out-migration, Post × ΔSALT | +7.1 (1.8) | **−15.5 (4.0)** | +1.2 (0.4) | **−4.5 (1.5)** |

(The paper's own time-varying regressor gives −40 to −77 with all dyads and −17 to −27 without the four; the
household-weighted k multiplies every entry by eight.)

Stock semi-elasticities per year (fixed-2017 regressor, 2019 vs 2011): with all dyads the net coefficient implies
0.79% of a mean-sized state's returns per 100 log points, 0.24% for NY and 0.13% for CA (the levels specification gives
every origin the same extra households per dyad, so the rate falls with state size); NY's −2.43 log points then mean
0.6% of its households per year in extra net out-migration, 1.2% over 2018–19, against 0.1% per year from the no-big-four
sample (0.12% per 100 log points). Net of 2017 the no-big-four numbers are zero.

**Reading.** Gross out-migration never yields a measurable elasticity: every out-migration entry is within one SE of
zero. The net flows do, and they are enormous in flow terms, −15 to −35 with all dyads and −4 to −9 without the big
four, because the cap moved net-of-tax rates by 1–2 log points while net flows between high- and low-SALT states rose by
a fifth: a flow elasticity of that size is what the paper's estimates mean once converted, and it is three times
Moretti–Wilson's 1.8 for star scientists even in the restricted sample. Relative to 2017 and without the big four the
elasticity is −2.4 (2.7), i.e. nothing distinguishable from the 2015–17 drift. The stock elasticities are ordinary in
size (0.1–0.8 per year) because the base is all returns, not the exposed households.

## 6. Judgement calls

- Unit of calibration: the head's tax unit (head + spouse) stands in for the SOI return; other filers in the household are
  ignored. AGI proxy = head + spouse total income, deflated to 2016 dollars by the CPI-U for the stub; fixed TY2016 shares
  in all years.
- PUMA × stub cells with < 1,000 returns use the state × stub share; the PUMA 200k+ share is used for all three ACS top
  bins.
- Index weights chosen on a 10 × 10 grid from the SOI claimant shares of stubs 2–6; the grid floor (0.2) binds for property
  tax. Equal weights and the uncalibrated rule are kept as variants.
- Top-coded property tax (≥ $10k) replaced by max($10k, PUMA effective rate × house value) in every year, including
  2018+ where finer bins exist, to keep the series comparable across the top-code change.
- State income tax from TAXSIM for every head (each year's law; property tax and mortgage interest passed for state
  itemisation; non-wage income floored at zero), replacing `imp_stateinctax`; written to a new parquet, the database
  columns are untouched.
- Cap burden arithmetic under 2018 brackets, no AMT, credits or phase-outs; charity imputed for imputed itemisers from
  the SOI state × stub mean per itemiser; `ntr_d` uses the arithmetic federal tax plus state tax over AGI.
- Cells: stub (7) × age (3) × married; exposure from 2015–17 same-house heads (≥ 30 heads); 2016 base weights; SE by
  origin state (51 clusters); heads 25+; 2020 and 2022+ excluded; movers from abroad excluded from both numerator and
  denominator.
- High-SALT group = CA NY NJ CT MA MD IL DC (largest mean cap burden in the 2016 imputation); no-income-tax states = AK
  FL NV NH SD TN TX WA WY as elsewhere in the project.
- Elasticity reported as β / mean 2012–17 rate; the stock translation uses the 500k+ high-SALT cells' exposure and a 2%
  base rate.
- Paper reproductions (05): Drukker's top 1% = national weighted 99th AGI percentile of each year; his tax price from
  the 2018-law arithmetic of 2015–17 top-1% heads (ratio of sums), no Saiz adjustment, the 65–75th percentile band as
  the "70th percentile" control; Diop & Green with reference 2012, no controls, 50 states, ACS flows of heads 18+;
  Figure 2 bands 3 pp wide, anchor = share of heads not itemising in 2017 within filing group, controls age and children
  only (the ACS housing controls of `fig2` are not in `heads.parquet`), unweighted like `fig2`, SE by state.
- Diop & Green replication (06): sample 2011–2019 with reference year 2011 (their 2001 start dropped); SALT = income-tax
  deductions / AGI, the variant matching their Table 1 moments; per-capita income and population from BEA SAINC1 (they
  cite the Census Bureau; BEA's population is the Census estimate); FHFA all-transactions index averaged over quarters,
  unemployment averaged over the seasonally adjusted months, real GDP growth from chained 2017 dollars; "no duplicates" =
  origin FIPS < destination FIPS; DC excluded as in the paper; AGI flows in $ millions; ACS flows mapped to their year as
  survey year − 1.
- Elasticities from their estimates (07): cap-induced net-of-tax change from the SOI TY2017 stub means (excess over $10k
  per claimant from the stub mean, 2018 bracket rates by stub, federal ATR 14.7% for the net-of-tax denominator, no
  itemiser-pool loss); k from a returns-weighted cross-state regression on TY2017 SALT / AGI; income-weighted k as the
  headline, household-weighted (ACS) k reported; F = mean dyad out-flow 2011–17 of the sample as the base for both gross
  and net; fixed-2017 regressor as the valid conversion; stock semi-elasticities per year at the mean state, NY and CA.
- Nothing committed; the worktree's `data/` symlink to the main checkout is removed at the end.

## 7. Extensions not done

- Origin at MIGPUMA level (`migpuma1`, `migpumanow`) would allow within-state exposure variation across places as well as
  cells, with the PUMA × stub SOI shares from step 1 as the exposure directly.
- Including 2022–23 needs the SOI tables on 2020 PUMAs (tract–PUMA 2020 file is in `data/external/puma_rel/`).
- A fully TAXSIM-based cap burden (2018 law with and without the cap) for every head, as `build/exposure/06` does for 2016
  owners, costs about 1.5 h and would replace the arithmetic burden.
- Randomisation inference over which states are "high-SALT", as the SOI notebook entries suggest.

Sources read for the literature placement: Drukker, *International Tax and Public Finance* 2025 (ACS + TAXSIM, state
level, tax price of SALT); Diop & Green, SSRN 2026 (SOI); Kleven, Landais, Muñoz & Stantcheva, *JEP* 2020; Moretti & Wilson,
*AER* 2017; Agrawal & Foremny, *REStat* 2019; Young & Varner, *NTJ* 2011; Young, Varner, Lurie & Prisinzano, *ASR* 2016; the
project's notebook entries of 2026-10-21 (migration nulls), 2026-10-27 (Diop & Green reconciliation) and 2026-10-29
(state DiDs).
