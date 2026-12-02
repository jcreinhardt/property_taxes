---
date: 2026-11-02
title: Why the higher-rate side's bills lag its prices after 2017: levy limits, chosen levies or composition? District-level F-33 and roll aggregates at state borders
question: The effective-rate gap at state lines narrows after 2017 because the high side's bills do not keep up with its prices (42). Is that levy limits binding (the levy cannot grow with the market), levies chosen lower everywhere (tax competition / cap response), or composition (new parcels, exemptions diluting bills per parcel)? Use the district-level F-33 revenue detail and the CoreLogic roll aggregates.
status: current
code: property_taxes 60b9940 + uncommitted code/designs/border_rd/43_border_levies_f33.R (branch claude/tax-rate-appraisal-variation-3db049)
tags: border, levy limits, district finance, F-33, roll aggregates, difference in discontinuities, tax competition, state aid
---

Builds on [2026-11-02-border-narrowing-vs-revaluation](../2026-11-02-border-narrowing-vs-revaluation/README.md) (the
narrowing survives revaluation: bills, not rolls) and [2026-11-02-border-designs-synthesis](../2026-11-02-border-designs-synthesis/README.md)
(the narrowing is the one effect that survives; property tax per pupil −6 to −12% in high-gap pairs).

## Answer
**Limits bind, not composition and not a general levy cut.** With districts as units (2,363 within 15 mi of a line, 75 pairs,
equal district weights, h = 15, 2020-24 vs 2017, high minus low side): parcels, parcels with a bill and the billed share
do not move in any group (|δ| ≤ 0.02, SE 0.004-0.01) and total bills track bills per parcel to the third decimal, so
composition is out. Bills per parcel are not lower anywhere (cap states −0.02 (0.03), no-limit states +0.03 (0.02),
rollback states +0.03 (0.03)), so "levies chosen lower everywhere" is out too. What differs is the relation of bills to
prices: on the high side of **cap-state** pairs bills stayed flat while prices rose (+0.03) and the effective rate fell
−0.23 pp (0.07) on a 2.2 pp level; on the high side of **no-limit** pairs bills outpaced prices (+0.03 vs −0.01) and the
rate fell only −0.07 pp (0.06, n.s.); rollback states sit between (bills +0.03, prices +0.07, rate −0.12 (0.04)). The
school levy says the same: property tax per pupil is flat in cap states (−0.01 (0.02)), **up +0.18 (0.06) in no-limit
states**, down −0.18 (0.04) in rollback states (TX −0.12 with HB 3's 2020 compression; KS / LA −0.24 on a steep
pre-trend of −0.11 a year, not interpretable). Contrast no-limit minus cap: bills per parcel +0.05 (0.03), property tax per
pupil +0.19 (0.06), effective rate +0.16 pp (0.09); at h = 30 +0.05 (0.02), +0.14 (0.05), +0.11 (0.07). Where the levy
was capped the state filled the gap: state revenue per pupil on the capped high side +0.10 (0.03) (pre slope +0.02 a
year), total revenue +0.04 (0.02), spending +0.02 (0.01); in no-limit states state aid fell −0.09 (0.03) while the levy
rose, spending −0.06 (0.03).

| high side within 15 mi, equal district weights, h = 15; 2020-24 mean of the change in the gap vs 2017, est (SE by county); pre slope 2013-17 in brackets where |t| ≥ 2 | cap (45 pairs, 1,008 districts) | none (11 pairs, 171) | rollback (19 pairs, 157) | none − cap | rollback − cap |
|---|---|---|---|---|---|
| log bills per billed parcel (roll) | −0.022 (0.030) | +0.029 (0.023) [pre −0.014] | +0.031 (0.034) [pre −0.022] | +0.051 (0.033) | +0.053 (0.041) |
| log total bills (roll) | −0.021 (0.031) | +0.030 (0.023) | +0.015 (0.034) [pre −0.021] | +0.050 (0.034) | +0.035 (0.042) |
| log residential parcels (roll) | +0.001 (0.004) | +0.001 (0.006) | −0.016 (0.011) | −0.000 (0.007) | −0.017 (0.011) |
| log AV per parcel (roll) | −0.057 (0.031) | +0.005 (0.029) [pre −0.15] | +0.093 (0.039) | +0.062 (0.040) | +0.151 (0.047) |
| log nominal rate (bills / AV) | +0.036 (0.034) | +0.024 (0.020) [pre +0.14] | −0.063 (0.023) | −0.011 (0.038) | −0.098 (0.038) |
| log median sale price | +0.025 (0.023) | −0.007 (0.023) | +0.068 (0.030) | −0.033 (0.031) | +0.042 (0.037) |
| effective rate, pp (sales) | −0.232 (0.068) | −0.073 (0.056) | −0.115 (0.037) | +0.159 (0.086) | +0.117 (0.074) |
| new-construction sales per 1,000 parcels | +0.07 (0.18) | −0.33 (0.37) | +0.27 (0.44) | −0.40 (0.36) | +0.21 (0.44) |
| log property tax per pupil (F-33) | −0.009 (0.022) | +0.176 (0.059) | −0.179 (0.037) [pre −0.071] | +0.185 (0.060) | −0.170 (0.038) |
| log property tax, total (F-33) | −0.031 (0.021) | +0.094 (0.052) [pre −0.054] | −0.122 (0.037) [pre −0.079] | +0.125 (0.053) | −0.091 (0.040) |
| log state revenue per pupil (F-33) | +0.097 (0.033) [pre +0.019] | −0.086 (0.029) [pre +0.026] | +0.063 (0.045) [pre +0.030] | −0.183 (0.039) | −0.033 (0.052) |
| log total revenue per pupil (F-33) | +0.043 (0.015) | +0.019 (0.029) [pre +0.018] | −0.033 (0.021) [pre +0.014] | −0.024 (0.028) | −0.076 (0.022) |
| log current spending per pupil (F-33) | +0.019 (0.012) | −0.062 (0.033) | +0.020 (0.018) | −0.080 (0.032) | +0.002 (0.020) |
| log pupils (F-33) | −0.013 (0.010) | +0.006 (0.029) [pre −0.016] | +0.046 (0.020) | +0.019 (0.029) | +0.059 (0.020) |

- **Pooled district-level RD (all pairs, equal weights, h = 15; SE by county [by pair]).** Effective rate −0.204 pp (0.056)
  [0.074] on a high-side level of 2.07 pp vs 1.30 on the low side, pre slope 0.003 (0.011); median sale price +0.024 (0.019);
  bills per parcel −0.012 (0.025), total bills −0.012 (0.026), parcels −0.000 (0.004), AV per parcel −0.040 (0.026), nominal
  rate +0.028 (0.028); property tax per pupil −0.011 (0.021), total property tax −0.030 (0.020) (pre −0.010 (0.005)), state
  revenue per pupil +0.071 (0.030) (pre +0.020 (0.005)), total revenue +0.034 (0.014), spending +0.009 (0.012), pupils
  −0.006 (0.010), new-construction sales +0.03 (0.17). h = 30: rate −0.217 (0.046), price +0.032 (0.017), bills per parcel
  −0.019 (0.015), total bills −0.024 (0.015), parcels −0.005 (0.003), property tax per pupil −0.023 (0.014), total −0.041 (0.013),
  state revenue +0.072 (0.023), spending +0.010 (0.009). Pupil weights, capped at the 95th percentile (12,119 pupils; uncapped,
  the ten largest districts — New York City alone 9% — carry 23% of the weight and put pre-trends of −0.08 a year into AV per
  parcel): rate −0.228 (0.075), price +0.037 (0.023), bills per parcel +0.008 (0.040), total bills +0.004 (0.041), parcels −0.004 (0.005), AV per parcel
  −0.005 (0.046), nominal rate +0.013 (0.048), property tax per pupil −0.036 (0.023), total −0.028 (0.021), state revenue +0.044 (0.029), total revenue
  +0.023 (0.012), spending −0.008 (0.011), pupils +0.004 (0.010), new construction +0.42 (0.32); no pre slope beyond |t| 2.
  Uncapped pupil weights: rate −0.37 (0.11), price +0.08 (0.03), bills per parcel +0.03 (0.05) on a pre slope of −0.024 (0.009),
  property tax per pupil −0.06 (0.03), spending −0.04 (0.02) — the 39/40 tract-level numbers, which are also metro-weighted.
- **By the state's levy-offset slope** (a01: ≤ −0.7 "levy fixed, rate offsets the roll", 41 pairs; > −0.7 "rate fixed", 34 pairs;
  equal, h = 15): the rate narrows the same (−0.216 (0.069) vs −0.183 (0.072)); in rate-fixed states (CA FL IL KY MS MT NE OK OR SD
  WA, GA WY, LA MD TX) bills per parcel −0.050 (0.025), AV per parcel −0.104 (0.028) and parcels −0.014 (0.006) fell relative
  while prices did not rise (−0.019 (0.031)); in levy-fixed states bills +0.002 (0.032), AV −0.015, prices +0.041 (0.023). Contrast
  rate-fixed minus levy-fixed: bills −0.052 (0.036), AV −0.090 (0.040), price −0.060 (0.037). The AV-cap states hold the roll
  down; the levy-cap states hold the levy down while the roll follows prices.
- **Capped pupil weights by regime** (h = 15): cap bills +0.002 (0.047), price +0.045 (0.028), rate −0.267 (0.096), property tax per
  pupil −0.025 (0.024), state revenue +0.065 (0.034); none bills 0.000 (0.026), price −0.036 (0.027), rate −0.111 (0.039), property
  tax per pupil +0.037 (0.054), state revenue −0.084 (0.023), spending −0.060 (0.021); rollback bills +0.058 (0.046), price +0.059
  (0.025), rate −0.082 (0.038), property tax per pupil −0.164 (0.042) on a pre slope of −0.097 (0.030). Contrast none − cap: rate
  +0.156 (0.100), state revenue −0.149 (0.037), spending −0.058 (0.022), bills −0.001 (0.040).
- **Any limit vs none** (equal, h = 15): limit −0.020 (0.021) vs +0.177 (0.059) for property tax per pupil (contrast +0.198 (0.059));
  bills per parcel −0.017 (0.028) vs +0.029 (0.023) (+0.046 (0.031)); rate −0.223 (0.063) vs −0.076 (0.056) (+0.147 (0.081));
  state revenue +0.094 (0.032) vs −0.084 (0.029) (−0.178 (0.037)).
- **40's grouped contrast with district units** (per-pair kernel × pupil gaps, equal pair weights | DerSimonian-Laird, between-pair
  SE, h = 15): effective rate above-median pairs −0.244 (0.046) | −0.214 (0.032), below −0.046 (0.022), contrast −0.198 (0.051) |
  −0.168 (0.039); price +0.049 (0.026) vs +0.008 (0.019), contrast +0.041 (0.032) | +0.031 (0.026); bills per parcel −0.016 (0.017)
  vs −0.007 (0.020), contrast −0.009 (0.026); total bills +0.001 (0.026); parcels +0.010 (0.009); AV per parcel −0.038 (0.037);
  nominal rate +0.031 (0.040); property tax per pupil −0.044 (0.021) vs +0.053 (0.047), **contrast −0.097 (0.051) | −0.099 (0.048)**
  (pre slope of the contrast −0.005 (0.011)), total property tax −0.097 (0.048); spending −0.023 (0.016) | −0.028 (0.014); state
  revenue −0.005 (0.028); total revenue +0.004 (0.018); pupils +0.006 (0.015); new construction +0.06 (0.34). The −12% of 40 is
  −10% with district units and between-pair SEs, t ≈ 2.
- **What the F-33 adds.** The high side's school levy did not fall where it was capped (−1%) and rose where it was not (+18%); what
  fell in cap states is the levy *relative to the market* (bills −0.02 vs prices +0.03, AV −0.06), i.e. the cap did what it says. The
  flat spending on the capped side (+0.02) is state aid (+0.10) replacing levy growth — NJ's S2 formula (2018), IL's evidence-based
  funding (2017), NY Foundation Aid and OH / PA formula phase-ins are all on high sides of cap pairs. Property tax per pupil
  −10% in high-gap pairs (40, 41) is therefore not a levy cut by high-rate districts: within cap states it is flat; the grouped
  contrast comes from the low-gap pairs' high sides raising levies (+5%) while high-gap pairs' high sides, mostly cap states, could not.

![by levy-limit regime and offset group](c55_by_levy_limit.png)

## How
- **Outline:** tracts with own-state sides (`iv_tract_side_ownstate.rds`, `iv_tract_nb.rds`: leaid, county, 2017 population) →
  district = modal pair / side / county by population among its tracts within 60 mi, signed distance = population-weighted mean
  of its tracts' signed distances; FY2017 pupils from F-33 → F-33 outcomes per district-year (`district_finance.rds`: property
  tax T06, local, state, federal, total revenue, current spending, instruction, capital outlay, debt outstanding, pupils; logs,
  per pupil and totals, shares) + roll aggregates (`kpanel/roll_tract_2012..2024.parquet`, res = TRUE, summed tract → district
  through `geo/iv_tract.parquet` and, for 2020-vintage tracts, the largest-overlap 2010 tract of `tract_rel/tab20_tract20_tract10_natl.txt`,
  as `assessment_lag/01`: parcels, parcels with a bill, total bills, total AV → bills per billed parcel, AV per parcel, nominal
  rate, billed share) + sales (`corelogic/tract_year.rds`, same crosswalk: sales-weighted mean of tract log median prices and of
  tract median effective rates, new-construction sales per 1,000 parcels, sales) → within-district changes since 2017 →
  (2) pooled yearly RD, (3) high-side splits, (4) per-pair gaps.
- **Choices:** roll district-years need ≥ 200 residential parcels and |log(parcels / parcels 2017)| < 0.2 (94% pass; drops coverage
  breaks, upstate NY 2019); sales need ≥ 20 sales; F-33 by fiscal year (FY t = July t−1 to June t, so FY2018 revenue is mostly
  tax-year 2017 levies; reference FY2017), zero property tax (dependent systems) = NA. Estimator as 40 / 42: local linear in signed
  distance, triangular kernel, h = 15 (30), pair × year FE, year-specific slopes on each side, weights kernel × 1 (equal, headline),
  kernel × FY2017 pupils, kernel × pupils capped at the 95th percentile; pair-years with both sides only; SE by county and by pair
  (pair clusters: 75 clusters for 36-100 coefficients, the pair vcov is rank-deficient and fixest "fixes" it, so read it as rough);
  2018-19 and 2020-24 (F-33: 2020-23) means and the 2013-17 pre slope (δ 2017 = 0) as linear combinations with the full vcov. Group
  splits: group-specific high-side dummies and slopes, low side common (42's `fit_grp`), all pairwise contrasts. Per-pair gaps:
  kernel × pupils within side, difference high − low, within-pair variance Σ w²(x − x̄)² floored at 10% of the median; group means
  with equal weights or DL random-effects weights, sandwich between-pair SE; 40's `c52_pair_groups.csv` groups.
- **Levy-limit coding (hand, `c55_levy_limits.csv`):** *cap* = a statutory limit on levy growth or on assessed-value growth: AZ AR CA CO
  FL (Save Our Homes) IA (rollback) ID IL (PTELL) IN KY (HB 44) ME (LD 1) MA MI MS MO (Hancock) MT NE NV NJ NM NY OH (HB 920) OK OR PA
  (Act 1) RI SC (Act 388) SD WA WI; *rollback* = truth-in-taxation / certified-rate reset that a hearing or vote can override: KS LA MD
  TN TX (binding-type since 2020: 3.5% voter-approval rate and HB 3 compression; shown separately as a check) UT VA WV; *none*: AL AK CT
  DE DC GA HI MN NC ND NH VT (statewide education tax) WY. High-side states within 15 mi: cap AR AZ CA CO FL IA IL KY MI MO MS MT NE NJ
  NY OH OK OR PA RI SD WA WI; rollback KS LA MD TN TX VA; none CT GA NC ND NH WY. The F-33 property-tax outcomes exist only where the
  district levies: none = GA NH ND WY (CT, NC dependent), rollback = KS LA TX (MD, TN, VA dependent). Offset slope from
  `a01_levy_tracking.csv` by-state rows (WV −0.09, WI −0.99, WY −0.30 included).
- **Inputs:** `data/built/geo/{iv_tract_side_ownstate.rds,iv_tract_nb.rds,iv_tract.parquet}`, `data/external/tract_rel/`,
  `data/built/census_finances/district_finance.rds`, `data/built/corelogic/kpanel/roll_tract_*.parquet`, `data/built/corelogic/tract_year.rds`,
  `output/designs/assessment_lag/a01_levy_tracking.csv`, `output/designs/border_rd/c52_pair_groups.csv`. Data files gitignored, laptop only.
- **Scripts:** `code/designs/border_rd/43_border_levies_f33.R` → `output/designs/border_rd/c55_summary.csv.gz` (pooled and split
  post means / pre slopes, both SEs), `c55_series.csv.gz` (yearly δ), `c55_grouped_summary.csv`, `c55_grouped_series.csv.gz`,
  `c55_pair_gaps.csv.gz`, `c55_districts.csv.gz`, `c55_levy_limits.csv`, `c55_border_levies_f33.txt`, `figures/c55_main_series.png`,
  `c55_by_levy_limit.png`, `c55_grouped.png`. Runtime 2.3 minutes on the laptop.
- **Check:** 6,038 districts in 90 pairs within 60 mi, 2,363 within 15 mi (1,417 high / 946 low); 17% of FY2017 district-years
  within 15 mi with zero property tax; pooled equal h = 15 rate −0.204 (0.056), property tax per pupil −0.011 (0.021); cap / none /
  rollback property tax per pupil −0.009 / +0.176 / −0.179; none − cap bills +0.051 (0.033); grouped contrast (equal) property tax
  per pupil −0.097 (0.051), rate −0.198 (0.051).

## Open
- The no-limit group is 11 pairs (CT GA NC ND NH WY high sides; GA NH ND WY for the levy), and its AV / nominal-rate series have
  pre-2017 revaluation swings (pre slopes −0.15 / +0.14); the contrasts are t 1.5-3 and rest on NH-GA-ND. A within-state design
  (districts under PTELL vs not in IL; NJ / NY cap overrides) would test "limits bind" without leaning on these pairs.
- The sales-based rate narrowing (−0.20 pp ≈ −10% of the high-side level) exceeds the roll-based bill − price difference (−0.04 log)
  in every group, as at the tract level; the median effective rate among sold homes falls more than the mean bill over the mean price
  — selection of which homes sell, or price growth of sold homes above the tract median, is the remaining gap.
- F-33 fiscal years are shifted half a year to a year against tax years; a levy-year F-33 (or the CoreLogic school-district bill
  component where delivered) would align them.
- The rollback group's school levy has a pre-trend (−0.07 a year, −0.11 without TX: KS block grants 2015-17, LA); TX's −0.12 after
  2020 is HB 3 compression, a state-legislated cap, and belongs with "limits bind".
- Pair-clustered SEs are rank-deficient with 75 pairs; a wild-cluster bootstrap by pair would settle the no-limit contrast's inference.
