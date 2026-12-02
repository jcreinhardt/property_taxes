---
date: 2026-11-02
title: How often do assessors revalue? Revaluation regimes and intervals by state from the roll
question: What is the distribution of revaluation intervals, given that many states revalue every year?
status: current
code: property_taxes 60b9940 + uncommitted code/designs/assessment_lag/03 (branch claude/tax-rate-appraisal-variation-3db049)
tags: assessment, revaluation, cycles, CoreLogic, roll
---

## Answer
Half of the (large) counties revalue every year; the other half revalue on cycles that match the statutes, and a few states hardly
revalue at all in 2012–2024. Measured on the full residential roll: a county-wide revaluation year is one in which the county's median
tract moves its AV per parcel by more than 5%; an annual regime is one where the median tract moves more than 1% in at least 90% of years.
1,040 counties with ≥ 10 tracts of ≥ 100 parcels and ≥ 8 consecutive year pairs (the small counties drop out).

- **Annual (≥ 90% of counties):** UT, NV, MN, HI, MA, DC, ND, WY, TX, MI, CA, FL, OK; near-annual (73–86%): WA, ID, IN, NM, GA, AL, AZ, KS.
  OR is "annual" by the 1% rule but never steps 5%: Measure 50 grows maximum assessed value 3% a year. CA and OK/NM move every year
  through capped growth factors plus turnover, not market revaluation.
- **Cyclical, county-wide:** CO and IA every 2 years (73% / 59% of intervals = 2), MO 2 (86%), MT 2 (84%), OH 3 (88%: sexennial
  reappraisal + triennial update), RI 3 (83%), NC 4 (46%; octennial statute, most counties on 4), TN 4–5 (43% / 40%), LA 4 (28%),
  MS 4 (33%), AR 3 or 6 (43% / 43%), SC 5+ (45%). IL 4.4 steps per 13 years with modal interval 1 (township assessors plus the
  state multiplier).
- **Rarely or never at the county level:** PA (66% of counties no county-wide step in 13 years), NJ (86%), NY (65%), CT (88%), VT (80%),
  DE (33%). For the town-assessing states the county is the wrong unit: tract-level steps give CT a modal interval of 5 years (41% of
  intervals ≥ 5; the statutory 5-year cycle), NY 1.3 county steps but 4.6 tract steps per 13 years, NJ 28% of tracts never step,
  PA 41% of tracts never step and 1.4 tract steps per 13 years, VT 30% never.
- **Interval distribution over all cyclical counties** (2,500 intervals between county-wide steps): 1 year 66%, 2 years 15%, 3 years 8%,
  4 years 5%, 5 years 2%, 6+ 4%; censored at the window (a 6-year cycle shows at most two intervals in 2012–2024). Mean 4.2 county-wide
  steps per 13 years; 13% of counties have none.
- **Parcel-weighted, tract level** (87.4m residential parcels in 61,837 tracts; a tract's own 5% steps): 45% of parcels sit in annual
  tracts, 11% in tracts stepping every year, 10% biennial, 8% triennial, 4% four-year, 6% at an observed median interval of 5+ years,
  9% with a single step in 13 years (interval unknown, likely ≥ 5) and 6% with no step at all. So about **22% of properties are
  revalued at 5-year intervals or more rarely** (25% counting the four-year cycles). By state: PA 84%, CT 83%, NJ 76%, VT 76%, NY 55%,
  ME 54%, NC 46%, WI 44%, TN 40%, NH 39%, RI 21%, OH 18%; FL, TX, CA, MA, MI ≤ 3%.

What this means for a revaluation-event design: the usable discrete events are in CO, IA, MO, MT (biennial), OH, RI (triennial),
NC, TN, LA, MS, AR, SC (4–6 years) and the town-level cycles in CT, NY, NJ, PA, VT; the annual states have no events, only tracking.

**Addition, same day: 2016 effective rates by years since the last revaluation (`04_years_since_revaluation.R`, `a04_*`).**
Tract-level last step at or before 2016 (observed from 2013, so 0–3 years or "4+ / none since 2013"); outcomes = tract means of
log(bill/price), log(bill/AV), log(AV/price) from 2016 sales (≥ 10 sales), weights = sales, SE by county.
- *Across counties within state* (state FE) the comparison is confounded by which counties revalue when: the groups differ in
  statutory fractions (median AV/price 0.30 in the "1 year" group vs 0.67–0.75 in the others) and in step direction (86% of 2016
  steps are upward, mean +12%; 42% of 2013 steps, mean +4%), and the estimates have the wrong sign for a lag (older valuations show
  *higher* ratios, +0.10 to +0.13, and higher effective rates, +0.06 to +0.12). Not usable as an estimate of the lag.
- *Within county* (county FE; 535 counties with ≥ 2 groups, mostly PA, NJ, NY, NC, CT, TN, WI: the town-assessing states), rare
  revaluers (≥ 5-year interval, one step or none): relative to tracts revalued in 2016, tracts 1 / 2 / 3 / 4+ years out have
  log(AV/price) −0.04 / −0.04 / −0.08 / −0.08 (SE 0.03) and log(bill/AV) +0.08 / +0.07 / +0.11 / +0.11, so log(bill/price)
  +0.04 / +0.02 / +0.03 / +0.03 (SE 0.03). The lag lowers the ratio by 4–8%, the town's rate offsets it, and the effective rate
  differs by ~3%, not significant. All non-annual tracts within county: everything within ±0.02.
- *Price growth since the step* (tract p50): within county, rare group, log(AV/price) falls 0.16 (SE 0.08) and log(bill/price)
  0.17 (0.07) per unit of log price growth since the last step; all non-annual 0.08 (0.03). Far from the −1 of a frozen roll:
  sold homes are partly reassessed at sale, rolls drift between steps, and the step year is measured with error.
Bottom line for 2016: time since revaluation moves the assessment ratio of sold homes by a few percent and the effective rate by
~3%, i.e. ~0.05 pp on a 1.5% rate. The cross-section cannot isolate the lag; the within-tract event study around steps and the
repeat-sales reset (pending) are the right tools.

![regimes by state](a03_intervals.png)

## How
- **Outline:** `kpanel/roll_tract_YYYY.parquet` (residential parcels per tract × year, sum of AV) → tract Δ log(AV/parcel) between
  consecutive years → county-year median tract step and share of tracts stepping → steps, intervals, regimes; tract-level steps for the
  town-assessing states.
- **Choices:** tracts with ≥ 100 residential parcels and |Δ log parcels| < 0.1; counties with ≥ 10 such tracts in the year and ≥ 8 year
  pairs; county-wide step = median tract |Δ log AV/parcel| > 5%; annual = median tract > 1% in ≥ 90% of years; intervals from
  consecutive steps within 2012–2024 (censored). The 1% rule alone over-counts moving years (61% of intervals = 1 even in cyclical states),
  which is why the 5% step defines the cycle.
- **Inputs:** `data/built/corelogic/kpanel/roll_tract_2012..2024.parquet` (SOM `code/build/corelogic/som/k_panel.sbatch`); gitignored, laptop only.
- **Scripts:** `code/designs/assessment_lag/03_revaluation_intervals.R` → `output/designs/assessment_lag/a03_county_years.csv`,
  `a03_state_summary.csv`, `a03_intervals.png`; `04_years_since_revaluation.R` → `a04_years_since_revaluation.csv`, `a04_next_step.csv`.
- **Check:** 1,040 counties, 61,837 tracts; share annual 0.50; parcels at ≥ 5-year / single-step / no-step tracts 0.216; mean 4.2 steps per 13 years; OH modal interval 3 (88%), CO 2 (73%);
  CT tract-level modal interval 5; rare group within county, 3 years since step: log(AV/price) −0.083 (0.030), log(bill/price) +0.027 (0.029).

## Open
- Upstate NY is missing from the 2019 roll (data notes §4.7): NY tract intervals that span 2019 are one year too long or lost.
- The revaluation-event design: for the cyclical states, event-study the within-district dispersion of effective rates and bills by
  ZIP/tract around county-wide steps, with cumulative price growth since the last step as the shock size.
