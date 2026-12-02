---
date: 2026-11-06
title: Which analyses in the repository show significant effects (synthesis as of 2026-11-06)
question: Let's sum up. We have a long series of analyses in this repo. Which show significant effects?
status: current (snapshot of 2026-11-06; later entries, e.g. the 2026-11-10 and 2026-11-17 border IV entries on main, are not in it)
code: property_taxes, branch claude/tax-rate-appraisal-variation-3db049 (committed and merged into main 2026-12-01)
tags: synthesis, SALT, border, capitalisation, migration, school finance
---

Earlier syntheses: `2026-10-27-salt-cap-synthesis`, `2026-11-02-border-designs-synthesis`. Numbers below are quoted from the
entries named; this entry adds no estimate of its own.

## Answer
Only one effect holds up across designs: **the effective-rate gap at state borders narrows after 2017.** County effective rates
on exposure and county prices on cap burden come close. Everything else is fragile or null.

**Holds up**
1. **Border effective-rate gap narrowing** (`2026-10-21-border-rate-gaps-over-time`, `2026-11-02-*`, `2026-11-03-border-parcel-event-studies`,
   `2026-11-05-border-point-year-rds`).
   - The gap closes by 0.22-0.33 pp by 2021-24, from about 0.73 pp at the line (full parcel data, HAC t 3.6 in 2024; pooled
     rdrobust −0.30, SE 0.13). With equal weights per point and its own bandwidth it is −0.12 pp of 0.31, a one-time −0.04 log
     step in 2018, and on levy-driven lines.
   - It is concentrated where the initial gap is large (grouped contrast −0.23 pp, t −3.4).
   - It does not scale with the TCJA exposure at the point (`2026-11-06-border-salt-exposure-splits`).
2. **County effective rate on exposure** (`2026-10-28-design-reliability-scan`): +0.005 in 2018 to +0.033 per SD in 2024, with a
   flat pre-period. It is the mirror image of the county price decline.

**Significant but fragile**
3. **County prices on cap burden** (`2026-10-21-capitalisation-by-component`, `2026-10-27-simulated-instrument-outcomes`).
   - Design: a county event study of the log median sale price on the simulated SALT-cap burden per owner household (2016 ACS
     through TAXSIM), in $100/yr. County and state × year FE, weighted by 2016 returns, SE by county, 2017 = 0.
   - Prices fall −0.37% in 2019, −0.86% in 2021 and −1.02% in 2022 per $100 (SE 0.1-0.2). The observed SOI subsidy loss gives
     the same, and the IV a third more.
   - But 2013 is +0.4% (SE 0.2): the pre-period drifts the other way by about a quarter of the effect. The property-tax component
     is −1.5% in 2019 across states.
4. **School-district property tax.**
   - Districts next to a cheaper cross-state district, high side: −3.1 to −3.4% from 2020, randomisation-inference p = 0.04.
     But the county-line placebo is as large (−3.1%, SE 3.6) and the exposure interaction has the wrong sign (scan entry).
   - Property tax per pupil is −12% in high-gap border pairs (−10%, SE 0.05, with districts as units). Levy- or assessment-limit
     states differ from no-limit states by +0.19 (SE 0.06) (`2026-11-02-border-grouped-diff-in-disc`, `2026-11-02-border-levies-f33`).
5. **Migration** (`2026-10-29-state-did-big-four`): out-migration rises with exposure only from the 2020 files and only in CA,
   NY, FL and TX. The timing points to COVID.
6. **Distance × exposure in the density-selected sample** (`2026-10-28-low-side-balance-by-distance`). Rate down, sales up,
   population and enrolment down (t 2.3-3.9). The exposure interaction fails balance, so it is not credible.
7. **TCJA-exposure splits at border points** (`2026-11-06-border-salt-exposure-splits`). Top-third sale effective rate −0.10 to
   −0.16 pp (T2/T3, T3 with a pre-trend); T3 within-parcel AV / MV +0.12 by 2024 with bills flat; SOI log returns +0.05 to +0.07
   (T3); HMDA Black buyer share up (T3, some pre-period movement); tract-pair white share −1 pp; district-pair local revenue
   +0.05 (T3). These come from many outcomes × splits × years, so a few significant cells are expected by chance.

**Null:** pre-COVID migration (SOI, Data Axle), household turnover, rents, housing stock, nominal rates and bills, border
prices, ACS composition and enrolment.

## How
- **Outline:** read `notebook/INDEX.md` and the entries above; no new runs.
- **Choices:** an effect "holds up" if it has a flat pre-period, a post-2017 move and survives the robustness runs of its entry;
  "fragile" if it fails one of them (pre-trend, placebo, balance, or many-cells selection).
- **Inputs / Scripts:** those of the entries cited.
- **Check:** none (no estimates of its own).

## Open
None.
