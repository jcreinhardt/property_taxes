---
date: 2026-11-04
title: After-deduction effective property tax rates 2012-2024, actual and with 2017 federal law kept
question: What does the average effective property tax rate after the federal itemised deduction look like over time, under the law in force each year and if pre-TCJA (2017) law had stayed?
status: current
code: property_taxes, branch claude/tax-rate-appraisal-variation-3db049 (committed and merged into main 2026-12-01)
tags: SALT, TCJA, exposure, effective rate, deduction, TAXSIM, ACS, SOI, sales
---

## Answer
**The TCJA raised the after-deduction effective rate on the same homes and owners by 0.06-0.09 pp, about 7%, in every
year from 2018.** Before 2018 the federal deduction gave back about 10% of the average bill (0.10 pp off a 1.35% rate in
2017); from 2018 it gave back 1.3-2.3%. What changed is who itemises (47% of matched owners in 2017, 18% in 2018), not the
itemisers' marginal rate, which stays near 20% in every year.

National random sample of 2,000 arm's-length sales a year, % of sale price; counterfactual = 2017 law applied in constant
2017 dollars:

| year | before deduction | after, law in force | after, 2017 law kept | gap, pp | increase | itemisers, actual / 2017 law |
|---|---|---|---|---|---|---|
| 2012 | 1.63 | 1.51 | | | | 47% |
| 2014 | 1.45 | 1.35 | | | | 45% |
| 2016 | 1.40 | 1.30 | | | | 45% |
| 2017 | 1.35 | 1.25 | 1.25 | 0 | 0 | 47% |
| 2018 | 1.30 | 1.28 | 1.19 | 0.086 | 7.2% | 18% / 50% |
| 2019 | 1.25 | 1.23 | 1.15 | 0.079 | 6.8% | 16% / 47% |
| 2020 | 1.26 | 1.24 | 1.16 | 0.083 | 7.1% | 13% / 46% |
| 2021 | 1.12 | 1.11 | 1.04 | 0.069 | 6.7% | 14% / 45% |
| 2022 | 1.07 | 1.05 | 0.99 | 0.064 | 6.4% | 19% / 47% |
| 2023 | 1.12 | 1.10 | 1.03 | 0.070 | 6.8% | 22% / 50% |
| 2024 | 1.11 | 1.09 | 1.02 | 0.068 | 6.7% | 22% / 50% |

![actual vs 2017 law kept](10_series_actual_vs_cf.png)

- **The raw 2017 to 2018 step is small** (1.25% to 1.28%) because the 2018 sales also have a lower gross rate (1.35% to
  1.30%, prices rising faster than bills). The counterfactual line nets that out.
- **Applying both laws to every year in nominal dollars** gives the same gap, 0.08-0.09 pp in every year 2012-2024, but its
  percentage drifts from 6.0% (2012) to 8.1% (2024) because unindexed 2017 thresholds pull more owners into itemising in
  later years. The constant-dollar counterfactual removes that drift.
- **Not shown:** this is a national sale sample, not a border sample, so it says nothing about cross-border differences;
  the fall of the gross rate after 2012 is prices outrunning bills plus sales composition, not rate cuts.

**2017 border test (same method, law switched, everything else held at 2017).** 1,193 sales of 2017 in tracts within 35
mi of a state line (from a 3,000-sale national draw): 1.53% before deduction, 1.41% after under 2017 law, 1.51% under 2018 law,
+0.10 pp; itemisers 49% to 15%. By state: NJ +0.22 pp (2.57% to 2.79%), CT +0.20, NY +0.19, IL +0.18, PA +0.14, MA +0.10,
NH +0.10, TX +0.09, FL +0.03, TN +0.02 (12 to 95 sales per listed state). The roll-wide version is
`2026-11-05-parcel-tcja-treatment`.

**Dropped first version (08/09, 2026-11-03/04).** It averaged TAXSIM tax functions over all ACS households of the parcel's
PUMA and AGI bin, never matched the house to owners, and reported the change in the value of a marginal deducted dollar, not
the after-deduction rate; the user rejected it ("I don't think you did what we wanted"). On 2.07m sales of 2016 in border
PUMAs it gave a whole-TCJA rise of NJ 0.29 pp, CT 0.24, NY 0.24, IL 0.20, NH 0.17, PA 0.15, MA 0.13, TX 0.08, FL 0.05, TN
0.02, and a cap-only rise (2018 law vs 2018 law without the cap) of NJ 0.22, NY 0.20, CT 0.14, IL 0.10, MA 0.09, PA 0.05,
NH 0.02, TX 0.00: in no-income-tax states the deduction lost its value through the doubled standard deduction, not the cap.
Checks: ZIP x AGI-bin mean bill vs SOI mean real estate tax deducted, corr 0.88 (15,712 cells; bills half the SOI amount in
the lowest bin); PUMA mean cap burden vs build 06, corr 0.92 but $753 vs $383.

## How
- **Outline:** `kpanel/sales_YYYY` random 2,000 sales a year -> 20 ACS owner heads of the same PUMA and ACS year nearest
  in house value -> own-state TAXSIM (AGI, state income tax S, itemisation) -> S x kappa -> federal-only TAXSIM with and
  without the parcel's bill -> saving s, after-deduction rate (B - s) / V -> means by year.
- **Choices:**
  - Sales: SFR and condo (`pic` 10, 11), price $10k-20m, bill > 0, bill / price 0.05%-10%, ZIP and tract present; reservoir
    sample of 2,000 a year (`REPEATABLE(year)`, `set.seed(20261104)`), user: "very small sample pulls are enough". V = sale
    price, B = same-year bill.
  - ACS of the year (2023 for 2024); law of the year, 2024 on 2023 law (TAXSIM's last); SOI cells of min(year, 2022).
  - Owners: K = 20 nearest in |log house value - log V| within the PUMA (2010 PUMAs to ACS 2021, 2020 PUMAs from 2022; tract
    vintages bridged by largest land overlap), ACS household weights, reweighted within AGI stub to the filing-status mix of the
    parcel's SOI cell (ZIP x stub if N1 >= 20 and items present, else county, else state). Married = joint; unmarried with
    children = head of household; else single.
  - kappa = SOI cell mean state and local income tax deducted (A18425 / N18425) / mean S of itemising draws in the state x
    stub, clamped to [0.5, 3]; 1 in AK FL NV NH SD TN TX WA WY. Sales tax ignored (user, 2026-11-03).
  - Federal-only TAXSIM (`state = 0`): `proptax` = kappa S + B vs kappa S; `mortgage` = ACS imputed mortgage interest
    (`build/acs/02`); s = max(0, T without - T with).
  - Counterfactual (user asked for it): 2017 law from 2018 on, incomes, mortgage interest, S and B deflated to 2017 dollars by
    CPI-U, saving reflated. Chosen after the nominal version overstated the later years.
- **Inputs (all gitignored):** `data/built/corelogic/kpanel/sales_2012..2024.parquet` (SOM `code/build/corelogic/som/k_panel.sbatch`,
  laptop copy); `data/database.db` `acs_microdata` 2012-2023 with `imp_*` columns (`build/acs`); SOI ZIP and county files in
  `data/SOI/`; `data/external/puma_rel/` (2010 and 2020 tract-PUMA files), `data/external/tract_rel/tab20_tract20_tract10_natl.txt`.
  TAXSIM 35 runs locally (R `usincometaxes`).
- **Scripts:** `code/build/exposure/10_parcel_net_rate.R`, laptop, about 2.5 min per mode: `MODE=series NPER=2000`
  (`parcel_net_rate_series_YYYY.parquet`, `10_series_national.{csv,png}`), `MODE=series_both NPER=2000`
  (`10_series_both_laws.{csv,png}`), `MODE=series_cf NPER=2000` (`10_series_actual_vs_cf.{csv,png}`, the figure above),
  `MODE=treat17 NPER=3000` (`10_treat17_by_state.csv`). First version: `08_parcel_salt_draws.R` (run with `MAXD=40`: 356,980
  border draws, 8.2m grid rows) and `09_parcel_salt_exposure.R` (`09_exposure_by_state.csv`, `09_checks.csv`).
- **Check:** `10_series_actual_vs_cf.csv`: 2017 after-deduction 1.250; 2018 actual 1.281 vs 2017 law 1.195 (+0.086 pp,
  7.2%); 2024 +0.068 pp. `10_series_national.csv`: itemiser share 0.465 (2017), 0.183 (2018).

## Open
- Sampling error of the yearly means was not computed (2,000 sales a year).
- A 300,000-sale run of the 2017 border test was stopped before it finished; the treatment was then built on the whole 2017
  roll on Bouchet instead (`2026-11-05-parcel-tcja-treatment`).
