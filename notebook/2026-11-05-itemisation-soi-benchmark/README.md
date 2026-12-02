---
date: 2026-11-05
title: Itemising owners by ZIP, and imputed property-tax deductions vs the SOI ZIP files (bill-rank benchmark, N18460, the cap)
question: What share of owners itemise in each ZIP in 2017 and 2018; how much property tax does the bill-rank imputation have owners deducting compared with SOI; and does SOI report how many itemisers hit the $10k cap?
status: current
code: property_taxes, branch claude/tax-rate-appraisal-variation-3db049 (committed and merged into main 2026-12-01)
tags: SOI, itemisers, ZIP, SALT cap, benchmark, N18500, N18460, ACS, CoreLogic, owner-occupancy
---

Validation of the treatment in `2026-11-05-parcel-tcja-treatment`.

## Answer
**Half of owners itemised in 2017, a fifth in 2018.** Share of owner households itemising = SOI returns deducting real
estate tax (N18500) / ACS 2013-17 owner households, 27,365 ZIPs:

| | mean, owner-weighted | ZIP median | p10 to p90 | ZIPs at 0 | ZIPs capped at 1 |
|---|---|---|---|---|---|
| 2017 | 0.509 | 0.308 | 0.09 to 0.77 | 7% | 1.5% |
| 2018 | 0.200 | 0.067 | 0 to 0.35 | 29% | 0.2% |

The drop is 0.31 on average (ZIP median 0.24). Nationally 38.4m deductors over 76.8m ACS owners is 50%.

**Itemisers hold most of the dollars.** SOI TY2017: $215.8bn real estate tax deducted, $5,621 per deducting return. ACS
2017 owners report $195bn, $2,540 per household. Taking the top x of owners by income in the ACS gives the itemisers only 58%
(2017) and 25% (2018) of owners' property tax; ranking CoreLogic parcels by bill gives them 82% and 46%. That gap is why
the bill rank replaced the ACS-based factor.

**Bill rank vs SOI**, in the 5,849 ZIPs whose owner parcels cover 80-125% of ACS owners (21.1m parcels):

| | imputed | SOI | SOI / imputed |
|---|---|---|---|
| real estate tax deducted, TY2017, $bn | 69.5 | 73.5 | 1.06 |
| 2018 itemisers' real estate tax before the cap, $bn | 38.5 | 32.9 | 0.85 |
| state and local taxes deducted after the cap, TY2018 (A18460), $bn | 43.6 | 40.7 | 0.93 |
| deducted / before-cap state and local taxes, TY2018 | 0.48 | 0.43 | |
| state income tax, $ per 2018 itemiser (SOI: per return deducting it) | 11,245 | 13,508 | |

![bill rank vs SOI by ZIP](14_billrank_soi_benchmark.png)

- **2017 is right to within 6%** (the rest is plausibly second homes); 2018 itemisers hold 15% too many bill dollars; the
  post-cap totals are within 7%. Over all 13,858 ZIPs SOI is 1.30x imputed in 2017, because the 35-mi window cuts ZIPs at its edge.
- **ZIP by ZIP:** log property tax deducted in 2017, corr 0.99; post-cap / before-cap ratio, corr 0.43 (5,207 ZIPs;
  parcel-weighted, recomputed from `14_billrank_soi_benchmark_zip.csv`).
- **The cap ratio misses where there is no income tax,** because sales tax is left out: imputed vs SOI FL 0.92 vs 0.69, TN
  0.98 vs 0.74, TX 0.91 vs 0.75, WA 0.98 vs 0.69, NV 0.95 vs 0.63, NH 0.88 vs 0.63. High-tax states are close: NY 0.31 vs
  0.28, NJ 0.38 vs 0.36, CT 0.35 vs 0.29, IL 0.44 vs 0.43, MA 0.45 vs 0.39.
- **Imputed state income tax is too low in NY, CT and NJ** ($14.1k vs $24.9k, $16.4k vs $22.5k, $12.4k vs $16.3k per itemiser)
  and too high in several Midwestern states (MN $18.9k vs $13.7k, WI $15.7k vs $9.8k).

**SOI has no count of capped returns.** N18460 / A18460 (from TY2018) are the returns with "limited state and local taxes"
and the amount after the limit. N18460 counts every return deducting state and local taxes (Table 2.1 TY2018: 16,295,953,
the same as before the cap), 15.96m in the ZIP files against 15.05m deducting real estate tax. What the files do give is the
dollar ratio A18460 / (A18425 + A18450 + A18500 + A18800): 0.41 nationally, NY 0.25, CT 0.31, CA 0.32, NJ 0.37, TN 0.71, SD
0.73; 0.86 at AGI $1-25k, 0.21 above $200k. In Table 2.1 returns above $200k deduct on average within 3.5% of $10k, so nearly
all are capped; published capped counts are model estimates (Treasury: 10.9m).

**Owner coverage.** In tracts lying wholly within 28 mi of the line, CoreLogic owner parcels (homestead flag OR owner code)
cover 0.95 of ACS owners in homestead-flag counties (median tract 0.995) and 0.92 in owner-code counties; the earlier rule,
the flag alone in counties with any flag, covered 0.58 there. ACS tract owner counts have a median CV of 7%, so ACS sampling
error is not the gap.

![itemising owners by ZIP](13_zip_itemising_share.png)

## How
- **Outline:** SOI ZIP files TY2017-18 summed over AGI stubs -> per ZIP vs ACS owner households (`13`) and vs the per-ZIP
  sums of the bill-rank imputation (`billrank_zip.csv`) -> ZIPs with 80-125% owner coverage (`14`).
- **Choices:**
  - Owner households per ZIP: ACS 2013-17 tract owner-occupied units allocated to ZCTAs by the ZCTA's share of the tract's
    housing units; x capped at 1.
  - Coverage = owner parcels in the 2017 border sample / ACS owners of the ZCTA; compared band 0.8-1.25 (fixed in `14`).
  - Imputed post-cap SALT = sum of min($10k, state income tax + bill) over 2018 itemisers; SOI before-cap SALT includes sales
    and personal property tax, the imputation does not (no sales tax, user 2026-11-05).
  - SOI state income tax per return = A18425 / N18425 (TY2018, all returns deducting it); imputed = mean over 2018 itemisers,
    zeros included in states without an income tax.
  - ACS national totals: 2017 owner heads, ACS property tax with top-code correction (`build/acs/02`).
- **Inputs (gitignored):** `data/SOI/zipcode_returns_w_agi/{17,18}zpallagi.csv`; `data/external/zcta_rel/zcta_tract_rel_10.txt`;
  `data/external/acs17_tract.csv` (tidycensus cache of `build/geo/05`); `data/database.db` (ACS, HUD ZIP-county);
  `data/built/exposure/billrank_zip.csv` (Bouchet `salt_billrank17.R`, job 32208997, 2026-11-05, flag-or-code owners);
  SOI Table 2.1 TY2018 (`18in21id.xls`, downloaded to a session scratchpad, not kept).
- **Scripts:** `code/build/exposure/13_zip_deduction_factor.R` (x17, x18, printed distribution), `14_billrank_soi_benchmark.R`
  (`output/build/exposure/14_billrank_soi_benchmark_{by_state,zip}.csv`, `figures/14_billrank_soi_benchmark.png`). The ZIP
  histogram (`figures/13_zip_itemising_share.png`), the tract coverage table (`cover.R`, Bouchet job 32209000) and the
  N18460 / Table 2.1 tabulations came from scratch scripts that are not in `code/`.
- **Check:** `14_billrank_soi_benchmark_by_state.csv`, row ALL: 5,849 ZIPs, 21,073,289 parcels, SOI / imputed 1.057 (2017)
  and 0.853 (2018), cap ratio 0.431 vs 0.479. SOI ZIP sums: N18500 38.39m and A18500 $215.8bn (TY2017); 15.05m and $102.7bn
  (TY2018); N18460 15.96m.

## Open
- Whether the 29% of ZIPs with no 2018 deductors are SOI suppression (cells under 20 returns) was not checked.
- Too little state income tax in NY, CT and NJ leaves too much of the 2018 bill deductible there, so the treatment is
  probably understated on those borders.
