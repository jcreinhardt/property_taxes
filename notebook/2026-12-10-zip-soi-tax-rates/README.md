---
date: 2026-12-10
title: ZIP post-itemisation state income tax rates 2011-2022 from the SOI ZIP files
question: Compute ZIP-level average post-itemisation state income tax rates by year with the county procedure, accounting for folding.
status: current
code: property_taxes 88026e7 (branch claude/tcja-migration-filing-incentives-47c246, merged into main by PR with this entry)
tags: SOI, ZIP, TAXSIM, post-itemisation rate, folding, SOM
---

## Answer
331,864 ZIP-years (about 27,600 ZIPs per year) with atr, offset and tau as in the county rates (2026-12-09-county-soi-tax-rates).
They aggregate back to both benchmarks: states (AGI-weighted) corr 1.000 with the HT2-based state rates, mean |gap| 0.01-0.04 pp;
counties (main county) corr 0.999-1.000, mean |gap| 0.02-0.03 pp; the 2017-18 change at county level corr 0.998.

| | 2011 | 2013 | 2015 | 2017 | 2018 | 2019 | 2020 | 2022 |
|---|---|---|---|---|---|---|---|---|
| tau, returns-weighted mean (pp) | 2.30 | 2.25 | 2.16 | 2.19 | 2.81 | 2.73 | 2.71 | 2.86 |
| offset (pp) | 0.65 | 0.71 | 0.70 | 0.72 | 0.12 | 0.12 | 0.11 | 0.10 |
| within-state SD of tau | 0.38 | 0.37 | 0.39 | 0.38 | 0.60 | 0.58 | 0.62 | 0.56 |

The 2017-18 change: returns-weighted mean +0.62 pp, SD 0.51; 56% of its variance within states (counties: 41%). Within states,
ZIP dN18 correlates -0.83 with 2017 log mean AGI (counties also -0.83), and ZIP incomes are more dispersed within states (SD of
log mean AGI 0.45 vs 0.28), so the ZIP shock is even more of an income ranking.

## How
- **Outline:** `IRS state Excel ZIP files (stars) -> 23 zip_agi_excel -> 24 bins (folds merged, placeholder class for AGI <= 0)
  -> 25 dPlN fit per ZIP-year, 15 points per bin -> 26 TAXSIM per state x year -> tau = atr - offset`.
- **Choices:** fold receiver = nearest published class below, else above (as county build 20); items with < 20 returns in the
  whole ZIP are unmarked zeros (kept as 0); 'other' ZIPs not rated; 6 bins with an Oregon 2011 negative interest share floored at
  0; TAXSIM in calls of <= 150k inputs (V8 heap); 17 of 1.8m bins lost records (rates are ratios, kept).
- **Data issues:** Maryland 2011 has no Excel file at the IRS (CSV values, no stars, flagged); the 2012 Excel files place the
  itemizer and SALT columns one or two positions off the CSV order (matched by value; a first run picked empty columns and
  gave offset 0 in 2012, fixed); Oregon 2018 Excel and CSV disagree in 25% of cells (Excel used); 2015 Oregon has malformed rows
  (skipped, counted).
- **Compute:** dPlN fits ~8 min per year on 32 SOM CPUs (`code/build/soi/som/25_zip_dpln_fit.sbatch`; pass YEARS via the
  environment, not `--export=ALL,YEARS=a,b`), ~15-24 min per year on the laptop; TAXSIM ~3 min per year on 8 laptop workers
  (no usincometaxes / V8 on SOM).
- **Inputs (not in git):** `data/SOI/zipcode_returns_w_agi_excel/` (612 files, downloaded 2026-12-10), `data/SOI/zipcode_returns_w_agi/`;
  outputs `data/built/soi/zip_agi_excel.csv.gz`, `zip_bins.csv.gz`, `zip_dpln_fits.csv.gz`, `zip_dpln_points/`, `zip_taxsim_rates.csv.gz`,
  `zip_taxsim_bins.csv.gz`, `zip_taxsim_chunks/`; `zip_panel.csv.gz` (27).
- **Scripts:** `code/build/soi/23_zip_agi_excel.py`, `24_zip_bins.R`, `25_zip_dpln_fit.R`, `26_zip_taxsim_rates.R`, `27_zip_panel.R`.
- **Check:** ZIP-years 331,864; mean tau 2017 2.188, 2018 2.805; 2012 offset 0.641 (returns-weighted).
