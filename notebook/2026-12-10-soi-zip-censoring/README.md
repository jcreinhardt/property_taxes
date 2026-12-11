---
date: 2026-12-10
title: SOI ZIP files - folded classes, suppressed returns and amounts, and how much of a county's SALT deduction they show
question: How censored are the SOI ZIP files (AGI classes folded, return counts suppressed, amounts by AGI class suppressed), against state totals and against county totals?
status: current
code: property_taxes 88026e7 (branch claude/tcja-migration-filing-incentives-47c246, merged into main by PR with this entry)
tags: SOI, ZIP, censoring, folding, dominance, validation, SALT deduction
---

## Answer
Returns and people add up; the top class and investment income do not. SOI rules (ZIP guides 2017, 2022): ZIPs with < 100
returns go to 'other' (99999); an item with < 20 returns in an AGI class is folded into another class of the ZIP (0 in the CSV,
** in the Excel files); items with < 20 returns in the whole ZIP are dropped; counts rounded to tens; dominance suppression.
Against Historic Table 2 (50 states and DC, HT2 classes mapped to the six ZIP classes, no-AGI class left out), TY2012-2022:

- **(a) Folding:** $200k+ cells folded in 46% of ZIPs (2012) -> 27% (2022), $100-200k 11% -> 3%; this moves 1.8% (2012) -> 0.6%
  (2022) of $200k+ returns and 4.2% -> 2.1% of their AGI to lower classes, mostly $100-200k (a shrinking, trending distortion).
- **(b) Returns:** sum of ZIPs incl. 99999 within +-0.03% of HT2 (returns, people); 1.5-2.0% of returns in 99999 (1.2% in 2016).
- **(c) Amounts:** AGI 0.6-1.1% short (2-4% in $200k+), wages 0.2%, real estate taxes 0.3%; capital gains 13%, interest 12%,
  charitable 10%, dividends 7%, partnership / S-corp 6% short (county files: 2.1, 2.5, 2.0, 1.3, 0.4%). Item counts are 0 in
  17-55% of cells with returns for partnership, mortgage interest, dividends, capital gains, real estate taxes.
- **Itemized state and local income taxes (A18425), real ZIPs only (99999 dropped):** 3.3-4.9% short of HT2 through 2019,
  5.5-6.8% in 2020-22 ($353.7 vs $368.2bn in 2017; $191.8 vs $201.1bn in 2018); $200k+ 5-8% short.
- **Per county** (ZIP totals allocated by HUD residential ratios / county-file total): median 95% before the cap, 87-90% after;
  10th percentile 66-73% vs 45-50%; counties < 90%: 850-1,050 vs 1,440-1,610; smallest-county quintile median 89.5% (2017) vs
  72% (2018). Returns: median 97% every year.

![ZIP files vs state totals](03_zip_vs_state_totals.png)
![county coverage of the SALT deduction](04_zip_vs_county_salt_hist.png)

## How
- **Outline:** `zpallagi (all ZIP rows incl. 99999) by class x item  vs  HT2 classes 2-10 mapped (2+3, 4, 5, 6, 7, 8+9+10)`;
  `zpallnoagi A18425 x HUD 2020Q4 RES_RATIO -> county  vs  county files agi_stub 0`.
- **Choices:** HT2 'OA' (other areas) and US rows left out; ZIP files' own state rows differ from the ZIP sums for amounts in
  2012-14, so the ZIP sums are the benchmark; counties with a zero county total left out (2,992 in 2017, 2,802 in 2018);
  Connecticut drops in 2021-22 (planning regions).
- **Inputs (not in git):** `data/SOI/zipcode_returns_w_agi/{yy}zpallagi.csv`, `data/SOI/zipcode_returns/{yy}zpallnoagi.csv`,
  `data/SOI/zipcode_returns_w_agi/docs/{17,22}zpdoc.*` (IRS guides, downloaded 2026-12-10), `data/SOI/state_returns/`,
  `data/built/soi/county_agi_excel.csv.gz`, `data/hud_zip_to_county_crosswalk.xlsx`.
- **Scripts:** `code/validation/soi/03_zip_vs_state_totals.R`, `04_zip_vs_county_salt.R` (tables tracked in `output/validation/soi/`).
- **Check:** $200k+ returns gap 2012 1.80%, 2022 0.56%; A18425 real ZIPs 2017 $353.7bn; county median share 2017 95.4%, 2018 89.6%.
