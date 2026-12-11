---
date: 2026-12-09
title: Data Axle modelled income (find) vs HMDA applicant income, in levels and in changes between two purchases
question: How closely do income as recorded in Data Axle and income on the HMDA application line up, and do their changes line up for families who buy twice?
status: current
code: property_taxes f98c440 + uncommitted code/validation/linked/ (not committed)
tags: Data Axle, HMDA, income, validation, binscatter
---

## Answer
Loosely. In levels the medians are close ($81k Data Axle vs $86k HMDA) but the log correlation is 0.48 and only a third are
within ±25%; Data Axle compresses incomes toward about $100k (log slope ≈ 0.5). Changes line up worse: for families who buy
twice, the correlation of log changes is 0.22 and Data Axle drifts up 15–20% even when HMDA income is flat.

| | levels (25.5M purchases) | changes (1.37M repeat-buyer pairs) |
|---|---|---|
| correlation of logs | 0.48 | 0.22 (slope 0.32) |
| Spearman | 0.51 (within deed year) | 0.23 (dollar changes) |
| Pearson, dollars | ≈ 0 (HMDA outliers) | ≈ 0.01 |
| within ±25% / same sign | 33% | 67% same sign |
| median | HMDA $86k, Data Axle $81k | HMDA +$28k, Data Axle +$33k (gap 4 years) |

Fit worsens over time: log correlation 0.51–0.54 in 2012–16, 0.43–0.48 in 2017–23, as HMDA incomes rise ($75k → $112k median)
and `find` does not ($77–86k).

![Levels](inc_levels_binscatter.png)

## How
- **Outline:** Bouchet `linked` (buyer-surname Data Axle match, HMDA income > 0) ⋈ `dataaxle_annual.find` of the primary family in the post-sale file → stats by deed year and 20-bin binscatters; changes: consecutive HMDA-linked purchases of the same family > 1 year apart at different parcels.
- **Choices:** `find` from the first post-sale file the family was matched in (0–24 months after); censored `find` kept (0.6%; no flag in the 2022 replacement file); HMDA income as reported (applicant + co-applicant); percent change = b/a − 1; bins are quantiles of the HMDA variable; families at 2+ parcels in one file not excluded.
- **Inputs:** Bouchet `ptax_link/link.duckdb` (`linked`), `corelogic.db` `dataaxle_annual`, `~/ptax_explore/samples/da_annual_2022_from_quarters/`.
- **Scripts:** `code/validation/linked/inc_levels.sql` (job 36437553), `inc_changes.sql` (job 36438262), `inc_binscatters.R` → `output/validation/linked/inc_*`. Notes: `dataaxle.md` §4.57, §4.59.
- **Check:** 25,535,480 purchases in levels, median find / HMDA ratio 0.94; 1,371,074 pairs (1,272,969 families) in changes.

## Open
Whether `find` is usable as a household income measure for movers (e.g. ranking within a market) rather than as a level.
