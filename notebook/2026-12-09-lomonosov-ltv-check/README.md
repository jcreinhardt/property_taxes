---
date: 2026-12-09
title: Do buyers who stop itemising take smaller loans after the TCJA? Back-of-envelope check of Lomonosov (2022)
question: The paper finds that those who no longer itemize now take out smaller loans. Do we replicate these findings (back of the envelope)?
status: current
code: property_taxes f98c440 + uncommitted code/validation/linked/som_tcja_ltv.sql (not committed)
tags: TCJA, itemisation, SALT cap, mortgages, LTV, HMDA, replication
---

## Answer
No. Lomonosov (2022, NJ Middlesex 2014–19) finds that buyers who itemise under 2017 law but not 2018 law cut loan / sale price
by 4.3 pp relative to itemisers with SALT under $10k. In our CL–HMDA linked purchases the same comparison gives −0.2 pp
nationally and +0.1 pp in New Jersey in 2018, and buyers who never itemise (no tax change) move like the treated group.

Change in mean loan / price from the 2014–17 mean, minus the change for itemisers with SALT ≤ $10k:

| | stop itemising 2018 | stop itemising 2019 | itemise, SALT > 10k, 2018 | never itemise 2018 | stop itemising, ln loan 2018 |
|---|---|---|---|---|---|
| US | −0.22 pp | −0.68 pp | +0.77 pp | −0.28 pp | +0.7% |
| NJ | +0.11 pp | +0.04 pp | +0.21 pp | +0.11 pp | +1.6% |

The classification is rough (no TAXSIM, no other deductions), so this rules out only a large, clean effect like the paper's.

## How
- **Outline:** SOM `cl_purch` ⋈ `cl_hmda` ⋈ `hmda_purch`, deed years 2014–19 → classify by 2017 and 2018 law → mean loan / price by group × year → difference from the 2014–17 mean, minus the control group's.
- **Choices:**
  - Sample: residential, individual buyer, HMDA owner-occupied, first lien; income > 0; CL tax bill > 0 in the sale year to +2 (earliest after the sale); loan / price in 0.05–1.2. 14.8M linked, 7.6M kept.
  - Joint filer = HMDA co-applicant present (raw LAR re-keyed on all `hmda_purch` columns; found for 99.8%).
  - State income tax = HMDA income × 2016 state × AGI-bin TAXSIM average rate; property tax = CL bill.
  - Mortgage interest = 4% × 80% of the price (fixed, so the outcome does not enter the classification).
  - 2017 law: itemise if PT + SIT + MI > $12,700 joint / $6,350 single; 2018 law: min(PT + SIT, 10k) + MI > $24k / $12k. Groups: control itemise both & SALT ≤ 10k; stop itemising; itemise both & SALT > 10k; never itemise. AMT and the $750k cap ignored.
  - Outcome: first-lien CL mortgage / sale price; unweighted group-year means, no regression.
- **Inputs:** SOM `~/property_taxes/data/link.duckdb` (`cl_purch`, `cl_hmda`, `hmda_purch`); raw HMDA 2014–19 for co-applicant; `cl.tax`; `data/built/soi/soi_taxsim_bins.csv` (2016, `atr_b`).
- **Scripts:** `code/validation/linked/som_tcja_ltv.sql` (+ `.sbatch`, `sit_bins2016.csv`, `state_fips.csv`), SOM job 4580732 (53 s) → `output/validation/linked/tcja_ltv.csv`. Notes: `dataaxle.md` §4.56.
- **Check:** 14,781,694 linked purchases before restrictions; US control group mean loan / price 2017 = 0.8586; stop-itemising group n in 2018 = 1,007,709.

## Open
A proper version would use TAXSIM with the actual deductions and a regression with controls, as in the paper.
