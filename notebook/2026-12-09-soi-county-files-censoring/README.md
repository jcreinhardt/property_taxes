---
date: 2026-12-09
title: SOI county files vs state totals: how much the unmarked dominance suppression removes
question: Do the SOI county files add up to the state totals, how prevalent is censoring of items because one return is too large a share, and what drives the 2017 spike in the missing AGI?
status: current
code: property_taxes 41ebbb5 (branch claude/tax-rate-appraisal-variation-3db049, merged into main by PR with this entry)
tags: SOI, county, Historic Table 2, censoring, dominance, partnership income, Florida, New York, data anomaly
---

## Answer
Counts add up, amounts do not. Every count of returns in the county files sums to the state total (Historic Table 2)
within +-0.05%, and no county total is starred. Amounts fall short only through the IRS dominance rule: when one or a few
returns are too large a share of a cell, part of the amount is dropped without a mark and without zeroing the cell (the
returns stay counted). The county files' own state rows miss the same amounts. Shortfall of the county sums, TY2012-2022:

| Amount | national, median year (range) | state-years short > 1% / > 5% | worst state-year |
|---|---|---|---|
| Investment interest paid | 10.0% (6.5-14.0) | 92% / 74% | VT 2021, 63% |
| Foreign tax credit | 4.4% | 87% / 61% | ID 2017, 75% |
| Taxable interest | 2.5% (2.3-4.9) | 74% / 20% | NH 2012, 48% |
| Net capital gain | 2.1% (1.6-3.1) | 74% / 30% | AR 2020, 42% |
| Charitable contributions | 2.0% | 55% / 20% | WY 2012, 88% |
| Ordinary dividends | 1.3% (1.1-3.2) | 58% / 16% | HI 2020, 52% |
| Partnership / S-corp | 0.36% (0.02-1.73) | 28% / 7% | SD 2020, 20% |
| Business income | -0.06% | 10% / 1% | NH 2019, 9% |
| Wages, AGI, total income, pensions, Social Security, real estate taxes | < 0.1% | 0-6% / ~0 | |

- **Two kinds of censoring:** (1) fewer than 20 returns: count and amount both starred 0 (always in pairs) and moved to the
  class below in the same county, nothing lost at the county total (2026-12-09-county-soi-tax-rates); (2) dominance:
  unmarked; cells with returns but a zero amount are rare (0 wages, 0 dividends, 4 interest, 40 business, 112 partnership,
  166 capital gains of 276k class cells), so the missing $2-4bn a year of interest and dividends sits inside normal-looking cells.
- **2017:** total income / AGI are short by $17.7bn / $17.1bn (0.16%) against -$1bn to +$1bn in 2014-16. Partnership /
  S-corp income (6.1% of total income) is short by $11.7bn (1.73%), about two thirds of it, almost all in Florida ($5.9bn)
  and New York ($4.0bn). No other component of AGI spikes there in 2017 (NY business income $0.6bn).
- **State totals in 2017:** Florida partnership income +52% and returns with it +21% (then -14.5% / -4% in 2018); New York
  +15% with flat returns (a few very large amounts); Connecticut +7.6% then -31% in 2018; other 48 states +3.9%. Largest 2017
  jumps: FL, TX (+38%), GA (+25%), NY, i.e. mostly the Harvey / Irma states of the TY2017 return jump
  (2026-12-09-fl-tx-ty2017-return-jump), which argues against the end-2017 deadline for hedge funds' offshore deferred fees
  (section 457A) as the main cause. Neither explanation tested.
- **Other spikes:** partnership 2022 WI $3.7bn, TX $2.6bn, NY $2.0bn; capital gains $1-5bn in scattered state-years (PA 2020
  $4.9bn, TX 2014 $4.1bn); negative gaps (county sums above the state total, dropped losses) in TX before 2022 and CO.

![partnership gap by state](02_pscorp_gap_by_state.png)

## How
- **Outline:** `county_agi_excel.csv.gz (agi_stub 0, starred = NA) summed by state x year x item  vs  raw Historic Table 2
  AGI_STUB 0 -> shortfall = 1 - county sum / state total`, every item named N1 or [NA]nnnnn in both files.
- **Choices:** TY2012-2022 (2011 state file has the old block layout, not compared; 2013 state file is xlsx); 50 states and
  DC; the bound on starred cells (19 returns per starred county cell x state mean amount) came out 0; IRA + pensions
  combined in the per-state figures because 2018 has one item.
- **Inputs (not in git):** `data/built/soi/county_agi_excel.csv.gz` (build/soi/19), `data/SOI/state_returns/{12..22}in5[45]cm*.csv`,
  `13in54cmcsv.xlsx`. The item x state x year detail `output/validation/soi/02_county_vs_state_totals.csv` (7 MB) is gitignored
  and rebuilt by the script.
- **Scripts:** `code/validation/soi/02_county_vs_state_totals.R` (4 s; txt, csv, national figure, per-component figures
  `02_<component>_gap_by_state`, common y-axis, TY2017 dashed).
- **Check:** national shortfall medians: interest 2.53%, capital gains 2.11%, dividends 1.32%; partnership 2017 1.73%
  (FL $5.90bn, NY $3.97bn); total income 2017 $17.67bn.

## Open
- Which counties carry the 2017 partnership drops; whether SOI counts late prior-year returns (hurricane filing
  extensions to January 2018) in the TY2017 file.
- If the dropped amounts vary over time within a county, they add noise (not bias toward the cap) to county event studies
  of capital gains, interest and dividends.
