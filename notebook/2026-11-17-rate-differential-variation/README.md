---
date: 2026-11-17
title: How much the 2018 cap moved state-pair differentials in the post-itemisation state income tax rate
question: How are the 2017→2018 changes in state-pair differentials of the effective (post-itemisation) state income tax rate distributed, did some pairs' gaps narrow, and what share of the variance of year-to-year changes in the differentials comes from 2017→2018, weighted by the SOI movers?
status: current
code: property_taxes, branch claude/tax-rate-appraisal-variation-3db049 (committed and merged into main 2026-12-01)
tags: SALT, state income tax, post-itemisation rate, SOI, TAXSIM, dyads, variation
---

## Answer
2017→18 is the one large shock to pair differentials in 2012–21. Most gaps widened, but a fifth of pairs narrowed.

**Rates.** The post-itemisation rate is in pp of AGI. Its returns-weighted mean over the 50 states was 2.26–2.44 in 2012–17,
3.18 in 2018 and 3.32 in 2021. The SD across states went from 1.36–1.39 to 1.70 in 2018 and 1.81 in 2021.

**Signed change, DIFF_o − DIFF_d** (2,450 ordered pairs):
- Symmetric, with SD 0.62 pp and range ±2.01; 41% of pairs moved by more than 0.5 pp.
- NY→FL (+1.835) and CA→TX (+1.837) are beyond the 99th percentile (1.51).

**Absolute gap** (1,225 pairs):
- The mean gap rose from 1.45 to 1.81 pp; the median change is +0.32.
- 264 pairs (21.6%) narrowed, 73 of them by more than 0.25 pp, and in 110 pairs the order of the two rates flipped.
- Narrowing pairs a moderate-rate state against a high-deduction state whose rate jumped towards it: HI–NY 1.51 → 0.37, HI–CA 1.30 → 0.30, ID–MD 1.13 → 0.31.
- The higher-rate state of most narrowing pairs is ID (20 pairs), WV (19), AR (16), KY (15), SC (13) or HI (12).

**Share of the variance of first differences.** This is each change's share of Σ (Δ differential)² over pairs, 2012→13 to 2020→21:

| Change | Unweighted (1,225 pairs) | Weighted by all SOI movers | SOI movers high → low only |
|---|---|---|---|
| 2012→13 | 15.8% | 9.9% | 9.3% |
| 2013→14 / 14→15 / 15→16 | 3.7 / 5.6 / 1.0% | 4.3 / 4.2 / 0.8% | 3.9 / 4.0 / 0.7% |
| 2016→17 | 8.3% | 5.9% | 5.5% |
| **2017→18** | **54.5%** (9.6× the mean other year) | **65.4%** (15.1×) | **67.2%** (16.4×) |
| 2018→19 / 19→20 / 20→21 | 2.8 / 2.4 / 5.9% | 1.7 / 1.8 / 5.9% | 1.5 / 1.8 / 6.2% |

- The unweighted SD of the change across pairs is 0.62 pp in 2017→18, against 0.09–0.34 in the other years.
- Year dummies explain only 1.6% of the first differences, so the shares measure dispersion, not common shifts.
- The other years' changes include sampling noise from the ACS-based rates, so their share overstates genuine policy variation.

**Line plot (`42_differentials_over_time`), superseded by the SOI/TAXSIM state-rate figure 43:**
- It shows the "high side" of each pair: the ordered pair whose origin had the higher 2017 rate.
- The mean weighted by SOI high → low movers is flat at 1.67–1.74 pp over 2012–17, then 2.20 in 2018 and 2.17, 2.27, 2.46 in 2019–21.
- NY→FL rose from 3.23 to 5.06 pp, CA→TX from 3.29 to 5.12.
- A first version weighted both directions by ACS flows (mean 0.17 pp in 2017, 0.28 in 2018) was replaced at the user's request.

![signed change](42_dtau_histogram.png)

![absolute gap](42_dabsgap_histogram.png)

## How
- **Outline:** `12's rate recipe for every TY 2012-21 -> 50 states x year -> 2,450 ordered pairs, diff = tau_o - tau_d -> histograms of 12's DIFF_o - DIFF_d and of the change in |gap|; high-side lines weighted by SOI flows; first-difference shares from 42_dyad_differentials.csv`.
- **Choices:**
  - **Rate:** 12's schedule-based recipe, extended to every year.
    - TAXSIM state tax of the ACS heads by SOI AGI bin / bin AGI, minus MTR × deducted state income tax / bin AGI from the SOI state file. The 2018+ deduction is limited pro rata (A18460 / claimed).
    - AGI-weighted over bins 2–10; 50 states, no DC.
    - MTR vector: 12's 2017 vector for 2013–17 (2012: top bin 35%), 12's 2018 vector for 2019–21.
    - Bins with fewer than 30 heads pool surveys y−1..y+1 (2016–18 for 2017 and 2018), then fall back to the state's 200k+ rate.
  - **Histograms:** they use 12's DIFF directly. "Absolute values" was read by the assistant as |gap18| − |gap17| over unordered pairs.
  - **High side:** origin = the state with the higher 2017 rate.
  - **SOI weights:**
    - SOI file (Y−1)Y weights tax year Y (file 1718 = 2018), and suppressed cells count as 0.
    - The 2017 weights come from file 1617, whose 4.42m movers against 3.2–3.9m in other years are the known 1617 artifact.
  - **Decomposition:** the unweighted version uses the 1,225 pairs with o < d. Weighted shares are Σ n_od,Y (Δdiff)² over the 2,450 ordered pairs (all movers) or the 1,225 high-side pairs. The user insisted on SOI mover weights after a first unweighted answer.
- **Inputs:**
  - `data/SOI/state_returns/{12..21}in5?cm*` (2013 as .xlsx; gitignored SOI downloads).
  - `data/built/acs_itemizer/heads.parquet` (gitignored; `acs_itemizer/02_impute_itemizers.R`, TAXSIM `sit`).
  - `data/built/soi/dg_dyad_panel_soi.csv` (gitignored; `acs_itemizer/06`).
  - `output/designs/acs_itemizer/12_rates_states.csv` (tracked; `12_post_itemisation_rates.R`).
- **Scripts:** `code/designs/acs_itemizer/42_rate_differential_figures.R` → `42_rates_states_years.csv`, `42_dyad_differentials.csv`, `42_rate_differentials.txt` and `figures/42_{dtau,dabsgap}_histogram`, `42_differentials_over_time` (.png, .pdf).
  - The decomposition is not in a script. Rebuild it from `42_dyad_differentials.csv`: fd = diff − lag(diff) by (o, d), share_Y = Σ w·fd²_Y / Σ_all w·fd², with w = 1 on o < d, or w = n1_soi (on all rows, or on `hi == TRUE`).
- **Check:**
  - 2017 and 2018 reproduce 12 (max deviation 5e−15).
  - SD of DIFF_o − DIFF_d is 0.623; 264 of 1,225 pairs narrowed.
  - The 2017→18 share is 54.5% unweighted and 65.4% with all-SOI-mover weights.

## Open
- The rates for years other than 2017–18 rest on ACS samples and fixed MTR vectors. The SOI-only TAXSIM rates (figure 43, separate entry) replace them for the time series.
