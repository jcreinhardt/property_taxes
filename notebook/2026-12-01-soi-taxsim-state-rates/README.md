---
date: 2026-12-01
title: Post-itemisation state income tax rates 1997-2023 from TAXSIM on SOI returns; the 2017-18 change is an outlier
question: Over a long horizon, how much do effective state income tax rates (after the federal deduction) and their cross-state gaps move, and how unusual is the 2017 to 2018 change? (Asked as: improve the line plot and the histograms, using IRS SOI tables for as many years as are online.)
status: current
code: property_taxes, branch claude/tax-rate-appraisal-variation-3db049 (committed and merged into main 2026-12-01)
tags: SOI, TAXSIM, state income tax, SALT cap, rates, dPlN, figures, slides
---

## Answer
The post-itemisation rate is tau = state income tax / AGI minus the federal value of deducting it. Averaged over states
(weighted by returns) it is flat for twenty years: 2.43 pp of AGI in 1997 and 2.33 pp in 2017. It then jumps to
3.20 pp in 2018, because the cap removes most of the deduction's value. That +0.87 pp is almost four times the largest
year-to-year change in any other year: −0.23 pp in 2013 and +0.19 pp in 2021. New York rises from 3.30 to 5.25 pp
(rank 15 to 5), California from 3.75 to 5.49 pp, and Texas stays at 0 (figure `43_state_rates_soi`).

Year-to-year changes, 1998-2023, 50 states + DC, in pp of AGI (figures `44_hist_dtau_{states,pairs}_share`):

| | changes | SD, other years | SD, 2017-18 | 2017-18 share of the sum of squared changes | 2017-18 changes beyond the other years' 99th pct of abs. change |
|---|---|---|---|---|---|
| states | 1,326 (51 in 2017-18) | 0.16 | 0.47 (mean +0.71) | 52.7% (from 3.8% of the changes) | 69% (cutoff 0.56 pp) |
| ordered state pairs, change in the origin − destination gap | 66,300 (2,550) | 0.20 | 0.66 | 30.0% (3.8%) | 24% (cutoff 0.77 pp) |

Checks:
- **Against the ACS-based rates** (TAXSIM on ACS heads, `designs/acs_itemizer/12` and `42`), the correlation across states is 0.98-0.99 in 2012-2019 and 0.88 in 2020-21. Levels agree to within about 0.1 pp; in 2017, SOI minus ACS is −0.06 pp.
- **Ages** enter in 2015, when SOI starts reporting returns with a primary filer aged 60+. They lower rates by 0.07 pp on average and by up to 0.38 pp in Michigan, so the 2015 step is the size of an ordinary year's change.

The rates do not include local income taxes or state itemised deductions, and they are averages over synthetic returns, not actual returns.

![Rates by state](43_state_rates_soi.png)
![Year-to-year changes by state](44_hist_dtau_states_share.png)

## How
- **Outline:**
  1. SOI Historic Table 2, state × AGI class, TY1997-2023 (`14`).
  2. Double Pareto lognormal fit per state × year to the class counts and class mean AGI (`16`), giving 15 AGI points per class.
  3. Synthetic returns, with filing status, income shares, dependants and ages interpolated in AGI.
  4. TAXSIM, one call per state × year (`17`).
  5. Class ATR and federal MTR, then the state's tau.
  6. Figures `43` and `44`.
- **Choices:**
  - **Classes and interpolation.** Classes with AGI ≤ 0 are dropped (11,322 state × year × class cells remain). Shares are linear in AGI between class means and constant beyond the end classes; joint and non-joint shares still sum to 1 (`15` plots them).
  - **dPlN fit.** Minimum distance on log class shares and log class means. Median Q is 0.010, the median largest share gap 0.016, and the median largest log-mean gap 0.12. The fitted top-class mean is 0.89 of SOI's (median), so the 15 points in each class are shifted to hit the SOI class mean exactly.
  - **Filing status.** Joint vs non-joint; a non-joint return with dependants files as head of household.
  - **Dependants.** A floor/ceiling mix that hits the class mean, all aged 10. Imputed for 2001 (the average of the 2000 and 2002 curves), 2002-2008 (exemptions − returns − joint returns, plus the 2009-11 gap) and 2019-2023 (individuals formula plus the 2018 gap). Check: in 2010 the imputed value is 0.702 per return against 0.703 recorded.
  - **Ages.** From 2015 on, the SOI elderly share (primary filer 60+) is aged 67 and the rest 40; before 2015 everyone is 40.
  - **Income items.** Wages, interest, dividends, net capital gain (as long-term), IRA plus pensions (a single item in the 2018 file), unemployment (suppressed cells in 1997-2001 set to 0), and the residual to AGI as other income. Social Security is dropped. There are no state itemised deductions, rent or childcare.
  - **Rates.** Per return, state tax = max(TAXSIM siitax, 0). Class ATR = Σ state tax / Σ AGI, and the MTR is the AGI-weighted federal marginal rate.
  - **Offset (the federal value of the deduction).** MTR × SOI's deducted state and local income tax / AGI, so it includes local income taxes. From 2018 it is multiplied by min(1, A18460 / claimed SALT), the share of SALT that survives the cap.
  - **Floor at 0.** tau = max(ATR − offset, 0) (user, 2026-12-01). Without the floor, states with no income tax come out negative, because their residents still deduct local or other states' income taxes.
  - **Aggregation.** A state's rate weights its classes by SOI AGI. The figure-43 average over states weights by returns.
  - **TAXSIM calls.** TAXSIM (usincometaxes 0.7.1) runs one call per state × year. Calls that mix states contaminate results: Oregon 2020-23 got about −$200k of state tax per return. Checked: 300 of 300 returns match single-return runs.
  - **Histograms.** Unweighted; ordered pairs, so the pair distribution is symmetric around 0. Bins are 0.05 pp, closed on the left. In the `_share` versions each group's bars add up to 100%: other years in light grey with a grey outline, 2017 to 2018 in orange.
- **Inputs (all gitignored, on the laptop):**
  - `data/SOI/state_returns/` Historic Table 2: `97in54cm.xls`-`10in54cm.xls` and `23in55cmcsv.csv` downloaded 2026-12-01 from irs.gov/pub/irs-soi; 2011-2022 were already there.
  - Built files in `data/built/soi/`: `ht2_state_bins.csv`, `dpln_fits.csv`, `dpln_points.csv`, `soi_taxsim_rates.csv`, `soi_taxsim_bins.csv`, `taxsim_soi_cache.csv.gz`.
  - Everything rebuilds from the downloads in about 4 minutes (`16` takes 2.5 min, TAXSIM 0.6 min).
- **Scripts:**
  - Build: `code/build/soi/14_ht2_bins.py` (`uv run --with xlrd --with openpyxl`), `15_filing_status_by_income.R`, `16_dpln_fit.R`, `17_soi_taxsim_rates.R` (checks in `output/build/soi/17_soi_taxsim_rates.txt`).
  - Figures: `code/designs/acs_itemizer/43_state_rates_soi_figure.R` (line plot) and `44_rate_change_histograms.R` (histograms; the kept versions are `_share`; statistics in `output/designs/acs_itemizer/44_rate_change_histograms.txt`).
  - All three figures are slide-sized (5.8 × 2.8 in, vector PDF and PNG) in `output/designs/acs_itemizer/figures/`.
  - Slide source lines:
    - Line plot: "IRS SOI Historic Table 2 and TAXSIM; state income tax minus the federal value of its deduction, % of AGI; mean over states weighted by returns; ages enter in 2015."
    - Histograms: "... year-to-year change in the state income tax rate minus the federal value of its deduction, pp of AGI; 50 states and DC (ordered pairs), 1998-2023."
- **Check:** the returns-weighted mean tau is 2.327 (2017) and 3.196 (2018); New York goes from 3.30 to 5.25; the states histogram puts 52.7% of the sum of squared changes in 2017-18.

## Open
- The ACS-based TAXSIM run (`designs/acs_itemizer/02`, `taxsim_sit.parquet`) used mixed-state calls and may carry the same contamination, mainly in Oregon and Missouri. It has not been rechecked.
- SOI state-to-state migration files are on disk back to 1990-91, but the dyad panels (`state_dyads.csv`, `dg_dyad_panel_soi.csv`) cover only 2012-2022. Weighting the pair differentials by movers before 2012 would need the older files parsed.
