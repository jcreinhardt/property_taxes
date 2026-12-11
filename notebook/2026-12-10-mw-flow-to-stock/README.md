---
date: 2026-12-10
title: Moretti & Wilson flow elasticities translated into the stock elasticity of returns
question: If we estimate Moretti & Wilson's (2017) logit flow elasticity on the SOI state-to-state files and translate it into a stock elasticity as in their model, does it reproduce our elasticity of the number of returns w.r.t. the net-of-tax rate of about 2?
status: current
code: property_taxes, branch claude/migration-elasticities-tax-b7e1fd, script code/designs/exposure_did/34_mw_flow_to_stock.R (uncommitted at writing)
tags: migration, SOI, state, dyads, Moretti-Wilson, logit, stock elasticity, net-of-tax, SALT
---

## Answer
Only partly, and not on impact. The flow elasticity is large: the log odds of moving o → d vs staying respond with η = 3.4
in the first post-cap file and 9–12 later. But with 2.7% of returns leaving a state each year (gross in + out 5.4–6.0%),
the stock it implies grows slowly:
- by TY2019, about a quarter of script 30's elasticity: 0.72 vs 2.70;
- by TY2021, about 60%: 1.92 vs 3.31.

Moretti & Wilson's footnote-25 formula (e × gross flow / stock, summed over years) and the exact logit counterfactual agree to
the second digit. The logit's long-run steady state is 2η (14.4), but it takes 29 years to get halfway.

Elasticities w.r.t. the net-of-tax rate. Stock rows: ref TY2016, FL and TX shift, 2016-return weights, SE by state.

| | TY2017 | TY2018 | TY2019 | TY2020 | TY2021 |
|---|---|---|---|---|---|
| Flow η of the file that ends the year (y = TY + 1) | 0.2 (1.3) | 3.4 (1.6) | 9.1 (2.8) | 12.2 (3.5) | 8.8 (3.5) |
| Log returns (script 30, TY2012–21 window) | −0.29 (0.84) | 0.07 (0.93) | 2.70 (1.26) | 2.90 (1.39) | 3.31 (1.28) |
| Implied by η: logit counterfactual | 0.01 (0.08) | 0.20 (0.16) | 0.72 (0.29) | 1.44 (0.47) | 1.92 (0.65) |
| Implied by η: M&W fn. 25, cumulated | 0.01 (0.07) | 0.20 (0.15) | 0.73 (0.29) | 1.45 (0.48) | 1.98 (0.68) |
| Observed net domestic migration of matched returns | 1.01 (0.66) | 1.93 (0.69) | 3.17 (0.79) | 4.68 (0.91) | 6.02 (1.00) |
| Remainder: log returns − migration | −1.30 (0.71) | −1.86 (0.71) | −0.48 (0.86) | −1.78 (1.23) | −2.71 (1.05) |

- **Flow event study** (file 2017 = 0):
  - pre-period: 2.3 (2.7), 0.7 (4.8), 1.3 (2.5) for files 2014–16;
  - file 2018: 0.2 (1.3);
  - pooled files 2019–22: 7.3 (3.7).
  - P̄ = 0.002, so e = η(1 − P̄) ≈ η.
- **Model-free accounting:** observed net migration of continuing filers loads on dN by more than the whole stock response
  (3.17 by TY2019). It does so on a pre-trend: −2.57, −2.01, −1.16 in TY2013–15. That is +0.86 a year over TY2013–16 and
  +1.20 a year over TY2016–21.
  - The remainder (entry, exit, filing, foreign moves) trends the other way: 2.21, 1.49, 0.91 in TY2013–15.
  - So script 30's flat pre-period is two offsetting trends. High-cap-shock states were already losing domestic migrants
    and gaining from the remainder.
- **Timing check:** a state's Δlog returns from TY t−1 to t correlates best with the net migration rate of file y = t + 1:
  - corr 0.61 for y = t + 1, against 0.55 for y = t and 0.56 for y = t + 2;
  - slope 0.99 without FL and TX.
  - This confirms the IRS guides: file YYZZ pairs returns received in 20YY and 20ZZ, i.e. TY(YY−1) and TY(ZZ−1).
- **Not shown:** whether the post-2019 rise of η is the cap or COVID-era moves (files 2020–22). Also not shown: whether the
  migration pre-trend continues unchanged, which is what an "excess over trend" reading would need.

![flow eta and stock paths](c34_flow_vs_stock.png)

## How
- **Outline:** `SOI state{out,in}flow 1314-2122 + state_dyads -> log(n_od / stay_o) ~ i(y, dN_d - dN_o, ref 2017) | pair + y ->
  (a/b) sum_y eta_y (1-P) g_y; (c) roll TY2016 matched stock under observed vs P_od exp(-eta_y dx) and run script 30's
  regression on the log difference; (d) stationary distributions; accounting: cumulative (in - out) / returns through script 30's regression`.
- **Choices:**
  - Stayers: Non-migrants + "Total Migration-Same State" rows of the state outflow file. These are state stayers, not county
    stayers. User choice: state files only, so files 1112 and 1213 (no Same State row) are dropped.
  - Treatment: script 30's dN = log((100 − r_net18)/(100 − r_net17)), r_net of script 19.
  - Flow regression: pair + year FE only (user choice); weights = the origin's TY2016 Historic Table 2 returns; SE three-way
    (origin, destination, pair); the 69 suppressed dyad-years are dropped.
  - Timing: file y (second filing year) = stock change from TY y−2 to TY y−1. Stock TY t ↔ files 2018 … t+1. Stock reference
    TY2016 ↔ flow reference file 2017 (1617).
  - Counterfactual: 50 states only (DC and foreign moves left out, no rate for DC). The cap world is the observed transition
    matrix of each file; the band comes from 500 draws of η_2018–22 from the event-study VCOV.
  - Long run: mean 2014–16 matrix, pooled η 7.28.
  - Stock regressions: script 30's robustness baseline, `y ~ i(TY, dN, ref 2016) + FL x (TY >= 2017) + TX x (TY >= 2017) |
    state + TY`, TY2012–21. Results without the shift are in `c34_stock_implied.csv`; there log returns are 1.76 in 2017 and
    4.74 in 2019, while the implied paths are unchanged.
  - Accounting: M_s,t = Σ (in − out)_US / returns_s,TY(y−2) over files y = 2014 … t+1 (domestic, "Total Migration-US" rows,
    DC included).
- **Inputs:**
  - `data/SOI/migration_state/state{out,in}flow1314-2122.csv`
  - `data/built/soi/state_dyads.csv` (build/soi/10, via `soi_state_panels.R`)
  - `data/built/soi/ht2_state_bins.csv` (build/soi/14)
  - `output/designs/exposure_did/c19_net_rate_change_rates.csv` (tracked)
- **Scripts:** `code/designs/exposure_did/34_mw_flow_to_stock.R` writes:
  - `c34_eta.{csv,txt}`
  - `c34_stock_implied.csv`
  - `c34_timing_check.csv`
  - `c34_mw_flow_to_stock.txt`
  - `figures/c34_flow_vs_stock.png`

  Run from the worktree with a temporary `data` symlink, about 12 s.
- **Check:**
  - script 30 TY2019 on TY2012–19: 2.86 (1.18);
  - script 23 η_2019 (its stayers and treatment): 2.57 (1.50);
  - η_2019 here: 3.43 (1.55); implied TY2019: 0.72.

## Open
- The migration pre-trend means the observed-migration line should be read against its trend.
- The `soi_state_panels.R` header and earlier entries describe file y as TY(y−1) → TY(y), one year late. HT2 variables merged
  at TY = y there are one year off. Not revisited.
