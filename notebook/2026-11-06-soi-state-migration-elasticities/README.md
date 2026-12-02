---
date: 2026-11-06
title: Diop & Green as event studies, without CA NY FL TX, movers' income, and migration elasticities from the SOI state files
question: Do Diop & Green's SALT-cap migration results hold as event-study DiDs on gross and net flows, do they survive excluding CA NY FL TX (the 12 dyads among them, or every dyad with them), what else do the SOI state files show, and what migration elasticity w.r.t. the net-of-tax rate do they imply?
status: current
code: property_taxes, branch claude/fiscal-equalization-school-districts-92d3dc (worktree eloquent-feistel)
tags: migration, SOI, state, Diop-Green, SALT, elasticity, Moretti-Wilson
---

Full write-up: `text/reports/2026-11-06_soi_state_migration_salt_cap.md`.

## Answer
1. **Their DiD reproduces in levels only.** Post × HighSALT (CA NY CT PA MA IL; their post = files 1819 + 1920) on 2012–2020 dyads:
   out 0.42–0.44k per dyad-year (SE 0.20–0.25; theirs 0.63), net 0.45–0.46 (theirs 0.48), with their form (SOI stand-in controls)
   or dyad + year FE. Event study (dyad FE, 2018–19 minus 2013–16 | 2020–22 | vs the 2012–17 trend): out +0.40 (0.17) | +0.86 | −0.29 /
   −0.17; net +0.31 (0.11) | +0.83 | −0.28 / −0.08; log out-migrants +0.028 (0.015) | +0.054 (0.038) | −0.026 / −0.038; per 1,000 origin
   returns +0.030 (0.021) | +0.067 | ≈ 0. The six states' relative out-migration rises on a line from 2012 (+0.13k/yr, +1.5%/yr);
   files 2018–19 are on it, 2020–21 above it in levels. ΔSALT fixed at 2017, net: +4.3 (1.3) | +15.7 (2.8) | −4.1 / +2.5.
2. **It is CA NY FL TX.** Strict exclusion (drop the 12 dyads among the four) keeps 85% (their-files 2×2: 0.36–0.37 / 0.38–0.39).
   Broad exclusion (no dyad with the four; treated CT PA MA IL vs 42): 2×2 0.09–0.11 (0.04–0.13) / 0.08 (0.05); event study out
   +0.12 (0.11), net +0.08 (0.06), on a +0.05/yr pre-trend (vs trend −0.14 / −0.16); logs +0.015 (0.015) in 2018–19, −0.000 (0.027)
   in 2020–22; rates +0.005 (0.015). ΔSALT17 net +0.8 (0.5) | +1.5 (0.9) | −0.7 / −0.9.
3. **Other trends (six states vs rest, state + year FE).** Leavers' AGI relative to stayers −0.001 (0.013) in 2018–19, **+0.12
   (0.03)** in 2020–22; net AGI outflow +0.39 (0.13) pp on trend, **+1.47 (0.28)** (+0.4 beyond trend); leavers' exemptions per
   return **+1.2% (0.3)**, +3.3% (1.0); share of leavers to no-income-tax states on trend; movers to those states a little richer
   (D_sub version +0.07 (0.045), +0.12 (0.06), above trend). Stock of ≥ $1m returns **−5.6% (1.9)** in TY2018–19, −14% (5.5) in
   2020–22, no pre-trend; ≥ $200k −3.0% (0.9), −9.7% (2.2); six states' share of national ≥ $1m returns 43.2% (2016) → 41.6 (2017–18)
   → 40.9 (2019) → 37.9 (2022). Other 46 only, vs trend: ≥ $1m −2% / −8%. Bracket counts move with income growth (national ≥ $1m
   +44% in TY2021, −8.5% in 2022; FL/TX ≥ $1m +51%/+38% in TY2017).
4. **Elasticities.** Moretti & Wilson form, lodds ~ Post × dx | dyad + year (coefficient = their η; e = η(1 − P), P = 0.030): e = **0.3
   (2.2)** pre-COVID, 4.8 (2.5) on their post files, 7.8 (3.3) in 2020–22; 2SLS on the realised differential 0.4 / 5.2 / 8.0 (first
   stage 0.8–1.0); strict exclusion the same, broad exclusion −4 to −7 (wrong sign). Yearly e_t (ref 2017): 2018 1.0 (1.3), 2019 4.1 (1.6),
   2020 9.9 (2.3), 2021 11.7 (3.0), 2022 8.4 (3.1); pre 2014–16 2.7–4.6. D&G's Table 7 out coefficients converted (÷ 1.297k mean flow, ÷ |k| = 0.201
   log points per unit SALT17, post halved for the shrunken regressor): their 2018 (our 2019) 24 (14), their 2019 (our 2020) 37 (16); their
   regressor dSALT17 in our log-odds form: 2019 4.3 (1.6), 2020 11.2 (2.4). Denominator x_s = log(1 − ATR₁₆ − D_sub/100) − log(1 − ATR₁₆): NY −0.0153, CA −0.0107, FL −0.0010 (SD 0.0033);
   per itemiser ×3 (NY −0.0445). Pre-COVID (2018–19 vs 2013–16 | vs trend): state log out-rate **−9.4 (1.8) | +1.1**; dyad
   log-odds (Moretti & Wilson form) −0.6 (1.5) | +0.3; per itemiser −3.0 (0.6) | +0.3 and −0.1 (0.5) | 0.0; in-rate −4 (3) (wrong
   sign). 2020–22: out-rate −19.6 (3.3) | −2.6; dyad +7.1 (2.9) | +8.0; per itemiser −6.1 (1.3) | −0.7 and +1.7 (1.1) | +1.7. Other
   46: all zero or on trend (out-rate −3.2 (1.8) | +4.7; dyad broad −5.9 (1.3) | +0.5). Stocks: all returns +3.1 (0.4) (filing, not
   migration); ≥ $200k +4.3 (1.4) | +11.0 (3.0); ≥ $1m +8.8 (3.0) | +17.8 (7.0) (per itemiser 1.7–3.8, 3.4–6.2): upper bounds
   mixing income growth. Implied stock elasticity from flows 0.08–0.24/yr with the trend, ≈ 0 without. Realised-rate OLS has the
   wrong sign everywhere (income growth raises the realised ATR). The SOI state files bound the all-filer response to the
   state-average tax change (0 ± 2 beyond trend pre-COVID); the top-income η the optimal-tax formula needs is not in them.
- Checks: MW e_rf all dyads 2018–19 0.32 (η 0.33, SE 2.18), 2020–22 7.77; their-files 2×2 net, dyad FE, all dyads 0.457 (0.242); broad 0.083 (0.053); high6 log out 2018–19 +0.028 (0.015);
  x_sub out-rate 2018–19 −9.39 (1.77), dt +1.09; dyad x_sub all −0.59 (1.47); l_1m high6 2018–19 −0.056 (0.019).

![HighSALT](c20_dg_event_high6.png)
![dSALT17](c20_dg_event_dsalt.png)
![movers](c21_mover_trends.png)
![elasticities](c22_elasticities.png)
![yearly MW elasticities, ours vs D&G](c22_mw_yearly.png)

## How
- **Outline:** `SOI state{out,in}flow 1112-2122 + build/soi/10 dyads + Historic Table 2 by AGI stub (TY2012-22) + state_income_tax_rates +
  c19 treatments -> soi_state_panels() (st, dy, ht2) -> 20: feols(y ~ i(y, treat, ref 2017) | dyad + y) / their form with SOI controls,
  samples all / strict / broad, 2x2 with post = their files, 2018-19, 2020-22 -> 21: state event studies of movers' AGI, exemptions,
  destinations, top-bracket counts -> 22: x_s in log net-of-tax units; dyad log-odds | dyad + y (two-way SE), state rates and stocks |
  s + y`. Summaries: post means minus the 2013-16 mean and minus the 2012-17 linear trend of the coefficients.
- **Choices:** y = second file year; ref 2017 with the 1617 caveat; suppressed dyads (−1) set to missing (69 rows); D&G's controls
  replaced by log returns and log AGI per return (TY y−1); ΔSALT at TY y−1, time-varying and fixed at 2017; 2016-return weights for
  rates and dyad log-odds (origin returns), none for their levels; ATR₁₆ = A06500/A00100 + STC/AGI; m = 0.28/0.24 (script 19).
- **Inputs:** `data/SOI/migration_state/*.csv`, `data/SOI/state_returns/{12..22}in5?cm*.csv`, `data/built/soi/state_dyads.csv`,
  `data/built/exposure/{soi_state_salt_panel,state_income_tax_rates}.csv`, `output/designs/exposure_did/c19_net_rate_change_{rates,treat}.csv`.
- **Scripts:** `code/designs/exposure_did/soi_state_panels.R`, `20_diop_green_event_studies.R` → `c20_dg_event_{series,summary}.csv`,
  `c20_dg_post2x2.csv`, `c20_dg_event_studies.txt`, `figures/c20_dg_event_{high6,dsalt}.png`; `21_soi_mover_trends.R` →
  `c21_mover_trends_{series,summary,raw,topshare}.csv`, `.txt`, `figures/c21_mover_trends{,_es}.png`; `22_migration_elasticities.R` →
  `c22_elasticities_{treat,series,summary,post2x2,mw}.csv`, `c22_mw_yearly.csv`, `figures/c22_mw_yearly.png`, `.txt`, `figures/c22_elasticities.png`;
  `23_mw_event_study_atr.R` → `c23_mw_event_study_atr{,_noyearfe,_unweighted,_odds}.{csv,txt}`, `c23_mw_event_study_atr_o_vs_d_weights.csv`, `c23_binscatter_datr17_{periods,period_diffs}.csv`,
  `figures/c23_*.png`; `24_mw_target_weights.R` → `c24_mw_target_weights.{csv,txt}`, `figures/c24_mw_target_weights.png`; `25_mw_minvar_weights.R` → `c25_mw_minvar_weights.{csv,txt}`,
  `figures/c25_mw_minvar_weights.png` (scripts 20–25 added 2026-11-06 to 2026-11-17; the numbers 20 and 21 are also used by `20_soi_state_net_migration` / `21_soi_state_migration_taxes` from a parallel session, outputs there without the `c` prefix). Run from the repository root;
  the worktree used a temporary `data` symlink to the main checkout.

## Open
- Top-income flow elasticity needs bracket-level flows (not in the public state or county files).
- The FL/TX TY2017 jump in ≥ $1m returns (filing-address timing or something else in the TY2017 files) is unexplained.

**Added 2026-11-17 (script 23):** Moretti & Wilson event study on the realised TY2017 → TY2018 change in each state's net-of-tax rate (D = log(1 − ATR18) − log(1 − ATR17), ATR = federal tax after credits + state income tax over AGI; every state's rate fell, SD of D 0.005, CA smallest cut), regressor D_d − D_o, origin + destination + pair + year FE, three-way clustering: η_t = 0.1 (1.4) in 2018, 2.6 (1.5) in 2019, 6.3 (2.5), 9.8 (2.9), 7.6 (2.8) in 2020–22; pre-period −3.7 (4.3) to 2.2 (2.6). Figure `c23_mw_event_study_atr.png`.

**Added 2026-11-17 (script 24):** the script-23 event study with weights that make the Yitzhaki average of pair-specific slopes target (a) the uniform average over pairs (w = 1/dx²) and (b) the average over recorded 2012–16 moves (w = n/dx²; directed with the fixed-point mean, one pair dropped; undirected n_od + n_do). Both are too imprecise to read (SEs 11–58 against 1.2–2.9 unweighted) because pairs with near-identical tax changes (|dx| down to 2e-6, median 0.0034) get weights up to 10⁶ times the median. Figure `c24_mw_target_weights.png`.

**Added 2026-11-17 (script 25):** minimum-variance (GLS) weighting of pair slopes, w = 1/σ_p² with σ_p² the pair's residual variance from the unweighted regression (shrunk, k = 5): η_t −0.4 (0.9) in 2018, 1.1 (1.1) in 2019, 3.2 (1.4), 6.8 (1.8), 5.3 (1.9) in 2020–22; pre-period −0.7 to 1.8 (SE 1.2–2.5). SEs 30–40% below the unweighted ones; the unweighted pre-trend (2.0–4.2) disappears because noisy small-state pairs (σ_p² from 0.0004 to 0.55) are down-weighted. Figure `c25_mw_minvar_weights.png`.

**Added 2026-11-17 (script 23, variants of the headline event study; all with origin + destination + pair FE and three-way clustering, ref 2017; η_t for 2018 | 2019 | 2020 | 2021 | 2022):**
- Headline (year FE, 2016 origin-return weights): 0.1 (1.4) | 2.6 (1.5) | 6.3 (2.5) | 9.8 (2.9) | 7.6 (2.8).
- No year FE: −2.0 (8.9) | 0.3 (10.6) | 4.7 (6.9) | 8.3 (6.0) | 6.0 (6.5), SEs 2–6× larger because the interactions also fit the common year shifts. The 2017 interaction is collinear with or without year FE (Σ_t 1[y = t]·dx = dx is absorbed by the pair FE; with the regressor D_d − D_o it is also absorbed by o + d FE), so a reference year is needed in either case and only differences β_t − β_ref are identified; all 11 interactions are identified only with origin FE alone.
- Unweighted (as Moretti & Wilson): 0.8 (1.2) | 2.2 (1.5) | 3.6 (1.8) | 7.1 (2.5) | 5.7 (2.6); pre-period 1.6–4.2 (SE 1.9–4.2).
- Destination-return weights: 0.0 (0.9) | 2.0 (1.1) | 5.4 (1.2) | 10.5 (1.9) | 9.6 (2.2). Flow weights (pair's mean 2012–16 migrating returns): −0.5 (0.9) | 1.8 (1.1) | 5.6 (1.5) | 10.5 (2.0) | 9.1 (2.2), with 2012–13 at −6.8 (3.8) and −4.6 (2.6). From 2020 the three weightings agree within 1–3; they differ in the pre-period. Estimands (if pair slopes are heterogeneous and linear, WLS returns the Yitzhaki average with ω_p ∝ w_p dx_p (dx_p − d̄x_w)): origin-return weights average over returns at risk of leaving, i.e. pairs with large origins; flow weights average over recorded movers, i.e. the large corridors (CA→TX, NY→FL …). Figure `c23_mw_event_study_atr_o_vs_d_weights.png`.
- Odds in levels (per 1,000 stayers, origin-return weights): −1.7 (4.9) | −0.1 (5.3) | 3.4 (4.4) | 8.0 (3.7) | 6.9 (3.5) per unit of D_d − D_o, against a weighted mean of 0.62 (unweighted 0.73, median 0.31, p90 1.8, max 22.7); the log odds have mean −8.05, SD 1.28 (`c23_outcome_histograms.png`; 26,881 dyad-years, 2,450 directed pairs).
- Cross-section binscatters (2012–17 pooled, 20 equal-count bins): OLS slopes on the TY2017 differential in log(1 − ATR) are −7.7 (log odds) and −4.8 (odds per 1,000); on the differential in the rates themselves +0.094 and +0.058 per pp, i.e. higher-ATR destinations attract more movers (income confound: high-ATR states are high-income states). Both conditional means look linear over the ±6.5 pp range (`c23_binscatter_{x17,datr17}.png`).
- Fixed bins by period, 2012–14 / 2015–17 / 2018–20 (bins of the TY2017 pp differential defined once on all dyad-years; `c23_binscatter_datr17_periods.*`): the three profiles are near identical. Between-period changes of the bin means (`_period_diffs.*`): log odds (2015–17) − (2012–14) is −0.03 to −0.10 in every bin (top bin −0.10), (2018–20) − (2015–17) runs from +0.08 at the lowest bin to −0.01 at the top; odds: both changes fall from +0.02/+0.03 at the bottom to −0.03 at +2 to +3 pp, top bin −0.09 then −0.06. The level shifts are what the year FE absorb; the tilt against high-ATR destinations is present in both windows, so the TY2017 level differential carries a pre-trend and the event study uses the TY2017 → TY2018 change instead.

![origin, destination and flow weights](c23_mw_event_study_atr_o_vs_d_weights.png)
![fixed bins by period](c23_binscatter_datr17_periods.png)
![period differences of the bin means](c23_binscatter_datr17_period_diffs.png)
