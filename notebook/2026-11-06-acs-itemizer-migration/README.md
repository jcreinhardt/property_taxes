---
date: 2026-11-06
title: SALT-cap migration with SOI-calibrated imputed itemisers in the ACS microdata
question: Can household-level itemiser status imputed in the ACS (calibrated to SOI PUMA x AGI-stub itemiser shares) show a migration response to the SALT cap, and what elasticity does it imply?
status: current
code: property_taxes, branch claude/migration-salt-deduction-470b57 (worktree altos-data-hpc-location-77c629), code/designs/acs_itemizer/01-06, code/build/soi/13
tags: migration, ACS, SOI, itemisers, TAXSIM, SALT, elasticity
---

## Answer
Full report: `text/reports/2026-11-06_acs_itemizer_migration.md`; the final elasticity estimates (scripts 16–18, 2026-11-09) are in
`text/reports/2026-11-09_salt_cap_migration_elasticities.md`.

- **Imputation works and is insensitive to its weights.** Index = state income tax (TAXSIM, all heads) + 0.2 × property
  tax + 0.4 × mortgage interest − standard deduction, ranked within PUMA × AGI stub, top TY2016 SOI share = itemiser;
  weights chosen so that imputed itemisers claim property tax / mortgage interest / state income tax in the SOI's
  proportions by stub (equal weights put 97% owners among low-income itemisers vs 67% in the SOI). Household itemiser
  share 33–36% every year 2012–21; 8.1% of 2016 households bitten by the cap (NJ 24%, CT 22%, NY 17%, CA 15%; 74% of
  200–500k, 92–96% above 500k); cap burden matches the TAXSIM run of `build/exposure/06` (corr 0.98, 97.5% agreement).
  Equal weights give the same treated group (99.9% agreement).
- **Household-level out-migration is not identified:** movers carry the destination's housing (owners 27% vs 64% of
  stayers), so the plan's treated-vs-control comparison classifies leavers as controls. Used instead: origin state × (AGI
  stub × age × married) cells with exposure from 2015–17 stayers; and the household-level design on the destination side.
- **Pre-COVID: weak.** Out-of-state rate on the cell's Δ log net-of-tax rate, post 2018–19 (pp per log point): across
  states −13.5 (6.2) (flow elasticity −7.3; to no-income-tax states −5.8 (2.6), FL + TX −4.9 (1.8)); within state (origin ×
  year FE) −8.8 (5.9); placebo 2016–17 −7.4 (6.7) across, +5.2 (7.4) within; inside the eight high-SALT states +4.5 (13).
  Exposed high-SALT cells' out-migration rose 1.5% → 1.9% over 2012–16; net of the linear pre-trend the across-state
  effect is zero and the within-state 2019 deviations are −10 (8.6) overall, −7.6 (4.4) to no-income-tax states.
- **2021: large everywhere** (−22 (10) within, −50 (18) across; elasticities −12, −27), as in the SOI 2020+ files.
- **Elasticity:** the across-state 2018–19 estimate implies +0.5 pp/yr out-migration for 500k+ households in high-SALT
  states (E = −3.8%), a stock elasticity ≈ 0.27 after two years (Drukker 2025: 0.59); trend-adjusted ≈ 0.
- **Destination-side household design:** treated − control gap in recent arrivals is the same in the placebo as after
  2018 (mechanical: arrivals rent); arrivals from high-SALT states into no-income-tax states +0.1 (0.14) pp among itemisers
  in 2018–19, +0.26–0.33 (0.17) in 2021, on a drifting pre-period.
- **The papers' event studies on this data (05)** are different objects from the cell figures (stocks / flow levels on
  state-level tax variables vs cell rates on within-state exposure). Drukker Fig. 4 (ln relative stock of top-1%
  households by state pair on the post-cap log tax-price ratio × year, state and year FE, three-way clustering): 2018
  −1.30 (0.79), 2019 −0.13 (0.86), 2021 −0.83 (0.83), pre-period −0.63 to +0.51; 2×2 DiD −0.65 (0.56) vs his −0.59 —
  his point estimate, no precision (75 top-1% heads per state-year at the median). Diop & Green Fig. 10 (dyad flows in k
  households on ΔSALT × year, origin + year FE, ref 2012): net out-migration ACS 2019 +18.1 (4.2) vs SOI +22.9 (4.2) vs
  their +16.3 (their label 2018); ACS 2021 +43.5 (7.4); with ΔSALT fixed at TY2017: ACS 2018 +6.6, 2019 +5.3 = 2015–17
  (+4.7 to +5.3), 2021 +16.8 (3.8); gross out-migration never (ACS 2019 −5.2 (5.8), SOI −11.9 (8.5)). Figure 2 band design
  on the itemiser index (3-pp bands above vs below the 2017 cutoff, state × year FE): MFJ interstate within ±0.05 pp;
  any move 2018 +0.61 (0.26) only.
- **Diop & Green replicated to the letter (06)** on SOI files 2011–2019 (ref 2011), 50 states, all ordered dyads, White
  SE, their Table A.1 controls (BEA income and population, FHFA HPI level and change, BLS unemployment, BEA real GDP
  growth, no-sales-tax; `build/soi/13`): Figure 10 out-migration 2018 +18.3 (7.5), 2019 +23.7 (8.1) vs their +18.4 /
  +25.2 (re-based to 2011); net +21.3 (4.2) / +35.3 (5.4) vs +21.1 / +36.2; Table 6 Post × ΔSALT +20.5 (5.3) / +23.3
  (3.5) vs +19.6 / +24.5; Table 9 Post × HighSALT +0.41 (0.24) / +0.38 (0.13) vs +0.63 / +0.48. The gross result exists
  only with their controls (−10 / −1 without); ΔSALT fixed at TY2017: out +3.6 (4.8) / +7.2 (5.0), net +8.8 (2.2) /
  +15.9 (2.9) vs 2016 +12.8 (2.8), 2017 +7.5 (2.2); net pre-period rises +1.3 → +11.8 over 2012–16 in both their numbers
  and ours; origin-clustered SEs are half the White SEs; ACS flows with the same controls: out 2018 +12.9 (5.2), net +14.9
  (4.1), fixed-2017 +2.3 / +4.8 (2015–17: +2.4–3.0 / +4.8–6.3); 2020–21 files +30 / +46 (fixed +10 / +21).
- **Without the big four (06, same specification):** dropping only the 12 ordered dyads among NY CA FL TX (0.5% of
  dyads) leaves the result (out 2018–19 +14.9 (5.9) / +19.0 (6.2), net +16.8 (3.2) / +27.4 (3.8); Post × ΔSALT +16.5 /
  +18.3); dropping every dyad touching one of the four (84% of dyads kept) cuts it to a fifth: out +6.5 (3.9) / +7.3
  (4.1), net +4.6 (1.0) / +6.5 (1.2) on a 2015–17 pre-period of +1.4 to +2.5, Post × ΔSALT +6.4 (2.7) / +4.5 (0.8), the
  ΔSALT level effect 26.4 → 7.9 (out) and 12.7 → 2.3 (net); with ΔSALT fixed at TY2017 the 46 states give +1.0 / +1.3
  (out) and +2.1 / +2.5 (net) vs +3.0 in 2016; through 2021 +7.9 / +10.7 and +7.0 / +7.6. ACS flows without the four:
  2018 +6.3 (2.9) / +4.2 (1.6), 2020 +5.4 (3.2) / +3.2 (1.8).
- **Elasticities from their event studies (07):** cap-induced Δlog(1 − ATR) by state from SOI TY2017 (NY −2.43, CA
  −2.08, CT −1.96, NJ −1.83 log points; returns-weighted mean −0.91; ACS household-weighted one eighth of that, corr
  0.95); k = −0.330 log points per unit SALT/AGI (R² 0.85); ε = b / (k F), F = 1.382k (all) / 0.815k (no big four),
  fixed-2017 regressor. Gross out-migration: all entries within 1 SE of zero (−8 (10) to −16 (11); no big four −4 (9) to
  −5 (9)). Net: all dyads −19.4 (4.9) in 2018, −34.9 (6.4) in 2019 vs 2011, −18.4 (7.6) vs 2017, Post × ΔSALT −15.5
  (4.0); without any NY CA FL TX dyad −8.0 (2.0), −9.2 (2.3), −2.4 (2.7) vs 2017, Post −4.5 (1.5). Stock
  semi-elasticity per year (net, 2019 vs 2011): 0.79% of a mean state's returns per 100 log points, NY 0.24%, CA 0.13%
  (→ NY 0.6%/yr); no big four 0.12% / 0.04% / 0.02%. Their own time-varying regressor doubles everything.
- **Complementary split (08):** the 380 dyads touching NY CA FL TX (mean out-flow 4.5k per dyad) vs the 2,070 others
  (0.8k): out-migration 2018–19 +66 (16) / +76 (17) vs +6.5 (3.9) / +7.3 (4.1), pre-period −7 to +9 vs ±1.6; net +42
  (10) / +71 (13) on a pre-period reaching +26 (7) in 2016, vs +4.6 (1.0) / +6.5 (1.2) on +1.4 to +2.5; ΔSALT level
  effect 106 vs 7 (out), 23 vs 1.5 (net). ACS head flows, same split (their years 2018 and 2020; base flows 3.0k vs
  0.6k): big-four dyads out +42 (11) / +83 (16), net +27 (10) / +90 (18) on a pre-period of +4 to +9; others out +6.3
  (2.9) / +5.4 (3.2), net +4.2 (1.6) / +3.2 (1.8). Figure `08_fig10_big4_split.png`.
- **Optimal-tax (stock) elasticity by subsample (09):** ε_t = n_d b_t / (k N) = d ln(returns in the origin) / d ln(1 −
  ATR) per year, fixed-2017 regressor, SOI 2011–19. Big-four dyads (origins NY CA FL TX, N = 12.6m, out-rate 1.7%/yr):
  net 2018 −0.21 (0.07), 2019 −0.42 (0.09), cumulative −0.63 (0.11) vs 2011, −0.25 (0.13) vs 2017; gross −0.24 (0.17) /
  −0.15 (0.17). Other 46 origins (N = 2.2m): net cumulative −0.29 (0.05) vs 2011, −0.06 (0.06) vs 2017; gross −0.14
  (0.21) / −0.05 (0.22). Flow elasticities −8 to −24 (net) where significant; ε = ε_flow × out-rate. Caveat: levels
  regression, so big origins dominate the fit.
- **Base 2017, levels and per 1,000 origin returns (10):** with their time-varying ΔSALT the post coefficients survive
  the rate normalisation (SOI all dyads: out +8.5 (1.9) / +8.6 (1.9) per 1,000 returns in 2018–19, net +5.4 (1.4) /
  +8.5 (1.6); big-four dyads out +9.2 / +10.7, net +11.1 / +16.8; others out +4.9 (2.3) / +4.6 (2.3), net +1.4 (0.7) /
  +2.2 (0.9)); with ΔSALT fixed at TY2017 they do not (all dyads out +0.4 (1.3) / +0.9 (1.3), net +0.4 (0.8) / +1.8
  (0.9); big four net +0.3 (1.8) / +3.8 (2.0); others +0.3 (0.5) / +0.4 (0.6)), and the levels version likewise (net all
  dyads +1.3 (2.9) / +8.4 (3.5)). Rate-based stock elasticities (fixed 2017, base 2017, cumulative 2018–19): all dyads
  net −0.33 (0.18), big-four origins −0.60 (0.40), other 46 −0.09 (0.10); gross −0.18 (0.27) / −0.29 (0.44) / −0.06
  (0.29). ACS: same pattern, their 2020 large on the big-four dyads only. Figure `10_fig10_base2017_rates_split.png`.
- **Post-itemisation state income tax rate as treatment (12; 11 is the collections-based variant):** by state × SOI AGI
  bin, TAXSIM state tax of the ACS heads under the year's schedule / bin AGI minus MTR × deducted state income tax / bin
  AGI (SOI, 2018 limited pro rata), AGI-weighted over bins. 2017 LEVEL: OR 4.7, HI 4.5, MN 3.9, CA 3.2, NY 3.0, NJ 2.4
  (returns-weighted 2.3, SD 1.4). DIFF 2018−2017: NY +2.0, CA +1.9, CT +1.6, MD +1.4, OR +1.4, NJ +1.3; weighted mean
  +0.90 (SD 0.44), of which lost deduction value +0.85 and schedule change +0.05 (IL +0.56, KS +0.35, ID −0.2). Rates per
  1,000 origin returns, base 2017, their controls: top-third origins by LEVEL or by DIFF × year within ±0.05 (SE 0.05)
  in every year, SOI and ACS; continuous (DIFF_o − DIFF_d) × year: net 2019 +0.078 (0.038) on a pre-period −0.09 → +0.05
  (2011–16), out +0.030 (0.044); LEVEL continuous within ±0.008. Pair scatter slopes (Δrate per pp): DIFF +0.037 (0.004)
  all pairs, +0.025 (0.006) without the big four; LEVEL +0.003 (0.001). Figures `12_rates_states.png`,
  `12_es_topthird_diff.png`.
- **Hypothetical itemisers from the expense rank (19, 20; 2026-11-09):** index = 1.70 × state income tax + 1.15 × property
  tax + mortgage interest vs the 2017 standard deduction, multipliers fitted to the SOI 2017 itemiser share and the SIT / RE
  deduction aggregates (share 33.5%; SIT $379bn vs 368, RE $221 vs 219, MI $389 vs 287 untargeted); by AGI bin within 1–9 pp
  of SOI, by state corr 0.91. Itemiser − non-itemiser out-of-state move gap (pp, origin × year FE): −0.39 (2012) → 0 (2017)
  → +0.10 (2019) → +0.25 (2021), same slope in high-SALT and other origins; DiD 2018–19 vs 2015–17 +0.13 (0.03), placebo
  2016–17 vs 2013–15 +0.24 (0.05); triple diff × high-SALT origin −0.05 (0.06); dyad rates +0.021 (0.008) per 1,000 on a
  −0.076 → −0.004 pre-period. An owner/renter mobility convergence trend, not a cap response; movers' status is the
  destination's (22.7% itemisers among interstate movers vs 35.1% of stayers). Figure `20_es_itemizers.png`.
- **Individual cap exposure (21):** T = federal deduction value lost under the 2018 rules at the head's expense rank, pp
  of AGI (positive for 33% of heads, mean 0.75, p90 2.8; CT 1.8, NJ 1.7, NY 1.5). P(interstate move) on T × Post, origin ×
  year FE, two-way cluster origin-year + destination-year: +0.000 (0.088) pp per pp of AGI (2018–19 vs 2015–17), year
  coefficients within ±0.05 (SE 0.13) 2012–21, high-SALT origins −0.009 (0.075), AGI ≥ 100k −0.04 (0.30), itemisers
  −0.04 (0.09); placebo +0.05 (0.08). Destination choice (204k movers × 49, mover + destination FE): Post × (DIFF_o −
  DIFF_d) +0.18 (0.10); T × DIFF_d +1.19 (0.09) and T × NIT_d −0.90 (0.11) in all years (exposed movers pick high-rate
  states), Post × T × DIFF_d −0.02 (0.16), × NIT_d +0.03 (0.18), high-SALT origins +0.19 (0.18), placebo −0.12 (0.20).
  Figure `21_es_exposure.png`.
- **Subsample cuts (22):** 16 cuts of the T × Post regression (MFJ / Single, AGI stubs, age < 65 / 65+, owners / renters,
  children, origin state above / below the median SALT / AGI): every interval covers zero, placebos within 1 SE, pre-slopes
  0.00–0.04/yr (joint p 0.9–1.0); the only sizeable points are negative (AGI 500k+ −0.87 [−2.9, +1.2], 200–500k −0.13
  [−1.5, +1.2]); tightest bounds age 65+ ±0.09, owners ±0.11, above-median-SALT origins ±0.14. Report `text/reports/2026-11-09_acs_individual_exposure_null.md`: general-population per-year stock elasticity
  0.00 [−0.14, +0.14]. Figure `22_subsamples.png`.
- **Permutation placebo for Diop & Green (23):** 500 reshuffles of flows across dyads within year (A) and of the SALT series
  across states (B): nulls centred on 0 (SD 6 out / 7–12 net), actual 2019 coefficients (+23.7 / +35.3) outside both (p ≤
  0.002); White-SE test oversized under the null (16–19% / 40–50% rejections for net at nominal 5%); fixed-2017 ΔSALT 2018
  coefficients inside the null (p 0.27–0.35), 2019 borderline (0.05–0.07). Figure `23_dg_permutation.png`. Event-study
  view (23b, their exact spec, 300 draws): pre-period coefficients inside the permuted band (p 0.2–0.98), 2018–19 outside
  (gross p < 0.01; net 2018 p 0.07, 2019 p 0.007). Figure `23b_dg_permutation_es.png`.
- **Mechanical inflation shown (27):** real flows 2011–17 with ΔSALT fixed at 2017 halved from 2014 (fake cap, base 2013):
  out-migration coefficients jump from ±3 to +24–35 and net from −5/+7 to +5–30 with nothing happening; simulated flows with
  a constant slope 14.6 on the 2017 ranking give 2018–19 coefficients of +8.9 / +10.1 when regressed on the actual
  time-varying ΔSALT (expected +11.4 from the 56% dispersion) and 0 on the fixed one. Three base-2017 event studies on
  all dyads (26): their spec net +14.6 (4.6) / +28.6 (5.7); rates +5.4 (1.4) / +8.5 (1.6); fixed-2017 levels +1.3 (2.9) /
  +8.4 (3.4) vs +5.3 in 2016. Same regression with four regressors (25): identical results for the three fixed ones (corr
  0.95–1.00 with ΔSALT), the significance moving with base year, scaling and SEs, not the regressor. Rank version (28): the
  within-year percentile rank of time-varying ΔSALT (ordering kept, scale dropped) gives out-migration −0.1 (0.3) / +0.2
  (0.3) and net +0.1 (0.2) / +0.6 (0.2) in 2018–19 vs +0.3 in 2016, identical to the fixed-2017 rank; the level gives +0.4 /
  +0.5 and +0.3 / +0.6 per 2017 SD. Figure `28_es_rank.png`. Within-year z-score (29, spacing kept): identical to
  the fixed regressor (out −0.03 / +0.05, net +0.03 / +0.21 per SD in 2018–19 vs +0.11 in 2016); raw regressor adds +0.26 /
  +0.24 = β₂₀₁₇ × (SD₂₀₁₇/SD_t − 1) with the SD of ΔSALT falling 0.022 → 0.012. Figures `29_es_zscore.png`, `29_dsalt_dispersion.png`. Fake cap in 2015
  (30): the 2018–19 dispersion collapse moved to 2016–17 on the real pre-TCJA flows gives out +27.3 (8.8) / +20.4 (7.1) and
  net +22.5 (5.1) / +12.5 (4.0) in 2016–17 vs +2.7 / −0.4 and +6.1 / +1.0 with the observed regressor. Figure `30_fake_cap_2015.png`.
- **Moretti–Wilson form (31):** log odds of out-migration on Post × [Δln(1−τ_d) − Δln(1−τ_o)], pair + year FE, three-way SE:
  η = 3.97 (0.91); flow elasticity 3.96; per-year stock elasticity 0.11 [0.06, 0.16] (out only), 0.22 under their symmetric
  in-flow convention; with controls 0.09 [0.05, 0.12]; others 0.06 [0.02, 0.11], big four 0.05 [0.02, 0.07]. Event study flat
  pre (±1.1), 2018 +1.8 (1.3), 2019 +5.6 (1.7). The pair FE, not the log, is the difference from the D&G FE (same point,
  SE 0.9 vs 15 in log odds; 1.4 vs 10 in rates). Figure `31_mw_logodds.png`. ACS flows, same form (32): η 3.59 (2.68) Post 2018, 4.41 (2.58) with 2020; stock per year 0.09 [−0.04, 0.22] /
  0.11 [−0.02, 0.23]; pre-period 2011–12 −5 to −10 (SE 3–3.5). Figure `32_mw_logodds_acs.png`. D&G spec with the log-odds outcome (33, base 2017, all dyads): SOI 2018 +7.5 (1.6 | 3.4), 2019 +8.6 (1.6 | 3.3); ACS
  2018 +8.0 (2.2 | 3.4), 2020 +7.7 (2.3 | 3.4); pre within ±1.6 in both; Post × ΔSALT +6.1 (1.2 | 2.6) / +7.6 (2.2 | 3.1). Figure `33_dg_logodds.png`. Log odds on the post-itemisation rate-change differential, D&G controls,
  three-way SE (34): SOI origin+year FE Post +0.023 (0.069) → stock 0.05 [−0.25, 0.36]; pair FE +0.032 (0.007) → 0.07 [0.04, 0.10];
  ACS origin+year +0.032 (0.066) → 0.06 [−0.19, 0.31], pair FE +0.044 (0.031) → 0.09 [−0.03, 0.20]. Figure `34_logodds_dtau.png`. SE check (35A): origin+year FE leave the permanent dyad component in the residual (SD 0.84 vs 0.08),
  pair-cluster SE 0.005 vs three-way 0.069; long difference across dyads +0.033 (0.008) = pair-FE panel. ACS individual
  exposure as logit (35B): Post × T +0.009 (0.064) log points per pp of AGI, stock per year 0.02 [−0.19, 0.22], ES flat. Figure `35_logit_es.png`. State-rate-change treatments (36): P(move) on the head's own
  change in the effective marginal state rate (state MTR × lost deductibility) +0.000 (0.326) pp per pp, stock 0.00 [−0.51, 0.51];
  destination log odds by AGI group on the origin − destination post-itemisation rate-change differential (pair × group FE,
  three-way) +0.013 (0.025) for 2018, +0.034 (0.025) with 2020, stock 0.03 [−0.07, 0.12] / 0.06 [−0.03, 0.15]; 53% zero cells.
  Figures `36_es_detr.png`, `36_es_destination.png`.
- **Clustering correction for the individual design (38):** destination-year clusters are outcome-defined at the head level
  (two-way SE 0.088 vs origin-year 0.045, origin 0.012, hetero 0.011, permutation-null SD 0.010); with origin-year clustering
  Post × T = +0.000 (0.045), stock elasticity 0.00 [−0.07, 0.07], origin clustering [−0.02, 0.02]. Figure `38_es_individual.png`.
- **Other outcomes, pair FE + three-way (37):** SOI log AGI per out-migrant +0.027 (0.009) per pp of ΔR_o − ΔR_d (2019 +0.033,
  placebo +0.004), exemptions per return 0, log AGI outflow +0.062 (0.016), log odds +0.041 (0.010); net AGI outflow fails the
  placebo. ACS: movers' mean AGI +0.046 (0.022), shares ≥100k/200k and itemiser/age/children flat, married +0.021 (0.009).
  Figures `37_es_soi.png`, `37_es_acs.png`.
- **Exports (39):** plot-ready csvs of 31/32/34/37/38 and the state treatment in `output/designs/acs_itemizer/export/`, documented in
  `export/README.md`.
- **Destination choice by cut and over time (24):** pair differential Post × (ΔR_o − ΔR_d), mover + destination FE: all
  movers +0.09 (0.10), MFJ +0.19 (0.09), 500k+ +1.70 (0.66) (867 movers), others within ±0.2; own exposure Post × T × ΔR_d
  (destination × year FE) within ±0.3 everywhere, level T × ΔR_d +1.2 to +2.9 in all years; event studies flat through
  2021 (pair differential drifts +0.1–0.3 from 2013 on in both origin-SALT halves). Figures `24_destination_cuts.png`,
  `24_destination_es.png`.

![cells](03_es_cells.png)

![Diop & Green Figure 10 replicated](06_fig10.png)

![Figure 10 without the big four](06_fig10_subsamples.png)

![Drukker Fig. 4 on the ACS](05_drukker_fig4.png)

![Diop & Green Fig. 10 on ACS flows and SOI files](05_diop_green_fig10.png)

## How
- **Outline:** SOI ZIP × stub → 2010 PUMA (ZCTA–tract housing-unit shares, tract–PUMA) → ACS heads 2012–21 through TAXSIM
  (state tax) → index, rank within PUMA × stub × year, calibrate to TY2016 shares (state × stub fallback < 1,000 returns)
  → arithmetic 2018-law cap burden (lost deduction × 2018 MTR; charity = SOI state × stub mean per itemiser) → cell
  panel `r_ogt ~ i(year, E_og, ref 2017) | og + gy [+ oy]`, 2016 base weights, SE by origin state; household-level
  `y ~ i(year, bind) | PUMA × year`.
- **Choices:** AGI proxy = head + spouse income deflated to 2016 $ (CPI-U) for the stub; fixed TY2016 shares; top-coded
  property tax = max(10k, PUMA rate × value) all years; heads 25+, gq 1–2, no 2020 / 2022+; movers from abroad excluded;
  high-SALT = CA NY NJ CT MA MD IL DC; no-income-tax = AK FL NV NH SD TN TX WA WY.
- **Inputs:** `data/database.db` (acs_microdata with build/acs/02–03 imputations; returns_zipcode_agi, returns_state),
  `data/external/{zcta_rel,puma_rel}/`, `data/built/exposure/simulated_instrument_puma.csv`, `taxsim_z1.parquet`.
- **Scripts:** `code/designs/acs_itemizer/01_soi_puma_itemizers.R` → `data/built/acs_itemizer/soi_puma_stub.csv`;
  `02_impute_itemizers.R` → `heads.parquet`, `taxsim_sit.parquet` (TAXSIM cache, 30 min); `03_cell_outmigration.R`,
  `04_household_level.R` → `output/designs/acs_itemizer/0{3,4}_*.{txt,csv}`, `figures/`.
- **Check:** 02: bind 2016 = 0.081, corr(dcap, TAXSIM dcap) = 0.978 on 861,522 owner heads; 03: 1,907 cells, 17,163
  cell-years, mean out rate 2012–17 1.842%, across-state 2018–19 β = −13.487 (6.175).

## Open
- Origin at MIGPUMA level with the PUMA × stub SOI shares as exposure (within-state place variation).
- 2022–23 on 2020 PUMAs; fully TAXSIM-based cap burden for all heads (~1.5 h).
- Randomisation inference over the high-SALT state set.
