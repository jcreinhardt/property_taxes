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
