# SALT cap and interstate migration: exported results for plotting

2026-11-10. Produced by `code/designs/acs_itemizer/39_export_results.R` from the outputs of scripts 12, 31, 32, 34, 37 and 38
in the same folder. Reports: `text/reports/2026-11-09_salt_cap_migration_elasticities.md` (dyad designs),
`text/reports/2026-11-09_acs_individual_exposure_null.md` (individual design); notebook entry
`notebook/2026-11-06-acs-itemizer-migration`. All coefficients are OLS with fixed effects; "b" is the coefficient on the
treatment interacted with the period or year indicated; standard errors are in the named columns; 95% intervals are
b ± 1.96 SE unless given.

## The treatment (state_rate_changes.csv)

One row per state (50, no DC). The post-itemisation effective state income tax rate τ is, for each state and SOI AGI
bin, the state's schedule applied to its residents (TAXSIM on the ACS heads of the bin, state tax / AGI) minus the federal
value of the state income tax deducted in the bin (SOI A18425 × bracket marginal rate, 2018 limited pro rata by the $10k
cap) over AGI, AGI-weighted over bins 2–10 (script 12). Columns: `tau_2017_pct_agi`, `tau_2018_pct_agi` (% of AGI);
`DR_change_pp` = τ₂₀₁₈ − τ₂₀₁₇ in pp of AGI, the treatment of the dyad designs (NY 2.03, CA 1.90, CT 1.6, NJ/MD/OR 1.3–1.4;
FL 0.20, TX 0.06); `d_schedule_atr_pp` and `d_deduction_value_pp` its two parts; `dln_net_of_tax` =
ln(1 − τ₂₀₁₈/100) − ln(1 − τ₂₀₁₇/100), the same change in log net-of-tax units (negative where the rate rose; NY −0.021);
`returns_2017` = SOI returns. Dyad treatments: `DR_o − DR_d` (pp; positive = origin's rate rose more) or
`dln_d − dln_o` (log units; positive = destination's net-of-tax rate rose relative to the origin's). One pp of DR is
≈ 1.25 log points of the net-of-tax rate at a 20% combined average tax rate.

## 1. Individual design (individual_exposure_did.csv, individual_exposure_es.csv)

ACS household heads 2012–19 and 2021 (survey years; 2020 unusable), 6.2m heads, 50 states + DC origins. Outcome: 100 ×
1[lives in a different state than a year ago]. Treatment per head: `T` = the head's federal deduction value lost under
the 2018 rules at its rank of itemisable expenses, in pp of AGI (1.70 × state income tax + 1.15 × property tax, itemiser
under the 2017 / 2018 standard deductions, federal bracket MTRs; zero for 2017 non-itemisers, mean 0.75, 90th pct 2.8);
`dETR` = the head's change in its effective marginal state income tax rate = state MTR × lost deductibility (pp of the
marginal rate; mean 0.39). Regression: out ~ x + Post × x | origin-state × year FE, household weights.
`b_pp_per_pp` = pp of move probability per pp of the treatment. SEs: `se_origin_year` (origin × year clusters, the
conservative choice), `se_origin` (51 origin-state clusters), `se_hetero`. The destination-year clustering used in
scripts 21–36 is invalid at the head level (the destination is the outcome) and is not exported.
`stock_elasticity` = per-year elasticity of the stock of households with respect to the net-of-tax rate, positive = the
stock falls when the net-of-tax rate falls: 0.8 × b for T (1 pp of AGI = 1.25 log points), b / 1.25 for dETR; with 95%
intervals under both clusterings. `period`: post vs pre years. The event-study file has `year` coefficients relative to
`ref_year` 2017 in the same units. Result: 0.00 (−0.07 to +0.07) per year for T, flat 2012–21.

## 2. Dyad log odds (dyad_logodds_did.csv, dyad_logodds_es.csv)

Origin × destination × year cells, 50 states, all 2,450 ordered dyads, outcome log(out-migrants o→d / stayers of o)
(Moretti & Wilson 2017); zero or negative flows dropped. `source`: SOI returns (year t = first year of the SOI file,
2011–19) or ACS household heads (t = survey year − 1, no 2019; stayers from the heads themselves). SEs three-way
clustered by pair, origin-year, destination-year (`se_threeway`; `se_white` for comparison).

- `dyad_logodds_did.csv`: Post × treatment with the log net-of-tax treatment, pair + year FE, pre 2015–17 (scripts 31, 32).
  `b` = η, log points of the odds per log unit; `flow_elasticity` = η(1 − P) (Moretti & Wilson eq. 4); `stock_elasticity_out`
  = flow elasticity × `out_rate` (gross out-migration / stock, one-sided); `stock_elasticity_out_in` doubles it (their
  footnote 25 convention, symmetric in-migration response). `controls`: none, or Diop & Green's twelve state controls plus
  the no-sales-tax dummy. Result: SOI 0.11 (0.06–0.16) per year; ACS 0.09 (−0.04 to +0.22) with post 2018, 0.11 with 2020.
- `dyad_logodds_es.csv`: year coefficients (ref 2017) of DR_o − DR_d × year with Diop & Green's controls, under
  `fixed_effects` = origin + year (Diop & Green) or pair + year (Moretti & Wilson) (script 34). Units: log points of the
  odds per pp of the differential. The pair-FE SOI series is the headline (2018 +0.011 (0.010), 2019 +0.043 (0.013),
  pre-period −0.04 to −0.01); the origin + year series has ten times the SE because the permanent dyad component stays in
  the residual.

## 3. Other outcomes (other_outcomes_did.csv, other_outcomes_es.csv)

Same cells and design as 2 with pair + year FE, no controls, three-way SE, treatment DR_o − DR_d (pp) and, for two
outcomes, the log net-of-tax form (script 37). `outcome_code` / `outcome`: SOI `lagi_pr` log AGI per out-migrating return,
`lhh` log exemptions per return (household size), `lagi` log total AGI of out-migrants, `netagi` net AGI outflow per 1,000
of the origin's AGI, `lo` out-migration log odds; ACS `lmagi` log mean AGI of movers, `s100`/`s200` share of movers with
AGI ≥ 100k / 200k, `lr100`/`lr200` log of such movers over the origin's stock of such heads, `sitem` share hypothetical
itemisers, `mage` mean age, `smar` share married, `skid` share with children, `lo` log odds. `spec`: post window vs pre
2015–17, or the placebo 2016–17 vs 2013–15. `outcome_mean` = mean of the outcome in the regression sample; `n_cells`.
Result: AGI per out-migrant +0.027 (0.009) log points per pp (2019), household size flat, AGI outflow +0.062 (0.016);
ACS movers' mean AGI +0.046 (0.022), high-AGI shares flat, married share +0.021 (0.009). Caveats: `netagi` fails its
placebo (+0.100 (0.030)) and has a pre-trend; `lr100`/`lr200` have pre-trends; ACS cells are thin (median 4 movers).

## Conventions and caveats

- Years: SOI "t" is Diop & Green's label, the first year of the file t/t+1 (moves between the TY t and TY t+1 returns);
  the project's other scripts call the same file t+1. ACS survey year s is mapped to t = s − 1. ACS 2020 does not exist
  (experimental release), so their 2019 is missing on the ACS side; the 2021 survey appears as t = 2020.
- Post-2017 responses in the SOI sit in 2019; 2018 is close to zero in every design. 2020–21 (COVID) are excluded from
  the post windows except where labelled.
- Elasticities are of the stock of all returns (or all heads); the exposed households' own elasticity would be larger by
  the ratio of their mean AGI to the average (about 3.5) only under the assumption that all extra movers are exposed.
- Diop & Green's own regressor (time-varying SALT / AGI) is not exported: its 2018 halving doubles coefficients
  mechanically (scripts 27–30); the treatments here are fixed at the 2017–18 change.
