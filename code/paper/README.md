# paper: figures for text/

| Script | Figure |
|---|---|
| `fig1_salt_refund_change.R` | change in effective SALT refunds under TCJA by itemizable total (MFJ), from the ACS imputations in `data/database.db` |
| `fig2_mover_rates_acs.R` | mover rates by itemizable-expense quantile band (MFJ + singles) |
| `slides_fig_eff_state_rate.R` | slide figure: national average state income tax rate on AGI, TY2012-21, statutory (TAXSIM on ACS heads by state x SOI bin) vs after the federal deduction (SOI A18425 x bracket MTR, $10k cap pro rata from 2018), plus national A18500 / A18425 totals 2012-22; writes `text/slides/figures/eff_state_rate.{csv,pdf}` |
| `slides_fig_migration_es.R` | slide figure: event study of the headline SALT-cap migration regression (`designs/acs_itemizer/18`: gross out-migrants per 1,000 origin returns on year x (T_o - T_d), T = 2018-2017 change in 100 x ln(1 - post-itemisation state income tax rate), Diop & Green controls, origin + year FE, three-way clustered SE, base 2017) for the SOI return flows (2011-19) and the ACS household-head flows (2011-18, 2020), converted to the per-year stock elasticity eps = -49 b / 10; reads `output/designs/acs_itemizer/12_rates_states.csv`; writes `text/slides/figures/migration_es.{csv,pdf}` |
| `slides_fig_border_iv.R` | slide figures for the near-vs-far border instrument of `designs/border_rd` (12, 13; nothing re-estimated): `chicago_map.pdf` (school-district median effective rate around Chicago with the IL-IN line; Indiana tracts of the IL-IN pair within 10 mi vs 10-50 mi of the line), `iv_balance.pdf` (first stage and 16 controls from `c25_balance_coefplot_c45.csv`, rural 45% sample, SD units), `iv_district_es.pdf` (near x year on log spending and log property tax per pupil, F-33 districts, from `c26_near_border_event_study.csv`); writes `text/slides/figures/{chicago_map,iv_balance,iv_district_es}.pdf`, `iv_balance.csv`, `iv_district_es.csv` |

Outputs in `output/paper/fig1`, `fig2`; copy the PNGs into `text/figures/` by hand. The older figures cited in
`text/presentation.tex` (`border_rd_scatter*`, `fig3`, `fig4`, `fig_effective_salt_*`, `fig_gravity_event_study`, `pctiles*`)
come from the archived generation-1 scripts in `code/archive/2026-10-gen1/`.
