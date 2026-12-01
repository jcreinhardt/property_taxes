# Plot-ready exports of the final results (2026-11-10) -> output/designs/acs_itemizer/export/ (documented in export/README.md).
# 1 individual_exposure_did.csv / individual_exposure_es.csv  : ACS heads, P(interstate move) on the head's cap exposure (38; origin-year
#                                                              and origin clustering), T (pp of AGI) and dETR (pp of marginal state rate)
# 2 dyad_logodds_did.csv / dyad_logodds_es.csv                : SOI and ACS dyads, out-migration log odds on the 2018-17 change in the
#                                                              post-itemisation state rate differential (34, pair + year FE and origin +
#                                                              year FE, three-way SE) and on the log net-of-tax change (31, 32; pair FE)
# 3 other_outcomes_did.csv / other_outcomes_es.csv            : SOI and ACS dyads, composition and AGI outcomes (37; pair + year FE, three-way)
# 4 state_rate_changes.csv                                    : the treatment by state (12): post-itemisation state income tax rate 2017,
#                                                              2018, change, and its log net-of-tax form
# Inputs: output/designs/acs_itemizer/{38_individual_se_fix,34_logodds_dtau,31_mw_logodds,32_mw_logodds_acs,37_other_outcomes,12_rates_states}.csv
suppressPackageStartupMessages(library(data.table))
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); EX <- out_dir("designs/acs_itemizer/export")
# 1 individual
a <- fread(file.path(OUT, "38_individual_se_fix.csv"))
fwrite(a[!is.na(period), .(treatment = x, period, b_pp_per_pp = b, se_origin_year = se_oy, se_origin = se_o, se_hetero = se_h, stock_elasticity = eps, ci_lo_origin_year = eps_lo, ci_hi_origin_year = eps_hi,
                           ci_lo_origin = conv * (b - 1.96 * se_o), ci_hi_origin = conv * (b + 1.96 * se_o))], file.path(EX, "individual_exposure_did.csv"))
fwrite(a[!is.na(year), .(treatment = x, year, b_pp_per_pp = b, se_origin_year = se_oy, se_origin = se_o, ref_year = 2017L)], file.path(EX, "individual_exposure_es.csv"))
# 2 dyad log odds
e <- fread(file.path(OUT, "34_logodds_dtau.csv"))
fwrite(e[, .(source, fixed_effects = fe, treatment = "DR_o - DR_d (pp of AGI)", year, b = b, se_threeway = se, ref_year = 2017L)], file.path(EX, "dyad_logodds_es.csv"))
m31 <- fread(file.path(OUT, "31_mw_logodds.csv"))[sample == "all dyads"]; m32 <- fread(file.path(OUT, "32_mw_logodds_acs.csv"))
d2 <- rbind(m31[, .(source = "SOI returns", treatment = "dln(1 - tau)_d - dln(1 - tau)_o (log units)", fixed_effects = "pair + year", controls = fifelse(ctrl == "pair + year FE", "none", "Diop & Green controls"), post = "2018-19", pre = "2015-17", n = n, b = eta, se_threeway = se, se_white = se_w, P_mean = P, out_rate = out_rate, flow_elasticity = e_flow, flow_elasticity_se = e_flow_se, stock_elasticity_out = eps_out, stock_elasticity_out_se = eps_out_se, stock_elasticity_out_in = eps_mw, stock_elasticity_out_in_se = eps_mw_se)],
            m32[, .(source = "ACS household heads", treatment = "dln(1 - tau)_d - dln(1 - tau)_o (log units)", fixed_effects = "pair + year", controls = "none", post = sub(".*post ", "", window), pre = "2015-17", n = n, b = eta, se_threeway = se, se_white = se_w, P_mean = P, out_rate = out_rate, flow_elasticity = e_flow, flow_elasticity_se = e_flow_se, stock_elasticity_out = eps_out, stock_elasticity_out_se = eps_out_se, stock_elasticity_out_in = 2 * eps_out, stock_elasticity_out_in_se = 2 * eps_out_se)])
fwrite(d2, file.path(EX, "dyad_logodds_did.csv"))
# 3 other outcomes
o <- fread(file.path(OUT, "37_other_outcomes.csv"))
o[, `:=`(treatment = fifelse(treat == "ddiff", "DR_o - DR_d (pp of AGI)", "dln(1 - tau)_d - dln(1 - tau)_o (log units)"), source = fifelse(src == "SOI", "SOI returns", "ACS household heads"))]
fwrite(o[spec %in% c("post", "post2018", "placebo"), .(source, outcome_code = y, outcome, treatment, spec = fifelse(spec == "post", fifelse(src == "SOI", "post 2018-19 vs 2015-17", "post 2018+2020 vs 2015-17"), fifelse(spec == "post2018", "post 2018 vs 2015-17", "placebo 2016-17 vs 2013-15")), b, se_threeway = se, n_cells = n, outcome_mean = ybar)], file.path(EX, "other_outcomes_did.csv"))
fwrite(o[grepl("^es", spec), .(source, outcome_code = y, outcome, treatment, year = as.integer(sub("es", "", spec)), b, se_threeway = se, n_cells = n, ref_year = 2017L)], file.path(EX, "other_outcomes_es.csv"))
# 4 treatment by state
w <- fread(file.path(OUT, "12_rates_states.csv"))
fwrite(w[, .(fips, state = st, tau_2017_pct_agi = tau_2017, tau_2018_pct_agi = tau_2018, DR_change_pp = DIFF, d_schedule_atr_pp = d_atr, d_deduction_value_pp = d_offset, dln_net_of_tax = log(1 - tau_2018 / 100) - log(1 - tau_2017 / 100), returns_2017 = returns_2017)][order(-DR_change_pp)], file.path(EX, "state_rate_changes.csv"))
cat("exported:", paste(list.files(EX), collapse = ", "), "\n")
