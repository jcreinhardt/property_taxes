# The migration elasticity of optimal-tax formulas, from the Diop & Green specification by subsample (2026-11-09).
# Object: eps = d ln N_o / d ln(1 - tau_o), the elasticity of the stock of taxpayers in a jurisdiction with respect to its
# net-of-tax rate (Kleven, Landais, Munoz & Stantcheva 2020 eq. 2: tau* = (1 - g) / (1 - g + a e + eps); Lehmann, Simula &
# Trannoy 2014; Saez-Slemrod-Giertz). Flows identify it per year: d(out-rate_o) / d ln ntr_o, cumulated over the post years.
# From the dyad regression (b_t = k households per dyad per unit dSALT, year t vs base): an origin o with n_d dyads in the
# sample loses n_d x b_t x mean_d dSALT_od extra households; its net-of-tax rate relative to its destinations changed by
# k x mean_d dSALT_od (k = d dln / d SALT, 07) so  eps_t = n_d b_t / (k N_o)  per year, cumulative 2018-19 = sum.
# Also the flow elasticity eps_flow = b_t / (k F) and the identity eps_t = eps_flow x m, m = n_d F / N_o the annual
# out-migration rate to the sample's destinations. Subsamples: dyads touching NY CA FL TX (n_d = 49 for those four
# origins) and all other dyads (n_d = 45 for the other 46 origins). Regressor dSALT fixed at TY2017, their controls,
# origin + year FE, White SE; base 2011 (paper) and 2017. SOI only (the ACS lacks their 2019).
# Inputs: data/built/soi/dg_dyad_panel_soi.csv (06), data/built/acs_itemizer/soi_state_stub10.csv (01), data/built/exposure/soi_state_salt_panel.csv.
# Output: output/designs/acs_itemizer/09_stock_elasticities.{txt,csv}
suppressPackageStartupMessages({library(data.table); library(fixest)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); BUILT <- file.path(DATA, "built/acs_itemizer")
B4 <- c(36, 6, 12, 48); FED_ATR <- 0.147; XV <- c("pc_income", "pop", "hpi", "dhpi", "unemp", "gdp_growth"); X <- paste(c(paste0(XV, "_o"), paste0(XV, "_d")), collapse = " + ")
D <- fread(file.path(DATA, "built/soi/dg_dyad_panel_soi.csv"))[t <= 2019][, big4 := o %in% B4 | d %in% B4]
# k and the state net-of-tax changes as in 07
mtr <- c(.10, .10, .10, .12, .12, .22, .24, .32, .35, .37)
s10 <- fread(file.path(BUILT, "soi_state_stub10.csv"))[year == 2017 & state != 11]
st <- merge(s10[, .(lost = sum(mtr[agi_stub] * n_salt * pmax(0, a_salt / pmax(n_salt, 1) - 10)), n_exp = sum(n_salt[a_salt / pmax(n_salt, 1) > 10])), by = .(fips = as.integer(state))],
            fread(file.path(DATA, "built/exposure/soi_state_salt_panel.csv"))[ty == 2017, .(fips, st, n1, agi, salt = salt_inc / agi)], by = "fips")
st[, `:=`(dln = -lost / (agi * (1 - FED_ATR)), s_exp = n_exp / n1)]
k <- unname(coef(feols(dln ~ salt, st, weights = ~n1))["salt"])
# coefficients by subsample, fixed-2017 regressor
es <- function(y, d, ref) { m <- feols(as.formula(sprintf("%s ~ dsalt17 + i(t, dsalt17, ref = %d) + nst + %s | o + t", y, ref, X)), d, vcov = "hetero")
  as.data.table(coeftable(m), keep.rownames = "term")[grepl("^t::201[89]", term), .(year = as.integer(sub("t::(\\d+):.*", "\\1", term)), b = Estimate, se = `Std. Error`)][, base := ref] }
G <- list(`dyads with NY CA FL TX` = list(d = D[big4 == TRUE], n_d = 49, origins = B4), `all other dyads` = list(d = D[big4 == FALSE], n_d = 45, origins = setdiff(unique(D$o), B4)))
R <- rbindlist(lapply(names(G), \(s) rbindlist(lapply(c("emig", "net"), \(y) rbindlist(lapply(c(2011L, 2017L), \(ref) es(y, G[[s]]$d, ref)[, `:=`(outcome = y, sample = s)]))))))
R <- merge(R, rbindlist(lapply(names(G), \(s) data.table(sample = s, n_d = G[[s]]$n_d, F = G[[s]]$d[t <= 2017, mean(emig)], N = mean(st[fips %in% G[[s]]$origins, n1]) / 1e3, dln_o = weighted.mean(st[fips %in% G[[s]]$origins, dln], st[fips %in% G[[s]]$origins, n1])))), by = "sample")
R[, `:=`(eps_flow = b / (k * F), eps_flow_se = se / (abs(k) * F), m = n_d * F / N, eps = n_d * b / (k * N), eps_se = n_d * se / (abs(k) * N))]
C <- R[, .(eps_cum = sum(eps), eps_cum_se = sqrt(sum(eps_se^2)), dN_pct = 100 * sum(eps) * dln_o[1], N = N[1], dln_o = dln_o[1], m = m[1]), by = .(sample, outcome, base)]   # SE ignores the 2018-2019 covariance
fwrite(R, file.path(OUT, "09_stock_elasticities.csv"))
sink(file.path(OUT, "09_stock_elasticities.txt"))
cat("Stock elasticity eps_t = n_d b_t / (k N): d ln(stock of returns in the origin) per d ln(1 - ATR), per year; SOI 2011-19, dSALT fixed at TY2017, their controls, White SE.\n")
cat(sprintf("k = %.3f log points per unit SALT/AGI. N = mean returns of the sample's origins (thousands); m = annual out-migration rate to the sample's destinations; dln_o = the origins' returns-weighted cap-induced change in ln(1 - ATR).\n\n", k))
for (s in names(G)) { cat(sprintf("[%s]  n_d = %d, F = %.3fk per dyad, N = %.0fk, m = %.2f%%, dln_o = %.2f log points; origins' exposed share (claimants with SALT > $10k) %.1f%%\n", s, G[[s]]$n_d, R[sample == s, F[1]], R[sample == s, N[1]], 100 * R[sample == s, m[1]], 100 * R[sample == s, dln_o[1]],
                             100 * weighted.mean(st[fips %in% G[[s]]$origins, s_exp], st[fips %in% G[[s]]$origins, n1])))
  for (y in c("emig", "net")) for (ref in c(2011L, 2017L)) { r <- R[sample == s & outcome == y & base == ref][order(year)]; cc <- C[sample == s & outcome == y & base == ref]
    cat(sprintf("  %-4s base %d: b 2018 %+5.1f (%4.1f), 2019 %+5.1f (%4.1f) | flow eps 2018 %+6.2f (%5.2f), 2019 %+6.2f (%5.2f) | stock eps/yr 2018 %+6.3f (%5.3f), 2019 %+6.3f (%5.3f) | cumulative 2018-19 %+6.3f (%5.3f) -> stock %+5.2f%%\n",
                y, ref, r$b[1], r$se[1], r$b[2], r$se[2], r$eps_flow[1], r$eps_flow_se[1], r$eps_flow[2], r$eps_flow_se[2], r$eps[1], r$eps_se[1], r$eps[2], r$eps_se[2], cc$eps_cum, cc$eps_cum_se, cc$dN_pct)) } }
cat("\nState detail: eps for a given origin scales with 1/N; NY (9,695k returns), CA (18,099k), NJ (4,438k), CT (1,766k), mean of the other 46 =", round(R[sample == "all other dyads", N[1]]), "k.\n")
cat("Exposed-group version: if all extra movers are exposed households (share s_exp of returns) whose own change in ln(1 - ATR) is lost / (AGI_exp (1 - ATR)), eps_exp = eps x (mean AGI of exposed / mean AGI of all returns); SOI TY2017 nationally returns >= $100k are 17.5% of returns and 61% of AGI (ratio 3.5).\n")
sink(); cat(readLines(file.path(OUT, "09_stock_elasticities.txt")), sep = "\n")
