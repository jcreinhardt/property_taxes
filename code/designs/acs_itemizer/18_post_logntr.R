# Direct estimation of the per-year stock elasticity (2026-11-09). Treatment T_s = 100 x [ln(1 - tau_{s,2018}) - ln(1 - tau_{s,2017})],
# the 2018 - 2017 change in the log net-of-tax rate of the post-itemisation state income tax rate (12; tau as a fraction of
# AGI), in log points; dyad regressor T_o - T_d (negative where the origin's rate rose more). Outcome: out- and net
# out-migration per 1,000 origin returns. y_odt ~ T + Post x T + no-sales-tax + their controls | origin + year, pre 2015-17,
# post 2018-19 (ACS: their 2018 and 2020). Three-way clustered SE (pair, origin-year, destination-year; Moretti-Wilson),
# White for reference. Per-year stock elasticity eps = n_d x b / 10 (sum over the origin's n_d destinations, per 1,000 ->
# per 1, log points -> log units; the mean differential cancels), n_d = 49 for the big-four origins, 45 otherwise, 49 all.
# Inputs: data/built/soi/dg_dyad_panel_{soi,acs}.csv (06), data/built/exposure/soi_state_salt_panel.csv, output/designs/acs_itemizer/12_rates_states.csv.
# Output: output/designs/acs_itemizer/18_post_logntr.{txt,csv}
suppressPackageStartupMessages({library(data.table); library(fixest)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer")
B4 <- c(36, 6, 12, 48); XV <- c("pc_income", "pop", "hpi", "dhpi", "unemp", "gdp_growth"); X <- paste(c(paste0(XV, "_o"), paste0(XV, "_d")), collapse = " + ")
sp <- fread(file.path(DATA, "built/exposure/soi_state_salt_panel.csv"))
W <- fread(file.path(OUT, "12_rates_states.csv"))[, .(fips, st, T = 100 * (log(1 - tau_2018 / 100) - log(1 - tau_2017 / 100)))]
cat("T (log points): "); print(W[order(T)][c(1:6, 45:50), .(st, T = round(T, 2))])
P <- list(`SOI returns` = fread(file.path(DATA, "built/soi/dg_dyad_panel_soi.csv"))[t <= 2019], `ACS household heads` = fread(file.path(DATA, "built/soi/dg_dyad_panel_acs.csv")))
for (nm in names(P)) { d <- merge(P[[nm]], sp[, .(o = fips, t = ty, N_o = n1)], by = c("o", "t"))
  d <- merge(d, W[, .(o = fips, T_o = T)], by = "o"); d <- merge(d, W[, .(d = fips, T_d = T)], by = "d")
  d[, `:=`(emig_r = 1e3 * n1 / N_o, net_r = 1e3 * (n1 - n1_rev) / N_o, dT = T_o - T_d, post = as.integer(t >= 2018), big4 = o %in% B4 | d %in% B4, od = paste(o, d), ot = paste(o, t), dt = paste(d, t))]; P[[nm]] <- d }
G <- list(`all dyads` = quote(TRUE), `dyads with NY CA FL TX` = quote(big4 == TRUE), `all other dyads` = quote(big4 == FALSE)); ND <- c(49, 49, 45)
R <- rbindlist(lapply(names(P), \(src) rbindlist(lapply(seq_along(G), \(g) rbindlist(lapply(c("emig_r", "net_r"), \(y) {
  d <- P[[src]][eval(G[[g]])][t %in% 2015:2017 | post == 1]
  m <- feols(as.formula(sprintf("%s ~ dT + post:dT + nst + %s | o + t", y, X)), d, vcov = ~od + ot + dt); k <- grep("post", names(coef(m)))[1]
  data.table(source = src, sample = names(G)[g], outcome = y, n = nobs(m), n_d = ND[g], main = coef(m)["dT"], b = coef(m)[k], se_3w = se(m)[k], se_white = se(m, vcov = "hetero")[k]) }))))))
R[, `:=`(eps = n_d * b / 10, eps_se = n_d * se_3w / 10, eps_se_w = n_d * se_white / 10)][, `:=`(lo = eps - 1.96 * eps_se, hi = eps + 1.96 * eps_se)]
fwrite(R, file.path(OUT, "18_post_logntr.csv"))
sink(file.path(OUT, "18_post_logntr.txt"))
cat("Post x (T_o - T_d), T = 2018-2017 change in 100 x ln(1 - post-itemisation state income tax rate); outcome per 1,000 origin returns; pre 2015-17; their controls, origin + year FE.\n")
cat("b per 1,000 per log point (three-way SE | White SE); eps = per-year stock elasticity d ln N / d ln(1 - tau) = n_d b / 10, 95% CI three-way.\n")
print(R[, .(source, sample, outcome, n, main = round(main, 3), b = sprintf("%+.4f (%.4f | %.4f)", b, se_3w, se_white), eps = round(eps, 2), ci = sprintf("[%.2f, %.2f]", lo, hi))])
sink(); cat(readLines(file.path(OUT, "18_post_logntr.txt")), sep = "\n")
