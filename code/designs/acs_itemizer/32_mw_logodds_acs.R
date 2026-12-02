# Moretti & Wilson form on ACS flows (2026-11-09), all dyads: out-migration log odds log(flow_od / stayers_o) from household
# heads (hhwt; origin = state a year ago; stayers = origin population minus all interstate out-movers), 50 states, ACS survey
# years 2012-19 and 2021 (their year t = survey year - 1). Regressor x = [dln(1 - tau_d) - dln(1 - tau_o)] from the cap (12),
# x Post; pair + year FE; three-way SE (pair, origin-year, destination-year). Post = 2018 (pre 2015-17), and 2018 + 2020.
# Zero-flow cells dropped (log undefined). Elasticities as in 31. Event study with ref 2017.
# Inputs: data/built/acs_itemizer/heads_hyp.parquet (19), output/designs/acs_itemizer/12_rates_states.csv. Outputs: output/designs/acs_itemizer/32_mw_logodds_acs.{txt,csv}, figures/32_mw_logodds_acs.png
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures"); BUILT <- file.path(DATA, "built/acs_itemizer")
h <- dq(sprintf("SELECT year, hhwt, statefip, migrate1, migplac1 FROM read_parquet('%s') WHERE year <> 2020 AND migrate1 BETWEEN 0 AND 3 AND NOT (migrate1 = 3 AND migplac1 > 56)", file.path(BUILT, "heads_hyp.parquet")))
W <- fread(file.path(OUT, "12_rates_states.csv"))[, .(fips, T = log(1 - tau_2018 / 100) - log(1 - tau_2017 / 100))]; st50 <- setdiff(W$fips, 11)
h[, `:=`(o = fifelse(migrate1 == 3L, migplac1, statefip), t = year - 1L)]; h <- h[o %in% st50]
N <- h[, .(N_o = sum(hhwt), out_all = sum(hhwt * (migrate1 == 3L & statefip %in% st50 & statefip != o))), by = .(o, t)]
fl <- h[migrate1 == 3L & statefip %in% st50 & statefip != o, .(f = sum(hhwt)), by = .(o, d = statefip, t)]
D <- merge(CJ(o = st50, d = st50, t = sort(unique(h$t)))[o != d], fl, by = c("o", "d", "t"), all.x = TRUE)[is.na(f), f := 0]; D <- merge(D, N, by = c("o", "t"))
D <- merge(D, W[, .(o = fips, T_o = T)], by = "o"); D <- merge(D, W[, .(d = fips, T_d = T)], by = "d")
cat(sprintf("dyad-years %d, zero flow %d (%.1f%%) dropped\n", nrow(D), D[f == 0, .N], 100 * D[f == 0, mean(f == 0)])); D <- D[f > 0]
D[, `:=`(P = f / N_o, lo = log(f / (N_o - out_all)), x = T_d - T_o, od = paste(o, d), ot = paste(o, t), dt = paste(d, t))]
fit <- function(yrs, post_yrs) { q <- D[t %in% yrs][, post := as.integer(t %in% post_yrs)]; m <- feols(lo ~ post:x | od + t, q, vcov = ~od + ot + dt); k <- grep("post", names(coef(m)))[1]
  P <- q[, weighted.mean(P, f)]; gf <- q[, .(out = out_all[1] / N_o[1]), by = .(o, t)][, mean(out)]
  data.table(window = sprintf("pre %s, post %s", paste(range(setdiff(yrs, post_yrs)), collapse = "-"), paste(post_yrs, collapse = "+")), n = nobs(m), eta = coef(m)[k], se = se(m)[k], se_w = se(m, vcov = "hetero")[k], P = P, out_rate = gf) }
R <- rbind(fit(2015:2018, 2018L), fit(c(2015:2018, 2020L), c(2018L, 2020L)))
R[, `:=`(e_flow = eta * (1 - P), e_flow_se = se * (1 - P))][, `:=`(eps_out = e_flow * out_rate, eps_out_se = e_flow_se * out_rate)]
fwrite(R, file.path(OUT, "32_mw_logodds_acs.csv"))
m <- feols(lo ~ i(t, x, ref = 2017) | od + t, D, vcov = ~od + ot + dt); k <- grep("^t::", names(coef(m))); E <- data.table(year = as.integer(sub("t::(\\d+):x", "\\1", names(coef(m))[k])), b = coef(m)[k], se = se(m)[k])
sink(file.path(OUT, "32_mw_logodds_acs.txt"))
cat("ACS flows, Moretti-Wilson form: log(flow_od / stayers_o) ~ Post x [dln(1 - tau_d) - dln(1 - tau_o)] | pair + year, all dyads, three-way SE [White]. Their year t = ACS survey year - 1; no 2019 (ACS 2020).\n")
for (i in seq_len(nrow(R))) cat(sprintf("  %-26s n=%5d P=%.4f out-rate=%.4f | eta %+.2f (%.2f) [%.2f] | flow %+.2f (%.2f) | stock per year (out only) %+.3f [%+.3f, %+.3f]\n", R$window[i], R$n[i], R$P[i], R$out_rate[i], R$eta[i], R$se[i], R$se_w[i], R$e_flow[i], R$e_flow_se[i], R$eps_out[i], R$eps_out[i] - 1.96 * R$eps_out_se[i], R$eps_out[i] + 1.96 * R$eps_out_se[i]))
cat("  SOI (31), all dyads, pre 2015-17 post 2018-19: eta +3.97 (0.91), stock per year +0.112 [+0.062, +0.163]\n")
cat("Event study (x x year, ref 2017):", paste(sprintf("%d %+.2f (%.2f)", E$year, E$b, E$se), collapse = "; "), "\n")
sink(); cat(readLines(file.path(OUT, "32_mw_logodds_acs.txt")), sep = "\n")
p <- ggplot(E, aes(year, b)) + geom_hline(yintercept = 0) + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey40") + geom_pointrange(aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se), colour = COL_SIDE["high"], size = .3) +
  scale_x_continuous(breaks = c(2011:2018, 2020)) + labs(x = "their year (ACS survey year − 1)", y = "eta_t: log odds of out-migration per log unit of the net-of-tax differential change (ref. 2017)", title = "Moretti-Wilson form on ACS household-head flows, all dyads, pair + year FE", subtitle = "regressor = cap-induced change in ln(1 − post-itemisation state rate), destination − origin; three-way clustered 95% CI; no 2019") + theme_ptax()
ggsave(file.path(FIG, "32_mw_logodds_acs.png"), p, width = 8.5, height = 5.5, dpi = 150)
