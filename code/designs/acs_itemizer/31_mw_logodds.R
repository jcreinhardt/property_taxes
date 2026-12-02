# Moretti & Wilson (2017) form on the SOI dyads (2026-11-09): outcome = out-migration log odds ratio log(P_odt / P_oot) =
# log(flow_od / stayers_o), stayers = origin returns (TY t) minus all out-migrants; cells with zero flow dropped (the SOI
# suppresses dyads below 20 returns). Regressor x_od = [ln(1 - tau_d) - ln(1 - tau_o)] change from the cap (12: post-itemisation
# state rate, 2018 - 2017), in log units, so eta > 0 = more out-migration when the destination's net-of-tax rate rises
# relative to the origin's; interacted with Post (2018-19; pre 2015-17) and with year (ref 2017). Their fixed effects: pair
# (absorbs origin and destination) + year; also their controls as a variant. Three-way clustered SE (pair, origin-year,
# destination-year). Elasticities (their eq. 4 and footnote 25): flow e = eta x (1 - P), P = flow-weighted mean P_odt;
# stock per year = e x gross flow / stock, with gross flow = out-migrants to all destinations (one-sided, our convention)
# and = out + in (their convention, which assumes a symmetric in-migration response).
# Input: data/built/soi/dg_dyad_panel_soi.csv (06), data/built/exposure/soi_state_salt_panel.csv, output/designs/acs_itemizer/12_rates_states.csv.
# Outputs: output/designs/acs_itemizer/31_mw_logodds.{txt,csv}, figures/31_mw_logodds.png
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures")
B4 <- c(36, 6, 12, 48); XV <- c("pc_income", "pop", "hpi", "dhpi", "unemp", "gdp_growth"); X <- paste(c(paste0(XV, "_o"), paste0(XV, "_d")), collapse = " + ")
D <- fread(file.path(DATA, "built/soi/dg_dyad_panel_soi.csv"))[t <= 2019]; sp <- fread(file.path(DATA, "built/exposure/soi_state_salt_panel.csv"))
W <- fread(file.path(OUT, "12_rates_states.csv"))[, .(fips, T = log(1 - tau_2018 / 100) - log(1 - tau_2017 / 100))]        # log units, negative where the rate rose
D <- merge(D, sp[, .(o = fips, t = ty, N_o = n1)], by = c("o", "t")); D <- merge(D, W[, .(o = fips, T_o = T)], by = "o"); D <- merge(D, W[, .(d = fips, T_d = T)], by = "d")
D[, out_all := sum(pmax(n1, 0)), by = .(o, t)][, `:=`(P = n1 / N_o, lo = suppressWarnings(log(n1 / (N_o - out_all))), x = T_d - T_o, post = as.integer(t >= 2018), od = paste(o, d), ot = paste(o, t), dt = paste(d, t), big4 = o %in% B4 | d %in% B4)]
cat(sprintf("dyad-years: %d, with zero or negative flow: %d (dropped; the SOI files carry a few negative suppression-adjusted counts)\n", nrow(D), D[n1 <= 0, .N])); D <- D[n1 > 0]
S <- list(`all dyads` = quote(TRUE), `dyads with NY CA FL TX` = quote(big4 == TRUE), `all other dyads` = quote(big4 == FALSE))
fit <- function(d, ctrl = FALSE) { q <- d[t %in% 2015:2019]; f <- sprintf("lo ~ post:x %s | od + t", if (ctrl) paste("+ nst +", X) else "")
  m <- feols(as.formula(f), q, vcov = ~od + ot + dt); k <- grep("post", names(coef(m)))[1]
  P <- q[, weighted.mean(P, n1)]; gf <- q[, .(out = sum(n1) / N_o[1]), by = .(o, t)][, mean(out)]
  data.table(n = nobs(m), eta = coef(m)[k], se = se(m)[k], se_w = se(m, vcov = "hetero")[k], P = P, out_rate = gf) }
R <- rbindlist(lapply(names(S), \(s) rbind(fit(D[eval(S[[s]])])[, ctrl := "pair + year FE"], fit(D[eval(S[[s]])], TRUE)[, ctrl := "+ their controls"])[, sample := s]))
R[, `:=`(e_flow = eta * (1 - P), e_flow_se = se * (1 - P))][, `:=`(eps_out = e_flow * out_rate, eps_out_se = e_flow_se * out_rate, eps_mw = e_flow * 2 * out_rate, eps_mw_se = e_flow_se * 2 * out_rate)]
fwrite(R, file.path(OUT, "31_mw_logodds.csv"))
es <- function(d) { m <- feols(lo ~ i(t, x, ref = 2017) | od + t, d, vcov = ~od + ot + dt); k <- grep("^t::", names(coef(m))); data.table(year = as.integer(sub("t::(\\d+):x", "\\1", names(coef(m))[k])), b = coef(m)[k], se = se(m)[k]) }
E <- rbindlist(lapply(names(S), \(s) es(D[eval(S[[s]])])[, sample := s]))
options(width = 220); sink(file.path(OUT, "31_mw_logodds.txt"))
cat("Moretti-Wilson form: log(P_odt / P_oot) ~ Post x [dln(1 - tau_d) - dln(1 - tau_o)] | pair + year, 2015-19, three-way SE (White in brackets). eta per log unit of the net-of-tax differential change.\n")
cat("e_flow = eta (1 - P); eps_out = e_flow x out-rate (stock elasticity per year, out-migration only); eps_mw = e_flow x (out + in) / stock assuming a symmetric in-flow response (their footnote 25).\n\n")
for (i in seq_len(nrow(R))) cat(sprintf("  %-24s %-18s n=%5d P=%.4f out-rate=%.4f | eta %+.2f (%.2f) [White %.2f] | flow %+.2f (%.2f) | stock out %+.3f [%+.3f, %+.3f] | stock out+in %+.3f [%+.3f, %+.3f]\n", R$sample[i], R$ctrl[i], R$n[i], R$P[i], R$out_rate[i], R$eta[i], R$se[i], R$se_w[i], R$e_flow[i], R$e_flow_se[i], R$eps_out[i], R$eps_out[i] - 1.96 * R$eps_out_se[i], R$eps_out[i] + 1.96 * R$eps_out_se[i], R$eps_mw[i], R$eps_mw[i] - 1.96 * R$eps_mw_se[i], R$eps_mw[i] + 1.96 * R$eps_mw_se[i]))
q <- D[t %in% 2015:2019]; rr <- function(f, w = NULL) { m <- feols(as.formula(f), q, weights = w, vcov = ~od + ot + dt); k <- grep("post", names(coef(m)))[1]; sprintf("%+.3f (%.3f)", coef(m)[k], se(m)[k]) }
cat("\nWhat differs from the Diop & Green fixed effects (all dyads, 2015-19, Post x x, three-way SE):\n")
cat("  log odds | pair + year FE                     ", rr("lo ~ post:x | od + t"), "\n  log odds | origin + year FE + x main (D&G)     ", rr("lo ~ x + post:x + nst | o + t"), "\n")
q[, rate := 1e3 * n1 / N_o]; cat("  rate/1,000 | pair + year FE                   ", rr("rate ~ post:x | od + t"), "\n  rate/1,000 | origin + year FE + x main (D&G)   ", rr("rate ~ x + post:x + nst | o + t"), "\n")
cat("  -> the pair fixed effects, not the log, carry the difference: they absorb the permanent dyad flows and cut the three-way SE tenfold.\n")
cat("\nEvent study (x x year, ref 2017, pair + year FE, 2011-19):\n"); for (s in names(S)) { r <- E[sample == s][order(year)]; cat(sprintf("  %-24s %s\n", s, paste(sprintf("%d %+.2f (%.2f)", r$year, r$b, r$se), collapse = "; "))) }
sink(); cat(readLines(file.path(OUT, "31_mw_logodds.txt")), sep = "\n")
E[, sample := factor(sample, names(S))]
p <- ggplot(E, aes(year, b, colour = sample)) + geom_hline(yintercept = 0) + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey40") + geom_pointrange(aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se), position = position_dodge(width = .5), size = .3) +
  scale_colour_manual(values = c("grey35", unname(COL_SIDE)), name = NULL) + scale_x_continuous(breaks = 2011:2019) + labs(x = "their year (SOI file t/t+1)", y = "eta_t: log odds of out-migration per log unit of the net-of-tax differential change (ref. 2017)", title = "Moretti-Wilson form on the SOI dyads: out-migration log odds ratio, pair + year FE", subtitle = "regressor = cap-induced change in ln(1 - post-itemisation state rate), destination - origin; three-way clustered 95% CI") + theme_ptax()
ggsave(file.path(FIG, "31_mw_logodds.png"), p, width = 8.5, height = 5.5, dpi = 150)
