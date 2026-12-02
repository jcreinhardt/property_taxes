# Moretti & Wilson event study (designs/exposure_did/23: lodds ~ i(y, D_d - D_o, ref 2017) | o + d + dyad + y, cluster o + d + dyad) with the
# minimum-variance weighting of pair-specific slopes (user request 2026-11-17). With pair-specific linear slopes the WLS estimand is
# sum_p omega_p beta_p, omega_p ∝ w_p dx_p^2 (mean_w dx = 0 for pair-symmetric weights), and its variance under independent errors with pair
# variances sigma_p^2 is ∝ sum_p w_p^2 dx_p^2 sigma_p^2 / (sum_p w_p dx_p^2)^2, minimised by w_p ∝ 1 / sigma_p^2: the GLS weighting, the
# continuous-dose analogue of the minimum-variance estimand of Crump, Hotz, Imbens & Mitnik (2006, 2009), whose binary-treatment weights
# e(x)(1 - e(x)) are the OLS variance weights. Under homoskedasticity the unweighted regression (Moretti & Wilson) is already that estimator.
# Feasible version: sigma_p^2 = mean squared residual of the unweighted regression within the pair (11 years), shrunk towards the pooled
# variance with prior weight k = 5 observations (judgment call: 11 residuals per pair); weights 1 / sigma_p^2; one FGLS step.
# Outputs: output/designs/exposure_did/c25_mw_minvar_weights.{csv,txt}, figures/c25_mw_minvar_weights.png.
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
source("code/R/paths.R"); source("code/designs/exposure_did/soi_state_panels.R"); OUT <- out_dir("designs/exposure_did"); FIG <- out_dir("designs/exposure_did/figures")
P <- soi_state_panels(); st <- P$st; dy <- P$dy
st[, atr := atr_fed + eff_stc / 100]
tr <- merge(st[y == 2017, .(s, atr17 = atr)], st[y == 2018, .(s, atr18 = atr)], by = "s")[, D := log(1 - atr18) - log(1 - atr17)]
dy <- merge(dy, tr[, .(o = s, D_o = D)], by = "o"); dy <- merge(dy, tr[, .(d = s, D_d = D)], by = "d"); dy[, dx := D_d - D_o]
d <- dy[is.finite(lodds)]
run <- \(w) feols(lodds ~ i(y, dx, ref = 2017) | o + d + dyad + y, d, weights = w, vcov = ~o + d + dyad)
m0 <- run(NULL); d[, e0 := resid(m0)]
K <- 5; s2bar <- d[, mean(e0^2)]
sp <- d[, .(n = .N, s2 = mean(e0^2)), by = dyad][, s2_shr := (n * s2 + K * s2bar) / (n + K)]
d <- merge(d, sp[, .(dyad, s2, s2_shr)], by = "dyad"); d[, `:=`(w_gls = 1 / s2_shr, w_gls_raw = 1 / s2)]
m1 <- run(d$w_gls); m1r <- run(d$w_gls_raw)
# two-step: a second FGLS iteration to check convergence
d[, e1 := resid(m1)]; sp2 <- d[, .(n = .N, s2 = mean(e1^2)), by = dyad][, s2_shr := (n * s2 + K * mean(d$e1^2)) / (n + K)]
d <- merge(d, sp2[, .(dyad, s2b = s2_shr)], by = "dyad"); m2 <- run(1 / d$s2b)
specs <- list("unweighted (Moretti & Wilson; minimum variance if homoskedastic)" = m0, "FGLS: w = 1 / sigma_p^2, pair residual variance shrunk (k = 5)" = m1,
              "FGLS: w = 1 / sigma_p^2, unshrunk" = m1r, "FGLS, second iteration (shrunk)" = m2)
res <- rbindlist(lapply(names(specs), \(k) es_tab(specs[[k]])[, spec := k]))
yitz <- \(wv) { u <- unique(data.table(dyad = d$dyad, dx = d$dx, w = wv)); m <- weighted.mean(u$dx, u$w); om <- u$w * u$dx * (u$dx - m); om <- om / sum(om)
  data.table(mean_w_dx = m, share_top1pct = sum(sort(om, decreasing = TRUE)[1:25]), share_top10pct = sum(sort(om, decreasing = TRUE)[1:245]), w_p99_p1 = unname(quantile(u$w, .99) / quantile(u$w, .01))) }
diag <- rbind(data.table(spec = "unweighted", yitz(rep(1, nrow(d)))), data.table(spec = "FGLS shrunk", yitz(d$w_gls)), data.table(spec = "FGLS unshrunk", yitz(d$w_gls_raw)), data.table(spec = "2016 origin returns (script 23)", yitz(d$w_o)))
fwrite(res, file.path(OUT, "c25_mw_minvar_weights.csv"))
sink(file.path(OUT, "c25_mw_minvar_weights.txt"))
cat("Pair residual variance from the unweighted regression: quantiles of sigma_p^2 (unshrunk)\n"); print(round(quantile(sp$s2, c(0, .01, .1, .5, .9, .99, 1)), 4)); cat("pooled:", round(s2bar, 4), "\n")
cat("\nCorrelation of log sigma_p^2 with log 2016 origin returns:", round(cor(log(sp$s2), log(d[match(sp$dyad, dyad), w_o])), 2), "; with |dx|:", round(cor(log(sp$s2), log(abs(d[match(sp$dyad, dyad), dx]))), 2), "\n")
cat("\nImplied Yitzhaki weights (share of the top 1% / 10% of pairs; ratio of the 99th to 1st percentile of w):\n"); print(diag)
cat("\n"); print(dcast(res, y ~ spec, value.var = "b")); print(dcast(res, y ~ spec, value.var = "se")); sink()
pl <- res[spec %in% names(specs)[1:2]]
g <- ggplot(pl, aes(y, b, colour = spec)) + annotate("rect", xmin = 2019.5, xmax = 2022.5, ymin = -Inf, ymax = Inf, alpha = .06) + geom_hline(yintercept = 0, colour = "grey50") +
  geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey60") + geom_errorbar(aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se), width = .15, position = position_dodge(.4)) +
  geom_line(position = position_dodge(.4)) + geom_point(position = position_dodge(.4)) + scale_x_continuous(breaks = 2012:2022) +
  labs(x = "SOI file year (ref 2017)", y = expression(eta[t]), colour = NULL, title = "Log odds of moving o -> d vs staying, on 1[y = t] x (D_d - D_o): minimum-variance (GLS) weighting of pair slopes",
       subtitle = "Origin, destination, pair and year FE; 95% bands from three-way clustering (origin, destination, pair). Shaded: COVID files.") + theme_minimal(base_size = 11) + theme(legend.position = "bottom", legend.direction = "vertical")
ggsave(file.path(FIG, "c25_mw_minvar_weights.png"), g, width = 9, height = 6, dpi = 150); cat("done\n")
