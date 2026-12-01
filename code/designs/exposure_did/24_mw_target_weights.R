# Moretti & Wilson event study (as designs/exposure_did/23: lodds ~ i(y, D_d - D_o, ref 2017) | o + d + dyad + y, cluster o + d + dyad) with
# weights chosen so that, under pair-specific linear slopes beta_p, the regression's Yitzhaki average sum_p omega_p beta_p, omega_p ∝ w_p dx_p (dx_p - mean_w dx),
# targets (a) the uniform average over directed state pairs: w_p = 1 / dx_p^2 (mean_w dx = 0 when weights are symmetric across the two directions);
# (b) the average over recorded moves: target omega_p ∝ n_p, n_p = mean 2012-2016 flow of the directed pair. Directed weights make mean_w dx != 0, so the
# exact solution w_p = n_p / [dx_p (dx_p - c)], c the fixed point of the weighted mean, needs w_p < 0 for pairs with dx_p between 0 and c; it is run only
# if all weights are positive (here one pair, dropped). The feasible version (b-sym) weights both directions of a pair by n_od + n_do (mean_w dx = 0 by construction), i.e. the
# density of moves on undirected pairs. User request 2026-11-17.
# Outputs: output/designs/exposure_did/c24_mw_target_weights.{csv,txt}, figures/c24_mw_target_weights.png.
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
source("code/R/paths.R"); source("code/designs/exposure_did/soi_state_panels.R"); OUT <- out_dir("designs/exposure_did"); FIG <- out_dir("designs/exposure_did/figures")
P <- soi_state_panels(); st <- P$st; dy <- P$dy
st[, atr := atr_fed + eff_stc / 100]
tr <- merge(st[y == 2017, .(s, atr17 = atr)], st[y == 2018, .(s, atr18 = atr)], by = "s")[, D := log(1 - atr18) - log(1 - atr17)]
dy <- merge(dy, tr[, .(o = s, D_o = D)], by = "o"); dy <- merge(dy, tr[, .(d = s, D_d = D)], by = "d"); dy[, dx := D_d - D_o]
d <- dy[is.finite(lodds)]
npre <- d[y %in% 2012:2016, .(n_pre = mean(n1)), by = .(o, d)]; npre <- merge(npre, npre[, .(o = d, d = o, n_pre_rev = n_pre)], by = c("o", "d"))
d <- merge(d, npre[, .(o, d, n_pre, n_pair = n_pre + n_pre_rev)], by = c("o", "d"))
d[, `:=`(w_a = 1 / dx^2, w_bsym = n_pair / dx^2)]
# (b) directed: fixed point of c = sum w dx / sum w with w = n_pre / (dx (dx - c))
pp <- unique(d[, .(o, d, dx, n_pre)]); c0 <- 0
for (i in 1:200) { w <- pp$n_pre / (pp$dx * (pp$dx - c0)); c1 <- sum(w * pp$dx) / sum(w); if (abs(c1 - c0) < 1e-12) break; c0 <- c1 }
pp[, w_bdir := n_pre / (dx * (dx - c0))]; neg <- pp[w_bdir <= 0, .N]
d <- merge(d, pp[, .(o, d, w_bdir)], by = c("o", "d"))
run <- \(w, dd = d) feols(lodds ~ i(y, dx, ref = 2017) | o + d + dyad + y, dd, weights = w, vcov = ~o + d + dyad)
yitz <- \(wv, dd = d) { u <- unique(dd[, .(dyad, dx, w = wv)]); m <- weighted.mean(u$dx, u$w); om <- u$w * u$dx * (u$dx - m); om <- om / sum(om)
  data.table(mean_w_dx = m, min_omega = min(om), share_top1pct = sum(sort(om, decreasing = TRUE)[1:ceiling(.01 * nrow(u))]), share_top10pct = sum(sort(om, decreasing = TRUE)[1:ceiling(.1 * nrow(u))]), n_pairs = nrow(u)) }
specs <- list("(a) uniform over pairs: w = 1/dx^2" = d$w_a, "(b-sym) moves on undirected pairs: w = (n_od + n_do)/dx^2" = d$w_bsym)
res <- rbindlist(lapply(names(specs), \(k) es_tab(run(specs[[k]]))[, spec := k]))
# (b) directed, dropping the pairs that would need a negative weight (their dx lies between 0 and c; 1 pair with |dx| = 2e-6)
kb <- sprintf("(b) moves on directed pairs: w = n_od / (dx (dx - c)), %d pair(s) dropped", neg); dd <- d[w_bdir > 0]
res <- rbind(res, es_tab(run(dd$w_bdir, dd))[, spec := kb]); specs[[kb]] <- d$w_bdir
diag <- rbindlist(lapply(names(specs), \(k) { v <- specs[[k]]; data.table(spec = k, yitz(v[v > 0], d[v > 0])) }))
diag <- rbind(diag, data.table(spec = "unweighted (Moretti & Wilson)", yitz(rep(1, nrow(d)))), data.table(spec = "2016 origin returns (script 23)", yitz(d$w_o)))
fwrite(res, file.path(OUT, "c24_mw_target_weights.csv"))
sink(file.path(OUT, "c24_mw_target_weights.txt"))
cat("Yitzhaki weights omega_p ∝ w_p dx_p (dx_p - mean_w dx) implied by each weighting (over directed pairs):\n"); print(diag)
cat("\n|dx| across directed pairs: min", signif(min(abs(d$dx)), 3), " median", signif(median(abs(d$dx)), 3), " max", signif(max(abs(d$dx)), 3), "\n")
cat("(b) directed: fixed point c =", signif(c0, 4), "; pairs needing negative weight:", neg, "of", nrow(pp), "-> run without them\n\n")
print(dcast(res, y ~ spec, value.var = "b")); print(dcast(res, y ~ spec, value.var = "se")); sink()
g <- ggplot(res, aes(y, b, colour = spec)) + annotate("rect", xmin = 2019.5, xmax = 2022.5, ymin = -Inf, ymax = Inf, alpha = .06) + geom_hline(yintercept = 0, colour = "grey50") +
  geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey60") + geom_errorbar(aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se), width = .15, position = position_dodge(.4)) +
  geom_line(position = position_dodge(.4)) + geom_point(position = position_dodge(.4)) + scale_x_continuous(breaks = 2012:2022) +
  labs(x = "SOI file year (ref 2017)", y = expression(eta[t]), colour = NULL, title = "Log odds of moving o -> d vs staying, on 1[y = t] x (D_d - D_o): weights targeting the uniform-pair and the move-weighted average slope",
       subtitle = "Origin, destination, pair and year FE; 95% bands from three-way clustering (origin, destination, pair). Shaded: COVID files.") + theme_minimal(base_size = 11) + theme(legend.position = "bottom", legend.direction = "vertical")
ggsave(file.path(FIG, "c24_mw_target_weights.png"), g, width = 9, height = 6, dpi = 150); cat("done\n")
