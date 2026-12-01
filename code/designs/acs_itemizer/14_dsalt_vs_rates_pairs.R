# Binscatters over the 2,450 ordered state pairs (2026-11-09): Diop & Green's dSALT (TY2017, origin - destination) against
# (a) the difference in 2017 post-itemisation state income tax rates and (b) the difference in their 2018 - 2017 change (12).
# 25 equal-count bins of dSALT, bin means; OLS line on the pairs and correlations; pairs touching NY CA FL TX shown as faint points.
# Inputs: data/built/soi/dg_dyad_panel_soi.csv (06), output/designs/acs_itemizer/12_rates_states.csv (12). Output: figures/14_dsalt_vs_rates_pairs.png
suppressPackageStartupMessages({library(data.table); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures"); B4 <- c(36, 6, 12, 48)
D <- unique(fread(file.path(DATA, "built/soi/dg_dyad_panel_soi.csv"))[, .(o, d, dsalt = 100 * dsalt17)])
W <- fread(file.path(OUT, "12_rates_states.csv"))[, .(fips, LEVEL, DIFF)]
D <- merge(D, W[, .(o = fips, L_o = LEVEL, D_o = DIFF)], by = "o"); D <- merge(D, W[, .(d = fips, L_d = LEVEL, D_d = DIFF)], by = "d")
D[, `:=`(level = L_o - L_d, diff = D_o - D_d, big4 = o %in% B4 | d %in% B4)]
L <- melt(D, id.vars = c("o", "d", "dsalt", "big4"), measure.vars = c("level", "diff"), variable.name = "panel", value.name = "y")
L[, panel := factor(panel, c("level", "diff"), c("(a) difference in 2017 post-itemisation rates, origin − destination (pp)", "(b) difference in the 2018 − 2017 change, origin − destination (pp)"))]
L[, bin := cut(dsalt, quantile(dsalt, 0:25 / 25), include.lowest = TRUE, labels = FALSE), by = panel]
B <- L[, .(x = mean(dsalt), y = mean(y), n = .N), by = .(panel, bin)]
cc <- L[, .(lab = sprintf("corr %.2f; slope %.2f; without pairs touching NY CA FL TX: corr %.2f, slope %.2f", cor(dsalt, y), coef(lm(y ~ dsalt))[2], cor(dsalt[!big4], y[!big4]), coef(lm(y[!big4] ~ dsalt[!big4]))[2])), by = panel]
cat(paste(cc$panel, cc$lab, sep = ": "), sep = "\n")
p <- ggplot() + geom_point(data = L[big4 == TRUE], aes(dsalt, y), colour = COL_SIDE["high"], alpha = .15, size = .7) + geom_smooth(data = L, aes(dsalt, y), method = "lm", formula = y ~ x, se = FALSE, colour = "grey40", linewidth = .6) +
  geom_point(data = B, aes(x, y), size = 2.2, colour = COL_SIDE["low"]) + geom_text(data = cc, aes(x = -Inf, y = Inf, label = lab), hjust = -0.03, vjust = 1.5, size = 3) +
  facet_wrap(~panel, ncol = 1, scales = "free_y") + labs(x = "Diop & Green dSALT, origin − destination, TY2017 (pp of AGI)", y = NULL, title = "State pairs: their dSALT against the post-itemisation rate differences (12)", subtitle = "blue = means of 25 equal-count bins of dSALT (98 pairs each); grey line = OLS on all 2,450 pairs; red = pairs touching NY CA FL TX") + theme_ptax()
ggsave(file.path(FIG, "14_dsalt_vs_rates_pairs.png"), p, width = 8, height = 9, dpi = 150)
