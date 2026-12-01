# Diop & Green's SALT (TY2017 itemised state income tax deductions / AGI) against the post-itemisation rate of 12 (2026-11-09):
# (a) the 2017 level, (b) the 2018 - 2017 change. State scatter, point size = returns, NY CA FL TX highlighted, OLS line and correlation.
# Inputs: output/designs/acs_itemizer/12_rates_states.csv (12), data/built/exposure/soi_state_salt_panel.csv. Output: figures/13_salt_vs_rates.png
suppressPackageStartupMessages({library(data.table); library(ggplot2); library(ggrepel)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures")
W <- fread(file.path(OUT, "12_rates_states.csv"))[, .(fips, st, LEVEL, DIFF, returns = returns_2017)]
W <- merge(W, fread(file.path(DATA, "built/exposure/soi_state_salt_panel.csv"))[ty == 2017, .(fips, salt = 100 * salt_inc / agi)], by = "fips")
W[, big4 := st %in% c("NY", "CA", "FL", "TX")]
L <- melt(W, id.vars = c("st", "salt", "returns", "big4"), measure.vars = c("LEVEL", "DIFF"), variable.name = "panel", value.name = "y")
L[, panel := factor(panel, c("LEVEL", "DIFF"), c("(a) 2017 post-itemisation state income tax rate (% of AGI)", "(b) change 2018 − 2017 in the post-itemisation rate (pp of AGI)"))]
cc <- L[, .(lab = sprintf("corr %.2f (returns-weighted %.2f); slope %.2f", cor(salt, y), cov.wt(cbind(salt, y), returns, cor = TRUE)$cor[1, 2], coef(lm(y ~ salt, weights = returns))[2])), by = panel]
cat(paste(cc$panel, cc$lab, sep = ": "), sep = "\n")
p <- ggplot(L, aes(salt, y)) + geom_smooth(method = "lm", formula = y ~ x, mapping = aes(weight = returns), se = FALSE, colour = "grey40", linewidth = .6) +
  geom_point(aes(size = returns, colour = big4), alpha = .8) + geom_text_repel(aes(label = st, colour = big4), size = 2.8, show.legend = FALSE, max.overlaps = 60) +
  geom_text(data = cc, aes(x = -Inf, y = Inf, label = lab), hjust = -0.05, vjust = 1.5, size = 3, inherit.aes = FALSE) +
  facet_wrap(~panel, ncol = 1, scales = "free_y") + scale_colour_manual(values = c("grey35", unname(COL_SIDE["high"])), guide = "none") + scale_size_area(max_size = 9, guide = "none") +
  labs(x = "Diop & Green SALT: itemised state and local income tax deductions / AGI, TY2017 (%)", y = NULL, title = "Their SALT variable against the post-itemisation state income tax rate (12)", subtitle = "50 states, point size = returns; line = returns-weighted OLS; NY CA FL TX in red") + theme_ptax()
ggsave(file.path(FIG, "13_salt_vs_rates.png"), p, width = 8, height = 9, dpi = 150)
