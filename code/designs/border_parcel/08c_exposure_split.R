# Exposure split: boundary points cut at the median of the SALT ratio r_b = (after-deduction gap, 2018 law) / (after-deduction
# gap, 2017 law) from 08 (all points with a positive 2017-law gap; no floor), then the density-weighted mean change of each
# outcome's discontinuity relative to 2017, by group and year, and the difference between the groups (more minus less
# exposed). Outcome discontinuities: point x year fits of 03 (all parcels, fixed bandwidth), PTDELTA CSV (pt, year, outcome,
# delta, n_eff_min, w_dens). SE of the group difference: across points, clustered by state pair.
suppressPackageStartupMessages({library(data.table); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/border_parcel")
d <- fread(file.path(DATA, "built/corelogic/border_units/treat17/pt_delta_eff.csv"), na.strings = c("NULL", "NA", ""))
R <- fread(file.path(OUT, "p08_salt_treatment_points.csv"))[d_net17 > 0][, ratio := d_net18 / d_net17]
R[, grp := fifelse(ratio > median(ratio), "more exposed (ratio above median)", "less exposed (ratio below median)")]
d <- merge(d, R[, .(pt, grp, ratio, pair)], by = "pt")
d[, ref := delta[year == 2017], by = .(pt, outcome)][, ch := delta - ref]
d <- d[is.finite(ch) & n_eff_min >= 10]
g <- d[, .(points = .N, mean_ch = weighted.mean(ch, w_dens)), by = .(outcome, grp, year)]
# difference more - less with pair-clustered SE: regress ch on group dummy per outcome-year
df <- d[, { m <- lm(ch ~ I(grp == "more exposed (ratio above median)"), weights = w_dens)
  X <- model.matrix(m); e <- resid(m); W <- w_dens; B <- solve(crossprod(X, X * W))
  S <- Reduce(`+`, lapply(split(seq_along(e), pair), function(i) { u <- crossprod(X[i, , drop = FALSE], W[i] * e[i]); u %*% t(u) }))
  V <- B %*% S %*% B; .(diff = coef(m)[2], se = sqrt(V[2, 2]), n = .N, pairs = uniqueN(pair)) }, by = .(outcome, year)][order(outcome, year)]
fwrite(g, file.path(OUT, "p08c_exposure_split_groups.csv")); fwrite(df, file.path(OUT, "p08c_exposure_split_diff.csv"))
cat("points per group:", R[, .N, by = grp][, paste(grp, N, collapse = " | ")], "| median ratio", round(median(R$ratio), 3), "\n")
print(dcast(g, outcome + year ~ grp, value.var = "mean_ch")[, lapply(.SD, function(z) if (is.numeric(z)) round(z, 3) else z)])
print(df[, lapply(.SD, function(z) if (is.numeric(z)) round(z, 3) else z)])
lab <- c(eff_rate = "effective rate gap (pp)", log_eff = "log effective rate gap")
p1 <- ggplot(g[, panel := lab[outcome]], aes(year, mean_ch, colour = grp)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey60") +
  geom_line() + geom_point(size = 1.3) + facet_wrap(~panel, scales = "free_y") + theme_ptax(9) + scale_colour_manual(values = c("#2166ac", "#b2182b")) +
  labs(x = NULL, y = "change in the cross-border gap since 2017", colour = NULL, title = "Cross-border gap by SALT exposure: points split at the median of the TCJA gap ratio",
       subtitle = "pointwise local fits, all parcels, density-weighted; exposure = after-deduction gap under 2018 law / under 2017 law") + guides(colour = guide_legend(nrow = 1))
p2 <- ggplot(df[, panel := lab[outcome]], aes(year, diff)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey60") +
  geom_pointrange(aes(ymin = diff - 1.96 * se, ymax = diff + 1.96 * se), colour = "#b2182b", size = 0.3) + facet_wrap(~panel, scales = "free_y") + theme_ptax(9) +
  labs(x = NULL, y = "more minus less exposed", title = "Difference between exposure groups in the change of the gap since 2017", subtitle = "95% CI, SE clustered by state pair")
ggsave(file.path(OUT, "p08c_exposure_split_groups.png"), p1, width = 8, height = 4, dpi = 150)
ggsave(file.path(OUT, "p08c_exposure_split_diff.png"), p2, width = 8, height = 4, dpi = 150)
