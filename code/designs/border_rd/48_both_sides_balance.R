# Balance of the both-sides border instrument (user, 2026-11-17): tracts on both sides of the state line, distance signed by side.
#   Z = -distance / 10 mi on the low-tax side, +distance / 10 mi on the high-tax side (so Z rises from deep on the low side through
#   the line into the high side; on the low side it equals the z of 37), high = 1(high-tax side), Zh = Z x high.
#   (A) Z alone: x_i = b Z_i + e_i, no FE, density < 1,000 per sq mi within 50 mi, both sides vs the low side only (37's slide spec).
#   (B) Z, high and Z x high: x_i = b1 Z_i + b2 high_i + b3 Z_i high_i + e_i, without FE and with pair FE, over a grid of tract
#       density cutoffs (500 / 1,000 / 2,000 / 5,000 per sq mi) x distance windows (25 / 50 / 100 / 200 mi); per covariate the joint
#       Wald F of all three terms and of the two slopes (Z, Z x high) only.
#   Covariates: the first stage (2016 effective rate, med) and the 14 controls of the slide (37 without log population), each
#   divided by its SD over the low side, all pairs, within 50 mi (as 23 / 37). SE by county throughout. No rural-pair rule: the
#   density cutoff is the sample rule.
#   District coverage per grid cell: districts with >= 50% of their population (iv_tract_side, T = 30) in sample tracts (the rule
#   of nb_panels), as a share of the 13,856 F-33 districts with enrolment.
# Outputs (output/designs/border_rd/): c59_both_sides_balance_signed.csv (A), c59_both_sides_balance.csv (B, long),
#   c59_both_sides_balance_grid.csv (B, one row per cell), c59_both_sides_balance.txt, figures/c59_both_sides_balance_2000_50.png
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/border_rd"); invisible(out_dir("designs/border_rd/figures")); source("code/R/theme.R")
l <- readRDS(file.path(DATA, "built/geo/low_side_balance_tracts.rds"))[, side := "low"]
h <- readRDS(file.path(DATA, "built/geo/high_side_balance_tracts.rds"))[, side := "high"]
A <- rbind(l, h, fill = TRUE)[is.finite(ldens)][, `:=`(dens = exp(ldens), high = as.integer(side == "high"), Z = fifelse(side == "low", -dist_mi / 10, dist_mi / 10))][, Zh := Z * high]
v <- c(med = "effective tax rate", linc = "log median HH income", sh_agi100 = "share AGI >= $100k", sh_item = "itemiser share",
       age = "median age", hhsize = "household size", sh_u18 = "share under 18", sh_hh_kids = "share of HHs with children",
       sh_own = "owner share", sh_ba = "share BA+", sh_white = "share white", yrbuilt = "median year built",
       ldens = "log population density", ach = "district test scores", ses = "district SES")
ctrl <- setdiff(names(v), "med")
sdd <- l[dist_mi < 50 & is.finite(ldens)]; sds <- sapply(names(v), \(k) sd(sdd[[k]], na.rm = TRUE))
std <- function(x, k) x[is.finite(get(k))][, y := get(k) / sds[k]]
# ---- (A) signed Z alone ----
sa <- A[dens < 1000 & dist_mi < 50]
ra <- rbindlist(lapply(c("both sides", "low side only"), \(s) rbindlist(lapply(names(v), \(k) {
  x <- std(if (s == "both sides") sa else sa[high == 0], k); ct <- coeftable(feols(y ~ Z, x, cluster = ~cty))
  data.table(sample = s, var = k, b = ct["Z", 1], se = ct["Z", 2], p = ct["Z", 4], n = nrow(x)) }))))
fwrite(ra, file.path(OUT, "c59_both_sides_balance_signed.csv"))
# ---- (B) Z, high, Z x high over the grid ----
allt <- readRDS(file.path(DATA, "built/geo/iv_tract_side.rds"))[T == 30 & !is.na(leaid), .(pop_all = sum(pop, na.rm = TRUE)), by = leaid]
f33 <- unique(readRDS(file.path(DATA, "built/census_finances/district_finance.rds"))[enr > 0, leaid])
G <- CJ(dens = c(500, 1000, 2000, 5000), mx = c(25, 50, 100, 200)); tm <- c("Z", "high", "Zh"); res <- list(); cells <- list()
for (i in seq_len(nrow(G))) { d <- A[dens < G$dens[i] & dist_mi < G$mx[i]]
  for (fe in c("none", "pair")) for (k in names(v)) { x <- std(d, k)
    m <- feols(as.formula(paste0("y ~ Z + high + Zh", if (fe == "pair") " | pair" else "")), x, cluster = ~cty); ct <- coeftable(m)
    w3 <- wald(m, keep = "^Z$|^high$|^Zh$", print = FALSE); w2 <- wald(m, keep = "^Z$|^Zh$", print = FALSE)
    res[[length(res) + 1]] <- data.table(dens = G$dens[i], mx = G$mx[i], fe = fe, var = k, term = tm, b = ct[tm, 1], se = ct[tm, 2],
                                         F_all = w3$stat, p_all = w3$p, F_slopes = w2$stat, p_slopes = w2$p, n = nrow(x)) }
  cov <- merge(allt, d[!is.na(leaid), .(pop_in = sum(pop, na.rm = TRUE)), by = leaid], by = "leaid")[pop_in / pop_all >= .5, leaid]
  cells[[i]] <- data.table(dens = G$dens[i], mx = G$mx[i], tracts = nrow(d), low = d[high == 0, .N], high = d[high == 1, .N], pairs = uniqueN(d$pair),
                           districts = sum(cov %in% f33), share_f33 = sum(cov %in% f33) / length(f33)) }
res <- rbindlist(res); fwrite(res, file.path(OUT, "c59_both_sides_balance.csv"))
u <- unique(res[var %in% ctrl, .(dens, mx, fe, var, p_all, p_slopes)])
cells <- merge(rbindlist(cells), dcast(u[, .(sig_all = sum(p_all < .05), sig_slopes = sum(p_slopes < .05)), by = .(dens, mx, fe)], dens + mx ~ fe, value.var = c("sig_all", "sig_slopes")), by = c("dens", "mx"))
fwrite(cells, file.path(OUT, "c59_both_sides_balance_grid.csv"))
sink(file.path(OUT, "c59_both_sides_balance.txt"), split = TRUE)
cat("Balance of the both-sides border instrument. Z = signed distance / 10 mi (low side negative, high side positive), high = high-tax side.\n",
    "Covariates in SD units (SD over the low side, all pairs, within 50 mi); SE by county.\n\n")
cat(sprintf("(A) x = b Z, no FE, density < 1,000 per sq mi within 50 mi: both sides %d tracts (low %d, high %d), %d pairs\n", nrow(sa), sa[high == 0, .N], sa[high == 1, .N], uniqueN(sa$pair)))
print(dcast(ra[, .(var = v[var], sample, cell = sprintf("%+.3f [%+.3f, %+.3f]", b, b - 1.96 * se, b + 1.96 * se))], var ~ sample, value.var = "cell"), row.names = FALSE)
cat("\n(B) x = b1 Z + b2 high + b3 Z x high (+ pair FE): number of the", length(ctrl), "controls with joint p < .05 (all three terms; slopes Z and Z x high only);",
    "districts = F-33 districts with >= 50% of their population in the sample\n")
print(as.data.frame(cells[, .(dens, mx, tracts, pairs, districts, share_f33 = sprintf("%.1f%%", 100 * share_f33), sig_all_none, sig_all_pair, sig_slopes_none, sig_slopes_pair)]), row.names = FALSE)
for (cc in list(c(2000, 50), c(1000, 25), c(1000, 50))) {
  cat(sprintf("\n(B) density < %s, within %d mi, no FE: coefficients and joint F of all three terms\n", format(cc[1], big.mark = ","), cc[2]))
  w <- dcast(res[dens == cc[1] & mx == cc[2] & fe == "none"], var + F_all + p_all ~ term, value.var = "b")
  print(w[match(names(v), var)][, .(variable = v[var], Z = round(Z, 3), high = round(high, 3), Zh = round(Zh, 3), F_all = round(F_all, 1), p_all = round(p_all, 3))], row.names = FALSE) }
sink()
p <- res[dens == 2000 & mx == 50 & fe == "none"][, `:=`(lab = factor(v[var], rev(v)), fs = var == "med",
       term = factor(term, tm, c("Z (per 10 mi)", "High side", "Z x high side")))]
g <- ggplot(p, aes(b, lab)) + geom_vline(xintercept = 0, colour = "grey55", linewidth = .4) +
  geom_errorbar(aes(xmin = b - 1.96 * se, xmax = b + 1.96 * se, colour = fs), width = 0, linewidth = .45, orientation = "y") + geom_point(aes(colour = fs), size = 1.5) +
  facet_wrap(~ term, scales = "free_x") + scale_colour_manual(values = c(`TRUE` = "#B2182B", `FALSE` = "grey40"), guide = "none") +
  labs(x = "Coefficient (SD of covariate)", y = NULL, title = "Balance, both sides, density < 2,000 per sq mi within 50 mi: x = b1 Z + b2 high + b3 Z x high (no FE); 95% CI, SE by county") +
  theme_ptax(base_size = 9) + theme(panel.grid.major.y = element_blank(), plot.title = element_text(size = 8))
ggsave(file.path(OUT, "figures/c59_both_sides_balance_2000_50.png"), g, width = 7.5, height = 3.8, dpi = 200, bg = "white")
