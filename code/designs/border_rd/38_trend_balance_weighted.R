# Weighted and pooled variants of the trend balance of 37 (same tract tables, SD units and rate gaps: tb_build.R).
#  1. Weights. (a) the RD of the change at the line with tract weights = 2017 ACS population or 2016 residential parcels
#     (rdrobust weights; pair demeaning with the same weights); (b) the across-pair regressions of the side gap on the rate
#     gap with pair weights = the pair's population / parcels within h (both sides); (c) the pair x year panel of the side
#     gap in levels with the same pair weights. Alongside: which pairs carry the weight.
#  2. Pooled design without pair structure: every tract within 30 mi (own-state assignment) gets D_i = its own side's mean
#     2017-19 rate within h minus the other side's (the pair's rate gap with the tract's sign; > 0 on the high-rate side).
#     Each change (SD units) on D with a linear distance control interacted with side (as a local-linear RD), within h = 15
#     and 30; FE: none / own state / pair / pair + side dummy (the last added: with it D is identified only by how the side
#     gap scales with the rate gap); weights none / population / parcels; SE clustered by pair, county as a check.
# Periods as in 37: 2013 level, pre = 2013 -> 2017 (ACS release 2013 -> 2018), post = 2017 -> 2022 (ACS 2018 -> 2023).
# Outputs c50_*.
source("code/designs/border_rd/tb_build.R")
PP <- c("level", "pre", "post"); WT <- c(none = "unweighted", pop = "population", parc = "parcels")
# ---- 1a. weighted RD
rdw <- function(z, k, h, w) { x <- z[abs(sd_mi) <= h & is.finite(get(k))]; if (w != "none") x <- x[is.finite(get(w)) & get(w) > 0]; if (nrow(x) < 200) return(NULL)
  wt <- if (w == "none") rep(1, nrow(x)) else x[[w]]; x[, yv := get(k) - weighted.mean(get(k), wt[.I]), by = pair]
  r <- tryCatch(rdrobust(x$yv, x$sd_mi, c = 0, h = h, cluster = x$cty, vce = "hc1", weights = wt), error = \(e) NULL); if (is.null(r)) return(NULL)
  data.table(var = k, h = h, weight = w, est = r$coef[1], se = r$se[1], lo = r$ci[3, 1], hi = r$ci[3, 2], p = r$pv[3], n_eff = sum(r$N_h)) }
RD <- list(); for (pp in PP) for (nm in names(samples)) for (hh in HS) for (w in names(WT)) RD[[length(RD) + 1]] <- rbindlist(lapply(names(V), \(k) rdw(Z[[pp]][[nm]], k, hh, w)))[, `:=`(period = pp, sample = nm)]
RD <- rbindlist(RD); RD[, p_holm := p.adjust(p, "holm"), by = .(period, sample, h, weight)][, label := V[var]]; setcolorder(RD, c("sample", "period", "h", "weight", "var", "label"))
fwrite(RD, file.path(OUT, "c50_weighted_rd.csv"))
# ---- 1b. across pairs with pair weights (population / parcels within h, both sides)
pw <- function(z, h) z[abs(sd_mi) <= h, .(wpop = sum(pop, na.rm = TRUE), wparc = sum(parc, na.rm = TRUE)), by = pair]
pregw <- function(gp, k, w) { x <- gp[is.finite(get(k)) & get(w) > 0]; if (nrow(x) < 10) return(NULL)
  m <- feols(as.formula(paste(k, "~ rategap")), x, weights = as.formula(paste0("~", w)), vcov = "hetero"); ct <- coeftable(m)
  data.table(var = k, weight = w, slope_pp = ct[2, 1], se = ct[2, 2], p = ct[2, 4], slope_per_sd = ct[2, 1] * sd(x$rategap), cor = cov.wt(x[, .(get(k), rategap)], x[[w]], cor = TRUE)$cor[1, 2],
             mean_gap = weighted.mean(x[[k]], x[[w]]), n_pairs = nrow(x)) }
PR <- list(); PWT <- list()
for (pp in PP) for (nm in names(samples)) for (hh in HS) { gp <- merge(pgap(Z[[pp]][[nm]], hh), pw(samples[[nm]], hh), by = "pair")
  if (pp == "level") PWT[[length(PWT) + 1]] <- gp[, .(sample = nm, h = hh, pair, n, wpop, wparc, sh_n = n / sum(n), sh_pop = wpop / sum(wpop), sh_parc = wparc / sum(wparc))]
  for (w in c("wpop", "wparc")) PR[[length(PR) + 1]] <- rbindlist(lapply(names(V), \(k) pregw(gp, k, w)))[, `:=`(period = pp, sample = nm, h = hh)] }
PR <- rbindlist(PR); PR[, p_holm := p.adjust(p, "holm"), by = .(period, sample, h, weight)][, label := V[var]]; setcolorder(PR, c("sample", "period", "h", "weight", "var", "label"))
PWT <- rbindlist(PWT); fwrite(PR, file.path(OUT, "c50_weighted_pairs.csv")); fwrite(PWT, file.path(OUT, "c50_pair_weights.csv"))
# ---- 1c. pair x year panel with pair weights
PY <- list(pre = list(acs = 2013:PRE_ACS, cl = 2013:2017, dist = 2013:2017), post = list(acs = 2018:2023, cl = 2017:2022, dist = 2017:2022))
PS <- list()
for (pp in names(PY)) for (nm in names(samples)) for (hh in HS) { x <- samples[[nm]][abs(sd_mi) <= hh]; rg <- merge(pgap(Z$level[[nm]], hh)[, .(pair, rategap)], pw(x, hh), by = "pair")
  for (src in names(PY[[pp]])) { yrs <- PY[[pp]][[src]]; vars <- names(V)[SRC == src]; key <- keys[src]
    L <- merge(x[, unique(c("tract", "pair", "high", key)), with = FALSE], tabs[[src]][y %in% yrs], by = key, allow.cartesian = TRUE)
    for (k in vars) { si <- scale_info[period == "level" & var == k]; set(L, NULL, k, pmin(pmax(L[[k]], si$p01), si$p99) / si$sd) }
    gpt <- L[, c(.(n_hi = sum(high == 1), n_lo = sum(high == 0)), lapply(.SD, \(v) mean(v[high == 1], na.rm = TRUE) - mean(v[high == 0], na.rm = TRUE))), by = .(pair, y), .SDcols = vars]
    gpt <- merge(gpt[n_hi >= MINSIDE & n_lo >= MINSIDE], rg, by = "pair")[, t := y - yrs[1]]
    for (k in vars) for (w in c("wpop", "wparc")) { xx <- gpt[is.finite(get(k)) & get(w) > 0]; if (uniqueN(xx$pair) < 10) next
      m1 <- feols(as.formula(paste(k, "~ t:rategap | pair + y")), xx, weights = as.formula(paste0("~", w)), cluster = ~pair); m0 <- feols(as.formula(paste(k, "~ t | pair")), xx, weights = as.formula(paste0("~", w)), cluster = ~pair)
      PS[[length(PS) + 1]] <- data.table(sample = nm, period = pp, h = hh, weight = w, var = k, label = V[k], n_pairs = uniqueN(xx$pair), drift = coef(m0)[1], drift_se = se(m0)[1], drift_p = pvalue(m0)[1],
                                         slope_pp = coef(m1)[1], slope_se = se(m1)[1], slope_p = pvalue(m1)[1]) } } }
PS <- rbindlist(PS); PS[, slope_holm := p.adjust(slope_p, "holm"), by = .(sample, period, h, weight)]; fwrite(PS, file.path(OUT, "c50_weighted_panel.csv"))
# ---- 2. pooled design: D_i = own side's mean rate within h minus the other side's
s[, st := substr(tract, 1, 2)]
PO <- list(); DD <- list()
for (hh in HS) { rg <- pgap(Z$level[[1]], hh)[, .(pair, rategap)]
  for (pp in PP) { z <- merge(Z[[pp]][[1]][abs(sd_mi) <= hh], rg, by = "pair"); z[, `:=`(D = (2 * high - 1) * rategap, st = substr(tract, 1, 2))]
    if (pp == "level") DD[[length(DD) + 1]] <- z[, .(h = hh, n = .N, n_pairs = uniqueN(pair), mean_D = mean(D), sd_D = sd(D), mean_absD = mean(abs(D)), sh_absD_gt_05 = mean(abs(D) > .5), sh_absD_gt_1 = mean(abs(D) > 1), sh_high = mean(high))]
    for (k in names(V)) for (fe in c("none", "state", "pair", "pair+side")) for (w in names(WT)) {
      x <- z[is.finite(get(k))]; if (w != "none") x <- x[is.finite(get(w)) & get(w) > 0]
      f <- sprintf("%s ~ D + sd_mi + sd_mi:high%s%s", k, ifelse(fe == "pair+side", " + high", ""), switch(fe, none = "", state = " | st", pair = " | pair", `pair+side` = " | pair"))
      m <- tryCatch(feols(as.formula(f), x, weights = if (w == "none") NULL else as.formula(paste0("~", w)), cluster = ~pair), error = \(e) NULL); if (is.null(m)) next
      ct <- coeftable(m); cc <- coeftable(m, cluster = ~cty)
      PO[[length(PO) + 1]] <- data.table(period = pp, h = hh, fe = fe, weight = w, var = k, label = V[k], slope_pp = ct["D", 1], se_pair = ct["D", 2], p_pair = ct["D", 4], se_cty = cc["D", 2], p_cty = cc["D", 4], n = nobs(m), n_pairs = uniqueN(x$pair)) } } }
PO <- rbindlist(PO); PO[, `:=`(p_holm_pair = p.adjust(p_pair, "holm"), p_holm_cty = p.adjust(p_cty, "holm")), by = .(period, h, fe, weight)]
DD <- rbindlist(DD); fwrite(PO, file.path(OUT, "c50_pooled.csv")); fwrite(DD, file.path(OUT, "c50_pooled_D.csv"))
# ---- text
star <- function(p, ph) ifelse(ph < .05, "**", ifelse(p < .05, "*", ""))
sink(file.path(OUT, "c50_trend_balance_weighted.txt"), split = TRUE)
cat(sprintf("Weighted and pooled variants of the trend balance (37). Side assignment: %s; main sample %d tracts within %d mi, %d pairs. SD units of the change as in c49.\n", ASSIGN, nrow(s), MX, uniqueN(s$pair)))
cat("\n== 1a. RD at the line by tract weight: rejections at 5% / Holm of 16, median |est|\n")
print(as.data.frame(RD[, .(p05 = sum(p < .05), holm05 = sum(p_holm < .05), median_abs = round(median(abs(est)), 3)), by = .(sample, period, h, weight)][order(sample, period, h, weight)]), row.names = FALSE)
for (nm in names(samples)) for (hh in HS) { cat(sprintf("\n-- %s, h = %d: estimate (SE) [p]; columns period | weight\n", nm, hh))
  x <- RD[sample == nm & h == hh][, cell := sprintf("%+.3f (%.3f) [%.2f]%s", est, se, p, star(p, p_holm))][, col := paste(period, weight)]
  print(as.data.frame(dcast(x, label ~ col, value.var = "cell")[match(V, label)]), row.names = FALSE) }
cat("\n== 1b. across pairs with pair weights (population / parcels within h): rejections at 5% / Holm of 16, median |slope|\n")
print(as.data.frame(PR[, .(p05 = sum(p < .05), holm05 = sum(p_holm < .05), median_abs = round(median(abs(slope_pp)), 3), n_pairs = median(n_pairs)), by = .(sample, period, h, weight)][order(sample, period, h, weight)]), row.names = FALSE)
for (nm in names(samples)) for (hh in HS) { cat(sprintf("\n-- %s, h = %d: slope per pp (SE) [p] | corr; mean gap\n", nm, hh))
  x <- PR[sample == nm & h == hh][, cell := sprintf("%+.3f (%.3f) [%.2f]%s | %+.2f; %+.2f", slope_pp, se, p, star(p, p_holm), cor, mean_gap)][, col := paste(period, weight)]
  print(as.data.frame(dcast(x, label ~ col, value.var = "cell")[match(V, label)]), row.names = FALSE) }
cat("\n== pairs carrying the weight (share of tracts / population / parcels within h), top 5 by population\n")
for (nm in names(samples)) for (hh in HS) { cat(sprintf("-- %s, h = %d\n", nm, hh)); print(as.data.frame(PWT[sample == nm & h == hh][order(-sh_pop)][1:5, .(pair, n, sh_n = round(sh_n, 3), sh_pop = round(sh_pop, 3), sh_parc = round(sh_parc, 3))]), row.names = FALSE) }
cat("\n== 1c. pair x year panel with pair weights: slope of the gap on (year - base) x rate gap | pair + year, SE by pair\n")
print(as.data.frame(PS[, .(slope_p05 = sum(slope_p < .05), slope_holm05 = sum(slope_holm < .05), median_abs = round(median(abs(slope_pp)), 4)), by = .(sample, period, h, weight)][order(sample, period, h, weight)]), row.names = FALSE)
x <- PS[sample == "all borders"][, cell := sprintf("%+.4f (%.4f) [%.2f]%s", slope_pp, slope_se, slope_p, star(slope_p, slope_holm))][, col := paste(period, h, weight)]
print(as.data.frame(dcast(x, label ~ col, value.var = "cell")[match(V, label)]), row.names = FALSE)
cat("\n== 2. pooled design: D = own side's mean 2017-19 rate within h minus the other side's (pp). Distribution over tracts:\n"); print(as.data.frame(DD), row.names = FALSE)
cat("\nSlope per pp of D: rejections at 5% / Holm of 16 (SE by pair; county in brackets), median |slope|\n")
print(as.data.frame(PO[, .(p05 = sprintf("%d [%d]", sum(p_pair < .05), sum(p_cty < .05)), holm05 = sprintf("%d [%d]", sum(p_holm_pair < .05), sum(p_holm_cty < .05)), median_abs = round(median(abs(slope_pp)), 3)), by = .(period, h, fe, weight)][order(period, h, fe, weight)]), row.names = FALSE)
for (hh in HS) for (pp in PP) { cat(sprintf("\n-- %s, h = %d: slope per pp of D (SE by pair) [p]; columns FE | weight\n", pp, hh))
  x <- PO[period == pp & h == hh][, cell := sprintf("%+.3f (%.3f) [%.2f]%s", slope_pp, se_pair, p_pair, star(p_pair, p_holm_pair))][, col := paste(fe, weight)]
  print(as.data.frame(dcast(x, label ~ col, value.var = "cell")[match(V, label)]), row.names = FALSE) }
sink()
# ---- figure: pooled slopes on D, pre and post, by FE and weight, h = 15
PO[, `:=`(label = factor(label, rev(V)), fe = factor(fe, c("none", "state", "pair", "pair+side"), c("no FE", "state FE", "pair FE", "pair FE + side")), weight = factor(WT[weight], WT), period = factor(PLAB[period], PLAB))]
g <- ggplot(PO[h == 15 & period != PLAB["level"]], aes(slope_pp, label, colour = period, shape = weight, alpha = weight)) + geom_vline(xintercept = 0, colour = "grey50") +
  geom_pointrange(aes(xmin = slope_pp - 1.96 * se_pair, xmax = slope_pp + 1.96 * se_pair), position = position_dodge(width = .75), size = .18, linewidth = .3) +
  facet_grid(. ~ fe) + scale_colour_manual(NULL, values = c("#2166ac", "#b2182b")) + scale_shape_manual(NULL, values = c(16, 17, 1)) + scale_alpha_manual(NULL, values = c(1, .7, .5)) +
  labs(x = "slope of the change on D (SD of the change per pp of signed rate difference), h = 15 mi; 95% CI, SE by pair", y = NULL,
       title = "Pooled design: covariate changes on the signed rate difference a tract faces across its border",
       subtitle = "linear distance control interacted with side; D > 0 on the higher-rate side; own-state assignment, tracts within 15 mi") + theme_ptax(8)
ggsave(file.path(OUT, "figures/c50_pooled.png"), g, width = 12, height = 6.5, dpi = 150)
