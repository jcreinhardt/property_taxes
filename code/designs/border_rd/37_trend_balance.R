# Balance in pre-2017 TRENDS at state borders (the level balance is in 03 / c15). If the sorting across a border is an
# equilibrium settled before 2017, the two sides should be on the same demographic and housing trajectories before the
# cap, and the side gap in trends should not scale with the pair's rate gap. Three checks on the change of each covariate,
# in SD units of the change across the border tracts within 30 mi (winsorised at the 1st / 99th percentile):
#  (a) RD of the change at the line: rdrobust, local linear, triangular kernel, fixed h = 15 and 30 mi, outcome demeaned by
#      border pair within the window, SE clustered by county; Holm across the covariates; the 2013 level RD alongside;
#  (b) across pairs: the side gap in the change (high-rate minus low-rate side mean within h) on the pair's rate gap in pp
#      (tract medians of the 2017-19 effective rate, high minus low side mean within h), tract-weighted and with equal pair
#      weights; slope per pp and per SD of the rate gap, correlation, mean gap;
#  (c) pair x year panel of the side gap in levels (SD units of the level in the base year): gap_pt on (year - base) x rate
#      gap with pair and year FE (does the gap drift faster where the rate gap is larger), and on (year - base) with pair FE
#      only (does it drift on average), SE clustered by pair.
# Periods: pre = 2013 -> 2017 (CoreLogic tax years, F-33 fiscal years) and ACS release 2013 -> 2018 (windows 2009-13 vs
# 2014-18, non-overlapping; "pre17" = release 2013 -> 2017 as a check); post = 2017 -> 2022 (ACS 2018 -> 2023), which is the
# design's own window, for comparison only. Sides: own-state nearest-line assignment (build/geo/07; ASSIGN=nearest gives
# build/geo/06's nearest-pair assignment, suffix _nearest); the density-selected sample of 29 (tracts < 1,000 per sq mi
# within 50 mi, c41_sample_competition.csv) is run through (a) and (b) with the same SD units. Positive = the higher-rate
# side trends up more. Outputs c49_*.
source("code/designs/border_rd/tb_build.R")   # data, SD units, pgap()
# ---- (a) RD of the change at the line
rd <- function(z, k, h) { x <- z[abs(sd_mi) <= h & is.finite(get(k))]; if (nrow(x) < 200) return(NULL)
  yv <- x[[k]] - ave(x[[k]], x$pair); r <- tryCatch(rdrobust(yv, x$sd_mi, c = 0, h = h, cluster = x$cty, vce = "hc1"), error = \(e) NULL); if (is.null(r)) return(NULL)
  data.table(var = k, h = h, est = r$coef[1], se = r$se[1], lo = r$ci[3, 1], hi = r$ci[3, 2], p = r$pv[3], n_eff = sum(r$N_h), n_pairs = uniqueN(x$pair)) }
RD <- list(); for (pp in names(PER)) for (nm in names(samples)) for (hh in HS) RD[[length(RD) + 1]] <- rbindlist(lapply(intersect(names(V), names(Z[[pp]][[nm]])), \(k) rd(Z[[pp]][[nm]], k, hh)))[, `:=`(period = pp, sample = nm)]
RD <- rbindlist(RD)
RD[, p_holm := p.adjust(p, "holm"), by = .(period, sample, h)][, label := V[var]]
setcolorder(RD, c("sample", "period", "h", "var", "label")); fwrite(RD, file.path(OUT, sprintf("c49_trend_balance_rd%s.csv", SFX)))
# ---- (b) across pairs: side gap in the change on the rate gap
preg <- function(gp, k) { x <- gp[is.finite(get(k))]; if (nrow(x) < 10) return(NULL)
  rbindlist(lapply(c("tracts", "equal"), \(w) { m <- feols(as.formula(paste(k, "~ rategap")), x, weights = if (w == "tracts") ~n else NULL, vcov = "hetero"); ct <- coeftable(m)
    cw <- if (w == "tracts") cov.wt(x[, .(get(k), rategap)], x$n, cor = TRUE)$cor[1, 2] else cor(x[[k]], x$rategap)
    data.table(var = k, weight = w, slope_pp = ct[2, 1], se = ct[2, 2], p = ct[2, 4], slope_per_sd = ct[2, 1] * sd(x$rategap), cor = cw,
               mean_gap = if (w == "tracts") weighted.mean(x[[k]], x$n) else mean(x[[k]]), mean_gap_se = if (w == "tracts") sqrt(sum((x$n / sum(x$n))^2 * (x[[k]] - weighted.mean(x[[k]], x$n))^2)) else sd(x[[k]]) / sqrt(nrow(x)),
               n_pairs = nrow(x), sd_rategap = sd(x$rategap)) })) }
GAPS <- list(); PR <- list()
for (pp in names(PER)) for (nm in names(samples)) for (hh in HS) { gp <- pgap(Z[[pp]][[nm]], hh); GAPS[[length(GAPS) + 1]] <- copy(gp)[, `:=`(period = pp, sample = nm, h = hh)]
  PR[[length(PR) + 1]] <- rbindlist(lapply(intersect(names(V), names(gp)), \(k) preg(gp, k)))[, `:=`(period = pp, sample = nm, h = hh)] }
GAPS <- rbindlist(GAPS, fill = TRUE); PR <- rbindlist(PR); PR[, p_holm := p.adjust(p, "holm"), by = .(period, sample, h, weight)][, label := V[var]]
setcolorder(PR, c("sample", "period", "h", "weight", "var", "label")); setcolorder(GAPS, c("sample", "period", "h", "pair"))
fwrite(PR, file.path(OUT, sprintf("c49_trend_balance_pairs%s.csv", SFX))); fwrite(GAPS[, lapply(.SD, \(v) if (is.numeric(v)) round(v, 4) else v)], file.path(OUT, sprintf("c49_trend_balance_pair_gaps%s.csv", SFX)))
# ---- (c) pair x year panel of the side gap in levels, SD units of the base-year level over the main sample within 30 mi
PY <- list(pre = list(acs = 2013:PRE_ACS, cl = 2013:2017, dist = 2013:2017), post = list(acs = 2018:2023, cl = 2017:2022, dist = 2017:2022))
PAN <- list(); PS <- list()
for (pp in names(PY)) for (nm in names(samples)) for (hh in HS) { x <- samples[[nm]][abs(sd_mi) <= hh]; rg <- pgap(Z$level[[nm]], hh)[, .(pair, rategap, n)]
  for (src in names(PY[[pp]])) { yrs <- PY[[pp]][[src]]; vars <- names(V)[SRC == src]; key <- keys[src]
    L <- merge(x[, unique(c("tract", "pair", "high", key)), with = FALSE], tabs[[src]][y %in% yrs], by = key, allow.cartesian = TRUE)
    for (k in vars) { si <- scale_info[period == "level" & var == k]; set(L, NULL, k, pmin(pmax(L[[k]], si$p01), si$p99) / si$sd) }
    gpt <- L[, c(.(n_hi = sum(high == 1), n_lo = sum(high == 0)), lapply(.SD, \(v) mean(v[high == 1], na.rm = TRUE) - mean(v[high == 0], na.rm = TRUE))), by = .(pair, y), .SDcols = vars]
    gpt <- merge(gpt[n_hi >= MINSIDE & n_lo >= MINSIDE], rg, by = "pair")[, t := y - yrs[1]]
    for (k in vars) { xx <- gpt[is.finite(get(k))]; if (uniqueN(xx$pair) < 10) next
      m1 <- feols(as.formula(paste(k, "~ t:rategap | pair + y")), xx, cluster = ~pair); m0 <- feols(as.formula(paste(k, "~ t | pair")), xx, cluster = ~pair)
      m1w <- feols(as.formula(paste(k, "~ t:rategap | pair + y")), xx, weights = ~n, cluster = ~pair); m0w <- feols(as.formula(paste(k, "~ t | pair")), xx, weights = ~n, cluster = ~pair)
      PS[[length(PS) + 1]] <- data.table(sample = nm, period = pp, h = hh, var = k, label = V[k], years = paste(range(yrs), collapse = "-"), n_pairs = uniqueN(xx$pair), n_obs = nrow(xx),
        drift = coef(m0)[1], drift_se = se(m0)[1], drift_p = pvalue(m0)[1], slope_pp = coef(m1)[1], slope_se = se(m1)[1], slope_p = pvalue(m1)[1], slope_per_sd = coef(m1)[1] * sd(rg$rategap),
        drift_w = coef(m0w)[1], drift_w_se = se(m0w)[1], slope_w_pp = coef(m1w)[1], slope_w_se = se(m1w)[1], slope_w_p = pvalue(m1w)[1]) }
    PAN[[length(PAN) + 1]] <- melt(gpt, id.vars = c("pair", "y", "t", "rategap", "n", "n_hi", "n_lo"), measure.vars = vars, variable.name = "var", value.name = "gap")[, `:=`(sample = nm, period = pp, h = hh)] } }
PS <- rbindlist(PS); PS[, `:=`(drift_holm = p.adjust(drift_p, "holm"), slope_holm = p.adjust(slope_p, "holm")), by = .(sample, period, h)]
PAN <- rbindlist(PAN); fwrite(PS, file.path(OUT, sprintf("c49_trend_balance_panel%s.csv", SFX)))   # the pair-year gaps themselves (PAN) are not written: 4 MB
# ---- summary text
sink(file.path(OUT, sprintf("c49_trend_balance%s.txt", SFX)), split = TRUE)
cat(sprintf("Balance in trends at state borders. Side assignment: %s. Main sample: %d tracts within %d mi (%d pairs); density-selected: %d tracts (%d pairs).\n", ASSIGN, nrow(s), MX, uniqueN(s$pair), nrow(ds), uniqueN(ds$pair)))
cat(sprintf("Units: SD of the (winsorised 1/99) change across main-sample tracts within %d mi. Positive = the higher-rate side trends up more.\n", MX))
cat("\nSD of each change (the unit), main sample:\n"); print(as.data.frame(dcast(scale_info[, .(label = V[var], period, sd = round(sd, 3))], label ~ period, value.var = "sd")[match(V, label)]), row.names = FALSE)
rg0 <- pgap(Z$level[[1]], 15)[, .(pair, rategap)]; rg2 <- merge(rg0, pgap(merge(s, ty[y == 2016, .(tract, e16 = eff)], by = "tract")[, med := e16][, .(tract, pair, high, sd_mi, med)], 15)[, .(pair, rategap16 = rategap)], by = "pair")
cat(sprintf("\nRate gap (pp, high minus low side mean of 2017-19 tract medians within 15 mi): mean %.2f, SD %.2f, IQR %.2f-%.2f over %d pairs; corr with the 2016 eff50 gap %.2f.\n",
            mean(rg0$rategap), sd(rg0$rategap), quantile(rg0$rategap, .25), quantile(rg0$rategap, .75), nrow(rg0), cor(rg2$rategap, rg2$rategap16)))
cat("\n== (a) RD at the line (pair-demeaned within the window, SE by county): rejections at 5% (raw / Holm) of K covariates, median |est| in SD\n")
print(as.data.frame(RD[, .(K = .N, p05 = sum(p < .05), holm05 = sum(p_holm < .05), median_abs = round(median(abs(est)), 3), max_abs = round(max(abs(est)), 2), n_eff_med = median(n_eff)), by = .(sample, period, h)]), row.names = FALSE)
for (nm in names(samples)) for (hh in HS) { cat(sprintf("\n-- %s, h = %d mi: estimate (SE) [p]; * p<.05, ** Holm<.05\n", nm, hh))
  w <- RD[sample == nm & h == hh][, cell := sprintf("%+.3f (%.3f) [%.2f]%s", est, se, p, ifelse(p_holm < .05, "**", ifelse(p < .05, "*", "")))]
  dc <- dcast(w, label ~ period, value.var = "cell"); print(as.data.frame(dc[match(V, label)][, c("label", intersect(names(PER), names(dc))), with = FALSE]), row.names = FALSE) }
cat("\n== (b) across pairs: side gap in the change on the pair's rate gap. Cells: slope per pp of rate gap (SE) [p] | per SD of the rate gap | corr; mean gap (SE)\n")
print(as.data.frame(PR[, .(K = .N, p05 = sum(p < .05), holm05 = sum(p_holm < .05), median_abs_slope_pp = round(median(abs(slope_pp)), 3), median_abs_cor = round(median(abs(cor)), 2), n_pairs = median(n_pairs)), by = .(sample, period, h, weight)]), row.names = FALSE)
for (nm in names(samples)) for (hh in HS) for (ww in c("equal", "tracts")) { cat(sprintf("\n-- %s, h = %d mi, %s weights\n", nm, hh, ifelse(ww == "equal", "equal pair", "tract")))
  x <- PR[sample == nm & h == hh & weight == ww][, cell := sprintf("%+.3f (%.3f) [%.2f]%s | %+.2f | %+.2f; mean %+.2f (%.2f)", slope_pp, se, p, ifelse(p_holm < .05, "**", ifelse(p < .05, "*", "")), slope_per_sd, cor, mean_gap, mean_gap_se)]
  dc <- dcast(x, label ~ period, value.var = "cell"); print(as.data.frame(dc[match(V, label)][, c("label", intersect(names(PER), names(dc))), with = FALSE]), row.names = FALSE) }
cat("\n== (c) pair x year panel of the side gap in levels (SD units of the 2013 level): drift = gap on (year - base) | pair; slope = gap on (year - base) x rate gap | pair + year; SE by pair. Cells: estimate (SE) [p]\n")
print(as.data.frame(PS[, .(K = .N, drift_p05 = sum(drift_p < .05), slope_p05 = sum(slope_p < .05), slope_holm05 = sum(slope_holm < .05), median_abs_slope = round(median(abs(slope_pp)), 4)), by = .(sample, period, h)]), row.names = FALSE)
for (nm in names(samples)) for (hh in HS) { cat(sprintf("\n-- %s, h = %d mi (equal pair weights; tract-weighted in the csv)\n", nm, hh))
  x <- PS[sample == nm & h == hh][, `:=`(drift_c = sprintf("%+.4f (%.4f) [%.2f]", drift, drift_se, drift_p), slope_c = sprintf("%+.4f (%.4f) [%.2f]%s", slope_pp, slope_se, slope_p, ifelse(slope_holm < .05, "**", ifelse(slope_p < .05, "*", ""))))]
  print(as.data.frame(dcast(melt(x[, .(label, period, drift_c, slope_c)], id.vars = c("label", "period"))[, col := paste(period, sub("_c$", "", variable))], label ~ col, value.var = "value")[match(V, label)]), row.names = FALSE) }
sink()
# ---- figures
RD[, `:=`(label = factor(label, rev(V)), period = factor(PLAB[period], PLAB), sample = factor(sample, names(samples)))]
g1 <- ggplot(RD[period != PLAB["pre17"]], aes(est, label, colour = period)) + geom_vline(xintercept = 0, colour = "grey50") +
  geom_pointrange(aes(xmin = lo, xmax = hi), position = position_dodge(width = .6), size = .2, linewidth = .35) +
  facet_grid(sample ~ paste0("h = ", h, " mi")) + scale_colour_manual(NULL, values = c("grey40", "#2166ac", "#b2182b")) +
  labs(x = "RD at the border, higher-rate minus lower-rate side (SD units of the level / change); robust bias-corrected 95% CI, SE by county", y = NULL,
       title = "Balance in levels and in trends at state borders (rdrobust, local linear, fixed h, pair-demeaned)",
       subtitle = sprintf("pre = 2013 -> 2017 (ACS release 2013 -> 2018); post = 2017 -> 2022 (ACS 2018 -> 2023); %s side assignment", ASSIGN)) + theme_ptax(8) + theme(strip.text.y = element_text(angle = 0))
ggsave(file.path(OUT, sprintf("figures/c49_trend_balance_rd%s.png", SFX)), g1, width = 10, height = 7.5, dpi = 150)
PR[, `:=`(label = factor(label, rev(V)), period = factor(PLAB[period], PLAB), sample = factor(sample, names(samples)), weight = factor(weight, c("equal", "tracts"), c("equal pair weights", "tract-weighted")))]
g2 <- ggplot(PR[period %in% PLAB[c("pre", "post")]], aes(slope_pp, label, colour = period, shape = weight, alpha = weight)) + geom_vline(xintercept = 0, colour = "grey50") +
  geom_pointrange(aes(xmin = slope_pp - 1.96 * se, xmax = slope_pp + 1.96 * se), position = position_dodge(width = .7), size = .2, linewidth = .35) +
  facet_grid(sample ~ paste0("h = ", h, " mi")) + scale_colour_manual(NULL, values = c("#2166ac", "#b2182b")) + scale_shape_manual(NULL, values = c(16, 1)) + scale_alpha_manual(NULL, values = c(1, .5)) +
  labs(x = "slope of the side gap in the change on the pair's rate gap (SD of the change per pp of rate gap); 95% CI, HC1", y = NULL,
       title = "Across border pairs: does the side gap in trends scale with the rate gap?",
       subtitle = sprintf("gap = higher-rate minus lower-rate side mean of the change within h; pairs with >= %d tracts per side; %s side assignment", MINSIDE, ASSIGN)) + theme_ptax(8) + theme(strip.text.y = element_text(angle = 0))
ggsave(file.path(OUT, sprintf("figures/c49_trend_balance_pairs%s.png", SFX)), g2, width = 10, height = 7.5, dpi = 150)
