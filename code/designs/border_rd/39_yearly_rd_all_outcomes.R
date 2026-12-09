# Yearly border discontinuities for every outcome with a tract / district-year panel in data/built: for each outcome and
# year the RD at the line of the outcome's LEVEL (rdrobust, local linear, triangular kernel, fixed h, outcome demeaned by
# pair within the window, SE by county; own-state assignment of tb_build.R), and the difference in discontinuities
# relative to 2017 (RD of the within-unit change y_t - y_2017, as 04; its SE accounts for the covariance of the two years;
# est_minus_2017 = the plain difference of the two level coefficients is kept alongside). Series in natural units and in SD
# units of the outcome across main-sample border tracts in 2017 (or the nearest year with variation: the repeat rent index
# is 0 in 2017 by construction). Runs: main sample h = 15 (main), h = 30, h = 15 population-weighted (2017 ACS tract
# population; weighted pair demeaning), and the density-selected sample of 29 at h = 15 (68 pairs).
# Outcome definitions follow 04_rd_by_year_and_diff_in_disc.R and nb_panels.R where they exist (effective rate, nominal rate,
# bill, price, assessment ratio, sales per 100 parcels, parcels, new construction; F-33 per pupil; SEDA; ACS; Data Axle
# move-outs annualised by file cut-offs); new here at the border by year: log sales, assessed value per parcel, the three
# price indices (build/corelogic/som/l_price_indices.R), ACS composition (build/acs/08), F-33 local / state revenue per
# pupil and log pupils in levels, the Altos tract rent indices (fixed-mix lr_adj, >= 5 listings; repeat lr_rep, >= 5 linked
# pairs), Data Axle move-outs. Summary per series: weighted (1/se^2) linear slope of the level discontinuity 2013-2017, mean
# relative discontinuity 2018-19 and 2020-24 (SE = sqrt of the mean squared SE, conservative), flag = pre |t| < 2 and post
# |t| > 2. Outputs c51_*.
source("code/designs/border_rd/tb_build.R")
source("code/designs/border_rd/yr_panels.R")   # outcome panels SRCS, SLAB, REF
# ---- runs
RUNS <- list(`main, h = 15` = list(sample = "all borders", h = 15, w = "none"), `main, h = 30` = list(sample = "all borders", h = 30, w = "none"),
             `main, h = 15, population-weighted` = list(sample = "all borders", h = 15, w = "pop"), `density < 1,000, h = 15` = list(sample = "density < 1,000 / sq mi", h = 15, w = "none"))
tr <- lapply(samples, \(x) x[, .(tract, pair, high, sd_mi, cty, leaid, pop)])
rdy <- function(x, k, h, w) { x <- x[is.finite(get(k))]; if (w != "none") x <- x[is.finite(get(w)) & get(w) > 0]; if (nrow(x) < 200 || uniqueN(x$pair) < 5) return(NULL)
  wt <- if (w == "none") rep(1, nrow(x)) else x[[w]]; x[, yv := get(k) - weighted.mean(get(k), wt[.I]), by = pair]
  r <- tryCatch(rdrobust(x$yv, x$sd_mi, c = 0, h = h, cluster = x$cty, vce = "hc1", weights = wt), error = \(e) NULL); if (is.null(r)) return(NULL)
  list(est = r$coef[1], se = r$se[1], lo = r$ci[3, 1], hi = r$ci[3, 2], p = r$pv[3], n_eff = sum(r$N_h), n_pairs = uniqueN(x$pair)) }
CSV <- file.path(OUT, "c51_yearly_rd_all_outcomes.csv")
if (Sys.getenv("REUSE") == "1" && file.exists(CSV)) { res <- fread(CSV); sds <- unique(res[, .(source, outcome, base_year, sd_base)]) } else {   # REUSE=1: summary and figures from the saved fits
res <- list(); sds <- list()
for (sn in names(SRCS)) { S <- SRCS[[sn]]
  for (rn in names(RUNS)) { R <- RUNS[[rn]]; x0 <- tr[[R$sample]][abs(sd_mi) <= R$h]
    M <- merge(x0, S$tab, by = S$key, allow.cartesian = TRUE)
    for (k in names(S$vars)) { M[, (paste0(k, "_d")) := get(k) - get(k)[y == REF][1], by = tract]
      if (rn == names(RUNS)[1]) { xs <- merge(tr[[1]], S$tab, by = S$key, allow.cartesian = TRUE); sdy <- xs[, .(sd = sd(get(k), na.rm = TRUE), n = sum(is.finite(get(k)))), by = y][is.finite(sd) & sd > 0]
        by <- sdy[order(abs(y - REF), -n)][1]; sds[[length(sds) + 1]] <- data.table(source = sn, outcome = k, base_year = by$y, sd_base = by$sd, n_base = by$n) }
      for (yy in sort(unique(M$y))) { a <- rdy(M[y == yy], k, R$h, R$w); if (is.null(a)) next
        b <- if (yy == REF) list(est = 0, se = 0, lo = 0, hi = 0, p = NA_real_, n_eff = a$n_eff, n_pairs = a$n_pairs) else rdy(M[y == yy], paste0(k, "_d"), R$h, R$w)
        if (is.null(b)) b <- list(est = NA_real_, se = NA_real_, lo = NA_real_, hi = NA_real_, p = NA_real_, n_eff = NA_integer_, n_pairs = NA_integer_)
        res[[length(res) + 1]] <- data.table(source = sn, outcome = k, label = S$vars[k], year = yy, run = rn, sample = R$sample, h = R$h, weight = R$w, est = a$est, se = a$se, lo = a$lo, hi = a$hi, p = a$p, n_eff = a$n_eff, n_pairs = a$n_pairs,
                                             est_rel_2017 = b$est, se_rel = b$se, lo_rel = b$lo, hi_rel = b$hi, p_rel = b$p, n_eff_rel = b$n_eff) } }
    cat(sprintf("%s | %s: %d series\n", sn, rn, length(S$vars))) } }
res <- rbindlist(res); sds <- rbindlist(sds); res <- merge(res, sds, by = c("source", "outcome"))
res[, est_minus_2017 := est - est[year == REF][1], by = .(source, outcome, run)]
res[, `:=`(est_sd = est / sd_base, se_sd = se / sd_base, est_rel_sd = est_rel_2017 / sd_base, se_rel_sd = se_rel / sd_base)]
setorder(res, source, outcome, run, year); fwrite(res, CSV) }
# ---- summary per series: pre slope of the level discontinuity (2013-2017, weighted 1/se^2), post means of the relative series
summ <- res[, { pre <- .SD[year %in% 2013:2017 & is.finite(se) & se > 0]
  sl <- if (nrow(pre) >= 3) { m <- lm(est ~ year, pre, weights = 1 / se^2); c(coef(m)[2], sqrt(vcov(m)[2, 2])) } else c(NA_real_, NA_real_)
  pm <- function(yrs) { z <- .SD[year %in% yrs & is.finite(se_rel)]; if (nrow(z) == 0) c(NA_real_, NA_real_, 0) else c(mean(z$est_rel_2017), sqrt(mean(z$se_rel^2)), as.numeric(nrow(z))) }
  a <- pm(2018:2019); b <- pm(2020:2024)
  .(label = label[1], sd_base = sd_base[1], base_year = base_year[1], years = paste(range(year), collapse = "-"), n_eff_med = as.numeric(median(n_eff)), pre_slope = sl[1], pre_slope_se = sl[2], pre_t = sl[1] / sl[2], pre_slope_sd = sl[1] / sd_base[1], pre_years = as.numeric(nrow(pre)),
    post1819 = a[1], post1819_se = a[2], post1819_t = a[1] / a[2], post1819_sd = a[1] / sd_base[1], n1819 = a[3], post2024 = b[1], post2024_se = b[2], post2024_t = b[1] / b[2], post2024_sd = b[1] / sd_base[1], n2024 = b[3]) },
  by = .(source, outcome, run, sample, h, weight)]
summ[, `:=`(flat_pre = is.finite(pre_t) & abs(pre_t) < 2, moves1819 = is.finite(post1819_t) & abs(post1819_t) > 2, moves2024 = is.finite(post2024_t) & abs(post2024_t) > 2)]
summ[, `:=`(flag_1819 = flat_pre & moves1819, flag_2024 = flat_pre & moves2024)][, flag := flag_1819 | flag_2024]
fwrite(summ, file.path(OUT, "c51_yearly_rd_summary.csv"))
# ---- text
sink(file.path(OUT, "c51_yearly_rd_all_outcomes.txt"), split = TRUE)
cat(sprintf("Yearly border RDs (levels) and the difference in discontinuities vs %d, %d outcomes from %d sources; own-state assignment; main sample %d tracts within 30 mi (%d pairs), density-selected %d (%d pairs).\n",
            REF, uniqueN(res$outcome), uniqueN(res$source), nrow(s), uniqueN(s$pair), nrow(ds), uniqueN(ds$pair)))
cat("\nSD units: SD of the outcome across main-sample tracts in the base year\n"); print(as.data.frame(sds), row.names = FALSE)
cat("\n== flags per run: flat pre (|t| of the 2013-17 slope < 2) and post |t| > 2 (2018-19 / 2020-24)\n")
print(as.data.frame(summ[, .(series = .N, flat_pre = sum(flat_pre), flag_1819 = sum(flag_1819), flag_2024 = sum(flag_2024), flag = sum(flag), pre_trend_and_post = sum(!flat_pre & (moves1819 | moves2024))), by = run]), row.names = FALSE)
for (rn in names(RUNS)) { cat(sprintf("\n-- %s: series with a flat pre-period and a post effect (SD units; natural units in brackets)\n", rn))
  z <- summ[run == rn & flag][order(source, outcome)]
  if (nrow(z)) print(as.data.frame(z[, .(source, label, pre_slope_sd = round(pre_slope_sd, 3), pre_t = round(pre_t, 1), post1819_sd = round(post1819_sd, 3), post1819 = round(post1819, 3), t1819 = round(post1819_t, 1), post2024_sd = round(post2024_sd, 3), post2024 = round(post2024, 3), t2024 = round(post2024_t, 1))]), row.names = FALSE) else cat("  none\n")
  cat(sprintf("-- %s: series with a pre-trend (|t| >= 2)\n", rn)); z <- summ[run == rn & !flat_pre & is.finite(pre_t)]
  if (nrow(z)) print(as.data.frame(z[, .(source, label, pre_slope_sd = round(pre_slope_sd, 3), pre_t = round(pre_t, 1), post2024_sd = round(post2024_sd, 3), t2024 = round(post2024_t, 1))]), row.names = FALSE) else cat("  none\n") }
cat("\n== all series, main run: pre slope (SD/yr) [t]; post 2018-19 and 2020-24 (SD) [t]\n")
print(as.data.frame(summ[run == names(RUNS)[1], .(source, label, years, pre = sprintf("%+.3f [%.1f]", pre_slope_sd, pre_t), post1819 = sprintf("%+.3f [%.1f]", post1819_sd, post1819_t), post2024 = sprintf("%+.3f [%.1f]", post2024_sd, post2024_t), flag)]), row.names = FALSE)
sink()
# ---- figures: relative-to-2017 series in SD units, small multiples ordered by source
res[, `:=`(src = factor(SLAB[source], SLAB), panel = factor(paste0(label), unlist(lapply(SRCS, \(S) S$vars))))]
fig <- function(rn, file, title) { pl <- res[run == rn & is.finite(est_rel_sd)]
  g <- ggplot(pl, aes(year, est_rel_sd)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = REF + .5, linetype = "22", colour = "grey50") +
    geom_ribbon(aes(ymin = lo_rel / sd_base, ymax = hi_rel / sd_base, fill = src), alpha = .18) + geom_line(aes(colour = src), linewidth = .4) + geom_point(aes(colour = src), size = .8) +
    facet_wrap(~ panel, scales = "free_y", ncol = 7, labeller = label_wrap_gen(26)) + scale_x_continuous(breaks = seq(2012, 2024, 4)) +
    scale_colour_brewer(NULL, palette = "Dark2") + scale_fill_brewer(NULL, palette = "Dark2") +
    labs(x = "year (ACS: release year; F-33: fiscal year; SEDA: school year ending)", y = sprintf("difference in discontinuities vs %d, higher-rate minus lower-rate side, SD units of the %d level; robust 95%% CI, SE by county", REF, REF),
         title = title, subtitle = sprintf("RD of the within-unit change y(t) - y(%d) at the line, rdrobust local linear, fixed h, pair-demeaned; %s", REF, rn)) + theme_ptax(7) + theme(strip.text = element_text(size = 6), legend.position = "bottom")
  ggsave(file.path(OUT, file), g, width = 14, height = 12, dpi = 150) }
fig(names(RUNS)[1], "figures/c51_yearly_rd_main.png", "Yearly border discontinuities relative to 2017: all outcomes, main sample")
fig(names(RUNS)[4], "figures/c51_yearly_rd_density.png", "Yearly border discontinuities relative to 2017: all outcomes, density-selected sample")
fl <- unique(summ[flag & run %in% names(RUNS)[c(1, 4)], .(source, outcome)]); pl <- merge(res, fl, by = c("source", "outcome"))[is.finite(est_rel_sd)]
if (nrow(pl)) { g <- ggplot(pl, aes(year, est_rel_sd, colour = run)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = REF + .5, linetype = "22", colour = "grey50") +
    geom_pointrange(aes(ymin = lo_rel / sd_base, ymax = hi_rel / sd_base), position = position_dodge(width = .6), size = .15, linewidth = .3) + geom_line(position = position_dodge(width = .6), linewidth = .35) +
    facet_wrap(~ panel, scales = "free_y", ncol = 4, labeller = label_wrap_gen(30)) + scale_x_continuous(breaks = seq(2012, 2024, 2)) + scale_colour_manual(NULL, values = c("#2166ac", "#7fb3d5", "#b2182b", "#1b9e77")) +
    labs(x = NULL, y = "difference in discontinuities vs 2017, SD units; robust 95% CI", title = "Series that pass flat pre / moves post in the main or the density-selected run, all four runs overlaid") + theme_ptax(8)
  ggsave(file.path(OUT, "figures/c51_yearly_rd_flagged.png"), g, width = 12, height = 3 + 2.2 * ceiling(uniqueN(pl$panel) / 4), dpi = 150) }
