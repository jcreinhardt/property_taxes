# Border discontinuities over time and exposure-tercile event studies with the bill-rank SALT treatment (user, 2026-11-05).
#  K_discontinuity_over_time: uniform mean over boundary points of the discontinuity (high minus low side) in year t, in levels
#    and minus the point's 2017 discontinuity; all signed points; 95% CI clustered by state pair.
#  K_event_studies_by_tercile: the change since 2017 separately for points in the top third (treatment) and bottom third
#    (control) of T_b, the jump in the TCJA change of the after-deduction effective rate (bill-rank itemisation, cap-aware 2018
#    deduction; build/exposure/bouchet/salt_billrank17.R), one column per market value (T1: 2017 sales, T2: indexed last sale,
#    T3: AV / fraction), T_b at bandwidth BW (default x1 = the point's IK bandwidth). SPLIT=median (user, 2026-11-06: back to two
#    contrasted groups, as 11c): points above vs below the median of T_b instead of the top vs bottom third; files
#    K_event_studies_by_half and K_half_difference.
#  K_tercile_difference: top minus bottom third per outcome-year (OLS of the point's change on the top-third indicator among
#    top- and bottom-third points, SE clustered by state pair).
# Outcomes on the estimation half, T_b on the sign half (10_point_year_rd.R). `_d` outcomes are already changes since 2017.
# Usage: [BW=x1] [OUTC=a,b,...] [TAG=K] Rscript code/designs/border_parcel/11d_event_studies_by_tercile.R <pointyear_rd.csv[,more.csv,...]> <treatment_points.csv> <outdir>
#  OUTC: outcomes (default the main list below), TAG: prefix of the output files (default K); several RD files are stacked.
#  MED: outcomes aggregated by the median over points instead of the mean (user, 2026-11-06: Altos log_rent, whose thin-listing
#    fits give a few extreme point estimates); their SEs and the top-minus-bottom difference of medians come from a bootstrap
#    over state pairs (NBOOT draws, default 499, seed 11). Facets of these outcomes are labelled "(median)".
#  Several observations per point (12_neighbour_pairs.R: column unit = one cross-border neighbour pair, est = high minus low side
#    value): the 2017 reference and the change are taken per (pt, unit), each unit is one observation of the means and medians,
#    T_b and the state-pair cluster come from pt. UNITS names the observations in the plot labels (default "points").
suppressPackageStartupMessages({library(data.table); library(ggplot2); library(fixest)})
a <- commandArgs(TRUE); OD <- a[3]; BW <- Sys.getenv("BW", "x1"); dir.create(OD, showWarnings = FALSE, recursive = TRUE)
O <- strsplit(Sys.getenv("OUTC", "eff_rate,log_eff,effnet,log_bill,log_price,ratio,nominal_mv,sale_d,turnover_d"), ",")[[1]]; TG <- Sys.getenv("TAG", "K"); HT <- 1.5 * length(O) + 1.5
UN <- Sys.getenv("UNITS", "points")
d <- rbindlist(lapply(strsplit(a[1], ",")[[1]], function(f) { x <- fread(f, select = intersect(c("pt", "unit", "src", "outcome", "year", "est"), names(fread(f, nrows = 0)))); if (!"unit" %in% names(x)) x[, unit := ""]; x }))
d <- d[!src %in% c("chr", "salt", "salt_h", "error") & outcome %in% O & is.finite(est), .(pt, unit, outcome, year, est)]
ref <- d[year == 2017 & !grepl("_d$", outcome), .(pt, unit, outcome, ref = est)]
d <- merge(d, ref, by = c("pt", "unit", "outcome"), all.x = TRUE)[, D := fifelse(grepl("_d$", outcome), est, est - ref)][grepl("_d$", outcome) & year == 2017, D := 0]
d[, pair := sub(":.*", "", pt)]
cl <- function(v, g) { ok <- is.finite(v); v <- v[ok]; g <- g[ok]; m <- mean(v); u <- tapply(v - m, g, sum); c(m, sqrt(sum(u^2)) / length(v), length(v)) }
MED <- strsplit(Sys.getenv("MED", ""), ",")[[1]]; NB <- as.integer(Sys.getenv("NBOOT", "499")); set.seed(11)
pboot <- function(g, stat) { ix <- split(seq_along(g), g); vapply(seq_len(NB), function(b) stat(unlist(ix[sample.int(length(ix), length(ix), TRUE)], use.names = FALSE)), 0) }
clm <- function(v, g) { ok <- is.finite(v); v <- v[ok]; g <- g[ok]; c(median(v), sd(pboot(g, function(i) median(v[i]))), length(v)) }
ag <- function(o, v, g) if (o %in% MED) clm(v, g) else cl(v, g)
lab <- function(x) ifelse(x %in% MED, paste0(x, " (median)"), x)
## 1. discontinuity over time, all points
lv <- d[, { o <- .BY$outcome; l <- if (grepl("_d$", o)) c(NA_real_, NA_real_, NA_real_) else ag(o, est, pair); r <- ag(o, D, pair)
  .(level = l[1], level_se = l[2], change = r[1], change_se = r[2], points = r[3]) }, by = .(outcome, year)][order(outcome, year)]
fwrite(lv, file.path(OD, paste0(TG, "_discontinuity_over_time.csv")))
k <- rbind(lv[, .(outcome, year, panel = "level", m = level, se = level_se)], lv[, .(outcome, year, panel = "minus 2017", m = change, se = change_se)])[is.finite(m)]
k[, `:=`(outcome = factor(outcome, O), panel = factor(panel, c("level", "minus 2017")))]
g0 <- ggplot(k, aes(year, m)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey60") +
  geom_pointrange(aes(ymin = m - 1.96 * se, ymax = m + 1.96 * se), size = 0.15, colour = "#2166ac") + facet_grid(outcome ~ panel, scales = "free_y", labeller = labeller(outcome = lab)) + theme_minimal(base_size = 9) +
  labs(x = NULL, y = sprintf("uniform mean over %s of the discontinuity (high minus low side)", UN), title = paste("Border discontinuities over time, all", if (UN == "points") "signed boundary points" else UN),
       subtitle = "left: level; right: minus the point's 2017 discontinuity (sale_d, turnover_d are parcel-level changes since 2017); 95% CI clustered by state pair")
ggsave(file.path(OD, paste0(TG, "_discontinuity_over_time.png")), g0, width = 8, height = HT, dpi = 150, bg = "white")
## 2. terciles of T_b
s <- fread(a[2])[src == "salt_h" & grepl(paste0("^db_[123]_", BW, "$"), outcome) & is.finite(est), .(pt, treat = paste0("T", substr(outcome, 4, 4)), T = est)]
SPLIT <- Sys.getenv("SPLIT", "tercile"); stopifnot(SPLIT %in% c("tercile", "median")); MS <- SPLIT == "median"
G <- if (MS) c("above median (treatment)", "below median (control)") else c("top third (treatment)", "bottom third (control)")
SFX <- if (MS) "half" else "tercile"; GL <- if (MS) c("above vs below median", "above minus below median") else c("top vs bottom third", "top minus bottom third")
if (MS) s[, grp := fifelse(T > median(T), G[1], G[2]), by = treat] else
  s[, grp := fifelse(T >= quantile(T, 2 / 3), G[1], fifelse(T <= quantile(T, 1 / 3), G[2], NA_character_)), by = treat]
cat("T_b groups (", SPLIT, ", bandwidth", BW, "):\n"); print(s[, .(points = .N, cut_low = if (MS) median(T) else quantile(T, 1 / 3), cut_high = if (MS) median(T) else quantile(T, 2 / 3), mean_top = mean(T[grp %in% G[1]]),
  mean_bottom = mean(T[grp %in% G[2]])), by = treat][, lapply(.SD, function(v) if (is.numeric(v)) round(v, 4) else v)])
x <- merge(d, s[!is.na(grp)], by = "pt", allow.cartesian = TRUE)
es <- x[, { r <- ag(.BY$outcome, D, pair); .(points = r[3], pairs = uniqueN(pair[is.finite(D)]), mean = r[1], se = r[2]) }, by = .(treat, grp, outcome, year)][order(treat, outcome, grp, year)]
fwrite(es, file.path(OD, paste0(TG, "_event_studies_by_", SFX, ".csv"))); es[, outcome := factor(outcome, O)]
g1 <- ggplot(es, aes(year, mean, colour = grp)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey60") +
  geom_pointrange(aes(ymin = mean - 1.96 * se, ymax = mean + 1.96 * se), size = 0.15, position = position_dodge(width = 0.5)) +
  facet_grid(outcome ~ treat, scales = "free_y", labeller = labeller(outcome = lab)) + theme_minimal(base_size = 9) + scale_colour_manual(values = setNames(c("#b2182b", "#2166ac"), G)) +
  labs(x = NULL, y = sprintf("uniform mean over %s of (discontinuity in t - discontinuity in 2017)", UN), colour = NULL, title = paste("Border event studies,", GL[1], "of TCJA exposure"),
       subtitle = sprintf("T_b: bill-rank itemisation, cap-aware 2018 deduction, bandwidth %s (T1: 2017 sales, T2: indexed last sale, T3: AV / fraction); 95%% CI clustered by state pair", BW)) +
  theme(legend.position = "bottom")
ggsave(file.path(OD, paste0(TG, "_event_studies_by_", SFX, ".png")), g1, width = 10, height = HT, dpi = 150, bg = "white")
dd <- x[year != 2017 & is.finite(D), { if (.BY$outcome %in% MED) { hi <- grp == G[1]; md <- function(i) median(D[i][hi[i]]) - median(D[i][!hi[i]])
    bs <- pboot(pair, md); .(diff = md(seq_along(D)), se = sd(bs, na.rm = TRUE)) } else {
  m <- tryCatch(feols(D ~ hi, data.table(D = D, hi = grp == G[1], pair = pair), cluster = ~pair, notes = FALSE), error = function(e) NULL)
  if (is.null(m)) .(diff = NA_real_, se = NA_real_) else .(diff = coef(m)[["hiTRUE"]], se = se(m)[["hiTRUE"]]) } }, by = .(treat, outcome, year)]
dd <- rbind(dd, unique(dd[, .(treat, outcome)])[, `:=`(year = 2017L, diff = 0, se = 0)])[order(treat, outcome, year)]
fwrite(dd, file.path(OD, paste0(TG, "_", SFX, "_difference.csv"))); dd[, outcome := factor(outcome, O)]
g2 <- ggplot(dd, aes(year, diff)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey60") +
  geom_pointrange(aes(ymin = diff - 1.96 * se, ymax = diff + 1.96 * se), size = 0.15, colour = "#b2182b") + facet_grid(outcome ~ treat, scales = "free_y", labeller = labeller(outcome = lab)) + theme_minimal(base_size = 9) +
  labs(x = NULL, y = paste0(GL[2], ": change in the discontinuity since 2017"), title = paste(GL[2], "of TCJA exposure"),
       subtitle = sprintf("T_b: bill-rank itemisation, cap-aware 2018 deduction, bandwidth %s; 95%% CI clustered by state pair", BW))
ggsave(file.path(OD, paste0(TG, "_", SFX, "_difference.png")), g2, width = 10, height = HT, dpi = 150, bg = "white")
cat("done\n")
