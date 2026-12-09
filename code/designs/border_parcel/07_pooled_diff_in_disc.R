# code/designs/border_parcel/07_pooled_diff_in_disc.R
# The simple estimator next to the point-wise aggregate of 03: pool every parcel / sale event by its signed perpendicular
# distance to its state line and run ONE local-linear RD per outcome x year (the "pre-aggregation" estimator of Cattaneo,
# Titiunik & Yu 2025, skill boundary-rd §1: it targets the density-weighted boundary average, the weights are the units'
# own density at the line, not fixed in advance). Usage: Rscript code/designs/border_parcel/07_pooled_diff_in_disc.R <source>
# Units: the parcels of units_<src>_points.parquet (00; within 30 mi of their line). Side: H = 1[state == hi_state of the
#   nearest boundary point with a 2017 sign on the parcel's line (00 C), within DSIGN km along the arc]; parcels further from a
#   signed point take the line's modal hi_state, then the pair's (fallback counts printed); r = +d on the high side, km.
# Fit (as border_rd/39 at the tract level): rdrobust local linear, triangular kernel, bwselect = "mserd" (one MSE-optimal h
#   per outcome x year, same on both sides), outcome demeaned within pair (x year) over the 30-mi sample, SE clustered by county
#   (vce = "hc1"; no cluster when fewer than MINCL counties); conventional and robust bias-corrected estimates, h and b.
# Event study: indicators (sale, turnover) = the RD of the within-parcel change y_t - y_2017 (the differenced surface);
#   sale-event outcomes (different sellers in different years) = est_t - est_2017 with SE = sqrt(se_t^2 + se_2017^2) (conventional
#   and RBC alike; the two years' sellers are disjoint, so no covariance term). est_minus_2017 (plain difference of the level fits)
#   is kept alongside for the indicators.
# Size rule: a fit on more than NFULL rows (1.2e7: rdrobust + mserd + cluster runs ~10 s per 1m rows, so ~2 min) is run on a
#   random NSUB-row subsample (1e6) and flagged (subsampled, n_total, n_used). Raise with NFULL= / NSUB= in the environment.
# Summary per outcome (as 39): weighted (1/se^2) linear slope of the level discontinuity 2013-2017, mean difference vs 2017 over
#   2018-19 and 2020-24 (SE = sqrt of the mean squared SE), flags flat_pre (|t| < 2) and moves post (|t| > 2).
# Variant (5), the nominal rate under the loose quality rule: only if the events file carries the cell's fit-quality share
#   (q02 / nominal_q02); the CoreLogic events file of 01 exports nominal only where the strict rule holds, so it is skipped and said.
# Outputs (output/designs/border_parcel/): p07_<src>_pooled.csv (all fits), p07_<src>_summary.csv, p07_<src>_event_studies.png.
source("code/R/paths.R"); source("code/designs/border_parcel/bp_common.R")
suppressPackageStartupMessages({library(data.table); library(DBI); library(rdrobust); library(ggplot2)}); options(width = 220)
SRC <- commandArgs(TRUE)[1]; if (is.na(SRC)) stop("source?"); OUT <- out_dir("designs/border_parcel"); UD <- src_dir(SRC)
NFULL <- as.numeric(Sys.getenv("NFULL", "1.2e7")); NSUB <- as.numeric(Sys.getenv("NSUB", "1e6")); DSIGN <- 30; MINCL <- 20; CK <- MI / 1000
OUTC <- Sys.getenv("OUTCOMES", ""); set.seed(20261104)
USAMPLE <- as.numeric(Sys.getenv("USAMPLE", "1"))   # < 1: a random share of the units (md5 of uid; Data Axle's 57m addresses do not fit the laptop's R), flagged in the output
t0 <- Sys.time(); el <- function() sprintf("[%.1f min]", as.numeric(difftime(Sys.time(), t0, units = "mins")))
con <- db_lap(); on.exit(dbDisconnect(con, shutdown = TRUE)); q <- function(s) dq(s, con); x <- function(s) invisible(dbExecute(con, s))
## A. units: signed distance and side from the nearest signed boundary point ------------------------------------------------------
u <- q(sprintf("SELECT uid, st, fips, pair, seg_line, s_km, d_mi * %g r_abs FROM '%s' %s", CK, points_file(SRC), if (USAMPLE < 1) sprintf("WHERE md5_number(uid::VARCHAR) %% 10000 < %d", round(USAMPLE * 1e4)) else ""))
if (USAMPLE < 1) cat(sprintf("USAMPLE = %g: %s units (random share by md5 of uid)\n", USAMPLE, format(nrow(u), big.mark = ",")))
SGN <- file.path(GEO, sprintf("points_sign%s.parquet", sub("^[^_]*", "", SRC))); if (!file.exists(SGN)) stop("no sign file: ", SGN)
sg <- q(sprintf("SELECT pt, pair, seg_line, arc_km, hi_state FROM '%s' WHERE hi_state IS NOT NULL", SGN)); setkey(sg, pair, seg_line, arc_km)
m <- sg[u, on = .(pair, seg_line, arc_km = s_km), roll = "nearest", .(uid, pt, arc_pt = x.arc_km, hi_pt = hi_state)]
mode_of <- function(v) names(which.max(table(v)))
u <- merge(u, m, by = "uid"); u <- merge(u, sg[, .(hi_line = mode_of(hi_state)), by = .(pair, seg_line)], by = c("pair", "seg_line"), all.x = TRUE)
u <- merge(u, sg[, .(hi_pair = mode_of(hi_state)), by = pair], by = "pair", all.x = TRUE)
u[, rule := fcase(!is.na(hi_pt) & abs(s_km - arc_pt) <= DSIGN, "point", !is.na(hi_line), "line", !is.na(hi_pair), "pair", default = "none")]
u[, hi := fcase(rule == "point", hi_pt, rule == "line", hi_line, rule == "pair", hi_pair, default = NA_character_)]
asg <- u[, .(units = .N), by = rule][, share := units / sum(units)]; print(asg[order(-units)])
u <- u[!is.na(hi)]; u[, H := as.integer(st == hi)]; u[, r := fifelse(H == 1L, r_abs, -r_abs)]; u <- u[, .(uid, r, H, pair, fips)]
cat(el(), sprintf("%s: %s parcels with a side (%s pairs, %s counties), %.1f%% on the high side\n", SRC, format(nrow(u), big.mark = ","), uniqueN(u$pair), uniqueN(u$fips), 100 * mean(u$H)))
## B. one pooled fit --------------------------------------------------------------------------------------------------------------
rdfit <- function(y, r, pair, cl) { ok <- is.finite(y) & is.finite(r); y <- y[ok]; r <- r[ok]; pair <- pair[ok]; cl <- cl[ok]; n_tot <- length(y)
  sub <- n_tot > NFULL; if (sub) { i <- sample.int(n_tot, NSUB); y <- y[i]; r <- r[i]; pair <- pair[i]; cl <- cl[i] }
  if (length(y) < 500 || sum(r > 0) < 100 || sum(r < 0) < 100 || uniqueN(pair) < 3 || !is.finite(sd(y)) || sd(y) == 0) return(NULL)
  z <- data.table(y, pair); z[, yv := y - mean(y), by = pair]; yv <- z$yv; ncl <- uniqueN(cl); t1 <- Sys.time()
  f <- tryCatch(if (ncl >= MINCL) rdrobust(yv, r, c = 0, kernel = "triangular", bwselect = "mserd", cluster = cl, vce = "hc1") else rdrobust(yv, r, c = 0, kernel = "triangular", bwselect = "mserd", vce = "hc1"), error = function(e) NULL)
  if (is.null(f) || !is.finite(f$coef[1])) return(NULL)
  list(est = f$coef[1], se = f$se[1], est_rbc = f$coef[3], se_rbc = f$se[3], lo = f$ci[3, 1], hi = f$ci[3, 2], p = f$pv[1], p_rbc = f$pv[3], h = f$bws[1, 1], b = f$bws[2, 1],
       n_eff = sum(f$N_h), n_eff_l = f$N_h[1], n_eff_r = f$N_h[2], n_used = length(y), n_total = n_tot, n_pairs = uniqueN(pair), n_clusters = ncl, clustered = ncl >= MINCL, subsampled = sub, secs = as.numeric(difftime(Sys.time(), t1, units = "secs"))) }
row <- function(f, ...) if (is.null(f)) NULL else data.table(..., as.data.table(f))
## C. sale-event outcomes: level RD per year; event study = difference of the level RDs -------------------------------------------
evo <- ev_out(SRC); if (nzchar(OUTC)) evo <- intersect(evo, strsplit(OUTC, ",")[[1]]); res <- list()
if (length(evo) && file.exists(events_file(SRC))) {
  cols <- q(sprintf("DESCRIBE SELECT * FROM '%s'", events_file(SRC)))$column_name
  if (any(c("q02", "nominal_q02") %in% cols)) cat("NOTE: the events file carries a fit-quality share; the loose-rule nominal variant is not implemented in this script yet\n") else
    cat("variant (5) nominal under the loose quality rule: SKIPPED, the events file carries nominal only under the strict rule (nominal_ok flags it; no q02 share, no loose values)\n")
  ev <- q(sprintf("SELECT uid, \"year\", %s FROM '%s'", paste(evo, collapse = ", "), events_file(SRC))); ev <- merge(ev, u, by = "uid")
  cat(el(), sprintf("sale events with a side: %s (%s parcels)\n", format(nrow(ev), big.mark = ","), format(uniqueN(ev$uid), big.mark = ",")))
  for (o in evo) { for (yy in YEARS) { z <- ev[year == yy]; f <- rdfit(z[[o]], z$r, z$pair, z$fips); res[[length(res) + 1]] <- row(f, source = SRC, outcome = o, kind = "event", year = yy, fit = "level") }
    cat(el(), o, "") }; cat("\n"); rm(ev) }
## D. indicators: level RD per year and the RD of the within-parcel change vs 2017 ------------------------------------------------
ino <- ind_out(SRC); if (nzchar(OUTC)) ino <- intersect(ino, strsplit(OUTC, ",")[[1]])
if (length(ino)) { duckdb::duckdb_register(con, "k", u)
  ucols <- q(sprintf("DESCRIBE SELECT * FROM '%s'", units_file(SRC)))$column_name
  for (nm in ino) { yrs <- YEARS[sprintf("ind_%s_%d", nm, YEARS) %in% ucols]; v <- sprintf("ind_%s_%d", nm, yrs)   # the years the source has (Data Axle: 2013-2023)
    d <- q(sprintf("SELECT k.r, k.pair, k.fips, %s FROM '%s' i JOIN k USING (uid)", paste(sprintf("i.%s::SMALLINT %s", v, v), collapse = ", "), units_file(SRC)))
    cat(el(), sprintf("%s: %s parcels\n", nm, format(nrow(d), big.mark = ",")))
    for (yy in yrs) { y <- as.numeric(d[[sprintf("ind_%s_%d", nm, yy)]]); f <- rdfit(y, d$r, d$pair, d$fips); res[[length(res) + 1]] <- row(f, source = SRC, outcome = nm, kind = "indicator", year = yy, fit = "level")
      if (yy != REF) { f <- rdfit(y - as.numeric(d[[sprintf("ind_%s_%d", nm, REF)]]), d$r, d$pair, d$fips); res[[length(res) + 1]] <- row(f, source = SRC, outcome = nm, kind = "indicator", year = yy, fit = "change") }
      cat(yy, "") }; cat("\n"); if (!any(sapply(res, function(z) z$outcome[1] == nm))) cat(sprintf("NOTE: %s: no fit in any year (constant or empty indicator: %s ones in %d)\n", nm, format(sum(d[[sprintf("ind_%s_%d", nm, REF)]] == 1, na.rm = TRUE), big.mark = ","), REF)); rm(d) } }
res <- rbindlist(res); if (!nrow(res)) stop("no fits"); res[, usample := USAMPLE]
cat(el(), sprintf("%d fits, %d subsampled (> %.0fm rows -> %.0fm), %d without county clusters; total fit time %.1f min\n", nrow(res), sum(res$subsampled), NFULL / 1e6, NSUB / 1e6, sum(!res$clustered), sum(res$secs) / 60))
## E. event-study differences vs 2017 ----------------------------------------------------------------------------------------------
lev <- res[fit == "level"]; chg <- res[fit == "change", .(outcome, year, diff = est, se_diff = se, diff_rbc = est_rbc, se_diff_rbc = se_rbc, lo_diff = lo, hi_diff = hi, p_diff = p_rbc, h_diff = h, n_eff_diff = n_eff, subsampled_diff = subsampled)]
b17 <- lev[year == REF, .(outcome, est17 = est, se17 = se, est_rbc17 = est_rbc, se_rbc17 = se_rbc)]; lev <- merge(lev, b17, by = "outcome", all.x = TRUE)
lev[, est_minus_2017 := est - est17]
lev <- merge(lev, chg, by = c("outcome", "year"), all.x = TRUE)
lev[kind == "event", `:=`(diff = est - est17, se_diff = sqrt(se^2 + se17^2), diff_rbc = est_rbc - est_rbc17, se_diff_rbc = sqrt(se_rbc^2 + se_rbc17^2))]
lev[kind == "event", `:=`(lo_diff = diff_rbc - qnorm(.975) * se_diff_rbc, hi_diff = diff_rbc + qnorm(.975) * se_diff_rbc, p_diff = 2 * pnorm(-abs(diff_rbc / se_diff_rbc)))]
lev[year == REF, `:=`(diff = 0, se_diff = 0, diff_rbc = 0, se_diff_rbc = 0, lo_diff = 0, hi_diff = 0, p_diff = NA_real_)]
lev[, c("est17", "se17", "est_rbc17", "se_rbc17") := NULL]; lev[, h_mi := h / CK]; setorder(lev, kind, outcome, year)
fwrite(lev, file.path(OUT, sprintf("p07_%s_pooled.csv", SRC)))
## F. summary per outcome: flat pre / moves post (as border_rd/39) ----------------------------------------------------------------
summ <- lev[, { pre <- .SD[year %in% 2013:REF & is.finite(se) & se > 0]
  sl <- if (nrow(pre) >= 3) { mm <- lm(est ~ year, pre, weights = 1 / se^2); c(coef(mm)[2], sqrt(vcov(mm)[2, 2])) } else c(NA_real_, NA_real_)
  pm <- function(yrs) { z <- .SD[year %in% yrs & is.finite(se_diff) & se_diff > 0]; if (nrow(z) == 0) c(NA_real_, NA_real_, 0) else c(mean(z$diff), sqrt(mean(z$se_diff^2)), as.numeric(nrow(z))) }
  a <- pm(2018:2019); b <- pm(2020:2024); l17 <- .SD[year == REF]
  .(kind = kind[1], years = paste(range(year), collapse = "-"), n_years = .N, level_2017 = if (nrow(l17)) l17$est else NA_real_, se_2017 = if (nrow(l17)) l17$se else NA_real_, h_2017_km = if (nrow(l17)) l17$h else NA_real_, h_med_km = median(h), h_min_km = min(h), h_max_km = max(h),
    n_eff_med = as.numeric(median(n_eff)), n_total_med = as.numeric(median(n_total)), any_subsampled = any(subsampled), pre_slope = sl[1], pre_slope_se = sl[2], pre_t = sl[1] / sl[2], pre_years = as.numeric(nrow(pre)),
    post1819 = a[1], post1819_se = a[2], post1819_t = a[1] / a[2], n1819 = a[3], post2024 = b[1], post2024_se = b[2], post2024_t = b[1] / b[2], n2024 = b[3]) }, by = .(source, outcome)]
summ[, `:=`(flat_pre = is.finite(pre_t) & abs(pre_t) < 2, moves1819 = is.finite(post1819_t) & abs(post1819_t) > 2, moves2024 = is.finite(post2024_t) & abs(post2024_t) > 2)]
summ[, `:=`(flag_1819 = flat_pre & moves1819, flag_2024 = flat_pre & moves2024)][, flag := flag_1819 | flag_2024]
fwrite(summ, file.path(OUT, sprintf("p07_%s_summary.csv", SRC)))
cat(sprintf("\n== %s: pooled RD per outcome: 2017 level discontinuity [SE], bandwidth (km), pre slope [t], mean difference vs 2017 2018-19 and 2020-24 [t], flag\n", SRC))
print(as.data.frame(summ[, .(outcome, kind, level_2017 = sprintf("%+.4f [%.4f]", level_2017, se_2017), h_2017_km = round(h_2017_km, 1), h_med_km = round(h_med_km, 1), n_eff_med, sub = any_subsampled, pre = sprintf("%+.4f [%.1f]", pre_slope, pre_t), post1819 = sprintf("%+.4f [%.1f]", post1819, post1819_t), post2024 = sprintf("%+.4f [%.1f]", post2024, post2024_t), flag)]), row.names = FALSE)
MAIN <- c("eff_rate", "ratio", "nominal_mv", "log_bill", "log_price", "sale", "turnover", "hh_turnover")
cat("\n== main outcomes: difference in discontinuities vs 2017 by year, conventional [SE], and robust bias-corrected [SE]\n")
for (o in intersect(MAIN, lev$outcome)) { z <- lev[outcome == o & year != REF]; cat(sprintf("%-10s %s\n", o, paste(sprintf("%d: %+.4f [%.4f] rbc %+.4f [%.4f]", z$year, z$diff, z$se_diff, z$diff_rbc, z$se_diff_rbc), collapse = " | "))) }
## G. figure: the yearly paths of the main outcomes ---------------------------------------------------------------------------------
LAB <- c(eff_rate = "1 effective rate at sale (pp)", ratio = "2 assessment ratio at sale", nominal_mv = "3 nominal rate on market value (pp)", log_bill = "4 log bill (t-1)", sale = "5 arm's-length sale (within-parcel change)", turnover = "6 turnover (within-parcel change)", log_price = "7 log sale price", hh_turnover = "13 household turnover (within-address change)")
pl <- lev[outcome %in% MAIN & is.finite(diff)]; pl[, panel := factor(LAB[outcome], LAB)]
g <- ggplot(pl, aes(year, diff)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = REF + .5, linetype = "22", colour = "grey50") +
  geom_ribbon(aes(ymin = lo_diff, ymax = hi_diff), fill = "#2166ac", alpha = .18) + geom_line(colour = "#2166ac", linewidth = .4) + geom_point(colour = "#2166ac", size = .9) +
  facet_wrap(~ panel, scales = "free_y", ncol = 4, labeller = label_wrap_gen(30)) + scale_x_continuous(breaks = seq(2012, 2024, 2)) +
  labs(x = NULL, y = sprintf("difference in discontinuities vs %d, higher-%d-rate side minus lower; robust bias-corrected 95%% CI, SE by county", REF, REF),
       title = sprintf("Pooled parcel-level border RD by year, relative to %d: %s", REF, SRC),
       subtitle = sprintf("one rdrobust local-linear fit per outcome x year on all parcels within 30 mi (MSE-optimal h, triangular kernel, pair-demeaned); indicators: RD of y(t) - y(%d); sale-event outcomes: difference of the two level RDs%s", REF, if (any(lev$subsampled)) sprintf("; fits over %.0fm rows on a %.0fm-row subsample", NFULL / 1e6, NSUB / 1e6) else "")) + theme_ptax(8) + theme(strip.text = element_text(size = 7))
ggsave(file.path(OUT, sprintf("p07_%s_event_studies.png", SRC)), g, width = 13, height = 6, dpi = 150)
cat(el(), "done:", sprintf("p07_%s_{pooled,summary}.csv, p07_%s_event_studies.png", SRC, SRC), "\n")
