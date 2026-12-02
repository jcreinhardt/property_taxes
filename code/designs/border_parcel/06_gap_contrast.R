# code/designs/border_parcel/06_gap_contrast.R
# Dose-response of the event-study coefficients on the point's own 2017 effective-rate discontinuity D_b (estimand note §2-3,
# design note §3): Delta_bt (03's point fits on the estimation half, fixed h; 04's index fits) on D_b measured on the independent
# sign half (00). Per outcome x year: (a) linear slope theta_t, WLS with w_dens (and equal weights), SEs: between-point HAC along
# the boundary (Bartlett 30 km) and clustered by state pair; (b) means of Delta_bt by weighted quartile of D_b; (c) above vs below
# the weighted median of D_b. Pre-period flatness: the slope pooled over 2013-16 (year effects, pair clusters) next to 2018-24.
# Usage: Rscript code/designs/border_parcel/06_gap_contrast.R <source>
# Outputs: output/designs/border_parcel/p06_<src>_dose_linear.csv, p06_<src>_dose_quartiles.csv, p06_<src>_dose_split.csv, p06_<src>_dose_prepost.csv, p06_<src>_dose_slopes.png
source("code/R/paths.R"); source("code/designs/border_parcel/bp_common.R")
suppressPackageStartupMessages({library(data.table); library(ggplot2); library(fixest)}); setFixest_notes(FALSE); options(width = 220)
SRC <- commandArgs(TRUE)[1]; if (is.na(SRC)) stop("source?"); OUT <- out_dir("designs/border_parcel"); UD <- src_dir(SRC); HACC <- 30
bp <- dq(sprintf("SELECT pt, pair, arc_km s_b, bx / 1000 AS bx, \"by\" / 1000 AS by, len_km w_unif FROM '%s'", file.path(GEO, "points.parquet")))
sg <- dq(sprintf("SELECT pt, D_b, se_D FROM '%s' WHERE D_b IS NOT NULL", file.path(GEO, sprintf("points_sign%s.parquet", sub("^[^_]*", "", SRC)))))
wd <- dq(sprintf("SELECT pt, w_dens FROM '%s'", file.path(UD, sprintf("points_%s.parquet", SRC)))); bp <- merge(merge(bp, sg, by = "pt"), wd, by = "pt")
F <- dq(sprintf("SELECT pt, H, \"year\", smp, outcome, n_raw, a1 FROM '%s' WHERE rule = 'fixed' AND smp = 'est'", file.path(UD, sprintf("fits_%s.parquet", SRC))))
D <- dcast(F, outcome + pt + year ~ H, value.var = c("a1", "n_raw")); D[, d1 := a1_1 - a1_0]
sup <- dq(sprintf("SELECT outcome, pt, sum(n_raw) FILTER (WHERE H = 0) n0, sum(n_raw) FILTER (WHERE H = 1) n1 FROM '%s' WHERE rule = 'fixed' AND smp = 'all' AND \"year\" IN (2016, 2017) GROUP BY ALL", file.path(UD, sprintf("fits_%s.parquet", SRC))))
sup[, nmin := ifelse(grepl("_d$", outcome) | outcome %in% unlist(IND_OUT), NMIN_IND, NMIN_EV)]; D <- merge(D, sup[n0 >= nmin & n1 >= nmin, .(outcome, pt)], by = c("outcome", "pt"))
D <- merge(D, D[year == REF, .(outcome, pt, d17 = d1)], by = c("outcome", "pt"), all.x = TRUE); D[, diff := ifelse(grepl("_d$", outcome), d1, d1 - d17)]
fi <- file.path(UD, sprintf("fits_index_%s.parquet", SRC)); if (file.exists(fi)) D <- rbind(D[, .(outcome, pt, year, diff)], dq(sprintf("SELECT outcome, pt, \"year\", diff FROM '%s' WHERE smp = 'est'", fi)), fill = TRUE) else D <- D[, .(outcome, pt, year, diff)]
D <- merge(D[is.finite(diff) & year != REF], bp, by = "pt"); D[outcome %in% c("sale_d", "turnover_d"), diff := diff * 100]
MAIN <- c("eff_rate", "ratio", "nominal_mv", "log_bill", "log_av", "sale_d", "turnover_d", "log_price", "repeat_index", "hedonic_index"); D <- D[outcome %in% MAIN]
cat("points with D_b and fits:", uniqueN(D$pt), "| outcomes:", uniqueN(D$outcome), "\n")
hac_se <- function(u, bx, by, cut = HACC) { d <- sqrt(outer(bx, bx, "-")^2 + outer(by, by, "-")^2); K <- pmax(1 - d / cut, 0); sqrt(max(sum(u * as.vector(K %*% u)), 0)) }
wls <- function(y, x, w, bx, by, pair) { X <- cbind(1, x); A <- crossprod(X * w, X); Ai <- solve(A); b <- Ai %*% crossprod(X * w, y); e <- as.vector(y - X %*% b); u <- as.vector(Ai[2, ] %*% t(X * w)) * e
  list(slope = b[2, 1], se_hac = hac_se(u, bx, by), se_pair = { g <- tapply(u, pair, sum); G <- length(g); sqrt(sum(g^2) * G / (G - 1)) }, n = length(y)) }
LIN <- D[, { r <- list(); for (wt in c("dens", "equal")) { w <- if (wt == "dens") w_dens else rep(1, .N); ok <- w > 0; if (sum(ok) < 10 || uniqueN(pair[ok]) < 3) next
    f <- wls(diff[ok], D_b[ok], w[ok], bx[ok], by[ok], pair[ok]); r[[wt]] <- data.table(weighting = wt, slope = f$slope, se_hac = f$se_hac, se_pair = f$se_pair, K = f$n, n_pairs = uniqueN(pair[ok]), D_b_sd = sqrt(sum(w[ok] * (D_b[ok] - sum(w[ok] * D_b[ok]) / sum(w[ok]))^2) / sum(w[ok]))) }; rbindlist(r) }, by = .(outcome, year)]
LIN[, source := SRC]; fwrite(LIN, file.path(OUT, sprintf("p06_%s_dose_linear.csv", SRC)))
# quartiles and the median split (weighted by w_dens)
wq <- function(x, w, p) { o <- order(x); cw <- cumsum(w[o]) / sum(w); x[o][findInterval(p, cw) + 1] }
QB <- D[w_dens > 0, { qs <- wq(D_b, w_dens, c(.25, .5, .75)); qb <- factor(paste0("Q", findInterval(D_b, qs, left.open = TRUE) + 1L), levels = c("Q1", "Q2", "Q3", "Q4")); .(quartile = levels(qb), mean = as.numeric(tapply(w_dens * diff, qb, sum) / tapply(w_dens, qb, sum)), D_b_mean = as.numeric(tapply(w_dens * D_b, qb, sum) / tapply(w_dens, qb, sum)), K = as.integer(table(qb))) }, by = .(outcome, year)]
QB[, source := SRC]; fwrite(QB, file.path(OUT, sprintf("p06_%s_dose_quartiles.csv", SRC)))
SP <- D[w_dens > 0, { m <- wq(D_b, w_dens, 0.5); hi <- D_b > m; w <- w_dens; mh <- sum(w[hi] * diff[hi]) / sum(w[hi]); ml <- sum(w[!hi] * diff[!hi]) / sum(w[!hi])
  u <- ifelse(hi, w * (diff - mh) / sum(w[hi]), -w * (diff - ml) / sum(w[!hi])); g <- tapply(u, pair, sum); G <- length(g)
  .(median_D = m, above = mh, below = ml, contrast = mh - ml, se_hac = hac_se(u, bx, by), se_pair = sqrt(sum(g^2) * G / max(G - 1, 1)), K_above = sum(hi), K_below = sum(!hi)) }, by = .(outcome, year)]
SP[, source := SRC]; fwrite(SP, file.path(OUT, sprintf("p06_%s_dose_split.csv", SRC)))
# pre vs post pooled slopes (year effects, pair clusters)
PP <- D[w_dens > 0, { r <- list(); for (per in c("pre 2013-16", "post 2018-24")) { z <- .SD[if (per == "pre 2013-16") year %in% 2013:2016 else year %in% 2018:2024]; if (nrow(z) < 20 || uniqueN(z$pair) < 3) next
    m <- feols(diff ~ D_b | year, z, weights = ~w_dens, cluster = ~pair); r[[per]] <- data.table(period = per, slope = coef(m)[["D_b"]], se_pair = se(m)[["D_b"]], K = nobs(m)) }; rbindlist(r) }, by = outcome]
PP[, source := SRC]; fwrite(PP, file.path(OUT, sprintf("p06_%s_dose_prepost.csv", SRC)))
cat("\ndose-response slopes on D_b (per pp of 2017 rate gap; density weights; HAC / pair-cluster SE):\n")
print(dcast(LIN[weighting == "dens", .(outcome, year, v = sprintf("%.3f (%.3f/%.3f)", slope, se_hac, se_pair))], outcome ~ year, value.var = "v"))
cat("\npooled pre / post slopes:\n"); print(dcast(PP[, .(outcome, period, v = sprintf("%.3f (%.3f)", slope, se_pair))], outcome ~ period, value.var = "v"))
cat("\nabove vs below median D_b, 2018-24 average contrast:\n"); print(SP[year >= 2018, .(contrast = round(mean(contrast), 4), se_hac = round(sqrt(mean(se_hac^2)), 4), median_D = round(median_D[1], 3)), by = outcome])
pl <- LIN[weighting == "dens"]; pl[, lab := factor(outcome, levels = MAIN)]
g <- ggplot(pl, aes(year, slope)) + geom_hline(yintercept = 0, colour = "grey50") + geom_vline(xintercept = REF, linetype = 2, colour = "grey70") + geom_errorbar(aes(ymin = slope - 1.96 * se_hac, ymax = slope + 1.96 * se_hac), width = 0.3) + geom_line() + geom_point(size = 1.2) +
  facet_wrap(~lab, scales = "free_y", ncol = 3) + theme_ptax(9) + labs(x = NULL, y = "slope of Delta_bt on D_b (per pp of 2017 rate gap)", title = sprintf("Dose-response of the border event-study coefficients on the point's 2017 rate discontinuity (%s)", SRC), subtitle = "D_b from the sign half, Delta_bt from the estimation half; density weights; 95% bars from the HAC along the boundary")
ggsave(file.path(OUT, sprintf("p06_%s_dose_slopes.png", SRC)), g, width = 11, height = 10, dpi = 150)
cat("done\n")
