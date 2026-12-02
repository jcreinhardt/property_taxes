# code/designs/border_parcel/03b_point_deltas.R
# Point x year discontinuities for all outcomes, as a small CSV for work off the cluster (the full fits_<src>.parquet stays there).
# Usage: Rscript code/designs/border_parcel/03b_point_deltas.R <source>      (after 03)
# delta = m^+ - m^- = high-side minus low-side intercept of the fixed-bandwidth (h_B) local-linear fit (deg 1, a1) on all parcels
#   (smp "all"); n_eff_min = the smaller side's Kish effective n of the kernel weights; n_raw_lo / n_raw_hi = units in the kernel
#   window per side; supp = both sides have >= the floor (30 sale events / 200 parcel-years) in 2016-17 combined, the support rule of 03;
#   w_dens, w_unif = the point weights; D_b, se_D, hi_state = the sign half's 2017 effective-rate discontinuity and high side (00).
# Output: output/designs/border_parcel/p03_<src>_point_deltas.csv
source("code/R/paths.R"); source("code/designs/border_parcel/bp_common.R")
suppressPackageStartupMessages({library(data.table); library(DBI)})
SRC <- commandArgs(TRUE)[1]; if (is.na(SRC)) stop("source?"); OUT <- out_dir("designs/border_parcel"); UD <- src_dir(SRC)
F <- dq(sprintf("SELECT pt, H, \"year\", outcome, n_raw, n_eff, a1 FROM '%s' WHERE rule = 'fixed' AND smp = 'all'", file.path(UD, sprintf("fits_%s.parquet", SRC))))
d <- dcast(F, pt + year + outcome ~ H, value.var = c("a1", "n_eff", "n_raw"))
d <- d[, .(pt, year, outcome, delta = a1_1 - a1_0, n_eff_min = pmin(n_eff_0, n_eff_1), n_raw_lo = n_raw_0, n_raw_hi = n_raw_1)]
nmin <- function(o) ifelse(grepl("_d$", o) | o %in% unlist(IND_OUT), NMIN_IND, NMIN_EV)
s <- d[year %in% c(2016, 2017), .(lo = sum(n_raw_lo, na.rm = TRUE), hi = sum(n_raw_hi, na.rm = TRUE)), by = .(pt, outcome)][, supp := as.integer(lo >= nmin(outcome) & hi >= nmin(outcome))]
d <- merge(d, s[, .(pt, outcome, supp)], by = c("pt", "outcome"), all.x = TRUE)
w <- dq(sprintf("SELECT p.pt, p.w_dens, g.len_km w_unif FROM '%s' p JOIN '%s' g USING (pt)", file.path(UD, sprintf("points_%s.parquet", SRC)), file.path(GEO, "points.parquet")))
sg <- dq(sprintf("SELECT pt, pair, D_b, se_D, hi_state FROM '%s'", file.path(GEO, sprintf("points_sign%s.parquet", sub("^[^_]*", "", SRC)))))
d <- merge(merge(d, w, by = "pt", all.x = TRUE), sg, by = "pt", all.x = TRUE)
d <- d[is.finite(delta)]; setorder(d, outcome, pt, year)
for (v in c("delta", "n_eff_min", "w_dens", "w_unif", "D_b", "se_D")) set(d, j = v, value = signif(d[[v]], 5))
setcolorder(d, c("pt", "pair", "year", "outcome", "delta", "n_eff_min", "n_raw_lo", "n_raw_hi", "supp", "w_dens", "w_unif", "D_b", "se_D", "hi_state"))
fwrite(cbind(source = SRC, d), file.path(OUT, sprintf("p03_%s_point_deltas.csv", SRC)))
cat("point deltas:", nrow(d), "rows,", uniqueN(d$pt), "points,", uniqueN(d$outcome), "outcomes\n"); print(d[supp == 1 & year == REF, .(points = .N, mean_delta = mean(delta), wmean_delta = weighted.mean(delta, w_dens)), by = outcome])
