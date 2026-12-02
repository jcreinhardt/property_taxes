# Distribution across boundary points of the narrowing of the cross-border gap as a share of the initial gap.
# Input: point x year discontinuities (high minus low side intercepts of the fixed-bandwidth local fits of 03, all parcels),
#   pulled from SOM fits_<src>.parquet into a CSV (PTDELTA). Base gap = mean of 2016-17; post = mean of 2022-24; share =
#   (post - base) / base for points with a base gap above a floor and >= 30 effective units per side in every year used.
#   Because the base enters numerator and denominator, its noise pushes the share toward -1 for small gaps (regression to the
#   mean); the slope of (post - base) on the 2013-15 gap, measured in other years, is the noise-robust average share.
suppressPackageStartupMessages({library(data.table); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/border_parcel")
d <- fread(Sys.getenv("PTDELTA"), na.strings = c("NULL", "NA", ""))
w <- dcast(d, pt + outcome + w_dens ~ year, value.var = c("delta", "n_eff_min"))
w[, `:=`(base = (delta_2016 + delta_2017) / 2, post = (delta_2022 + delta_2023 + delta_2024) / 3, early = (delta_2013 + delta_2014 + delta_2015) / 3,
         nmin = pmin(n_eff_min_2016, n_eff_min_2017, n_eff_min_2022, n_eff_min_2023, n_eff_min_2024))]
FLOOR <- c(eff_rate = 0.25, log_eff = 0.10)
w <- w[is.finite(base) & is.finite(post) & nmin >= 30][base > FLOOR[outcome]]
w[, share := (post - base) / base]
q <- function(x, wt) { o <- order(x); cw <- cumsum(wt[o]) / sum(wt); sapply(c(.1, .25, .5, .75, .9), function(p) x[o][which(cw >= p)[1]]) }
S <- w[, { qs <- q(share, w_dens)
  sl <- if (sum(is.finite(early)) > 20) coef(lm(I(post - base) ~ early, .SD[is.finite(early)], weights = w_dens))[2] else NA_real_
  .(points = .N, base_mean = weighted.mean(base, w_dens), post_mean = weighted.mean(post, w_dens), share_of_means = weighted.mean(post - base, w_dens) / weighted.mean(base, w_dens),
    p10 = qs[1], p25 = qs[2], p50 = qs[3], p75 = qs[4], p90 = qs[5], sh_narrow = weighted.mean(share < 0, w_dens), sh_closed_half = weighted.mean(share < -0.5, w_dens),
    sh_reversed = weighted.mean(share < -1, w_dens), slope_on_early = sl) }, by = outcome]
fwrite(S, file.path(OUT, "p05d_gap_narrowing_share.csv")); fwrite(w, file.path(OUT, "p05d_gap_narrowing_points.csv")); print(S[, lapply(.SD, function(z) if (is.numeric(z)) round(z, 3) else z)])
pl <- w[, .(outcome = fifelse(outcome == "eff_rate", sprintf("effective rate (base gap > %.2f pp)", FLOOR[["eff_rate"]]), sprintf("log effective rate (base gap > %.2f)", FLOOR[["log_eff"]])), share, w_dens)]
g <- ggplot(pl, aes(share, weight = w_dens)) + geom_histogram(binwidth = 0.1, boundary = 0, fill = "#2166ac") + geom_vline(xintercept = 0, colour = "grey40") + geom_vline(xintercept = -1, linetype = 2, colour = "grey40") +
  facet_wrap(~outcome, ncol = 2, scales = "free_y") + coord_cartesian(xlim = c(-2.5, 1.5)) + theme_ptax(9) +
  labs(x = "change in the gap, 2016-17 to 2022-24, as a share of the 2016-17 gap (-1 = gap closed)", y = "boundary points, weighted by 2016 density",
       title = "How much of the cross-border gap closed, by boundary point", subtitle = "pointwise local fits, all parcels; pre-fix side signs (estimated on the same parcels)")
ggsave(file.path(OUT, "p05d_gap_narrowing_share.png"), g, width = 8, height = 4, dpi = 150)
