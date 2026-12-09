# Distribution of the SALT treatment across boundary points: at each boundary point, two local border RDs on 2017 arm's-length
# sales, one of the after-deduction effective rate under 2017 federal law and one under 2018 law (same parcels, same imputed
# owners); the treatment is T_b = delta_b(2018 law) - delta_b(2017 law), the change in the cross-border gap in after-deduction
# rates that the TCJA deduction changes alone imply. Point estimates only (no shrinkage).
# Inputs: data/built/corelogic/border_units/treat17/sales17.parquet (SOM ~/ptax_explore/treat17/ext.sql: 2017 sales within 15 mi,
#   price, bill of t-1 and t, tract, fips, pair, line piece, arc position, distance, side), data/built/geo/border_points/
#   points.parquet and points_sign.parquet (side with the higher 2017 effective rate per point), and the imputation of
#   code/build/exposure/10_parcel_net_rate.R (sourced as a library: matched ACS 2017 owners, TAXSIM 2017 and 2018 law).
# Parcels per point and side: at most NPS (default 100) random sales within H km; local linear, triangular kernel, bandwidth H
#   (default 8 km) on each side; points need >= 30 sales on each side.
# Outputs: output/designs/border_parcel/p08_salt_treatment_points.csv, figures p08_*.png; data/built/corelogic/border_units/
#   treat17/salt_parcels17.parquet (the imputed parcels).
Sys.setenv(MODE = "lib"); source("code/build/exposure/10_parcel_net_rate.R")
suppressPackageStartupMessages({library(data.table); library(ggplot2)})
OUTD <- out_dir("designs/border_parcel"); TD <- file.path(DATA, "built/corelogic/border_units/treat17")
H <- as.numeric(Sys.getenv("H", "8")); NPS <- as.integer(Sys.getenv("NPS", "100")); K <- as.integer(Sys.getenv("KDRAW", "10")); set.seed(20261104)
BILL <- Sys.getenv("BILL", "m1")   # m1: bill of 2016 over the 2017 price (as the eff_rate outcome); t: bill of 2017
s <- dq(sprintf("SELECT * FROM read_parquet('%s')", file.path(TD, "sales17.parquet")))
pts <- dq(sprintf("SELECT * FROM read_parquet('%s')", file.path(DATA, "built/geo/border_points/points.parquet")))
sg <- dq(sprintf("SELECT pt, hi_state, D_b FROM read_parquet('%s')", file.path(DATA, "built/geo/border_points/points_sign.parquet")))
# nearest point on the parcel's own line piece by arc position; signed distance in km, positive on the high-rate side
s[, `:=`(B = if (BILL == "m1") bill_m1 else eff_rate_t * price / 100, V = price)]
s <- s[is.finite(B) & B > 0 & V > 0]
setkey(pts, pair, seg_line, arc_km); s[, arc_km := s_km]
s <- pts[, .(pair, seg_line, arc_km, pt)][s, on = .(pair, seg_line, arc_km), roll = "nearest"]
s <- merge(s, sg, by = "pt")
s[, r := 1.609344 * d_mi * fifelse(st == hi_state, 1, -1)]
s <- s[abs(r) <= H]
cat("2017 sales within", H, "km of a signed point:", nrow(s), "| points:", uniqueN(s$pt), "\n")
# sample at most NPS per point and side, keep points with >= 30 per side
s[, side := r > 0]; s <- s[, if (.N > NPS) .SD[sample(.N, NPS)] else .SD, by = .(pt, side)]
ok <- s[, .N, by = .(pt, side)][, .(ok = all(N >= 30) & .N == 2), by = pt][ok == TRUE, pt]; s <- s[pt %in% ok]
cat("points with >= 30 sales per side:", length(ok), "| parcels to impute:", nrow(s), "\n")
# imputation: after-deduction rates under 2017 and 2018 law (ACS 2017 owners, K value-nearest draws)

p <- s[, .(pid = uid, V, B, zip = NA_character_, fips, tract)]
r <- simulate(p, 2017L, c(2017L, 2018L), soi_cells(2017L))
w <- dcast(r, pid + eff ~ law, value.var = c("eff_net", "item", "mrate"))
s <- merge(s, w, by.x = "uid", by.y = "pid")
pq(s, file.path(TD, "salt_parcels17.parquet"))
# local linear RD per point: intercept on each side, triangular kernel in r
llr <- function(r, y) { k <- pmax(0, 1 - abs(r) / H); hi <- r > 0
  side <- function(m) { X <- cbind(1, r[m]); W <- k[m]; b <- solve(crossprod(X, X * W), crossprod(X, y[m] * W)); b[1] }
  side(hi) - side(!hi) }
R <- s[, .(n_hi = sum(r > 0), n_lo = sum(r <= 0), D_b = D_b[1], pair = pair[1],
           d_gross = llr(r, eff), d_net17 = llr(r, eff_net_2017), d_net18 = llr(r, eff_net_2018),
           d_item17 = llr(r, item_2017), d_item18 = llr(r, item_2018), mean_eff = mean(eff)), by = pt]
R[, T_b := d_net18 - d_net17]
fwrite(R, file.path(OUTD, "p08_salt_treatment_points.csv"))
q <- function(x) round(quantile(x, c(.1, .25, .5, .75, .9), na.rm = TRUE), 3)
cat("\npoints:", nrow(R), "\n gross-rate jump  p10/25/50/75/90:", q(R$d_gross), "\n net jump 2017 law:", q(R$d_net17), "\n net jump 2018 law:", q(R$d_net18),
    "\n T_b = 2018 - 2017:", q(R$T_b), "| mean", round(mean(R$T_b), 3), "| share > 0:", round(mean(R$T_b > 0), 3),
    "\n corr(T_b, gross jump):", round(cor(R$T_b, R$d_gross), 3), "| slope of T_b on gross jump:", round(coef(lm(T_b ~ d_gross, R))[2], 3), "\n")
pl <- melt(R[, .(pt, `gross rate` = d_gross, `after deduction, 2017 law` = d_net17, `after deduction, 2018 law` = d_net18)], id.vars = "pt")
g1 <- ggplot(pl, aes(value, fill = variable)) + geom_histogram(bins = 60, alpha = 0.55, position = "identity") + geom_vline(xintercept = 0, colour = "grey40") +
  theme_ptax(9) + scale_fill_manual(values = c("grey50", "#2166ac", "#b2182b")) + coord_cartesian(xlim = quantile(pl$value, c(.01, .99))) +
  labs(x = "2017 discontinuity at the boundary point, high-rate minus low-rate side (pp of price)", y = "boundary points", fill = NULL,
       title = "Cross-border gaps in effective property tax rates at boundary points, 2017 sales", subtitle = sprintf("local linear, triangular kernel, h = %g km; %d points with >= 30 sales per side (at most %d sampled per side)", H, nrow(R), NPS))
ggsave(file.path(OUTD, "p08_gap_distributions.png"), g1, width = 7.5, height = 4.5, dpi = 150)
g2 <- ggplot(R, aes(T_b)) + geom_histogram(bins = 60, fill = "#b2182b") + geom_vline(xintercept = 0, colour = "grey40") + theme_ptax(9) +
  coord_cartesian(xlim = quantile(R$T_b, c(.01, .99))) +
  labs(x = "T_b: change in the after-deduction gap from 2017 to 2018 federal law (pp of price)", y = "boundary points",
       title = "SALT treatment at boundary points: what the TCJA deduction changes alone do to the cross-border gap",
       subtitle = "point estimates without shrinkage; same 2017 parcels and imputed owners under both laws")
ggsave(file.path(OUTD, "p08_treatment_distribution.png"), g2, width = 7.5, height = 4.5, dpi = 150)
g3 <- ggplot(R, aes(d_gross, T_b)) + geom_hline(yintercept = 0, colour = "grey60") + geom_point(alpha = 0.3, size = 0.8) + geom_smooth(method = "lm", colour = "#2166ac", se = FALSE) +
  theme_ptax(9) + coord_cartesian(xlim = quantile(R$d_gross, c(.01, .99)), ylim = quantile(R$T_b, c(.01, .99))) +
  labs(x = "2017 gross effective-rate gap (pp)", y = "T_b (pp)", title = "SALT treatment against the 2017 effective-rate gap, by boundary point")
ggsave(file.path(OUTD, "p08_treatment_vs_gap.png"), g3, width = 6, height = 4.5, dpi = 150)
cat("done:", format(Sys.time()), "\n")
