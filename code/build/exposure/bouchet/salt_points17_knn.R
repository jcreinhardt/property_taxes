# SALT treatment at boundary points, adaptive windows (Bouchet; agreed with the user 2026-11-04). For every boundary point with
# a 2017 side sign: on each side, the up-to-KMAX nearest owner-occupied parcels of the same pair and line piece that lie within
# RMAX km of the point (distance in the plane of along-boundary position and perpendicular distance), i.e. 10,000 nearest
# intersected with 50 km. Local linear RD (rdrobust, triangular kernel, MSE-optimal bandwidth per point and outcome) of each
# outcome on the signed perpendicular distance (km, positive on the higher-2017-rate side); points need >= NMIN per side.
# Outcomes: d_k (after-deduction effective rate under 2018 minus 2017 law, pp of market value) and effnet2017_k, effnet2018_k,
# for market values k = 1 (2017 sale), 2 (indexed last sale), 3 (AV / fraction). Results appended per batch of points to
# ~/ptax_explore/salt17/out/salt_points17_knn.csv; progress in the job log.
suppressPackageStartupMessages({library(data.table); library(duckdb); library(rdrobust); library(parallel)})
KMAX <- as.integer(Sys.getenv("KMAX", "10000")); RMAX <- as.numeric(Sys.getenv("RMAX", "50")); NMIN <- as.integer(Sys.getenv("NMIN", "50"))
NT <- as.integer(Sys.getenv("SLURM_CPUS_PER_TASK", "4")); SC <- "/nfs/roberts/scratch/pi_csl53/jr2728/salt17"; OUT <- path.expand("~/ptax_explore/salt17/out")
GEO <- path.expand("~/ptax_repo/data/built/geo/border_points"); t0 <- Sys.time(); el <- function() round(as.numeric(difftime(Sys.time(), t0, units = "mins")), 1)
FO <- file.path(OUT, "salt_points17_knn.csv"); if (file.exists(FO)) file.remove(FO)
con <- dbConnect(duckdb()); q <- function(s) as.data.table(dbGetQuery(con, s))
ys <- c(paste0("d_", 1:3), paste0("effnet2017_", 1:3), paste0("effnet2018_", 1:3))
p <- q(sprintf("SELECT st, pair, seg_line, s_km, d_mi, %s FROM read_parquet('%s/salt_parcels17.parquet') WHERE d_mi IS NOT NULL AND s_km IS NOT NULL AND isfinite(s_km) AND isfinite(d_mi)", paste(ys, collapse = ", "), SC))
p[, y_km := 1.609344 * d_mi]
pts <- merge(q(sprintf("SELECT pt, pair, seg_line, arc_km FROM read_parquet('%s/points.parquet')", GEO)),
             q(sprintf("SELECT pt, hi_state FROM read_parquet('%s/points_sign.parquet') WHERE hi_state IS NOT NULL", GEO)), by = "pt")
cat(sprintf("[%.1f] parcels %s | signed points %d\n", el(), format(nrow(p), big.mark = ","), nrow(pts)))
# neighbour search without a tree: per point, the line's parcels within RMAX km along the boundary (binary search on the
# sorted arc position), then the up-to-KMAX nearest per side among those within RMAX km in the plane
setkey(p, pair, seg_line, s_km)
WIN <- list()
fit_point <- function(ptid) { b <- pts[pt == ptid]
  x <- p[.(b$pair, b$seg_line), nomatch = NULL][s_km >= b$arc_km - RMAX & s_km <= b$arc_km + RMAX]
  x[, dist := sqrt((s_km - b$arc_km)^2 + y_km^2)]; x <- x[dist <= RMAX]
  x[, hi := st == b$hi_state]; setorder(x, dist); x <- x[, head(.SD, KMAX), by = hi]
  x[, rr := fifelse(hi, y_km, -y_km)]
  w <- x[, .(n = .N, radius = max(dist)), by = hi][, pt := ptid]
  out <- rbindlist(lapply(ys, function(y) { z <- x[is.finite(get(y))]; nl <- sum(z$rr < 0); nr <- sum(z$rr > 0)
    o <- data.table(pt = ptid, outcome = y, n_lo_window = nl, n_hi_window = nr, radius_lo = w[hi == FALSE, radius][1], radius_hi = w[hi == TRUE, radius][1])
    if (nl < NMIN || nr < NMIN) return(o)
    f <- tryCatch(rdrobust(z[[y]], z$rr, c = 0, kernel = "triangular", bwselect = "mserd"), error = function(e) NULL)
    if (is.null(f)) return(o)
    o[, `:=`(est = f$coef[1], se = f$se[1], est_rbc = f$coef[3], se_rbc = f$se[3], h = f$bws[1, 1], n_lo = f$N_h[1], n_hi = f$N_h[2])] }), fill = TRUE)
  out }
ids <- pts$pt
B <- split(ids, ceiling(seq_along(ids) / 200))
for (k in seq_along(B)) { r <- rbindlist(mclapply(B[[k]], fit_point, mc.cores = NT), fill = TRUE)
  fwrite(r, FO, append = file.exists(FO)); cat(sprintf("[%.1f] batch %d of %d done (%d points)\n", el(), k, length(B), length(B[[k]]))) }
R <- fread(FO)
s <- R[is.finite(est), .(points = .N, mean = mean(est), p10 = quantile(est, .1), p25 = quantile(est, .25), p50 = median(est), p75 = quantile(est, .75), p90 = quantile(est, .9), h_med = median(h)), by = outcome]
print(s[, lapply(.SD, function(z) if (is.numeric(z)) round(z, 3) else z)])
cat(sprintf("done [%.1f min]\n", el()))
