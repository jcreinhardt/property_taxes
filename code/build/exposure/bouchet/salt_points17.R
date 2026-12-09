# Step 7-8 of the parcel-level SALT treatment (Bouchet). Boundary points are sampled by drawing NHOME owner-occupied parcels
# within 10 miles of a state line at random and taking each one's nearest boundary point (same pair and line piece, nearest
# arc position). At each sampled point: local linear RD (rdrobust, triangular kernel, MSE-optimal bandwidth chosen per point
# and outcome, bwselect = "mserd") of each outcome on the signed perpendicular distance (km, positive on the side with the
# higher 2017 effective rate from points_sign.parquet), on the owner-occupied parcels of the same line piece within WIN km
# along the boundary and 10 miles across; points need >= NMIN parcels per side.
# Outcomes (from salt_parcels17.parquet): d_k = after-deduction effective rate under 2018 law minus under 2017 law (pp of
# market value), effnet2017_k, effnet2018_k, for market values k = 1 (2017 sale), 2 (indexed last sale), 3 (AV / fraction).
# Output: ~/ptax_explore/salt17/out/salt_points17.csv (one row per point x outcome: estimate, se, h, n per side).
suppressPackageStartupMessages({library(data.table); library(duckdb); library(rdrobust); library(parallel)})
NHOME <- as.integer(Sys.getenv("NHOME", "2000")); WIN <- as.numeric(Sys.getenv("WIN", "10")); NMIN <- as.integer(Sys.getenv("NMIN", "50")); set.seed(20261104)
NT <- as.integer(Sys.getenv("SLURM_CPUS_PER_TASK", "4")); SC <- "/nfs/roberts/scratch/pi_csl53/jr2728/salt17"; OUT <- path.expand("~/ptax_explore/salt17/out")
GEO <- path.expand("~/ptax_repo/data/built/geo/border_points"); t0 <- Sys.time(); el <- function() round(as.numeric(difftime(Sys.time(), t0, units = "mins")), 1)
con <- dbConnect(duckdb()); q <- function(s) as.data.table(dbGetQuery(con, s))
ys <- c(paste0("d_", 1:3), paste0("effnet2017_", 1:3), paste0("effnet2018_", 1:3))
p <- q(sprintf("SELECT clip, st, pair, seg_line, s_km, d_mi, %s FROM read_parquet('%s/salt_parcels17.parquet') WHERE d_mi <= 10", paste(ys, collapse = ", "), SC))
pts <- q(sprintf("SELECT pt, pair, seg_line, arc_km FROM read_parquet('%s/points.parquet')", GEO))
sg <- q(sprintf("SELECT pt, hi_state FROM read_parquet('%s/points_sign.parquet') WHERE hi_state IS NOT NULL", GEO))
pts <- merge(pts, sg, by = "pt")
# nearest signed point for each parcel (same pair and line piece)
setkey(pts, pair, seg_line, arc_km); p[, arc_km := s_km]
p <- pts[, .(pair, seg_line, arc_km, pt, hi_state)][p, on = .(pair, seg_line, arc_km), roll = "nearest"]
p <- p[!is.na(pt)][, r := 1.609344 * d_mi * fifelse(st == hi_state, 1, -1)]
cat(sprintf("[%.1f] owner parcels within 10 mi with a signed point: %s\n", el(), format(nrow(p), big.mark = ",")))
# sample homes -> their nearest points
draw <- p[sample(.N, NHOME), unique(pt)]
cat(sprintf("sampled homes: %d -> distinct points: %d\n", NHOME, length(draw)))
pts_d <- pts[pt %in% draw]
setkey(p, pair, seg_line)
fit_point <- function(i) { b <- pts_d[i]
  x <- p[.(b$pair, b$seg_line), nomatch = NULL][abs(s_km - b$arc_km) <= WIN]
  x[, rr := 1.609344 * d_mi * fifelse(st == b$hi_state, 1, -1)]
  rbindlist(lapply(ys, function(y) { z <- x[is.finite(get(y))]; nl <- sum(z$rr < 0); nr <- sum(z$rr >= 0)
    if (nl < NMIN || nr < NMIN) return(data.table(pt = b$pt, pair = b$pair, outcome = y, est = NA_real_, se = NA_real_, h = NA_real_, n_lo = nl, n_hi = nr))
    f <- tryCatch(rdrobust(z[[y]], z$rr, c = 0, kernel = "triangular", bwselect = "mserd"), error = function(e) NULL)
    if (is.null(f)) return(data.table(pt = b$pt, pair = b$pair, outcome = y, est = NA_real_, se = NA_real_, h = NA_real_, n_lo = nl, n_hi = nr))
    data.table(pt = b$pt, pair = b$pair, outcome = y, est = f$coef[1], se = f$se[1], est_rbc = f$coef[3], se_rbc = f$se[3], h = f$bws[1, 1], n_lo = f$N_h[1], n_hi = f$N_h[2]) }), fill = TRUE) }
R <- rbindlist(mclapply(seq_len(nrow(pts_d)), fit_point, mc.cores = NT), fill = TRUE)
fwrite(R, file.path(OUT, "salt_points17.csv"))
s <- R[is.finite(est), .(points = .N, mean = mean(est), p10 = quantile(est, .1), p25 = quantile(est, .25), p50 = median(est), p75 = quantile(est, .75), p90 = quantile(est, .9), h_med = median(h)), by = outcome]
print(s[, lapply(.SD, function(z) if (is.numeric(z)) round(z, 3) else z)])
cat(sprintf("done [%.1f min]\n", el()))
