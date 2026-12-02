# Point x year border discontinuities for the laptop sources, with the estimator and windows of 10_point_year_rd.R (pyrd_fns.R:
# up to KMAX nearest units per side within RMAX km, local linear, own closed-form IK bandwidth, HC1 SE) and its signed points
# (points_sign.parquet as on Bouchet, SIGNF), estimation half (HALF_OUT = 1) of the source's units (00_points.R <source>).
#   dataaxle  household turnover at the address (ind_hh_turnover_<year> of units_dataaxle.parquet, 2013-2023): levels (hh_turnover)
#             and within-address changes since 2017 (hh_turnover_d), as the ind family on Bouchet (src = "da").
#   altos     log asking rent per listing-year (events_altos.parquet, 2012-2024); the window is re-drawn each year from that year's
#             listings, as the ev family (src = "altos").
#   acs, district, soi   area units (01b_area_units.R; user, 2026-11-06): tracts, school districts and ZIPs at a point inside
#             their polygon, all units (no half split: their outcomes do not come from the parcels that set the sign and T_b),
#             every outcome column of events_<source>.parquet, window per year as altos, floor NMIN = 10 units per side.
# Usage: [NPTS=n] [SIGNF=...] [NMIN=n] Rscript code/designs/border_parcel/10b_point_year_rd_local.R <dataaxle|altos|acs|district|soi>
# Output (resumable, appended per batch of points): data/built/<source>/border_units/pointyear_rd_<source>.csv
source("code/R/paths.R"); source("code/designs/border_parcel/bp_common.R")
suppressPackageStartupMessages({library(data.table); library(parallel)})
SRC <- commandArgs(TRUE)[1]; stopifnot(SRC %in% c("dataaxle", "altos", "acs", "district", "soi")); AREA <- SRC %in% c("acs", "district", "soi")
KMAX <- 10000L; RMAX <- 50; NMIN <- as.integer(Sys.getenv("NMIN", if (AREA) "10" else "50")); VAL <- 0; HO <- as.integer(Sys.getenv("HALF_OUT", "1"))
NT <- as.integer(Sys.getenv("NT", "8")); NPTS <- as.integer(Sys.getenv("NPTS", "0")); setDTthreads(NT)
source("code/designs/border_parcel/pyrd_fns.R")
FO <- file.path(src_dir(SRC), Sys.getenv("FOUT", sprintf("pointyear_rd_%s.csv", SRC)))
SIGNF <- Sys.getenv("SIGNF", file.path(GEO, "points_sign.parquet"))
t0 <- Sys.time(); el <- function() round(as.numeric(difftime(Sys.time(), t0, units = "mins")), 1)
pos <- sprintf("(SELECT uid, st, pair, seg_line, s_km, 1.609344 * d_mi AS y_km FROM read_parquet('%s') WHERE %s pair IS NOT NULL AND isfinite(s_km) AND isfinite(d_mi))", points_file(SRC), if (AREA) "" else sprintf("half = %d AND", HO))
if (SRC == "dataaxle") { YD <- 2013:2023
  U <- dq(sprintf("SELECT p.*, %s FROM %s p JOIN read_parquet('%s') u USING (uid)", paste(sprintf("u.ind_hh_turnover_%d AS t%d", YD, YD), collapse = ", "), pos, units_file(SRC)))
} else if (SRC == "altos") { YD <- 2012:2024; EVV <- "log_rent"
  U <- dq(sprintf("SELECT p.*, e.year::INT AS year, e.log_rent FROM read_parquet('%s') e JOIN %s p USING (uid) WHERE e.year BETWEEN 2012 AND 2024 AND isfinite(e.log_rent)", events_file(SRC), pos))
} else { YD <- 2012:2024; EVV <- setdiff(dq(sprintf("DESCRIBE SELECT * FROM read_parquet('%s')", events_file(SRC)))$column_name, c("uid", "year"))
  U <- dq(sprintf("SELECT p.*, e.* EXCLUDE (uid, year), e.year::INT AS year FROM read_parquet('%s') e JOIN %s p USING (uid) WHERE e.year BETWEEN 2012 AND 2024", events_file(SRC), pos)) }
setkey(U, pair, seg_line, s_km)
pts <- merge(dq(sprintf("SELECT pt, pair, seg_line, arc_km FROM read_parquet('%s/points.parquet')", GEO)),
             dq(sprintf("SELECT pt, hi_state FROM read_parquet('%s') WHERE hi_state IS NOT NULL", SIGNF)), by = "pt")
cat(sprintf("[%.1f] %s: %s rows (%s) | signed points %d | floor %d units per side\n", el(), SRC, format(nrow(U), big.mark = ","), if (AREA) "all units" else paste("half", HO), nrow(pts), NMIN))
fit_point <- function(ptid) { setDTthreads(1L); b <- pts[pt == ptid]; out <- list()
  add <- function(src, outcome, year, x, y) { r <- rd(y, x$rr); out[[length(out) + 1]] <<- c(list(pt = ptid, src = src, outcome = outcome, year = year,
    r_lo = suppressWarnings(max(x$dist[!x$hi])), r_hi = suppressWarnings(max(x$dist[x$hi]))), r) }
  if (SRC == "dataaxle") { x <- win(U, b)
    if (nrow(x) >= 2 * NMIN) for (t in YD) { add("da", "hh_turnover", t, x, x[[paste0("t", t)]])
      if (t != 2017) add("da", "hh_turnover_d", t, x, x[[paste0("t", t)]] - x$t2017) }
  } else { xe <- U[.(b$pair, b$seg_line), nomatch = NULL][s_km >= b$arc_km - RMAX & s_km <= b$arc_km + RMAX]
    for (t in YD) { xt <- xe[year == t]; if (nrow(xt) < 2 * NMIN) next
      xt[, dist := sqrt((s_km - b$arc_km)^2 + y_km^2)]; xt <- xt[dist <= RMAX]; xt[, hi := st == b$hi_state]; setorder(xt, dist)
      xt <- xt[, head(.SD, KMAX), by = hi]; xt[, rr := fifelse(hi, y_km, -y_km)]; for (v in EVV) add(SRC, v, t, xt, xt[[v]]) } }
  rbindlist(out) }
ids <- pts$pt; if (NPTS > 0) { set.seed(7); ids <- sample(ids, NPTS) }
if (file.exists(FO) && NPTS == 0) { done <- unique(fread(FO, select = "pt")$pt); ids <- setdiff(ids, done); cat("resuming:", length(done), "points done,", length(ids), "left\n") }
B <- split(ids, ceiling(seq_along(ids) / (NT * 6)))
for (k in seq_along(B)) { t1 <- Sys.time()
  r <- mclapply(B[[k]], function(i) tryCatch(fit_point(i), error = function(e) data.table(pt = i, src = "error", outcome = conditionMessage(e))), mc.cores = NT, mc.preschedule = FALSE)
  r <- rbindlist(r, fill = TRUE); fwrite(r, FO, append = file.exists(FO))
  cat(sprintf("[%.1f] batch %d/%d: %d points, %d fits (%d with estimates, %d errors) in %.1f min\n", el(), k, length(B), length(B[[k]]), nrow(r), sum(is.finite(r$est)),
              sum(r$src == "error"), as.numeric(difftime(Sys.time(), t1, units = "mins")))) }
cat(sprintf("done [%.1f min]\n", el()))
