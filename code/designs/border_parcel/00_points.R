# code/designs/border_parcel/00_points.R
# Boundary grid and the geometry of units (text/notes/border_parcel_rd_design.md §1, §3, §4, §9; skill boundary-rd).
# Usage (from the repository root):
#   Rscript code/designs/border_parcel/00_points.R              geometry only (cached in data/built/geo/border_points/)
#   Rscript code/designs/border_parcel/00_points.R corelogic    geometry of data/built/corelogic/border_units/units_corelogic.parquet
#   Rscript code/designs/border_parcel/00_points.R altos        same for any other source (bp_common.R: src_dir; "_1pct" suffix = test)
# A. Geometry (cached): every pair of touching contiguous-US states (+ DC) in TIGER cb 2020 (500k) on the Albers equal-area
#    projection EPSG 5070; the shared line = intersection of the two state boundaries (200 m buffer, as border_rd/41), merged,
#    fragments < 2 km dropped; a deterministic grid of boundary points beta_k every 5 km (arc position s_b, length represented);
#    the line densified to vertices every 200 m (exact perpendicular distances and arc positions); the list of 0.05-degree
#    lat/lon cells within 35 mi + 4 km of any line (the prefilter of build/corelogic/som/m_border_parcels.sql).
# B. Geometry of a source's units: units of state S -> nearest vertex (FNN k-d tree) among the lines of pairs containing S
#    (own-state assignment, as build/geo/07; coordinates projected with the closed-form Albers of bp_common.R) -> exact perpendicular distance d to the two segments at that vertex and the arc
#    position s of the foot point -> the pair and line piece. Units whose nearest vertex is a line end and that lie > 5 km
#    beyond it along the outward tangent are dropped (41's ENDFIX: NYC on NJ-NY), as are units > 30 mi from the line.
#    No unit is assigned to one point: it enters every point of its line piece within the along-boundary kernel (02/03).
#    half = parity of the last md5 hex digit of uid: 0 = sign half (D_b below), 1 = estimation half (dose-response, 06). (hash(uid) % 2
#    put 99.98% of clips in half 0 in the first run: DuckDB string-hash low bits are degenerate on numeric strings.)
# C. Side sign per point, set once from CoreLogic (source corelogic*, or when points_sign is missing): the 2017 effective-rate
#    discontinuity D_b at each point on the sign half's 2017 sale events, local linear in d per side, triangular kernels
#    along the boundary (15 km) and across it (Kish-n ladder 5 -> 30 mi until >= 30 effective sales per side); hi_state = the
#    state with the higher fitted rate at the line. At fit time H_ib = 1[st_i == hi_state_b]; r_ib = +d on the high side.
# D. Point weights per source: w_dens = 2016 density of units per km of boundary at b (units with first_year <= 2016 where the
#    source has it, within 10 mi of the line, triangular along-kernel of 10 km: sum K / 10 km), fixed, never the RD bandwidth.
# Outputs: data/built/geo/border_points/{points.parquet, vertices.parquet, grid_cells_35mi.csv, pairs.csv, lines.rds, points_sign[_<suffix>].parquet};
#   src_dir/units_<source>_points.parquet (uid, st, fips, pair, seg_line, s_km, d_mi, side_a, half); src_dir/points_<source>.parquet (pt, w_dens, n_10mi);
#   output/designs/border_parcel/p00_<source>_assignment.csv, p00_<source>_points_sign.csv (+ .png).
source("code/R/paths.R"); source("code/designs/border_parcel/bp_common.R")
suppressPackageStartupMessages({library(data.table); library(FNN); library(ggplot2)}); options(width = 220)   # sf only for the cached geometry (part A), never on the cluster
SRC <- commandArgs(TRUE)[1]; if (is.na(SRC)) SRC <- ""
OUT <- out_dir("designs/border_parcel"); dir.create(GEO, showWarnings = FALSE, recursive = TRUE)
STEP <- 5000; VSTEP <- 200; ENDEXT <- 5000; PRE_MI <- 35; CELL <- 0.05; HS_SIGN <- 15; HW_DENS <- 10; DMAX_DENS <- 10
t0 <- Sys.time(); el <- function() sprintf("[%.1f min]", as.numeric(difftime(Sys.time(), t0, units = "mins")))
wpq <- function(d, f) { con <- db_mem(); on.exit(DBI::dbDisconnect(con, shutdown = TRUE)); duckdb::duckdb_register(con, "d", d); DBI::dbExecute(con, sprintf("COPY d TO '%s' (FORMAT parquet, COMPRESSION zstd)", f)) }
rpq <- function(sql) dq(sql)

## A. geometry --------------------------------------------------------------------------------------------------------------
PTS <- file.path(GEO, "points.parquet"); VTX <- file.path(GEO, "vertices.parquet")
if (!file.exists(PTS) || !file.exists(VTX)) { suppressPackageStartupMessages(library(sf))
  TIG <- path.expand("~/Library/Caches/tigris"); st <- st_read(file.path(TIG, "cb_2020_us_state_500k.shp"), quiet = TRUE)
  st <- st_make_valid(st_transform(st[!st$STUSPS %in% c("AK", "HI", "PR", "VI", "GU", "MP", "AS"), ], 5070)); bd <- st_boundary(st)
  tch <- st_intersects(st, sparse = FALSE); pairs <- data.table(which(tch & upper.tri(tch), arr.ind = TRUE))[, .(a = st$STUSPS[row], b = st$STUSPS[col])]
  pairs[, `:=`(st_a = pmin(a, b), st_b = pmax(a, b))][, pair := paste0(st_a, "-", st_b)][, c("a", "b") := NULL]; setorder(pairs, pair)
  bp <- list(); vt <- list(); lines <- list()
  for (i in seq_len(nrow(pairs))) { p <- pairs$pair[i]; ia <- which(st$STUSPS == pairs$st_a[i]); ib <- which(st$STUSPS == pairs$st_b[i])
    x <- suppressWarnings(st_intersection(st_buffer(bd[ia, ], 200), bd[ib, ])); if (!nrow(x)) next
    g <- st_union(st_geometry(x)); if (st_geometry_type(g) == "GEOMETRYCOLLECTION") g <- st_collection_extract(g, "LINESTRING")
    ls <- st_cast(st_sfc(st_line_merge(st_cast(g, "MULTILINESTRING")), crs = 5070), "LINESTRING"); L <- as.numeric(st_length(ls)); keep <- L >= 2000; ls <- ls[keep]; L <- L[keep]; if (!length(L)) next
    off <- cumsum(c(0, L))[seq_along(L)]; lines[[p]] <- ls
    for (j in seq_along(L)) { pos <- if (L[j] < STEP) L[j] / 2 else seq(STEP / 2, L[j], STEP); pts <- st_cast(st_line_sample(ls[j], sample = pos / L[j]), "POINT"); cc <- st_coordinates(pts)
      bp[[length(bp) + 1]] <- data.table(pair = p, seg_line = j, bx = cc[, 1], by = cc[, 2], arc_km = (off[j] + pos) / 1000, len_km = (if (L[j] < STEP) L[j] else pmin(STEP, L[j] - pos + STEP / 2)) / 1000)
      v <- st_coordinates(st_segmentize(ls[j], VSTEP))[, 1:2]; m <- nrow(v); dl <- sqrt(rowSums((v[-1, , drop = FALSE] - v[-m, , drop = FALSE])^2)); arc <- c(0, cumsum(dl))
      t1 <- (v[1, ] - v[2, ]) / sqrt(sum((v[1, ] - v[2, ])^2)); t2 <- (v[m, ] - v[m - 1, ]) / sqrt(sum((v[m, ] - v[m - 1, ])^2))   # outward unit tangents at the two ends
      vt[[length(vt) + 1]] <- data.table(pair = p, seg_line = j, vi = seq_len(m), vx = v[, 1], vy = v[, 2], arc_km = (off[j] + arc) / 1000, is_end = c(TRUE, rep(FALSE, m - 2), TRUE), ux = c(t1[1], rep(0, m - 2), t2[1]), uy = c(t1[2], rep(0, m - 2), t2[2])) } }
  bp <- rbindlist(bp)[order(pair, arc_km)][, k := seq_len(.N), by = pair][, pt := paste0(pair, ":", k)]; vt <- rbindlist(vt)
  pairs <- merge(pairs, bp[, .(n_points = .N, len_km = sum(len_km)), by = pair], by = "pair")
  ll <- sf_project("EPSG:5070", "EPSG:4326", as.matrix(bp[, .(bx, by)])); bp[, `:=`(lon = ll[, 1], lat = ll[, 2])]
  bp <- merge(bp, pairs[, .(pair, st_a, st_b)], by = "pair"); setcolorder(bp, c("pair", "st_a", "st_b", "seg_line", "k", "pt"))
  wpq(bp, PTS); wpq(vt, VTX); fwrite(pairs, file.path(GEO, "pairs.csv")); saveRDS(lines, file.path(GEO, "lines.rds"))
  # prefilter cells: 0.05-degree lat/lon cells whose centre is within 35 mi + 4 km of a vertex (every 10th vertex, 2 km apart)
  vs <- vt[seq(1, .N, 10)]; ll <- sf_project("EPSG:5070", "EPSG:4326", as.matrix(vs[, .(vx, vy)])); vs[, `:=`(lon = ll[, 1], lat = ll[, 2])]
  R <- PRE_MI * MI + 4000; nlat <- ceiling(R / 111000 / CELL)
  cells <- vs[, { nlon <- ceiling(R / (111000 * cos(lat * pi / 180)) / CELL); ci <- floor(lat / CELL); cj <- floor(lon / CELL)
    g <- CJ(i = (ci - nlat):(ci + nlat), j = (cj - nlon):(cj + nlon)); g[, `:=`(dy = ((i + 0.5) * CELL - lat) * 111000, dx = ((j + 0.5) * CELL - lon) * 111000 * cos(lat * pi / 180))]
    g[sqrt(dx^2 + dy^2) <= R, .(i, j)] }, by = .(pair, vi)][, .(cell_i = i, cell_j = j)]
  cells <- unique(cells); fwrite(cells, file.path(GEO, "grid_cells_35mi.csv"))
  cat(el(), "geometry:", nrow(pairs), "pairs,", nrow(bp), "points,", round(sum(pairs$len_km)), "km,", nrow(vt), "vertices,", nrow(cells), "prefilter cells\n")
  print(pairs[order(-len_km)][1:10]) }
bp <- rpq(sprintf("SELECT * FROM '%s'", PTS)); vt <- rpq(sprintf("SELECT * FROM '%s'", VTX)); pairs <- fread(file.path(GEO, "pairs.csv"))
if (!nzchar(SRC)) quit(save = "no")

## B. geometry of the source's units --------------------------------------------------------------------------------------------
UD <- src_dir(SRC); UF <- units_file(SRC); if (!file.exists(UF)) stop("no units file: ", UF)
hasfy <- "first_year" %in% rpq(sprintf("DESCRIBE SELECT * FROM '%s'", UF))$column_name
# state by state: one state's units in memory at a time, its geometry written to a part file (so that sources with tens of millions
# of units, Data Axle's 59m addresses, fit the laptop); state codes mapped to USPS (st_postal of bp_common.R: Data Axle has FIPS)
stc <- rpq(sprintf("SELECT st AS st_raw, count(*) n, count(*) FILTER (WHERE isfinite(lat) AND isfinite(lon)) n_coord FROM '%s' GROUP BY st", UF))[, st := st_postal(st_raw)]
n_all <- sum(stc$n); stc <- stc[!is.na(st_raw) & st %in% unique(c(pairs$st_a, pairs$st_b))]; n_coord <- sum(stc$n_coord)
cat(el(), SRC, ": units", n_all, "| with coordinates in a border state", n_coord, "\n")
setkey(vt, pair, seg_line, vi)
# foot of (px, py) on segment a -> b: parameter t in [0, 1], distance
seg_foot <- function(px, py, ax, ay, bx, by) { vx <- bx - ax; vy <- by - ay; L2 <- vx^2 + vy^2; t <- ifelse(L2 > 0, pmin(pmax(((px - ax) * vx + (py - ay) * vy) / L2, 0), 1), 0); list(t = t, d = sqrt((ax + t * vx - px)^2 + (ay + t * vy - py)^2), L = sqrt(L2)) }
PARTS <- file.path(UD, "parts_points"); dir.create(PARTS, showWarnings = FALSE); unlink(list.files(PARTS, full.names = TRUE))
for (i in seq_len(nrow(stc))) { S <- stc$st[i]; vs <- vt[pair %in% pairs[st_a == S | st_b == S, pair]]; if (!nrow(vs)) next
  us <- rpq(sprintf("SELECT uid::VARCHAR uid, lat, lon, fips, (ascii(right(md5(uid::VARCHAR), 1)) %% 2)::INT half, %s FROM '%s' WHERE st = '%s' AND isfinite(lat) AND isfinite(lon)", if (hasfy) "first_year" else "NULL::INT first_year", UF, stc$st_raw[i]))
  us[, st := S]; xy <- albers(us$lon, us$lat); us[, `:=`(x = xy$x, y = xy$y)]; rm(xy)   # closed-form EPSG 5070 (bp_common.R; checked against sf to 1e-8 m on the 1% units)
  nn <- get.knnx(as.matrix(vs[, .(vx, vy)]), as.matrix(us[, .(x, y)]), k = 1); v <- vs[nn$nn.index[, 1]]
  vp <- vt[.(v$pair, v$seg_line, v$vi - 1L), .(vx, vy, arc_km), nomatch = NA]; vn <- vt[.(v$pair, v$seg_line, v$vi + 1L), .(vx, vy, arc_km), nomatch = NA]
  f1 <- seg_foot(us$x, us$y, v$vx, v$vy, vp$vx, vp$vy); f2 <- seg_foot(us$x, us$y, v$vx, v$vy, vn$vx, vn$vy)   # towards the previous / next vertex
  use1 <- is.finite(f1$d) & (!is.finite(f2$d) | f1$d <= f2$d)
  d <- ifelse(use1, f1$d, f2$d); s_km <- ifelse(use1, v$arc_km - f1$t * f1$L / 1000, v$arc_km + f2$t * f2$L / 1000)
  ext <- ifelse(v$is_end, (us$x - v$vx) * v$ux + (us$y - v$vy) * v$uy, NA_real_)
  us[, `:=`(pair = v$pair, seg_line = v$seg_line, d_mi = d / MI, s_km = s_km, beyond_end = is.finite(ext) & ext > ENDEXT)]
  wpq(us[, .(uid, st, fips, pair, seg_line, s_km, d_mi, beyond_end, half, first_year)], file.path(PARTS, paste0(S, ".parquet"))); rm(us, nn, v, vp, vn, f1, f2, use1, d, s_km, ext); invisible(gc())
  cat(el(), S, "") }
cat("\n")
con <- db_mem(); duckdb::duckdb_register(con, "pr", pairs[, .(pair, st_a)]); PQ <- sprintf("read_parquet('%s/*.parquet')", PARTS)
asg <- dq(sprintf("SELECT '%s' AS source, %.0f::BIGINT n_units, %.0f::BIGINT n_with_coords, count(*) FILTER (WHERE beyond_end) n_beyond_end, count(*) FILTER (WHERE NOT beyond_end AND d_mi > %g) n_over_30mi,
  count(*) FILTER (WHERE NOT beyond_end AND d_mi <= %g) n_kept, count(DISTINCT pair) FILTER (WHERE NOT beyond_end AND d_mi <= %g) n_pairs_used FROM %s JOIN pr USING (pair)", SRC, n_all, n_coord, RMAX, RMAX, RMAX, PQ), con)
invisible(DBI::dbExecute(con, sprintf("COPY (SELECT uid, st, fips, pair, seg_line, s_km, d_mi, st = st_a AS side_a, half FROM %s JOIN pr USING (pair) WHERE NOT beyond_end AND d_mi <= %g) TO '%s' (FORMAT parquet, COMPRESSION zstd)", PQ, RMAX, points_file(SRC))))
cat(el(), "wrote", points_file(SRC), asg$n_kept, "rows\n"); print(asg)

## D. point weights: 2016 density of units per km of boundary ----------------------------------------------------------------------
setkey(bp, pair, seg_line)
w16 <- dq(sprintf("SELECT pair, seg_line, s_km FROM %s WHERE NOT beyond_end AND d_mi <= %g AND (first_year IS NULL OR first_year <= 2016)", PQ, min(DMAX_DENS, RMAX)), con); setkey(w16, pair, seg_line)
DBI::dbDisconnect(con, shutdown = TRUE); unlink(PARTS, recursive = TRUE)
wd <- bp[, { z <- w16[.(.BY$pair, .BY$seg_line), nomatch = NULL]; if (!nrow(z)) list(w_dens = 0, n_10mi = 0L) else { ds <- abs(z$s_km - .BY$arc_km); list(w_dens = sum(tri(ds, HW_DENS)) / HW_DENS, n_10mi = sum(ds <= HW_DENS)) } }, by = .(pt, pair, seg_line, arc_km)]
wpq(wd[, .(pt, w_dens, n_10mi)], file.path(UD, sprintf("points_%s.parquet", SRC)))
cat(el(), "density weights: points with units within 10 km along and 10 mi across:", sum(wd$n_10mi > 0), "of", nrow(wd), "| median units per km", round(median(wd$w_dens[wd$n_10mi > 0]), 1), "\n")

## C. sign and D_b per point from the 2017 effective-rate discontinuity (CoreLogic, sign half) ---------------------------------------
SGN <- file.path(GEO, sprintf("points_sign%s.parquet", sub("^[^_]*", "", SRC))); EF <- events_file(sub("^[^_]*", "corelogic", SRC))
if (sub("_.*$", "", SRC) == "corelogic" || !file.exists(SGN)) { if (!file.exists(EF)) stop("events_corelogic needed for the sign: run 01 first")
  e <- rpq(sprintf("SELECT uid::VARCHAR uid, eff_rate FROM '%s' WHERE \"year\" = 2017 AND eff_rate IS NOT NULL", EF))
  a <- rpq(sprintf("SELECT uid, pair, seg_line, s_km, d_mi, side_a FROM '%s' WHERE half = 0", points_file(SRC)))   # the sign half (B now writes state by state)
  e <- merge(e, a, by = "uid"); setkey(e, pair, seg_line)
  HS <- c(5, 10, 15, 20, 30); NMIN <- 30
  side_fit <- function(d, y, ws) { for (h in HS) { w <- tri(d, h) * ws; if (sum(w) > 0 && sum(w)^2 / sum(w^2) >= NMIN) break }
    w <- tri(d, h) * ws; ok <- w > 0; if (sum(ok) < 3) return(list(m = NA_real_, se = NA_real_, h = h, n = sum(ok)))
    X <- cbind(1, d[ok]); W <- w[ok]; yy <- y[ok]; A <- crossprod(X * W, X); Ai <- tryCatch(solve(A), error = function(z) NULL); if (is.null(Ai)) return(list(m = NA_real_, se = NA_real_, h = h, n = sum(ok)))
    b <- Ai %*% crossprod(X * W, yy); r <- as.vector(yy - X %*% b); u <- as.vector(Ai[1, ] %*% t(X * W)) * r; list(m = b[1, 1], se = sqrt(sum(u^2) * sum(ok) / max(sum(ok) - 2, 1)), h = h, n = sum(ok)) }
  sg <- bp[, { z <- e[.(.BY$pair, .BY$seg_line), nomatch = NULL]; z <- z[abs(s_km - .BY$arc_km) < HS_SIGN]; if (!nrow(z)) list(m_a = NA_real_, m_b = NA_real_, se_a = NA_real_, se_b = NA_real_, h_a = NA_real_, h_b = NA_real_, n_a = 0L, n_b = 0L) else {
      ws <- tri(z$s_km - .BY$arc_km, HS_SIGN); fa <- side_fit(z$d_mi[z$side_a], z$eff_rate[z$side_a], ws[z$side_a]); fb <- side_fit(z$d_mi[!z$side_a], z$eff_rate[!z$side_a], ws[!z$side_a])
      list(m_a = fa$m, m_b = fb$m, se_a = fa$se, se_b = fb$se, h_a = fa$h, h_b = fb$h, n_a = fa$n, n_b = fb$n) } }, by = .(pt, pair, seg_line, k, arc_km, len_km, lon, lat, st_a, st_b)]
  sg[, `:=`(D_b = abs(m_a - m_b), se_D = sqrt(se_a^2 + se_b^2), hi_state = fifelse(m_a >= m_b, st_a, st_b), sign_a = fifelse(m_a >= m_b, 1L, -1L))]
  sg[!is.finite(m_a) | !is.finite(m_b), `:=`(D_b = NA_real_, se_D = NA_real_, hi_state = NA_character_, sign_a = NA_integer_)]
  wpq(sg, SGN); fwrite(sg, file.path(OUT, sprintf("p00_%s_points_sign.csv", SRC)))
  cat(el(), "sign: points with D_b", sum(is.finite(sg$D_b)), "of", nrow(sg), "| median D_b", round(median(sg$D_b, na.rm = TRUE), 3), "pp | share |D_b| > 2 SE", round(mean(abs(sg$D_b) > 2 * sg$se_D, na.rm = TRUE), 2), "| median h across", median(c(sg$h_a, sg$h_b), na.rm = TRUE), "mi\n")
  g <- ggplot(sg[is.finite(D_b)], aes(lon, lat, colour = pmin(D_b, 2))) + geom_point(size = 0.4) + coord_quickmap() + scale_colour_viridis_c(name = "D_b (pp, capped at 2)") + theme_ptax(9) + labs(title = "2017 effective-rate discontinuity at each boundary point (sign half)")
  ggsave(file.path(OUT, sprintf("p00_%s_points_sign.png", SRC)), g, width = 9, height = 6, dpi = 150) }
sg <- rpq(sprintf("SELECT pt, hi_state, D_b, se_D FROM '%s'", SGN))
asg[, `:=`(n_points = nrow(bp), n_points_with_sign = sum(!is.na(sg$hi_state)), n_points_with_units = sum(wd$n_10mi > 0))]
fwrite(asg, file.path(OUT, sprintf("p00_%s_assignment.csv", SRC))); print(asg)
