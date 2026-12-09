# Cross-border neighbour pairs of area units (user, 2026-11-06: designs with districts and with tracts as units, "cross-border
# neighbours" rather than a pooled RD). Units and outcomes of 01b_area_units.R:
#   district  school districts (cb_2019 unified, elementary, secondary; GEOID = NCES leaid): F-33 per pupil and SEDA outcomes.
#   acs       2010 census tracts (cb_2019 tract): ACS 5-year outcomes.
# Neighbours: two polygons in different states that touch, i.e. whose 25 m buffers overlap (gap < 50 m, as district_border/01's
# 50 m buffer), searched among the polygons within 1 km of the shared line of the two states (00_points lines.rds); no distance
# limit for the units themselves. Each neighbour pair -> the grid point of that state pair (00_points, every 5 km) nearest a point
# inside the overlap of the two buffers (st_point_on_surface: on the shared edge; a centroid can fall far off a curved edge); the
# point's hi_state (SIGNF) sets the high side, its T_b the tercile (11d). Pairs whose nearest grid point is unsigned are dropped
# (user, 2026-11-06: "nearest grid point only", not the nearest signed point, which can lie hundreds of km away).
# Row per neighbour pair x outcome x year with both values finite: est = y_high - y_low. 11d (run with the unit column) takes
# est - est_2017 = the high-side minus low-side change since 2017, averages over neighbour pairs (weight 1 each) and clusters
# by state pair.
# Usage: [SIGNF=...] Rscript code/designs/border_parcel/12_neighbour_pairs.R <district|acs>
# Outputs (data/built/<source>/border_units/): nbpairs_<source>.csv (pt, unit, src, outcome, year, est),
#   nbpairs_<source>_pairs.csv (one row per neighbour pair: pt, hi, lo, st_hi, st_lo, km_to_point).
source("code/R/paths.R"); source("code/designs/border_parcel/bp_common.R")
suppressPackageStartupMessages({library(data.table); library(sf); library(FNN)}); sf_use_s2(FALSE)
SRC <- commandArgs(TRUE)[1]; stopifnot(SRC %in% c("district", "acs"))
TIG <- path.expand("~/Library/Caches/tigris"); SIGNF <- Sys.getenv("SIGNF", file.path(GEO, "points_sign.parquet"))
t0 <- Sys.time(); el <- function() round(as.numeric(difftime(Sys.time(), t0, units = "mins")), 1)
E <- dq(sprintf("SELECT * FROM read_parquet('%s')", events_file(SRC))); E[, year := as.integer(year)]
shp <- if (SRC == "district") c("cb_2019_us_unsd_500k.shp", "cb_2019_us_elsd_500k.shp", "cb_2019_us_scsd_500k.shp") else "cb_2019_us_tract_500k.shp"
g <- do.call(rbind, lapply(shp, function(f) st_read(file.path(TIG, f), quiet = TRUE)[, c("GEOID", "STATEFP")]))
g <- g[!duplicated(g$GEOID) & g$GEOID %in% E$uid, ]; g$st <- st_postal(g$STATEFP); g <- st_make_valid(st_transform(g, 5070))
L <- readRDS(file.path(GEO, "lines.rds"))
P <- merge(dq(sprintf("SELECT pt, pair, bx, \"by\" FROM read_parquet('%s/points.parquet')", GEO)),
           dq(sprintf("SELECT pt, hi_state FROM read_parquet('%s') WHERE hi_state IS NOT NULL", SIGNF)), by = "pt", all.x = TRUE)
cat(sprintf("[%.1f] %s: %d polygons with outcomes | %d state pairs with a line | %d grid points, %d signed\n", el(), SRC, nrow(g), length(L), nrow(P), sum(!is.na(P$hi_state))))
nb <- rbindlist(lapply(names(L), function(p) { s <- strsplit(p, "-")[[1]]; Lb <- st_buffer(st_union(L[[p]]), 1000); pp <- P[pair == p]; if (!nrow(pp)) return(NULL)
  a <- g[g$st == s[1], ]; b <- g[g$st == s[2], ]; a <- a[lengths(st_intersects(a, Lb)) > 0, ]; b <- b[lengths(st_intersects(b, Lb)) > 0, ]; if (!nrow(a) || !nrow(b)) return(NULL)
  ov <- suppressWarnings(st_intersection(st_buffer(a[, c("GEOID", "st")], 25), st_buffer(b[, c("GEOID", "st")], 25))); if (!nrow(ov)) return(NULL)
  cc <- st_coordinates(suppressWarnings(st_point_on_surface(st_geometry(ov)))); k <- get.knnx(as.matrix(pp[, .(bx, by)]), cc[, 1:2, drop = FALSE], k = 1)
  data.table(pair = p, ua = ov$GEOID, sa = ov$st, ub = ov$GEOID.1, sb = ov$st.1, pt = pp$pt[k$nn.index[, 1]], hi_state = pp$hi_state[k$nn.index[, 1]], km_to_point = k$nn.dist[, 1] / 1000) }))
cat(sprintf("[%.1f] touching cross-state pairs %d, nearest grid point unsigned (dropped) %d\n", el(), uniqueN(nb[, .(ua, ub)]), uniqueN(nb[is.na(hi_state), .(ua, ub)])))
nb <- nb[!is.na(hi_state)]; nb[, `:=`(hi = fifelse(sa == hi_state, ua, ub), lo = fifelse(sa == hi_state, ub, ua), st_hi = hi_state, st_lo = fifelse(sa == hi_state, sb, sa))]
nb <- unique(nb[, .(pair, pt, hi, lo, st_hi, st_lo, km_to_point)], by = c("hi", "lo"))
fwrite(nb, file.path(src_dir(SRC), sprintf("nbpairs_%s_pairs.csv", SRC)))
cat(sprintf("[%.1f] neighbour pairs %d | state pairs %d | boundary points %d | units %d | km to point: median %.1f, p90 %.1f, max %.1f\n", el(), nrow(nb), uniqueN(nb$pair),
            uniqueN(nb$pt), uniqueN(c(nb$hi, nb$lo)), median(nb$km_to_point), quantile(nb$km_to_point, 0.9), max(nb$km_to_point)))
M <- melt(E, id.vars = c("uid", "year"), variable.name = "outcome", value.name = "y", variable.factor = FALSE)[is.finite(y)]
x <- merge(merge(nb[, .(pt, hi, lo)], M[, .(hi = uid, year, outcome, y_hi = y)], by = "hi", allow.cartesian = TRUE), M[, .(lo = uid, year, outcome, y_lo = y)], by = c("lo", "year", "outcome"))
x <- x[, .(pt, unit = paste(hi, lo, sep = "|"), src = paste0("nb_", SRC), outcome, year, est = y_hi - y_lo)][order(outcome, pt, unit, year)]
FO <- file.path(src_dir(SRC), sprintf("nbpairs_%s.csv", SRC)); fwrite(x, FO)
print(x[, .(pairs = uniqueN(unit), pairs_2017 = uniqueN(unit[year == 2017]), years = paste(range(year), collapse = "-")), by = outcome])
cat(sprintf("[%.1f] wrote %s (%s rows)\n", el(), FO, format(nrow(x), big.mark = ",")))
