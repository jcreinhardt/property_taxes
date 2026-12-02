# Spatially adaptive border RD: the state boundary is a curve, tract density and outcome variance vary along it, so the
# bandwidth is chosen locally. Each pair's shared boundary (TIGER cb 2020, the construction of build/geo/06-07) is
# discretised into points beta_k every 10 km (arc position recorded); each tract (own-state assignment of tb_build.R,
# within 60 mi) is projected to its foot point on the pair line, and a_ik = planar distance (km) between the foot point and
# beta_k. Local discontinuity at beta_k: local linear in signed distance with side-specific slopes, product kernel
# tri(r_i / h_perp,k) tri(a_ik / h_along,k); SEs: HC1, county-cluster (identically 0 when a side has one county: the WLS
# scores sum to zero within side; kept with g_min as a flag), and spatial HAC (Conley: Bartlett kernel in planar distance
# between units, cutoff 30 km, 60 km as a check) on the scores. Bandwidth rules per outcome (chosen on the 2017 level, held
# fixed across years): (a) fixed h_perp = 15 mi, h_along = 30 km; (b) nearest-neighbour adaptive: h_along expanded over
# 30..200 km, then h_perp 15 -> 30 mi, until the Kish effective n per side >= N_min (30, 60); (c) local MSE-optimal:
# rdrobust mserd for h_perp on the units within (b, 60)'s along-window (along-kernel as weights), capped [3, 60] mi;
# "pooled" = one fit per pair at h = 15 with no along kernel (the per-pair analogue of 39). Pair aggregates
# sum_k w_k D_k / sum w_k with w = 1 / SE^2 (floored), boundary length and population within the window; the aggregate is
# linear in y, so its score by unit is the weighted sum of the local fits' influence x residual (stacked), from which the
# HC1, county-cluster and HAC SEs of the aggregate follow exactly. Levels and the within-unit change vs 2017 (as 39).
# Across pairs: inverse-variance, DerSimonian-Laird random effects, equal and population pair weights; SEs from the pair
# SEs and from the between-pair dispersion. Comparison with 39's pooled fixed-h RD (c51; re-estimated here as the same WLS
# with HC1, county-cluster and HAC SEs); along-boundary variation of D(beta, 2017); grouped contrast above- vs below-median
# 2016-17 gap with pair blocks (40's c52_pair_groups) and with ~100 km boundary segments as blocks (segments with Kish
# n < 30 per side within 15 mi merged with a neighbour; grouped by the length-weighted median of the segment's local D);
# district-keyed outcomes also run with districts as units (pupil-weighted centroid of the district's tracts, weights =
# pupils x kernel). End points: units beyond the end of a boundary line all project to its end point; ENDFIX=1 (default)
# drops units whose foot point is a line end and whose projection on the end tangent exceeds 5 km (ENDFIX=0 keeps them).
# OUTCOMES=core (11) / all (the 40 of 39) / rate (effective rate only); RULES=pooled,b30 restricts the rules; SEGK (default 30) = the Kish n per side a segment needs; REUSE=1 keeps
# the per-pair fits cached in output/designs/border_rd/parts/; PAIRS=NJ-NY,IL-IN restricts (test); CORES (default 6).
# Outputs c53_* (suffix _all / _rate, _noendfix, _<rules>).
source("code/designs/border_rd/tb_build.R"); source("code/designs/border_rd/yr_panels.R")
suppressPackageStartupMessages({library(sf); library(parallel); library(Matrix)}); options(width = 260)
MI <- 1609.344; STEP <- 10000; HP <- c(15, 20, 25, 30); HA <- c(30, 45, 60, 80, 100, 130, 160, 200); HA0 <- 30; HP0 <- 15; HCAP <- c(3, 60); NMIN <- c(30, 60); MINN <- 5
HACC <- c(30, 60); SEGL <- 100; SEGK <- as.numeric(Sys.getenv("SEGK", "30")); ENDEXT <- 5; FLOOR <- 0.1
CORES <- as.integer(Sys.getenv("CORES", "6")); REUSE <- Sys.getenv("REUSE") == "1"; PAIRS <- Sys.getenv("PAIRS", ""); OUTC <- Sys.getenv("OUTCOMES", "core"); ENDFIX <- Sys.getenv("ENDFIX", "1") == "1"
RULES <- Sys.getenv("RULES", "pooled,a,b30,b60,c"); RULES <- strsplit(RULES, ",")[[1]]
PARTS <- file.path(OUT, "parts"); dir.create(PARTS, showWarnings = FALSE)
SFXO <- paste0(switch(OUTC, core = "", all = "_all", rate = "_rate"), if (ENDFIX) "" else "_noendfix", if (length(RULES) < 5) paste0("_", paste(RULES, collapse = "")) else "", if (SEGK != 30) paste0("_segk", SEGK) else "")
CORE <- list(corelogic = c("eff", "lnom", "lratio", "lp50"), prices = c("hed"), acs = c("lhval", "linc", "sh_own", "lpop"), district = c("lenr", "lspend"))
OUTS <- switch(OUTC, core = CORE, rate = list(corelogic = "eff"), all = lapply(SRCS, \(S) names(S$vars)))
DOUT <- c(lenr = "log pupils", lspend = "log current spending per pupil", lptax = "log property tax per pupil", ltotrev = "log total revenue per pupil")   # district-unit outcomes
tri <- function(x, h) pmax(1 - abs(x) / h, 0)
# ---- tracts within 60 mi with coordinates; boundary points per pair (10 km); foot point, end-point flag and planar coordinates per tract
s60 <- merge(readRDS(file.path(DATA, "built/geo/iv_tract_side_ownstate.rds"))[, .(tract, pair, high, dist_mi = dist_own)], nb, by = "tract")[, sd_mi := ifelse(high == 1, dist_mi, -dist_mi)][abs(sd_mi) <= 60]
xy <- dq(sprintf("SELECT tract, lat, lon FROM read_parquet('%s/data/built/geo/iv_tract.parquet')", ROOT)); s60 <- merge(s60, xy, by = "tract")
TIG <- path.expand("~/Library/Caches/tigris"); st <- st_read(file.path(TIG, "cb_2020_us_state_500k.shp"), quiet = TRUE)
st <- st_make_valid(st_transform(st[!st$STUSPS %in% c("AK", "HI", "PR", "VI", "GU", "MP", "AS"), ], 5070)); bd <- st_boundary(st)
pairs <- unique(as.data.table(st_drop_geometry(st_read(file.path(DATA, "built/geo/border20_sides.geojson"), quiet = TRUE)))[, .(pair, a = pmin(st_a, st_b), b = pmax(st_a, st_b))])
pairs <- pairs[pair %in% unique(s60$pair)]; if (nzchar(PAIRS)) pairs <- pairs[pair %in% strsplit(PAIRS, ",")[[1]]]
# district units: pupil-weighted (ACS population-weighted) centroid of the district's tracts; pair and side = the modal (population-weighted) among its tracts within 60 mi
dall <- merge(nb[!is.na(leaid), .(tract, leaid, pop = fcoalesce(as.numeric(pop), 1))], xy, by = "tract")
dcen <- dall[, .(lon = weighted.mean(lon, pop), lat = weighted.mean(lat, pop), n_tracts = .N), by = leaid]
dps <- s60[!is.na(leaid), .(w = sum(fcoalesce(as.numeric(pop), 1))), by = .(leaid, pair, high, cty)][order(-w)][, .(pair = pair[1], high = high[1], cty = cty[1], n_in = .N), by = leaid]
du <- merge(dcen, dps, by = "leaid"); enr17 <- readRDS(file.path(DATA, "built/census_finances/district_finance.rds"))[y == REF & enr > 0, .(leaid, enr17 = enr)]; du <- merge(du, enr17, by = "leaid")
foot <- function(x, g) { pts <- st_transform(st_as_sf(x[, .(lon, lat)], coords = c("lon", "lat"), crs = 4326), 5070); cc <- st_coordinates(pts); np <- st_nearest_points(pts, g); nc <- st_coordinates(np); f <- nc[seq(2, nrow(nc), 2), , drop = FALSE]
  data.table(tx = cc[, 1], ty = cc[, 2], fx = f[, 1], fy = f[, 2], dist_m = as.numeric(st_length(np))) }
GEO <- file.path(PARTS, "c53_geometry2.rds")
if (REUSE && file.exists(GEO)) { gg <- readRDS(GEO); bp <- gg$bp; ft <- gg$ft; fd <- gg$fd; ends <- gg$ends } else { bp <- list(); ft <- list(); fd <- list(); ends <- list()
  for (i in seq_len(nrow(pairs))) { p <- pairs$pair[i]; ia <- which(st$STUSPS == pairs$a[i]); ib <- which(st$STUSPS == pairs$b[i])
    x <- suppressWarnings(st_intersection(st_buffer(bd[ia, ], 200), bd[ib, ])); if (!nrow(x)) next
    g <- st_union(st_geometry(x)); if (st_geometry_type(g) == "GEOMETRYCOLLECTION") g <- st_collection_extract(g, "LINESTRING")
    ls <- st_cast(st_sfc(st_line_merge(st_cast(g, "MULTILINESTRING"))), "LINESTRING"); L <- as.numeric(st_length(ls)); keep <- L >= 2000; ls <- ls[keep]; L <- L[keep]; off <- cumsum(c(0, L))[seq_along(L)]   # fragments < 2 km are buffer artefacts
    g2 <- st_union(ls)
    for (j in order(-L)) { pos <- if (L[j] < STEP) L[j] / 2 else seq(STEP / 2, L[j], STEP); pts <- st_cast(st_line_sample(ls[j], sample = pos / L[j]), "POINT"); cc <- st_coordinates(pts)
      bp[[length(bp) + 1]] <- data.table(pair = p, seg_line = j, bx = cc[, 1], by = cc[, 2], arc_km = (off[j] + pos) / 1000, len_km = (if (L[j] < STEP) L[j] else pmin(STEP, L[j] - pos + STEP / 2)) / 1000)
      v <- st_coordinates(ls[j])[, 1:2]; m <- nrow(v); t1 <- (v[1, ] - v[2, ]) / sqrt(sum((v[1, ] - v[2, ])^2)); t2 <- (v[m, ] - v[m - 1, ]) / sqrt(sum((v[m, ] - v[m - 1, ])^2))
      ends[[length(ends) + 1]] <- data.table(pair = p, ex = c(v[1, 1], v[m, 1]), ey = c(v[1, 2], v[m, 2]), ux = c(t1[1], t2[1]), uy = c(t1[2], t2[2])) }   # line ends and outward unit tangents
    tp <- s60[pair == p]; f <- foot(tp, g2); ft[[length(ft) + 1]] <- cbind(data.table(tract = tp$tract), f)
    dp <- du[pair == p]; if (nrow(dp)) { f <- foot(dp, g2); fd[[length(fd) + 1]] <- cbind(data.table(leaid = dp$leaid), f) } }
  bp <- rbindlist(bp)[order(pair, arc_km)][, k := seq_len(.N), by = pair]; ft <- rbindlist(ft); fd <- rbindlist(fd); ends <- rbindlist(ends); saveRDS(list(bp = bp, ft = ft, fd = fd, ends = ends), GEO) }
# end-point flag: foot within 5 m of a line end, extension = projection of (unit - end) on the outward tangent
endflag <- function(x) { x[, ext_km := NA_real_]; for (p in unique(x$pair)) { e <- ends[pair == p]; ii <- which(x$pair == p); if (!nrow(e) || !length(ii)) next
    for (j in seq_len(nrow(e))) { at <- ii[sqrt((x$fx[ii] - e$ex[j])^2 + (x$fy[ii] - e$ey[j])^2) < 5]; if (length(at)) x[at, ext_km := pmax(fcoalesce(ext_km, -Inf), ((tx - e$ex[j]) * e$ux[j] + (ty - e$ey[j]) * e$uy[j]) / 1000)] } }; x }
tr <- endflag(merge(s60, ft, by = "tract")); tr[, `:=`(pair = as.character(pair), id = tract, wunit = 1, pop = fcoalesce(as.numeric(pop), 0))]
dtr <- endflag(merge(du, fd, by = "leaid")); dtr[, `:=`(pair = as.character(pair), id = leaid, wunit = enr17, pop = enr17, dist_mi = dist_m / MI)][, sd_mi := ifelse(high == 1, dist_mi, -dist_mi)]; dtr <- dtr[abs(sd_mi) <= 60]
endtab <- rbind(tr[, .(unit = "tract", pair, end_foot = is.finite(ext_km), beyond = is.finite(ext_km) & ext_km > ENDEXT, pop)], dtr[, .(unit = "district", pair, end_foot = is.finite(ext_km), beyond = is.finite(ext_km) & ext_km > ENDEXT, pop)])
endsum <- endtab[, .(n = .N, n_end_foot = sum(end_foot), n_beyond = sum(beyond), pop_beyond_sh = sum(pop[beyond]) / sum(pop)), by = .(unit, pair)][n_beyond > 0][order(unit, -n_beyond)]
if (ENDFIX) { tr <- tr[!(is.finite(ext_km) & ext_km > ENDEXT)]; dtr <- dtr[!(is.finite(ext_km) & ext_km > ENDEXT)] }
TR <- list(tract = tr, district = dtr)
# ---- segments of ~100 km per pair: equal cuts of the arc, merged while a segment has Kish n < 30 per side (tracts within 15 mi, triangular weights)
segs <- function(p) { bq <- bp[pair == p]; tp <- tr[pair == p & abs(sd_mi) <= 15]; L <- sum(bq$len_km); ns <- max(1, round(L / SEGL)); cutp <- cumsum(bq$len_km); seg <- pmin(ceiling(cutp / (L / ns) - 1e-9), ns); seg[1] <- 1
  if (nrow(tp)) { A <- sqrt(outer(tp$fx, bq$bx, "-")^2 + outer(tp$fy, bq$by, "-")^2); kt <- max.col(-A, ties.method = "first"); w <- tri(tp$sd_mi, 15); ks <- function(seg) { sapply(sort(unique(seg)), \(s) { m <- seg[kt] == s; wh <- w[m & tp$high == 1]; wl <- w[m & tp$high == 0]
      min(if (sum(wh^2) > 0) sum(wh)^2 / sum(wh^2) else 0, if (sum(wl^2) > 0) sum(wl)^2 / sum(wl^2) else 0) }) }
    repeat { u <- sort(unique(seg)); if (length(u) < 2) break; kk <- ks(seg); if (min(kk) >= SEGK) break; s <- u[which.min(kk)]; i <- match(s, u); nbs <- c(if (i > 1) u[i - 1], if (i < length(u)) u[i + 1]); nb1 <- nbs[which.min(kk[match(nbs, u)])]; seg[seg == s] <- nb1 }
    seg <- as.integer(factor(seg)); kk <- ks(seg); segpop <- sapply(sort(unique(seg)), \(s) sum(tp$pop[seg[kt] == s])) } else { seg <- rep(1L, nrow(bq)); kk <- 0; segpop <- 0 }
  list(pts = data.table(pair = p, k = bq$k, seg = seg), tab = data.table(pair = p, seg = sort(unique(seg)), len_km = as.numeric(tapply(bq$len_km, seg, sum)), arc_lo = as.numeric(tapply(bq$arc_km, seg, min)), arc_hi = as.numeric(tapply(bq$arc_km, seg, max)), kish_min = kk, pop15 = segpop)) }
SG <- lapply(pairs$pair, segs); segpts <- rbindlist(lapply(SG, `[[`, "pts")); segtab <- rbindlist(lapply(SG, `[[`, "tab")); bp <- merge(bp, segpts, by = c("pair", "k"))
# ---- outcome panels merged with the unit tables (long by year), per unit and source
MSU <- list(tract = list(), district = list())
for (sn in names(OUTS)) { S <- SRCS[[sn]]; vars <- OUTS[[sn]]; M <- merge(tr[, .(id, tract, pair, leaid)], S$tab[, c(S$key, "y", vars), with = FALSE], by = S$key, allow.cartesian = TRUE); MSU$tract[[sn]] <- M[, c("id", "pair", "y", vars), with = FALSE] }
fin4 <- readRDS(file.path(DATA, "built/census_finances/district_finance.rds"))[enr > 0, .(leaid, y, lenr = log(enr), lspend = lg(spend / enr), lptax = lg(ptax / enr), ltotrev = lg(totrev / enr))]
MSU$district$district <- merge(dtr[, .(id, leaid, pair)], fin4, by = "leaid")[, .(id, pair, y, lenr, lspend, lptax, ltotrev)]
OUTU <- list(tract = OUTS, district = if (OUTC == "rate") list() else list(district = names(DOUT)))
# ---- the local fit: WLS of y on side, r, r x side; HC1, county-cluster and spatial HAC SEs from the scores
fitk <- function(y, r, hi, w, cl, idx, KH) { n <- length(y); X <- cbind(1, hi, r, r * hi); XtW <- t(X * w); A <- XtW %*% X
  Ai <- tryCatch(solve(A), error = \(e) NULL); if (is.null(Ai)) return(NULL); b <- Ai %*% (XtW %*% y); e <- as.vector(y - X %*% b)
  u <- as.vector(Ai[2, ] %*% XtW) * e; g <- rowsum(u, cl); G <- nrow(g); gmin <- min(uniqueN(cl[hi == 1]), uniqueN(cl[hi == 0])); df <- n / (n - 4)
  U <- numeric(KH$n); U[idx] <- u; hac <- sapply(KH$K, \(K) sqrt(max(sum(U * as.vector(K %*% U)), 0) * df))
  list(est = b[2, 1], se_hc = sqrt(sum(u^2) * df), se_cl = if (G > 1) sqrt(sum(g^2) * G / (G - 1) * (n - 1) / (n - 4)) else NA_real_, se_hac30 = hac[1], se_hac60 = hac[2], g_min = gmin, u = u, idx = idx, cl = cl, n = n) }
kish <- function(W) { a <- colSums(W); b <- colSums(W^2); ifelse(b > 0, a^2 / b, 0) }
ivw <- function(se) { m <- median(se[is.finite(se) & se > 0]); if (!is.finite(m)) return(rep(NA_real_, length(se))); 1 / pmax(se, FLOOR * m)^2 }   # inverse variance, SE floored at 10% of the median (district outcomes: a window with one district per side fits perfectly, SE = 0)
NAG <- list(est = NA_real_, se_ind = NA_real_, se_hc = NA_real_, se_cl = NA_real_, se_hac30 = NA_real_, se_hac60 = NA_real_, K = 0L, g_min = NA_integer_)
agg <- function(F, om, KH) { ok <- !sapply(F, is.null) & is.finite(om) & om > 0; if (!any(ok)) return(NAG)   # stacked: the aggregate is linear in y, score_i = sum_k om_k u_ki
  om <- om[ok] / sum(om[ok]); F <- F[ok]; est <- sum(om * sapply(F, `[[`, "est")); se_ind <- sqrt(sum(om^2 * sapply(F, `[[`, "se_hc")^2))
  u <- unlist(lapply(seq_along(F), \(j) om[j] * F[[j]]$u)); idx <- unlist(lapply(F, `[[`, "idx")); cl <- unlist(lapply(F, `[[`, "cl"))
  st <- rowsum(u, idx); sc <- rowsum(u, cl); G <- nrow(sc); U <- numeric(KH$n); U[as.integer(rownames(st))] <- st[, 1]; hac <- sapply(KH$K, \(K) sqrt(max(sum(U * as.vector(K %*% U)), 0)))
  list(est = est, se_ind = se_ind, se_hc = sqrt(sum(st^2)), se_cl = if (G > 1) sqrt(sum(sc^2) * G / (G - 1)) else NA_real_, se_hac30 = hac[1], se_hac60 = hac[2], K = length(F), g_min = min(sapply(F, `[[`, "g_min"))) }
hacK <- function(tx, ty, cut_km) { n <- length(tx); ii <- list(); jj <- list(); vv <- list(); ch <- split(seq_len(n), ceiling(seq_len(n) / 400))   # sparse Bartlett kernel matrices, chunked rows
  for (c in ch) { d <- sqrt(outer(tx[c], tx, "-")^2 + outer(ty[c], ty, "-")^2) / 1000; w <- which(d < max(cut_km), arr.ind = TRUE); ii[[length(ii) + 1]] <- c[w[, 1]]; jj[[length(jj) + 1]] <- w[, 2]; vv[[length(vv) + 1]] <- d[w] }
  ii <- unlist(ii); jj <- unlist(jj); vv <- unlist(vv); list(n = n, K = lapply(cut_km, \(h) sparseMatrix(i = ii, j = jj, x = pmax(1 - vv / h, 0), dims = c(n, n)))) }
# ---- per pair and unit: bandwidths per rule and outcome, local fits by year (levels and changes), pair and segment aggregates
run_pair <- function(p, unit) { pf <- file.path(PARTS, sprintf("c53v2_%s_%s%s.rds", p, unit, SFXO)); if (REUSE && file.exists(pf)) return(readRDS(pf)); t0 <- Sys.time()
  tp <- TR[[unit]][pair == p]; n <- nrow(tp); bq <- bp[pair == p]; K <- nrow(bq); if (!K || n < 2 * MINN || !length(OUTU[[unit]])) return(NULL)
  r <- tp$sd_mi; hi <- tp$high; cl <- tp$cty; pop <- tp$pop; wu <- tp$wunit; A <- sqrt(outer(tp$fx, bq$bx, "-")^2 + outer(tp$fy, bq$by, "-")^2) / 1000; KH <- hacK(tp$tx, tp$ty, HACC)
  LF <- list(); PA <- list(); SA <- list(); BW <- list()
  for (sn in names(OUTU[[unit]])) { Mp <- MSU[[unit]][[sn]][pair == p]; if (!nrow(Mp)) next
    for (v in OUTU[[unit]][[sn]]) { yv <- function(yy) { z <- rep(NA_real_, n); m <- Mp[y == yy & is.finite(get(v))]; z[match(m$id, tp$id)] <- m[[v]]; z }
      y17 <- yv(REF); ok <- is.finite(y17); if (sum(ok & hi == 1) < MINN || sum(ok & hi == 0) < MINN) next
      rules <- list(); rules$pooled <- data.table(k = 1L, hp = HP0, ha = Inf, met = TRUE); rules$a <- data.table(k = 1:K, hp = HP0, ha = HA0, met = TRUE)
      for (Nm in NMIN) { res <- data.table(k = 1:K, hp = NA_real_, ha = NA_real_, met = FALSE)
        for (HPj in HP) { wp <- tri(r, HPj) * ok * wu; for (HAj in HA) { W <- tri(A, HAj) * wp; ne <- pmin(kish(W[hi == 1, , drop = FALSE]), kish(W[hi == 0, , drop = FALSE]))
          todo <- which(is.na(res$hp) & ne >= Nm); if (length(todo)) { set(res, todo, "hp", HPj); set(res, todo, "ha", HAj); set(res, todo, "met", TRUE) } } }
        res[is.na(hp), `:=`(hp = max(HP), ha = max(HA))]; rules[[paste0("b", Nm)]] <- res }
      if ("c" %in% RULES) { rc <- copy(rules$b60)[, met := FALSE]; for (k in 1:K) { wa <- tri(A[, k], rc$ha[k]) * wu; use <- wa > 0 & ok
        h <- if (sum(use & hi == 1) >= 10 && sum(use & hi == 0) >= 10) tryCatch(suppressWarnings(rdrobust(y17[use], r[use], c = 0, bwselect = "mserd", weights = wa[use], cluster = cl[use], vce = "hc1"))$bws[1, 1], error = \(e) NA_real_) else NA_real_
        rc[k, `:=`(hp = if (is.finite(h)) min(max(h, HCAP[1]), HCAP[2]) else HP0, met = is.finite(h) && h >= HCAP[1] && h <= HCAP[2], h_mse = h)] }; rules$c <- rc }
      for (rn in intersect(RULES, names(rules))) { R <- rules[[rn]]; R[, `:=`(rule = rn, source = sn, outcome = v, pair = p, unit = unit)]
        for (k in R$k) { w <- tri(r, R$hp[k]) * (if (rn == "pooled") 1 else tri(A[, k], R$ha[k])) * wu; u <- w > 0 & ok
          R[k, `:=`(n_hi = sum(u & hi == 1), n_lo = sum(u & hi == 0), neff_hi = kish(matrix(w[u & hi == 1])), neff_lo = kish(matrix(w[u & hi == 0])), pop_w = sum(pop[u]), n_cty = uniqueN(cl[u]))] }
        if (rn != "pooled") R <- merge(R, bq[, .(k, arc_km, len_km, seg)], by = "k") else R[, `:=`(arc_km = NA_real_, len_km = sum(bq$len_km), seg = NA_integer_)]; BW[[length(BW) + 1]] <- R
        years <- sort(unique(Mp[is.finite(get(v)), y]))
        for (yy in years) { y <- yv(yy); yd <- if (yy == REF) NULL else y - y17; Fl <- vector("list", nrow(R)); Fd <- Fl
          for (k in R$k) { w <- tri(r, R$hp[k]) * (if (rn == "pooled") 1 else tri(A[, k], R$ha[k])) * wu; u <- w > 0 & is.finite(y); if (sum(u & hi == 1) < MINN || sum(u & hi == 0) < MINN) next
            f <- fitk(y[u], r[u], hi[u], w[u], cl[u], which(u), KH); if (!is.null(f)) Fl[[k]] <- f
            if (!is.null(yd)) { ud <- u & is.finite(yd); if (sum(ud & hi == 1) >= MINN && sum(ud & hi == 0) >= MINN) { f <- fitk(yd[ud], r[ud], hi[ud], w[ud], cl[ud], which(ud), KH); if (!is.null(f)) Fd[[k]] <- f } } }
          gv <- function(F, f) sapply(F, \(z) if (is.null(z)) NA_real_ else z[[f]]); SEV <- c("se_hc", "se_cl", "se_hac30", "se_hac60")
          row <- data.table(source = sn, outcome = v, pair = p, unit = unit, rule = rn, year = yy, k = R$k, est = gv(Fl, "est"), g_min = gv(Fl, "g_min"), n = gv(Fl, "n"), est_rel = if (yy == REF) 0 else gv(Fd, "est"), n_rel = if (yy == REF) gv(Fl, "n") else gv(Fd, "n"))
          for (sv in SEV) { set(row, NULL, sv, gv(Fl, sv)); set(row, NULL, paste0(sv, "_rel"), if (yy == REF) 0 else gv(Fd, sv)) }; LF[[length(LF) + 1]] <- row
          if (rn == "pooled") next
          arow <- function(a, b, extra) { z <- data.table(source = sn, outcome = v, pair = p, unit = unit, rule = rn, year = yy, est = a$est, se_ind = a$se_ind, K = a$K, g_min = a$g_min, est_rel = b$est, se_rel_ind = b$se_ind, K_rel = b$K)
            for (sv in SEV) { set(z, NULL, sv, a[[sv]]); set(z, NULL, paste0(sv, "_rel"), b[[sv]]) }; cbind(z, extra) }
          Z0 <- list(est = 0, se_ind = 0, se_hc = 0, se_cl = 0, se_hac30 = 0, se_hac60 = 0, K = NA_integer_, g_min = NA_integer_)
          for (wn in c("iv", "len", "pop")) { om <- switch(wn, iv = ivw(gv(Fl, "se_hc")), len = R$len_km, pop = R$pop_w); a <- agg(Fl, om, KH)
            b <- if (yy == REF) Z0 else agg(Fd, switch(wn, iv = ivw(gv(Fd, "se_hc")), len = R$len_km, pop = R$pop_w), KH); PA[[length(PA) + 1]] <- arow(a, b, data.table(wpt = wn))
            if (rn == "b30" && wn != "len") for (sg in sort(unique(R$seg))) { kk <- which(R$seg == sg); a <- agg(Fl[kk], om[kk], KH); b <- if (yy == REF) Z0 else agg(Fd[kk], switch(wn, iv = ivw(gv(Fd[kk], "se_hc")), pop = R$pop_w[kk]), KH)
              SA[[length(SA) + 1]] <- arow(a, b, data.table(wpt = wn, seg = sg)) } } } } } }
  out <- list(lf = rbindlist(LF, fill = TRUE), pa = rbindlist(PA, fill = TRUE), sa = rbindlist(SA, fill = TRUE), bw = rbindlist(BW, fill = TRUE), secs = as.numeric(difftime(Sys.time(), t0, units = "secs"))); saveRDS(out, pf); out }
t0 <- Sys.time(); jobs <- rbind(data.table(pair = pairs$pair, unit = "tract"), if (length(OUTU$district)) data.table(pair = pairs$pair, unit = "district"))
res <- mclapply(seq_len(nrow(jobs)), \(i) tryCatch(run_pair(jobs$pair[i], jobs$unit[i]), error = \(e) { message(jobs$pair[i], " ", jobs$unit[i], ": ", conditionMessage(e)); NULL }), mc.cores = CORES)
res <- Filter(Negate(is.null), res); RT <- as.numeric(difftime(Sys.time(), t0, units = "mins")); cat(sprintf("local fits: %d pair-units, %.1f min (%s)\n", length(res), RT, if (REUSE) "reused where cached" else "fresh"))
lf <- rbindlist(lapply(res, `[[`, "lf"), fill = TRUE); pa <- rbindlist(lapply(res, `[[`, "pa"), fill = TRUE); sa <- rbindlist(lapply(res, `[[`, "sa"), fill = TRUE); bwt <- rbindlist(lapply(res, `[[`, "bw"), fill = TRUE); secs <- sapply(res, `[[`, "secs")
pooled <- lf[rule == "pooled"]
# ---- 39's pooled RD (all pairs, h = 15, pair-demeaned within the window) as the same WLS, with HC1, county-cluster and HAC SEs (HAC over all tracts within 15 mi; cross-pair correlation included)
C39 <- file.path(PARTS, sprintf("c53v2_pooled39%s.rds", SFXO))
if (REUSE && file.exists(C39)) c39 <- readRDS(C39) else { x15 <- tr[abs(sd_mi) <= 15 & tract %in% s$tract, .(tract, pair, sd_mi, cty, high, tx, ty, leaid)]; KH15 <- hacK(x15$tx, x15$ty, HACC); c39 <- list()
  f39 <- function(x, k) { x <- copy(x)[is.finite(get(k))]; if (nrow(x) < 200 || uniqueN(x$pair) < 2) return(NULL); x[, yv := get(k) - mean(get(k)), by = pair]
    f <- fitk(x$yv, x$sd_mi, x$high, tri(x$sd_mi, 15), x$cty, x$i, KH15); if (is.null(f)) NULL else f[c("est", "se_hc", "se_cl", "se_hac30", "se_hac60", "n")] }
  for (sn in names(OUTS)) { S <- SRCS[[sn]]; M <- merge(x15[, i := .I], S$tab, by = S$key, allow.cartesian = TRUE)
    for (v in OUTS[[sn]]) { M[, (paste0(v, "_d")) := get(v) - get(v)[y == REF][1], by = tract]
      for (yy in sort(unique(M[is.finite(get(v)), y]))) { a <- f39(M[y == yy], v); if (is.null(a)) next; b <- if (yy == REF) list(est = 0, se_hc = 0, se_cl = 0, se_hac30 = 0, se_hac60 = 0, n = a$n) else f39(M[y == yy], paste0(v, "_d"))
        if (is.null(b)) b <- list(est = NA_real_, se_hc = NA_real_, se_cl = NA_real_, se_hac30 = NA_real_, se_hac60 = NA_real_, n = NA)
        c39[[length(c39) + 1]] <- data.table(source = sn, outcome = v, year = yy, est39h = a$est, se39h_hc = a$se_hc, se39h_cl = a$se_cl, se39h_hac30 = a$se_hac30, se39h_hac60 = a$se_hac60, n39h = a$n, est39h_rel = b$est, se39h_rel_hc = b$se_hc, se39h_rel_cl = b$se_cl, se39h_rel_hac30 = b$se_hac30, se39h_rel_hac60 = b$se_hac60) } } }
  c39 <- rbindlist(c39); saveRDS(c39, C39); rm(KH15) }
pw <- rbind(tr[abs(sd_mi) <= 15, .(pop15 = sum(pop, na.rm = TRUE), n15 = .N), by = pair][, unit := "tract"], dtr[abs(sd_mi) <= 15, .(pop15 = sum(pop, na.rm = TRUE), n15 = .N), by = pair][, unit := "district"])
c51 <- fread(file.path(OUT, "c51_yearly_rd_all_outcomes.csv"))[run == "main, h = 15", .(source, outcome, label, year, est39 = est, se39 = se, est39_rel = est_rel_2017, se39_rel = se_rel, sd_base, n39 = n_eff)]
LBL <- rbind(unique(c51[, .(source, outcome, label, sd_base)]), data.table(source = "district", outcome = c("lptax", "ltotrev"), label = DOUT[c("lptax", "ltotrev")], sd_base = NA_real_)[!outcome %in% c51$outcome]); c51 <- merge(c51, c39, by = c("source", "outcome", "year"), all.x = TRUE)
# ---- per-pair series across pairs: adaptive rules with the inverse-variance (and population) within-pair aggregate, and the pooled per-pair fit; the working SE for weights = HAC 30 km
SEV <- c("se_hc", "se_cl", "se_hac30", "se_hac60"); SEVR <- paste0(SEV, "_rel")
pp <- rbind(pa[wpt %in% c("iv", "pop"), c("source", "outcome", "pair", "unit", "rule", "wpt", "year", "est", "g_min", "est_rel", "K", SEV, SEVR), with = FALSE],
            rbindlist(lapply(c("iv", "pop"), \(w) pooled[, c("source", "outcome", "pair", "unit", "rule", "year", "est", "g_min", "est_rel", SEV, SEVR), with = FALSE][, `:=`(wpt = w, K = 1L)])), use.names = TRUE)
pp <- merge(pp, pw, by = c("pair", "unit"))
dl <- function(e, s) { w <- 1 / s^2; mu <- sum(w * e) / sum(w); Q <- sum(w * (e - mu)^2); den <- sum(w) - sum(w^2) / sum(w); if (is.finite(den) && den > 0) max(0, (Q - (length(e) - 1)) / den) else 0 }
# across blocks (pairs or segments): om from the HAC-30 SE (floored), DL, equal, population; delta SEs for each SE type, between-block dispersion (se_emp), and cluster-by-pair (se_clp) for segments
wagg <- function(e, S, wn, pop, cl = NULL) { s <- S$se_hac30; ok <- is.finite(e) & is.finite(s) & s > 0 & is.finite(pop); if (sum(ok) < 2) return(list(est = NA_real_, se_hc = NA_real_, se_cl = NA_real_, se_hac30 = NA_real_, se_hac60 = NA_real_, se_emp = NA_real_, se_clp = NA_real_, n = sum(ok), tau2 = NA_real_))
  e <- e[ok]; S <- S[ok]; pop <- pop[ok]; sf <- pmax(S$se_hac30, FLOOR * median(S$se_hac30)); tau2 <- if (wn == "re") dl(e, sf) else NA_real_
  om <- switch(wn, iv = 1 / sf^2, re = 1 / (sf^2 + tau2), equal = rep(1, length(e)), pop = pop); ok2 <- is.finite(om) & om > 0; e <- e[ok2]; S <- S[ok2]; om <- om[ok2] / sum(om[ok2]); m <- sum(om * e); n <- length(e)
  d <- lapply(S, \(v) sqrt(sum(om^2 * v^2))); clp <- if (!is.null(cl)) { g <- rowsum(om * (e - m), cl[ok][ok2]); G <- nrow(g); if (G > 1) sqrt(sum(g^2) * G / (G - 1)) else NA_real_ } else NA_real_
  list(est = m, se_hc = d$se_hc, se_cl = d$se_cl, se_hac30 = d$se_hac30, se_hac60 = d$se_hac60, se_emp = sqrt(sum(om^2 * (e - m)^2) * n / (n - 1)), se_clp = clp, n = n, tau2 = tau2) }
WN <- c("iv", "re", "equal", "pop")
aball <- function(P, by) { out <- list(); for (wn in WN) { z <- P[, { a <- wagg(est, .SD[, SEV, with = FALSE], wn, pop15); b <- if (year[1] == REF) list(est = 0, se_hc = 0, se_cl = 0, se_hac30 = 0, se_hac60 = 0, se_emp = 0, se_clp = NA, n = a$n, tau2 = NA_real_) else { Sr <- .SD[, SEVR, with = FALSE]; setnames(Sr, SEV); wagg(est_rel, Sr, wn, pop15) }
      .(wpair = wn, est = a$est, se_hc = a$se_hc, se_cl = a$se_cl, se_hac30 = a$se_hac30, se_hac60 = a$se_hac60, se_emp = a$se_emp, n_pairs = a$n, tau2 = a$tau2, est_rel = b$est, se_rel_hc = b$se_hc, se_rel_cl = b$se_cl, se_rel_hac30 = b$se_hac30, se_rel_hac60 = b$se_hac60, se_rel_emp = b$se_emp, n_pairs_rel = b$n, tau2_rel = b$tau2) }, by = by]; out[[wn]] <- z }; rbindlist(out) }
ab <- merge(aball(pp, c("source", "outcome", "unit", "rule", "wpt", "year")), c51, by = c("source", "outcome", "year"), all.x = TRUE)
ab[, `:=`(se_ratio = se_hac30 / se39h_hac30, se_ratio_rel = se_rel_hac30 / se39h_rel_hac30, se_ratio_hc = se_hc / se39h_hc, se_ratio_rel_hc = se_rel_hc / se39h_rel_hc, se_ratio_cl = se_cl / se39, se_ratio_rel_cl = se_rel_cl / se39_rel,
          diff_sd = (est - est39) / sd_base, diff_rel_sd = (est_rel - est39_rel) / sd_base, diff_t = (est - est39) / se39, diff_rel_t = (est_rel - est39_rel) / se39_rel)]
abx <- merge(aball(pp[pair != "NJ-NY"], c("source", "outcome", "unit", "rule", "wpt", "year")), c51, by = c("source", "outcome", "year"), all.x = TRUE)[, drop := "NJ-NY"]   # the narrowing without NJ-NY
# ---- SE ratios: all-boundary aggregate vs 39 (HAC30 / HAC30 main; HC1 / HC1 and cluster / cluster alongside); per pair vs the pooled per-pair fit (HAC30)
ratio_all <- ab[unit == "tract" & ((wpt == "iv" & wpair == "iv") | (wpt == "pop" & wpair == "pop")), .(ratio_level_2017 = se_ratio[year == REF][1], ratio_level_2017_hc = se_ratio_hc[year == REF][1], ratio_level_2017_cl = se_ratio_cl[year == REF][1], diff_level_2017_sd = diff_sd[year == REF][1], diff_level_2017_t = diff_t[year == REF][1],
  ratio_change_med = median(se_ratio_rel[year > REF], na.rm = TRUE), ratio_change_min = min(se_ratio_rel[year > REF], na.rm = TRUE), ratio_change_max = max(se_ratio_rel[year > REF], na.rm = TRUE), ratio_change_med_hc = median(se_ratio_rel_hc[year > REF], na.rm = TRUE), ratio_change_med_cl = median(se_ratio_rel_cl[year > REF], na.rm = TRUE),
  diff_change_sd_med = median(abs(diff_rel_sd[year > REF]), na.rm = TRUE), diff_change_t_max = max(abs(diff_rel_t[year > REF]), na.rm = TRUE), est39_2017 = est39[year == REF][1], se39_2017 = se39[year == REF][1], se39h_hc_2017 = se39h_hc[year == REF][1], se39h_hac30_2017 = se39h_hac30[year == REF][1], se39h_hac60_2017 = se39h_hac60[year == REF][1],
  est_2017 = est[year == REF][1], se_hc_2017 = se_hc[year == REF][1], se_cl_2017 = se_cl[year == REF][1], se_hac30_2017 = se_hac30[year == REF][1], se_hac60_2017 = se_hac60[year == REF][1], se_emp_2017 = se_emp[year == REF][1], ratio_emp_cl_2017 = se_emp[year == REF][1] / se39[year == REF][1], ratio_emp_cl_change_med = median(se_rel_emp[year > REF] / se39_rel[year > REF], na.rm = TRUE)), by = .(source, outcome, rule, wpt, wpair)]
pr <- merge(pp[rule != "pooled"], pooled[, .(source, outcome, pair, unit, year, est_p = est, se_p = se_hac30, se_p_hc = se_hc, est_rel_p = est_rel, se_rel_p = se_hac30_rel, se_rel_p_hc = se_hc_rel)], by = c("source", "outcome", "pair", "unit", "year"))
pr[, `:=`(ratio = se_hac30 / se_p, ratio_rel = se_hac30_rel / se_rel_p, ratio_hc = se_hc / se_p_hc, ratio_rel_hc = se_hc_rel / se_rel_p_hc, diff_t = (est - est_p) / se_p, diff_rel_t = (est_rel - est_rel_p) / se_rel_p)]
ratio_pair <- pr[, .(n_pairs = uniqueN(pair), pair_ratio_level_2017_med = median(ratio[year == REF], na.rm = TRUE), pair_ratio_level_2017_hc = median(ratio_hc[year == REF], na.rm = TRUE), ratio_level_2017_q25 = quantile(ratio[year == REF], .25, na.rm = TRUE), ratio_level_2017_q75 = quantile(ratio[year == REF], .75, na.rm = TRUE),
  pair_ratio_change_med = median(ratio_rel[year > REF], na.rm = TRUE), pair_ratio_change_hc = median(ratio_rel_hc[year > REF], na.rm = TRUE), share_pairs_gain_level = mean(ratio[year == REF] < 1, na.rm = TRUE), share_pairs_gain_change = mean(ratio_rel[year > REF] < 1, na.rm = TRUE),
  diff_level_t_med = median(abs(diff_t[year == REF]), na.rm = TRUE), share_diff_level_t2 = mean(abs(diff_t[year == REF]) > 2, na.rm = TRUE), diff_change_t_med = median(abs(diff_rel_t[year > REF]), na.rm = TRUE)), by = .(source, outcome, unit, rule, wpt)]
# ---- along-boundary variation of D(beta, 2017): the local effective-rate discontinuity per point vs the pair aggregate (length-weighted); segment means D_seg
Dk <- lf[unit == "tract" & source == "corelogic" & outcome == "eff" & year == REF & rule != "pooled" & is.finite(est)]; Dk <- merge(Dk, bwt[unit == "tract" & source == "corelogic" & outcome == "eff", .(pair, rule, k, len_km, hp, ha, n_hi, n_lo, neff_hi, neff_lo, seg)], by = c("pair", "rule", "k"))
Dseg <- Dk[rule == "b30", .(D_seg = weighted.mean(est, len_km), se_seg = sqrt(weighted.mean(se_hac30^2, len_km)), K = .N, len_pts = sum(len_km)), by = .(pair, seg)]
Dk <- rbind(Dk[, points := "all"], Dk[pmin(neff_hi, neff_lo) >= 10][, points := "Kish n >= 10 per side"])
Dp <- Dk[, { Dbar <- weighted.mean(est, len_km); .(K = .N, len_km = sum(len_km), D_pair = Dbar, sd_within = sqrt(weighted.mean((est - Dbar)^2, len_km)), mean_se2 = weighted.mean(se_hc^2, len_km), mean_se2_hac = weighted.mean(se_hac30^2, len_km),
  sh_len_disagree = weighted.mean(sign(est) != sign(Dbar), len_km), sh_len_disagree_sig = weighted.mean(sign(est) != sign(Dbar) & abs(est) > 2 * se_hac30, len_km), D_min = min(est), D_max = max(est)) }, by = .(pair, rule, points)]
Dp[, `:=`(sd_within_adj = sqrt(pmax(sd_within^2 - mean_se2, 0)), sd_within_adj_hac = sqrt(pmax(sd_within^2 - mean_se2_hac, 0)))]
Dsum <- Dp[, .(pairs = .N, points = sum(K), len_km = sum(len_km), sd_between = sqrt(weighted.mean((D_pair - weighted.mean(D_pair, len_km))^2, len_km)), sd_within = sqrt(weighted.mean(sd_within^2, len_km)), sd_within_adj = sqrt(weighted.mean(sd_within_adj^2, len_km)), sd_within_adj_hac = sqrt(weighted.mean(sd_within_adj_hac^2, len_km)),
  sh_len_disagree = weighted.mean(sh_len_disagree, len_km), sh_len_disagree_sig = weighted.mean(sh_len_disagree_sig, len_km), sh_pairs_any_disagree = mean(sh_len_disagree > 0)), by = .(rule, points)]
# ---- grouped contrasts: pair blocks (40's groups) and segment blocks (segments above / below the length-weighted median of D_seg); SE from the pair / HAC SEs, the between-block dispersion and (segments) clustered by pair
pg <- fread(file.path(OUT, "c52_pair_groups.csv"))[, .(pair, g_rate, gap1617)]; HIG <- "above-median rate gap"; LOG <- "below-median rate gap"
segtab <- merge(segtab, Dseg, by = c("pair", "seg"), all.x = TRUE); segtab <- merge(segtab, Dp[rule == "b30" & points == "all", .(pair, D_pair)], by = "pair", all.x = TRUE); segtab <- merge(segtab, pg, by = "pair", all.x = TRUE)
if (any(is.finite(segtab$D_seg))) { wm <- function(x, w) { o <- order(x); x <- x[o]; w <- w[o]; x[which(cumsum(w) >= sum(w) / 2)[1]] }; mseg <- wm(segtab[is.finite(D_seg), D_seg], segtab[is.finite(D_seg), len_km]); mpair <- wm(Dp[rule == "b30" & points == "all", D_pair], Dp[rule == "b30" & points == "all", len_km])
  segtab[, `:=`(g_seg = fifelse(D_seg > mseg, HIG, LOG), g_pair_D = fifelse(D_pair > mpair, HIG, LOG))] }
gmc <- function(P, bycols, blockcols, clcol = NULL) { out <- list(); for (wn in WN) { z <- P[year != REF & !is.na(g), { Sr <- .SD[, SEVR, with = FALSE]; setnames(Sr, SEV); cl <- if (is.null(clcol)) NULL else get(clcol)
      a <- wagg(est_rel[g == HIG], Sr[g == HIG], wn, pop15[g == HIG], cl[g == HIG]); b <- wagg(est_rel[g == LOG], Sr[g == LOG], wn, pop15[g == LOG], cl[g == LOG])
      .(weighting = wn, est_hi = a$est, est_lo = b$est, contrast = a$est - b$est, se = sqrt(a$se_hac30^2 + b$se_hac30^2), se_hc = sqrt(a$se_hc^2 + b$se_hc^2), se_hac60 = sqrt(a$se_hac60^2 + b$se_hac60^2), se_emp = sqrt(a$se_emp^2 + b$se_emp^2), se_clp = sqrt(a$se_clp^2 + b$se_clp^2), n_hi = a$n, n_lo = b$n, tau2_hi = a$tau2, tau2_lo = b$tau2) }, by = bycols]; out[[wn]] <- z }; rbindlist(out) }
gp <- merge(pp[wpt == "iv"], pg[, .(pair, g = g_rate)], by = "pair"); gc <- gmc(gp, c("source", "outcome", "unit", "rule", "year"))[, blocks := "pairs (40's groups)"]
gp2 <- merge(pp[wpt == "iv"], unique(segtab[, .(pair, g = g_pair_D)]), by = "pair"); gc2 <- gmc(gp2, c("source", "outcome", "unit", "rule", "year"))[, blocks := "pairs (local D)"]
ss <- merge(sa[wpt == "iv"], segtab[, .(pair, seg, g = g_seg, pop15, len_km)], by = c("pair", "seg")); gc3 <- gmc(ss, c("source", "outcome", "unit", "rule", "year"), clcol = "pair")[, blocks := "segments"]
gc <- rbind(gc, gc2, gc3, fill = TRUE); gc[, `:=`(p = 2 * pnorm(-abs(contrast / se)), p_emp = 2 * pnorm(-abs(contrast / se_emp)))]
c52f <- file.path(OUT, "c52_grouped_diff_in_disc.csv.gz")
if (file.exists(c52f)) { c52 <- fread(c52f)[grepl("^contrast", group) & grouping == "rate gap median" & sample == "all borders" & weight == "equal" & bw %in% c("h = 15", "outcome-specific"), .(source, outcome, year, bw, contrast40 = est_rel_2017, se40 = se_rel, h40 = h)]
  gc <- merge(gc, dcast(c52, source + outcome + year ~ bw, value.var = c("contrast40", "se40", "h40")), by = c("source", "outcome", "year"), all.x = TRUE) }
gc <- merge(gc, LBL, by = c("source", "outcome"), all.x = TRUE)
gsum <- gc[, { f <- function(yrs, col = "contrast", scol = "se") { z <- .SD[year %in% yrs & is.finite(get(col))]; if (!nrow(z)) c(NA_real_, NA_real_) else c(mean(z[[col]]), sqrt(mean(z[[scol]]^2))) }
  pre <- .SD[year < REF & is.finite(contrast) & is.finite(se_emp) & se_emp > 0]; sl <- if (nrow(pre) >= 3) { m <- lm(contrast ~ year, pre, weights = 1 / se_emp^2); c(coef(m)[2], sqrt(vcov(m)[2, 2])) } else c(NA_real_, NA_real_)
  a <- f(2018:2019); ae <- f(2018:2019, "contrast", "se_emp"); b <- f(2020:2024); be <- f(2020:2024, "contrast", "se_emp"); bc <- f(2020:2024, "contrast", "se_clp"); b6 <- f(2020:2024, "contrast", "se_hac60"); pm <- f(2013:2016); pe <- f(2013:2016, "contrast", "se_emp")
  c15 <- if ("contrast40_h = 15" %in% names(.SD)) f(2020:2024, "contrast40_h = 15", "se40_h = 15") else c(NA_real_, NA_real_); co <- if ("contrast40_outcome-specific" %in% names(.SD)) f(2020:2024, "contrast40_outcome-specific", "se40_outcome-specific") else c(NA_real_, NA_real_)
  .(pre = pm[1], pre_se = pm[2], pre_se_emp = pe[2], pre_slope = sl[1], pre_slope_se = sl[2], post1819 = a[1], post1819_se = a[2], post1819_se_emp = ae[2], post2024 = b[1], post2024_se = b[2], post2024_se_hac60 = b6[2], post2024_se_emp = be[2], post2024_se_clp = bc[2], n_hi = round(mean(n_hi)), n_lo = round(mean(n_lo)),
    c40_h15 = c15[1], c40_h15_se = c15[2], c40_opt = co[1], c40_opt_se = co[2], tau2_hi = mean(tau2_hi[year > REF], na.rm = TRUE), tau2_lo = mean(tau2_lo[year > REF], na.rm = TRUE)) }, by = .(source, outcome, label, unit, rule, blocks, weighting)]
# ---- write
bq2 <- merge(bwt[rule != "pooled"], lf[year == REF & is.finite(est), .(pair, unit, rule, k, source, outcome)], by = c("pair", "unit", "rule", "k", "source", "outcome"))
fwrite(merge(lf, LBL[, .(source, outcome, label)], by = c("source", "outcome")), file.path(PARTS, sprintf("c53_local_fits%s.csv.gz", SFXO)), compress = "gzip")   # large: parts/ (gitignored)
fwrite(bwt, file.path(PARTS, sprintf("c53_bandwidths%s.csv.gz", SFXO)), compress = "gzip"); fwrite(pa, file.path(PARTS, sprintf("c53_pair_aggregates%s.csv.gz", SFXO)), compress = "gzip"); fwrite(sa, file.path(PARTS, sprintf("c53_segment_aggregates%s.csv.gz", SFXO)), compress = "gzip")
fwrite(rbind(ab, abx, fill = TRUE), file.path(OUT, sprintf("c53_all_boundaries%s.csv.gz", SFXO)), compress = "gzip"); fwrite(merge(ratio_all, ratio_pair[unit == "tract"], by = c("source", "outcome", "rule", "wpt"), all = TRUE), file.path(OUT, sprintf("c53_se_ratios%s.csv", SFXO)))
fwrite(Dp, file.path(OUT, sprintf("c53_D_variation_pairs%s.csv", SFXO))); fwrite(Dsum, file.path(OUT, sprintf("c53_D_variation%s.csv", SFXO))); fwrite(segtab, file.path(OUT, sprintf("c53_segments%s.csv", SFXO))); fwrite(endsum, file.path(OUT, sprintf("c53_endpoints%s.csv", SFXO)))
fwrite(gc, file.path(OUT, sprintf("c53_grouped_contrasts%s.csv.gz", SFXO)), compress = "gzip"); fwrite(gsum, file.path(OUT, sprintf("c53_grouped_contrasts_summary%s.csv", SFXO)))
fwrite(bq2[, .(points = .N, ha_med = median(ha), ha_q90 = quantile(ha, .9), sh_ha_200 = mean(ha >= 200), hp_med = median(hp), hp_q10 = quantile(hp, .1), hp_q90 = quantile(hp, .9), sh_hp_gt15 = mean(hp > 15), sh_met = mean(met), neff_med = median(pmin(neff_hi, neff_lo))), by = .(unit, rule, source, outcome)], file.path(OUT, sprintf("c53_bandwidth_summary%s.csv", SFXO)))
# ---- summary
sink(file.path(OUT, sprintf("c53_adaptive_bandwidth_rd%s.txt", SFXO)), split = TRUE)
cat(sprintf("Adaptive-bandwidth border RD (ENDFIX=%d, rules %s): %d pairs, %d boundary points (10 km), %d tracts and %d districts within 60 mi; %d tract outcomes, %d district-unit outcomes; local fits %s; runtime %.1f min on %d cores (median %.0f s per pair-unit, max %.0f s)\n",
            ENDFIX, paste(RULES, collapse = ","), uniqueN(lf$pair), nrow(bp[pair %in% unique(lf$pair)]), nrow(tr[pair %in% unique(lf$pair)]), nrow(dtr[pair %in% unique(lf$pair)]), uniqueN(paste(lf$source, lf$outcome)[lf$unit == "tract"]), uniqueN(lf$outcome[lf$unit == "district"]), format(nrow(lf), big.mark = ","), RT, CORES, median(secs), max(secs)))
cat("\n== end points: units whose foot point is a line end (end_foot) and whose projection beyond the end exceeds 5 km (beyond; dropped when ENDFIX=1), pairs with any\n")
print(as.data.frame(endtab[, .(n = .N, n_end_foot = sum(end_foot), n_beyond = sum(beyond), pop_beyond_sh = round(sum(pop[beyond]) / sum(pop), 3), pairs_beyond = uniqueN(pair[beyond])), by = unit]), row.names = FALSE); print(as.data.frame(endsum[1:min(12, .N)]), row.names = FALSE)
cat(sprintf("\n== segments: ~%d km cuts merged to Kish n >= %g per side within 15 mi\n", SEGL, SEGK))
print(as.data.frame(segtab[, .(segments = .N, pairs = uniqueN(pair), len_med = median(len_km), len_min = min(len_km), len_max = max(len_km), kish_min_med = median(kish_min), with_D = sum(is.finite(D_seg)), sh_group_differs_from_pair_40 = mean(g_seg != g_rate, na.rm = TRUE), sh_group_differs_from_pair_localD = mean(g_seg != g_pair_D, na.rm = TRUE), pairs_split = uniqueN(pair[!is.na(g_seg) & g_seg != g_pair_D]))]), row.names = FALSE)
cat("\n== bandwidths chosen (points with an estimate in 2017; outcomes pooled): h_along km and h_perp mi by unit and rule\n")
print(as.data.frame(bq2[, .(points = .N, ha_med = median(ha), ha_q90 = quantile(ha, .9), sh_ha_200 = mean(ha >= 200), hp_med = median(hp), hp_q10 = quantile(hp, .1), hp_q90 = quantile(hp, .9), sh_hp_gt15 = mean(hp > 15), sh_met = mean(met), neff_med = median(pmin(neff_hi, neff_lo))), by = .(unit, rule)]), row.names = FALSE)
cat("\n== SE types for the all-boundary aggregate, effective rate (tract units): 2017 level and the 2023 change; 39's pooled RD re-estimated with the same SE types (est39h = WLS replica of c51's est39)\n")
print(as.data.frame(ab[unit == "tract" & outcome == "eff" & rule %in% c("pooled", "b30") & year %in% c(REF, 2023) & ((wpt == "iv" & wpair %in% c("iv", "re")) | (wpt == "pop" & wpair == "pop")), .(rule, wpt, wpair, year, est = round(est, 3), se_hc = round(se_hc, 3), se_cl = round(se_cl, 3), se_hac30 = round(se_hac30, 3), se_hac60 = round(se_hac60, 3), se_emp = round(se_emp, 3), est39 = round(est39, 3), est39h = round(est39h, 3), se39_cl = round(se39, 3), se39h_hc = round(se39h_hc, 3), se39h_hac30 = round(se39h_hac30, 3), se39h_hac60 = round(se39h_hac60, 3),
  est_rel = round(est_rel, 3), se_rel_hc = round(se_rel_hc, 3), se_rel_hac30 = round(se_rel_hac30, 3), se_rel_hac60 = round(se_rel_hac60, 3), se_rel_emp = round(se_rel_emp, 3), est39_rel = round(est39_rel, 3), se39_rel_cl = round(se39_rel, 3), se39h_rel_hac30 = round(se39h_rel_hac30, 3), n_pairs)][order(wpt, wpair, rule, year)]), row.names = FALSE)
cat("\n== SE ratios vs 39 by rule and weighting (HAC30 / HAC30 main; _hc: HC1 / HC1; _cl: county-cluster / county-cluster; _emp: between-pair empirical / 39's county-cluster): median across outcomes, 2017 level and changes (median 2018+)\n")
print(as.data.frame(ratio_all[, .(n_out = .N, lev17 = round(median(ratio_level_2017, na.rm = TRUE), 2), lev17_min = round(min(ratio_level_2017, na.rm = TRUE), 2), lev17_max = round(max(ratio_level_2017, na.rm = TRUE), 2), chg = round(median(ratio_change_med, na.rm = TRUE), 2), chg_min = round(min(ratio_change_med, na.rm = TRUE), 2), chg_max = round(max(ratio_change_med, na.rm = TRUE), 2),
  lev17_hc = round(median(ratio_level_2017_hc, na.rm = TRUE), 2), chg_hc = round(median(ratio_change_med_hc, na.rm = TRUE), 2), lev17_cl = round(median(ratio_level_2017_cl, na.rm = TRUE), 2), chg_cl = round(median(ratio_change_med_cl, na.rm = TRUE), 2), lev17_emp = round(median(ratio_emp_cl_2017, na.rm = TRUE), 2), chg_emp = round(median(ratio_emp_cl_change_med, na.rm = TRUE), 2)), by = .(rule, wpt, wpair)]), row.names = FALSE)
cat("\n== per outcome, population weights within and across pairs (like-for-like with 39): estimates and SEs of the 2017 level, ratios HAC30 / HAC30\n")
print(as.data.frame(ratio_all[wpt == "pop"][order(rule, source, outcome), .(rule, outcome, est39 = round(est39_2017, 3), se39_cl = round(se39_2017, 3), se39_hac30 = round(se39h_hac30_2017, 3), se39_hac60 = round(se39h_hac60_2017, 3), est = round(est_2017, 3), se_hc = round(se_hc_2017, 3), se_hac30 = round(se_hac30_2017, 3), se_hac60 = round(se_hac60_2017, 3), se_emp = round(se_emp_2017, 3), r_lev17 = round(ratio_level_2017, 2), r_lev17_hc = round(ratio_level_2017_hc, 2), r_chg = round(ratio_change_med, 2), r_chg_hc = round(ratio_change_med_hc, 2), d_lev17_t = round(diff_level_2017_t, 1), d_chg_t_max = round(diff_change_t_max, 1))]), row.names = FALSE)
cat("\n== per outcome, inverse-variance within and across pairs (HAC30 weights): ratios and point differences\n")
print(as.data.frame(ratio_all[wpt == "iv"][order(rule, source, outcome), .(rule, outcome, r_lev17 = round(ratio_level_2017, 2), r_lev17_hc = round(ratio_level_2017_hc, 2), r_chg = round(ratio_change_med, 2), r_chg_hc = round(ratio_change_med_hc, 2), est39 = round(est39_2017, 3), est = round(est_2017, 3), d_lev17_t = round(diff_level_2017_t, 1), d_chg_t_max = round(diff_change_t_max, 1))]), row.names = FALSE)
cat("\n== per pair: HAC30 SE of the adaptive pair aggregate / HAC30 SE of the pooled per-pair fit (h = 15), median across pairs (_hc: HC1 / HC1); share of pairs with a ratio < 1\n")
print(as.data.frame(ratio_pair[unit == "tract" & rule == "b30"][order(wpt, source, outcome), .(wpt, outcome, n_pairs, lev17 = round(pair_ratio_level_2017_med, 2), lev17_hc = round(pair_ratio_level_2017_hc, 2), chg = round(pair_ratio_change_med, 2), chg_hc = round(pair_ratio_change_hc, 2), sh_gain_lev = round(share_pairs_gain_level, 2), sh_gain_chg = round(share_pairs_gain_change, 2))]), row.names = FALSE)
cat("\n== the rate discontinuity and its narrowing, population weights within and across pairs (tract units), with and without NJ-NY\n")
print(as.data.frame(rbind(ab[unit == "tract" & outcome == "eff" & wpt == "pop" & wpair == "pop" & rule %in% c("pooled", "a", "b30", "b60", "c") & year %in% c(REF, 2020, 2023)][, drop := "none"], abx[unit == "tract" & outcome == "eff" & wpt == "pop" & wpair == "pop" & rule %in% c("pooled", "b30") & year %in% c(REF, 2020, 2023)], fill = TRUE)[, .(drop, rule, year, est = round(est, 3), se_hac30 = round(se_hac30, 3), se_emp = round(se_emp, 3), est_rel = round(est_rel, 3), se_rel_hac30 = round(se_rel_hac30, 3), se_rel_emp = round(se_rel_emp, 3), est39 = round(est39, 3), est39_rel = round(est39_rel, 3), n_pairs)][order(drop, rule, year)]), row.names = FALSE)
cat("\n== along-boundary variation of D(beta, 2017) (effective rate, pp): length-weighted between-pair SD of the pair means vs within-pair SD of the local estimates (raw; net of HC1 noise; net of HAC30 noise); share of boundary length where the local sign differs from the pair's (sig: |D| > 2 HAC30 SE)\n")
print(as.data.frame(Dsum[, lapply(.SD, \(x) if (is.numeric(x)) round(x, 3) else x)]), row.names = FALSE)
if (nrow(lf[unit == "district"])) { cat("\n== district units (pupil-weighted centroids, weights = pupils x kernel): 2017 level and 2020-24 mean change of the all-boundary aggregate (population = pupils within 15 mi; inverse-variance HAC30) vs tract units\n")
  z <- ab[outcome %in% names(DOUT) & rule %in% c("pooled", "b30") & ((wpt == "pop" & wpair == "pop") | (wpt == "iv" & wpair == "re")), .(lev17 = est[year == REF][1], lev17_se = se_hac30[year == REF][1], lev17_emp = se_emp[year == REF][1], chg2024 = mean(est_rel[year %in% 2020:2024]), chg2024_se = sqrt(mean(se_rel_hac30[year %in% 2020:2024]^2)), chg2024_emp = sqrt(mean(se_rel_emp[year %in% 2020:2024]^2)), n_blocks = n_pairs[year == REF][1]), by = .(outcome, unit, rule, wpt, wpair)]
  print(as.data.frame(z[order(outcome, wpt, rule, unit)][, lapply(.SD, \(x) if (is.numeric(x)) round(x, 3) else x)]), row.names = FALSE) }
cat("\n== grouped contrast (above minus below-median gap) of the change vs 2017, b30: pair blocks (40's groups; pairs grouped by local D) and segment blocks; mean 2020-24 [SE from HAC30 pair SEs | between-block | clustered by pair], 2018-19, pre mean 2013-16 and pre slope; 40's contrasts\n")
for (bl in unique(gsum$blocks)) for (un in unique(gsum$unit)) { z <- gsum[blocks == bl & unit == un & rule == "b30"]; if (!nrow(z)) next; cat(sprintf("\n-- %s, %s units\n", bl, un))
  print(as.data.frame(z[order(source, outcome, weighting), .(outcome, weighting, n = sprintf("%d/%d", n_hi, n_lo), pre = sprintf("%+.3f (%.3f)", pre, pre_se_emp), pre_slope = sprintf("%+.4f (%.4f)", pre_slope, pre_slope_se), post1819 = sprintf("%+.3f (%.3f)", post1819, post1819_se_emp), post2024 = sprintf("%+.3f [%.3f | %.3f | %s]", post2024, post2024_se, post2024_se_emp, ifelse(is.finite(post2024_se_clp), sprintf("%.3f", post2024_se_clp), "-")), c40_h15 = sprintf("%+.3f (%.3f)", c40_h15, c40_h15_se), c40_opt = sprintf("%+.3f (%.3f)", c40_opt, c40_opt_se))]), row.names = FALSE) }
sink()
# ---- figures: profiles along three long boundaries; SE-ratio summary; contrast series (pair vs segment blocks)
PROF <- intersect(c("NJ-NY", "IL-IN", "NC-SC"), unique(lf$pair))
if (length(PROF) && all(c("a", "b30", "c") %in% RULES)) { z <- merge(lf[unit == "tract" & pair %in% PROF & source == "corelogic" & outcome == "eff" & year == REF & rule %in% c("a", "b30", "c")], bwt[unit == "tract" & source == "corelogic" & outcome == "eff", .(pair, rule, k, arc_km, hp, ha, n_hi, n_lo)], by = c("pair", "rule", "k"))
  z <- merge(z, pooled[unit == "tract" & source == "corelogic" & outcome == "eff" & year == REF, .(pair, est_p = est)], by = "pair")
  z1 <- melt(z[, .(pair, rule, arc_km, `h_along (km)` = ha, `h_perp (mi)` = hp, `tracts in window (min side)` = as.numeric(pmin(n_hi, n_lo)))], id.vars = c("pair", "rule", "arc_km"))
  g1 <- ggplot(z1, aes(arc_km, value, colour = rule)) + geom_line(linewidth = .4) + geom_point(size = .5) + facet_grid(variable ~ pair, scales = "free") + scale_colour_manual(NULL, values = c(a = "grey50", b30 = "#2166ac", c = "#b2182b")) +
    labs(x = "position along the boundary (km)", y = NULL, title = "Local bandwidths along three boundaries (effective rate, 2017 level)", subtitle = "a: fixed 15 mi x 30 km; b30: nearest-neighbour (Kish n >= 30 per side); c: local MSE-optimal h_perp within b60's along-window") + theme_ptax(8) + theme(legend.position = "bottom")
  g2 <- ggplot(z, aes(arc_km, est, colour = rule)) + geom_hline(yintercept = 0, colour = "grey60") + geom_hline(aes(yintercept = est_p), linetype = "22") + geom_ribbon(aes(ymin = est - 1.96 * se_hac30, ymax = est + 1.96 * se_hac30, fill = rule), alpha = .12, colour = NA) + geom_line(linewidth = .4) + geom_point(size = .5) +
    facet_wrap(~ pair, scales = "free_x", ncol = 1) + scale_colour_manual(NULL, values = c(a = "grey50", b30 = "#2166ac", c = "#b2182b")) + scale_fill_manual(NULL, values = c(a = "grey50", b30 = "#2166ac", c = "#b2182b")) +
    labs(x = "position along the boundary (km)", y = "local discontinuity in the effective rate, 2017 (pp, higher-rate minus lower-rate side); 95% CI (spatial HAC, 30 km)", title = "D(beta, 2017) along the boundary; dashed = the pair's pooled fit (h = 15)") + theme_ptax(8) + theme(legend.position = "bottom")
  ggsave(file.path(OUT, sprintf("figures/c53_profiles_bandwidths%s.png", SFXO)), g1, width = 12, height = 7, dpi = 150); ggsave(file.path(OUT, sprintf("figures/c53_profiles_D%s.png", SFXO)), g2, width = 10, height = 9, dpi = 150) }
z <- melt(ratio_all, id.vars = c("source", "outcome", "rule", "wpt"), measure.vars = c("ratio_level_2017", "ratio_change_med"), variable.name = "what")[, what := fifelse(what == "ratio_level_2017", "2017 level", "changes vs 2017 (median 2018+)")]
z <- merge(z, LBL[, .(source, outcome, label)], by = c("source", "outcome"))[, weights := fifelse(wpt == "iv", "inverse-variance within and across pairs", "population within and across pairs")]
g3 <- ggplot(z, aes(value, label, colour = rule)) + geom_vline(xintercept = 1, colour = "grey50") + geom_point(position = position_dodge(width = .5), size = 1.6) + facet_grid(weights ~ what) + scale_colour_manual(NULL, values = c(a = "grey50", b30 = "#2166ac", b60 = "#7fb3d5", c = "#b2182b", pooled = "black")) +
  labs(x = "spatial-HAC (30 km) SE of the all-boundary aggregate / HAC SE of 39's pooled RD (h = 15); 'pooled' = one fit per pair at h = 15 aggregated the same way", y = NULL, title = "Precision of the adaptive estimator relative to the pooled fixed-bandwidth RD") + theme_ptax(8) + theme(legend.position = "bottom")
ggsave(file.path(OUT, sprintf("figures/c53_se_ratio%s.png", SFXO)), g3, width = 10, height = 3 + .5 * uniqueN(z$label), dpi = 150)
z <- gc[rule == "b30" & unit == "tract" & ((blocks == "pairs (40's groups)" & weighting %in% c("re", "equal", "pop")) | (blocks == "segments" & weighting %in% c("equal", "re")))][, series := paste0(fifelse(blocks == "segments", "segment blocks, ", "pair blocks, "), c(iv = "inverse-variance", re = "DL random effects", equal = "equal", pop = "population")[weighting])]
z[, se := fifelse(blocks == "segments" & is.finite(se_clp), se_clp, se_emp)]   # CI: between-block dispersion (pairs), clustered by pair (segments)
if ("contrast40_h = 15" %in% names(gc)) z <- rbind(z[, .(source, outcome, label, year, series, contrast, se)], unique(gc[rule == "b30" & unit == "tract" & blocks == "segments" & weighting == "equal", .(source, outcome, label, year, series = "40: fixed h = 15, equal pairs", contrast = `contrast40_h = 15`, se = `se40_h = 15`)])) else z <- z[, .(source, outcome, label, year, series, contrast, se)]
z <- merge(z, LBL[, .(source, outcome, sd_base)], by = c("source", "outcome"))[is.finite(contrast) & is.finite(sd_base)]
if (nrow(z)) { g4 <- ggplot(z, aes(year, contrast / sd_base, colour = series)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = REF + .5, linetype = "22", colour = "grey50") + geom_pointrange(aes(ymin = (contrast - 1.96 * se) / sd_base, ymax = (contrast + 1.96 * se) / sd_base), position = position_dodge(width = .7), size = .15, linewidth = .3) +
    geom_line(position = position_dodge(width = .7), linewidth = .3) + facet_wrap(~ label, scales = "free_y", ncol = 4, labeller = label_wrap_gen(30)) + scale_x_continuous(breaks = seq(2012, 2024, 2)) + scale_colour_brewer(NULL, palette = "Dark2") +
    labs(x = NULL, y = "contrast above minus below-median rate gap of the change in the discontinuity vs 2017, SD units; 95% CI", title = "Grouped contrast with pair blocks (CI from the between-pair dispersion) and ~100 km segment blocks (CI clustered by pair), rule b30; 40's fixed-bandwidth contrast (county-clustered CI)") + theme_ptax(8) + theme(legend.position = "bottom")
  ggsave(file.path(OUT, sprintf("figures/c53_grouped_contrasts%s.png", SFXO)), g4, width = 13, height = 2.5 + 2.3 * ceiling(uniqueN(z$label) / 4), dpi = 150) }
# ---- flat-pre / moves-post flags: (a) the all-boundary delta series (population and DL weights), (b) the grouped contrasts (DL and equal; pair and segment blocks). Pre slope = WLS of the
# delta series on year over 2013-2017 (2017 = 0 by construction, given the median pre-year weight), weights 1 / between-block SE^2; post means 2018-19 and 2020-24 with SE = sqrt(mean SE^2); pass = |t_pre| < 2 and |t_post| > 2
flagf <- function(year, e, se) { ok <- is.finite(e) & is.finite(se) & se > 0 & year != REF; pre <- year %in% 2013:2016 & ok
  sl <- if (sum(pre) >= 2) { w <- 1 / se[pre]^2; m <- lm(y ~ x, data.frame(y = c(e[pre], 0), x = c(year[pre], REF)), weights = c(w, median(w))); c(coef(m)[2], sqrt(vcov(m)[2, 2])) } else c(NA_real_, NA_real_)
  pm <- function(yrs) { z <- ok & year %in% yrs; if (!any(z)) c(NA_real_, NA_real_) else c(mean(e[z]), sqrt(mean(se[z]^2))) }; a <- pm(2018:2019); b <- pm(2020:2024)
  list(pre_slope = sl[1], pre_slope_se = sl[2], pre_t = sl[1] / sl[2], post1819 = a[1], post1819_se = a[2], post1819_t = a[1] / a[2], post2024 = b[1], post2024_se = b[2], post2024_t = b[1] / b[2], flat_pre = is.finite(sl[1]) && abs(sl[1] / sl[2]) < 2,
       moves = (is.finite(a[1]) && abs(a[1] / a[2]) > 2) || (is.finite(b[1]) && abs(b[1] / b[2]) > 2)) }
fa <- ab[unit == "tract" & rule == "b30" & ((wpt == "pop" & wpair == "pop") | (wpt == "iv" & wpair == "re")), c(.(series = "all-boundary delta", weighting = fifelse(wpair == "pop", "population", "DL")[1], blocks = "pairs"), flagf(year, est_rel, se_rel_emp)), by = .(source, outcome, wpair)][, wpair := NULL]
fb <- gc[unit == "tract" & rule == "b30" & weighting %in% c("re", "equal"), c(.(series = "grouped contrast", weighting = fifelse(weighting == "re", "DL", "equal")[1]), flagf(year, contrast, fifelse(blocks == "segments" & is.finite(se_clp), se_clp, se_emp))), by = .(source, outcome, blocks, weighting)][, weighting := NULL]
flags <- merge(rbind(fa, fb, fill = TRUE)[, pass := flat_pre & moves], LBL[, .(source, outcome, label, sd_base)], by = c("source", "outcome"), all.x = TRUE)[, `:=`(pre_slope_sd = pre_slope / sd_base, post1819_sd = post1819 / sd_base, post2024_sd = post2024 / sd_base)]
f39 <- fread(file.path(OUT, "c51_yearly_rd_summary.csv"))[run == "main, h = 15", .(source, outcome, flag39 = flag)]
f40 <- if (file.exists(file.path(OUT, "c52_grouped_summary.csv"))) fread(file.path(OUT, "c52_grouped_summary.csv"))[grepl("^contrast", group) & grouping == "rate gap median" & sample == "all borders" & weight == "equal" & bw == "h = 15", .(source, outcome, flag40 = flag)] else data.table(source = character(), outcome = character(), flag40 = logical())
flags <- merge(merge(flags, f39, by = c("source", "outcome"), all.x = TRUE), f40, by = c("source", "outcome"), all.x = TRUE); fwrite(flags, file.path(OUT, sprintf("c53_flags%s.csv", SFXO)))
# ---- dose-response in the local treatment: points with a local D(beta, 2017) (rule b30) and Kish n >= 10 per side; bins = length-weighted quartiles of D, a 5-bin version with D < 0 separate, and within-pair quartiles of
# D demeaned by pair (length-weighted); per bin and year the length-weighted and DL mean of the local level / delta, SE from the between-point dispersion clustered by pair; slopes of the bin means on the bin's mean D and point-level slopes
wq <- function(x, w, p) { o <- order(x); x <- x[o]; w <- w[o]; cw <- cumsum(w) / sum(w); sapply(p, \(q) x[which(cw >= q)[1]]) }
bagg <- function(e, s, w, cl, wn) { ok <- is.finite(e) & is.finite(s) & is.finite(w) & w > 0; e <- e[ok]; s <- s[ok]; w <- w[ok]; cl <- cl[ok]; n <- length(e); if (n < 3 || uniqueN(cl) < 2) return(c(NA_real_, NA_real_, n, uniqueN(cl)))
  if (wn == "DL") { sf <- pmax(s, FLOOR * median(s)); w <- 1 / (sf^2 + dl(e, sf)) }; om <- w / sum(w); m <- sum(om * e); g <- rowsum(om * (e - m), cl); G <- nrow(g); c(m, sqrt(sum(g^2) * G / (G - 1)), n, G) }
DP <- merge(lf[unit == "tract" & source == "corelogic" & outcome == "eff" & year == REF & rule == "b30" & is.finite(est), .(pair, k, D = est)], bwt[unit == "tract" & source == "corelogic" & outcome == "eff" & rule == "b30", .(pair, k, len_km, neff_hi, neff_lo)], by = c("pair", "k"))[pmin(neff_hi, neff_lo) >= 10]
DOSE <- list(); DSUM <- list(); DSL <- list()
if (nrow(DP) >= 20) { DP[, Dw := D - weighted.mean(D, len_km), by = pair]
  q4 <- wq(DP$D, DP$len_km, c(.25, .5, .75)); q4p <- wq(DP[D >= 0, D], DP[D >= 0, len_km], c(.25, .5, .75)); q4w <- wq(DP$Dw, DP$len_km, c(.25, .5, .75))
  DP[, `:=`(`quartiles of D` = as.character(cut(D, c(-Inf, q4, Inf), labels = paste0("Q", 1:4))), `D < 0 + quartiles of D >= 0` = fifelse(D < 0, "D < 0", as.character(cut(D, c(-Inf, q4p, Inf), labels = paste0("Q", 1:4)))), `within-pair quartiles` = as.character(cut(Dw, c(-Inf, q4w, Inf), labels = paste0("W", 1:4))))]
  BINS <- c("quartiles of D", "D < 0 + quartiles of D >= 0", "within-pair quartiles"); CORE_V <- unlist(lapply(names(CORE), \(sn) paste(sn, CORE[[sn]])))
  for (sv in intersect(CORE_V, unique(paste(lf$source, lf$outcome)))) { sn <- sub(" .*", "", sv); v <- sub(".* ", "", sv)
    X <- merge(lf[unit == "tract" & rule == "b30" & source == sn & outcome == v, .(pair, k, year, est, est_rel, se = se_hac30, se_rel = se_hac30_rel)], DP, by = c("pair", "k"))
    X[, `:=`(est_w = est - weighted.mean(est, len_km, na.rm = TRUE), est_rel_w = est_rel - weighted.mean(est_rel, len_km, na.rm = TRUE)), by = .(pair, year)]
    for (bn in BINS) { wp <- bn == "within-pair quartiles"; Xb <- X[, .(pair, k, year, bin = get(bn), Dk = if (wp) Dw else D, len_km, lev = if (wp) est_w else est, chg = if (wp) est_rel_w else est_rel, se, se_rel)]
      for (wn in c("length", "DL")) { z <- Xb[, { a <- bagg(lev, se, if (wn == "DL") rep(1, .N) else len_km, pair, wn); b <- if (year[1] == REF) c(0, 0, a[3], a[4]) else bagg(chg, se_rel, if (wn == "DL") rep(1, .N) else len_km, pair, wn)
          .(Dbar = weighted.mean(Dk, len_km), lev = a[1], lev_se = a[2], chg = b[1], chg_se = b[2], n_points = a[3], n_pairs = a[4]) }, by = .(bin, year)][, `:=`(source = sn, outcome = v, binning = bn, weighting = wn)]; DOSE[[length(DOSE) + 1]] <- z
        sm <- z[, c(.(Dbar = Dbar[year == REF][1], lev17 = lev[year == REF][1], lev17_se = lev_se[year == REF][1], n_points = n_points[year == REF][1], n_pairs = n_pairs[year == REF][1]), flagf(year, chg, chg_se)[c("pre_slope", "pre_slope_se", "post1819", "post1819_se", "post2024", "post2024_se")]), by = bin][, `:=`(source = sn, outcome = v, binning = bn, weighting = wn)]; DSUM[[length(DSUM) + 1]] <- sm
        sl <- function(y, s, x) { ok <- is.finite(y) & is.finite(s) & s > 0; if (sum(ok) < 3) return(c(NA_real_, NA_real_)); m <- lm(y[ok] ~ x[ok], weights = 1 / s[ok]^2); c(coef(m)[2], sqrt(vcov(m)[2, 2])) }
        a <- sl(sm$post2024, sm$post2024_se, sm$Dbar); b <- sl(sm$lev17, sm$lev17_se, sm$Dbar)
        DSL[[length(DSL) + 1]] <- data.table(source = sn, outcome = v, binning = bn, weighting = wn, level = "bins", slope_chg2024 = a[1], slope_chg2024_se = a[2], slope_lev17 = b[1], slope_lev17_se = b[2], n = nrow(sm)) }
      if (wn == "DL") next }
    # point-level slopes: 2020-24 mean of the local delta (points with >= 3 years) and the 2017 level on D, length weights, SE clustered by pair; raw and with pair fixed effects
    P <- X[, .(chg = if (sum(is.finite(est_rel[year %in% 2020:2024])) >= 3) mean(est_rel[year %in% 2020:2024], na.rm = TRUE) else NA_real_, lev = est[year == REF][1], D = D[1], len = len_km[1]), by = .(pair, k)]
    for (fe in c(FALSE, TRUE)) for (yv in c("chg", "lev")) { z <- P[is.finite(get(yv))]; if (nrow(z) < 20) next
      m <- tryCatch(feols(as.formula(paste(yv, if (fe) "~ D | pair" else "~ D")), z, weights = ~len, cluster = ~pair), error = \(e) NULL); if (is.null(m)) next
      DSL[[length(DSL) + 1]] <- data.table(source = sn, outcome = v, binning = if (fe) "points, pair FE" else "points", weighting = "length", level = "points", slope_chg2024 = if (yv == "chg") coef(m)["D"] else NA_real_, slope_chg2024_se = if (yv == "chg") se(m)["D"] else NA_real_, slope_lev17 = if (yv == "lev") coef(m)["D"] else NA_real_, slope_lev17_se = if (yv == "lev") se(m)["D"] else NA_real_, n = nrow(z)) } }
  DOSE <- rbindlist(DOSE); DSUM <- rbindlist(DSUM); DSL <- rbindlist(DSL)[, .(slope_chg2024 = sum(slope_chg2024, na.rm = TRUE), slope_chg2024_se = sum(slope_chg2024_se, na.rm = TRUE), slope_lev17 = sum(slope_lev17, na.rm = TRUE), slope_lev17_se = sum(slope_lev17_se, na.rm = TRUE), n = max(n)), by = .(source, outcome, binning, weighting, level)]
  fwrite(DOSE, file.path(OUT, sprintf("c53_dose_bins%s.csv", SFXO))); fwrite(DSUM, file.path(OUT, sprintf("c53_dose_summary%s.csv", SFXO))); fwrite(DSL, file.path(OUT, sprintf("c53_dose_slopes%s.csv", SFXO))) }
# ---- precision summary per core outcome: the 2020-24 delta under 39, adaptive b30 population and DL; the grouped rate-gap contrast under 40 and the adaptive pair / segment blocks
pm <- function(e, s, yrs, year) { z <- year %in% yrs & is.finite(e) & is.finite(s); if (!any(z)) c(NA_real_, NA_real_) else c(mean(e[z]), sqrt(mean(s[z]^2))) }
ps <- rbind(c51[, c(.(estimator = "39 pooled h = 15 (county-cluster SE)"), { a <- pm(est39_rel, se39_rel, 2020:2024, year); .(delta2024 = a[1], se = a[2]) }), by = .(source, outcome)],
            ab[unit == "tract" & rule == "b30" & wpt == "pop" & wpair == "pop", c(.(estimator = "adaptive b30, population (between-pair SE)"), { a <- pm(est_rel, se_rel_emp, 2020:2024, year); .(delta2024 = a[1], se = a[2]) }), by = .(source, outcome)],
            ab[unit == "tract" & rule == "b30" & wpt == "iv" & wpair == "re", c(.(estimator = "adaptive b30, DL (between-pair SE)"), { a <- pm(est_rel, se_rel_emp, 2020:2024, year); .(delta2024 = a[1], se = a[2]) }), by = .(source, outcome)])
pc <- rbind(if ("contrast40_h = 15" %in% names(gc)) unique(gc[unit == "tract" & rule == "b30" & blocks == "pairs (40's groups)" & weighting == "equal", .(source, outcome, year, e = `contrast40_h = 15`, s = `se40_h = 15`)])[, c(.(estimator = "40 contrast h = 15, equal pairs (county-cluster SE)"), { a <- pm(e, s, 2020:2024, year); .(contrast2024 = a[1], se_c = a[2]) }), by = .(source, outcome)],
            gc[unit == "tract" & rule == "b30" & blocks == "pairs (40's groups)" & weighting == "re", c(.(estimator = "adaptive pair blocks (40's groups), DL (between-pair SE)"), { a <- pm(contrast, se_emp, 2020:2024, year); .(contrast2024 = a[1], se_c = a[2]) }), by = .(source, outcome)],
            gc[unit == "tract" & rule == "b30" & blocks == "pairs (local D)" & weighting == "re", c(.(estimator = "adaptive pair blocks (local D), DL (between-pair SE)"), { a <- pm(contrast, se_emp, 2020:2024, year); .(contrast2024 = a[1], se_c = a[2]) }), by = .(source, outcome)],
            gc[unit == "tract" & rule == "b30" & blocks == "segments" & weighting == "re", c(.(estimator = "adaptive segment blocks, DL (SE clustered by pair)"), { a <- pm(contrast, fifelse(is.finite(se_clp), se_clp, se_emp), 2020:2024, year); .(contrast2024 = a[1], se_c = a[2]) }), by = .(source, outcome)])
prec <- merge(rbind(ps, pc, fill = TRUE), LBL[, .(source, outcome, label, sd_base)], by = c("source", "outcome"))[paste(source, outcome) %in% unlist(lapply(names(CORE), \(sn) paste(sn, CORE[[sn]])))]
fwrite(prec, file.path(OUT, sprintf("c53_precision_summary%s.csv", SFXO)))
sink(file.path(OUT, sprintf("c53_flags_dose%s.txt", SFXO)), split = TRUE)
cat("== flat pre (|t| of the 2013-17 slope of the delta series < 2) and moves post (|t| > 2 in 2018-19 or 2020-24), rule b30, tract units; between-block SEs\n")
print(as.data.frame(flags[, .(n = .N, flat_pre = sum(flat_pre, na.rm = TRUE), moves = sum(moves, na.rm = TRUE), pass = sum(pass, na.rm = TRUE), pass_39 = sum(pass & flag39 %in% TRUE, na.rm = TRUE), pass_40 = sum(pass & flag40 %in% TRUE, na.rm = TRUE)), by = .(series, weighting, blocks)]), row.names = FALSE)
for (ss in unique(flags$series)) for (ww in unique(flags[series == ss, weighting])) for (bb in unique(flags[series == ss & weighting == ww, blocks])) { z <- flags[series == ss & weighting == ww & blocks == bb & pass %in% TRUE][order(source, outcome)]
  cat(sprintf("\n-- %s, %s weights, %s blocks: passing series\n", ss, ww, bb)); if (nrow(z)) print(as.data.frame(z[, .(source, outcome, pre = sprintf("%+.4f [%.1f]", pre_slope, pre_t), post1819 = sprintf("%+.3f [%.1f]", post1819, post1819_t), post2024 = sprintf("%+.3f [%.1f]", post2024, post2024_t), post2024_sd = round(post2024_sd, 3), flag39, flag40)]), row.names = FALSE) else cat("  none\n") }
cat(sprintf("\n39's list (main, h = 15): %s\n40's list (rate gap median, h = 15, equal): %s\n", paste(f39[flag39 %in% TRUE, paste(source, outcome)], collapse = ", "), paste(f40[flag40 %in% TRUE, paste(source, outcome)], collapse = ", ")))
if (length(DSUM)) { cat(sprintf("\n== dose-response in the local D (rule b30 points with Kish n >= 10 per side: %d points, %d pairs; quartile cuts %s pp; D < 0 on %d points; within-pair cuts %s)\n", nrow(DP), uniqueN(DP$pair), paste(round(q4, 2), collapse = " / "), sum(DP$D < 0), paste(round(q4w, 2), collapse = " / ")))
  for (bn in BINS) { cat(sprintf("\n-- %s: per bin the mean D, the 2017 level [SE], the 2020-24 mean delta [SE] and the pre slope [SE] (length-weighted | DL)\n", bn))
    z <- dcast(DSUM[binning == bn], source + outcome + bin ~ weighting, value.var = c("Dbar", "lev17", "lev17_se", "post2024", "post2024_se", "pre_slope", "pre_slope_se", "n_points", "n_pairs"))
    print(as.data.frame(z[order(source, outcome, bin), .(outcome, bin, n = sprintf("%d/%d", n_points_length, n_pairs_length), Dbar = round(Dbar_length, 2), lev17 = sprintf("%+.3f [%.3f] | %+.3f [%.3f]", lev17_length, lev17_se_length, lev17_DL, lev17_se_DL), post2024 = sprintf("%+.3f [%.3f] | %+.3f [%.3f]", post2024_length, post2024_se_length, post2024_DL, post2024_se_DL), pre_slope = sprintf("%+.4f [%.4f] | %+.4f [%.4f]", pre_slope_length, pre_slope_se_length, pre_slope_DL, pre_slope_se_DL))]), row.names = FALSE) }
  cat("\n== slopes per pp of local D: across bins (WLS of the bin means on the bin's mean D) and across points (length weights, SE clustered by pair; 'pair FE' = within-pair)\n")
  print(as.data.frame(DSL[order(source, outcome, level, binning, weighting), .(outcome, binning, weighting, chg2024_per_pp = sprintf("%+.4f (%.4f)", slope_chg2024, slope_chg2024_se), lev17_per_pp = sprintf("%+.4f (%.4f)", slope_lev17, slope_lev17_se), n)]), row.names = FALSE) }
cat("\n== precision summary, core outcomes: 2020-24 mean of the delta series and of the grouped rate-gap contrast\n")
print(as.data.frame(prec[order(source, outcome, estimator), .(outcome, estimator, delta2024 = round(delta2024, 3), se = round(se, 3), t = round(delta2024 / se, 1), contrast2024 = round(contrast2024, 3), se_c = round(se_c, 3), t_c = round(contrast2024 / se_c, 1))]), row.names = FALSE)
sink()
if (length(DSUM)) { z <- DSUM[paste(source, outcome) %in% c("corelogic eff", "corelogic lp50", "prices hed", "district lspend", "acs sh_own") & weighting == "length"]; z <- merge(z, LBL[, .(source, outcome, label)], by = c("source", "outcome"))
  z <- melt(z, id.vars = c("label", "binning", "bin", "Dbar"), measure.vars = list(est = c("lev17", "post2024"), se = c("lev17_se", "post2024_se")), variable.name = "what")[, what := c("2017 level of the discontinuity", "2020-24 mean change vs 2017")[what]]
  g5 <- ggplot(z, aes(Dbar, est, colour = binning)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 0, colour = "grey85") + geom_pointrange(aes(ymin = est - 1.96 * se, ymax = est + 1.96 * se), size = .25, linewidth = .35) + geom_line(linewidth = .3) +
    facet_grid(label ~ what, scales = "free", labeller = label_wrap_gen(24)) + scale_colour_manual(NULL, values = c("#2166ac", "#b2182b", "#1b9e77")) +
    labs(x = "mean local rate discontinuity D(beta, 2017) in the bin, pp (within-pair bins: demeaned by pair)", y = "length-weighted mean of the local estimates in the bin; 95% CI from the between-point dispersion clustered by pair", title = "Dose-response in the local treatment: outcome discontinuities by bin of the local 2017 rate discontinuity (rule b30 points with Kish n >= 10 per side)") + theme_ptax(8) + theme(legend.position = "bottom")
  ggsave(file.path(OUT, sprintf("figures/c53_dose_response%s.png", SFXO)), g5, width = 9, height = 11, dpi = 150) }
# ---- dose-response with a treatment measure that does not share sampling error with the delta series: at the b30 points of the rate, local D from (a) the 2014-16 levels (mean of the three yearly
# local fits), (b) a half-sample (deterministic hash of the tract id; half A gives D(beta, 2017), half B the rate's delta series), (c) the nominal rate (bill / AV) in 2016-17; point-level slopes of the
# 2020-24 mean local delta on D (length and DL weights; raw and pair FE; SE clustered by pair) for five outcomes; reliability = correlations between the D versions by Kish-n class, raw and within pair
fit0 <- function(y, r, hi, w) { n <- length(y); X <- cbind(1, hi, r, r * hi); XtW <- t(X * w); A <- XtW %*% X; Ai <- tryCatch(solve(A), error = \(e) NULL); if (is.null(Ai)) return(c(NA_real_, NA_real_))
  b <- Ai %*% (XtW %*% y); e <- as.vector(y - X %*% b); u <- as.vector(Ai[2, ] %*% XtW) * e; c(b[2, 1], sqrt(sum(u^2) * n / (n - 4))) }
hsh <- function(x) vapply(x, \(z) as.integer(sum(utf8ToInt(z) * seq_len(nchar(z))^2) %% 2), 1L)
DB <- bwt[unit == "tract" & rule == "b30" & source == "corelogic" & outcome == "eff", .(pair, k, hp, ha, neff_hi, neff_lo, len_km)]; CLm <- MSU$tract$corelogic
if (nrow(DB) && all(c("eff", "lnom") %in% names(CLm))) { t0d <- Sys.time(); D2 <- list()
  for (p in unique(DB$pair)) { tp <- TR$tract[pair == p]; bq <- bp[pair == p]; dbp <- DB[pair == p]; n <- nrow(tp); r <- tp$sd_mi; hi <- tp$high; half <- hsh(tp$id); Mp <- CLm[pair == p]
    A <- sqrt(outer(tp$fx, bq$bx, "-")^2 + outer(tp$fy, bq$by, "-")^2) / 1000
    yv <- function(v, yy) { z <- rep(NA_real_, n); m <- Mp[y == yy & is.finite(get(v))]; z[match(m$id, tp$id)] <- m[[v]]; z }
    YE <- lapply(setNames(2012:2024, 2012:2024), \(yy) yv("eff", yy)); YN <- lapply(setNames(2016:2017, 2016:2017), \(yy) yv("lnom", yy))
    for (j in seq_len(nrow(dbp))) { k <- dbp$k[j]; w <- tri(r, dbp$hp[j]) * tri(A[, k], dbp$ha[j])
      f <- function(y, sel = rep(TRUE, n)) { u <- w > 0 & is.finite(y) & sel; if (sum(u & hi == 1) < MINN || sum(u & hi == 0) < MINN) return(c(NA_real_, NA_real_)); fit0(y[u], r[u], hi[u], w[u]) }
      pre <- sapply(as.character(2014:2016), \(yy) f(YE[[yy]])); nom <- sapply(c("2016", "2017"), \(yy) f(YN[[yy]])); dA <- f(YE[["2017"]], half == 0); dB <- f(YE[["2017"]], half == 1)
      dd <- sapply(as.character(2018:2024), \(yy) f(YE[[yy]] - YE[["2017"]], half == 1)); post <- dd[, as.character(2020:2024), drop = FALSE]; ok <- is.finite(post[1, ])
      D2[[length(D2) + 1]] <- data.table(pair = p, k = k, D_pre = mean(pre[1, ], na.rm = TRUE), D_pre_se = sqrt(mean(pre[2, ]^2, na.rm = TRUE)) / sqrt(sum(is.finite(pre[1, ]))), n_pre = sum(is.finite(pre[1, ])), D_nom = mean(nom[1, ], na.rm = TRUE), D_A = dA[1], D_A_se = dA[2], D_B = dB[1], D_B_se = dB[2],
                                        chgB = if (sum(ok) >= 3) mean(post[1, ok]) else NA_real_, chgB_se = if (sum(ok) >= 3) sqrt(mean(post[2, ok]^2)) else NA_real_) } }
  D2 <- rbindlist(D2); D2 <- merge(D2, DB, by = c("pair", "k")); D2 <- merge(D2, lf[unit == "tract" & rule == "b30" & source == "corelogic" & outcome == "eff" & year == REF, .(pair, k, D17 = est)], by = c("pair", "k"))
  D2[, kish := pmin(neff_hi, neff_lo)][, kclass := cut(kish, c(10, 30, 60, Inf), labels = c("10-30", "30-60", "60+"), right = FALSE)]; D2 <- D2[kish >= 10]
  for (v in c("D17", "D_pre", "D_nom", "D_A", "D_B")) D2[, (paste0(v, "_w")) := get(v) - weighted.mean(get(v), len_km, na.rm = TRUE), by = pair]
  rel <- rbind(D2[, .(kclass = "all", n = .N, cor_pre_17 = cor(D_pre, D17, use = "complete.obs"), cor_A_B = cor(D_A, D_B, use = "complete.obs"), cor_nom_17 = cor(D_nom, D17, use = "complete.obs"), cor_pre_17_within = cor(D_pre_w, D17_w, use = "complete.obs"), cor_A_B_within = cor(D_A_w, D_B_w, use = "complete.obs"), cor_nom_17_within = cor(D_nom_w, D17_w, use = "complete.obs"), sd_D17 = sd(D17), mean_se_A = mean(D_A_se, na.rm = TRUE))],
               D2[, .(n = .N, cor_pre_17 = cor(D_pre, D17, use = "complete.obs"), cor_A_B = cor(D_A, D_B, use = "complete.obs"), cor_nom_17 = cor(D_nom, D17, use = "complete.obs"), cor_pre_17_within = cor(D_pre_w, D17_w, use = "complete.obs"), cor_A_B_within = cor(D_A_w, D_B_w, use = "complete.obs"), cor_nom_17_within = cor(D_nom_w, D17_w, use = "complete.obs"), sd_D17 = sd(D17), mean_se_A = mean(D_A_se, na.rm = TRUE)), by = kclass][order(kclass)], fill = TRUE)
  fwrite(rel, file.path(OUT, sprintf("c53_D_reliability%s.csv", SFXO)))
  # point-level slopes: outcome = 2020-24 mean of the local delta (points with >= 3 years; the rate under (b) from half B), on D; length weights and DL weights 1 / (se^2 + tau2); raw and pair FE; SE clustered by pair
  V5 <- list(c("corelogic", "eff"), c("corelogic", "lp50"), c("prices", "hed"), c("district", "lspend"), c("acs", "sh_own")); DSL2 <- list()
  for (sv in V5) { P <- lf[unit == "tract" & rule == "b30" & source == sv[1] & outcome == sv[2], .(chg = if (sum(is.finite(est_rel[year %in% 2020:2024])) >= 3) mean(est_rel[year %in% 2020:2024], na.rm = TRUE) else NA_real_, se = sqrt(mean(se_hac30_rel[year %in% 2020:2024]^2, na.rm = TRUE))), by = .(pair, k)]
    P <- merge(P, D2, by = c("pair", "k"))
    for (dv in c("D17", "D_pre", "D_A", "D_nom")) { z <- copy(P)[, D := get(dv)]; if (dv == "D_A" && sv[2] == "eff") z[, `:=`(chg = chgB, se = chgB_se)]; z <- z[is.finite(chg) & is.finite(D) & is.finite(se) & se > 0]; if (nrow(z) < 20) next
      sf <- pmax(z$se, FLOOR * median(z$se)); z[, wdl := 1 / (sf^2 + dl(chg, sf))]
      for (wn in c("length", "DL")) for (fe in c(FALSE, TRUE)) { m <- tryCatch(feols(as.formula(if (fe) "chg ~ D | pair" else "chg ~ D"), z, weights = if (wn == "length") ~len_km else ~wdl, cluster = ~pair), error = \(e) NULL); if (is.null(m)) next
        DSL2[[length(DSL2) + 1]] <- data.table(source = sv[1], outcome = sv[2], treatment = c(D17 = "current: D from 2017 (same sample)", D_pre = "(a) D from 2014-16 levels", D_A = "(b) split sample: D from half A, rate delta from half B", D_nom = "(c) D from the nominal rate 2016-17")[dv], weighting = wn, spec = if (fe) "pair FE (within)" else "raw (across points)", slope = coef(m)["D"], se = se(m)["D"], n = nrow(z), n_pairs = uniqueN(z$pair)) } } }
  DSL2 <- rbindlist(DSL2); fwrite(DSL2, file.path(OUT, sprintf("c53_dose_independent%s.csv", SFXO)))
  sink(file.path(OUT, sprintf("c53_dose_independent%s.txt", SFXO)), split = TRUE)
  cat(sprintf("Dose-response with an independent treatment measure: %d b30 points with Kish n >= 10 per side in %d pairs; local fits %.1f min\n", nrow(D2), uniqueN(D2$pair), as.numeric(difftime(Sys.time(), t0d, units = "mins"))))
  cat("\n== reliability of the local D: correlations by Kish-n class (min of the two sides), raw and within pair (length-weighted pair means removed); sd of D(2017) and the mean HC1 SE of the half-sample D\n")
  print(as.data.frame(rel[, lapply(.SD, \(x) if (is.numeric(x)) round(x, 3) else x)]), row.names = FALSE)
  cat("\n== slopes of the 2020-24 mean local delta on the local D, per pp (SE clustered by pair)\n")
  print(as.data.frame(dcast(DSL2, source + outcome + treatment ~ spec + weighting, value.var = c("slope", "se"))[order(source, outcome, treatment), .(outcome, treatment, across_length = sprintf("%+.4f (%.4f)", `slope_raw (across points)_length`, `se_raw (across points)_length`), across_DL = sprintf("%+.4f (%.4f)", `slope_raw (across points)_DL`, `se_raw (across points)_DL`), within_length = sprintf("%+.4f (%.4f)", `slope_pair FE (within)_length`, `se_pair FE (within)_length`), within_DL = sprintf("%+.4f (%.4f)", `slope_pair FE (within)_DL`, `se_pair FE (within)_DL`))]), row.names = FALSE)
  sink() }
cat("done\n")
