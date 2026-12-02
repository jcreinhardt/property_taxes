# code/designs/border_parcel/03_rd.R
# Local fits at every boundary point and their boundary aggregates, from the binned sufficient statistics of 02 (design note
# §3-4; skill boundary-rd: Cattaneo-Titiunik-Yu post-aggregation). Usage: Rscript code/designs/border_parcel/03_rd.R <source>
# Fit at point b, side S, year t, outcome n: local polynomial in the perpendicular distance r (km, unsigned per side) with the
#   product kernel tri(r / h) tri((s - s_b) / h) (s = arc position, km), p = 1 (conventional) and p = 2 (robust bias correction:
#   with q = p + 1 at the same h the bias-corrected estimate is the local quadratic at h, and its variance is the quadratic's).
#   delta_bt = m^+ - m^- (fitted values at r = 0; the high side is the point's hi_state of 00). Every fit is a weighted sum over
#   bins (kernel at the bin midpoints, the rest exact), computed by a DuckDB range join of bins x points (ksums).
# Bandwidth: one h per outcome, fixed across points and years (CTY aggregate rule, p = 1): on the pooled 2016-17 level,
#   a pilot h_p = HP (20 km) gives per point and side the local quadratic's m'' and the aggregate's cluster variance Var_p;
#   B_b = kappa / 2 (m''^+ - m''^-) smoothed 30 km along the arc, B_abs = sum w |B_b| / sum w (|B| so that cancelling biases are not
#   exploited); V / n = Var_p h_p; h_B = (Var_p h_p / (4 B_abs^2))^(1/5), capped to [HMIN, HMAX] km. Robustness: the spatially
#   varying rule h_b^3 = w_b V_b / (4 n S |B_b|), S = sum w |B| h^2, fixed point on S, V_b from the pointwise pilot variances
#   calibrated to Var_p, smoothed along the arc (HVAR=1).
# Weights (the estimand): w_dens = 2016 density of units per km of boundary (00, own 10-km kernel) and w_unif = boundary length
#   per point; points with fewer than NMIN units within h on a side in 2016-17 (30 events; 200 parcel-years) are dropped and
#   the dropped length reported. Inverse-variance weights only for the test that delta = 0 everywhere.
# Inference: the aggregate is linear in Y; its cluster score per county c is G_c = sum_b w_b (g_cb^+ - g_cb^-) / sum w with
#   g_cb^S = sum over the county's bins of K q' (sum r^j y - sum_k beta_k sum r^(j+k)) (exact given the bin moments); Var = sum_c G_c^2;
#   this handles the overlap of neighbouring points. Event-study Delta_t = Delta_t - Delta_2017 with score G_ct - G_c2017.
#   Multiplier bootstrap (Rademacher, B = BOOT) on G_c for uniform bands over t = 2013..2024 (event-study path) and over b (curve).
#   Indicator outcomes <name>_d are the within-unit changes vs 2017, so their Delta_t is the level fit of <name>_d.
# Samples: "est" = the estimation half (half = 1; the headline, independent of the sign half that set the side), "all" = both.
# Validation (VAL=1, CoreLogic): rd2d (CRAN, location-based, product triangular kernel in the planar axes, p = 1, h = h_B) on the 2016-17 effective
#   rate for the pairs in VALPAIRS, against (a) a unit-level closed form with rd2d's design, (b) the unit-level product-kernel
#   fit of this script, (c) the binned fit; agreements in p03_<src>_rd2d_check.csv.
# Outputs (output/designs/border_parcel/): p03_<src>_bandwidths.csv, p03_<src>_aggregate.csv (levels and event-study
#   differences by outcome x year x weighting x sample, conventional and RBC, cluster SEs, uniform-band critical values),
#   p03_<src>_support.csv, p03_<src>_hvar.csv, p03_<src>_rd2d_check.csv; src_dir/fits_<src>.parquet (point x side x year x
#   outcome fits) and scores_<src>.parquet (county x point x year cluster scores, for 05/06).
source("code/R/paths.R"); source("code/designs/border_parcel/bp_common.R")
suppressPackageStartupMessages({library(data.table); library(DBI)}); options(width = 220)
SRC <- commandArgs(TRUE)[1]; if (is.na(SRC)) stop("source?"); OUT <- out_dir("designs/border_parcel"); UD <- src_dir(SRC)
HP <- as.numeric(Sys.getenv("HP", "20")); HSM <- 30; HMIN <- 2; HMAX <- 60; BOOT <- as.integer(Sys.getenv("BOOT", "999")); HVAR <- Sys.getenv("HVAR", "1") == "1"
VAL <- Sys.getenv("VAL", if (sub("_.*$", "", SRC) == "corelogic") "1" else "0") == "1"; VALPAIRS <- strsplit(Sys.getenv("VALPAIRS", "NJ-NY,IL-IN,NJ-PA,MD-PA"), ",")[[1]]
OUTC <- Sys.getenv("OUTCOMES", ""); CK <- MI / 1000; set.seed(20261103)
con <- db_lap(); on.exit(dbDisconnect(con, shutdown = TRUE)); q <- function(s) dq(s, con); x <- function(s) invisible(dbExecute(con, s))
t0 <- Sys.time(); el <- function() sprintf("[%.1f min]", as.numeric(difftime(Sys.time(), t0, units = "mins")))
## points, sign, weights ---------------------------------------------------------------------------------------------------------
bp <- q(sprintf("SELECT pt, pair, seg_line, k, arc_km s_b, len_km w_unif, st_a, st_b, lon, lat FROM '%s'", file.path(GEO, "points.parquet")))
sg <- q(sprintf("SELECT pt, hi_state, sign_a, D_b, se_D FROM '%s'", file.path(GEO, sprintf("points_sign%s.parquet", sub("^[^_]*", "", SRC)))))
wd <- q(sprintf("SELECT pt, w_dens, n_10mi FROM '%s'", file.path(UD, sprintf("points_%s.parquet", SRC))))
bp <- merge(merge(bp, sg, by = "pt"), wd, by = "pt"); bp <- bp[!is.na(sign_a)]; setkey(bp, pt)
cat(el(), "points with a side sign:", nrow(bp), "| total length", round(sum(bp$w_unif)), "km\n")
## kernel sums over bins: per (pt, side_a, half, year), moments in km; h per point from the registered pts table (h_r, h_s) ----
files <- c(ev = file.path(UD, sprintf("bins_ev_%s.parquet", SRC)), ind = file.path(UD, sprintf("bins_ind_%s.parquet", SRC))); files <- files[file.exists(files)]
for (f in names(files)) x(sprintf("CREATE VIEW bins_%s AS SELECT * FROM '%s'", f, files[[f]]))
outs <- rbindlist(lapply(names(files), function(f) q(sprintf("SELECT DISTINCT outcome FROM bins_%s", f))[, file := f]))
if (nzchar(OUTC)) outs <- outs[outcome %in% strsplit(OUTC, ",")[[1]]]
set_h <- function(h) { try(duckdb::duckdb_unregister(con, "pts"), silent = TRUE); duckdb::duckdb_register(con, "pts", if (length(h) == 1) bp[, .(pt, pair, seg_line, s_b, h = h)] else merge(bp[, .(pt, pair, seg_line, s_b)], h, by = "pt")) }   # h: scalar or data.table(pt, h)
KEXPR <- "(1 - (b.pbin + 0.5) * %g / p.h) * (1 - abs(b.sbin + 0.5 - p.s_b) / p.h)"
ksums <- function(f, o, years) q(sprintf("SELECT pt, side_a, half, %s AS \"year\", sum(K * n) S0, sum(K * sr * %g) S1, sum(K * sr2 * %g) S2, sum(K * sr3 * %g) S3, sum(K * sr4 * %g) S4,
    sum(K * sy) T0, sum(K * sry * %g) T1, sum(K * sr2y * %g) T2, sum(K * sy2) Q, sum(K * K * n) KK, sum(n) n_raw
  FROM (SELECT b.*, p.pt, %s K FROM bins_%s b JOIN pts p ON b.pair = p.pair AND b.seg_line = p.seg_line AND abs(b.sbin + 0.5 - p.s_b) < p.h AND (b.pbin + 0.5) * %g < p.h
        WHERE b.outcome = '%s' AND b.\"year\" IN (%s)) GROUP BY ALL",
  if (isTRUE(attr(years, "pool"))) "0" else "\"year\"", CK, CK^2, CK^3, CK^4, CK, CK^2, sprintf(KEXPR, BIN * CK), f, BIN * CK, o, paste(years, collapse = ",")))
# per-point fits from the sums (both samples: est = half 1, all = both halves), p = 1 and p = 2
fits_from <- function(S) { S <- rbind(S[half == 1][, smp := "est"], S[, lapply(.SD, sum), by = .(pt, side_a, year), .SDcols = S0:n_raw][, smp := "all"], fill = TRUE)
  S[, `:=`(D1 = S0 * S2 - S1^2)]; S[, `:=`(q10 = S2 / D1, q11 = -S1 / D1)]; S[, `:=`(a1 = q10 * T0 + q11 * T1, b1 = (-S1 * T0 + S0 * T1) / D1)]
  S[, `:=`(sse1 = Q - 2 * a1 * T0 - 2 * b1 * T1 + a1^2 * S0 + 2 * a1 * b1 * S1 + b1^2 * S2, n_eff = S0^2 / KK)]
  S[, c("q20", "q21", "q22", "a2", "b2", "c2") := { A <- array(c(S0, S1, S2, S1, S2, S3, S2, S3, S4), c(.N, 3, 3)); r <- matrix(NA_real_, .N, 6)
    for (i in seq_len(.N)) { Ai <- tryCatch(solve(A[i, , ]), error = function(e) NULL); if (!is.null(Ai)) { be <- Ai %*% c(T0[i], T1[i], T2[i]); r[i, ] <- c(Ai[1, ], be) } }; as.data.table(r) }]
  S[!is.finite(a1) | D1 <= 0, `:=`(a1 = NA_real_, b1 = NA_real_)]; S[] }
# cluster scores per (fips, pt, side_a, year) for the registered parameter table par (pt, side_a, year, half-filter, q0, q1, q2, be0, be1, be2)
kscores <- function(f, o, years, par, smp) { try(duckdb::duckdb_unregister(con, "par"), silent = TRUE); duckdb::duckdb_register(con, "par", par[, .(pt, side_a, year, q0, q1, q2, be0, be1, be2)])
  q(sprintf("SELECT b.fips, b.pt, b.side_a, b.yr AS \"year\", sum(K * (q0 * (sy - be0 * n - be1 * sr1 - be2 * sr2) + q1 * (sry1 - be0 * sr1 - be1 * sr2 - be2 * sr3) + q2 * (sr2y - be0 * sr2 - be1 * sr3 - be2 * sr4))) g
    FROM (SELECT b.fips, %s yr, b.n, b.sr * %g sr1, b.sr2 * %g sr2, b.sr3 * %g sr3, b.sr4 * %g sr4, b.sy, b.sry * %g sry1, b.sr2y * %g sr2y, b.side_a, p.pt, %s K
          FROM bins_%s b JOIN pts p ON b.pair = p.pair AND b.seg_line = p.seg_line AND abs(b.sbin + 0.5 - p.s_b) < p.h AND (b.pbin + 0.5) * %g < p.h
          WHERE b.outcome = '%s' AND b.\"year\" IN (%s) %s) b JOIN par ON par.pt = b.pt AND par.side_a = b.side_a AND par.year = b.yr GROUP BY ALL",
    if (isTRUE(attr(years, "pool"))) "0" else "b.\"year\"", CK, CK^2, CK^3, CK^4, CK, CK^2, sprintf(KEXPR, BIN * CK), f, BIN * CK, o, paste(years, collapse = ","), if (smp == "est") "AND b.half = 1" else "")) }
par_of <- function(S, deg) if (deg == 1) S[, .(pt, side_a, year, q0 = q10, q1 = q11, q2 = 0, be0 = a1, be1 = b1, be2 = 0)] else S[, .(pt, side_a, year, q0 = q20, q1 = q21, q2 = q22, be0 = a2, be1 = b2, be2 = c2)]
hside <- function(S) { S <- merge(S, bp[, .(pt, sign_a)], by = "pt"); S[, H := as.integer(side_a == (sign_a == 1L))]; S[, sign_a := NULL]; S }
# aggregate over points: delta_bt = m^+ - m^-; weights w (data.table pt, w); scores sc (fips, pt, H, year, g); returns levels and cluster scores per (fips, year)
aggr <- function(F, sc, w, est = "a1", keep) { Fk <- merge(F[pt %in% keep], w, by = "pt"); d <- dcast(Fk, pt + year + smp + w ~ H, value.var = est); if (!all(c("0", "1") %in% names(d))) return(list(A = data.table(), G = data.table(), d = data.table())); setnames(d, c("0", "1"), c("m0", "m1")); d <- d[is.finite(m0) & is.finite(m1)]
  d[, delta := m1 - m0]; A <- d[, .(est = sum(w * delta) / sum(w), K = .N, sw = sum(w)), by = .(year, smp)]
  G <- merge(sc[pt %in% keep, .(fips, pt, H, year, g)], d[, .(pt, year, smp, w)], by = c("pt", "year"), allow.cartesian = TRUE)[, .(G = sum(w * ifelse(H == 1, g, -g))), by = .(fips, year, smp)]
  G <- merge(G, A[, .(year, smp, sw)], by = c("year", "smp"))[, G := G / sw]; A <- merge(A, G[, .(se = sqrt(sum(G^2))), by = .(year, smp)], by = c("year", "smp"))
  list(A = A, G = G, d = d) }
kappa <- { mu <- function(j) integrate(function(u) u^j * (1 - u), 0, 1)$value; (mu(2)^2 - mu(1) * mu(3)) / (mu(0) * mu(2) - mu(1)^2) }   # boundary local-linear bias constant: bias = kappa / 2 * m'' * h^2
smooth_arc <- function(v, s, w, h = HSM) sapply(seq_along(v), function(i) { k <- tri(s - s[i], h) * w; k[!is.finite(v)] <- 0; if (sum(k) > 0) sum(k * v, na.rm = TRUE) / sum(k) else NA_real_ })
NMIN_OF <- function(o) if (grepl("_d$", o) || o %in% unlist(IND_OUT)) NMIN_IND else NMIN_EV
## 1. bandwidth per outcome on the pooled 2016-17 level ----------------------------------------------------------------------------
BW <- list(); FITS <- list(); AGG <- list(); SUPP <- list(); SCORES <- list(); HV <- list(); REF2 <- structure(c(2016, 2017), pool = TRUE)
for (i in seq_len(nrow(outs))) { o <- outs$outcome[i]; f <- outs$file[i]; nmin <- NMIN_OF(o); ta <- Sys.time()
  set_h(HP); S <- fits_from(ksums(f, o, REF2)); S <- hside(S[smp == "all"])
  P <- S[, .(pt, H, n_raw, mpp = 2 * c2, s2 = sse1 / pmax(S0, 1e-9), f = n_raw / (HP * 2 * HP), n_eff)]
  P <- merge(P, bp[, .(pt, pair, seg_line, s_b, w_dens, w_unif)], by = "pt"); setorder(P, pair, seg_line, H, s_b)
  P[, `:=`(mpp_s = smooth_arc(mpp, s_b, n_raw), s2_s = smooth_arc(s2, s_b, n_raw), f_s = smooth_arc(f, s_b, n_raw)), by = .(pair, seg_line, H)]
  W <- dcast(P, pt ~ H, value.var = c("mpp_s", "s2_s", "f_s", "n_raw")); W <- W[is.finite(mpp_s_0) & is.finite(mpp_s_1)]; W[, B := kappa / 2 * (mpp_s_1 - mpp_s_0)]
  W <- merge(W, bp[, .(pt, w_dens, w_unif)], by = "pt"); W[, wn := w_dens / sum(w_dens)]
  keep <- W[n_raw_0 >= nmin & n_raw_1 >= nmin, pt]; if (length(keep) < 5) { cat(o, ": too few points with support; skipped\n"); next }
  Wk <- W[pt %in% keep]; B_abs <- Wk[, sum(w_dens * abs(B)) / sum(w_dens)]; B_sgn <- Wk[, sum(w_dens * B) / sum(w_dens)]
  sc <- hside(kscores(f, o, REF2, par_of(S[smp == "all"], 1), "all")); A <- aggr(S[, .(pt, year, smp, H, a1)], sc, bp[, .(pt, w = w_dens)], "a1", keep)
  Var_p <- A$A$se^2; h_B <- min(max((Var_p * HP / (4 * B_abs^2))^(1/5), HMIN), HMAX); h_sgn <- if (B_sgn != 0) min(max((Var_p * HP / (4 * B_sgn^2))^(1/5), HMIN), HMAX) else NA_real_
  # pointwise pilot variance (clusters) for the varying rule
  pv <- merge(sc, A$d[, .(pt, w)], by = "pt")[, .(v = sum(tapply(ifelse(H == 1, g, -g), fips, sum)^2)), by = pt]
  Wk <- merge(Wk, pv, by = "pt", all.x = TRUE); Wk[, wn := w_dens / sum(w_dens)]; kV <- Var_p / Wk[, sum(wn^2 * v, na.rm = TRUE)]; Wk[, Vn := v * HP * kV]
  hv <- rep(h_B, nrow(Wk)); Sx <- Wk[, sum(wn * abs(B) * hv^2, na.rm = TRUE)]; hn <- hv
  for (it in 1:50) { hn <- pmin(pmax((Wk$wn * Wk$Vn / (4 * Sx * pmax(abs(Wk$B), 1e-12)))^(1/3), HMIN), HMAX); hn[!is.finite(hn)] <- h_B; Sn <- Wk[, sum(wn * abs(B) * hn^2, na.rm = TRUE)]; if (!is.finite(Sn) || !is.finite(Sx) || Sx <= 0 || abs(Sn - Sx) < 1e-9 * Sx) break; hv <- hn; Sx <- Sn }
  Wk[, h_var := hn]; Wk <- merge(Wk, bp[, .(pt, pair, seg_line, s_b)], by = "pt"); setorder(Wk, pair, seg_line, s_b); Wk[, h_var_s := smooth_arc(h_var, s_b, w_dens), by = .(pair, seg_line)]; Wk[!is.finite(h_var_s), h_var_s := h_B]
  BW[[o]] <- data.table(source = SRC, outcome = o, h_pilot_km = HP, B_abs = B_abs, B_signed = B_sgn, Var_pilot = Var_p, h_B_km = h_B, h_B_signed_km = h_sgn, h_var_median = median(Wk$h_var_s, na.rm = TRUE), h_var_p10 = quantile(Wk$h_var_s, .1, na.rm = TRUE), h_var_p90 = quantile(Wk$h_var_s, .9, na.rm = TRUE),
                        n_points_support = length(keep), n_points_total = nrow(W), delta_1617_pilot = A$A$est, se_pilot = A$A$se)
  HV[[o]] <- Wk[, .(source = SRC, outcome = o, pt, B, v, h_var = h_var_s)]
  cat(sprintf("%s %s: h_B = %.1f km (signed-B %.1f; varying median %.1f, p10-p90 %.1f-%.1f), B_abs %.3g, Var_p %.3g, support %d/%d points, pilot 2016-17 delta %.3f (%.3f) %.1fs\n", el(), o, h_B, h_sgn, median(Wk$h_var_s, na.rm = TRUE), quantile(Wk$h_var_s, .1, na.rm = TRUE), quantile(Wk$h_var_s, .9, na.rm = TRUE), B_abs, Var_p, length(keep), nrow(W), A$A$est, A$A$se, as.numeric(difftime(Sys.time(), ta, units = "secs"))))
  ## 2. the fits at h_B for all years; support at h_B; aggregates under both weightings; event-study differences; bootstrap bands ----
  for (rule in c("fixed", if (HVAR) "varying")) { if (rule == "fixed") set_h(h_B) else set_h(Wk[, .(pt, h = h_var_s)])
    Sy <- fits_from(ksums(f, o, YEARS)); Sy <- hside(Sy)
    sup <- Sy[smp == "all" & year %in% c(2016, 2017), .(n = sum(n_raw)), by = .(pt, H)]; sup <- dcast(sup, pt ~ H, value.var = "n"); keep2 <- sup[`0` >= nmin & `1` >= nmin, pt]
    dropped <- bp[!pt %in% keep2]; SUPP[[paste(o, rule)]] <- data.table(source = SRC, outcome = o, rule = rule, n_points = nrow(bp), n_kept = length(keep2), len_kept_km = bp[pt %in% keep2, sum(w_unif)], len_dropped_km = sum(dropped$w_unif), dens_dropped_sh = sum(dropped$w_dens) / sum(bp$w_dens))
    sc1 <- rbindlist(lapply(c("est", "all"), function(sm) hside(kscores(f, o, YEARS, par_of(Sy[smp == sm], 1), sm))[, smp := sm]))
    sc2 <- rbindlist(lapply(c("est", "all"), function(sm) hside(kscores(f, o, YEARS, par_of(Sy[smp == sm], 2), sm))[, smp := sm]))
    FITS[[paste(o, rule)]] <- merge(Sy[, .(pt, side_a, H, year, smp, n_raw, n_eff, a1, b1, a2, b2, c2, s2 = sse1 / pmax(S0, 1e-9))], bp[, .(pt)], by = "pt")[, `:=`(outcome = o, rule = rule)]
    for (wt in c("dens", "unif")) { w <- bp[, .(pt, w = if (wt == "dens") w_dens else w_unif)]
      for (deg in 1:2) { est <- if (deg == 1) "a1" else "a2"; sc <- if (deg == 1) sc1 else sc2
        for (sm in c("est", "all")) { A <- aggr(Sy[smp == sm], sc[smp == sm], w, est, keep2); if (!nrow(A$A)) next
          A$A[, smp := sm]; G <- dcast(A$G[smp == sm], fips ~ year, value.var = "G", fill = 0); Gm <- as.matrix(G[, -1]); yrs <- as.integer(colnames(Gm)); se <- sqrt(colSums(Gm^2))
          # event-study differences vs REF (for *_d outcomes the level already is the change) and uniform bands over the path (sup-t multiplier bootstrap)
          isd <- grepl("_d$", o); if (isd) { D <- Gm; dif <- A$A[match(yrs, year), est] } else { j <- match(REF, yrs); if (is.na(j)) next; D <- Gm - Gm[, j]; dif <- A$A[match(yrs, year), est] - A$A[year == REF, est] }
          sed <- sqrt(colSums(D^2)); ok <- sed > 0 & yrs != REF; xi <- matrix(sample(c(-1, 1), nrow(D) * BOOT, TRUE), nrow(D)); bs <- crossprod(xi, D[, ok, drop = FALSE]) / rep(sed[ok], each = BOOT); crit <- quantile(apply(abs(bs), 1, max), 0.95)
          bl <- crossprod(xi, Gm) / rep(se, each = BOOT); crit_l <- quantile(apply(abs(bl[, se > 0, drop = FALSE]), 1, max), 0.95)
          AGG[[length(AGG) + 1]] <- data.table(source = SRC, outcome = o, rule = rule, weighting = wt, smp = sm, deg = deg, year = yrs, est = A$A[match(yrs, year), est], se = se, K = A$A[match(yrs, year), K], crit_unif_level = crit_l,
                                               diff = dif, se_diff = sed, crit_unif_diff = crit, n_clusters = nrow(Gm)) } } }
    # inverse-variance aggregate on the pooled 2016-17 level: the test that delta = 0 everywhere (weights depend on the variance; not an estimand)
    if (rule == "fixed") { S16 <- hside(fits_from(ksums(f, o, REF2))); sc16 <- hside(kscores(f, o, REF2, par_of(S16[smp == "all"], 1), "all"))
      pv <- sc16[, .(v = sum(tapply(ifelse(H == 1, g, -g), fips, sum)^2)), by = pt]; vfl <- (0.1 * median(sqrt(pv[v > 0, v])))^2; wiv <- pv[v > 0, .(pt, w = 1 / pmax(v, vfl))]; A <- aggr(S16[smp == "all"], sc16, wiv, "a1", keep2)   # SE floored at 10% of the median (exact local fits have v = 0), as border_rd/41
      AGG[[length(AGG) + 1]] <- data.table(source = SRC, outcome = o, rule = "fixed", weighting = "invvar", smp = "all", deg = 1, year = 0, est = A$A$est, se = A$A$se, K = A$A$K, crit_unif_level = NA, diff = NA, se_diff = NA, crit_unif_diff = NA, n_clusters = uniqueN(A$G$fips)) }
    SCORES[[paste(o, rule)]] <- rbind(sc1[, deg := 1], sc2[, deg := 2])[, `:=`(outcome = o, rule = rule)] }
  cat(sprintf("%s %s done (%.1fs)\n", el(), o, as.numeric(difftime(Sys.time(), ta, units = "secs")))) }
bw <- rbindlist(BW); agg <- rbindlist(AGG, fill = TRUE); supp <- rbindlist(SUPP)
fwrite(bw, file.path(OUT, sprintf("p03_%s_bandwidths.csv", SRC))); fwrite(agg, file.path(OUT, sprintf("p03_%s_aggregate.csv", SRC))); fwrite(supp, file.path(OUT, sprintf("p03_%s_support.csv", SRC)))
fwrite(rbindlist(HV), file.path(OUT, sprintf("p03_%s_hvar.csv", SRC)))
wp <- function(d, f) { duckdb::duckdb_register(con, "tmpw", d); x(sprintf("COPY tmpw TO '%s' (FORMAT parquet, COMPRESSION zstd)", f)); duckdb::duckdb_unregister(con, "tmpw") }
wp(rbindlist(FITS), file.path(UD, sprintf("fits_%s.parquet", SRC))); wp(rbindlist(SCORES), file.path(UD, sprintf("scores_%s.parquet", SRC)))
cat("\nbandwidths:\n"); print(bw[, .(outcome, h_B_km = round(h_B_km, 1), h_var_median = round(h_var_median, 1), B_abs = signif(B_abs, 3), n_points_support, delta_1617 = round(delta_1617_pilot, 4), se = round(se_pilot, 4))])
cat("\nsupport (fixed h):\n"); print(supp[rule == "fixed", .(outcome, n_kept, len_kept_km = round(len_kept_km), len_dropped_km = round(len_dropped_km), dens_dropped_sh = round(dens_dropped_sh, 3))])
cat("\nevent-study differences vs 2017, density weights, estimation half, conventional (deg 1):\n")
print(dcast(agg[rule == "fixed" & weighting == "dens" & smp == "est" & deg == 1 & year != REF & year > 0, .(outcome, year, v = sprintf("%.3f (%.3f)", diff, se_diff))], outcome ~ year, value.var = "v"))

## 3. validation against rd2d on the pooled 2016-17 effective rate for a few pairs -----------------------------------------------------
if (VAL && "eff_rate" %in% bw$outcome && requireNamespace("rd2d", quietly = TRUE)) { h <- bw[outcome == "eff_rate", h_B_km]
  u <- q(sprintf("SELECT k.uid, k.pair, k.seg_line, k.s_km, k.d_mi, k.side_a, u.lat, u.lon, e.eff_rate yv FROM '%s' k JOIN '%s' u USING (uid) JOIN '%s' e USING (uid) WHERE e.\"year\" IN (2016, 2017) AND e.eff_rate IS NOT NULL AND k.pair IN (%s)",
    points_file(SRC), units_file(SRC), events_file(SRC), paste(sprintf("'%s'", VALPAIRS), collapse = ",")))
  xy <- albers(u$lon, u$lat); u[, `:=`(px = xy$x / 1000, py = xy$y / 1000)]
  ptv <- q(sprintf("SELECT pt, pair, seg_line, arc_km s_b, bx / 1000 AS bx, \"by\" / 1000 AS by FROM '%s'", file.path(GEO, "points.parquet"))); ptv <- merge(ptv, bp[, .(pt, sign_a)], by = "pt")[pair %in% VALPAIRS]
  Fb <- rbindlist(FITS)[outcome == "eff_rate" & rule == "fixed" & smp == "all" & year %in% c(2016, 2017)]   # binned yearly fits; the pooled check refits below
  set_h(h); Sb <- hside(fits_from(ksums("ev", "eff_rate", REF2)))[smp == "all"]; db <- dcast(Sb, pt ~ H, value.var = "a1")[, delta_bin := `1` - `0`]
  chk <- list()
  for (p in VALPAIRS) { up <- u[pair == p]; pp <- ptv[pair == p]; if (nrow(up) < 100 || !nrow(pp)) next
    up[, H := as.integer(side_a == (pp$sign_a[1] == 1L))]   # rd2d needs one treatment indicator per unit: use the pair's modal sign
    sgn <- as.integer(names(which.max(table(pp$sign_a)))); up[, H := as.integer(side_a == (sgn == 1L))]
    r2 <- tryCatch(rd2d::rd2d(Y = up$yv, X = as.matrix(up[, .(px, py)]), assignment = up$H, b = as.matrix(pp[, .(bx, by)]), h = h, p = 1, kernel = "tri", kernel_type = "prod", vce = "hc1", bwselect = "user provided", masspoints = "off"), error = function(e) { cat("rd2d failed for", p, ":", conditionMessage(e), "\n"); NULL })
    if (is.null(r2)) next; mn <- as.data.table(r2$main); rr <- data.table(pt = pp$pt, rd2d_est = as.numeric(r2$tau.hat), rd2d_se = as.numeric(r2$se.hat), rd2d_rbc = as.numeric(r2$tau.hat.q), rd2d_se_rbc = as.numeric(r2$se.hat.q),
                                             h01 = mn$h01, h02 = mn$h02, h11 = mn$h11, h12 = mn$h12)   # rd2d enlarges h where a side has < 52 units (bwcheck); the closed form below uses its actual bandwidths
    pp <- merge(pp, rr[, .(pt, h01, h02, h11, h12)], by = "pt")
    # (a) unit-level closed form with rd2d's design: per side local linear in (x - bx, y - by), product triangular kernel in the planar axes (rd2d kernel_type = 'prod', which reproduces exactly)
    ucf <- function(dx, dy, yy, w) { ok <- w > 0; if (sum(ok) < 4) return(NA_real_); X <- cbind(1, dx[ok], dy[ok]); A <- crossprod(X * w[ok], X); Ai <- tryCatch(solve(A), error = function(e) NULL); if (is.null(Ai)) return(NA_real_); (Ai %*% crossprod(X * w[ok], yy[ok]))[1, 1] }
    # (b) unit-level product kernel in (r, s), linear in r only (this script's model)
    upf <- function(d, s, yy, s_b) { w <- tri(d, h) * tri(s - s_b, h); ok <- w > 0; if (sum(ok) < 3) return(NA_real_); X <- cbind(1, d[ok]); A <- crossprod(X * w[ok], X); Ai <- tryCatch(solve(A), error = function(e) NULL); if (is.null(Ai)) return(NA_real_); (Ai %*% crossprod(X * w[ok], yy[ok]))[1, 1] }
    cf <- pp[, { dx <- up$px - bx; dy <- up$py - by; w1 <- tri(dx, h11) * tri(dy, h12); w0 <- tri(dx, h01) * tri(dy, h02); hh <- up$H == 1
      .(rad_1 = ucf(dx[hh], dy[hh], up$yv[hh], w1[hh]), rad_0 = ucf(dx[!hh], dy[!hh], up$yv[!hh], w0[!hh]), h_enlarged = max(h01, h02, h11, h12) > h * 1.001, n1 = sum(w1[hh] > 0), n0 = sum(w0[!hh] > 0),
        prod_1 = upf(up$d_mi[hh] * CK, up$s_km[hh], up$yv[hh], s_b), prod_0 = upf(up$d_mi[!hh] * CK, up$s_km[!hh], up$yv[!hh], s_b)) }, by = .(pt, pair)]
    cf[, `:=`(delta_rad = rad_1 - rad_0, delta_prod = prod_1 - prod_0)]
    chk[[p]] <- merge(merge(cf, rr, by = "pt"), db[, .(pt, delta_bin)], by = "pt", all.x = TRUE)[, delta_bin := delta_bin * ifelse(pp$sign_a[match(pt, pp$pt)] == sgn, 1, -1)] }   # binned fits use the point's own high side; the unit-level checks the pair's modal side
  chk <- rbindlist(chk); if (nrow(chk)) { chk[, source := SRC]; fwrite(chk, file.path(OUT, sprintf("p03_%s_rd2d_points.csv", SRC)))
    ok <- chk[is.finite(rd2d_est) & is.finite(delta_rad) & is.finite(delta_prod) & is.finite(delta_bin)]; big <- ok[n0 >= 52 & n1 >= 52]
    agr <- data.table(source = SRC, h_km = h, points = nrow(ok), sh_rd2d_enlarged_h = mean(ok$h_enlarged), points_52plus = nrow(big), corr_rd2d_closedform_52plus = if (nrow(big) > 2) cor(big$rd2d_est, big$delta_rad) else NA_real_, max_abs_diff_52plus = if (nrow(big)) max(abs(big$rd2d_est - big$delta_rad)) else NA_real_, corr_rd2d_closedform = cor(ok$rd2d_est, ok$delta_rad), max_abs_diff_rd2d_closedform = max(abs(ok$rd2d_est - ok$delta_rad)), rmse_rd2d_closedform = sqrt(mean((ok$rd2d_est - ok$delta_rad)^2)),
                      corr_rd2d_prodkernel = cor(ok$rd2d_est, ok$delta_prod), rmse_rd2d_prodkernel = sqrt(mean((ok$rd2d_est - ok$delta_prod)^2)), corr_prod_binned = cor(ok$delta_prod, ok$delta_bin), rmse_prod_binned = sqrt(mean((ok$delta_prod - ok$delta_bin)^2)),
                      mean_rd2d = mean(ok$rd2d_est), mean_closedform = mean(ok$delta_rad), mean_prodkernel = mean(ok$delta_prod), mean_binned = mean(ok$delta_bin), median_rd2d_se = median(ok$rd2d_se))
    fwrite(agr, file.path(OUT, sprintf("p03_%s_rd2d_check.csv", SRC))); cat("\nrd2d check:\n"); print(t(agr)) } }
cat(el(), "done\n")
