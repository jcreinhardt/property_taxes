# Estimator of the point x year border RDs (10_point_year_rd.R on Bouchet, 10b_point_year_rd_local.R on the laptop), sourced by both.
# Needs the globals KMAX, RMAX (km), NMIN, VAL. win(): the up-to-KMAX nearest units per side of the line piece within RMAX km of point b
# (rr = signed distance, + on the high side); ik(): closed-form IK bandwidth; llr(): local linear fit, HC1 SE; rd(): both, with the rdrobust check.
suppressPackageStartupMessages(library(rdrobust))
win <- function(X, b) { x <- X[.(b$pair, b$seg_line), nomatch = NULL][s_km >= b$arc_km - RMAX & s_km <= b$arc_km + RMAX]
  x[, dist := sqrt((s_km - b$arc_km)^2 + y_km^2)]; x <- x[dist <= RMAX]
  x[, hi := st == b$hi_state]; setorder(x, dist); x <- x[, head(.SD, KMAX), by = hi]; x[, rr := fifelse(hi, y_km, -y_km)]; x }
# closed-form IK bandwidth (Imbens and Kalyanaraman 2012, triangular-kernel constant 3.4375) and local linear estimate; cutoff 0
ik <- function(y, r, rmax) { N <- length(r); sx <- sd(r); h1 <- 1.84 * sx * N^(-1/5)
  L <- r < 0 & r >= -h1; R <- r >= 0 & r <= h1; nl1 <- sum(L); nr1 <- sum(R); if (nl1 < 5 || nr1 < 5) return(NA_real_)
  f <- (nl1 + nr1) / (2 * N * h1); s2l <- var(y[L]); s2r <- var(y[R])
  m <- r >= median(r[r < 0]) & r <= median(r[r >= 0]); if (sum(m) < 10) return(NA_real_)
  b3 <- tryCatch(qr.coef(qr(cbind(1, r[m] >= 0, r[m], r[m]^2, r[m]^3)), y[m])[5], error = function(e) NA_real_); if (!is.finite(b3)) return(NA_real_)
  m3 <- 6 * b3; nl <- sum(r < 0); nr <- sum(r >= 0)
  h2l <- 3.56 * (s2l / (f * max(m3^2, 1e-12)))^(1/7) * nl^(-1/7); h2r <- 3.56 * (s2r / (f * max(m3^2, 1e-12)))^(1/7) * nr^(-1/7)
  q2 <- function(sel) { if (sum(sel) < 5) return(c(NA_real_, 0)); c(2 * tryCatch(qr.coef(qr(cbind(1, r[sel], r[sel]^2)), y[sel])[3], error = function(e) NA_real_), sum(sel)) }
  ql <- q2(r < 0 & r >= -h2l); qr2 <- q2(r >= 0 & r <= h2r); if (!all(is.finite(c(ql[1], qr2[1])))) return(NA_real_)
  regl <- 2160 * s2l / (ql[2] * h2l^4); regr <- 2160 * s2r / (qr2[2] * h2r^4)
  h <- 3.4375 * ((s2l + s2r) / (f * ((qr2[1] - ql[1])^2 + regl + regr)))^(1/5) * N^(-1/5)
  if (!is.finite(h)) NA_real_ else min(h, rmax) }
llr <- function(y, r, h) { k <- pmax(0, 1 - abs(r) / h); est <- 0; v <- 0; n <- c(0L, 0L)
  for (sd_ in c(-1, 1)) { sel <- (if (sd_ < 0) r < 0 else r >= 0) & k > 0; ns <- sum(sel); if (ns < 3) return(NULL)
    X <- cbind(1, r[sel]); w <- k[sel]; yy <- y[sel]; A <- crossprod(X, X * w); b <- solve(A, crossprod(X, yy * w)); e <- as.vector(yy - X %*% b)
    Ai <- solve(A); V <- Ai %*% crossprod(X * (w * e)) %*% Ai * ns / (ns - 2)
    est <- est + sd_ * b[1]; v <- v + V[1, 1]; n[(sd_ + 3) / 2] <- ns }
  list(est = est, se = sqrt(v), n_lo = n[1], n_hi = n[2]) }
rd <- function(y, r) { ok <- is.finite(y) & is.finite(r); y <- y[ok]; r <- r[ok]; nl <- sum(r < 0); nr <- sum(r > 0)
  o <- list(est = NA_real_, se = NA_real_, h = NA_real_, n_lo = NA_integer_, n_hi = NA_integer_, nw_lo = nl, nw_hi = nr, est_rdr = NA_real_, se_rdr = NA_real_, h_rdr = NA_real_)
  if (nl < NMIN || nr < NMIN || length(unique(y)) < 2) return(o)
  h <- tryCatch(ik(y, r, max(abs(r))), error = function(e) NA_real_)
  if (is.finite(h)) { f <- tryCatch(llr(y, r, h), error = function(e) NULL)
    if (!is.null(f)) o[c("est", "se", "h", "n_lo", "n_hi")] <- list(f$est, f$se, h, f$n_lo, f$n_hi) }
  if (runif(1) < VAL) { g <- tryCatch(suppressWarnings(rdrobust(y, r, c = 0, kernel = "triangular", bwselect = "mserd")), error = function(e) NULL)
    if (!is.null(g)) o[c("est_rdr", "se_rdr", "h_rdr")] <- list(g$coef[1], g$se[1], g$bws[1, 1]) }
  o }
