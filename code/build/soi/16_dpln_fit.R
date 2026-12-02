# Double Pareto lognormal (dPlN, Reed & Jorgensen 2004) AGI distribution per state x TY 1997-2023, fitted to the SOI Historic
# Table 2 class counts and class mean AGI, and AGI points within each class for TAXSIM (user, 2026-12-01: TAXSIM on SOI
# instead of ACS heads; "fit counts and means").
# dPlN: X = exp(nu + tau Z + E1 / alpha - E2 / beta), Z normal, E1, E2 standard exponential. CDF in closed form; the class
# mean too, since x f(x) / E[X] is again a dPlN (alpha - 1, beta + 1, nu + tau^2, tau) (both checked against simulation);
# alpha > 1 so the mean exists.
# Classes: those with positive AGI. The classes of AGI <= 0 (1997-2001 "breakeven and loss", 2010+ "under $1") are not part
# of the distribution; 2002-2009's lowest class includes them and is taken as starting at 0.
# Fit: minimum distance, Q = sum_b p_b log(phat_b / p_b)^2 + sum_b a_b log(mhat_b / m_b)^2, with p_b the class's share of
# returns, m_b its mean AGI per return and a_b its share of AGI (so the classes holding most AGI, the top ones, weigh most in
# the means); parameters log(alpha - 1), log beta, nu, log tau; best of eight starting values (Nelder-Mead, then BFGS).
# Points: K = 15 per class, the conditional means of the dPlN on K equal-probability slices of the class (they average to the
# fitted class mean, tail included), then moved to average the SOI class mean exactly: towards the upper bound
# (x + l (hi - x)) if the SOI mean is higher, towards the lower bound (lo + c (x - lo)) if lower; the open top class is scaled
# about its lower bound. Points stay inside their class.
# Input: data/built/soi/ht2_state_bins.csv (14_ht2_bins.py). Outputs (data/built/soi/): dpln_fits.csv (state x year:
# parameters, Q, largest gaps in class shares and log class means, top class mean fitted / SOI), dpln_points.csv (state,
# year, bin, k, agi in dollars).
suppressPackageStartupMessages({library(data.table)})
source("code/R/paths.R"); B <- file.path(DATA, "built/soi"); K <- 15L
pF <- function(z, a, b, nu, tau) {                                       # dPlN CDF at x = exp(z)
  t1 <- pnorm((z - nu) / tau)
  l2 <- -a * z + a * nu + a^2 * tau^2 / 2 + pnorm((z - nu - a * tau^2) / tau, log.p = TRUE)
  l3 <- b * z - b * nu + b^2 * tau^2 / 2 + pnorm((z - nu + b * tau^2) / tau, lower.tail = FALSE, log.p = TRUE)
  t1 - b / (a + b) * exp(l2) + a / (a + b) * exp(l3) }
par4 <- function(th) list(a = 1 + exp(th[1]), b = exp(th[2]), nu = th[3], tau = exp(th[4]))
Fx <- function(x, q) { out <- numeric(length(x)); out[x >= Inf] <- 1; i <- x > 0 & is.finite(x); out[i] <- pF(log(x[i]), q$a, q$b, q$nu, q$tau); out }
Gx <- function(x, q) Fx(x, list(a = q$a - 1, b = q$b + 1, nu = q$nu + q$tau^2, tau = q$tau))   # CDF of the size-biased dPlN
EX <- function(q) q$a * q$b / ((q$a - 1) * (q$b + 1)) * exp(q$nu + q$tau^2 / 2)
moments <- function(th, lo, hi) { q <- par4(th); p <- Fx(hi, q) - Fx(lo, q); list(p = p, m = EX(q) * (Gx(hi, q) - Gx(lo, q)) / p) }
obj <- function(th, x) { mm <- moments(th, x$lo, x$hi)
  if (any(!is.finite(mm$p)) || any(mm$p <= 0) || any(!is.finite(mm$m)) || any(mm$m <= 0)) return(1e6)
  sum(x$p * log(mm$p / x$p)^2) + sum(x$a * log(mm$m / x$m)^2) }
ZG <- seq(log(1), log(1e11), length.out = 12000)

d <- fread(file.path(B, "ht2_state_bins.csv"))[!area %in% c("US", "OA", "PR") & hi > 1][order(area, year, bin)]
d[, lo := pmax(lo, 0)]
if (nzchar(Sys.getenv("TEST"))) d <- d[area %in% c("NY", "WY") & year %in% c(1997, 2005, 2017)]   # quick test: TEST=1
d[, `:=`(p = returns / sum(returns), m = 1e3 * agi / returns, a = pmax(agi, 0) / sum(pmax(agi, 0))), by = .(area, year)]
stopifnot(d[, all(m > 0)])

fit1 <- function(x) {
  cp <- cumsum(x$p); j <- which(cp >= 0.5)[1]                                                  # median by log-linear interpolation in its class
  l0 <- max(x$lo[j], 1e3); l1 <- if (is.finite(x$hi[j])) x$hi[j] else 2 * l0; f0 <- if (j > 1) cp[j - 1] else 0
  med <- exp(log(l0) + (0.5 - f0) / x$p[j] * (log(l1) - log(l0)))
  best <- NULL
  for (a0 in c(1.5, 2.5)) for (b0 in c(0.8, 2)) for (t0 in c(0.4, 0.9)) {
    o <- tryCatch(optim(c(log(a0 - 1), log(b0), log(med), log(t0)), obj, x = x, control = list(maxit = 4000, reltol = 1e-12)), error = function(e) NULL)
    if (is.null(o)) next
    o <- tryCatch(optim(o$par, obj, x = x, method = "BFGS", control = list(maxit = 1000, reltol = 1e-12)), error = function(e) o)
    if (is.null(best) || o$value < best$value) best <- o }
  q <- par4(best$par); mm <- moments(best$par, x$lo, x$hi); t <- nrow(x)
  FG <- pF(ZG, q$a, q$b, q$nu, q$tau); ok <- c(TRUE, diff(FG) > 0) & FG > 1e-14 & FG < 1 - 1e-14
  pts <- rbindlist(lapply(seq_len(t), function(b) {
    Fl <- Fx(x$lo[b], q); u <- Fl + (0:K) / K * mm$p[b]                                           # K equal-probability slices of the class
    xs <- exp(approx(FG[ok], ZG[ok], xout = u, ties = "ordered", rule = 2)$y); xs[1] <- x$lo[b]; xs[K + 1] <- x$hi[b]
    g <- Gx(xs, q); v <- EX(q) * diff(g) / (mm$p[b] / K)                                          # conditional mean of each slice
    v <- pmin(pmax(v, x$lo[b]), x$hi[b]); tgt <- x$m[b]; cur <- mean(v); lo <- x$lo[b]; hi <- x$hi[b]
    if (is.finite(hi) && tgt > cur) { l <- (tgt - cur) / (hi - cur); v <- v + l * (hi - v); adj <- l } else { c <- (tgt - lo) / (cur - lo); v <- lo + c * (v - lo); adj <- c - 1 }
    data.table(bin = x$bin[b], k = seq_len(K), agi = v, adj = adj) }))
  list(fit = data.table(alpha = q$a, beta = q$b, nu = q$nu, tau = q$tau, Q = best$value, classes = t, max_share_gap = max(abs(mm$p - x$p)),
                        max_logmean_gap = max(abs(log(mm$m / x$m))), top_lo = x$lo[t], top_mean_ratio = mm$m[t] / x$m[t]), pts = pts) }
t0 <- Sys.time(); R <- d[, { r <- fit1(.SD); list(list(r)) }, by = .(area, year)]
FIT <- rbindlist(lapply(seq_len(nrow(R)), function(i) cbind(R[i, .(area, year)], R$V1[[i]]$fit)))
PTS <- rbindlist(lapply(seq_len(nrow(R)), function(i) cbind(R[i, .(area, year)], R$V1[[i]]$pts)))
cat(sprintf("%d fits in %.1f min\n", nrow(FIT), as.numeric(difftime(Sys.time(), t0, units = "mins"))))
fwrite(FIT, file.path(B, "dpln_fits.csv")); fwrite(PTS[, .(area, year, bin, k, agi)], file.path(B, "dpln_points.csv"))
cat("Fit by year (median / max over states): largest gap in class shares, largest |log(fitted / SOI class mean)|; top class mean fitted / SOI; alpha\n")
print(FIT[, .(classes = classes[1], share_gap_med = round(median(max_share_gap), 4), share_gap_max = round(max(max_share_gap), 4),
              logmean_gap_med = round(median(max_logmean_gap), 3), logmean_gap_max = round(max(max_logmean_gap), 3),
              top_ratio_med = round(median(top_mean_ratio), 3), top_ratio_min = round(min(top_mean_ratio), 3), alpha_med = round(median(alpha), 2)), by = year])
chk <- merge(PTS[, .(m_pts = mean(agi), lo_ok = min(agi), hi_ok = max(agi), adj = adj[1]), by = .(area, year, bin)], d[, .(area, year, bin, m, lo, hi)], by = c("area", "year", "bin"))
cat(sprintf("Points: mean / SOI class mean in [%.6f, %.6f]; all inside their class: %s; adjustment (share of the way to a bound, or scale - 1): median |.| %.3f, p95 %.3f, max %.3f\n",
            chk[, min(m_pts / m)], chk[, max(m_pts / m)], chk[, all(lo_ok >= lo - 1e-6 & hi_ok <= hi + 1e-6)], chk[, median(abs(adj))], chk[, quantile(abs(adj), .95)], chk[, max(abs(adj))]))
print(chk[order(-abs(adj))][1:8, .(area, year, bin, lo, hi, m = round(m), adj = round(adj, 3))])
