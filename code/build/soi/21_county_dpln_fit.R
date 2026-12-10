# Double Pareto lognormal AGI distribution per county x TY 2011-2022, fitted to the county bins of 20 (folds merged), and AGI
# points within each bin for TAXSIM (user, 2026-12-09: mirror 16 on the county data). Same dPlN, objective, starting values,
# optimiser and points as code/build/soi/16_dpln_fit.R (see there), with three changes for the county bins:
#   - fitted bin shares are conditional on AGI above the lowest bin's lower bound ($1, or $10k when the $1-10k class was
#     folded into the under-$1 class), so a dropped lowest class does not bias the fit;
#   - bins whose mean is not usable (mean_ok = 0: they hold the folded under-$1 class's returns with AGI <= 0) enter with their
#     share only, and their points are not moved to the SOI mean;
#   - points are moved to the SOI bin mean only when that mean lies inside the bin.
# County-years with fewer than 3 bins (tiny counties) are fitted anyway and flagged by `bins` (4 parameters).
# Input: data/built/soi/county_bins.csv (20). Outputs (data/built/soi/): county_dpln_fits.csv (year, statefips, countyfips:
# parameters, Q, bins, largest share and log-mean gaps, top bin fitted / SOI mean), county_dpln_points.csv.gz (year, statefips,
# countyfips, bin, k, agi in dollars); checks in output/build/soi/21_county_dpln_fit.txt. TEST=1: three states, two years.
suppressPackageStartupMessages({library(data.table); library(parallel)})
source("code/R/paths.R"); B <- file.path(DATA, "built/soi"); OUT <- out_dir("build/soi"); K <- 15L
NCORE <- as.integer(Sys.getenv("NCORE", "8"))
pF <- function(z, a, b, nu, tau) {                                       # dPlN CDF at x = exp(z) (as 16)
  t1 <- pnorm((z - nu) / tau)
  l2 <- -a * z + a * nu + a^2 * tau^2 / 2 + pnorm((z - nu - a * tau^2) / tau, log.p = TRUE)
  l3 <- b * z - b * nu + b^2 * tau^2 / 2 + pnorm((z - nu + b * tau^2) / tau, lower.tail = FALSE, log.p = TRUE)
  t1 - b / (a + b) * exp(l2) + a / (a + b) * exp(l3) }
par4 <- function(th) list(a = 1 + exp(th[1]), b = exp(th[2]), nu = th[3], tau = exp(th[4]))
Fx <- function(x, q) { out <- numeric(length(x)); out[x >= Inf] <- 1; i <- x > 0 & is.finite(x); out[i] <- pF(log(x[i]), q$a, q$b, q$nu, q$tau); out }
Gx <- function(x, q) Fx(x, list(a = q$a - 1, b = q$b + 1, nu = q$nu + q$tau^2, tau = q$tau))
EX <- function(q) q$a * q$b / ((q$a - 1) * (q$b + 1)) * exp(q$nu + q$tau^2 / 2)
moments <- function(th, lo, hi) { q <- par4(th); p <- Fx(hi, q) - Fx(lo, q); list(p = p / (1 - Fx(min(lo), q)), m = EX(q) * (Gx(hi, q) - Gx(lo, q)) / p) }
obj <- function(th, x) { mm <- moments(th, x$lo, x$hi); u <- x$mean_ok == 1L
  if (any(!is.finite(mm$p)) || any(mm$p <= 0) || any(!is.finite(mm$m[u])) || any(mm$m[u] <= 0)) return(1e6)
  sum(x$p * log(mm$p / x$p)^2) + sum(x$a[u] * log(mm$m[u] / x$m[u])^2) }
ZG <- seq(log(1), log(1e11), length.out = 12000)

d <- fread(file.path(B, "county_bins.csv"))[order(year, statefips, countyfips, bin)]
if (nzchar(Sys.getenv("TEST"))) d <- d[state %in% c("NY", "WY", "TX") & year %in% c(2017, 2018)]
d[, `:=`(p = returns / sum(returns), m = 1e3 * agi / returns, a = fifelse(mean_ok == 1L, pmax(agi, 0), 0)), by = .(year, statefips, countyfips)]
d[, a := if (sum(a) > 0) a / sum(a) else a, by = .(year, statefips, countyfips)]
stopifnot(d[mean_ok == 1L, all(m > 0)])

fit1 <- function(x) {
  cp <- cumsum(x$p); j <- which(cp >= 0.5)[1]
  l0 <- max(x$lo[j], 1e3); l1 <- if (is.finite(x$hi[j])) x$hi[j] else 2 * l0; f0 <- if (j > 1) cp[j - 1] else 0
  med <- exp(log(l0) + (0.5 - f0) / x$p[j] * (log(l1) - log(l0)))
  best <- NULL
  for (a0 in c(1.5, 2.5)) for (b0 in c(0.8, 2)) for (t0 in c(0.4, 0.9)) {
    o <- tryCatch(optim(c(log(a0 - 1), log(b0), log(med), log(t0)), obj, x = x, control = list(maxit = 4000, reltol = 1e-12)), error = function(e) NULL)
    if (is.null(o)) next
    o <- tryCatch(optim(o$par, obj, x = x, method = "BFGS", control = list(maxit = 1000, reltol = 1e-12)), error = function(e) o)
    if (is.null(best) || o$value < best$value) best <- o }
  q <- par4(best$par); mm <- moments(best$par, x$lo, x$hi); t <- nrow(x); u <- x$mean_ok == 1L
  pb <- Fx(x$hi, q) - Fx(x$lo, q)                                                              # unconditional bin probabilities
  FG <- pF(ZG, q$a, q$b, q$nu, q$tau); ok <- c(TRUE, diff(FG) > 0) & FG > 1e-14 & FG < 1 - 1e-14
  pts <- rbindlist(lapply(seq_len(t), function(b) {
    Fl <- Fx(x$lo[b], q); uu <- Fl + (0:K) / K * pb[b]
    xs <- exp(approx(FG[ok], ZG[ok], xout = uu, ties = "ordered", rule = 2)$y); xs[1] <- x$lo[b]; xs[K + 1] <- x$hi[b]
    g <- Gx(xs, q); v <- EX(q) * diff(g) / (pb[b] / K)
    v <- pmin(pmax(v, x$lo[b]), x$hi[b]); tgt <- x$m[b]; cur <- mean(v); lo <- x$lo[b]; hi <- x$hi[b]; adj <- NA_real_
    if (x$mean_ok[b] == 1L && tgt > lo && tgt < hi) {
      if (is.finite(hi) && tgt > cur) { l <- (tgt - cur) / (hi - cur); v <- v + l * (hi - v); adj <- l } else { c <- (tgt - lo) / (cur - lo); v <- lo + c * (v - lo); adj <- c - 1 } }
    data.table(bin = x$bin[b], k = seq_len(K), agi = v, adj = adj) }))
  list(fit = data.table(alpha = q$a, beta = q$b, nu = q$nu, tau = q$tau, Q = best$value, bins = t, max_share_gap = max(abs(mm$p - x$p)),
                        max_logmean_gap = if (any(u)) max(abs(log(mm$m[u] / x$m[u]))) else NA_real_, top_lo = x$lo[t],
                        top_mean_ratio = if (u[t]) mm$m[t] / x$m[t] else NA_real_), pts = pts) }

ids <- unique(d[, .(year, statefips, countyfips)]); ids[, chunk := (seq_len(.N) - 1L) %% (NCORE * 20L)]
setkey(d, year, statefips, countyfips)
t0 <- Sys.time()
RES <- mclapply(split(ids, by = "chunk"), function(ch) {
  lapply(seq_len(nrow(ch)), function(i) { x <- d[ch[i, .(year, statefips, countyfips)]]
    r <- tryCatch(fit1(x), error = function(e) NULL)
    if (is.null(r)) return(NULL)
    list(fit = cbind(ch[i, .(year, statefips, countyfips)], r$fit), pts = cbind(ch[i, .(year, statefips, countyfips)], r$pts)) }) }, mc.cores = NCORE)
RES <- unlist(RES, recursive = FALSE)
FIT <- rbindlist(lapply(RES, `[[`, "fit")); PTS <- rbindlist(lapply(RES, `[[`, "pts"))
setorder(FIT, year, statefips, countyfips); setorder(PTS, year, statefips, countyfips, bin, k)
fwrite(FIT, file.path(B, "county_dpln_fits.csv")); fwrite(PTS[, .(year, statefips, countyfips, bin, k, agi = round(agi, 2))], file.path(B, "county_dpln_points.csv.gz"))

sink(file.path(OUT, "21_county_dpln_fit.txt"), split = TRUE)
cat(sprintf("%d of %d county-year fits in %.1f min (%d cores); failed: %d\n", nrow(FIT), nrow(ids), as.numeric(difftime(Sys.time(), t0, units = "mins")), NCORE, nrow(ids) - nrow(FIT)))
cat("Fit by year (median / max over counties): largest gap in bin shares, largest |log(fitted / SOI bin mean)|; top bin mean fitted / SOI; alpha; county-years with < 3 bins\n")
print(FIT[, .(fits = .N, share_gap_med = round(median(max_share_gap), 4), share_gap_max = round(max(max_share_gap), 4),
              logmean_gap_med = round(median(max_logmean_gap, na.rm = TRUE), 3), logmean_gap_p99 = round(quantile(max_logmean_gap, .99, na.rm = TRUE), 3),
              top_ratio_med = round(median(top_mean_ratio, na.rm = TRUE), 3), top_ratio_p01 = round(quantile(top_mean_ratio, .01, na.rm = TRUE), 3),
              alpha_med = round(median(alpha), 2), alpha_p01 = round(quantile(alpha, .01), 2), lt3_bins = sum(bins < 3)), by = year])
chk <- merge(PTS[, .(m_pts = mean(agi), lo_ok = min(agi), hi_ok = max(agi), adj = adj[1]), by = .(year, statefips, countyfips, bin)],
             d[, .(year, statefips, countyfips, bin, m, lo, hi, mean_ok)], by = c("year", "statefips", "countyfips", "bin"))
cat(sprintf("Points: mean / SOI bin mean (adjusted bins) in [%.6f, %.6f]; all inside their bin: %s; bins not adjusted: %d (mean not usable %d, SOI mean outside the bin %d)\n",
            chk[!is.na(adj), min(m_pts / m)], chk[!is.na(adj), max(m_pts / m)], chk[, all(lo_ok >= lo - 1e-6 & hi_ok <= hi + 1e-6)],
            chk[is.na(adj), .N], chk[is.na(adj) & mean_ok == 0L, .N], chk[is.na(adj) & mean_ok == 1L, .N]))
cat(sprintf("Adjustment (share of the way to a bound, or scale - 1): median |.| %.3f, p95 %.3f, p99 %.3f, max %.3f\n",
            chk[, median(abs(adj), na.rm = TRUE)], chk[, quantile(abs(adj), .95, na.rm = TRUE)], chk[, quantile(abs(adj), .99, na.rm = TRUE)], chk[, max(abs(adj), na.rm = TRUE)]))
sink()
