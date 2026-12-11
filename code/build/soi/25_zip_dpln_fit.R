# Double Pareto lognormal AGI distribution per ZIP x TY 2011-2022, fitted to the ZIP bins of 24 (folds merged), and AGI points
# within each bin for TAXSIM (user, 2026-12-10: ZIP-level rates with the county procedure). Same dPlN, objective, starting values,
# optimiser, points and the county-bin changes as code/build/soi/21_county_dpln_fit.R (see there and 16); only the unit (ZIP) and
# the bookkeeping differ: run year by year (RESUME=1 keeps finished years), points written per year.
# ZIP-years with fewer than 3 bins are fitted anyway and flagged by `bins` (4 parameters).
# Input: data/built/soi/zip_bins.csv.gz (24). Outputs (data/built/soi/): zip_dpln_fits.csv.gz (year, statefips, zip: parameters, Q,
# bins, largest share and log-mean gaps, top bin fitted / SOI mean), zip_dpln_points/points_{year}.csv.gz (year, statefips, zip,
# bin, k, agi in dollars); checks in output/build/soi/25_zip_dpln_fit.txt. TEST=1: three states, two years. NCORE (default 9).
suppressPackageStartupMessages({library(data.table); library(parallel)})
source("code/R/paths.R"); B <- file.path(DATA, "built/soi"); OUT <- out_dir("build/soi"); K <- 15L
NCORE <- as.integer(Sys.getenv("NCORE", "9"))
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

rdgz <- function(f, ...) if (grepl("\\.gz$", f) && !requireNamespace("R.utils", quietly = TRUE)) fread(cmd = paste("gzip -dc", shQuote(f)), ...) else fread(f, ...)   # SOM has no R.utils
d <- rdgz(file.path(B, "zip_bins.csv.gz"))
if (nzchar(Sys.getenv("YEARS"))) d <- d[year %in% as.integer(strsplit(Sys.getenv("YEARS"), ",")[[1]])]   # YEARS=2017,2018 for a subset[order(year, statefips, zip, bin)]
TEST <- nzchar(Sys.getenv("TEST")); if (TEST) d <- d[state %in% c("NY", "WY", "TX") & year %in% c(2017, 2018)]
d[, `:=`(p = returns / sum(returns), m = 1e3 * agi / returns, a = fifelse(mean_ok == 1L, pmax(agi, 0), 0)), by = .(year, statefips, zip)]
d[, a := if (sum(a) > 0) a / sum(a) else a, by = .(year, statefips, zip)]
stopifnot(d[mean_ok == 1L, all(m > 0)])
PD <- file.path(B, if (TEST) "zip_dpln_points_TEST" else "zip_dpln_points"); dir.create(PD, showWarnings = FALSE)
if (!nzchar(Sys.getenv("RESUME"))) unlink(list.files(PD, full.names = TRUE))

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

setkey(d, year, statefips, zip)
t0 <- Sys.time(); SUM <- list()
for (y in sort(unique(d$year))) {
  ff <- file.path(PD, sprintf("fits_%d.csv", y)); fp <- file.path(PD, sprintf("points_%d.csv.gz", y))
  if (!file.exists(ff) || !file.exists(fp)) {
    ty <- Sys.time(); dy <- d[.(y)]
    ids <- unique(dy[, .(year, statefips, zip)]); ids[, chunk := (seq_len(.N) - 1L) %% (NCORE * 20L)]
    RES <- mclapply(split(ids, by = "chunk"), function(ch) {
      lapply(seq_len(nrow(ch)), function(i) { x <- dy[ch[i, .(year, statefips, zip)], on = c("year", "statefips", "zip")]
        r <- tryCatch(fit1(x), error = function(e) NULL)
        if (is.null(r)) return(NULL)
        list(fit = cbind(ch[i, .(year, statefips, zip)], r$fit), pts = cbind(ch[i, .(year, statefips, zip)], r$pts)) }) }, mc.cores = NCORE)
    RES <- unlist(RES, recursive = FALSE)
    FIT <- rbindlist(lapply(RES, `[[`, "fit")); PTS <- rbindlist(lapply(RES, `[[`, "pts")); rm(RES)
    setorder(FIT, year, statefips, zip); setorder(PTS, year, statefips, zip, bin, k)
    fwrite(FIT[, failed := nrow(ids) - nrow(FIT)], ff); fwrite(PTS[, .(year, statefips, zip, bin, k, agi = round(agi, 2), adj)], fp)
    cat(sprintf("%d: %d of %d fits in %.1f min\n", y, nrow(FIT), nrow(ids), as.numeric(difftime(Sys.time(), ty, units = "mins"))))
  }
  FIT <- rdgz(ff); for (v in setdiff(names(FIT), c("year", "statefips", "zip"))) set(FIT, j = v, value = suppressWarnings(as.numeric(FIT[[v]]))); PTS <- rdgz(fp)   # Inf read as text
  chk <- merge(PTS[, .(m_pts = mean(agi), lo_ok = min(agi), hi_ok = max(agi), adj = adj[1]), by = .(year, statefips, zip, bin)],
               d[.(y), .(year, statefips, zip, bin, m, lo, hi, mean_ok)], by = c("year", "statefips", "zip", "bin"))
  SUM[[as.character(y)]] <- list(fit = FIT, chk = chk[, .(year = y, ratio_min = min((m_pts / m)[!is.na(adj)]), ratio_max = max((m_pts / m)[!is.na(adj)]),
      inside = all(lo_ok >= lo - 1e-6 & hi_ok <= hi + 1e-6), not_adj = sum(is.na(adj)), not_adj_meanbad = sum(is.na(adj) & mean_ok == 0L),
      not_adj_outside = sum(is.na(adj) & mean_ok == 1L), adj_med = median(abs(adj), na.rm = TRUE), adj_p99 = quantile(abs(adj), .99, na.rm = TRUE), adj_max = max(abs(adj), na.rm = TRUE))])
  rm(PTS, chk); gc(verbose = FALSE)
}
FIT <- rbindlist(lapply(SUM, `[[`, "fit")); CHK <- rbindlist(lapply(SUM, `[[`, "chk"))
fwrite(FIT[, -"failed"], file.path(B, if (TEST) "zip_dpln_fits_TEST.csv.gz" else "zip_dpln_fits.csv.gz"))

sink(file.path(OUT, if (TEST) "25_zip_dpln_fit_TEST.txt" else "25_zip_dpln_fit.txt"), split = TRUE)
cat(sprintf("%d ZIP-year fits (%d cores; this run %.1f min); failed: %d\n", nrow(FIT), NCORE, as.numeric(difftime(Sys.time(), t0, units = "mins")), FIT[, sum(failed[1]), by = year][, sum(V1)]))
cat("Fit by year (median / max over ZIPs): largest gap in bin shares, largest |log(fitted / SOI bin mean)|; top bin mean fitted / SOI; alpha; ZIP-years with < 3 bins\n")
print(FIT[, .(fits = .N, share_gap_med = round(median(max_share_gap), 4), share_gap_max = round(max(max_share_gap), 4),
              logmean_gap_med = round(median(max_logmean_gap, na.rm = TRUE), 3), logmean_gap_p99 = round(quantile(max_logmean_gap, .99, na.rm = TRUE), 3),
              top_ratio_med = round(median(top_mean_ratio, na.rm = TRUE), 3), top_ratio_p01 = round(quantile(top_mean_ratio, .01, na.rm = TRUE), 3),
              alpha_med = round(median(alpha), 2), alpha_p01 = round(quantile(alpha, .01), 2), lt3_bins = sum(bins < 3)), by = year])
cat("\nPoints by year: mean / SOI bin mean in adjusted bins (min, max); all inside their bin; bins not adjusted (mean not usable, SOI mean outside the bin); adjustment |.| median, p99, max\n")
print(CHK[, lapply(.SD, function(x) if (is.numeric(x)) round(x, 4) else x)])
sink()
