# ZIP x AGI class bins for TAXSIM-on-SOI rates by ZIP (user, 2026-12-10: ZIP-level post-itemisation rates with the county
# procedure, accounting for folds), from the Excel-based ZIP file (23). Same as 20_county_bins.R (see there for the fold rules:
# a folded class joins the nearest published class below, else above; folded items are pooled with their receiver), with these
# differences for the ZIP files:
#   - the ZIP files have no class for AGI <= 0 (negative-AGI returns are excluded); a placeholder class 1 holding a published 0
#     for every item is added, so the walk-down stops there and a folded $1-25k class or item goes up, as in 20 when a 0 is met;
#     nothing is ever lost to it or folded up from it (mean_ok = 1 throughout);
#   - classes: ZIP AGI_STUB 1-6 ($1-25k, $25-50k, $50-75k, $75-100k, $100-200k, $200k+) are bins 2-7, the same in every year;
#   - units: ZIP codes (the states' 'other' ZIP 99999 and the state rows 0 are left out); counts are rounded to tens in the ZIP
#     files (2012+), and items with fewer than 20 returns in the whole ZIP are dropped by SOI (unmarked zeros).
# Items as in 20 (the ZIP files have the same items in the same years: NUMDEP 2011-2018, ELDERLY 2015+, A18800 2016+,
#   A18460 2018+, A01750 for 2018).
# Input: data/built/soi/zip_agi_excel.csv.gz (23). Output: data/built/soi/zip_bins.csv.gz (columns as county_bins.csv with zip for
#   countyfips; bin 2 = $1-25k); checks in output/build/soi/24_zip_bins.txt.
suppressPackageStartupMessages({library(data.table)})
source("code/R/paths.R"); B <- file.path(DATA, "built/soi"); OUT <- out_dir("build/soi")
CNT <- c(joint = "MARS2", n2 = "N2", dependents = "NUMDEP", elderly = "ELDERLY")
AMT <- c(wages = "A00200", interest = "A00300", dividends = "A00600", capgain = "A01000", ira = "A01400", pensions = "A01700", pens1750 = "A01750",
         unemp = "A02300", ss = "A02500", sit = "A18425", salestax = "A18450", retax = "A18500", pptax = "A18800", salt_lim = "A18460")
LO <- function(y) c(-Inf, 1, 25e3, 50e3, 75e3, 100e3, 200e3)
X <- fread(file.path(B, "zip_agi_excel.csv.gz"), select = c("year", "statefips", "state", "zip", "agi_stub", "stars_unreliable", "N1", "A00100", unname(CNT), unname(AMT)))
X <- X[!zip %in% c(0L, 99999L) & agi_stub > 0][, agi_stub := agi_stub + 1L]
if (nzchar(Sys.getenv("YEARS"))) X <- X[year %in% as.integer(strsplit(Sys.getenv("YEARS"), ",")[[1]])]   # YEARS=2017,2018 for a subset
for (v in c("N1", "A00100", CNT, AMT)) set(X, j = v, value = as.numeric(X[[v]]))
# placeholder class 1 (AGI <= 0, not in the ZIP files): a published 0 for every item present in that ZIP-year
P1 <- unique(X[, .(year, statefips, state, zip, stars_unreliable)])[, agi_stub := 1L]
for (v in c("N1", "A00100", CNT, AMT)) set(P1, j = v, value = 0)
X <- rbind(X, P1)
for (v in c(CNT, AMT)) X[, (v) := if (all(is.na(get(v)[agi_stub > 1L]))) NA_real_ else get(v), by = year]

# receiver class of every cell (itself when published; 0 = none), vectorised over rows of a county-year x class matrix
receiver <- function(M) {
  n <- nrow(M); nc <- ncol(M); RC <- matrix(0L, n, nc)
  for (k in seq_len(nc)) {
    r <- ifelse(is.na(M[, k]), 0L, k)
    for (dir in c(-1L, 1L)) {
      act <- r == 0L; js <- if (dir < 0) rev(seq_len(k - 1)) else if (k < nc) (k + 1):nc else integer(0)
      for (j in js) {
        if (!any(act)) break
        v <- M[, j]; hit <- act & !is.na(v) & v > 0
        r[hit] <- j; act <- act & is.na(v)
      }
    }
    RC[, k] <- r
  }
  RC
}
# pooled ratio per cell: sum of the item over the receiver's group / sum of the denominator over it (0 if the group is lost)
pooled <- function(V, D, RC) {
  n <- nrow(V); nc <- ncol(V); V0 <- V; V0[is.na(V0)] <- 0; D0 <- D; D0[is.na(D0)] <- 0; D0[, 1] <- 0
  num <- den <- matrix(0, n, nc)
  for (r in seq_len(nc)) { m <- RC == r; num[, r] <- rowSums(V0 * m); den[, r] <- rowSums(D0 * m) }
  out <- matrix(0, n, nc); ii <- seq_len(n)
  for (k in 2:nc) { r <- RC[, k]; ok <- r >= 2L; out[ok, k] <- num[cbind(ii[ok], r[ok])] / den[cbind(ii[ok], r[ok])] }
  out[!is.finite(out)] <- NA_real_
  out
}

LOG <- character(0); BINS <- list()
for (y in sort(unique(X$year))) {
  x <- X[year == y]; lo <- LO(y); nc <- length(lo); hi <- c(lo[-1], Inf)
  key <- unique(x[, .(statefips, state, zip, stars_unreliable)])[order(statefips, zip)]
  mat <- function(v) { w <- dcast(x, statefips + zip ~ agi_stub, value.var = v); w <- w[key[, .(statefips, zip)], on = c("statefips", "zip")]
    M <- as.matrix(w[, as.character(seq_len(nc)), with = FALSE]); storage.mode(M) <- "double"; M }
  N <- mat("N1"); A <- mat("A00100"); n <- nrow(N)
  N2_ <- N[, 2:nc, drop = FALSE]; N2_[!is.na(N2_) & N2_ == 0] <- NA; N[, 2:nc] <- N2_   # a class without returns joins its neighbour like a fold (not the placeholder)
  RN <- receiver(N)
  # bins: published classes 2..nc; a folded class joins its receiver (>= 2) or is lost (receiver 1 or none)
  rep_k <- matrix(NA_integer_, n, nc)
  for (k in 2:nc) rep_k[, k] <- ifelse(!is.na(N[, k]), k, ifelse(RN[, k] >= 2L, RN[, k], NA_integer_))
  lost <- rowSums(is.na(rep_k[, 2:nc, drop = FALSE]))
  bad1 <- is.na(N[, 1]) & RN[, 1] >= 2L                                     # the under-$1 class folded up: its receiver's mean is not usable
  # AGI denominators for pooling and allocation: a class holding the folded under-$1 returns gets returns x its class midpoint
  # (its published AGI includes losses and can be <= 0, which would flip or blow up pooled shares)
  Ad <- A; mid <- (pmax(lo, 0) + ifelse(is.finite(hi), hi, 1.5 * lo)) / 2 / 1e3
  for (i in which(bad1)) Ad[i, RN[i, 1]] <- N[i, RN[i, 1]] * mid[RN[i, 1]]
  # item ratios
  RAT <- list()
  for (nm in names(CNT)) { v <- CNT[[nm]]; if (all(is.na(x[[v]]))) next; M <- mat(v); RAT[[nm]] <- list(r = pooled(M, N, receiver(M)), folded = sum(is.na(M[, 2:nc]) & !is.na(N[, 2:nc]))) }
  for (nm in names(AMT)) { v <- AMT[[nm]]; if (all(is.na(x[[v]]))) next; M <- mat(v); RAT[[nm]] <- list(r = pooled(M, Ad, receiver(M)), folded = sum(is.na(M[, 2:nc]) & !is.na(N[, 2:nc]))) }
  rows <- list()
  for (k in 2:nc) {
    own <- which(!is.na(N[, k]))                                             # bins are represented by their published class
    if (!length(own)) next
    mem <- sapply(own, function(i) paste(which(rep_k[i, ] == k), collapse = "-"))
    klo <- sapply(own, function(i) lo[min(which(rep_k[i, ] == k))]); khi <- sapply(own, function(i) hi[max(which(rep_k[i, ] == k))])
    b <- data.table(key[own], bin = k, members = mem, lo = klo, hi = khi, returns = N[own, k], agi = A[own, k], mean_ok = as.integer(!(bad1[own] & RN[own, 1] == k)))
    for (nm in intersect(names(CNT), names(RAT))) set(b, j = c(joint = "s_joint", n2 = "r_n2", dependents = "dep_obs", elderly = "e_old")[[nm]], value = RAT[[nm]]$r[own, k])
    for (nm in intersect(names(AMT), names(RAT))) {
      if (nm %in% c("sit", "salestax", "retax", "pptax", "salt_lim")) set(b, j = nm, value = RAT[[nm]]$r[own, k] * Ad[own, k]) else set(b, j = paste0("c_", nm), value = RAT[[nm]]$r[own, k])
    }
    rows[[length(rows) + 1]] <- b
  }
  bb <- rbindlist(rows, fill = TRUE)[, year := y]
  BINS[[length(BINS) + 1]] <- bb
  LOG <- c(LOG, sprintf("%d: %d ZIPs x %d classes; returns folded: interior/top classes merged into their receiver %d, classes lost (no receiver) %d (ZIPs %d), placeholder class folded up %d (receiver mean < $1 or above its class: %d); folded item cells (published returns) %s",
                        y, n, nc - 1, sum(is.na(N[, 2:nc]) & !is.na(rep_k[, 2:nc])), sum(lost), sum(lost > 0), sum(bad1),
                        bb[mean_ok == 0, sum(1e3 * agi / returns <= lo | 1e3 * agi / returns >= hi)],
                        paste(sprintf("%s %d", names(RAT), sapply(RAT, `[[`, "folded")), collapse = ", ")))
}
D <- rbindlist(BINS, fill = TRUE)
for (v in c(paste0("c_", c("ira", "pensions", "pens1750")), "pptax", "salt_lim", "salestax", "retax", "e_old", "dep_obs")) if (!v %in% names(D)) D[, (v) := NA_real_]
D[, c_pens := fcoalesce(c_ira, 0) + fcoalesce(c_pensions, 0) + fcoalesce(c_pens1750, 0)]
D[, c(paste0("c_", c("ira", "pensions", "pens1750"))) := NULL]
setcolorder(D, c("year", "statefips", "state", "zip", "stars_unreliable", "bin", "members", "lo", "hi", "returns", "agi", "mean_ok"))
setorder(D, year, statefips, zip, bin)
fwrite(D, file.path(B, "zip_bins.csv.gz"))

sink(file.path(OUT, "24_zip_bins.txt"), split = TRUE)
cat("ZIP x AGI class bins (24_zip_bins.R); classes with AGI > 0 (bin 2 = $1-25k ... 7 = $200k+); folds merged or pooled with their receiver\n\n")
cat(LOG, sep = "\n")
cat(sprintf("\nRows %s; ZIP-years %s; bins per ZIP-year: %s\n", format(nrow(D), big.mark = ","), format(uniqueN(D[, .(year, statefips, zip)]), big.mark = ","),
            paste(capture.output(print(table(D[, .N, by = .(year, statefips, zip)]$N))), collapse = " ")))
cat("Merged bins by members (all years):\n"); print(D[grepl("-", members), .N, by = members][order(-N)][1:10])
cat(sprintf("\nBins with a negative share of wages, interest, dividends, pensions, unemployment or Social Security: %d (mean_ok = 0: %d)\n",
            D[, sum(c_wages < 0 | c_interest < 0 | c_dividends < 0 | c_pens < 0 | c_unemp < 0 | c_ss < 0, na.rm = TRUE)],
            D[mean_ok == 0, sum(c_wages < 0 | c_interest < 0 | c_dividends < 0 | c_pens < 0 | c_unemp < 0 | c_ss < 0, na.rm = TRUE)]))
cat("\nRatios outside [0, 1] (joint, elderly per return) or shares of AGI outside [-1, 2] (mean_ok bins):\n")
print(D[mean_ok == 1, .(joint_out = sum(s_joint < 0 | s_joint > 1, na.rm = TRUE), elderly_out = sum(e_old < 0 | e_old > 1, na.rm = TRUE),
                        wage_share_out = sum(c_wages < -1 | c_wages > 2, na.rm = TRUE), na_wages = sum(is.na(c_wages)), na_sit = sum(is.na(sit))), by = year])
sink()
