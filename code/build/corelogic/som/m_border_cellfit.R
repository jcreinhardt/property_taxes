# code/build/corelogic/som/m_border_cellfit.R -- runs on SOM inside m_border_parcels.sbatch (R 4.3, quantreg, data.table).
# Median-regression nominal rate per tax-area cell x year x homestead group (the logic of build/corelogic/12_nominal_rates_by_cell.R
# extended to every roll year): bill = a + slope * av fitted by rq (tau = 0.5, br) on the fit sample of m_border_parcels_year.sql
# (<= 500 random parcels per cell x year x group with >= 30 parcels), plus a pooled fit per cell x year (hs = NA). Quality
# q02 / q03 / q05 = share of fitted parcels with |bill - a - slope * av| / bill < 2% / 3% / 5%; the design's rule is n_fit >= 30 and q02 >= 0.8
# (designs/border_parcel/01 reports the grid {70, 80, 90%} x {2, 3, 5%} for calibration).
# Usage: Rscript m_border_cellfit.R DIR Y0 Y1   (reads DIR/fit_Y.parquet, writes DIR/cell_fits.parquet; years in parallel)
suppressPackageStartupMessages({library(data.table); library(duckdb); library(quantreg); library(parallel)})
args <- commandArgs(TRUE); DIR <- args[1]; Y0 <- as.integer(args[2]); Y1 <- as.integer(args[3])
NT <- as.integer(Sys.getenv("SLURM_CPUS_PER_TASK", "4")); setDTthreads(1)
# Frisch-Newton ("fn") rather than the simplex ("br"): br stalled for hours on some cell-years (ties / degenerate groups) in the
# first run; groups with fewer than 3 distinct AVs are skipped.
f <- function(bill, av) { if (length(unique(av)) < 3) return(list(a = NA_real_, slope = NA_real_, q02 = NA_real_, q03 = NA_real_, q05 = NA_real_))
  r <- tryCatch(coef(rq.fit(cbind(1, av), bill, tau = 0.5, method = "fn")), error = function(e) c(NA_real_, NA_real_))
  if (!is.finite(r[2])) return(list(a = NA_real_, slope = NA_real_, q02 = NA_real_, q03 = NA_real_, q05 = NA_real_))
  e <- abs(bill - r[1] - r[2] * av) / bill; list(a = r[1], slope = r[2], q02 = mean(e < 0.02), q03 = mean(e < 0.03), q05 = mean(e < 0.05)) }
one <- function(y) { t0 <- Sys.time(); con <- dbConnect(duckdb()); on.exit(dbDisconnect(con, shutdown = TRUE))
  s <- as.data.table(dbGetQuery(con, sprintf("SELECT cell, hs, n_grp, bill::DOUBLE bill, av::DOUBLE av FROM '%s/fit_%d.parquet'", DIR, y)))
  if (!nrow(s)) return(NULL)
  g <- s[, c(list(n_grp = n_grp[1], n_fit = .N), f(bill, av)), by = .(cell, hs)]
  pl <- s[, c(list(n_grp = .N, n_fit = .N), f(bill, av)), by = cell][, hs := NA]
  out <- rbind(g, pl, fill = TRUE)[, y := y]
  cat(sprintf("%d: %d rows, %d cells, %d fits, q02 >= 0.8 in %.2f of group fits, %.1f min\n", y, nrow(s), uniqueN(s$cell), nrow(out), mean(g$q02 >= 0.8, na.rm = TRUE), as.numeric(difftime(Sys.time(), t0, units = "mins"))))
  out }
res <- mclapply(Y0:Y1, one, mc.cores = max(1, min(NT, Y1 - Y0 + 1)))
fits <- rbindlist(res); setcolorder(fits, c("cell", "y", "hs", "n_grp", "n_fit", "a", "slope", "q02", "q03", "q05"))
con <- dbConnect(duckdb()); duckdb_register(con, "fits", fits); dbExecute(con, sprintf("COPY fits TO '%s/cell_fits.parquet' (FORMAT parquet, COMPRESSION zstd)", DIR)); dbDisconnect(con, shutdown = TRUE)
cat("cell fits:", nrow(fits), "rows;", uniqueN(fits$cell), "cells; years", paste(range(fits$y), collapse = "-"), "\n")
print(fits[!is.na(hs), .(fits = .N, ok = mean(n_fit >= 30 & q02 >= 0.8, na.rm = TRUE), med_slope = median(slope, na.rm = TRUE), med_q02 = median(q02, na.rm = TRUE)), by = y][order(y)])
