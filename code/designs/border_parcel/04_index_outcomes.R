# code/designs/border_parcel/04_index_outcomes.R
# Index outcomes 8 (repeat-sales price index) and 9 (hedonic price index) per boundary point with fixest, then the boundary
# aggregates (design note §2 rows 8-9, §4 "index outcomes"). Usage: Rscript code/designs/border_parcel/04_index_outcomes.R <source>
# Window of point b: units with |s - s_b| < h and r < h (h = 03's h_B for log_price, km), product triangular weights, H from the
# point's side sign (00). r signed (+ on the high side), in km.
#   repeat : parcels with >= 2 log_price events in the window; feols(lp ~ i(yf, H, ref = 2017) + r:yf + r:H:yf | uid + yf, weights):
#            the H x year coefficients are theta_{1,t} - theta_{0,t} relative to 2017, i.e. Delta_bt directly (parcel effects absorb
#            the side levels). Needs >= NMIN_EV pairs-years per side.
#   hedonic: all log_price events in the window; feols(lp ~ yf + i(yf, H) + r:yf + r:H:yf + X:yf, weights) with X = log sqft, age,
#            age^2, log lot, beds, baths, condo, missing dummies (the l_price_indices.R form, year-specific coefficients); the H x year
#            coefficients are the levels delta_bt, differenced against 2017 afterwards.
# Per-point SEs clustered by county; aggregate over points with w_dens and w_unif (03's support at fixed h for log_price), SE =
# between-point HAC along the boundary (Bartlett, 30 km, on w_b (Delta_bt - Delta_t)) and the independent-points SE sqrt(sum w^2 se^2)/sum w.
# Outputs: output/designs/border_parcel/p04_<src>_index_aggregate.csv (same columns as 05 uses), src_dir/fits_index_<src>.parquet.
source("code/R/paths.R"); source("code/designs/border_parcel/bp_common.R")
suppressPackageStartupMessages({library(data.table); library(DBI); library(fixest); library(parallel)}); setFixest_notes(FALSE); options(width = 220)
SRC <- commandArgs(TRUE)[1]; if (is.na(SRC)) stop("source?"); OUT <- out_dir("designs/border_parcel"); UD <- src_dir(SRC); CK <- MI / 1000
CORES <- as.integer(Sys.getenv("CORES", "6")); IDX <- strsplit(Sys.getenv("INDEX", "repeat"), ",")[[1]]   # INDEX=repeat,hedonic for both
HACC <- 30; MAXPTS <- as.integer(Sys.getenv("MAXPTS", "0")); NYR <- as.integer(Sys.getenv("NYR", "10"))
t0 <- Sys.time(); el <- function() sprintf("[%.1f min]", as.numeric(difftime(Sys.time(), t0, units = "mins")))
bw <- fread(file.path(OUT, sprintf("p03_%s_bandwidths.csv", SRC))); h <- bw[outcome == "log_price", h_B_km]; if (!length(h)) stop("no log_price bandwidth in p03")
supp <- fread(file.path(OUT, sprintf("p03_%s_support.csv", SRC)))
bp <- dq(sprintf("SELECT pt, pair, seg_line, arc_km s_b, len_km w_unif, bx / 1000 AS bx, \"by\" / 1000 AS by FROM '%s'", file.path(GEO, "points.parquet")))
sg <- dq(sprintf("SELECT pt, sign_a FROM '%s' WHERE sign_a IS NOT NULL", file.path(GEO, sprintf("points_sign%s.parquet", sub("^[^_]*", "", SRC)))))
wd <- dq(sprintf("SELECT pt, w_dens FROM '%s'", file.path(UD, sprintf("points_%s.parquet", SRC)))); bp <- merge(merge(bp, sg, by = "pt"), wd, by = "pt")
ev <- dq(sprintf("SELECT e.uid, e.\"year\" AS \"year\", e.log_price lp, k.pair, k.seg_line, k.s_km, k.d_mi * %g r, k.side_a, k.half, k.fips, u.sqft, u.lot, u.year_built, u.beds, u.baths, u.ptype
  FROM '%s' e JOIN '%s' k USING (uid) JOIN '%s' u USING (uid) WHERE e.log_price IS NOT NULL", CK, events_file(SRC), points_file(SRC), units_file(SRC)))
ev[, `:=`(lsq = log(pmax(sqft, 100)), m_sq = as.integer(!(sqft > 100)), age = pmin(pmax(year - year_built, 0), 150), m_age = as.integer(!(year_built > 1700)), llot = log(pmax(lot, 100)), m_lot = as.integer(!(lot > 100)),
           bd = pmin(beds, 10), m_bd = as.integer(!(beds > 0)), ba = pmin(baths, 10), m_ba = as.integer(!(baths > 0)), condo = as.integer(ptype == 11))]
ev[is.na(lsq) | m_sq == 1, lsq := 0]; ev[is.na(age) | m_age == 1, age := 0]; ev[is.na(llot) | m_lot == 1, llot := 0]; ev[is.na(bd) | m_bd == 1, bd := 0]; ev[is.na(ba) | m_ba == 1, ba := 0]; ev[is.na(condo), condo := 0]
ev[, age2 := age^2 / 100]; setkey(ev, pair, seg_line); cat(el(), "sale events with price:", nrow(ev), "| h =", round(h, 1), "km | points", nrow(bp), "\n")
XV <- c("lsq", "m_sq", "age", "age2", "m_age", "llot", "m_lot", "bd", "m_bd", "ba", "m_ba", "condo")
one <- function(i) { b <- bp[i]; z <- ev[.(b$pair, b$seg_line), nomatch = NULL]; z <- z[abs(s_km - b$s_b) < h & r < h]; if (nrow(z) < 50) return(NULL)
  z[, `:=`(H = as.integer(side_a == (b$sign_a == 1L)), w = tri(r, h) * tri(s_km - b$s_b, h), yf = factor(year, levels = YEARS))]; z[, rs := ifelse(H == 1, r, -r)]
  res <- list()
  for (sm in c("est", "all")) { zz <- if (sm == "est") z[half == 1] else z; if (nrow(zz) < 50 || uniqueN(zz$H) < 2) next
    # repeat sales
    # thin years make the per-year side contrasts explode (first full run: point coefficients beyond +-30 log points): keep only years
    # with >= NYR repeat-sale observations on each side (2017 required), then parcels still with >= 2 sales; county-cluster SE only
    # with >= 10 counties in the window (a 4-km window usually spans 1-2 counties, where the cluster SE collapses to ~0), else HC1
    rp <- zz[uid %in% zz[, .N, by = uid][N >= 2, uid]]; ny <- dcast(rp[, .N, by = .(year, H)], year ~ H, value.var = "N", fill = 0)
    oky <- if (all(c("0", "1") %in% names(ny))) ny[`0` >= NYR & `1` >= NYR, year] else integer(0); rp <- rp[year %in% oky]; rp <- rp[uid %in% rp[, .N, by = uid][N >= 2, uid]]; n_by <- rp[, .N, by = H]
    if (REF %in% oky && nrow(rp) >= 2 * NMIN_EV && nrow(n_by) == 2 && all(n_by$N >= NMIN_EV) && uniqueN(rp$year) >= 3) { vc <- if (uniqueN(rp$fips) >= 10) ~fips else "hetero"
      m <- tryCatch(feols(lp ~ i(yf, H, ref = REF) + rs:yf + rs:H:yf | uid + yf, rp, weights = ~w, vcov = vc), error = function(e) NULL)
      if (!is.null(m)) { ct <- as.data.table(coeftable(m), keep.rownames = "term")[grepl("^yf::\\d+:H$", term)]; res[[length(res) + 1]] <- data.table(pt = b$pt, outcome = "repeat_index", smp = sm, year = as.integer(sub("yf::(\\d+):H", "\\1", ct$term)), diff = ct$Estimate, se_diff = ct$`Std. Error`, n = nrow(rp), n_units = uniqueN(rp$uid)) } }
    # hedonic
    n_by <- zz[, .N, by = H]; if ("hedonic" %in% IDX && all(n_by$N >= NMIN_EV) && uniqueN(zz$year) >= 3) { fm <- as.formula(paste("lp ~ yf + i(yf, H) + rs:yf + rs:H:yf +", paste(sprintf("%s:yf", XV), collapse = " + ")))
      m <- tryCatch(feols(fm, zz, weights = ~w, cluster = ~fips), error = function(e) NULL)
      if (!is.null(m)) { ct <- as.data.table(coeftable(m), keep.rownames = "term")[grepl("^yf::\\d+:H$", term)]; ct[, year := as.integer(sub("yf::(\\d+):H", "\\1", term))]
        if (REF %in% ct$year) { e17 <- ct[year == REF, Estimate]; s17 <- ct[year == REF, `Std. Error`]; res[[length(res) + 1]] <- data.table(pt = b$pt, outcome = "hedonic_index", smp = sm, year = ct$year, level = ct$Estimate, se_level = ct$`Std. Error`, diff = ct$Estimate - e17, se_diff = sqrt(ct$`Std. Error`^2 + s17^2), n = nrow(zz), n_units = uniqueN(zz$uid)) } } } }
  if (length(res)) rbindlist(res, fill = TRUE) else NULL }
idx <- if (MAXPTS > 0) seq_len(min(MAXPTS, nrow(bp))) else seq_len(nrow(bp))
F <- rbindlist(mclapply(idx, one, mc.cores = CORES), fill = TRUE); F[year == REF & outcome == "hedonic_index", `:=`(diff = 0, se_diff = NA_real_)]
cat(el(), "point fits:", nrow(F), "rows;", uniqueN(F$pt), "points\n")
con <- db_mem(); duckdb::duckdb_register(con, "F", F); dbExecute(con, sprintf("COPY F TO '%s' (FORMAT parquet, COMPRESSION zstd)", file.path(UD, sprintf("fits_index_%s.parquet", SRC)))); dbDisconnect(con, shutdown = TRUE)
## aggregation over points with the log_price support set, between-point HAC along the boundary
keep <- supp[outcome == "log_price" & rule == "fixed"]; Fk <- merge(F, bp[, .(pt, pair, seg_line, s_b, bx, by, w_dens, w_unif)], by = "pt")
hac_se <- function(e, w, bx, by, cut = HACC) { d <- sqrt(outer(bx, bx, "-")^2 + outer(by, by, "-")^2); K <- pmax(1 - d / cut, 0); u <- w * e / sum(w); sqrt(max(sum(u * as.vector(K %*% u)), 0)) }
AG <- Fk[is.finite(diff), { r <- list()
  for (wt in c("dens", "unif")) { w <- if (wt == "dens") w_dens else w_unif; ok <- is.finite(se_diff) & w > 0; if (sum(ok) < 3) next
    est <- sum(w[ok] * diff[ok]) / sum(w[ok]); r[[wt]] <- data.table(weighting = wt, diff = est, se_diff = hac_se(diff[ok] - est, w[ok], bx[ok], by[ok]), se_ind = sqrt(sum(w[ok]^2 * se_diff[ok]^2)) / sum(w[ok]), K = sum(ok), n_units = sum(n_units[ok])) }
  rbindlist(r) }, by = .(outcome, smp, year)]
AG[, `:=`(source = SRC, rule = "fixed", deg = 1, est = NA_real_, se = NA_real_, h_km = h)]
fwrite(AG, file.path(OUT, sprintf("p04_%s_index_aggregate.csv", SRC)))
cat("\nindex event studies vs 2017 (density weights, estimation half; HAC 30 km SE):\n")
print(dcast(AG[weighting == "dens" & smp == "est" & year != REF, .(outcome, year, v = sprintf("%.3f (%.3f)", diff, se_diff))], outcome ~ year, value.var = "v"))
cat(el(), "done\n")
