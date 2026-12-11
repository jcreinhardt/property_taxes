# Post-itemisation state income tax rates by ZIP x TY 2011-2022 from TAXSIM on synthetic returns built from the SOI ZIP data
# (user, 2026-12-10: ZIP-level rates with the county procedure). Everything as in code/build/soi/22_county_taxsim_rates.R (see there
# and 17), per ZIP-year instead of county-year, on the ZIP bins of 24 and the dPlN points of 25:
#   - synthetic returns: 15 AGI points per bin; joint share, dependants, elderly share (2015+) and income shares of AGI interpolated
#     linearly in AGI between the ZIP's bin means, constant beyond the first and last;
#   - dependants per return: recorded 2011-2018; 2019-2022 = (individuals - returns - joint) / returns + h, h the gap in the ZIP's
#     2018 bins (the state's 2018 bins pooled for ZIPs absent in 2018);
#   - TAXSIM (usincometaxes), one state x year per chunk, in calls of at most 150k distinct inputs (V8 heap); state tax floored at 0; class ATR and AGI-weighted federal MTR;
#   - ZIP: atr = sum_b AGI_b ATR_b / sum_b AGI_b; offset = sum_b MTR_b x deducted state and local income tax_b / sum_b AGI_b
#     (2018+ x min(1, limited SALT / SALT claimed)); tau = max(atr - offset, 0); the no-ages variants as in 17.
#   Negative shares of wages, interest, dividends, pensions, unemployment or Social Security (negative published amounts, e.g. OR
#   2011 interest) are floored at 0 (count in the log); capital gains keep their sign.
#   ZIP-file caveats (validation/soi/03): counts rounded to tens; items with fewer than 20 returns in the whole ZIP are dropped by SOI
#   (unmarked zeros, kept as zeros); the 'other' ZIPs (99999) are not rated.
# Inputs: data/built/soi/zip_bins.csv.gz (24), zip_dpln_points/points_{year}.csv.gz (25), soi_taxsim_rates.csv (17) and
#   county_taxsim_rates.csv (22) for the checks.
# Outputs: data/built/soi/zip_taxsim_rates.csv.gz (year, statefips, state, zip, atr, offset, tau, *_noage, returns, agi, bins,
#   stars_unreliable), zip_taxsim_bins.csv.gz (bin level); per-chunk results in data/built/soi/zip_taxsim_chunks/ (kept with RESUME=1);
#   checks in output/build/soi/26_zip_taxsim_rates.txt. TEST=1: three states, two years. NCORE (default 9).
suppressPackageStartupMessages({library(data.table); library(parallel)})
source("code/R/paths.R"); B <- file.path(DATA, "built/soi"); OUT <- out_dir("build/soi"); K <- 15L
NCORE <- as.integer(Sys.getenv("NCORE", "9")); TEST <- nzchar(Sys.getenv("TEST"))
CH <- file.path(B, if (TEST) "zip_taxsim_chunks_TEST" else "zip_taxsim_chunks"); PD <- file.path(B, if (TEST) "zip_dpln_points_TEST" else "zip_dpln_points")
if (!nzchar(Sys.getenv("RESUME"))) unlink(CH, recursive = TRUE)
dir.create(CH, showWarnings = FALSE)
COMP <- c("wages", "interest", "dividends", "capgain", "pens", "unemp", "ss")
rdgz <- function(f, ...) if (grepl("\\.gz$", f) && !requireNamespace("R.utils", quietly = TRUE)) fread(cmd = paste("gzip -dc", shQuote(f)), ...) else fread(f, ...)   # SOM has no R.utils
d <- rdgz(file.path(B, "zip_bins.csv.gz"))
if (nzchar(Sys.getenv("YEARS"))) d <- d[year %in% as.integer(strsplit(Sys.getenv("YEARS"), ",")[[1]])]   # YEARS=2017,2018 for a subset
if (TEST) d <- d[state %in% c("NY", "WY", "TX") & year %in% c(2017, 2018)]
rdP <- function(y) rdgz(file.path(PD, sprintf("points_%d.csv.gz", y)), select = c("year", "statefips", "zip", "bin", "k", "agi"))
pm <- rbindlist(lapply(sort(unique(d$year)), function(y) rdP(y)[, .(m_pts = mean(agi)), by = .(year, statefips, zip, bin)]))
for (v in paste0("c_", COMP)) set(d, j = v, value = fcoalesce(d[[v]], 0))
for (v in c("sit", "salestax", "retax", "pptax", "salt_lim", "dep_obs", "e_old", "s_joint", "r_n2")) if (!v %in% names(d)) d[, (v) := NA_real_]
d <- merge(d, pm, by = c("year", "statefips", "zip", "bin"))
d[, `:=`(m = fifelse(mean_ok == 1L, 1e3 * agi / returns, m_pts), agi_w = fifelse(mean_ok == 1L, agi, returns * m_pts / 1e3))]
NEG <- c("wages", "interest", "dividends", "pens", "unemp", "ss")   # negative published amounts (e.g. OR 2011 interest): floored at 0, counted
nneg <- sapply(paste0("c_", NEG), function(v) d[get(v) < 0, .N]); d[, (paste0("c_", NEG)) := lapply(.SD, function(v) pmax(v, 0)), .SDcols = paste0("c_", NEG)]
cat("Bins with a negative share floored at 0:", paste(sprintf("%s %d", NEG, nneg), collapse = ", "), "\n")
d[, c_other := 1 - rowSums(.SD), .SDcols = paste0("c_", COMP)]
d[, `:=`(s_joint = fcoalesce(s_joint, 0), e_old = fifelse(year >= 2015, fcoalesce(e_old, 0), 0))]

# ---- dependants per return -----------------------------------------------------------------------------------------------------
ip1 <- function(x, y, xo) { ok <- !is.na(x) & !is.na(y); x <- x[ok]; y <- y[ok]
  if (!length(x)) return(rep(NA_real_, length(xo))); if (length(unique(x)) == 1L) return(rep(mean(y), length(xo))); approx(x, y, xout = xo, rule = 2, ties = mean)$y }
d[, base_ind := r_n2 - 1 - s_joint]
h18 <- d[year == 2018 & mean_ok == 1L, .(statefips, zip, m, h = dep_obs - base_ind, returns, bin)]
h18s <- h18[, .(m = sum(m * returns) / sum(returns), h = sum(h * returns, na.rm = TRUE) / sum(returns[!is.na(h)])), by = .(statefips, bin)]
d[, dep := dep_obs]
setkey(h18, statefips, zip); setkey(h18s, statefips)
d[year >= 2019, dep := { z <- h18[.(.BY$statefips, .BY$zip), nomatch = NULL]
  if (nrow(z) == 0L) z <- h18s[.(.BY$statefips), nomatch = NULL]
  base_ind + ip1(z$m, z$h, m) }, by = .(year, statefips, zip)]
d[, dep := pmax(fcoalesce(dep, 0), 0)]

# ---- one state x year: points, records, TAXSIM, bin rates ---------------------------------------------------------------------------
SH <- c("s_joint", "dep", "e_old", paste0("c_", c(COMP, "other")))
run_chunk <- function(dd, pp, file) {
  suppressPackageStartupMessages({library(data.table); library(usincometaxes)})
  OLD <- 67L; YOUNG <- 40L; KID <- 10L
  nodes <- dd[mean_ok == 1L]
  setkey(nodes, zip); setkey(dd, zip)
  Q <- pp[, { z <- nodes[.(.BY$zip), nomatch = NULL]; if (nrow(z) == 0L) z <- dd[.(.BY$zip), nomatch = NULL]
    c(list(bin = bin, k = k, a = agi), lapply(setNames(SH, SH), function(v) ip1(z$m, z[[v]], agi))) }, by = .(year, statefips, zip)]
  Q[, `:=`(s_joint = pmin(pmax(s_joint, 0), 1), e_old = pmin(pmax(e_old, 0), 1))]
  Q[, pid := .I]
  R <- rbind(Q[, .(pid, joint = 1L, w_s = s_joint)], Q[, .(pid, joint = 0L, w_s = 1 - s_joint)])
  R <- merge(R, Q[, .(pid, d0 = pmin(floor(dep), 9), w1 = fifelse(dep >= 9, 0, dep - floor(dep)))], by = "pid")
  R <- rbind(R[, .(pid, joint, w_s, depx = d0, w_d = 1 - w1)], R[, .(pid, joint, w_s, depx = d0 + 1, w_d = w1)])
  R <- merge(R, Q[, .(pid, e_old)], by = "pid")
  R <- rbind(R[, .(pid, joint, w_s, depx, w_d, old = 0L, w_a = 1 - e_old)], R[, .(pid, joint, w_s, depx, w_d, old = 1L, w_a = e_old)])
  R <- R[w_s > 0 & w_d > 0 & (w_a > 0 | old == 0L)]
  R <- merge(R, Q[, c("pid", "year", "statefips", "zip", "bin", "k", "a", paste0("c_", c(COMP, "other"))), with = FALSE], by = "pid")
  R[, `:=`(state = dd$state[1], mstat = fifelse(joint == 1L, "married, jointly", fifelse(depx > 0, "head of household", "single")),
           page = fifelse(old == 1L, OLD, YOUNG), sage = fifelse(joint == 1L, fifelse(old == 1L, OLD, YOUNG), 0L), depx = as.integer(depx),
           pwages = round(a * c_wages), intrec = round(a * c_interest), dividends = round(a * c_dividends), ltcg = round(a * c_capgain),
           pensions = round(a * c_pens), pui = round(a * c_unemp), otherprop = round(a * c_other))]
  R[, `:=`(age1 = fifelse(depx >= 1, KID, 0L), age2 = fifelse(depx >= 2, KID, 0L), age3 = fifelse(depx >= 3, KID, 0L))]
  if (R[, any(pwages < 0 | intrec < 0 | dividends < 0 | pensions < 0 | pui < 0)]) stop("negative wages, interest, dividends, pensions or unemployment")
  IN <- c("year", "state", "mstat", "page", "sage", "depx", "age1", "age2", "age3", "pwages", "intrec", "dividends", "ltcg", "pensions", "pui", "otherprop")
  U <- unique(R[, ..IN])[, taxsimid := .I]
  # batches of 150k distinct inputs per call (one state per call): a whole large state x year exhausts the V8 heap (~1.4 GB)
  res <- rbindlist(lapply(split(U, ceiling(seq_len(nrow(U)) / 1.5e5)), function(u)
    as.data.table(taxsim_calculate_taxes(as.data.frame(u), return_all_information = FALSE))[, .(taxsimid, siitax, fiitax, frate)]))
  U <- merge(U, res, by = "taxsimid")
  R <- merge(R, U[, c(IN, "siitax", "frate"), with = FALSE], by = IN, all.x = TRUE); stopifnot(R[, !anyNA(siitax)])
  R[, sit_t := pmax(siitax, 0)]
  R[, `:=`(w = w_s * w_d * w_a / K, w0 = fifelse(old == 0L, w_s * w_d / K, 0))]
  cls <- R[, .(atr_b = 100 * sum(w * sit_t) / sum(w * a), mtr_b = sum(w * a * frate) / sum(w * a),
               atr0_b = 100 * sum(w0 * sit_t) / sum(w0 * a), mtr0_b = sum(w0 * a * frate) / sum(w0 * a), wsum = sum(w), w0sum = sum(w0)), by = .(year, statefips, zip, bin)]
  # rates are ratios of weighted sums; bins whose weights do not add to 1 (records lost) are kept and counted (wsum in the chunk file)
  fwrite(cls, file)
  c(records = nrow(R), inputs = nrow(U), bad_bins = cls[, sum(abs(wsum - 1) > 1e-9 | abs(w0sum - 1) > 1e-9)])
}

chunks <- unique(d[, .(state, year)])
todo <- chunks[!file.exists(file.path(CH, sprintf("%s_%d.csv", state, year)))]
cat(sprintf("Chunks (state x year): %d, to run: %d\n", nrow(chunks), nrow(todo)))
t0 <- Sys.time(); NREC <- c(0, 0)
if (nrow(todo)) {
  cl <- makeCluster(NCORE)
  clusterExport(cl, c("ip1", "SH", "COMP", "K", "run_chunk"))
  for (y in sort(unique(todo$year))) {
    ty <- Sys.time(); P <- rdP(y); tdy <- todo[year == y]; tdy <- tdy[order(-d[year == y, .N, by = state][tdy, on = "state"]$N)]
    jobs <- lapply(seq_len(nrow(tdy)), function(i) { s <- tdy$state[i]; dd <- d[state == s & year == y]
      list(dd = dd, pp = P[unique(dd[, .(year, statefips, zip)]), on = c("year", "statefips", "zip"), nomatch = 0], file = file.path(CH, sprintf("%s_%d.csv", s, y))) })
    rm(P)
    st <- parLapplyLB(cl, jobs, function(j) tryCatch(run_chunk(j$dd, j$pp, j$file), error = function(e) conditionMessage(e)))
    bad <- which(!sapply(st, is.numeric)); if (length(bad)) { print(tdy[bad]); print(st[bad]); stopCluster(cl); stop("chunks failed") }
    NREC <- NREC + c(sum(sapply(st, `[`, 1)), sum(sapply(st, `[`, 2)))
    cat(sprintf("%d: %d chunks, %.1f min\n", y, nrow(tdy), as.numeric(difftime(Sys.time(), ty, units = "mins")))); rm(jobs); gc(verbose = FALSE)
  }
  stopCluster(cl)
  cat(sprintf("TAXSIM: %s records, %s distinct inputs, %.1f min on %d workers\n", format(NREC[1], big.mark = ","), format(NREC[2], big.mark = ","),
              as.numeric(difftime(Sys.time(), t0, units = "mins")), NCORE))
}
cls <- rbindlist(lapply(file.path(CH, sprintf("%s_%d.csv", chunks$state, chunks$year)), fread), fill = TRUE)
cat(sprintf("Bins whose TAXSIM weights do not add to 1 (records lost; kept, rates are ratios): %d of %d\n", cls[!is.na(wsum), sum(abs(wsum - 1) > 1e-9 | abs(w0sum - 1) > 1e-9)], nrow(cls)))

# ---- bin and ZIP rates ---------------------------------------------------------------------------------------------------------
cls <- merge(d[, .(year, statefips, state, zip, stars_unreliable, bin, members, lo, hi, returns, agi, agi_w, mean_ok, sit, salestax, retax, pptax, salt_lim)],
             cls, by = c("year", "statefips", "zip", "bin"))
cls[, sit := fcoalesce(sit, 0)]
cls[, sit_ded := fifelse(year >= 2018, sit * pmin(1, fcoalesce(salt_lim, 0) / pmax(sit + fcoalesce(salestax, 0) + fcoalesce(retax, 0) + fcoalesce(pptax, 0), 1)), sit)]
fwrite(cls, file.path(B, if (TEST) "zip_taxsim_bins_TEST.csv.gz" else "zip_taxsim_bins.csv.gz"))
S <- cls[, .(atr = sum(agi_w * atr_b) / sum(agi_w), offset = 100 * sum(mtr_b / 100 * sit_ded) / sum(agi_w), atr_noage = sum(agi_w * atr0_b) / sum(agi_w),
             offset_noage = 100 * sum(mtr0_b / 100 * sit_ded) / sum(agi_w), returns = sum(returns), agi = sum(agi_w), bins = .N, stars_unreliable = stars_unreliable[1]),
         by = .(year, statefips, state, zip)]
S[, `:=`(tau = pmax(atr - offset, 0), tau_noage = pmax(atr_noage - offset_noage, 0))]
setcolorder(S, c("year", "statefips", "state", "zip", "atr", "offset", "tau", "atr_noage", "offset_noage", "tau_noage", "returns", "agi", "bins", "stars_unreliable"))
setorder(S, year, statefips, zip)
fwrite(S, file.path(B, if (TEST) "zip_taxsim_rates_TEST.csv.gz" else "zip_taxsim_rates.csv.gz"))

# ---- checks ---------------------------------------------------------------------------------------------------------------------------
wm <- function(x, w) sum(x * w) / sum(w)
sink(file.path(OUT, if (TEST) "26_zip_taxsim_rates_TEST.txt" else "26_zip_taxsim_rates.txt"), split = TRUE)
cat(sprintf("ZIP-years %s (bins < 3: %d; files with unreliable stars: %d ZIP-years)\n", format(nrow(S), big.mark = ","), S[bins < 3, .N], S[stars_unreliable == 1, .N]))
cat("\n== ZIP rates by year (pp of AGI): returns-weighted mean, SD across ZIPs, mean within-state SD (returns-weighted) ==\n")
print(S[, .(zips = .N, atr = round(wm(atr, returns), 3), offset = round(wm(offset, returns), 3), tau = round(wm(tau, returns), 3), sd_tau = round(sd(tau), 3),
            within_state_sd_tau = round(.SD[, .(s = sd(tau), r = sum(returns)), by = state][!is.na(s), wm(s, r)], 3)), by = year])
cat("\n== ZIPs aggregated to states (AGI-weighted) vs the state rates of 17 (Historic Table 2) ==\n")
ST <- fread(file.path(B, "soi_taxsim_rates.csv"))
agg <- S[, .(atr_c = wm(atr, agi), offset_c = wm(offset, agi), tau_c = wm(tau, agi), agi_c = sum(agi)), by = .(st = state, year)]
cmp <- merge(agg, ST[, .(st, year, atr, offset, tau, agi)], by = c("st", "year"))
print(cmp[, .(states = .N, corr_atr = round(cor(atr_c, atr), 3), corr_tau = round(cor(tau_c, tau), 3), mean_atr_zips = round(mean(atr_c), 3), mean_atr_state = round(mean(atr), 3),
              mean_offset_zips = round(mean(offset_c), 3), mean_offset_state = round(mean(offset), 3), mean_abs_dtau = round(mean(abs(tau_c - tau)), 3),
              agi_zips_over_ht2 = round(sum(agi_c) / sum(agi), 3)), by = year])
if (2017 %in% cmp$year && 2018 %in% cmp$year) {
  cat("\nLargest differences in tau 2018 (pp):\n"); print(cmp[year == 2018][order(-abs(tau_c - tau))][1:10, .(st, atr_c = round(atr_c, 2), atr = round(atr, 2), offset_c = round(offset_c, 2), offset = round(offset, 2), tau_c = round(tau_c, 2), tau = round(tau, 2))])
  w <- dcast(S[year %in% 2017:2018], statefips + zip + state ~ year, value.var = c("tau", "returns"))[!is.na(tau_2017) & !is.na(tau_2018)]
  ws <- dcast(cmp[year %in% 2017:2018], st ~ year, value.var = c("tau_c", "tau"))
  cat(sprintf("\nChange 2017-18 in tau: ZIPs, returns-weighted mean %.3f, SD %.3f; share of the ZIP variance in the change that is within states %.3f; corr of the state aggregates' change with 17's %.3f\n",
              w[, wm(tau_2018 - tau_2017, returns_2017)], w[, sd(tau_2018 - tau_2017)],
              w[, { dlt <- tau_2018 - tau_2017; sum((dlt - ave(dlt, state))^2) / sum((dlt - mean(dlt))^2) }],
              ws[, cor(tau_c_2018 - tau_c_2017, tau_2018 - tau_2017)]))
}
cat("\n== ZIPs aggregated to their main county (AGI-weighted; HUD ZIP-county crosswalk 2020Q4, largest residential share) vs the county rates of 22 ==\n")
H <- as.data.table(readxl::read_excel(file.path(DATA, "hud_zip_to_county_crosswalk.xlsx")))[order(ZIP, -RES_RATIO, -TOT_RATIO)][, .SD[1], by = ZIP][, .(zip = as.integer(ZIP), cfips = as.integer(COUNTY))]
CT <- fread(file.path(B, "county_taxsim_rates.csv"))[, .(year, cfips = statefips * 1000L + countyfips, tau_cty = tau)]
zc <- merge(merge(S, H, by = "zip")[, .(tau_z = wm(tau, agi), agi = sum(agi), zips = .N), by = .(year, cfips)], CT, by = c("year", "cfips"))
print(zc[, .(counties = .N, corr_tau = round(cov.wt(cbind(tau_z, tau_cty), agi, cor = TRUE)$cor[1, 2], 3), mean_abs_diff = round(wm(abs(tau_z - tau_cty), agi), 3)), by = year][order(year)])
w2 <- dcast(zc[year %in% 2017:2018], cfips ~ year, value.var = c("tau_z", "tau_cty", "agi")); w2 <- w2[complete.cases(w2)]
cat(sprintf("2017-18 change in tau, county aggregates of ZIPs vs county rates: corr %.3f (AGI-weighted), %d counties\n",
            w2[, cov.wt(cbind(tau_z_2018 - tau_z_2017, tau_cty_2018 - tau_cty_2017), agi_2017, cor = TRUE)$cor[1, 2]], nrow(w2)))
sink()
