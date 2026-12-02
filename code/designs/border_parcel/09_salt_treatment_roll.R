# code/designs/border_parcel/09_salt_treatment_roll.R
# SALT-cap treatment at boundary points built from the 2017 TAX ROLL (not from sales). Runs on Bouchet after 00-03 (source corelogic):
#   Rscript code/designs/border_parcel/09_salt_treatment_roll.R corelogic       (CORES, NPTS = 1000, RWIN = 10 km)
# 1. Points: NPTS boundary points drawn at random (seed 20261104) among the points with a side sign (00, sign half). Parcels: every
#    residential parcel (pic 10/11) on the 2017 roll within RWIN km of a point (|r| < RWIN across, |s - s_b| < RWIN along the same
#    line piece), B = its 2016 bill (the t-1 bill of the outcomes). Owner-occupied = the roll's homestead flag; in counties where the
#    flag is not usable (< FLAGMIN of the 2017 roll's parcels flagged) no parcel is owner-occupied: zero treatment, reported. Parcels
#    that are not owner-occupied (rentals, second homes, corporate: property tax deducted on Schedule E) get no saving (y = 0).
# 2. Bundle: each owner-occupied parcel gets ONE 2017 ACS owner-occupier head of its PUMA (tract -> 2010 PUMA), rank-matched on the
#    property tax: the parcel's rank of B among all owner-occupied 2017-roll parcels of the PUMA in the pull -> the hhwt-weighted
#    quantile of imp_proptx among the PUMA's ACS heads. ACS heads top-coded at $10k (proptx99 == 69) form the top group (share
#    p_top of the PUMA's weight): parcels ranked above 1 - p_top are matched within the top group by implied market value
#    V = AV / f_j (f_j = the cell's median AV / assessor market value on the 2017 roll, >= 30 parcels; county fallback; else the
#    county median of 01's sale-based f_mv) to the ACS heads ranked by valueh. Bundle = incomes, filing status, dependents, ages, imputed
#    mortgage interest (09a_acs_owners17.R; the definitions of build/exposure/10 owners()).
# 3. TAXSIM 35 (usincometaxes, WebAssembly): S = the head's own state income tax under 2017 law (own state, own imp_proptx and
#    mortgage interest); then federal-only (state = 0, SALT total in proptax, mortgage interest in mortgage) on a grid of SALT totals
#    G (0-250k, 26 points) under 2017 law and 2018 law, per (head, county) since the mortgage field carries the county constant.
# 4. Calibration: one constant c per county multiplying S and mortgage interest MI, so that the share of itemisers among the county's
#    owner-occupied parcels in the pull (2017 law, own bill) equals the SOI TY2016 county share N04470 / N1 (16incyallagi.csv). The
#    itemisation rule is c (S + MI) + B > SD (2017 standard deduction by filing status, + 65+ additions), so the share is monotone
#    in c and the root is the weighted quantile of the parcels' thresholds (SD - B) / (S + MI); c in [0, CMAX], hits reported.
# 5. Saving s_L = T_L(c S) - T_L(c S + B) (linear interpolation on G), y = log((B - s_2018) / (B - s_2017)); s_L / B kept.
# 6. Per sampled point: local linear RD at the line (product triangular kernel in r and s, h = 03's h_B for eff_rate, high side =
#    the point's hi_state from the sign half), on all parcels: T_b = jump in y, and the jumps in s_2017/B, s_2018/B (HC1 SEs per
#    side); also y on owner-occupied parcels only and y on the estimation half. Floors: 30 parcels per side.
# Outputs: output/designs/border_parcel/p09_<src>_salt_treatment_points.csv, p09_<src>_salt_treatment_hist.png,
#   p09_<src>_calibration.csv (c per county), p09_<src>_coverage_by_state.csv; src_dir/salt_parcels17_<src>.parquet.
source("code/R/paths.R"); source("code/designs/border_parcel/bp_common.R")
suppressPackageStartupMessages({library(data.table); library(DBI); library(usincometaxes); library(parallel); library(ggplot2)}); options(width = 220)
SRC <- commandArgs(TRUE)[1]; if (is.na(SRC)) SRC <- "corelogic"; OUT <- out_dir("designs/border_parcel"); UD <- src_dir(SRC); PULL <- file.path(UD, "pull"); CK <- MI / 1000
CORES <- as.integer(Sys.getenv("CORES", "4")); NPTS <- as.integer(Sys.getenv("NPTS", "1000")); RWIN <- as.numeric(Sys.getenv("RWIN", "10")); FLAGMIN <- 0.05; CMAX <- 20; NMIN <- 30
G <- c(0, 500, 1000, 1500, 2000, 3000, 4000, 5000, 6000, 7000, 8000, 9000, 10000, 11000, 12000, 14000, 16000, 20000, 25000, 30000, 40000, 60000, 100000, 150000, 250000, 500000)
t0 <- Sys.time(); el <- function() sprintf("[%.1f min]", as.numeric(difftime(Sys.time(), t0, units = "mins"))); set.seed(20261104)
con <- db_lap(); q <- function(s) dq(s, con); x <- function(s) invisible(dbExecute(con, s))
## 1. points and parcels ------------------------------------------------------------------------------------------------------------
h <- as.numeric(Sys.getenv("H", "NA")); if (!is.finite(h)) { h <- fread(file.path(OUT, sprintf("p03_%s_bandwidths.csv", SRC)))[outcome == "eff_rate", h_B_km]; if (!length(h)) stop("no eff_rate h_B in p03") }   # H = km overrides (tests)
TAG <- Sys.getenv("TAG", ""); SRCO <- paste0(SRC, TAG)   # TAG marks test outputs (e.g. _test20)
bp <- q(sprintf("SELECT g.pt, g.pair, g.seg_line, g.arc_km s_b, s.hi_state, s.D_b, w.w_dens FROM '%s' g JOIN '%s' s USING (pt) JOIN '%s' w USING (pt) WHERE s.hi_state IS NOT NULL",
  file.path(GEO, "points.parquet"), file.path(GEO, sprintf("points_sign%s.parquet", sub("^[^_]*", "", SRC))), file.path(UD, sprintf("points_%s.parquet", SRC))))
cat(el(), "points with a sign:", nrow(bp), "| h_B(eff_rate) =", round(h, 2), "km\n")
bp <- bp[sort(sample(.N, min(NPTS, .N)))]; duckdb::duckdb_register(con, "spt", bp)
x(sprintf("CREATE TABLE pp AS SELECT p.pt, k.uid, k.st, k.fips, k.half, k.d_mi * %g r_abs, k.s_km - p.s_b ds FROM '%s' k JOIN spt p ON k.pair = p.pair AND k.seg_line = p.seg_line AND abs(k.s_km - p.s_b) < %g AND k.d_mi * %g < %g", CK, points_file(SRC), RWIN, CK, RWIN))
x("CREATE TABLE su AS SELECT DISTINCT uid FROM pp")
## roll 2017 (owner flag, AV, cell, tract) x roll 2016 bill, all residential parcels of the pull (the PUMA-wide ranks and the calibration need them)
x(sprintf("CREATE TABLE r AS SELECT a.clip::VARCHAR uid, left(a.cell, 5) fips, a.st, a.cell, a.tract, a.hs, a.av, a.mv, b.bill B FROM '%s/roll_2017.parquet' a LEFT JOIN '%s/roll_2016.parquet' b USING (clip) WHERE a.pic IN (10, 11)", PULL, PULL))
fl <- q("SELECT fips, avg(hs::INT) sh_hs, count(*) n FROM r GROUP BY fips"); fl[, usable := sh_hs >= FLAGMIN]; duckdb::duckdb_register(con, "fl", fl[, .(fips, usable)])
# assessment fraction f_j: cell x 2017 from the roll's market values, county fallback, then the county median of 01's sale-based f_mv (2017 events)
x("CREATE TABLE fc AS SELECT cell, median(av / mv) f FROM r WHERE av > 0 AND mv > 0 AND av / mv BETWEEN 0.005 AND 1.5 GROUP BY cell HAVING count(*) >= 30")
x("CREATE TABLE fk AS SELECT fips, median(av / mv) f FROM r WHERE av > 0 AND mv > 0 AND av / mv BETWEEN 0.005 AND 1.5 GROUP BY fips HAVING count(*) >= 30")
x(sprintf("CREATE TABLE fe AS SELECT u.fips, median(e.f_mv) f FROM '%s' e JOIN '%s' u USING (uid) WHERE e.\"year\" = 2017 AND e.f_mv > 0 GROUP BY u.fips", events_file(SRC), units_file(SRC)))
xw <- fread(file.path(DATA, "external/puma_rel/2010_Census_Tract_to_2010_PUMA.txt"), colClasses = "character")[, .(tract = paste0(STATEFP, COUNTYFP, TRACTCE), puma5 = paste0(STATEFP, PUMA5CE))]
duckdb::duckdb_register(con, "xw", xw)
acs <- q(sprintf("SELECT * FROM '%s'", file.path(DATA, "built/exposure/acs_owner_heads2017.parquet"))); acs[, top := proptx99 %in% 69L]
ptop <- acs[, .(p_top = sum(hhwt * top) / sum(hhwt)), by = puma5]; duckdb::duckdb_register(con, "ptop", ptop)
x("CREATE TABLE oo AS SELECT r.*, xw.puma5, coalesce(fc.f, fk.f, fe.f) f, r.av / coalesce(fc.f, fk.f, fe.f) V FROM r JOIN fl USING (fips) LEFT JOIN xw USING (tract)
     LEFT JOIN fc USING (cell) LEFT JOIN fk USING (fips) LEFT JOIN fe USING (fips) WHERE r.hs AND fl.usable AND r.B > 0")
x("CREATE TABLE oor AS SELECT *, (rank() OVER (PARTITION BY puma5 ORDER BY B) - 0.5) / count(*) OVER (PARTITION BY puma5) u_b FROM oo WHERE puma5 IS NOT NULL")
x("CREATE TABLE oom AS SELECT o.*, coalesce(t.p_top, 0) p_top, u_b > 1 - coalesce(t.p_top, 0) AND V IS NOT NULL AS topg FROM oor o LEFT JOIN ptop t USING (puma5)")
x("CREATE TABLE oof AS SELECT *, CASE WHEN topg THEN (rank() OVER (PARTITION BY puma5, topg ORDER BY V) - 0.5) / count(*) OVER (PARTITION BY puma5, topg) ELSE least(u_b / greatest(1 - p_top, 1e-9), 1) END u FROM oom")
cov <- q("SELECT r.st, count(*) parcels, avg(r.hs::INT) sh_flag, avg(fl.usable::INT) sh_flag_usable_county, avg((r.hs AND fl.usable)::INT) sh_owner_occ, avg((r.B > 0)::INT) sh_bill16,
           avg((r.hs AND fl.usable AND r.B > 0 AND xw.puma5 IS NOT NULL)::INT) sh_oo_matched_puma FROM r JOIN fl USING (fips) LEFT JOIN xw USING (tract) GROUP BY r.st ORDER BY r.st")
cat(el(), "2017 roll residential parcels:", sum(cov$parcels), "| owner-occupied (usable flag, bill, PUMA):", round(sum(cov$parcels * cov$sh_oo_matched_puma)), "| counties with unusable flag:", sum(!fl$usable), "of", nrow(fl), "\n")
## 2. rank match to the ACS heads ---------------------------------------------------------------------------------------------------------
oo <- q("SELECT uid, fips, st, puma5, B, V, topg, u FROM oof"); oo[, grp := as.integer(topg)]
a <- acs[, .(puma5, serial, grp = as.integer(top), key = fifelse(top, as.numeric(valueh), as.numeric(imp_proptx)), hhwt)]
setorder(a, puma5, grp, key); a[, cw := cumsum(hhwt) / sum(hhwt), by = .(puma5, grp)]; a[, cw := fifelse(cw >= 1 - 1e-12, 1 + 1e-9, cw)]
a2 <- a[, .(puma5, grp, cw, serial)]; setkey(a2, puma5, grp, cw)
m <- a2[oo[, .(uid, puma5, grp, cw = u)], on = .(puma5, grp, cw), roll = -Inf][, .(uid, serial)]
oo <- merge(oo, m, by = "uid"); cat(el(), "owner-occupied parcels:", nrow(oo), "| matched to an ACS head:", sum(!is.na(oo$serial)), "| in the top group:", sum(oo$topg, na.rm = TRUE), "\n")
oo <- oo[!is.na(serial)]
## 3a. own-state TAXSIM (2017 law) for the matched heads ---------------------------------------------------------------------------------------
tx_cols <- c("taxsimid", "year", "state", "mstat", "page", "sage", "depx", "age1", "age2", "age3", "pwages", "swages", "otherprop", "proptax", "mortgage")
run_tx <- function(df, chunk = 50000L) { ix <- split(seq_len(nrow(df)), ceiling(seq_len(nrow(df)) / chunk))
  rbindlist(mclapply(ix, function(i) { r <- as.data.table(taxsim_calculate_taxes(as.data.frame(df[i, ..tx_cols]), return_all_information = FALSE)); r[, .(taxsimid, fiitax, siitax)] }, mc.cores = CORES)) }
hh <- acs[serial %in% unique(oo$serial)]
d <- hh[, .(serial, taxsimid = .I, year = 2017L, state = ab, mstat, page, sage, depx, age1, age2, age3, pwages, swages, otherprop, proptax = imp_proptx, mortgage)]
rs <- run_tx(d); hh <- merge(hh, merge(d[, .(taxsimid, serial)], rs, by = "taxsimid")[, .(serial, S = pmax(0, siitax))], by = "serial")
hh[, SD := fcase(mstat == "married, jointly", 12700 + 1250 * ((page >= 65) + (sage >= 65)), mstat == "head of household", 9350 + 1550 * (page >= 65), default = 6350 + 1550 * (page >= 65))]
cat(el(), "own-state TAXSIM for", nrow(hh), "heads | median S", median(hh$S), "| median MI", median(hh$mortgage), "\n")
## 4. calibration per county -----------------------------------------------------------------------------------------------------------------
soi <- fread(file.path(DATA, "SOI/county_returns_w_agi/16incyallagi.csv"), select = c("STATEFIPS", "COUNTYFIPS", "N1", "N04470"))[COUNTYFIPS > 0]
soi <- soi[, .(N1 = sum(N1), N04470 = sum(N04470)), by = .(fips = sprintf("%02d%03d", STATEFIPS, COUNTYFIPS))][, target := N04470 / N1]
oo <- merge(oo, hh[, .(serial, S, MI = mortgage, SD)], by = "serial")
oo[, `:=`(always = B > SD, sm = S + MI)][, thr := fifelse(sm > 0, (SD - B) / sm, Inf)]
solve_c <- function(thr, always, target) { n <- length(thr); base <- mean(always); if (target <= base) return(list(c = 0, hit = "low"))
  t <- sort(thr[!always & is.finite(thr)]); need <- ceiling((target - base) * n - 1e-9); if (need > length(t)) return(list(c = CMAX, hit = "high"))
  cc <- max(t[need], 0); if (cc > CMAX) list(c = CMAX, hit = "high") else list(c = cc, hit = "") }
cal <- oo[, { s <- solve_c(thr, always, soi$target[match(.BY$fips, soi$fips)][1]); .(n_oo = .N, target = soi$target[match(.BY$fips, soi$fips)][1], sh_always = mean(always), c = s$c, hit = s$hit) }, by = fips]
cal[is.na(target), `:=`(c = 1, hit = "no SOI")]
oo <- merge(oo, cal[, .(fips, c)], by = "fips"); oo[, item17 := always | (sm > 0 & c >= thr)]
cal <- merge(cal, oo[, .(sh_item_fit = mean(item17)), by = fips], by = "fips"); cal[, source := SRC]
fwrite(cal, file.path(OUT, sprintf("p09_%s_calibration.csv", SRCO)))
cat(el(), "calibration: counties", nrow(cal), "| c p10/p25/p50/p75/p90:", round(quantile(cal$c, c(.1, .25, .5, .75, .9)), 3), "| hits low/high/noSOI:", sum(cal$hit == "low"), sum(cal$hit == "high"), sum(cal$hit == "no SOI"), "\n")
## 3b + 5. federal grid per (head, county) for the sampled parcels; savings ----------------------------------------------------------------------
x("CREATE TABLE sp AS SELECT r.uid, r.fips, r.st, r.hs, r.B, fl.usable FROM r JOIN su USING (uid) JOIN fl USING (fips)")
sp <- q("SELECT * FROM sp"); sp <- merge(sp, oo[, .(uid, serial, S, MI, c)], by = "uid", all.x = TRUE)
sp[, oo := !is.na(serial)]; cat(el(), "sampled parcels:", nrow(sp), "| with 2016 bill:", sum(sp$B > 0, na.rm = TRUE), "| owner-occupied with a bundle:", sum(sp$oo), "\n")
hc <- unique(sp[oo == TRUE, .(serial, c)]); hc <- merge(hc, hh[, .(serial, mstat, page, sage, depx, age1, age2, age3, pwages, swages, otherprop, MI = mortgage)], by = "serial"); hc[, hcid := .I]
gr <- hc[rep(seq_len(.N), each = length(G))][, g := rep(G, times = nrow(hc))][, `:=`(state = 0L, proptax = g, mortgage = c * MI, taxsimid = .I)]
cat(el(), "grid:", nrow(hc), "(head, county) pairs x", length(G), "=", nrow(gr), "rows per law\n")
gr[, year := 2017L]; r17 <- run_tx(gr); gr[, year := 2018L]; r18 <- run_tx(gr); cat(el(), "TAXSIM grid done\n")
gr <- merge(gr[, .(taxsimid, hcid, g)], r17[, .(taxsimid, t17 = fiitax)], by = "taxsimid"); gr <- merge(gr, r18[, .(taxsimid, t18 = fiitax)], by = "taxsimid"); setorder(gr, hcid, g)
sp <- merge(sp, hc[, .(serial, c, hcid)], by = c("serial", "c"), all.x = TRUE)
nG <- length(G); stopifnot(nrow(gr) == nrow(hc) * nG, all(gr$hcid == rep(seq_len(nrow(hc)), each = nG)))
ip <- function(id, v, col) { tv <- gr[[col]]; v <- pmin(pmax(v, 0), max(G)); j <- pmin(findInterval(v, G), nG - 1L); base <- (id - 1L) * nG
  lo <- tv[base + j]; hi <- tv[base + j + 1L]; lo + (hi - lo) * (v - G[j]) / (G[j + 1L] - G[j]) }   # linear interpolation on the common grid G
so <- sp[oo == TRUE]; g0 <- so$c * so$S; g1 <- g0 + so$B
so[, `:=`(s17 = pmax(0, ip(hcid, g0, "t17") - ip(hcid, g1, "t17")), s18 = pmax(0, ip(hcid, g0, "t18") - ip(hcid, g1, "t18")))]
sp <- merge(sp[, -c("hcid")], so[, .(uid, s17, s18)], by = "uid", all.x = TRUE); sp[is.na(s17), `:=`(s17 = 0, s18 = 0)]
sp <- sp[B > 0]; sp[, `:=`(y = log((B - s18) / (B - s17)), s17B = s17 / B, s18B = s18 / B)]
cat(el(), "savings: owner-occupied mean s17/B", round(mean(sp[oo == TRUE, s17B]), 4), "| s18/B", round(mean(sp[oo == TRUE, s18B]), 4), "| mean y (all parcels)", round(mean(sp$y), 4), "\n")
cov <- merge(cov, sp[, .(sampled_parcels = .N, sh_sampled_oo = mean(oo), mean_s17B_oo = mean(s17B[oo]), mean_s18B_oo = mean(s18B[oo]), mean_y = mean(y)), by = st], by = "st", all = TRUE); cov[, source := SRC]
fwrite(cov, file.path(OUT, sprintf("p09_%s_coverage_by_state.csv", SRCO)))
wq <- function(d, f) { duckdb::duckdb_register(con, "tmpw", d); x(sprintf("COPY tmpw TO '%s' (FORMAT parquet, COMPRESSION zstd)", f)); duckdb::duckdb_unregister(con, "tmpw") }
wq(sp, file.path(UD, sprintf("salt_parcels17_%s.parquet", SRCO)))
## 6. RD per point ---------------------------------------------------------------------------------------------------------------------------
pp <- q("SELECT * FROM pp"); pp <- merge(pp, sp[, .(uid, oo, y, s17B, s18B)], by = "uid"); pp <- merge(pp, bp[, .(pt, hi_state)], by = "pt")
pp[, H := st == hi_state][, w := tri(r_abs, h) * tri(ds, h)]; pp <- pp[w > 0]
ll <- function(r, yv, w) { if (length(yv) < NMIN || sum(w > 0) < NMIN) return(c(NA_real_, NA_real_)); X <- cbind(1, r); A <- crossprod(X * w, X); Ai <- tryCatch(solve(A), error = function(e) NULL); if (is.null(Ai)) return(c(NA_real_, NA_real_))
  b <- Ai %*% crossprod(X * w, yv); e <- as.vector(yv - X %*% b); n <- length(yv); V <- Ai %*% crossprod(X * (w * e)) %*% Ai * n / (n - 2); c(b[1], sqrt(V[1, 1])) }
jump <- function(r, H, yv, w) { a <- ll(r[H], yv[H], w[H]); b <- ll(r[!H], yv[!H], w[!H]); c(a[1] - b[1], sqrt(a[2]^2 + b[2]^2)) }
R <- pp[, { j <- jump(r_abs, H, y, w); j17 <- jump(r_abs, H, s17B, w); j18 <- jump(r_abs, H, s18B, w); jo <- jump(r_abs[oo], H[oo], y[oo], w[oo]); je <- jump(r_abs[half == 1], H[half == 1], y[half == 1], w[half == 1])
  .(n_lo = sum(!H), n_hi = sum(H), n_oo_lo = sum(!H & oo), n_oo_hi = sum(H & oo), sh_oo_lo = mean(oo[!H]), sh_oo_hi = mean(oo[H]), T_b = j[1], se = j[2], jump_s17B = j17[1], se_s17B = j17[2], jump_s18B = j18[1], se_s18B = j18[2],
    T_b_oo = jo[1], se_oo = jo[2], T_b_est = je[1], se_est = je[2], mean_y_lo = mean(y[!H]), mean_y_hi = mean(y[H])) }, by = pt]
R <- merge(bp[, .(pt, pair, hi_state, D_b, w_dens)], R, by = "pt", all.x = TRUE); R[, `:=`(source = SRC, h_km = h)]
fwrite(R, file.path(OUT, sprintf("p09_%s_salt_treatment_points.csv", SRCO)))
ok <- R[is.finite(T_b)]; qq <- function(v) round(quantile(v, c(.1, .25, .5, .75, .9), na.rm = TRUE), 4)
cat(el(), "points with T_b:", nrow(ok), "of", nrow(R), "\n T_b p10/25/50/75/90:", qq(ok$T_b), "| mean", round(mean(ok$T_b), 4), "| w_dens mean", round(weighted.mean(ok$T_b, ok$w_dens), 4), "| share > 0:", round(mean(ok$T_b > 0), 3),
    "| share |T_b| > 2 se:", round(mean(abs(ok$T_b) > 2 * ok$se), 3), "\n jump s17/B:", qq(ok$jump_s17B), "\n jump s18/B:", qq(ok$jump_s18B), "\n T_b owner-occupied only:", qq(ok$T_b_oo), "\n T_b estimation half:", qq(ok$T_b_est), "\n")
g <- ggplot(ok, aes(T_b)) + geom_histogram(bins = 60, fill = "#b2182b") + geom_vline(xintercept = 0, colour = "grey40") + theme_ptax(9) + coord_cartesian(xlim = quantile(ok$T_b, c(.01, .99))) +
  labs(x = "T_b: jump at the line in log((B - s_2018) / (B - s_2017)), high-rate minus low-rate side", y = "boundary points",
       title = sprintf("SALT-cap treatment at %d random boundary points, from the 2017 tax roll (%s)", nrow(ok), SRC),
       subtitle = sprintf("owner-occupied parcels: one rank-matched ACS 2017 head, county-calibrated to SOI 2016 itemiser shares; others zero; h = %.1f km", h))
ggsave(file.path(OUT, sprintf("p09_%s_salt_treatment_hist.png", SRCO)), g, width = 7.5, height = 4.5, dpi = 150)
cat(el(), "done\n")
