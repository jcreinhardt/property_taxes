# Parcel-level SALT-cap exposure, step 2: SOI cells, AGI-bin posteriors, cell grids, the parcel lookup, and a test run on
# the 2016 arm's-length sales. (Design: text/notes/border_parcel_rd_design.md §10; step 1 = 08_parcel_salt_draws.R.)
# For a parcel with market value V, 2016 bill B, ZIP, county, PUMA (via tract) and state:
#   1. SOI cell (TY2016): the ZIP x AGI-stub cell if uncensored (N1 >= 20 and the state-income-tax and real-estate-tax
#      items reported), else the county stub, else the state stub. Gives: returns by stub N1 (the bin prior), filing-status
#      counts MARS1 / MARS2 / MARS4, and the mean state and local income tax deducted among returns deducting it
#      (A18425 / N18425, the level the draws' state tax is rescaled to).
#   2. AGI-bin posterior P(stub | V, cell) ∝ P(stub | cell, owner) x f(V | stub): prior from the cell's N1 by stub times the
#      national owner share by stub (ACS), likelihood the national ACS owner distribution of log house value within stub
#      (30 value bins); AGI concept = TAXSIM AGI from 08. Estimated nationally, never by state.
#   3. Draws: the 2016 ACS owner heads of the parcel's PUMA in the stub (state x stub when a PUMA x stub x status cell has
#      < 10 draws), weighted by hhwt and reweighted to the cell's filing-status mix; each draw's state income tax s17
#      (TAXSIM, own state, 2017 law) rescaled by kappa = SOI cell mean / draw mean among deducting draws, so SALT = kappa s17 + B.
#   4. Federal tax at that SALT from the 08 grid (T17, T18, T18 without cap; linear interpolation per draw), the marginal
#      value of a deducted dollar dm = -dT/dSALT (central difference, +-250) under each law.
#   Exposure per parcel = draw-weighted averages: cap_usd = T18 - T18nc (the cap alone, 2018 law otherwise), tcja_usd =
#   T18 - T17, dm17, dm18, and d_eff_pp = 100 x (B / V) x (dm17 - dm18): the rise in the after-federal-tax effective rate.
# Implementation: the draw averages are precomputed per (PUMA, stub, status, kappa grid, B grid) ("cell grids"), then
# collapsed per (SOI cell, PUMA, stub) to a function of B on the B grid; a parcel is a linear interpolation in B, weighted
# over stubs by its posterior. All joins in DuckDB; 4.6m parcels take ~1 min.
# Outputs (data/built/exposure/): parcel_salt_grid.parquet (the cell grids), parcel_salt_soi16.parquet (SOI cells with the
#   fallback level), parcel_salt_test2016.parquet (the 2016 sales with their exposure); output/build/exposure/09_*.{txt,csv,png}.
suppressPackageStartupMessages({library(data.table); library(duckdb); library(ggplot2)})
source("code/R/paths.R"); BUILT <- file.path(DATA, "built/exposure"); OUT <- out_dir("build/exposure"); t0 <- Sys.time()
KAPPA <- c(0.5, 0.75, 1, 1.25, 1.5, 2, 3); BG <- c(0, 500, 1000, 1500, 2000, 2500, 3000, 3500, 4000, 5000, 6000, 7000, 8000, 9000, 10000, 11000, 12000, 14000, 16000, 20000, 25000, 30000, 40000, 60000)
NOTAX <- c("AK", "FL", "NV", "NH", "SD", "TN", "TX", "WA", "WY")   # no broad state income tax (NH, TN: interest/dividends only)
STUB <- function(agi) pmin(6L, pmax(1L, findInterval(agi, c(-Inf, 25000, 50000, 75000, 100000, 200000)))) # SOI ZIP / county stubs 1..6
con <- dbConnect(duckdb()); dbExecute(con, "SET threads = 6"); dbExecute(con, "SET memory_limit = '10GB'"); q <- function(s) dq(s, con)
reg <- function(nm, x) { duckdb_register(con, nm, x, overwrite = TRUE); invisible(NULL) }
fips_ab <- unique(as.data.table(tigris::fips_codes)[, .(stfips = state_code, ab = state)])

## 1. SOI TY2016 cells: ZIP, county, state ------------------------------------------------------------------------------------
soi_cols <- c("agi_stub", "N1", "mars1", "MARS2", "MARS4", "N04470", "N18425", "A18425", "N18500", "A18500")
zp <- fread(file.path(DATA, "SOI/zipcode_returns_w_agi/16zpallagi.csv"), select = c("STATEFIPS", "zipcode", soi_cols))[zipcode > 0 & zipcode != 99999]
zp[, `:=`(level = "zip", key = sprintf("%05d", zipcode), stfips = sprintf("%02d", STATEFIPS))]
cy <- fread(file.path(DATA, "SOI/county_returns_w_agi/16incyallagi.csv"), select = c("STATEFIPS", "COUNTYFIPS", soi_cols))
# the county / state file has 8 stubs (1 under $1, 2 $1-10k, 3 10-25k, 4 25-50k, 5 50-75k, 6 75-100k, 7 100-200k, 8 200k+): collapse to the 6 ZIP stubs
cy[, agi_stub := pmax(1L, agi_stub - 2L)]
cy <- cy[, lapply(.SD, sum), by = .(STATEFIPS, COUNTYFIPS, agi_stub), .SDcols = setdiff(soi_cols, "agi_stub")]
cy[, `:=`(level = fifelse(COUNTYFIPS == 0, "state", "county"), key = fifelse(COUNTYFIPS == 0, sprintf("%02d", STATEFIPS), sprintf("%02d%03d", STATEFIPS, COUNTYFIPS)), stfips = sprintf("%02d", STATEFIPS))]
soi <- rbind(zp[, -c("STATEFIPS", "zipcode")], cy[, -c("STATEFIPS", "COUNTYFIPS")])
setnames(soi, c("agi_stub", "N1", "mars1", "MARS2", "MARS4", "N04470", "N18425", "A18425", "N18500", "A18500"), c("stub", "n1", "mars1", "mars2", "mars4", "n_item", "n_s", "a_s", "n_re", "a_re"))
soi <- merge(soi, fips_ab, by = "stfips")
# usable stub cell (items): N1 >= 20 (SOI suppresses counts < 20 to 0), filing-status counts present, real-estate-tax item present, and the
# state-income-tax item present unless the state has no income tax (then S = 0 for every draw and the item is irrelevant)
soi[, ok := n1 >= 20 & (mars1 + mars2 + mars4) > 0 & n_re > 0 & (n_s > 0 | ab %in% NOTAX)]
soi[, `:=`(mean_s = fifelse(n_s > 0, a_s * 1000 / n_s, 0), mean_re = fifelse(n_re > 0, a_re * 1000 / n_re, NA_real_),
           w_single = (n1 - mars2 - mars4) / n1, w_joint = mars2 / n1, w_hoh = mars4 / n1, sh_item = n_item / n1)]
# usable prior (the returns-by-stub distribution): every stub's N1 reported (a suppressed stub would get zero weight, and the top stub is the one that matters)
soi[, ok_prior := all(n1 > 0) & .N == 6, by = .(level, key)]
cat("SOI cells:", soi[, .N, by = level][, paste(level, N, collapse = " | ")], "\n")
cat("usable item cells, ZIP:", soi[level == "zip", round(mean(ok), 3)], "county:", soi[level == "county", round(mean(ok), 3)], "| usable priors, ZIP:", soi[level == "zip" & stub == 1, round(mean(ok_prior), 3)], "county:", soi[level == "county" & stub == 1, round(mean(ok_prior), 3)], "\n")
reg("soi", soi); dbExecute(con, sprintf("COPY soi TO '%s' (FORMAT parquet)", file.path(BUILT, "parcel_salt_soi16.parquet")))

## 2. draws and the AGI-bin likelihood ------------------------------------------------------------------------------------------
dr <- q(sprintf("SELECT * FROM read_parquet('%s')", file.path(BUILT, "acs_owner_draws2016.parquet")))
dr[, `:=`(stub = STUB(agi), ms = fcase(mstat == "married, jointly", 2L, mstat == "head of household", 3L, default = 1L))]
# owner share by stub (prior adjustment): all 2016 household heads, AGI proxied by hhincome for renters (TAXSIM AGI exists for owners only)
con2 <- db_open("database.db")
own <- dq("SELECT hhincome, ownershp, hhwt FROM acs_microdata WHERE year = 2016 AND pernum = 1 AND gq IN (1, 2) AND ownershp IN (1, 2) AND statefip <= 56", con2); dbDisconnect(con2, shutdown = TRUE)
own[, stub := STUB(hhincome)]; psh <- own[, .(p_own = weighted.mean(ownershp == 1, hhwt)), by = stub][order(stub)]
cat("owner share by stub:", round(psh$p_own, 2), "\n")
# likelihood f(value bin | stub): 30 national quantile bins of log house value among owner heads
dr[, lv := log(pmax(valueh, 1000))]; VB <- unique(quantile(dr$lv, probs = seq(0, 1, length.out = 31))); VB[1] <- -Inf; VB[length(VB)] <- Inf
dr[, vbin := findInterval(lv, VB)]
lik <- dr[, .(w = sum(hhwt)), by = .(stub, vbin)][, f := w / sum(w), by = stub][, .(stub, vbin, f)]
cat("value bins:", length(VB) - 1, "| likelihood cells:", nrow(lik), "\n")

## 3. cell grids: draw averages of T(kappa s17 + B) by PUMA x stub x status x kappa x B ------------------------------------------
tg <- q(sprintf("SELECT serial, g, t17, t18, t18nc FROM read_parquet('%s')", file.path(BUILT, "taxsim_salt_grid.parquet")))
G <- sort(unique(tg$g)); setkey(tg, serial, g)
bd <- dr[border == TRUE, .(serial, puma5, ab, hhwt, stub, ms, s17)]
# per-draw interpolants: matrices draws x G for the three tax functions
W <- dcast(tg, serial ~ g, value.var = c("t17", "t18", "t18nc")); setkey(W, serial); bd <- bd[serial %in% W$serial]
M17 <- as.matrix(W[J(bd$serial), paste0("t17_", G), with = FALSE]); M18 <- as.matrix(W[J(bd$serial), paste0("t18_", G), with = FALSE]); Mnc <- as.matrix(W[J(bd$serial), paste0("t18nc_", G), with = FALSE])
interp <- function(M, x) { x <- pmin(pmax(x, G[1]), G[length(G)]); i <- pmax(1L, pmin(findInterval(x, G), length(G) - 1L)); w <- (x - G[i]) / (G[i + 1] - G[i])
  M[cbind(seq_along(x), i)] * (1 - w) + M[cbind(seq_along(x), i + 1)] * w }
cells <- rbindlist(lapply(seq_along(KAPPA), function(ki) rbindlist(lapply(seq_along(BG), function(bi) {
  s <- KAPPA[ki] * bd$s17 + BG[bi]
  d <- data.table(puma5 = bd$puma5, ab = bd$ab, stub = bd$stub, ms = bd$ms, w = bd$hhwt, s17 = bd$s17,
                  t17 = interp(M17, s), t18 = interp(M18, s), t18nc = interp(Mnc, s),
                  dm17 = -(interp(M17, s + 250) - interp(M17, s - 250)) / 500, dm18 = -(interp(M18, s + 250) - interp(M18, s - 250)) / 500,
                  dm18nc = -(interp(Mnc, s + 250) - interp(Mnc, s - 250)) / 500)
  d[, .(kk = ki, bi = bi, n = .N, t17 = weighted.mean(t17, w), t18 = weighted.mean(t18, w), t18nc = weighted.mean(t18nc, w),
        dm17 = weighted.mean(dm17, w), dm18 = weighted.mean(dm18, w), dm18nc = weighted.mean(dm18nc, w), s_mean = weighted.mean(s17, w)), by = .(puma5, ab, stub, ms)] }))))
cat("PUMA cell grid rows:", nrow(cells), "| elapsed", round(as.numeric(difftime(Sys.time(), t0, units = "mins")), 1), "min\n")
# state-level fallback grids for thin PUMA x stub x status cells (< 10 draws)
stc <- cells[, .(n = sum(n), t17 = weighted.mean(t17, n), t18 = weighted.mean(t18, n), t18nc = weighted.mean(t18nc, n), dm17 = weighted.mean(dm17, n), dm18 = weighted.mean(dm18, n), dm18nc = weighted.mean(dm18nc, n), s_mean = weighted.mean(s_mean, n)), by = .(ab, stub, ms, kk, bi)]
thin <- unique(cells[n < 10, .(puma5, stub, ms)]); cat("thin PUMA x stub x status cells (< 10 draws):", nrow(thin), "of", nrow(unique(cells[, .(puma5, stub, ms)])), "\n")
cells <- rbind(cells[!thin, on = .(puma5, stub, ms)], merge(thin, merge(unique(bd[, .(puma5, ab)]), stc, by = "ab", allow.cartesian = TRUE), by = c("puma5", "stub", "ms"))[, names(cells), with = FALSE])
# the draw mean of s17 among deducting draws (s17 > 0 and itemising under 2017 law at their own SALT): the denominator of kappa
sden <- dr[border == TRUE & s17 > 0 & it17 == 1, .(s_ded = weighted.mean(s17, hhwt), n_ded = .N), by = .(puma5, stub)]
sden_st <- dr[border == TRUE & s17 > 0 & it17 == 1, .(s_ded_st = weighted.mean(s17, hhwt)), by = .(ab, stub)]
reg("cells", cells); dbExecute(con, sprintf("COPY cells TO '%s' (FORMAT parquet)", file.path(BUILT, "parcel_salt_grid.parquet")))
reg("lik", lik); reg("psh", psh); reg("sden", sden); reg("sden_st", sden_st); reg("puma_ab", unique(bd[, .(puma5, ab)]))

## 4. the parcel lookup -------------------------------------------------------------------------------------------------------------
# p: data.table with pid, zip (5-char), fips (5-char), tract (11-char), ab, V (market value), B (2016 bill). Returns one row per pid.
xw <- fread(file.path(DATA, "external/puma_rel/2010_Census_Tract_to_2010_PUMA.txt"), colClasses = "character")[, .(tract = paste0(STATEFP, COUNTYFP, TRACTCE), puma5 = paste0(STATEFP, PUMA5CE))]
reg("xw", xw); reg("vb", data.table(vbin = seq_len(length(VB) - 1), lo = VB[-length(VB)], hi = VB[-1]))
salt_exposure <- function(p) {
  # p: pid, zip (5-char), fips (5-char), tract (11-char), ab, V, B. Three stages, all equality joins:
  #  (a) per parcel: prior cell (ZIP / county / state), value bin, PUMA, stub posterior;
  #  (b) per distinct (item cell x stub) the SOI items, per distinct (item cell, PUMA, stub) kappa, and the collapsed grid zg:
  #      the draw-average tax functions on the bill grid, interpolated in kappa and weighted by the cell's filing-status mix;
  #  (c) per parcel x stub, linear interpolation of zg in the bill; posterior-weighted sum over stubs.
  p <- copy(p)[, `:=`(lv = log(pmax(V, 1000)), Bc = pmin(B, max(BG)))]
  p[, `:=`(vbin = findInterval(lv, VB), bi_lo = pmax(1L, pmin(findInterval(Bc, BG), length(BG) - 1L)))][, wb := (Bc - BG[bi_lo]) / (BG[bi_lo + 1] - BG[bi_lo])]
  reg("p", p[, .(pid, zip, fips, tract, ab, V, B, vbin, bi_lo, wb)])
  dbExecute(con, "CREATE OR REPLACE TEMP TABLE pc AS
    SELECT p.*, x.puma5, coalesce(z.key, c.key, s.key) pcell, CASE WHEN z.key IS NOT NULL THEN 'zip' WHEN c.key IS NOT NULL THEN 'county' ELSE 'state' END plevel
    FROM p LEFT JOIN xw x USING (tract)
    LEFT JOIN (SELECT DISTINCT key FROM soi WHERE level = 'zip' AND ok_prior) z ON z.key = p.zip
    LEFT JOIN (SELECT DISTINCT key FROM soi WHERE level = 'county' AND ok_prior) c ON c.key = p.fips
    LEFT JOIN (SELECT DISTINCT key FROM soi WHERE level = 'state' AND ok_prior) s ON s.key = substr(p.fips, 1, 2)")
  # (b1) item cell per distinct (zip, fips) x stub: ZIP stub cell if usable, else county, else state
  dbExecute(con, "CREATE OR REPLACE TEMP TABLE ic AS
    SELECT d.zip, d.fips, st.stub, coalesce(iz.level, ico.level, ist.level) AS lvl, coalesce(iz.key, ico.key, ist.key) ikey,
           coalesce(iz.mean_s, ico.mean_s, ist.mean_s) mean_s, coalesce(iz.w_single, ico.w_single, ist.w_single) w_single,
           coalesce(iz.w_joint, ico.w_joint, ist.w_joint) w_joint, coalesce(iz.w_hoh, ico.w_hoh, ist.w_hoh) w_hoh
    FROM (SELECT DISTINCT zip, fips FROM pc) d CROSS JOIN (SELECT DISTINCT stub FROM soi) st
    LEFT JOIN soi iz ON iz.level = 'zip' AND iz.key = d.zip AND iz.stub = st.stub AND iz.ok
    LEFT JOIN soi ico ON ico.level = 'county' AND ico.key = d.fips AND ico.stub = st.stub AND ico.ok
    LEFT JOIN soi ist ON ist.level = 'state' AND ist.key = substr(d.fips, 1, 2) AND ist.stub = st.stub AND ist.ok")
  # (b2) kappa per distinct (item cell, PUMA, stub), with its kappa-grid bracket
  kp <- q(sprintf("SELECT DISTINCT ic.ikey, ic.lvl, pc.puma5, pc.ab, ic.stub, ic.mean_s, ic.w_single, ic.w_joint, ic.w_hoh, sd.s_ded, ss.s_ded_st
    FROM pc JOIN ic ON ic.zip = pc.zip AND ic.fips = pc.fips
    LEFT JOIN sden sd ON sd.puma5 = pc.puma5 AND sd.stub = ic.stub AND sd.n_ded >= 10 LEFT JOIN sden_st ss ON ss.ab = pc.ab AND ss.stub = ic.stub
    WHERE pc.puma5 IS NOT NULL AND ic.ikey IS NOT NULL"))
  kp[, sref := fcoalesce(s_ded, s_ded_st)][, kappa := fifelse(mean_s <= 0 | is.na(sref) | sref <= 0, 1, pmin(max(KAPPA), pmax(min(KAPPA), mean_s / sref)))]
  kp[, kk_lo := pmax(1L, pmin(findInterval(kappa, KAPPA), length(KAPPA) - 1L))][, wk := (kappa - KAPPA[kk_lo]) / (KAPPA[kk_lo + 1] - KAPPA[kk_lo])]
  reg("kp", kp[, .(ikey, lvl, puma5, stub, kappa, kk_lo, wk, w_single, w_joint, w_hoh)])
  # (b3) collapsed grid zg: per (ikey, puma5, stub) x bill grid point, the filing-status-weighted, kappa-interpolated draw averages
  dbExecute(con, "CREATE OR REPLACE TEMP TABLE zg AS
    SELECT kp.ikey, kp.puma5, kp.stub, c.bi,
           sum(wms * wgt * c.t17) / sum(wms * wgt) t17, sum(wms * wgt * c.t18) / sum(wms * wgt) t18, sum(wms * wgt * c.t18nc) / sum(wms * wgt) t18nc,
           sum(wms * wgt * c.dm17) / sum(wms * wgt) dm17, sum(wms * wgt * c.dm18) / sum(wms * wgt) dm18, sum(wms * wgt * c.dm18nc) / sum(wms * wgt) dm18nc, any_value(kp.kappa) kappa, any_value(kp.lvl) lvl
    FROM kp JOIN cells c ON c.puma5 = kp.puma5 AND c.stub = kp.stub AND (c.kk = kp.kk_lo OR c.kk = kp.kk_lo + 1)
    CROSS JOIN LATERAL (SELECT CASE c.ms WHEN 1 THEN kp.w_single WHEN 2 THEN kp.w_joint ELSE kp.w_hoh END wms, CASE WHEN c.kk = kp.kk_lo THEN 1 - kp.wk ELSE kp.wk END wgt) l
    GROUP BY 1, 2, 3, 4")
  # (c) parcel x stub posterior, then the bill interpolation on zg
  dbExecute(con, "CREATE OR REPLACE TEMP TABLE ps AS
    WITH e AS (SELECT pc.pid, pc.puma5, pc.zip, pc.fips, pc.B, pc.V, pc.bi_lo, pc.wb, pr.stub, pr.n1 * psh.p_own * lik.f pr
               FROM pc JOIN soi pr ON pr.key = pc.pcell AND pr.level = pc.plevel JOIN psh ON psh.stub = pr.stub LEFT JOIN lik ON lik.stub = pr.stub AND lik.vbin = pc.vbin
               WHERE pc.puma5 IS NOT NULL)
    SELECT e.*, ic.ikey, pr / sum(pr) OVER (PARTITION BY pid) post FROM e JOIN ic ON ic.zip = e.zip AND ic.fips = e.fips AND ic.stub = e.stub WHERE pr > 0 AND ic.ikey IS NOT NULL")
  res <- q("WITH j AS (SELECT ps.pid, ps.stub, ps.post, ps.B, ps.V, z.lvl, z.kappa, CASE WHEN z.bi = ps.bi_lo THEN 1 - ps.wb ELSE ps.wb END wgt, z.t17, z.t18, z.t18nc, z.dm17, z.dm18, z.dm18nc
                       FROM ps JOIN zg z ON z.ikey = ps.ikey AND z.puma5 = ps.puma5 AND z.stub = ps.stub AND (z.bi = ps.bi_lo OR z.bi = ps.bi_lo + 1))
    SELECT pid, any_value(B) B, any_value(V) V, sum(post * wgt) wsum, max(CASE WHEN lvl = 'zip' THEN 1 ELSE 0 END) any_zip,
           sum(post * wgt * stub) / sum(post * wgt) stub_mean, sum(post * wgt * kappa) / sum(post * wgt) kappa,
           sum(post * wgt * (t18 - t18nc)) / sum(post * wgt) cap_usd, sum(post * wgt * (t18 - t17)) / sum(post * wgt) tcja_usd,
           sum(post * wgt * dm17) / sum(post * wgt) dm17, sum(post * wgt * dm18) / sum(post * wgt) dm18, sum(post * wgt * dm18nc) / sum(post * wgt) dm18nc,
           sum(post * wgt * CASE WHEN lvl = 'zip' THEN 1 ELSE 0 END) / sum(post * wgt) sh_zip_w
    FROM j GROUP BY pid")
  res[, level := fifelse(sh_zip_w >= 0.5, "zip", "county/state")]
  # d_eff_cap_pp: the cap alone at the margin (2018 law with vs without the cap); d_eff_pp: the whole TCJA change (2017 vs 2018 law)
  res[, `:=`(cap_pct_value = 100 * cap_usd / V, d_eff_cap_pp = 100 * B / V * (dm18nc - dm18), d_eff_pp = 100 * B / V * (dm17 - dm18), eff_pp = 100 * B / V)]
  res }

## 5. test run: the 2016 arm's-length SFR/condo sales (V = price, B = the sale-year bill) -------------------------------------------
s16 <- q(sprintf("SELECT row_number() OVER () pid, zip, fips, tract, price V, bill B FROM read_parquet('%s') WHERE pic IN (10, 11) AND price BETWEEN 10000 AND 20000000 AND bill > 0 AND bill / price BETWEEN 0.0005 AND 0.10 AND zip IS NOT NULL AND tract IS NOT NULL", file.path(DATA, "built/corelogic/kpanel/sales_2016.parquet")))
s16 <- merge(s16, fips_ab[, .(stfips, ab)][, stfips := stfips], by.x = substr(s16$fips, 1, 2) |> (\(z) { s16[, stfips := z]; "stfips" })(), by.y = "stfips")
cat("test parcels (2016 sales):", nrow(s16), "\n")
ex <- rbindlist(lapply(split(s16, s16$ab), salt_exposure)); ex <- merge(ex, s16[, .(pid, ab, zip, fips, tract)], by = "pid")
cat("NaN exposure rows (no draw weight):", sum(is.nan(ex$cap_usd)), "\n"); ex <- ex[!is.nan(cap_usd)]
cat("exposure computed for", nrow(ex), "of", nrow(s16), "test parcels (the rest lie outside the 1,193 border PUMAs with draws) | elapsed", round(as.numeric(difftime(Sys.time(), t0, units = "mins")), 1), "min | cell level:", ex[, .N, by = level][, paste(level, round(N / sum(N), 3), collapse = " | ")], "\n")
reg("ex", ex); dbExecute(con, sprintf("COPY ex TO '%s' (FORMAT parquet)", file.path(BUILT, "parcel_salt_test2016.parquet")))
sm <- ex[, .(n = .N, eff_pp = median(eff_pp), cap_usd = mean(cap_usd), cap_p90 = quantile(cap_usd, .9), sh_cap_pos = mean(cap_usd > 50), tcja_usd = mean(tcja_usd), dm17 = mean(dm17), dm18 = mean(dm18), dm18nc = mean(dm18nc), d_eff_cap_pp = mean(d_eff_cap_pp), d_eff_cap_p90 = quantile(d_eff_cap_pp, .9), d_eff_pp = mean(d_eff_pp), d_eff_p90 = quantile(d_eff_pp, .9), kappa = median(kappa), stub = mean(stub_mean), sh_zip = mean(level == "zip"), sh_any_zip = mean(any_zip == 1)), by = ab][order(-d_eff_pp)]
fwrite(sm, file.path(OUT, "09_exposure_by_state.csv")); print(sm[, lapply(.SD, function(z) if (is.numeric(z)) round(z, 3) else z)], nrows = 60)

## 6. checks ----------------------------------------------------------------------------------------------------------------------
# (i) bin assignment: posterior-weighted mean bill by ZIP x stub vs the SOI mean real-estate tax deducted (A18500 / N18500)
chk1 <- ex[level == "zip", .(bill_mean = mean(B), w = .N), by = .(cell = zip, stub = pmin(6L, pmax(1L, as.integer(round(stub_mean)))))]
chk1 <- merge(chk1, soi[level == "zip", .(cell = key, stub, mean_re)], by = c("cell", "stub"))[w >= 20 & is.finite(mean_re)]
cat("\ncheck (i): ZIP x (rounded posterior-mean stub) mean bill vs SOI mean real-estate tax deducted:", nrow(chk1), "cells | corr", round(cor(chk1$bill_mean, chk1$mean_re), 3), "| median ratio bill/SOI", round(median(chk1$bill_mean / chk1$mean_re), 3), "\n")
print(chk1[, .(cells = .N, corr = round(cor(bill_mean, mean_re), 3), ratio = round(median(bill_mean / mean_re), 3)), by = stub][order(stub)])
# (ii) ZIP-mean cap burden vs exposure/05 (d_prop_own: property-tax component per owner household) and /06 (z1_cap per owner household, PUMA)
c05 <- fread(file.path(BUILT, "exposure_components_zip.csv"), colClasses = list(character = "geo")); setnames(c05, "geo", "zip")
zm <- ex[, .(cap_usd = mean(cap_usd), tcja_usd = mean(tcja_usd), n = .N), by = zip]
chk2 <- merge(zm[n >= 30], c05[clean == TRUE, .(zip, d_prop_own, d_salt_own)], by = "zip")
cat("check (ii): ZIP mean cap_usd vs 05 d_prop_own:", nrow(chk2), "ZIPs | corr", round(cor(chk2$cap_usd, chk2$d_prop_own), 3), "| vs d_salt_own", round(cor(chk2$cap_usd, chk2$d_salt_own), 3), "| means", round(mean(chk2$cap_usd)), round(mean(chk2$d_prop_own)), round(mean(chk2$d_salt_own)), "\n")
c06 <- fread(file.path(BUILT, "simulated_instrument_puma.csv"), colClasses = list(character = "puma5"))
pm <- merge(ex, xw, by = "tract")[, .(cap_usd = mean(cap_usd), n = .N), by = puma5]
chk3 <- merge(pm[n >= 30], c06[, .(puma5, z1_cap)], by = "puma5")
cat("check (iii): PUMA mean cap_usd vs 06 z1_cap:", nrow(chk3), "PUMAs | corr", round(cor(chk3$cap_usd, chk3$z1_cap), 3), "| means", round(mean(chk3$cap_usd)), round(mean(chk3$z1_cap)), "\n")
fwrite(rbind(chk2[, .(unit = "zip", key = zip, ours = cap_usd, ref05 = d_prop_own, ref05_salt = d_salt_own)], chk3[, .(unit = "puma", key = puma5, ours = cap_usd, ref05 = NA_real_, ref05_salt = z1_cap)]), file.path(OUT, "09_checks.csv"))
# figure: exposure by state and by bill
g1 <- ggplot(melt(sm[n >= 5000, .(ab, `cap only` = d_eff_cap_pp, `whole TCJA` = d_eff_pp)], id.vars = "ab"), aes(reorder(ab, value), value, fill = variable)) + geom_col(position = "dodge") + coord_flip() + scale_fill_manual(values = c("#b2182b", "#2166ac")) + theme_ptax(9) +
  labs(x = NULL, y = "mean rise in the after-federal-tax effective rate, pp of value", fill = NULL, title = "Parcel-level SALT exposure, 2016 sales, by state", subtitle = "100 x (bill / price) x (marginal value of a deducted dollar, before minus after); ACS draws rescaled to the SOI cell")
ggsave(file.path(OUT, "figures/09_exposure_by_state.png"), g1, width = 6.5, height = 7, dpi = 150)
ex[, bb := cut(B, c(0, 2000, 4000, 6000, 8000, 10000, 15000, 20000, Inf))]
g2 <- ggplot(ex[ab %in% c("NJ", "NY", "CT", "MA", "PA", "NH", "TX", "FL", "CA", "IL"), .(cap_usd = mean(cap_usd), d_eff_pp = mean(d_eff_pp)), by = .(ab, bb)], aes(bb, cap_usd, colour = ab, group = ab)) + geom_line() + geom_point(size = 1) +
  theme_ptax(9) + labs(x = "2016 bill", y = "cap burden, $ per year", colour = NULL, title = "Cap burden by bill and state: the observed bill drives exposure, the state income tax shifts it")
ggsave(file.path(OUT, "figures/09_cap_by_bill_state.png"), g2, width = 7.5, height = 4.5, dpi = 150)
dbDisconnect(con, shutdown = TRUE)
cat("done:", format(Sys.time()), "|", round(as.numeric(difftime(Sys.time(), t0, units = "mins")), 1), "min\n")
