# Parcel-level SALT treatment on the 2017 border roll (Bouchet; design: text/notes/border_parcel_rd_design.md §10, revised
# 2026-11-04 with the user). Inputs: scratch salt17/base17.parquet (salt_base17.sql) and ~/ptax_explore/salt17/in/ (from the
# laptop: 11_salt_grids.R, 12_salt_acs_soi.R, FHFA tract HPI, tract->PUMA 2010, SOI TY2017 county file).
#  1. owner-occupied: the homestead flag or CoreLogic's owner-occupancy code 'O' (user, 2026-11-05: the flag alone, used in
#     counties that deliver it, missed ~40% of ACS owners there).
#  2. market values: MV1 = 2017 arm's-length sale price; MV2 = last arm's-length sale before 2017 x FHFA tract HPI 2017 / HPI
#     of the sale year; MV3 = AV / f, f = the cell's median AV / assessor market value (>= 30 parcels; else county), in states
#     or cells without an assessor market value the cell's (else county's, else state's) median AV / 2017 sale price.
#  3. match: owner parcels ranked on MV3 within PUMA; each takes the ACS 2017 owner household of the PUMA with the nearest rank
#     in the reported house-value distribution (filing status, dependents, mortgage interest, income rank u_inc).
#  4. income: AGI = the county's (TY2017 SOI) AGI quantile at u_inc (linear within bins, Pareto above $200k).
#  5. state income tax S from the state grid (2017 law) at AGI; county constant c on S and mortgage interest MI, solved so that
#     the share of owner parcels itemising under 2017 law (with their own bill B) equals the county target
#     (SOI itemisers / returns) / (ACS 2017 owner share of households). Itemising under 2017 law: c S + B + c MI > standard
#     deduction (12,700 joint, 9,350 head of household, 6,350 single).
#  6. federal tax from the grid (trilinear in AGI, SALT, MI): saving s_L = T_L(AGI, c S, c MI) - T_L(AGI, c S + B, c MI) for
#     L = 2017, 2018 law; itemiser flag and marginal rate with B; after-deduction effective rate eff_L,k = 100 (B - s_L) / MV_k;
#     treatment d_k = eff_2018,k - eff_2017,k. Non-owner parcels: no bundle, s = 0 (landlords deduct on Schedule E).
# B = the 2017 bill. Output scratch salt17/salt_parcels17.parquet; summaries to ~/ptax_explore/salt17/out/.
suppressPackageStartupMessages({library(data.table); library(duckdb)})
IN <- path.expand("~/ptax_explore/salt17/in"); SC <- "/nfs/roberts/scratch/pi_csl53/jr2728/salt17"; OUT <- path.expand("~/ptax_explore/salt17/out"); dir.create(OUT, showWarnings = FALSE)
# DT_THREADS caps data.table threads (16 threads ran 8x slower on a busy node, 2026-11-05)
NT <- Sys.getenv("SLURM_CPUS_PER_TASK", "4"); setDTthreads(as.integer(Sys.getenv("DT_THREADS", NT))); t0 <- Sys.time(); el <- function() round(as.numeric(difftime(Sys.time(), t0, units = "mins")), 1)
con <- dbConnect(duckdb()); invisible(dbExecute(con, sprintf("SET threads = %s", NT))); q <- function(s) as.data.table(dbGetQuery(con, s))
b <- q(sprintf("SELECT clip, fips, st, cell, hs, bill B, bill16, av, mv, tract, oc, last_date, last_price, p17, pair, seg_line, s_km, d_mi, side_a, half
  FROM read_parquet('%s/base17.parquet') WHERE pair IS NOT NULL AND bill > 0 AND av > 0", SC))
cat(sprintf("[%.1f] parcels with a point, bill and AV: %s\n", el(), format(nrow(b), big.mark = ",")))
## 1. owner-occupied
b[, county_hs := any(hs %in% TRUE), by = fips][, owner := hs %in% TRUE | oc %in% "O"]
cat(sprintf("owner-occupied: %.3f (homestead counties %.3f of parcels)\n", mean(b$owner), mean(b$county_hs)))
## 2. market values
b[, r_mv := fifelse(mv > 0, av / mv, NA_real_)][!(r_mv > 0.005 & r_mv < 2), r_mv := NA_real_]
b[, r_p := fifelse(p17 > 0, av / p17, NA_real_)][!(r_p > 0.005 & r_p < 3), r_p := NA_real_]
med <- function(x, n = 30) { x <- x[is.finite(x)]; if (length(x) >= n) median(x) else NA_real_ }
b[, `:=`(f_cell_mv = med(r_mv), f_cell_p = med(r_p)), by = cell][, `:=`(f_cty_mv = med(r_mv), f_cty_p = med(r_p)), by = fips][, f_st_p := med(r_p), by = st]
b[, f := fcoalesce(f_cell_mv, f_cty_mv, f_cell_p, f_cty_p, f_st_p)][, f_src := fifelse(!is.na(f_cell_mv), "cell mv", fifelse(!is.na(f_cty_mv), "county mv", fifelse(!is.na(f_cell_p), "cell sales", fifelse(!is.na(f_cty_p), "county sales", "state sales"))))]
b[, MV3 := av / f][, MV1 := p17]
hpi <- q(sprintf("SELECT tract, hyear, hpi FROM read_parquet('%s/fhfa_tract_hpi.parquet')", IN))
b[, ly := as.integer(year(last_date))]
b <- merge(b, hpi[, .(tract, ly = hyear, hpi_ly = hpi)], by = c("tract", "ly"), all.x = TRUE)
b <- merge(b, hpi[hyear == 2017, .(tract, hpi17 = hpi)], by = "tract", all.x = TRUE)
b[, MV2 := last_price * hpi17 / hpi_ly]
cat(sprintf("[%.1f] market values: MV1 %.3f | MV2 %.3f | MV3 %.3f of parcels; f source: %s\n", el(), mean(is.finite(b$MV1)), mean(is.finite(b$MV2)), mean(is.finite(b$MV3)),
            b[, .N, by = f_src][, paste(f_src, round(N / sum(N), 3), collapse = " | ")]))
## 3. match owners to ACS households by rank in PUMA
x10 <- fread(file.path(IN, "2010_Census_Tract_to_2010_PUMA.txt"), colClasses = "character")[, .(tract = paste0(STATEFP, COUNTYFP, TRACTCE), puma5 = paste0(STATEFP, PUMA5CE))]
b <- merge(b, x10, by = "tract", all.x = TRUE)
o <- b[owner == TRUE & is.finite(MV3) & !is.na(puma5)]
o[, u := (frank(MV3, ties.method = "average") - 0.5) / .N, by = puma5]
acs <- q(sprintf("SELECT * FROM read_parquet('%s/acs17_owners_ranked.parquet')", IN))
setkey(acs, puma5, u_val); o[, u_val := u]; setkey(o, puma5, u_val)
o <- acs[, .(puma5, u_val, serial, mstat, depx, mi, u_inc)][o, roll = "nearest", on = .(puma5, u_val)]
cat(sprintf("[%.1f] owner parcels matched: %s of %s\n", el(), format(sum(!is.na(o$serial)), big.mark = ","), format(nrow(o), big.mark = ",")))
## 4. AGI from the county CDF
cdf <- q(sprintf("SELECT * FROM read_parquet('%s/soi17_county_cdf.parquet')", IN))
o[, stfips := substr(fips, 1, 2)]
o <- merge(o, cdf[level == "county" & ok == TRUE, .(fips = key, F1, F10k, F25k, F50k, F75k, F100k, F200k, alpha, sh_item_c = sh_itemize)], by = "fips", all.x = TRUE)
st <- cdf[level == "state", .(stfips = key, sF1 = F1, sF10k = F10k, sF25k = F25k, sF50k = F50k, sF75k = F75k, sF100k = F100k, sF200k = F200k, salpha = alpha, sh_item_s = sh_itemize)]
o <- merge(o, st, by = "stfips", all.x = TRUE)
for (v in c("F1", "F10k", "F25k", "F50k", "F75k", "F100k", "F200k", "alpha")) set(o, which(is.na(o[[v]])), v, o[[paste0("s", v)]][is.na(o[[v]])])
o[, sh_item := fcoalesce(sh_item_c, sh_item_s)]
E <- c(1, 1e4, 2.5e4, 5e4, 7.5e4, 1e5, 2e5)
qagi <- function(u, F) { # F: matrix n x 7 of CDF values at E; linear within bins, Pareto above 200k
  out <- numeric(length(u)); top <- u > F[, 7]; low <- u <= F[, 1]
  out[low] <- 0
  mid <- !top & !low; k <- rowSums(u[mid] > F[mid, , drop = FALSE])   # bin index 1..6: between E[k] and E[k+1]
  Fl <- F[mid, , drop = FALSE][cbind(seq_len(sum(mid)), k)]; Fh <- F[mid, , drop = FALSE][cbind(seq_len(sum(mid)), k + 1)]
  out[mid] <- E[k] + (E[k + 1] - E[k]) * (u[mid] - Fl) / pmax(Fh - Fl, 1e-12)
  out[top] <- 2e5 * ((1 - F[top, 7]) / pmax(1 - u[top], 1e-6))^(1 / o$alpha[top]); out }
o[, agi := qagi(u_inc, as.matrix(o[, .(F1, F10k, F25k, F50k, F75k, F100k, F200k)]))][, agi := pmin(agi, 3e6)]
cat(sprintf("[%.1f] AGI quantiles p10/50/90: %s\n", el(), paste(round(quantile(o$agi, c(.1, .5, .9))), collapse = " / ")))
## 5. state income tax and county calibration
sg <- q(sprintf("SELECT * FROM read_parquet('%s/salt_state_grid.parquet')", IN)); AG <- sort(unique(sg$agi))
lin1 <- function(xg, x) { x <- pmin(pmax(x, xg[1]), xg[length(xg)]); i <- pmax(1L, pmin(findInterval(x, xg), length(xg) - 1L)); list(i = i, w = (x - xg[i]) / (xg[i + 1] - xg[i])) }
setkey(sg, state, mstat, depx, agi); o[, depx := pmin(fifelse(mstat == "head of household", pmax(depx, 1L), depx), 3L)]
li <- lin1(AG, o$agi); o[, `:=`(ai = li$i, aw = li$w)]
sa <- sg[.(o$st, o$mstat, o$depx, AG[o$ai])]$siitax; sz <- sg[.(o$st, o$mstat, o$depx, AG[o$ai + 1])]$siitax
o[, S := fcoalesce(sa * (1 - aw) + sz * aw, 0)]; rm(sa, sz)
acs_all <- fread(file.path(IN, "acs17_puma_ownshare.csv"), colClasses = c(puma5 = "character"))
o <- merge(o, acs_all, by = "puma5", all.x = TRUE)
o[, own_c := mean(own_share, na.rm = TRUE), by = fips][, target := pmin(0.95, sh_item / own_c)]
STD17 <- c(single = 6350, `married, jointly` = 12700, `head of household` = 9350)
o[, std := STD17[mstat]]
lo <- rep(0.05, uniqueN(o$fips)); hi <- rep(20, length(lo)); cf <- unique(o$fips); o[, ci := match(fips, cf)]
tg <- o[, .(t = target[1]), by = ci][order(ci)]$t
for (it in 1:40) { mid <- sqrt(lo * hi); sh <- o[, .(s = mean(mid[ci] * (S + mi) + B > std)), by = ci][order(ci)]
  up <- sh$s < tg; lo[up] <- mid[up]; hi[!up] <- mid[!up] }
o[, c_cal := sqrt(lo * hi)[ci]]
cal <- o[, .(parcels = .N, target = target[1], c = c_cal[1], achieved = mean(c_cal * (S + mi) + B > std), sh_item_soi = sh_item[1], own_share = own_c[1]), by = .(fips, st)]
fwrite(cal, file.path(OUT, "calibration_by_county.csv"))
cat(sprintf("[%.1f] calibration: c p10/50/90 %s | at bounds: %.3f | |achieved - target| > 0.02: %.3f of counties\n", el(), paste(round(quantile(cal$c, c(.1, .5, .9)), 2), collapse = " / "),
            mean(cal$c < 0.06 | cal$c > 19), mean(abs(cal$achieved - cal$target) > 0.02)))
## 6. federal tax from the grid
fg <- q(sprintf("SELECT * FROM read_parquet('%s/salt_fed_grid.parquet')", IN)); SG <- sort(unique(fg$salt)); MG <- sort(unique(fg$mi))
setkey(fg, law, mstat, depx, agi, salt, mi)
tri <- function(L, var, salt) { ls <- lin1(SG, salt); lm <- lin1(MG, o$c_cal * o$mi); r <- 0
  for (da in 0:1) for (ds in 0:1) for (dm in 0:1) {
    w <- (if (da) o$aw else 1 - o$aw) * (if (ds) ls$w else 1 - ls$w) * (if (dm) lm$w else 1 - lm$w)
    v <- fg[.(L, o$mstat, o$depx, AG[o$ai + da], SG[ls$i + ds], MG[lm$i + dm])][[var]]; r <- r + w * v }
  r }
for (L in c(2017L, 2018L)) { base_salt <- o$c_cal * o$S
  T0 <- tri(L, "fiitax", base_salt); T1 <- tri(L, "fiitax", base_salt + o$B)
  set(o, j = paste0("s", L), value = pmax(0, T0 - T1)); set(o, j = paste0("item", L), value = tri(L, "item", base_salt + o$B)); set(o, j = paste0("mr", L), value = tri(L, "frate", base_salt + o$B) / 100)
  cat(sprintf("[%.1f] law %d: mean saving %.0f | share of bill %.3f | itemisers %.3f\n", el(), L, mean(o[[paste0("s", L)]]), sum(o[[paste0("s", L)]]) / sum(o$B), mean(o[[paste0("item", L)]] > 0.5))) }
## 7. effective rates and treatment, all three market values
for (k in 1:3) { mv <- o[[paste0("MV", k)]]; ok <- is.finite(mv) & mv > 1e4
  set(o, j = paste0("eff_", k), value = fifelse(ok, 100 * o$B / mv, NA_real_))
  for (L in c(2017L, 2018L)) set(o, j = paste0("effnet", L, "_", k), value = fifelse(ok, 100 * (o$B - o[[paste0("s", L)]]) / mv, NA_real_))
  set(o, j = paste0("d_", k), value = o[[paste0("effnet2018_", k)]] - o[[paste0("effnet2017_", k)]]) }
keep <- c("clip", "fips", "st", "puma5", "pair", "seg_line", "s_km", "d_mi", "side_a", "half", "B", "MV1", "MV2", "MV3", "f_src", "agi", "mstat", "depx", "mi", "S", "c_cal",
          "s2017", "s2018", "item2017", "item2018", "mr2017", "mr2018", paste0("eff_", 1:3), paste0("effnet2017_", 1:3), paste0("effnet2018_", 1:3), paste0("d_", 1:3))
res <- o[, ..keep]; duckdb_register(con, "res", res); invisible(dbExecute(con, sprintf("COPY res TO '%s/salt_parcels17.parquet' (FORMAT parquet, COMPRESSION zstd)", SC)))
sm <- res[, c(list(parcels = .N, agi_med = median(agi), item17 = mean(item2017 > 0.5), item18 = mean(item2018 > 0.5), sh_saved17 = sum(s2017) / sum(B), sh_saved18 = sum(s2018) / sum(B)),
             lapply(setNames(1:3, paste0("d_", 1:3, "_mean")), function(k) mean(get(paste0("d_", k)), na.rm = TRUE)),
             lapply(setNames(1:3, paste0("eff_", 1:3, "_mean")), function(k) mean(get(paste0("eff_", k)), na.rm = TRUE))), by = st][order(st)]
fwrite(sm, file.path(OUT, "salt_parcels17_by_state.csv")); print(sm[, lapply(.SD, function(z) if (is.numeric(z)) round(z, 3) else z)], nrows = 60)
cat(sprintf("done [%.1f min]\n", el()))
