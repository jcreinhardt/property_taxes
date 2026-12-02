# Itemiser status and SALT-cap burden for every ACS household head, 2012-2021 (2010 PUMAs), calibrated to the SOI (2026-11-06).
# Index under 2017 law: state income tax (TAXSIM, build/acs/02) + w_pt x property tax (ACS bins; top-coded >= $10k replaced by
# max(10k, PUMA effective rate x house value)) + w_mi x mortgage interest (build/acs/03, $1m balance cap) - standard deduction
# (filing status from marital status / children, 65+ additions). Households are ranked on the index within PUMA x AGI stub x
# year and the top share equal to the TY2016 SOI itemiser share of that PUMA x stub (state x stub where the PUMA cell has
# < 1,000 returns) is called an itemiser: "would itemise under 2017 law", fixed TY2016 shares in every year.
# Weights (w_pt, w_mi) are chosen on a grid so that, among imputed 2016 itemisers, the shares with property tax, mortgage
# interest and state income tax by stub match the SOI shares of itemisers claiming each (ZIP file, national); equal weights
# (the plain sum) and the uncalibrated rule (index > 0) are kept for comparison.
# Cap burden (2018 law, arithmetic, no AMT / credits): lost deduction = max(std18, SALT + MI18 + charity) - max(std18,
# min(SALT, 10k) + MI18 + charity) for imputed itemisers (charity = SOI 2016 state x stub mean per itemiser), x the 2018
# federal marginal rate on AGI - deductions; dcap_y = burden in % of AGI; ntr_d = change in log(1 - average tax rate).
# Checked against the TAXSIM run of build/exposure/06 (2016 owner heads). Output: data/built/acs_itemizer/heads.parquet.
suppressPackageStartupMessages({library(data.table); library(duckdb); library(usincometaxes)})
pq_write <- function(x, f) { con <- dbConnect(duckdb::duckdb()); duckdb_register(con, "x", x); dbExecute(con, sprintf("COPY x TO '%s' (FORMAT parquet)", f)); dbDisconnect(con, shutdown = TRUE) }
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); BUILT <- file.path(DATA, "built/acs_itemizer")
YEARS <- 2012:2021; MIN_RET <- 1000
fips_ab <- unique(as.data.table(tigris::fips_codes)[, .(statefip = as.integer(state_code), ab = state)])[statefip <= 56]

# ---- 1. heads --------------------------------------------------------------------------------------------------------------
con <- db_open("database.db")
hh <- dq(sprintf("SELECT h.year, h.serial, h.hhwt, h.statefip, h.puma, h.age, h.marst, h.nchild, h.ownershp, h.valueh, h.proptx99, h.hhincome, h.educ, h.sex,
    h.migrate1, h.migplac1, h.migpuma1, h.migpumanow, h.imp_stateinctax sit0, h.imp_proptx, h.imp_mort_interest mi, h.imp_loan_balance bal,
    CASE WHEN h.inctot = 9999999 THEN 0 ELSE h.inctot END inc_h, CASE WHEN h.incwage = 9999999 THEN 0 ELSE h.incwage END wage_h, s.sage, s.inc_s, s.wage_s
  FROM acs_microdata h LEFT JOIN (SELECT year, serial, min(age) sage, sum(CASE WHEN inctot = 9999999 THEN 0 ELSE inctot END) inc_s,
    sum(CASE WHEN incwage = 9999999 THEN 0 ELSE incwage END) wage_s
    FROM acs_microdata WHERE relate = 2 AND year BETWEEN %d AND %d GROUP BY 1, 2) s USING (year, serial)
  WHERE h.year BETWEEN %d AND %d AND h.pernum = 1 AND h.gq IN (1, 2) AND h.statefip <= 56 AND h.age >= 18", min(YEARS), max(YEARS), min(YEARS), max(YEARS)), con)
dbDisconnect(con, shutdown = TRUE)
cat("heads:", nrow(hh), "\n")
hh[, `:=`(puma5 = sprintf("%02d%05d", statefip, puma), married = marst == 1L)]
hh[, fstatus := fifelse(married, "MFJ", fifelse(nchild > 0, "HoH", "Single"))]
hh[, agi := inc_h + fifelse(married, fcoalesce(inc_s, 0), 0)]
cpi <- c(`2012` = 229.594, `2013` = 232.957, `2014` = 236.736, `2015` = 237.017, `2016` = 240.007, `2017` = 245.120, `2018` = 251.107, `2019` = 255.657, `2020` = 258.811, `2021` = 270.970)   # CPI-U annual
hh[, agi16 := agi * 240.007 / cpi[as.character(year)]]
cutp <- c(-Inf, 25e3, 50e3, 75e3, 100e3, 200e3, 500e3, 1e6, Inf)
hh[, stub := cut(agi16, cutp, labels = FALSE, right = FALSE)]              # 1..8 in 2016 dollars; SOI ZIP stubs 1..6 = 1..5, 6 = 6-8
hh[, stub_nom := cut(agi, cutp, labels = FALSE, right = FALSE)]
hh[, stub6 := pmin(stub, 6L)]
n65 <- hh[, as.integer(age >= 65) + fifelse(married, as.integer(fcoalesce(as.numeric(sage), 0) >= 65), 0L)]
hh[, std17 := c(MFJ = 12700, HoH = 9350, Single = 6350)[fstatus] + n65 * fifelse(married, 1250, 1550)]
hh[, std18 := c(MFJ = 24000, HoH = 18000, Single = 12000)[fstatus] + n65 * fifelse(married, 1300, 1600)]
# components
pr <- fread(file.path(DATA, "built/exposure/simulated_instrument_puma.csv"), colClasses = list(character = "puma5"))[, .(puma5, rate)]
hh <- merge(hh, pr, by = "puma5", all.x = TRUE); hh[, rate := fcoalesce(rate, median(rate, na.rm = TRUE)), by = statefip]
hh[, sit := pmax(0, fcoalesce(sit0, 0))]
hh[, pt := fifelse(ownershp == 1L, fifelse(proptx99 >= 69L, pmax(10000, rate * valueh), fcoalesce(imp_proptx, 0)), 0)]
hh[, `:=`(mi = fcoalesce(mi, 0), bal = fcoalesce(bal, 0))]
hh[, `:=`(mi17 = fifelse(bal > 1e6, mi * 1e6 / bal, mi), mi18 = fifelse(bal > 7.5e5, mi * 7.5e5 / bal, mi))]
# state income tax from TAXSIM (each year's law; wages, non-wage income, dependents, ages, property tax and mortgage interest
# for state itemisation) replaces the wage-only interpolation of build/acs/02; cached in taxsim_sit.parquet
f_tx <- file.path(BUILT, "taxsim_sit.parquet")
if (!file.exists(f_tx)) {
  tx_in <- hh[, .(taxsimid = .I, year = as.integer(year), state = fips_ab$ab[match(statefip, fips_ab$statefip)], mstat = fifelse(married, "married, jointly", fifelse(nchild > 0, "head of household", "single")),
    page = as.integer(age), sage = fifelse(married, as.integer(fcoalesce(as.numeric(sage), as.numeric(age))), 0L), depx = pmin(nchild, 9L), pwages = pmax(0, wage_h),
    swages = fifelse(married, pmax(0, fcoalesce(wage_s, 0)), 0), proptax = pt, mortgage = mi17)]
  tx_in[, otherprop := pmax(0, hh$agi - pwages - swages)]
  tx_in[, `:=`(age1 = fifelse(depx >= 1, 10L, 0L), age2 = fifelse(depx >= 2, 10L, 0L), age3 = fifelse(depx >= 3, 10L, 0L))]
  chunks <- split(seq_len(nrow(tx_in)), ceiling(seq_len(nrow(tx_in)) / 250000))
  res <- rbindlist(lapply(seq_along(chunks), function(i) { cat("TAXSIM chunk", i, "of", length(chunks), format(Sys.time(), "%H:%M"), "\n")
    r <- as.data.table(taxsim_calculate_taxes(as.data.frame(tx_in[chunks[[i]]]), return_all_information = FALSE)); r[, .(taxsimid, siitax, fiitax, frate)] }))
  res <- merge(hh[, .(taxsimid = .I, year, serial)], res, by = "taxsimid")[, -"taxsimid"]; pq_write(res, f_tx); rm(tx_in, res); gc() }
hh <- merge(hh, dq(sprintf("SELECT year, serial, siitax, fiitax, frate FROM read_parquet('%s')", f_tx)), by = c("year", "serial"), all.x = TRUE)
hh[, sit_interp := sit]; hh[, sit := pmax(0, fcoalesce(siitax, sit_interp))]
cat("state income tax: TAXSIM vs interpolated, 2016, by stub (means $; corr):\n")
print(hh[year == 2016, .(n = .N, taxsim = round(weighted.mean(sit, hhwt)), interp = round(weighted.mean(sit_interp, hhwt)), corr = round(cor(sit, sit_interp), 3)), by = stub][order(stub)])
hh[, salt := sit + pt]
hh[, item_rule := as.integer(salt + mi17 > std17)]                                   # uncalibrated rule, as build/acs/03

# ---- 2. SOI shares: PUMA x stub TY2016, state x stub fallback; charity per itemiser -----------------------------------------
pz <- fread(file.path(BUILT, "soi_puma_stub.csv"), colClasses = list(character = "puma5"))[year == 2016]
st <- fread(file.path(BUILT, "soi_state_stub.csv"))[year == 2016]
st <- st[, .(statefip = as.integer(state), stub6 = agi_stub, sh_state = n_item / returns, ch_state = 1000 * a_ch / pmax(n_item, 1))]
pz <- pz[, .(puma5, stub6 = agi_stub, ret_puma = returns, sh_puma = sh_item, ch_puma = 1000 * a_ch / pmax(n_item, 1))]
hh <- merge(hh, pz, by = c("puma5", "stub6"), all.x = TRUE)
hh <- merge(hh, st, by = c("statefip", "stub6"), all.x = TRUE)
hh[, sh := fifelse(!is.na(ret_puma) & ret_puma >= MIN_RET, sh_puma, sh_state)]
hh[, ch := fifelse(!is.na(ret_puma) & ret_puma >= MIN_RET, ch_puma, ch_state)]
cat("share of heads calibrated at PUMA level:", round(weighted.mean(!is.na(hh$ret_puma) & hh$ret_puma >= MIN_RET, hh$hhwt), 3), "| by stub:\n")
print(hh[, .(puma_level = round(weighted.mean(!is.na(ret_puma) & ret_puma >= MIN_RET, hhwt), 3)), by = stub6][order(stub6)])

# ---- 3. rank-calibrated itemiser indicator ---------------------------------------------------------------------------------
rank_item <- function(d, w_pt, w_mi) {           # d: year, puma5, stub6, hhwt, sit, pt, mi17, std17, sh -> integer indicator
  idx <- d$sit + w_pt * d$pt + w_mi * d$mi17 - d$std17
  o <- order(d$year, d$puma5, d$stub6, -idx)
  g <- paste(d$year, d$puma5, d$stub6)[o]
  cw <- ave(d$hhwt[o], g, FUN = cumsum) / ave(d$hhwt[o], g, FUN = sum)
  first <- !duplicated(g)
  it <- integer(nrow(d)); it[o] <- as.integer((cw <= d$sh[o] | (first & d$sh[o] > 0)) & d$sh[o] > 0)
  it }
# SOI claimant shares among itemisers by stub (ZIP file 2016, national) as the calibration target for the weights
tg <- fread(file.path(BUILT, "soi_puma_stub.csv"))[year == 2016, .(pt = sum(n_pt) / sum(n_item), mi = sum(n_mi) / sum(n_item), sit = sum(n_sit) / sum(n_item)), by = .(stub6 = agi_stub)][order(stub6)]
h16 <- hh[year == 2016]
grid <- CJ(w_pt = c(0.2, 0.3, 0.4, 0.5, 0.65, 0.8, 1, 1.25, 1.5, 2), w_mi = c(0.2, 0.3, 0.4, 0.5, 0.65, 0.8, 1, 1.25, 1.5, 2))
mom <- function(d, it) d[it == 1L, .(pt = weighted.mean(pt > 0, hhwt), mi = weighted.mean(mi17 > 0, hhwt), sit = weighted.mean(sit > 0, hhwt)), by = stub6][order(stub6)]
grid[, loss := NA_real_]
for (i in seq_len(nrow(grid))) { m <- mom(h16, rank_item(h16, grid$w_pt[i], grid$w_mi[i])); m <- merge(m, tg, by = "stub6", suffixes = c("", "_soi"))[stub6 >= 2]
  grid$loss[i] <- m[, sum((pt - pt_soi)^2 + (mi - mi_soi)^2 + (sit - sit_soi)^2)] }
best <- grid[which.min(loss)]; cat("weights grid (loss = sum of squared claimant-share gaps, stubs 2-6):\n"); print(dcast(grid, w_pt ~ w_mi, value.var = "loss")[, lapply(.SD, \(x) if (is.numeric(x)) round(x, 4) else x)])
cat("chosen: w_pt =", best$w_pt, "w_mi =", best$w_mi, "| loss", round(best$loss, 4), "| equal weights loss", round(grid[w_pt == 1 & w_mi == 1, loss], 4), "\n")
hh[, item17 := rank_item(hh, best$w_pt, best$w_mi)]
hh[, item17_eq := rank_item(hh, 1, 1)]
hh[, idx := sit + best$w_pt * pt + best$w_mi * mi17 - std17]

# ---- 4. cap burden under 2018 law (arithmetic) -------------------------------------------------------------------------------
hh[, ch := fifelse(item17 == 1L, fcoalesce(ch, 0), 0)]
hh[, ded18nc := fifelse(item17 == 1L, pmax(std18, salt + mi18 + ch), std18)]
hh[, ded18c := fifelse(item17 == 1L, pmax(std18, pmin(salt, 10000) + mi18 + ch), std18)]
hh[, lost := ded18nc - ded18c]
br <- list(Single = c(9525, 38700, 82500, 157500, 200000, 500000), MFJ = c(19050, 77400, 165000, 315000, 400000, 600000), HoH = c(13600, 51800, 82500, 157500, 200000, 500000))
rt <- c(.10, .12, .22, .24, .32, .35, .37)
tax18 <- function(ti, fs) { out <- numeric(length(ti)); mtr <- numeric(length(ti))
  for (f in names(br)) { k <- fs == f; b <- c(0, br[[f]], Inf); t <- pmax(ti[k], 0)
    tx <- rowSums(sapply(seq_along(rt), \(j) rt[j] * pmax(0, pmin(t, b[j + 1]) - b[j]))); out[k] <- tx
    mtr[k] <- fifelse(t > 0, rt[pmax(findInterval(t, b, left.open = TRUE), 1L)], 0) }
  list(tax = out, mtr = mtr) }
tx <- tax18(hh$agi - hh$ded18nc, hh$fstatus); hh[, `:=`(fed18 = tx$tax, mtr18 = tx$mtr)]
hh[, dcap := lost * mtr18]; hh[, bind := as.integer(dcap > 0)]
hh[, Y := pmax(agi, 1)]
hh[, dcap_y := 100 * dcap / Y]
hh[, ntr_d := 100 * (log(pmax(1 - (fed18 + sit + dcap) / Y, 0.05)) - log(pmax(1 - (fed18 + sit) / Y, 0.05)))]   # % change in net-of-tax rate
hh[, salt_y := 100 * salt / Y]
# the same burden with the equal-weight (plain sum) itemiser indicator, for robustness
hh[, ch_eq := fifelse(item17_eq == 1L, fcoalesce(ch_puma, ch_state, 0), 0)]
hh[, lost_eq := fifelse(item17_eq == 1L, pmax(std18, salt + mi18 + ch_eq) - pmax(std18, pmin(salt, 10000) + mi18 + ch_eq), 0)]
hh[, dcap_eq := lost_eq * tax18(agi - fifelse(item17_eq == 1L, pmax(std18, salt + mi18 + ch_eq), std18), fstatus)$mtr]
hh[, `:=`(bind_eq = as.integer(dcap_eq > 0), dcap_y_eq = 100 * dcap_eq / Y)]
hh[, ntr_d_eq := 100 * (log(pmax(1 - (fed18 + sit + dcap_eq) / Y, 0.05)) - log(pmax(1 - (fed18 + sit) / Y, 0.05)))]
# TAXSIM check, 2016 owner heads (build/exposure/06: dcap = fed 2018 law - 2018 law without the cap, itemisation by TAXSIM)
z1 <- dq(sprintf("SELECT serial, dcap tx_dcap, bind tx_bind, it17 tx_it17 FROM read_parquet('%s')", file.path(DATA, "built/exposure/taxsim_z1.parquet")))
ck <- merge(hh[year == 2016], z1, by = "serial")

# ---- 5. write and report ----------------------------------------------------------------------------------------------------
keep <- c("year", "serial", "hhwt", "statefip", "puma5", "age", "sex", "educ", "married", "fstatus", "nchild", "ownershp", "migrate1", "migplac1", "migpuma1", "migpumanow",
          "agi", "agi16", "stub", "stub_nom", "stub6", "hhincome", "valueh", "sit", "pt", "mi17", "mi18", "ch", "salt", "std17", "std18", "idx", "sh", "item_rule", "item17", "item17_eq",
          "sit_interp", "fiitax", "frate", "lost", "mtr18", "fed18", "dcap", "bind", "dcap_y", "ntr_d", "salt_y", "dcap_eq", "bind_eq", "dcap_y_eq", "ntr_d_eq")
cx <- db_mem(); duckdb_register(cx, "hh", hh[, ..keep]); dbExecute(cx, sprintf("COPY hh TO '%s' (FORMAT parquet)", file.path(BUILT, "heads.parquet"))); dbDisconnect(cx, shutdown = TRUE)

sink(file.path(OUT, "02_impute_itemizers.txt"), split = TRUE)
cat("ACS household heads 2012-2021 (2010 PUMAs), n =", nrow(hh), "; weights hhwt. Chosen index weights: w_pt =", best$w_pt, ", w_mi =", best$w_mi, "\n\n")
cat("== Itemiser share by year: SOI-calibrated (2017 law, TY2016 shares) vs uncalibrated rule vs SOI actual (state file, all stubs) ==\n")
sa <- fread(file.path(BUILT, "soi_state_stub.csv"))[, .(soi_actual = sum(n_item) / sum(returns)), by = year]
print(merge(hh[, .(calibrated = weighted.mean(item17, hhwt), rule = weighted.mean(item_rule, hhwt), bind = weighted.mean(bind, hhwt), dcap_mean = weighted.mean(dcap, hhwt)), by = year], sa, by = "year")[order(year)][, lapply(.SD, round, 3)])
cat("\n== Check: same-year SOI shares on nominal stubs (pre-2018 years), household share ==\n")
pzy <- fread(file.path(BUILT, "soi_puma_stub.csv"), colClasses = list(character = "puma5"))[year <= 2017, .(puma5, year, stub6 = agi_stub, ret_y = returns, sh_y = sh_item)]
sty <- fread(file.path(BUILT, "soi_state_stub.csv"))[year <= 2017, .(statefip = as.integer(state), year, stub6 = agi_stub, sh_sty = n_item / returns)]
hy <- merge(merge(hh[year <= 2017, .(year, puma5, statefip, stub6 = pmin(stub_nom, 6L), hhwt, sit, pt, mi17, std17)], pzy, by = c("puma5", "year", "stub6"), all.x = TRUE), sty, by = c("statefip", "year", "stub6"), all.x = TRUE)
hy[, sh := fifelse(!is.na(ret_y) & ret_y >= MIN_RET, sh_y, sh_sty)]; hy[, it := rank_item(hy, best$w_pt, best$w_mi)]
print(hy[, .(same_year_nominal = round(weighted.mean(it, hhwt), 3)), by = year][order(year)])
cat("\n== 2016: by stub, imputed itemisers' claimant shares (pt, mi, sit) vs SOI; mean amounts among claimants ($) vs SOI ZIP file ==\n")
m16 <- hh[year == 2016 & item17 == 1L, .(n = .N, pt = weighted.mean(pt > 0, hhwt), mi = weighted.mean(mi17 > 0, hhwt), sit = weighted.mean(sit > 0, hhwt),
  a_pt = weighted.mean(pt[pt > 0], hhwt[pt > 0]), a_mi = weighted.mean(mi17[mi17 > 0], hhwt[mi17 > 0]), a_sit = weighted.mean(sit[sit > 0], hhwt[sit > 0]), a_salt = weighted.mean(salt, hhwt)), by = stub6][order(stub6)]
soi16 <- fread(file.path(BUILT, "soi_puma_stub.csv"))[year == 2016, .(pt_soi = sum(n_pt) / sum(n_item), mi_soi = sum(n_mi) / sum(n_item), sit_soi = sum(n_sit) / sum(n_item),
  a_pt_soi = 1000 * sum(a_pt) / sum(n_pt), a_mi_soi = 1000 * sum(a_mi) / sum(n_mi), a_sit_soi = 1000 * sum(a_sit) / sum(n_sit), a_salt_soi = 1000 * sum(a_salt) / sum(n_item)), by = .(stub6 = agi_stub)]
print(merge(m16, soi16, by = "stub6")[, lapply(.SD, \(x) round(x, 2))])
cat("\n== 2016: the same with equal weights (plain sum) ==\n")
print(hh[year == 2016 & item17_eq == 1L, .(pt = weighted.mean(pt > 0, hhwt), mi = weighted.mean(mi17 > 0, hhwt), sit = weighted.mean(sit > 0, hhwt)), by = stub6][order(stub6)][, lapply(.SD, round, 3)])
cat("\n== Cap burden: calibrated vs equal-weight index, 2016: share bitten, mean burden, agreement, correlation ==\n")
print(hh[year == 2016, .(bind = weighted.mean(bind, hhwt), bind_eq = weighted.mean(bind_eq, hhwt), dcap = weighted.mean(dcap, hhwt), dcap_eq = weighted.mean(dcap_eq, hhwt), agree = weighted.mean(bind == bind_eq, hhwt), corr = cor(dcap, dcap_eq))][, lapply(.SD, round, 3)])
cat("\n== Agreement of the three itemiser definitions, 2016 (weighted shares) ==\n")
print(hh[year == 2016, .(cal_vs_eq = weighted.mean(item17 == item17_eq, hhwt), cal_vs_rule = weighted.mean(item17 == item_rule, hhwt), eq_vs_rule = weighted.mean(item17_eq == item_rule, hhwt))][, lapply(.SD, round, 3)])
cat("\n== Cap burden 2016 (arithmetic) vs TAXSIM (build/exposure/06), owner heads matched:", nrow(ck), "==\n")
print(ck[, .(bind_arith = weighted.mean(bind, hhwt), bind_taxsim = weighted.mean(tx_bind, hhwt), it17_cal = weighted.mean(item17, hhwt), it17_taxsim = weighted.mean(tx_it17, hhwt),
             dcap_arith = weighted.mean(dcap, hhwt), dcap_taxsim = weighted.mean(tx_dcap, hhwt), corr_dcap = cor(dcap, tx_dcap), agree_bind = weighted.mean(bind == tx_bind, hhwt))][, lapply(.SD, round, 3)])
cat("by stub:\n"); print(ck[, .(n = .N, bind_arith = weighted.mean(bind, hhwt), bind_taxsim = weighted.mean(tx_bind, hhwt), dcap_arith = weighted.mean(dcap, hhwt), dcap_taxsim = weighted.mean(tx_dcap, hhwt), corr = cor(dcap, tx_dcap)), by = stub][order(stub)][, lapply(.SD, round, 3)])
cat("\n== 2016 by state: imputed itemiser share, share bitten by the cap, mean burden ($ / % of AGI), mean change in log net-of-tax rate (%) ==\n")
bs <- hh[year == 2016, .(n = .N, item = weighted.mean(item17, hhwt), bind = weighted.mean(bind, hhwt), dcap = weighted.mean(dcap, hhwt), dcap_y = weighted.mean(dcap_y, hhwt), ntr_d = weighted.mean(ntr_d, hhwt)), by = statefip]
bs <- merge(bs, fips_ab, by = "statefip")[order(-dcap)]; print(bs[, .(ab, n, item = round(item, 3), bind = round(bind, 3), dcap = round(dcap), dcap_y = round(dcap_y, 3), ntr_d = round(ntr_d, 3))], nrows = 60)
cat("\n== 2016 by stub: share bitten, mean burden among bitten, ntr_d among bitten ==\n")
print(hh[year == 2016, .(n = .N, item = weighted.mean(item17, hhwt), bind = weighted.mean(bind, hhwt), dcap_bitten = weighted.mean(dcap[bind == 1], hhwt[bind == 1]), dcap_y_bitten = weighted.mean(dcap_y[bind == 1], hhwt[bind == 1]), ntr_d_bitten = weighted.mean(ntr_d[bind == 1], hhwt[bind == 1])), by = stub][order(stub)][, lapply(.SD, round, 3)])
cat("\n== Interstate movers (migrate1 = 3) vs stayers, 2016: owner share, itemiser share, bind share (destination-measured) ==\n")
print(hh[year == 2016 & migrate1 %in% 1:3, .(n = .N, owner = weighted.mean(ownershp == 1, hhwt), item = weighted.mean(item17, hhwt), bind = weighted.mean(bind, hhwt), agi = weighted.mean(agi, hhwt)), by = .(mover = migrate1 == 3)][, lapply(.SD, round, 3)])
sink()
fwrite(grid, file.path(OUT, "02_weights_grid.csv"))
