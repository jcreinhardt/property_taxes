# Shared builders for the SOI state-level migration work (sourced by designs/exposure_did/20-22; 2026-11-06).
# soi_state_panels() returns list(st, dy, ht2):
#   st  : state x year 2012-2022 (y = second file year of state{out,in}flow(y-1)(y).csv, i.e. the address change between the
#         TY(y-1) and TY(y) returns, moves during ~y): non-migrants, out-of-state and in-from-other-state returns (n1),
#         exemptions (n2) and AGI ($k) of each group, flows to the nine no-income-tax states; Historic Table 2 at TY = y
#         (returns, AGI, federal income tax after credits A06500, itemizers, SALT income / total deductions, returns with
#         AGI >= 200k / 500k / 1m); effective state income tax rate (STC collections / AGI, build/exposure/07) and the
#         net-of-deduction rate r_net and the 2016->18 treatments D_sub, D_z1 of designs/exposure_did/19.
#   dy  : directed state pairs x year (build/soi/10, y = y2): n1, n2, agi, the reverse flow, Diop & Green's SALT measure
#         (itemized state+local income tax / AGI, TY y-1 = the return before the move) time-varying and fixed at TY2017.
#   ht2 : Historic Table 2 by state x TY x AGI stub (stub 0 = all; 8 = 200-500k, 9 = 500k-1m, 10 = 1m+).
# Groups: H6 = Diop & Green's high-SALT six (CA NY CT PA MA IL); B4 = CA NY FL TX; NIT = the nine no-income-tax states.
# 50 states; DC and foreign excluded everywhere.
# TIMING NOTE (2026-12-10, notebook/2026-12-10-mw-flow-to-stock): the IRS migration guides say file YYZZ pairs returns
#   *received* in 20YY and 20ZZ, i.e. mostly TY(YY-1) -> TY(ZZ-1). So file y is the address change TY(y-2) -> TY(y-1)
#   (1819 = TY2017 -> TY2018), one year earlier than the description above; the data agree (state dlog returns TY t-1 -> t
#   correlate 0.61 with file t+1's net migration rate, 0.55 with file t's). Historic Table 2 is still merged at TY = y and
#   the "TY y-1" of the Diop & Green measure is the return after the move; the code here is unchanged.
suppressPackageStartupMessages({library(data.table); library(readxl)})
H6 <- c(6L, 36L, 9L, 42L, 25L, 17L); B4 <- c(6L, 36L, 12L, 48L); NIT <- c(2L, 12L, 32L, 33L, 46L, 47L, 48L, 53L, 56L)
FIPS_AB <- {x <- data.table(s = c(1,2,4,5,6,8,9,10,12,13,15,16,17,18,19,20,21,22,23,24,25,26,27,28,29,30,31,32,33,34,35,36,37,38,39,40,41,42,44,45,46,47,48,49,50,51,53,54,55,56), st = state.abb); x[, s := as.integer(s)]; x}
soi_state_panels <- function() {
  M <- file.path(DATA, "SOI/migration_state"); R <- file.path(DATA, "SOI/state_returns"); OUTC <- file.path(OUTPUT, "designs/exposure_did")
  rd <- \(kind, yy) { x <- fread(file.path(M, sprintf("state%s%02d%02d.csv", kind, yy - 1, yy)), colClasses = "character", encoding = "Latin-1"); setnames(x, tolower(names(x))); x[, y := 2000L + yy][] }
  st <- rbindlist(lapply(12:22, \(yy) { o <- rd("outflow", yy); i <- rd("inflow", yy)
    o[, `:=`(s = as.integer(y1_statefips), d = as.integer(y2_statefips))]; i[, `:=`(s = as.integer(y2_statefips), d = as.integer(y1_statefips))]
    stay <- o[d == s & grepl("Non-migrants", y2_state_name), .(s, y, nonmig = as.numeric(n1), n2_stay = as.numeric(n2), agi_stay = as.numeric(agi))]
    out  <- o[d == 97 & grepl("Migration.US$", y2_state_name), .(s, out = as.numeric(n1), n2_out = as.numeric(n2), agi_out = as.numeric(agi))]   # 1112/1213 lack the hyphen
    inn  <- i[d == 97 & grepl("Migration.US$", y1_state_name), .(s, inn = as.numeric(n1), n2_in = as.numeric(n2), agi_in = as.numeric(agi))]
    nit  <- o[d %in% NIT & d != s, .(out_nit = sum(as.numeric(n1)), agi_out_nit = sum(as.numeric(agi))), by = s]
    Reduce(\(a, b) merge(a, b, by = "s", all.x = TRUE), list(stay, out, inn, nit)) }))[s <= 56 & s != 11]
  st[is.na(out_nit), `:=`(out_nit = 0, agi_out_nit = 0)]
  # Historic Table 2 by AGI stub, TY2012-2022
  ht2 <- rbindlist(lapply(2012:2022, \(ty) { f <- list.files(R, sprintf("^%02din5[45]cm.*\\.(csv|xlsx)$", ty - 2000), full.names = TRUE); stopifnot(length(f) == 1)
    x <- if (grepl("xlsx$", f)) as.data.table(read_excel(f)) else fread(f); setnames(x, toupper(names(x)))
    num <- c("N1", "A00100", "A06500", "N04470", "A18425", "A18300"); x[, (num) := lapply(.SD, \(v) as.numeric(gsub(",", "", as.character(v)))), .SDcols = num]
    x[STATE %in% state.abb, .(ty = ty, st = STATE, stub = as.integer(AGI_STUB), n1 = N1, agi = A00100, fedtax = A06500, n_item = N04470, salt_inc = A18425, salt_tot = A18300)] }))
  ht2 <- merge(ht2, FIPS_AB, by = "st")
  tot <- ht2[stub == 0, .(s, y = ty, ret = n1, agi_ty = agi, fedtax, n_item, salt_inc, salt_tot)]
  top <- dcast(ht2[stub >= 8, .(s, y = ty, stub, n1, agi)], s + y ~ stub, value.var = c("n1", "agi"))
  setnames(top, c("n1_8", "n1_9", "n1_10", "agi_8", "agi_9", "agi_10"), c("n_200k", "n_500k", "n_1m", "agi_200k", "agi_500k", "agi_1m"))
  st <- merge(st, tot, by = c("s", "y")); st <- merge(st, top, by = c("s", "y")); st <- merge(st, FIPS_AB, by = "s")
  st[, `:=`(salt = salt_inc / agi_ty, salt_t = salt_tot / agi_ty, item = n_item / ret, atr_fed = fedtax / agi_ty)]
  rt <- fread(file.path(DATA, "built/exposure/state_income_tax_rates.csv"))[, .(s, y, eff_stc)]
  st <- merge(st, rt, by = c("s", "y"))
  rn <- fread(file.path(OUTC, "c19_net_rate_change_rates.csv"))[, .(s, y = ty, dd, sub, r_net)]
  st <- merge(st, rn, by = c("s", "y"))
  tr <- fread(file.path(OUTC, "c19_net_rate_change_treat.csv"))[, .(s, D_sub, D_z1, D_net, returns16)]
  st <- merge(st, tr, by = "s")
  st[, `:=`(high6 = as.integer(s %in% H6), big4 = s %in% B4, base = nonmig + out)]
  st <- merge(st, st[y == 2016, .(s, w = base, item16 = item, atr16 = atr_fed + eff_stc / 100)], by = "s")
  stopifnot(st[, uniqueN(s)] == 50, st[, .N] == 50 * 11)
  # dyads
  dy <- fread(file.path(DATA, "built/soi/state_dyads.csv"))[o <= 56 & o != 11 & d <= 56 & d != 11, .(o, d, y = y2, n1, n2, agi)]
  dy[n1 < 0, `:=`(n1 = NA_real_, n2 = NA_real_, agi = NA_real_)]                       # 69 dyad-years suppressed (< 20 returns, -1 in the source), all among small states
  dy <- merge(dy, dy[, .(o = d, d = o, y, n1_rev = n1, agi_rev = agi)], by = c("o", "d", "y"))
  sp <- fread(file.path(DATA, "built/exposure/soi_state_salt_panel.csv"))[st != "DC", .(s = fips, ty, salt = salt_inc / agi, ret = n1, agi_ty = agi)]   # TY2011-2022
  dy <- merge(dy, sp[, .(o = s, y = ty + 1L, salt_o = salt, lret_o = log(ret), linc_o = log(agi_ty / ret))], by = c("o", "y"))     # TY y-1: the return before the move
  dy <- merge(dy, sp[, .(d = s, y = ty + 1L, salt_d = salt, lret_d = log(ret), linc_d = log(agi_ty / ret))], by = c("d", "y"))
  sp <- rbind(sp[, .(s, y = ty, salt)], st[, .(s, y, salt)])[, .SD[1], by = .(s, y)]
  dy <- merge(dy, sp[y == 2017, .(o = s, salt17_o = salt)], by = "o"); dy <- merge(dy, sp[y == 2017, .(d = s, salt17_d = salt)], by = "d")
  dy <- merge(dy, st[, .(o = s, y, nonmig_o = nonmig, w_o = w)], by = c("o", "y"))
  dy[, `:=`(dyad = paste(o, d), high6 = as.integer(o %in% H6), dsalt = salt_o - salt_d, dsalt17 = salt17_o - salt17_d,
            out_k = n1 / 1e3, net_k = (n1 - n1_rev) / 1e3, l_out = log(n1), lodds = log(n1 / nonmig_o), out_r = 1e3 * n1 / w_o, net_r = 1e3 * (n1 - n1_rev) / w_o,
            big_o = o %in% B4, big_d = d %in% B4)]
  dy[, grp := fcase(big_o & big_d, "among CA NY FL TX", big_o | big_d, "big four <-> other 46", default = "among the other 46")]
  dy[, smp_strict := !(big_o & big_d)][, smp_broad := !(big_o | big_d)]
  stopifnot(dy[, .N] == 2450 * 11, dy[is.na(net_k), .N] <= 150)
  list(st = st[order(s, y)], dy = dy[order(o, d, y)], ht2 = ht2) }
# event-study helpers: coefficient table of i(y, x, ref = 2017) with the reference row added, and the post-period summaries
es_tab <- function(m, extra = list(), vc = NULL) {
  ct <- as.data.table(coeftable(m, vcov = vc), keep.rownames = "t")[grepl("^y::", t)][, .(y = as.integer(sub("y::(\\d+):.*", "\\1", t)), b = Estimate, se = `Std. Error`)]
  ct <- rbind(ct, data.table(y = 2017L, b = 0, se = 0))[order(y)]
  for (k in names(extra)) ct[, (k) := extra[[k]]]
  ct }
es_summ <- function(z, by) { r <- z[, { l <- lm(b ~ y, data.frame(b = b[y <= 2017], y = y[y <= 2017])); a <- coef(l)[1]; g <- coef(l)[2]
  .(pre = mean(b[y %in% 2013:2016]), p1819 = mean(b[y %in% 2018:2019]), p2022 = mean(b[y %in% 2020:2022]),
    se1819 = sqrt(mean(se[y %in% 2018:2019]^2)), se2022 = sqrt(mean(se[y %in% 2020:2022]^2)), slope = g,
    dt1819 = mean(b[y %in% 2018:2019]) - (a + g * 2018.5), dt2022 = mean(b[y %in% 2020:2022]) - (a + g * 2021)) }, by = by]
  r[, `:=`(d1819 = p1819 - pre, d2022 = p2022 - pre)][] }   # d = post mean minus the 2013-16 mean; dt = post mean minus the 2012-17 linear trend extrapolated
