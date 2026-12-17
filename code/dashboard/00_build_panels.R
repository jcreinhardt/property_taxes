# Panels for the event-study dashboard (code/dashboard/app.R; user, 2026-12-11): one set of files per unit (state, county, ZIP) so the
# app only merges and regresses. Run once from the repository root after the builds it reads; ~2 min.
#   units_<unit>.rds    one row per unit: id, statefips, state, cfips (county; ZIP: main county by HUD residential share), treatment
#                       (dN18 = log((100 - tau18) / (100 - tau17)), dtau18 = tau18 - tau17, post-itemisation state income tax rate),
#                       w16 (2016 returns), l_mean16 (2016 log mean AGI per return), 2017 age shares (a20_24 ... a75p, % of population),
#                       flags fltx (Florida or Texas), cov10 (county's ZIP-observed itemized state and local income tax deduction within
#                       10% of the county total in TY2017 and TY2018, validation/soi/04), nocens (that deduction starred in no AGI class
#                       above $1 in TY2017-18, county files); for ZIPs the flags of the main county; NA at the state level;
#                       border (the county's, or the ZIP's own ZCTA's, polygon within 1 km of a shared state land boundary, build/geo/12;
#                       ZIPs without a ZCTA FALSE; NA at the state level).
#   controls_<unit>.rds unit x year: l_pay (log QCEW average annual pay at t; ZIP: main county; state: state total wages / employment),
#                       dlog_pay (its year-on-year change, %).
#   outcomes_<unit>.rds unit x year x outcome (long): ret_level (returns, thousands), l_ret, l_pers (log returns, log people N2),
#                       ret_c* (log returns by AGI class), src_* (log income by source). TY2011-2022.
# Sources: state and county from the county files (build/soi/19; the state rows are the files' state blocks); ZIP from the ZIP files
#   (classes build/soi/27, income by source zpallnoagi). Classes: state / county $1-10k ... $200k+ (under $1 left out; 2011's $1-25k class
#   dropped, so the two lowest classes start in 2012); ZIP $1-25k ... $200k+, ZIPs where the class and the class above have returns in all
#   12 years (top class: itself), as designs/acs_itemizer/55. Starred, zero and non-positive values missing.
# Border flags: data/built/geo/state_border_units.csv (build/geo/12, border_1km).
# Treatment: state rates build/soi/17 (soi_taxsim_rates.csv), county build/soi/22, ZIP build/soi/26. Age shares: county build/geo/10 (state:
#   population-weighted county shares), ZIP build/geo/11 (ZCTA). Wages: build/bls/01.
# Outputs: data/built/dashboard/{units,controls,outcomes}_{state,county,zip}.rds.
suppressPackageStartupMessages({library(data.table); library(readxl)})
source("code/R/paths.R"); B <- file.path(DATA, "built"); OD <- file.path(B, "dashboard"); dir.create(OD, showWarnings = FALSE)
YRS <- 2011:2022; AGE <- c("a20_24", "a25_34", "a35_44", "a45_54", "a55_64", "a65_74", "a75p")
lg <- function(x) fifelse(!is.na(x) & x > 0, log(pmax(x, 1e-9)), NA_real_)
SRC <- c(inc = "A02650", agi = "A00100", wages = "A00200", int = "A00300", div = "A00600", cg = "A01000", bus = "A00900", pscorp = "A26270", ss = "A02500")
trt <- function(R, keys) { E <- dcast(R[year %in% 2017:2018], as.formula(paste(paste(keys, collapse = " + "), "~ year")), value.var = "tau")
  E[!is.na(`2017`) & !is.na(`2018`), c(mget(keys), list(dN18 = log((100 - `2018`) / (100 - `2017`)), dtau18 = `2018` - `2017`))] }

# ---- county files: county and state rows ---------------------------------------------------------------------------------------------
X <- fread(file.path(B, "soi/county_agi_excel.csv.gz"), select = c("year", "statefips", "state", "countyfips", "agi_stub", "N1", "N2", unname(SRC), "A01400", "A01700", "A01750", "A18425"))
X[, cls := fifelse(agi_stub == 0L, 0L, fifelse(year == 2011L, c(NA, NA, 4L, 5L, 6L, 7L, 8L)[pmax(agi_stub, 1L)], agi_stub))]
X[, pens := fifelse(year == 2018L, A01750, A01400 + A01700)]
st_fips <- unique(X[countyfips == 0L, .(statefips, state)])
outc <- function(x, id) {   # x: rows of one level (county or state rows), id: id expression already in column "id"
  tot <- x[agi_stub == 0L]
  O <- rbind(tot[, .(id, year, oid = "ret_level", y = N1 / 1e3)], tot[, .(id, year, oid = "l_ret", y = lg(N1))], tot[, .(id, year, oid = "l_pers", y = lg(N2))],
             x[cls %in% 2:8, .(id, year, oid = paste0("ret_c", cls), y = lg(N1))],
             rbindlist(lapply(c(names(SRC), "pens"), function(k) tot[, .(id, year, oid = paste0("src_", k), y = lg(get(if (k == "pens") "pens" else SRC[[k]])))])))
  O[!is.na(y)] }
C <- X[countyfips != 0L][, id := statefips * 1000L + countyfips]
S <- X[countyfips == 0L][, id := statefips]

# county flags
V <- fread(file.path(OUTPUT, "validation/soi/04_zip_vs_county_salt.csv"))[year %in% 2017:2018]
COV <- V[, .(cov10 = .N == 2L & all(!is.na(share_a18425_pct) & share_a18425_pct >= 90 & share_a18425_pct <= 110)), by = .(id = cfips)]
CEN <- C[year %in% 2017:2018 & agi_stub >= 2L, .(nocens = !any(is.na(A18425))), by = id]
BD <- fread(file.path(B, "geo/state_border_units.csv"), colClasses = list(character = "id"))[border_1km == TRUE]
BC <- BD[type == "county", as.integer(id)]; BZ <- BD[type == "zcta", as.integer(id)]

# ---- wages ------------------------------------------------------------------------------------------------------------------------------
Q <- fread(file.path(B, "bls/qcew_county_wages.csv"))[year %in% (min(YRS) - 1):max(YRS)]
QC <- Q[, .(id = statefips * 1000L + countyfips, year, l_pay = log(avg_annual_pay), dlog_pay)]
QS <- Q[, .(pay = sum(wages, na.rm = TRUE) / sum(emp, na.rm = TRUE)), by = .(statefips, year)][order(statefips, year)][, `:=`(l_pay = log(pay), dlog_pay = 100 * (log(pay) - log(shift(pay)))), by = statefips]

# ---- county -------------------------------------------------------------------------------------------------------------------------------
G <- fread(file.path(B, "geo/county_demographics_2017.csv"))[, id := statefips * 1000L + countyfips]
UC <- trt(fread(file.path(B, "soi/county_taxsim_rates.csv")), c("statefips", "countyfips", "state"))[, id := statefips * 1000L + countyfips]
UC <- merge(UC, C[year == 2016L & agi_stub == 0L & N1 > 0, .(id, w16 = N1, l_mean16 = lg(1e3 * A00100 / N1))], by = "id")
UC <- merge(UC, G[, c("id", AGE), with = FALSE], by = "id", all.x = TRUE)
UC <- merge(merge(UC, COV, by = "id", all.x = TRUE), CEN, by = "id", all.x = TRUE)
UC[, `:=`(cfips = id, fltx = state %in% c("FL", "TX"), cov10 = fcoalesce(cov10, FALSE), nocens = fcoalesce(nocens, FALSE), border = id %in% BC)]
saveRDS(UC[, c("id", "statefips", "state", "cfips", "dN18", "dtau18", "w16", "l_mean16", AGE, "fltx", "cov10", "nocens", "border"), with = FALSE], file.path(OD, "units_county.rds"))
saveRDS(QC[year %in% YRS & id %in% UC$id], file.path(OD, "controls_county.rds"))
saveRDS(outc(C[id %in% UC$id & year %in% YRS], "id"), file.path(OD, "outcomes_county.rds"))

# ---- state --------------------------------------------------------------------------------------------------------------------------------
US <- trt(fread(file.path(B, "soi/soi_taxsim_rates.csv"))[, .(state = st, year, tau)], "state")
US <- merge(US, st_fips, by = "state")[, id := statefips]
US <- merge(US, S[year == 2016L & agi_stub == 0L, .(id, w16 = N1, l_mean16 = lg(1e3 * A00100 / N1))], by = "id")
GS <- G[, lapply(.SD, function(v) sum(v * pop17) / sum(pop17)), by = statefips, .SDcols = AGE][, id := statefips][, statefips := NULL]
US <- merge(US, GS, by = "id", all.x = TRUE)
US[, `:=`(cfips = NA_integer_, fltx = state %in% c("FL", "TX"), cov10 = NA, nocens = NA, border = NA)]
saveRDS(US[, c("id", "statefips", "state", "cfips", "dN18", "dtau18", "w16", "l_mean16", AGE, "fltx", "cov10", "nocens", "border"), with = FALSE], file.path(OD, "units_state.rds"))
saveRDS(QS[year %in% YRS & statefips %in% US$id, .(id = statefips, year, l_pay, dlog_pay)], file.path(OD, "controls_state.rds"))
saveRDS(outc(S[id %in% US$id & year %in% YRS], "id"), file.path(OD, "outcomes_state.rds"))

# ---- ZIP ----------------------------------------------------------------------------------------------------------------------------------
H <- as.data.table(read_excel(file.path(DATA, "hud_zip_to_county_crosswalk.xlsx")))[order(ZIP, -RES_RATIO, -TOT_RATIO)][, .SD[1], by = ZIP][, .(zip = as.integer(ZIP), cfips = as.integer(COUNTY))]
UZ <- trt(fread(file.path(B, "soi/zip_taxsim_rates.csv.gz")), c("statefips", "state", "zip"))
NA_ <- rbindlist(lapply(YRS, function(y) { d <- fread(file.path(DATA, sprintf("SOI/zipcode_returns/%02dzpallnoagi.csv", y %% 100))); setnames(d, toupper(names(d)))
  d <- d[!ZIPCODE %in% c(0L, 99999L)]
  o <- d[, .(year = y, statefips = as.integer(STATEFIPS), zip = as.integer(ZIPCODE), N1 = as.numeric(N1), N2 = as.numeric(N2))]
  for (k in names(SRC)) set(o, j = k, value = if (SRC[[k]] %in% names(d)) as.numeric(d[[SRC[[k]]]]) else NA_real_)
  set(o, j = "pens", value = if (y == 2018L) as.numeric(d$A01750) else as.numeric(d$A01400) + as.numeric(d$A01700))
  o }), fill = TRUE)
NA_[, id := statefips * 100000L + zip]
UZ[, id := statefips * 100000L + zip]
UZ <- merge(UZ, NA_[year == 2016L & N1 > 0 & agi > 0, .(id, w16 = N1, l_mean16 = log(1e3 * agi / N1))], by = "id")
UZ <- merge(UZ, H, by = "zip", all.x = TRUE)
UZ <- merge(UZ, fread(file.path(B, "geo/zcta_age_2017.csv"))[, c("zip", AGE), with = FALSE], by = "zip", all.x = TRUE)
UZ <- merge(UZ, UC[, .(cfips, cov10, nocens)], by = "cfips", all.x = TRUE)
UZ[, `:=`(fltx = state %in% c("FL", "TX"), cov10 = fcoalesce(cov10, FALSE), nocens = fcoalesce(nocens, FALSE), border = zip %in% BZ)]
saveRDS(UZ[, c("id", "statefips", "state", "cfips", "dN18", "dtau18", "w16", "l_mean16", AGE, "fltx", "cov10", "nocens", "border"), with = FALSE], file.path(OD, "units_zip.rds"))
saveRDS(merge(UZ[, .(id, cfips)], QC, by.x = "cfips", by.y = "id", allow.cartesian = TRUE)[year %in% YRS, .(id, year, l_pay, dlog_pay)], file.path(OD, "controls_zip.rds"))
Z <- fread(file.path(B, "soi/zip_panel.csv.gz"))[, id := statefips * 100000L + zip]
CW <- dcast(Z, id + year ~ agi_stub, value.var = "N1")
okc <- function(k) { v <- if (k < 6) CW[[as.character(k)]] > 0 & CW[[as.character(k + 1)]] > 0 else CW[[as.character(k)]] > 0
  CW[, .(ok = all(fcoalesce(v[.I], FALSE)) & .N == length(YRS)), by = id][ok == TRUE, id] }
OZ <- rbind(NA_[, .(id, year, oid = "ret_level", y = N1 / 1e3)], NA_[, .(id, year, oid = "l_ret", y = lg(N1))], NA_[, .(id, year, oid = "l_pers", y = lg(N2))],
            rbindlist(lapply(1:6, function(k) Z[agi_stub == k & id %in% okc(k), .(id, year, oid = paste0("ret_z", k), y = lg(N1))])),
            rbindlist(lapply(c(names(SRC), "pens"), function(k) NA_[, .(id, year, oid = paste0("src_", k), y = lg(get(k)))])))
saveRDS(OZ[!is.na(y) & id %in% UZ$id], file.path(OD, "outcomes_zip.rds"))

for (u in c("state", "county", "zip")) { U <- readRDS(file.path(OD, sprintf("units_%s.rds", u))); O <- readRDS(file.path(OD, sprintf("outcomes_%s.rds", u)))
  cat(sprintf("%-6s units %6d (FL/TX %d, cov10 %s, nocens %s, border %s, with ages %d); outcome rows %s, outcomes %d\n", u, nrow(U), sum(U$fltx), sum(U$cov10), sum(U$nocens), sum(U$border),
              sum(!is.na(U$a20_24)), format(nrow(O), big.mark = ","), uniqueN(O$oid))) }
