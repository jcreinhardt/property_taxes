# Why do the higher-rate side's bills lag its prices after 2017? 42 showed that the post-2017 narrowing of the effective-rate
# gap at state lines survives revaluation: the high side's bills do not keep up with its prices. Three readings: (i) levy
# limits bind (where a cap on levy or assessed-value growth is in force the levy cannot follow the market); (ii) levies are
# chosen lower everywhere, limit or not (tax competition / a response to the SALT cap); (iii) composition (bills per parcel
# are flat because new parcels or exemptions dilute them while total bills grow). District-level border panel, FY/tax years
# 2012-2024: F-33 finance detail (property tax, other local, state, federal and total revenue, current spending, instruction,
# capital outlay, debt, pupils; build/census_finances/04) + CoreLogic roll aggregates (residential parcels, parcels with a
# bill, total bills, total AV; kpanel/roll_tract_* summed tract -> district through geo/iv_tract + the 2020 -> 2010 tract
# relationship file, as assessment_lag/01) + sales (sales-weighted median price and effective rate, new-construction sales;
# tract_year.rds). Districts are assigned to a pair / side by their tracts (own-state assignment of build/geo/07; modal by
# 2017 population among tracts within 60 mi) with a population-weighted mean signed distance to the line.
#   1. the panel; the high-side state's levy-limit regime (coded by hand below, written to c55_levy_limits.csv: cap = a
#      limit on levy or AV growth, rollback = truth-in-taxation / certified-rate reset that a hearing can override, none)
#      and its levy-offset slope from assessment_lag/01 (a01_levy_tracking.csv, by-state rows; <= -0.7 vs > -0.7).
#   2. yearly RDs of the within-district change since 2017 (40's local-linear estimator with districts as units: signed
#      distance, triangular kernel, h = 15 and 30, pair x year FE, weights kernel x pupils, kernel x pupils capped at the
#      95th percentile (NYC alone is 9% of the pupil weight within 15 mi) or kernel x 1 (equal, the headline), SE by county
#      and by pair; 2018-19 and 2020-24 means and the 2013-17 pre slope as linear combinations with the full vcov).
#   3. the same with the high side split by levy-limit regime and by the levy-offset group (group-specific high-side
#      dummies and slopes, 42's fit_grp; the low side common), all pairwise contrasts.
#   4. 40's grouped contrast (c52_pair_groups.csv: above / below the median 2016-17 rate gap) with per-pair kernel-weighted
#      gaps of the change (pupil weights within the pair), combined with equal pair weights and DerSimonian-Laird weights,
#      between-pair (sandwich) SEs; contrast above minus below.
# Outputs output/designs/border_rd/c55_*.csv(.gz), c55_border_levies_f33.txt, figures/c55_*.png. Runtime 2.3 minutes on the laptop.
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/border_rd"); invisible(out_dir("designs/border_rd/figures"))
t0 <- Sys.time(); PFX <- "c55"; REF <- 2017L; HS <- c(15, 30); YS <- 2012:2024; MINPARC <- 200; MAXDN <- 0.2; MINSALES <- 20; FLOOR <- 0.1
lg <- function(x) ifelse(is.finite(x) & x > 0, log(x), NA_real_); tri <- function(x, h) pmax(1 - abs(x) / h, 0)
FIPS <- c(AL = "01", AK = "02", AZ = "04", AR = "05", CA = "06", CO = "08", CT = "09", DE = "10", DC = "11", FL = "12", GA = "13", HI = "15", ID = "16", IL = "17", IN = "18", IA = "19", KS = "20", KY = "21", LA = "22", ME = "23", MD = "24", MA = "25",
          MI = "26", MN = "27", MS = "28", MO = "29", MT = "30", NE = "31", NV = "32", NH = "33", NJ = "34", NM = "35", NY = "36", NC = "37", ND = "38", OH = "39", OK = "40", OR = "41", PA = "42", RI = "44", SC = "45", SD = "46", TN = "47", TX = "48",
          UT = "49", VT = "50", VA = "51", WA = "53", WV = "54", WI = "55", WY = "56")
# ---- 1a. levy-limit regimes by state (hand-coded; the assumptions are listed in the notebook entry)
LL <- fread(text = "st,regime,type,note
AL,none,none,class-based millage caps only
AK,none,none,
AZ,cap,levy and AV growth,2% primary levy limit (counties/cities); Prop 117 5% limited-value cap; schools under the state formula
AR,cap,AV growth,Amendment 79 5%/10% AV growth caps; Amendment 59 rollback at reappraisal
CA,cap,levy and AV growth,Prop 13: 1% rate and 2% AV growth
CO,cap,levy growth,TABOR revenue limit (inflation + growth); Gallagher to 2020
CT,none,none,no levy limit (2017 municipal spending cap only)
DE,none,none,
DC,none,none,
FL,cap,AV growth,Save Our Homes 3% (10% non-homestead) AV caps; TRIM rollback notice; school millage set by the state
GA,none,none,rollback advertising only
HI,none,none,
ID,cap,levy growth,3% budget growth cap for taxing districts
IL,cap,levy growth,PTELL (CPI cap on extensions) in Cook; the collar counties and ~33 others
IN,cap,levy and AV growth,circuit-breaker caps 1/2/3% of gross AV; maximum levy growth quotient
IA,cap,AV growth,statewide rollback limits taxable value growth (3%)
KS,rollback,rollback,tax lid 2017-21 (cities/counties); revenue-neutral-rate law 2021
KY,cap,levy growth,HB 44: 4% revenue growth without recall
LA,rollback,rollback,millage rolled back at reassessment; roll-forward by 2/3 vote
ME,cap,levy growth,LD 1 (2005) municipal levy limit (overridable)
MD,rollback,rollback,constant yield tax rate; 10% homestead credit cap
MA,cap,levy growth,Proposition 2 1/2
MI,cap,levy and AV growth,Headlee rollback; Proposal A taxable-value cap (5% / CPI)
MN,none,none,city levy limits lapsed 2014; school levies by formula
MS,cap,levy growth,10% limit on receipts from existing property
MO,cap,levy growth,Hancock amendment rollback
MT,cap,levy growth,levy grows at half of inflation plus new construction
NE,cap,levy growth,budget lid (2.5% + growth on restricted funds); $1.05 school rate limit
NV,cap,AV growth,3% / 8% abatement on bill growth
NH,none,none,
NJ,cap,levy growth,2% levy cap (2010)
NM,cap,levy and AV growth,yield control; 3% residential AV cap
NY,cap,levy growth,2% tax cap (2011); New York City exempt
NC,none,none,
ND,none,none,mill caps only
OH,cap,levy growth,HB 920 reduction factors (voted levies do not grow with reappraisal); 20-mill floor
OK,cap,AV growth,3% / 5% AV growth caps
OR,cap,levy and AV growth,Measure 5 rate limits; Measure 50 maximum assessed value (3%)
PA,cap,levy growth,Act 1 index for school districts (municipalities and counties unlimited)
RI,cap,levy growth,4% levy cap (2006)
SC,cap,levy and AV growth,Act 388 millage cap (CPI + population); 15% reassessment cap; owner-occupied exempt from school operating millage
SD,cap,levy growth,3% / CPI levy growth for counties and municipalities; school levies state-set
TN,rollback,rollback,certified tax rate at reappraisal; exceed with hearing
TX,rollback,rollback,rollback / voter-approval rate (8% to 2019; 3.5% since 2020); school M&O rates compressed by HB 3 (2019)
UT,rollback,rollback,truth-in-taxation certified rate
VT,none,none,statewide education property tax; no local levy
VA,rollback,rollback,101% rollback at reassessment; exceed with hearing
WA,cap,levy growth,1% levy growth limit (101%)
WV,rollback,rollback,101% rollback at reassessment; exceed with hearing
WI,cap,levy growth,levy limits (net new construction) since 2005; school revenue limits
WY,none,none,")
lo <- fread(file.path(OUTPUT, "designs/assessment_lag/a01_levy_tracking.csv"))[grepl("^levy offset by state", model)][, fips := sub(".*: ", "", model)]
LL <- merge(LL, lo[, .(fips, offset_slope = estimate, offset_se = se)][, st := names(FIPS)[match(fips, FIPS)]], by = "st", all.x = TRUE)
LL[, offset_group := fifelse(is.na(offset_slope), NA_character_, fifelse(offset_slope <= -0.7, "offset <= -0.7 (levy fixed)", "offset > -0.7 (rate fixed)"))]
# ---- 1b. districts at the border: tracts (own-state assignment) -> modal pair / side / county by 2017 population; population-weighted mean signed distance
nb <- unique(readRDS(file.path(DATA, "built/geo/iv_tract_nb.rds"))[, .(tract, leaid, cty, pop = fcoalesce(as.numeric(pop), 1))])[!is.na(leaid)]
so <- readRDS(file.path(DATA, "built/geo/iv_tract_side_ownstate.rds"))[, .(tract, pair, high, st = ab, dist_mi = dist_own)]
tr <- merge(so, nb, by = "tract")[, sd_mi := ifelse(high == 1, dist_mi, -dist_mi)]
dps <- tr[dist_mi <= 60, .(w = sum(pop)), by = .(leaid, pair, high, st)][order(-w)][, .(pair = pair[1], high = high[1], st = st[1], w_modal = w[1], w_all = sum(w), n_pairs = .N), by = leaid]
du <- merge(dps, tr[, .(leaid, pair, cty, pop, sd_mi)], by = c("leaid", "pair"))[, .(sd_mi = weighted.mean(sd_mi, pop), n_tracts = .N, cty = names(which.max(tapply(pop, cty, sum)))), by = .(leaid, pair, high, st, n_pairs)]
pst <- dcast(unique(tr[, .(pair, high, st)])[!duplicated(paste(pair, high))], pair ~ high, value.var = "st"); setnames(pst, c("0", "1"), c("st_lo", "st_hi"))
du <- merge(du, pst, by = "pair")   # own-state assignment: one state per side of a pair
du <- merge(du, LL[, .(st_hi = st, regime, offset_slope, offset_group)], by = "st_hi", all.x = TRUE)
du <- merge(du, LL[, .(st_lo = st, regime_lo = regime, offset_group_lo = offset_group)], by = "st_lo", all.x = TRUE)
fin <- readRDS(file.path(DATA, "built/census_finances/district_finance.rds"))[enr > 0 & y %in% YS]
du <- merge(du, fin[y == REF, .(leaid, enr17 = enr)], by = "leaid")   # districts with pupils in FY2017
CAP <- quantile(du[abs(sd_mi) <= 30, enr17], .95); du[, enr17_cap := pmin(enr17, CAP)]; WTS <- c("pupils", "pupils_capped", "equal")
# ---- 1c. F-33 outcomes (fiscal years), roll aggregates (tax years, both tract vintages), sales
F <- fin[leaid %in% du$leaid, .(leaid, y, lenr = log(enr), lptax_tot = lg(ptax), lptax = lg(ptax / enr), lloc = lg(loc / enr), lst = lg(strev / enr), lfed = lg(fedrev / enr), ltot = lg(totrev / enr),
                                lspend = lg(spend / enr), linst = lg(inst / enr), lcap = lg(capout / enr), ldebt = lg(debt_end / enr), aid_sh = strev / (strev + loc), ptax_sh = ptax / totrev)]
xw10 <- dq(sprintf("SELECT tract, leaid FROM read_parquet('%s') WHERE leaid IS NOT NULL", file.path(DATA, "built/geo/iv_tract.parquet")))
rel <- fread(file.path(DATA, "external/tract_rel/tab20_tract20_tract10_natl.txt"), sep = "|", colClasses = "character", encoding = "UTF-8")
rel <- rel[, .(t20 = GEOID_TRACT_20, t10 = GEOID_TRACT_10, a = as.numeric(AREALAND_PART))][is.finite(a)][order(-a)][!duplicated(t20)]
xw <- rbind(xw10, merge(rel[, .(tract = t20, t10)], xw10[, .(t10 = tract, leaid)], by = "t10")[, .(tract, leaid)][!tract %in% xw10$tract])
rt <- dq(sprintf("SELECT tract, y, n, n_bill, bill, av FROM read_parquet('%s/data/built/corelogic/kpanel/roll_tract_*.parquet') WHERE res AND n > 0", ROOT))
R <- merge(rt, xw, by = "tract")[leaid %in% du$leaid][, .(n = sum(n), n_bill = sum(n_bill, na.rm = TRUE), bill = sum(bill, na.rm = TRUE), av = sum(av, na.rm = TRUE), n_tr_roll = .N), by = .(leaid, y)]
R <- merge(R, R[y == REF, .(leaid, n17 = n)], by = "leaid")[, ok_roll := n >= MINPARC & n17 >= MINPARC & abs(log(n / n17)) < MAXDN]
R[, `:=`(lbill_tot = lg(bill), lbill = lg(bill / n_bill), lav = lg(av / n), lav_tot = lg(av), lnom = lg(bill / av), lnres = log(n), ln_bill = lg(n_bill), sh_bill = n_bill / n)]
for (k in c("lbill_tot", "lbill", "lav", "lav_tot", "lnom", "lnres", "ln_bill", "sh_bill")) set(R, which(!R$ok_roll), k, NA_real_)
ty <- merge(readRDS(file.path(DATA, "built/corelogic/tract_year.rds")), xw, by = "tract")[leaid %in% du$leaid]
S <- ty[, { ok <- is.finite(p50) & p50 > 0 & n_sales > 0; oke <- is.finite(eff50) & n_sales > 0
  .(lp50 = if (sum(n_sales[ok]) >= MINSALES) weighted.mean(log(p50[ok]), n_sales[ok]) else NA_real_, eff = if (sum(n_sales[oke]) >= MINSALES) 100 * weighted.mean(eff50[oke], n_sales[oke]) else NA_real_,
    n_sales = sum(n_sales, na.rm = TRUE), n_newcon = sum(fcoalesce(n_newcon, 0)), n_ty = sum(n, na.rm = TRUE)) }, by = .(leaid, y)]
S[, `:=`(lsales = lg(n_sales), newcon_pk = 1000 * n_newcon / n_ty)]
P <- merge(merge(F, R, by = c("leaid", "y"), all = TRUE), S, by = c("leaid", "y"), all = TRUE); P <- merge(P, du, by = "leaid")
OUTS <- c(lptax = "log property tax per pupil (F-33)", lptax_tot = "log property tax, total (F-33)", lloc = "log local revenue per pupil (F-33)", lst = "log state revenue per pupil (F-33)", lfed = "log federal revenue per pupil (F-33)",
          ltot = "log total revenue per pupil (F-33)", lspend = "log current spending per pupil (F-33)", linst = "log instruction per pupil (F-33)", lcap = "log capital outlay per pupil (F-33)", ldebt = "log debt outstanding per pupil (F-33)",
          lenr = "log pupils (F-33)", aid_sh = "state share of state + local revenue (F-33)", ptax_sh = "property tax share of total revenue (F-33)",
          lbill_tot = "log total bills (roll)", lbill = "log bills per billed parcel (roll)", lav = "log AV per parcel (roll)", lav_tot = "log total AV (roll)", lnom = "log nominal rate, bills / AV (roll)", lnres = "log residential parcels (roll)",
          ln_bill = "log parcels with a bill (roll)", sh_bill = "share of parcels with a bill (roll)", lp50 = "log median sale price (sales-weighted tract medians)", eff = "effective tax rate, pp (sales-weighted tract medians)",
          lsales = "log sales", newcon_pk = "new-construction sales per 1,000 parcels")
SRC <- c(rep("F-33", 13), rep("roll", 8), rep("sales", 4)); names(SRC) <- names(OUTS)
for (k in names(OUTS)) P[, (paste0(k, "_d")) := get(k) - get(k)[y == REF][1], by = leaid]
fwrite(LL, file.path(OUT, sprintf("%s_levy_limits.csv", PFX)))
fwrite(merge(du, P[y == REF, .(leaid, parcels17 = n, ptax17_pp = exp(lptax), bill17_pp = exp(lbill), nom17 = exp(lnom), eff17 = eff)], by = "leaid", all.x = TRUE), file.path(OUT, sprintf("%s_districts.csv.gz", PFX)), compress = "gzip")
cat(sprintf("districts with pupils in FY%d and tracts within 60 mi: %d (%d pairs); within 15 mi: %d; roll district-years ok %.0f%% (>= %d parcels, |log n/n17| < %.1f); runtime so far %s\n",
            REF, nrow(du), uniqueN(du$pair), nrow(du[abs(sd_mi) <= 15]), 100 * mean(R$ok_roll), MINPARC, MAXDN, format(Sys.time() - t0)))
# ---- 2. yearly RDs of the change since 2017, pooled (district units; pair x year FE; linear combinations with the full vcov)
lincomb <- function(b, V, V2, a, nm) { if (!length(nm)) return(c(NA_real_, NA_real_, NA_real_)); c(sum(a * b[nm]), sqrt(as.numeric(t(a) %*% V[nm, nm] %*% a)), sqrt(as.numeric(t(a) %*% V2[nm, nm] %*% a))) }
post_rows <- function(b, V, V2, nm, yrs) { pm <- function(yy) { k <- nm[yrs %in% yy]; lincomb(b, V, V2, rep(1 / length(k), length(k)), k) }
  a <- pm(2018:2019); p <- pm(2020:2024)
  yp <- yrs[yrs %in% 2013:2016]; x <- c(yp, REF); a_s <- (x - mean(x)) / sum((x - mean(x))^2); sl <- lincomb(b, V, V2, a_s[seq_along(yp)], nm[yrs %in% yp])   # pre slope 2013-17 with delta(2017) = 0
  data.table(post1819 = a[1], post1819_se = a[2], post1819_se_pair = a[3], post2024 = p[1], post2024_se = p[2], post2024_se_pair = p[3], pre_slope = sl[1], pre_slope_se = sl[2], pre_slope_se_pair = sl[3]) }
prep <- function(D, dv, h, wt) { D <- D[abs(sd_mi) <= h & is.finite(get(dv)) & y != REF]; D[, kw := tri(sd_mi, h) * (if (wt == "pupils") enr17 else if (wt == "pupils_capped") enr17_cap else 1)]; D[, hs := high * sd_mi]
  bs <- D[, .(n_hi = sum(high == 1), n_lo = sum(high == 0)), by = .(pair, y)][n_hi > 0 & n_lo > 0]; D[bs, on = .(pair, y)] }   # pair-years with both sides only
fit_pool <- function(D, dv, h, wt) { D <- prep(D, dv, h, wt); if (nrow(D) < 200 || uniqueN(D$pair) < 5) return(NULL)
  m <- feols(as.formula(sprintf("%s ~ i(y, high) + i(y, sd_mi) + i(y, hs) | pair^y", dv)), D, weights = ~kw, cluster = ~cty); b <- coef(m); V <- vcov(m); V2 <- vcov(m, cluster = ~pair)
  nm <- grep("^y::\\d+:high$", names(b), value = TRUE); yrs <- as.integer(sub("y::(\\d+):.*", "\\1", nm))
  list(series = data.table(year = yrs, est = b[nm], se = sqrt(diag(V)[nm]), se_pair = sqrt(diag(V2)[nm])), post = post_rows(b, V, V2, nm, yrs),
       n_obs = nobs(m), n_pairs = uniqueN(D$pair), n_districts = uniqueN(D$leaid), n_hi = uniqueN(D[high == 1, leaid]), n_lo = uniqueN(D[high == 0, leaid])) }
SER <- list(); SUM <- list()
for (k in names(OUTS)) for (h in HS) for (wt in WTS) { r <- fit_pool(P, paste0(k, "_d"), h, wt); if (is.null(r)) next
  SER[[length(SER) + 1]] <- cbind(data.table(section = "pooled", grouping = "all", group = "all", outcome = k, label = OUTS[k], source = SRC[k], h = h, weight = wt), r$series)
  SUM[[length(SUM) + 1]] <- cbind(data.table(section = "pooled", grouping = "all", group = "all", outcome = k, label = OUTS[k], source = SRC[k], h = h, weight = wt, n_obs = r$n_obs, n_pairs = r$n_pairs, n_districts = r$n_districts, n_hi = r$n_hi, n_lo = r$n_lo), r$post) }
cat("pooled fits done:", format(Sys.time() - t0), "\n")
# ---- 3. the high side split by levy-limit regime and by the levy-offset group (group-specific dummies and slopes, 42's fit_grp)
fit_grp <- function(D, dv, h, wt) { D <- prep(D[high == 0 | !is.na(grp)], dv, h, wt); if (nrow(D) < 200) return(NULL)
  G <- sort(unique(D[high == 1, grp])); if (length(G) < 2) return(NULL); gid <- setNames(paste0("g", seq_along(G)), G)
  for (g in G) { D[, (gid[g]) := as.numeric(high == 1 & !is.na(grp) & grp == g)]; D[, (paste0(gid[g], "s")) := get(gid[g]) * sd_mi] }
  f <- as.formula(sprintf("%s ~ %s + i(y, sd_mi) + %s | pair^y", dv, paste(sprintf("i(y, %s)", gid), collapse = " + "), paste(sprintf("i(y, %ss)", gid), collapse = " + ")))
  m <- feols(f, D, weights = ~kw, cluster = ~cty); b <- coef(m); V <- vcov(m); V2 <- vcov(m, cluster = ~pair)
  nmg <- function(g) grep(sprintf("^y::\\d+:%s$", gid[g]), names(b), value = TRUE); yrg <- function(nm) as.integer(sub("y::(\\d+):.*", "\\1", nm))
  ser <- rbindlist(lapply(G, \(g) { nm <- nmg(g); if (!length(nm)) return(NULL); data.table(group = g, year = yrg(nm), est = b[nm], se = sqrt(diag(V)[nm]), se_pair = sqrt(diag(V2)[nm])) }))
  post <- rbindlist(lapply(G, \(g) { nm <- nmg(g); if (!length(nm)) return(NULL); cbind(data.table(group = g, n_districts_hi = uniqueN(D[high == 1 & grp == g, leaid]), n_pairs = uniqueN(D[high == 1 & grp == g, pair]), pupils_hi = sum(D[high == 1 & grp == g & y == 2018, enr17])), post_rows(b, V, V2, nm, yrg(nm))) }))
  ctr <- rbindlist(lapply(seq_along(G)[-1], \(i) rbindlist(lapply(seq_len(i - 1), \(j) { n1 <- nmg(G[i]); n2 <- nmg(G[j]); y1 <- yrg(n1); y2 <- yrg(n2); if (!length(n1) || !length(n2)) return(NULL)
    one <- function(yy) { cm <- intersect(y1[y1 %in% yy], y2); if (!length(cm)) return(c(NA_real_, NA_real_, NA_real_)); lincomb(b, V, V2, c(rep(1 / length(cm), length(cm)), rep(-1 / length(cm), length(cm))), c(n1[match(cm, y1)], n2[match(cm, y2)])) }
    a <- one(2018:2019); p <- one(2020:2024); data.table(group = paste0("contrast: ", G[i], " minus ", G[j]), post1819 = a[1], post1819_se = a[2], post1819_se_pair = a[3], post2024 = p[1], post2024_se = p[2], post2024_se_pair = p[3]) }))))
  list(series = ser, post = rbind(post, ctr, fill = TRUE), n_obs = nobs(m), n_pairs = uniqueN(D$pair)) }
GRP <- list(list(name = "levy-limit regime of the high side", g = quote(regime)), list(name = "levy-offset group of the high side", g = quote(offset_group)),
            list(name = "levy limit on the high side (any)", g = quote(fifelse(regime == "none", "no limit", "limit (cap or rollback)"))),
            list(name = "levy-limit regime of both sides", g = quote(fifelse(regime == "cap", paste0("high cap / low ", regime_lo), paste0("high ", regime, " / low ", regime_lo)))),
            list(name = "levy-limit regime of the high side, TX separate", g = quote(fifelse(st_hi == "TX", "TX (rollback; HB 3 compression since 2020)", regime))))
for (G0 in GRP) { base <- copy(P); base[, grp := NA_character_]; base[high == 1, grp := eval(G0$g)]
  for (k in names(OUTS)) for (h in HS) for (wt in WTS) { r <- fit_grp(base, paste0(k, "_d"), h, wt); if (is.null(r)) next
    SER[[length(SER) + 1]] <- cbind(data.table(section = "high side split", grouping = G0$name, outcome = k, label = OUTS[k], source = SRC[k], h = h, weight = wt), r$series)
    SUM[[length(SUM) + 1]] <- cbind(data.table(section = "high side split", grouping = G0$name, outcome = k, label = OUTS[k], source = SRC[k], h = h, weight = wt, n_obs = r$n_obs, n_pairs_all = r$n_pairs), r$post) }
  cat(sprintf("%s: %s\n", G0$name, format(Sys.time() - t0))) }
SER <- rbindlist(SER, fill = TRUE); SUM <- rbindlist(SUM, fill = TRUE)
SUM[, `:=`(post1819_t = post1819 / post1819_se, post2024_t = post2024 / post2024_se, pre_t = pre_slope / pre_slope_se, post2024_t_pair = post2024 / post2024_se_pair)]
fwrite(SER, file.path(OUT, sprintf("%s_series.csv.gz", PFX)), compress = "gzip"); fwrite(SUM, file.path(OUT, sprintf("%s_summary.csv.gz", PFX)), compress = "gzip")   # 25 outcomes x 6 groupings x 2 h x 3 weights
# ---- 4. per-pair gaps (change since 2017; kernel x pupils within the side) by 40's rate-gap groups: equal pair weights and DerSimonian-Laird, between-pair SEs
pg <- fread(file.path(OUT, "c52_pair_groups.csv"))[, .(pair, g_rate, gap1617)]
wm <- function(x, w) { w <- w / sum(w); m <- sum(w * x); list(m = m, v = sum(w^2 * (x - m)^2)) }
pair_gaps <- function(D, dv, h) { D <- D[abs(sd_mi) <= h & is.finite(get(dv))]; D[, kw := tri(sd_mi, h) * enr17]
  D[, { x <- get(dv); hi <- high == 1; if (sum(hi) < 1 || sum(!hi) < 1) NULL else { a <- wm(x[hi], kw[hi]); b <- wm(x[!hi], kw[!hi]); .(gap = a$m - b$m, v = a$v + b$v, n_hi = sum(hi), n_lo = sum(!hi)) } }, by = .(pair, y)] }
dl_tau2 <- function(e, s) { w <- 1 / s^2; mu <- sum(w * e) / sum(w); Q <- sum(w * (e - mu)^2); den <- sum(w) - sum(w^2) / sum(w); if (is.finite(den) && den > 0) max(0, (Q - (length(e) - 1)) / den) else 0 }
agg <- function(e, s, wn) { ok <- is.finite(e) & is.finite(s); e <- e[ok]; s <- s[ok]; G <- length(e); if (G < 3) return(c(NA_real_, NA_real_, G))
  med <- median(s[s > 0]); if (!is.finite(med)) med <- 1; s <- pmax(s, FLOOR * med); w <- if (wn == "DL") 1 / (s^2 + dl_tau2(e, s)) else rep(1, G); om <- w / sum(w); m <- sum(om * e); c(m, sqrt(sum(om^2 * (e - m)^2) * G / (G - 1)), G) }
PG <- list(); PS <- list(); PY <- list()
for (k in names(OUTS)) for (h in HS) { g <- pair_gaps(P, paste0(k, "_d"), h); if (!nrow(g)) next; g <- g[y != REF]; g[, se := sqrt(v)]
  g <- merge(g, pg, by = "pair"); PG[[length(PG) + 1]] <- cbind(data.table(outcome = k, h = h), g)
  ps <- g[, { pm <- function(yy) { z <- .SD[y %in% yy]; if (!nrow(z)) c(NA_real_, NA_real_) else c(mean(z$gap), sqrt(sum(z$v)) / nrow(z)) }
    yp <- y[y %in% 2013:2016]; x <- c(yp, REF); a_s <- (x - mean(x)) / sum((x - mean(x))^2); zp <- .SD[y %in% 2013:2016][match(yp, y)]
    sl <- if (length(yp) >= 2) c(sum(a_s[seq_along(yp)] * zp$gap), sqrt(sum(a_s[seq_along(yp)]^2 * zp$v))) else c(NA_real_, NA_real_); a <- pm(2018:2019); p <- pm(2020:2024)
    .(g_rate = g_rate[1], gap1617 = gap1617[1], post1819 = a[1], post1819_se = a[2], post2024 = p[1], post2024_se = p[2], pre_slope = sl[1], pre_slope_se = sl[2], n_years = .N, n_hi = round(mean(n_hi), 1), n_lo = round(mean(n_lo), 1)) }, by = pair]
  PS[[length(PS) + 1]] <- cbind(data.table(outcome = k, h = h), ps)
  for (wn in c("equal", "DL")) { for (grp in c("all pairs", "above-median rate gap", "below-median rate gap")) { z <- if (grp == "all pairs") ps else ps[g_rate == grp]
      a <- agg(z$post1819, z$post1819_se, wn); p <- agg(z$post2024, z$post2024_se, wn); sl <- agg(z$pre_slope, z$pre_slope_se, wn)
      PY[[length(PY) + 1]] <- data.table(outcome = k, label = OUTS[k], source = SRC[k], h = h, weight = wn, group = grp, n_pairs = p[3], post1819 = a[1], post1819_se = a[2], post2024 = p[1], post2024_se = p[2], pre_slope = sl[1], pre_slope_se = sl[2])
      gy <- g[if (grp == "all pairs") TRUE else g_rate == grp, { r <- agg(gap, se, wn); .(est = r[1], se = r[2], n_pairs = r[3]) }, by = y]
      PY[[length(PY) + 1]] <- cbind(data.table(outcome = k, label = OUTS[k], source = SRC[k], h = h, weight = wn, group = grp), gy[, .(year = y, est, se, n_pairs)]) } } }
PG <- rbindlist(PG); PS <- rbindlist(PS); PY <- rbindlist(PY, fill = TRUE)
GSUM <- PY[is.na(year), .(outcome, label, source, h, weight, group, n_pairs, post1819, post1819_se, post2024, post2024_se, pre_slope, pre_slope_se)]; GSER <- PY[!is.na(year), .(outcome, label, source, h, weight, group, year, est, se, n_pairs)]
ctr <- merge(GSUM[group == "above-median rate gap"], GSUM[group == "below-median rate gap"], by = c("outcome", "label", "source", "h", "weight"), suffixes = c("_a", "_b"))
ctr <- ctr[, .(outcome, label, source, h, weight, group = "contrast: above minus below", n_pairs = n_pairs_a + n_pairs_b, post1819 = post1819_a - post1819_b, post1819_se = sqrt(post1819_se_a^2 + post1819_se_b^2),
               post2024 = post2024_a - post2024_b, post2024_se = sqrt(post2024_se_a^2 + post2024_se_b^2), pre_slope = pre_slope_a - pre_slope_b, pre_slope_se = sqrt(pre_slope_se_a^2 + pre_slope_se_b^2))]
cs <- merge(GSER[group == "above-median rate gap"], GSER[group == "below-median rate gap"], by = c("outcome", "label", "source", "h", "weight", "year"), suffixes = c("_a", "_b"))
GSER <- rbind(GSER, cs[, .(outcome, label, source, h, weight, group = "contrast: above minus below", year, est = est_a - est_b, se = sqrt(se_a^2 + se_b^2), n_pairs = n_pairs_a + n_pairs_b)])
GSUM <- rbind(GSUM, ctr)[, `:=`(post1819_t = post1819 / post1819_se, post2024_t = post2024 / post2024_se, pre_t = pre_slope / pre_slope_se)]
fwrite(PS, file.path(OUT, sprintf("%s_pair_gaps.csv.gz", PFX)), compress = "gzip"); fwrite(GSUM, file.path(OUT, sprintf("%s_grouped_summary.csv", PFX))); fwrite(GSER, file.path(OUT, sprintf("%s_grouped_series.csv.gz", PFX)), compress = "gzip")
cat("per-pair section done:", format(Sys.time() - t0), "\n")
# ---- text
fmt <- function(e, s) ifelse(is.finite(e), sprintf("%+.3f (%.3f)", e, s), "")
KEY <- c("lptax", "lptax_tot", "lbill_tot", "lbill", "lnres", "ln_bill", "sh_bill", "lav", "lnom", "lp50", "eff", "newcon_pk", "lst", "ltot", "lspend", "lenr")
sink(file.path(OUT, sprintf("%s_border_levies_f33.txt", PFX)), split = TRUE)
cat(sprintf("District-level border panel (own-state assignment; modal pair / side by 2017 tract population; population-weighted mean signed distance). %d districts in %d pairs within 60 mi; within 15 mi: %d (%d high, %d low); within 30 mi: %d.\n",
            nrow(du), uniqueN(du$pair), nrow(du[abs(sd_mi) <= 15]), nrow(du[abs(sd_mi) <= 15 & high == 1]), nrow(du[abs(sd_mi) <= 15 & high == 0]), nrow(du[abs(sd_mi) <= 30])))
cat(sprintf("Roll: %d district-years, %.0f%% usable (>= %d residential parcels and |log n / n2017| < %.1f). Sales: %d district-years with >= %d sales. F-33: FY2012-2023; property tax = 0 (dependent systems) in %.0f%% of FY2017 district-years within 15 mi.\n",
            nrow(R), 100 * mean(R$ok_roll), MINPARC, MAXDN, nrow(S[is.finite(lp50)]), MINSALES, 100 * mean(!is.finite(P[y == REF & abs(sd_mi) <= 15, lptax]))))
cat("\n== high-side states within 15 mi by levy-limit regime and offset group (districts, pupils; pairs)\n")
print(as.data.frame(du[high == 1 & abs(sd_mi) <= 15, .(districts = .N, pupils_k = round(sum(enr17) / 1000), pairs = uniqueN(pair), states = paste(sort(unique(st_hi)), collapse = " ")), by = .(regime, offset_group)][order(regime, offset_group)]), row.names = FALSE)
cat("\n== high-side states within 15 mi: districts with property tax > 0 in F-33 FY2017 (dependent systems report none)\n")
print(as.data.frame(merge(du, P[y == REF, .(leaid, has_ptax = is.finite(lptax))], by = "leaid")[high == 1 & abs(sd_mi) <= 15, .(districts = .N, share_ptax = round(mean(has_ptax), 2)), by = .(regime, st_hi)][order(regime, st_hi)]), row.names = FALSE)
cat(sprintf("\npupil weights: cap at the 95th percentile of FY2017 pupils within 30 mi = %.0f; share of pupil weight within 15 mi in the 10 largest districts %.2f (capped %.2f)\n", CAP, sum(sort(du[abs(sd_mi) <= 15, enr17], decreasing = TRUE)[1:10]) / sum(du[abs(sd_mi) <= 15, enr17]), sum(sort(du[abs(sd_mi) <= 15, enr17_cap], decreasing = TRUE)[1:10]) / sum(du[abs(sd_mi) <= 15, enr17_cap])))
cat("\n== both sides: high-side regime x low-side regime (pairs within 15 mi)\n"); print(table(unique(du[abs(sd_mi) <= 15, .(pair, regime, regime_lo)])[, .(regime, regime_lo)]))
cat("\n== 2. pooled yearly RD of the change since 2017, high minus low side (district units): 2018-19 and 2020-24 means and the 2013-17 pre slope; est (SE by county) [SE by pair]\n")
for (hh in HS) for (wt in WTS) { cat(sprintf("-- h = %d, %s weights\n", hh, wt)); z <- SUM[section == "pooled" & h == hh & weight == wt][match(names(OUTS), outcome)][!is.na(outcome)]
  print(as.data.frame(z[, .(outcome, label = substr(label, 1, 48), pairs = n_pairs, districts = n_districts, pre_slope = sprintf("%+.4f (%.4f)", pre_slope, pre_slope_se), post1819 = fmt(post1819, post1819_se), post2024 = fmt(post2024, post2024_se), se_pair2024 = sprintf("[%.3f]", post2024_se_pair))]), row.names = FALSE) }
cat("\n== 3. the high side split (h = 15, pupil weights unless stated): 2020-24 mean of the change in the gap vs 2017 by group, est (SE by county) [SE by pair]; contrasts\n")
for (gn in unique(SUM[section == "high side split", grouping])) for (wt in WTS) { cat(sprintf("-- %s | h = 15 | %s weights\n", gn, wt))
  z <- SUM[section == "high side split" & grouping == gn & h == 15 & weight == wt & outcome %in% KEY]; z[, cell := sprintf("%+.3f (%.3f) [%.3f]", post2024, post2024_se, post2024_se_pair)]
  w <- dcast(z, outcome ~ group, value.var = "cell")[match(KEY, outcome)][!is.na(outcome)]; print(as.data.frame(w), row.names = FALSE)
  { cat("   pre slopes 2013-17 (SE by county):\n"); z[, cell := sprintf("%+.4f (%.4f)", pre_slope, pre_slope_se)]; print(as.data.frame(dcast(z[!grepl("^contrast", group)], outcome ~ group, value.var = "cell")[match(KEY, outcome)][!is.na(outcome)]), row.names = FALSE)
    print(as.data.frame(unique(z[!grepl("^contrast", group) & outcome == "lbill", .(group, n_districts_hi, n_pairs, pupils_hi)])), row.names = FALSE) } }
cat("\n== 3b. h = 30, pupil weights: 2020-24 by levy-limit regime\n")
z <- SUM[section == "high side split" & grouping == "levy-limit regime of the high side" & h == 30 & weight == "pupils" & outcome %in% KEY]; z[, cell := sprintf("%+.3f (%.3f)", post2024, post2024_se)]
print(as.data.frame(dcast(z, outcome ~ group, value.var = "cell")[match(KEY, outcome)][!is.na(outcome)]), row.names = FALSE)
cat("\n== 4. per-pair gaps of the change (kernel x pupils within side), 40's rate-gap groups: 2020-24 mean, est (between-pair SE), equal pair weights | DL; h = 15\n")
z <- GSUM[h == 15 & outcome %in% KEY]; z[, cell := sprintf("%+.3f (%.3f)", post2024, post2024_se)]
w <- dcast(z, outcome + group ~ weight, value.var = "cell"); w <- merge(w, unique(z[weight == "equal", .(outcome, group, n_pairs, pre = sprintf("%+.4f (%.4f)", pre_slope, pre_slope_se))]), by = c("outcome", "group"))
print(as.data.frame(w[order(match(outcome, KEY), group)]), row.names = FALSE)
cat("\nruntime:", format(Sys.time() - t0), "\n"); sink()
# ---- figures
sref <- function(z, by) { u <- unique(z[, by, with = FALSE]); u[, `:=`(year = REF, est = 0, se = 0)]; rbind(z, u, fill = TRUE) }
p1 <- sref(SER[section == "pooled" & h == 15 & weight %in% c("equal", "pupils_capped") & outcome %in% KEY], c("outcome", "label", "source", "h", "weight"))[, panel := factor(label, OUTS[KEY])]
g1 <- ggplot(p1, aes(year, est, colour = weight, fill = weight)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = REF + .5, linetype = "22", colour = "grey50") +
  geom_ribbon(aes(ymin = est - 1.96 * se, ymax = est + 1.96 * se), alpha = .12, colour = NA) + geom_line() + geom_point(size = .9) +
  facet_wrap(~ panel, scales = "free_y", ncol = 4, labeller = label_wrap_gen(34)) + scale_x_continuous(breaks = seq(2012, 2024, 4)) + scale_colour_manual(NULL, values = c(equal = "#2166ac", pupils_capped = "#b2182b"), labels = c(equal = "equal district weights", pupils_capped = "pupil weights, capped at p95")) +
  scale_fill_manual(NULL, values = c(equal = "#2166ac", pupils_capped = "#b2182b"), labels = c(equal = "equal district weights", pupils_capped = "pupil weights, capped at p95")) + theme_ptax(8) + theme(legend.position = "bottom") +
  labs(x = "year (F-33: fiscal year)", y = "high minus low side, change vs 2017 (RD of the within-district change, h = 15, pair x year FE, kernel weights); 95% CI, SE by county", title = "District-level border RD: finance, roll and sales outcomes relative to 2017")
ggsave(file.path(OUT, "figures", sprintf("%s_main_series.png", PFX)), g1, width = 12, height = 9, dpi = 150)
K2 <- c("lbill", "lbill_tot", "lnres", "lptax", "lnom", "lav", "lp50", "eff")
p2 <- sref(SER[section == "high side split" & grouping %in% c("levy-limit regime of the high side", "levy-offset group of the high side") & h == 15 & weight == "equal" & outcome %in% K2], c("grouping", "group", "outcome", "label", "source", "h", "weight"))
p2[, panel := factor(label, OUTS[K2])]
g2 <- ggplot(p2, aes(year, est, colour = group, fill = group)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = REF + .5, linetype = "22", colour = "grey50") +
  geom_ribbon(aes(ymin = est - 1.96 * se, ymax = est + 1.96 * se), alpha = .1, colour = NA) + geom_line(linewidth = .4) + geom_point(size = .8) +
  facet_grid(panel ~ grouping, scales = "free_y", labeller = label_wrap_gen(30)) + scale_colour_brewer(NULL, palette = "Dark2") + scale_fill_brewer(NULL, palette = "Dark2") + scale_x_continuous(breaks = seq(2013, 2024, 2)) +
  theme_ptax(8) + theme(legend.position = "bottom") + labs(x = "year", y = "high minus low side, change vs 2017 (h = 15, pair x year FE, equal district weights); 95% CI, SE by county", title = "Border gap after 2017 by the higher-rate side's levy-limit regime and levy-offset slope")
ggsave(file.path(OUT, "figures", sprintf("%s_by_levy_limit.png", PFX)), g2, width = 10, height = 14, dpi = 150)
p3 <- sref(GSER[h == 15 & weight == "equal" & group != "all pairs" & outcome %in% K2], c("group", "outcome", "label", "source", "h", "weight"))[, panel := factor(label, OUTS[K2])]
g3 <- ggplot(p3, aes(year, est, colour = group)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = REF + .5, linetype = "22", colour = "grey50") +
  geom_pointrange(aes(ymin = est - 1.96 * se, ymax = est + 1.96 * se), position = position_dodge(width = .5), size = .15, linewidth = .3) + geom_line(position = position_dodge(width = .5), linewidth = .35) +
  facet_wrap(~ panel, scales = "free_y", ncol = 4, labeller = label_wrap_gen(34)) + scale_colour_manual(NULL, values = c("#b2182b", "#2166ac", "black")) + scale_x_continuous(breaks = seq(2012, 2024, 4)) +
  theme_ptax(8) + theme(legend.position = "bottom") + labs(x = "year", y = "per-pair gap of the change vs 2017 (kernel x pupils within side), equal pair weights; 95% CI, between-pair SE", title = "Grouped contrast by the pair's initial rate gap (40's groups), district units")
ggsave(file.path(OUT, "figures", sprintf("%s_grouped.png", PFX)), g3, width = 12, height = 6, dpi = 150)
cat("done:", format(Sys.time() - t0), "\n")
