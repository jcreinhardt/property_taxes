# Post-itemisation state income tax rates by state x TY 1997-2023 from TAXSIM on synthetic returns built from SOI Historic
# Table 2 (user, 2026-12-01), the SOI counterpart of designs/acs_itemizer/12 and 42 (TAXSIM on ACS heads, 2012-2021).
# Synthetic returns: the AGI points of 16_dpln_fit.R (15 per class, averaging the class's SOI mean). At each point a, by linear
# interpolation in AGI between the class means of the state-year (constant beyond the first and last; classes with AGI > 0):
#   - joint share (joint returns / returns): records "married, jointly" and non-joint, weighted by the share; non-joint
#     records with dependants file as head of household, else single;
#   - income shares of AGI: wages, taxable interest, ordinary dividends, net capital gain (TAXSIM long-term gains), taxable
#     pensions + IRA distributions, unemployment compensation; the residual 1 - all shares - taxable Social Security goes to
#     other property income (otherprop; adjustments make it negative in places); Social Security is left out (user), so
#     TAXSIM's AGI is a x (1 - Social Security share);
#   - dependants per return, d: records with floor(d) and floor(d) + 1 dependants (aged 10), weights matching d. Recorded for
#     1997-2000 and 2009-2018; imputed (user): 2002-2008 = (exemptions - returns - joint returns) / returns + g, g the gap
#     between recorded dependants and that formula in 2009-2011 (filers claimed by someone else have no own exemption),
#     averaged over the three years at each AGI; 2019-2023 = (individuals - returns - joint returns) / returns + h, h the same
#     gap in 2018; 2001 (no item) = the mean of the 2000 and 2002 curves;
#   - ages, 2015+ only (elderly returns = primary filer 60+): records with filer (and spouse) aged 67, weight = elderly share,
#     and aged 40; before 2015 all aged 40. A no-ages variant (all aged 40) is kept for 2015-2023.
# TAXSIM (usincometaxes 0.7.1, each year's law): state income tax (siitax, floored at 0 as in designs/acs_itemizer/02) and the
# federal marginal rate (frate). Class rates: ATR_b = sum w siitax / sum w a; MTR_b = sum w a frate / sum w a.
# State-year (classes with AGI > 0, weighted by SOI class AGI, as 12):
#   atr    = sum_b AGI_b ATR_b / sum_b AGI_b
#   offset = sum_b MTR_b x deducted state and local income tax_b / sum_b AGI_b (A18425; 2018+ x min(1, limited SALT /
#            SALT claimed), the $10k cap allocated pro rata, as 12)
#   tau    = max(atr - offset, 0) (pp of AGI; floored at 0, user 2026-12-01: in the states without a broad income tax --
#            AK FL NV SD TX WA WY, NH and TN before their interest and dividends taxes ended -- residents deduct taxes paid to
#            other states and prior-year taxes, which TAXSIM's resident tax does not include, so atr - offset was down to -0.28);
#            atr_noage, offset_noage, tau_noage the same without ages (= main before 2015).
# Inputs: data/built/soi/ht2_state_bins.csv (14), dpln_points.csv (16). Outputs: data/built/soi/soi_taxsim_rates.csv,
#   soi_taxsim_bins.csv, taxsim_soi_cache.csv.gz (TAXSIM inputs and results, reused when the inputs repeat);
#   output/build/soi/17_soi_taxsim_rates.txt (dependant imputation check, ages, year-to-year changes, ACS comparison).
suppressPackageStartupMessages({library(data.table); library(usincometaxes)})
source("code/R/paths.R"); B <- file.path(DATA, "built/soi"); OUT <- out_dir("build/soi"); K <- 15L
OLD <- 67L; YOUNG <- 40L; KID <- 10L; COMP <- c("wages", "interest", "dividends", "capgain", "pens", "unemp", "ss")
d <- fread(file.path(B, "ht2_state_bins.csv"))[!area %in% c("US", "OA", "PR") & hi > 1][order(area, year, bin)]
d[, `:=`(unemp = fcoalesce(unemp, 0), pens = fcoalesce(pensions, 0) + fcoalesce(ira, 0), m = 1e3 * agi / returns)]
cat(sprintf("Classes with AGI > 0: %d (state x year x class); suppressed unemployment cells set to 0: 1997-2001\n", nrow(d)))

# ---- dependants per return at the class means ---------------------------------------------------------------------------------
d[, `:=`(dep_obs = dependents / returns, base_ex = (exemptions - returns - joint) / returns, base_ind = (individuals - returns - joint) / returns)]
ip <- function(x, y, xo) if (sum(!is.na(y)) >= 2) approx(x, y, xout = xo, rule = 2)$y else rep(NA_real_, length(xo))
curve <- function(s, yr, v, xo) { z <- d[area == s & year == yr]; ip(z$m, z[[v]], xo) }
d[, g := dep_obs - base_ex][, h := dep_obs - base_ind]
d[, dep := dep_obs]
d[year %in% 2002:2008, dep := base_ex + rowMeans(sapply(2009:2011, function(yr) curve(area[1], yr, "g", m))), by = .(area, year)]
d[year %in% 2019:2023, dep := base_ind + curve(area[1], 2018L, "h", m), by = .(area, year)]
d[year == 2001, dep := (curve(area[1], 2000L, "dep", m) + curve(area[1], 2002L, "dep", m)) / 2, by = area]
d[, dep := pmax(dep, 0)]; stopifnot(d[, !anyNA(dep)])
cv <- d[year == 2010, .(bin, m, returns, obs = dep_obs, pred = base_ex + (curve(area[1], 2009L, "g", m) + curve(area[1], 2011L, "g", m)) / 2), by = area]
cv2 <- d[year %in% 2012:2017, .(area, year, returns, obs = dep_obs, ex = base_ex)]

# ---- shares at the class means and interpolation at the points -----------------------------------------------------------------
for (v in COMP) d[, (paste0("c_", v)) := get(v) / agi]
d[, c_other := 1 - rowSums(.SD), .SDcols = paste0("c_", COMP)][, `:=`(s_joint = joint / returns, e_old = fifelse(year >= 2015, elderly / returns, 0))]
SH <- c("s_joint", "dep", "e_old", paste0("c_", c(COMP, "other")))
P <- fread(file.path(B, "dpln_points.csv"))[year %in% unique(d$year)]
P <- P[, { z <- d[area == .BY$area & year == .BY$year]; c(list(bin = bin, k = k, a = agi), lapply(setNames(SH, SH), function(v) approx(z$m, z[[v]], xout = agi, rule = 2)$y)) }, by = .(area, year)]
stopifnot(P[, !anyNA(.SD), .SDcols = SH], P[, all(s_joint >= 0 & s_joint <= 1 & e_old >= 0 & e_old <= 1)])

# ---- records: filing status x dependants x age --------------------------------------------------------------------------------
P[, pid := .I]
R <- rbind(P[, .(pid, joint = 1L, w_s = s_joint)], P[, .(pid, joint = 0L, w_s = 1 - s_joint)])
R <- merge(R, P[, .(pid, d0 = pmin(floor(dep), 9), w1 = fifelse(dep >= 9, 0, dep - floor(dep)))], by = "pid")
R <- rbind(R[, .(pid, joint, w_s, depx = d0, w_d = 1 - w1)], R[, .(pid, joint, w_s, depx = d0 + 1, w_d = w1)])
R <- merge(R, P[, .(pid, e_old)], by = "pid")
R <- rbind(R[, .(pid, joint, w_s, depx, w_d, old = 0L, w_a = 1 - e_old)], R[, .(pid, joint, w_s, depx, w_d, old = 1L, w_a = e_old)])
R <- R[w_s > 0 & w_d > 0 & (w_a > 0 | old == 0L)]                                              # old = 0 kept at w_a = 0 for the no-ages variant
R <- merge(R, P[, c("pid", "area", "year", "bin", "k", "a", paste0("c_", c(COMP, "other"))), with = FALSE], by = "pid")
R[, `:=`(state = area, mstat = fifelse(joint == 1L, "married, jointly", fifelse(depx > 0, "head of household", "single")),
         page = fifelse(old == 1L, OLD, YOUNG), sage = fifelse(joint == 1L, fifelse(old == 1L, OLD, YOUNG), 0L), depx = as.integer(depx),
         pwages = round(a * c_wages), intrec = round(a * c_interest), dividends = round(a * c_dividends), ltcg = round(a * c_capgain),
         pensions = round(a * c_pens), pui = round(a * c_unemp), otherprop = round(a * c_other))]
R[, `:=`(age1 = fifelse(depx >= 1, KID, 0L), age2 = fifelse(depx >= 2, KID, 0L), age3 = fifelse(depx >= 3, KID, 0L))]
IN <- c("year", "state", "mstat", "page", "sage", "depx", "age1", "age2", "age3", "pwages", "intrec", "dividends", "ltcg", "pensions", "pui", "otherprop")
U <- unique(R[, ..IN]); cat(sprintf("Records %s, distinct TAXSIM inputs %s\n", format(nrow(R), big.mark = ","), format(nrow(U), big.mark = ",")))

# ---- TAXSIM (cached) ---------------------------------------------------------------------------------------------------------------
fc <- file.path(B, "taxsim_soi_cache.csv.gz")
C <- if (file.exists(fc)) fread(fc) else data.table()
todo <- if (nrow(C)) U[!C, on = IN] else U
cat(sprintf("TAXSIM: %s cached, %s to run\n", format(nrow(C), big.mark = ","), format(nrow(todo), big.mark = ",")))
if (nrow(todo)) {
  # one call per state x year: in calls mixing states and years, usincometaxes 0.7.1 carried values across returns (Oregon
  # 2020-23: state tax about -$200k on every return; OR and MO differ by call composition in 2-3% of rows; 2026-12-01)
  todo[, taxsimid := .I]; g <- split(todo, by = c("state", "year")); t0 <- Sys.time()
  res <- rbindlist(lapply(seq_along(g), function(i) { if (i %% 200 == 0) cat(sprintf("  call %d of %d, %s\n", i, length(g), format(Sys.time(), "%H:%M:%S")))
    as.data.table(taxsim_calculate_taxes(as.data.frame(g[[i]]), return_all_information = FALSE))[, .(taxsimid, siitax, fiitax, frate)] }))
  cat(sprintf("  %.1f min\n", as.numeric(difftime(Sys.time(), t0, units = "mins"))))
  set.seed(5); chk <- todo[sample(.N, 300)]                                                    # check: single-return calls
  one <- rbindlist(lapply(seq_len(nrow(chk)), function(i) as.data.table(taxsim_calculate_taxes(as.data.frame(chk[i][, taxsimid := 1L]), return_all_information = FALSE))[, .(siitax1 = siitax, fiitax1 = fiitax)]))
  cm <- cbind(merge(chk[, .(taxsimid)], res, by = "taxsimid", sort = FALSE), one)
  cat(sprintf("  check, 300 random returns run alone: state tax differs (> $1) in %d, federal in %d\n", cm[abs(siitax - siitax1) > 1, .N], cm[abs(fiitax - fiitax1) > 1, .N]))
  C <- rbind(C, merge(todo, res, by = "taxsimid")[, -"taxsimid"], fill = TRUE); fwrite(C, fc) }
R <- merge(R, C[, c(IN, "siitax", "frate"), with = FALSE], by = IN, all.x = TRUE); stopifnot(R[, !anyNA(siitax)])
R[, sit := pmax(siitax, 0)]

# ---- class and state-year rates ------------------------------------------------------------------------------------------------------
R[, `:=`(w = w_s * w_d * w_a / K, w0 = fifelse(old == 0L, w_s * w_d / K, 0))]                 # w0: the no-ages variant
cls <- R[, .(atr_b = 100 * sum(w * sit) / sum(w * a), mtr_b = sum(w * a * frate) / sum(w * a),
             atr0_b = 100 * sum(w0 * sit) / sum(w0 * a), mtr0_b = sum(w0 * a * frate) / sum(w0 * a), wsum = sum(w), w0sum = sum(w0)), by = .(area, year, bin)]
stopifnot(cls[, all(abs(wsum - 1) < 1e-9 & abs(w0sum - 1) < 1e-9)])
cls <- merge(d[, .(area, year, bin, lo, hi, returns, agi, sit, salestax, retax, pptax, salt_lim)], cls, by = c("area", "year", "bin"))
cls[, sit_ded := fifelse(year >= 2018, sit * pmin(1, fcoalesce(salt_lim, 0) / pmax(sit + fcoalesce(salestax, 0) + fcoalesce(retax, 0) + fcoalesce(pptax, 0), 1)), sit)]
fwrite(cls[, -c("wsum", "w0sum")], file.path(B, "soi_taxsim_bins.csv"))
S <- cls[, .(atr = sum(agi * atr_b) / sum(agi), offset = 100 * sum(mtr_b / 100 * sit_ded) / sum(agi), atr_noage = sum(agi * atr0_b) / sum(agi),
             offset_noage = 100 * sum(mtr0_b / 100 * sit_ded) / sum(agi), returns = sum(returns), agi = sum(agi)), by = .(st = area, year)]
S[, `:=`(tau = pmax(atr - offset, 0), tau_noage = pmax(atr_noage - offset_noage, 0))]   # floored at 0 (user, 2026-12-01): no-income-tax states
                                                                                          # residents deduct taxes paid elsewhere, which TAXSIM does not see
setcolorder(S, c("st", "year", "atr", "offset", "tau", "atr_noage", "offset_noage", "tau_noage", "returns", "agi"))
fwrite(S[order(st, year)], file.path(B, "soi_taxsim_rates.csv"))

# ---- checks -------------------------------------------------------------------------------------------------------------------------
wm <- function(x, w) sum(x * w) / sum(w)
sink(file.path(OUT, "17_soi_taxsim_rates.txt"))
cat("== Dependants per return: imputation checks ==\n")
cat(sprintf("2010 recorded vs imputed from 2009 and 2011 (exemptions formula + gap): returns-weighted mean %.3f vs %.3f; mean |error| %.3f per return\n",
            cv[, wm(obs, returns)], cv[, wm(pred, returns)], cv[, wm(abs(pred - obs), returns)]))
cat(sprintf("Exemptions formula without the gap, 2012-2017: mean %.3f vs recorded %.3f\n", cv2[, wm(ex, returns)], cv2[, wm(obs, returns)]))
cat(sprintf("Individuals formula gap h in 2018: returns-weighted mean %.3f per return, range over classes [%.3f, %.3f]\n", d[year == 2018, wm(h, returns)], d[year == 2018, min(h)], d[year == 2018, max(h)]))
cat("Dependants per return by year (returns-weighted, 50 states + DC):\n"); print(d[, .(dep = round(wm(dep, returns), 3)), by = year][, paste(year, dep)] |> matrix(ncol = 9) |> noquote())
cat("\n== Rates by year: returns-weighted mean over states (pp of AGI) and SD across states ==\n")
print(S[, .(atr = round(wm(atr, returns), 3), offset = round(wm(offset, returns), 3), tau = round(wm(tau, returns), 3), sd_tau = round(sd(tau), 3),
            atr_noage = round(wm(atr_noage, returns), 3), tau_noage = round(wm(tau_noage, returns), 3)), by = year])
cat("\n== Ages (2015-2023): with ages minus without, pp of AGI ==\n")
print(S[year >= 2015, .(atr_mean = round(wm(atr - atr_noage, returns), 3), atr_max_abs = round(max(abs(atr - atr_noage)), 3), st_max = st[which.max(abs(atr - atr_noage))],
                        tau_mean = round(wm(tau - tau_noage, returns), 3), tau_max_abs = round(max(abs(tau - tau_noage)), 3)), by = year])
cat("\n== Year-to-year changes in atr and tau (pp): returns-weighted mean, mean |change| and SD across states; 2015 = ages enter ==\n")
setorder(S, st, year); S[, `:=`(datr = atr - shift(atr), dtau = tau - shift(tau), datr0 = atr_noage - shift(atr_noage)), by = st]
print(S[!is.na(datr), .(datr = round(wm(datr, returns), 3), abs_datr = round(wm(abs(datr), returns), 3), sd_datr = round(sd(datr), 3),
                        datr_noage = round(wm(datr0, returns), 3), abs_datr_noage = round(wm(abs(datr0), returns), 3),
                        dtau = round(wm(dtau, returns), 3), abs_dtau = round(wm(abs(dtau), returns), 3)), by = year])
cat("\n== Comparison with the ACS-based rates (TAXSIM on ACS heads): 12 (2017, 2018) and 42 (2012-2021) ==\n")
A12 <- fread(file.path(OUTPUT, "designs/acs_itemizer/12_rates_states.csv"))[, .(st, atr17_acs = atr_2017, atr18_acs = atr_2018, tau17_acs = tau_2017, tau18_acs = tau_2018, DIFF_acs = DIFF)]
c12 <- merge(A12, dcast(S[year %in% 2017:2018], st ~ year, value.var = c("atr", "tau")), by = "st")[, DIFF := tau_2018 - tau_2017]
cat(sprintf("50 states: corr atr 2017 %.3f, tau 2017 %.3f, tau 2018 %.3f, DIFF %.3f; mean SOI - ACS: atr 2017 %+.3f, tau 2017 %+.3f, DIFF %+.3f\n",
            c12[, cor(atr_2017, atr17_acs)], c12[, cor(tau_2017, tau17_acs)], c12[, cor(tau_2018, tau18_acs)], c12[, cor(DIFF, DIFF_acs)],
            c12[, mean(atr_2017 - atr17_acs)], c12[, mean(tau_2017 - tau17_acs)], c12[, mean(DIFF - DIFF_acs)]))
print(c12[order(-abs(DIFF - DIFF_acs))][1:10, .(st, atr17_soi = round(atr_2017, 2), atr17_acs = round(atr17_acs, 2), tau17_soi = round(tau_2017, 2), tau17_acs = round(tau17_acs, 2), DIFF_soi = round(DIFF, 2), DIFF_acs = round(DIFF_acs, 2))])
A42 <- fread(file.path(OUTPUT, "designs/acs_itemizer/42_rates_states_years.csv"))[, .(st, year, atr_acs = atr, tau_acs = tau)]
c42 <- merge(S, A42, by = c("st", "year"))
print(c42[, .(states = .N, corr_atr = round(cor(atr, atr_acs), 3), corr_tau = round(cor(tau, tau_acs), 3), mean_atr_soi = round(wm(atr, returns), 2), mean_atr_acs = round(wm(atr_acs, returns), 2)), by = year])
sink(); cat(readLines(file.path(OUT, "17_soi_taxsim_rates.txt")), sep = "\n")
