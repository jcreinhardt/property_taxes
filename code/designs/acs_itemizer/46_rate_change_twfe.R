# Two-way fixed effects regressions of the year-to-year change in a county's post-itemisation state income tax rate on
# (a) the number of returns filed, (b) the number of returns in the top AGI class ($200k or more), (c) the share of returns in
# that class (user, 2026-12-09).
#   d_tau_ct = tau_ct - tau_c,t-1 (build/soi/22, pp of AGI; same county code in consecutive SOI files), t = 2012-2022;
#   regressors in year t from the SOI county file (build/soi/19): returns (N1, all classes, in thousands), returns in the top
#   class (N1 of class 8, in thousands), top share (class 8 / all, in %);
#   county and year fixed effects, standard errors clustered by state (the rates move with state tax law); weighted by the
#   county's 2016 SOI returns (user, 2026-12-09; counties without a 2016 file code drop out; unweighted version dropped, same day).
# Top class folded into $100-200k (starred, fewer than 20 returns): (b) and (c) are missing and those county-years drop out of
# (b) and (c); (a) is also run on that common sample. All other county-years are used, including the flagged ones.
# Inputs: data/built/soi/county_taxsim_rates.csv, data/built/soi/county_agi_excel.csv.gz.
# Output: output/designs/acs_itemizer/46_rate_change_twfe.txt.
suppressPackageStartupMessages({library(data.table); library(fixest)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer")
S <- fread(file.path(DATA, "built/soi/county_taxsim_rates.csv"))[order(statefips, countyfips, year)]
S[, `:=`(d_tau = tau - shift(tau), gap = year - shift(year)), by = .(statefips, countyfips)]
X <- fread(file.path(DATA, "built/soi/county_agi_excel.csv.gz"), select = c("year", "statefips", "countyfips", "agi_stub", "N1"))[countyfips != 0 & year >= 2012]
X <- dcast(X[agi_stub %in% c(0, 8)], year + statefips + countyfips ~ agi_stub, value.var = "N1")
setnames(X, c("0", "8"), c("returns", "returns_top"))
D <- merge(S[!is.na(d_tau) & gap == 1L, .(year, statefips, state, countyfips, d_tau, tau)], X, by = c("year", "statefips", "countyfips"))
D[, `:=`(county = statefips * 1000L + countyfips, returns_k = returns / 1e3, returns_top_k = returns_top / 1e3, top_share = 100 * returns_top / returns)]
D[, common := !is.na(returns_top)]
X11 <- fread(file.path(DATA, "built/soi/county_agi_excel.csv.gz"), select = c("year", "statefips", "countyfips", "agi_stub", "N1"))[countyfips != 0 & year == 2016 & agi_stub == 0]
D <- merge(D, X11[, .(statefips, countyfips, w16 = N1)], by = c("statefips", "countyfips"), all.x = TRUE)

mw <- list(
  `(a) returns` = feols(d_tau ~ returns_k | county + year, D[!is.na(w16)], weights = ~w16, cluster = ~state),
  `(b) top-class returns` = feols(d_tau ~ returns_top_k | county + year, D[!is.na(w16)], weights = ~w16, cluster = ~state),
  `(c) top-class share` = feols(d_tau ~ top_share | county + year, D[!is.na(w16)], weights = ~w16, cluster = ~state),
  `(a) on the (b)-(c) sample` = feols(d_tau ~ returns_k | county + year, D[!is.na(w16) & common == TRUE], weights = ~w16, cluster = ~state))

sink(file.path(OUT, "46_rate_change_twfe.txt"), split = TRUE)
cat("Change in the county's post-itemisation state income tax rate (pp of AGI), TY2012-2022, county and year FE, SE clustered by state (51)\n")
cat(sprintf("County-years: %s (counties %s); top class folded (b, c missing): %s\n\n", format(nrow(D), big.mark = ","), format(uniqueN(D$county), big.mark = ","), format(D[common == FALSE, .N], big.mark = ",")))
cat(sprintf("== Weighted by 2016 SOI returns (county-years without a 2016 county code: %d) ==\n", D[is.na(w16), .N]))
print(etable(mw, digits = 4, digits.stats = 4, fitstat = ~ n + r2 + wr2, signif.code = c("***" = 0.01, "**" = 0.05, "*" = 0.10)))
cat("\nRegressors (county-years in the regression samples): mean, SD, within-county SD (after county and year FE)\n")
for (v in c("returns_k", "returns_top_k", "top_share")) { z <- D[!is.na(get(v))]
  r <- resid(feols(as.formula(paste(v, "~ 1 | county + year")), z))
  cat(sprintf("  %-14s mean %9.3f  SD %9.3f  within SD %7.3f\n", v, z[, mean(get(v))], z[, sd(get(v))], sd(r))) }
cat(sprintf("  %-14s mean %9.3f  SD %9.3f\n", "d_tau", D[, mean(d_tau)], D[, sd(d_tau)]))
cat("\nScale: one within-county SD of the regressor times the coefficient, in pp of d_tau\n")
for (i in 1:3) { v <- names(coef(mw[[i]])); zw <- D[!is.na(get(v)) & !is.na(w16)]; rw <- resid(feols(as.formula(paste(v, "~ 1 | county + year")), zw, weights = ~w16))
  wsd <- sqrt(sum(zw$w16[!is.na(rw)] * rw[!is.na(rw)]^2) / sum(zw$w16[!is.na(rw)]))
  cat(sprintf("  %-24s weighted within SD %.3f -> %.4f pp\n", names(mw)[i], wsd, coef(mw[[i]])[[1]] * wsd)) }
sink()
