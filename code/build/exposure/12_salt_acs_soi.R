# Inputs for the parcel-level SALT treatment, part 2 (design: border_parcel_rd_design.md §10, revised 2026-11-04).
#   acs17_owners_ranked.parquet: 2017 ACS owner-occupier household heads with
#     u_val = rank in the PUMA's owner distribution of reported house value (weighted midpoint rank, 0-1),
#     u_inc = rank in the PUMA's distribution of household income over ALL households (owners and renters),
#     filing status (married -> joint; else head of household with children; else single), dependents (0-3),
#     imputed mortgage interest (build/acs/02), state, PUMA (2010 vintage).
#   soi17_county_cdf.parquet: per county (TY2017, the last pre-TCJA year), the AGI distribution of returns from the 8 SOI
#     stubs: CDF at 1, 10k, 25k, 50k, 75k, 100k, 200k; linear within closed bins; above 200k a Pareto tail with alpha from the
#     stub's mean AGI (alpha = m / (m - 200k)); the share of returns under $1 sits at AGI 0. Also returns and itemisers
#     (N1, N04470). Counties with a suppressed stub take the state's distribution.
#   qagi(u, county): the inverse CDF is applied on the parcel side (13), not here.
suppressPackageStartupMessages({library(data.table); library(duckdb)})
source("code/R/paths.R"); BUILT <- file.path(DATA, "built/exposure")
con <- db_open("database.db")
h <- dq("SELECT serial, statefip, puma, hhwt, hhincome, ownershp, valueh, marst, nchild, imp_mort_interest
  FROM acs_microdata WHERE year = 2017 AND pernum = 1 AND gq IN (1, 2) AND statefip <= 56 AND ownershp IN (1, 2)", con)
dbDisconnect(con, shutdown = TRUE)
h[, `:=`(puma5 = sprintf("%02d%05d", statefip, puma), inc = fifelse(hhincome == 9999999, NA_real_, as.numeric(hhincome)))]
wrank <- function(x, w) { o <- order(x); cw <- cumsum(w[o]); r <- numeric(length(x)); r[o] <- (cw - w[o] / 2) / sum(w); r }
h[!is.na(inc), u_inc := wrank(inc, hhwt), by = puma5]
o <- h[ownershp == 1 & valueh > 0 & valueh < 9999998 & !is.na(u_inc)]
o[, u_val := wrank(valueh, hhwt), by = puma5]
o[, `:=`(mstat = fifelse(marst == 1L, "married, jointly", fifelse(nchild > 0, "head of household", "single")), depx = pmin(nchild, 3L),
         mi = pmax(0, fcoalesce(imp_mort_interest, 0)))]
o <- o[, .(serial, statefip, puma5, hhwt, valueh, inc, u_val, u_inc, mstat, depx, mi)]
cat("ACS 2017 households:", nrow(h), "| owners ranked:", nrow(o), "| PUMAs:", uniqueN(o$puma5), "| owners per PUMA p10/p50:", quantile(o[, .N, by = puma5]$N, c(.1, .5)), "\n")
# SOI county AGI distributions, TY2017
x <- fread(file.path(DATA, "SOI/county_returns_w_agi/17incyallagi.csv"), select = c("STATEFIPS", "STATE", "COUNTYFIPS", "agi_stub", "N1", "A00100", "N04470"))
setnames(x, tolower(names(x)))
x[, key := fifelse(countyfips == 0, sprintf("%02d", statefips), sprintf("%02d%03d", statefips, countyfips))]
E <- c(1, 1e4, 2.5e4, 5e4, 7.5e4, 1e5, 2e5)   # upper edges of stubs 1-7
cdf <- x[, { n <- n1[order(agi_stub)]; ok <- length(n) == 8 && all(n > 0); F <- cumsum(n) / sum(n)
  m8 <- if (ok) a00100[agi_stub == 8] * 1000 / n1[agi_stub == 8] else NA_real_
  .(state = state[1], level = fifelse(countyfips[1] == 0, "state", "county"), ok = ok, returns = sum(n1), itemizers = sum(n04470),
    F1 = F[1], F10k = F[2], F25k = F[3], F50k = F[4], F75k = F[5], F100k = F[6], F200k = F[7], mean_top = m8,
    alpha = if (ok) max(1.05, m8 / (m8 - 2e5)) else NA_real_) }, by = key]
cdf[, sh_itemize := itemizers / returns]
cat("SOI 2017 counties:", cdf[level == "county", .N], "| usable:", cdf[level == "county", sum(ok)], "| alpha p10/50/90:", round(quantile(cdf[level == "county" & ok == TRUE, alpha], c(.1, .5, .9)), 2),
    "| itemiser share p10/50/90:", round(quantile(cdf[level == "county", sh_itemize], c(.1, .5, .9)), 3), "\n")
pq <- function(z, fn) { con <- dbConnect(duckdb()); duckdb_register(con, "z", z); dbExecute(con, sprintf("COPY z TO '%s' (FORMAT parquet)", fn)); dbDisconnect(con, shutdown = TRUE) }
pq(o, file.path(BUILT, "acs17_owners_ranked.parquet")); pq(cdf, file.path(BUILT, "soi17_county_cdf.parquet"))
# check: implied county mean AGI from the fitted distribution vs SOI mean AGI per return
q <- function(u, r) { Fs <- c(r$F1, r$F10k, r$F25k, r$F50k, r$F75k, r$F100k, r$F200k); ifelse(u <= Fs[1], 0, ifelse(u <= Fs[7], approx(Fs, E, xout = pmin(u, Fs[7]), ties = "ordered")$y, 2e5 * ((1 - Fs[7]) / (1 - u))^(1 / r$alpha))) }
u <- (seq_len(2000) - 0.5) / 2000
chk <- cdf[level == "county" & ok == TRUE][sample(.N, 200), .(fit_mean = mean(q(u, .SD))), by = key]
chk <- merge(chk, x[, .(soi_mean = sum(a00100) * 1000 / sum(n1)), by = key], by = "key")
cat("check, 200 counties: corr(fitted mean AGI, SOI mean AGI)", round(cor(chk$fit_mean, chk$soi_mean), 3), "| median ratio", round(median(chk$fit_mean / chk$soi_mean), 3), "\n")
