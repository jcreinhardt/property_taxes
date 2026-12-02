# ZIP-level federal deduction factor for owner-occupied homes under 2017 and 2018 law (agreed with the user 2026-11-05).
#   x_L,z  = itemising owners / owner households: SOI returns deducting real estate tax (N18500) in tax year L over ACS 2013-17
#            owner-occupied units of the ZCTA (tract owners allocated by the ZCTA's share of the tract's housing units), capped at 1.
#   m_L,z  = mean federal marginal rate of the top x_L,z of the ZIP's owners by AGI. Owners: the 2017 ACS owner households of the
#            ZIP's PUMA with their rank in the PUMA's income distribution over all households; ranks mapped onto the TY2017 SOI
#            AGI distribution of the ZIP's county (linear within bins, Pareto above $200k; 12_salt_acs_soi.R); marginal rate from
#            the TAXSIM grid (11_salt_grids.R) at that AGI, the owner's filing status and dependents, and the ZIP's TY2017 mean
#            SALT per return claiming taxes paid (A18300 / N18300) and mean mortgage interest per itemiser (A19300 / N04470), under
#            law L (the 2018 grid applies the $10k cap). Incomes are held at their 2017 distribution in both years.
#   F_L,z  = dollar-weighted (agreed with the user): sum over the top x_L,z owners of tax_i * mr_i / sum over all owners of tax_i, i.e.
#            the itemisers' share of owners' property-tax dollars times their bill-weighted marginal rate (tax_i = ACS imputed
#            property tax, build/acs/02, top-code corrected). FO_L,z = x_L,z * m_L,z (owner-weighted, first version) kept alongside.
# ZIP -> county: the HUD crosswalk county with the largest residential share (2017); ZIP -> PUMA: the PUMA holding most of the
# ZCTA's housing units. Output: data/built/exposure/zip_deduction_factor.parquet (+ csv summary in output/build/exposure/).
suppressPackageStartupMessages({library(data.table); library(duckdb)})
source("code/R/paths.R"); B <- file.path(DATA, "built/exposure"); OUT <- out_dir("build/exposure")
con <- db_open("database.db")
hud <- dq("SELECT lpad(CAST(CAST(zipcode AS INTEGER) AS VARCHAR), 5, '0') zip, lpad(CAST(CAST(county AS INTEGER) AS VARCHAR), 5, '0') fips, res_ratio, year FROM hud_zip_to_county", con)
dbDisconnect(con, shutdown = TRUE)
hud <- hud[, .SD[year == year[which.min(abs(year - 2017))]], by = zip][order(-res_ratio)][!duplicated(zip), .(zip, fips)]
## owners per ZCTA and ZCTA -> PUMA
rel <- fread(file.path(DATA, "external/zcta_rel/zcta_tract_rel_10.txt"), colClasses = c(ZCTA5 = "character", GEOID = "character"))
acs <- fread(file.path(DATA, "external/acs17_tract.csv"), select = c("GEOID", "ownE"), colClasses = c(GEOID = "character"))
own <- merge(rel[, .(zip = ZCTA5, GEOID, w = TRHUPCT / 100, hu = HUPT)], acs, by = "GEOID")[, .(owners = sum(ownE * w, na.rm = TRUE)), by = zip]
x10 <- fread(file.path(DATA, "external/puma_rel/2010_Census_Tract_to_2010_PUMA.txt"), colClasses = "character")[, .(GEOID = paste0(STATEFP, COUNTYFP, TRACTCE), puma5 = paste0(STATEFP, PUMA5CE))]
zp <- merge(rel[, .(zip = ZCTA5, GEOID, hu = HUPT)], x10, by = "GEOID")[, .(hu = sum(hu)), by = .(zip, puma5)][order(-hu)][!duplicated(zip), .(zip, puma5)]
## SOI ZIP files 2017 and 2018 (sum over AGI stubs)
soi <- function(y) { f <- file.path(DATA, sprintf("SOI/zipcode_returns_w_agi/%02dzpallagi.csv", y %% 100)); h <- tolower(names(fread(f, nrows = 0)))
  x <- fread(f, col.names = h)[zipcode > 0 & zipcode != 99999]
  x[, .(returns = sum(n1), itemizers = sum(n04470), re_deductors = sum(n18500), n_taxes = sum(n18300), a_taxes = sum(a18300) * 1000, a_mi = sum(a19300) * 1000), by = .(zip = sprintf("%05d", zipcode))][, year := y] }
s <- rbind(soi(2017), soi(2018))
z <- merge(merge(merge(dcast(s, zip ~ year, value.var = c("returns", "itemizers", "re_deductors", "n_taxes", "a_taxes", "a_mi")), own, by = "zip", all.x = TRUE), zp, by = "zip", all.x = TRUE), hud, by = "zip", all.x = TRUE)
z[, `:=`(x17 = pmin(1, re_deductors_2017 / owners), x18 = pmin(1, re_deductors_2018 / owners),
         salt = fifelse(n_taxes_2017 > 0, a_taxes_2017 / n_taxes_2017, NA_real_), mi = fifelse(itemizers_2017 > 0, a_mi_2017 / itemizers_2017, NA_real_))]
z <- z[owners > 0 & !is.na(puma5) & !is.na(fips) & is.finite(x17) & is.finite(x18)]
cat("ZIPs with owners, PUMA, county and SOI:", nrow(z), "| x17 p10/50/90:", round(quantile(z$x17, c(.1, .5, .9)), 3), "| x18:", round(quantile(z$x18, c(.1, .5, .9)), 3),
    "| share capped at 1: 2017", round(mean(z$x17 >= 1), 3), "2018", round(mean(z$x18 >= 1), 3), "\n")
## owners' AGI: PUMA owners' income ranks mapped onto the ZIP's county AGI distribution
ow <- as.data.table(dbGetQuery(dbConnect(duckdb()), sprintf("SELECT serial, puma5, hhwt, u_inc, mstat, depx FROM read_parquet('%s')", file.path(B, "acs17_owners_ranked.parquet"))))
con <- db_open("database.db"); pt <- dq("SELECT serial, greatest(coalesce(imp_proptx, 0), 0) AS tax FROM acs_microdata WHERE year = 2017 AND pernum = 1 AND ownershp = 1", con); dbDisconnect(con, shutdown = TRUE)
ow <- merge(ow, pt, by = "serial")
cdf <- as.data.table(dbGetQuery(dbConnect(duckdb()), sprintf("SELECT * FROM read_parquet('%s')", file.path(B, "soi17_county_cdf.parquet"))))
cf <- cdf[level == "county" & ok == TRUE, .(fips = key, F1, F10k, F25k, F50k, F75k, F100k, F200k, alpha)]
cs <- cdf[level == "state", .(stf = key, F1, F10k, F25k, F50k, F75k, F100k, F200k, alpha)]
z[, stf := substr(fips, 1, 2)]
zc <- merge(z[, .(zip, fips, stf)], cf, by = "fips", all.x = TRUE)
zc <- rbind(zc[!is.na(F1)], merge(zc[is.na(F1), .(zip, fips, stf)], cs, by = "stf"), fill = TRUE)
m <- merge(z[, .(zip, puma5, x17, x18, salt, mi)], ow, by = "puma5", allow.cartesian = TRUE)
m <- merge(m, zc[, .(zip, F1, F10k, F25k, F50k, F75k, F100k, F200k, alpha)], by = "zip")
E <- c(1, 1e4, 2.5e4, 5e4, 7.5e4, 1e5, 2e5); Fm <- as.matrix(m[, .(F1, F10k, F25k, F50k, F75k, F100k, F200k)]); u <- m$u_inc
agi <- numeric(nrow(m)); top <- u > Fm[, 7]; low <- u <= Fm[, 1]; mid <- !top & !low
k <- rowSums(u[mid] > Fm[mid, , drop = FALSE]); Fl <- Fm[mid, , drop = FALSE][cbind(seq_len(sum(mid)), k)]; Fh <- Fm[mid, , drop = FALSE][cbind(seq_len(sum(mid)), k + 1)]
agi[mid] <- E[k] + (E[k + 1] - E[k]) * (u[mid] - Fl) / pmax(Fh - Fl, 1e-12); agi[top] <- 2e5 * ((1 - Fm[top, 7]) / pmax(1 - u[top], 1e-6))^(1 / m$alpha[top])
m[, agi := pmin(agi, 3e6)][, depx := pmin(fifelse(mstat == "head of household", pmax(depx, 1L), depx), 3L)]
## marginal federal rate from the grid (trilinear in AGI, SALT, mortgage interest), both laws
fg <- as.data.table(dbGetQuery(dbConnect(duckdb()), sprintf("SELECT law, mstat, depx, agi, salt, mi, frate FROM read_parquet('%s')", file.path(B, "salt_fed_grid.parquet"))))
AG <- sort(unique(fg$agi)); SG <- sort(unique(fg$salt)); MG <- sort(unique(fg$mi)); setkey(fg, law, mstat, depx, agi, salt, mi)
lin1 <- function(xg, x) { x <- pmin(pmax(x, xg[1]), xg[length(xg)]); i <- pmax(1L, pmin(findInterval(x, xg), length(xg) - 1L)); list(i = i, w = (x - xg[i]) / (xg[i + 1] - xg[i])) }
la <- lin1(AG, m$agi); ls <- lin1(SG, fcoalesce(m$salt, 0)); lm <- lin1(MG, fcoalesce(m$mi, 0))
fr <- function(L) { r <- 0; for (da in 0:1) for (ds in 0:1) for (dm in 0:1) {
  w <- (if (da) la$w else 1 - la$w) * (if (ds) ls$w else 1 - ls$w) * (if (dm) lm$w else 1 - lm$w)
  r <- r + w * fg[.(L, m$mstat, m$depx, AG[la$i + da], SG[ls$i + ds], MG[lm$i + dm])]$frate }
  r / 100 }
m[, `:=`(mr17 = fr(2017L), mr18 = fr(2018L))]
## top x share of owners by AGI within each ZIP (owner weights); mean marginal rate among them
topdw <- function(a, w, t, v, x) { if (x <= 0 || sum(w * t) <= 0) return(c(0, 0)); o <- order(-a); cw <- cumsum(w[o]) / sum(w); k <- cw <= x | c(TRUE, head(cw, -1) < x)
  tw <- (w * t)[o][k]; c(sum(tw) / sum(w * t), sum(tw * v[o][k]) / max(sum(tw), 1e-9)) }   # itemisers' dollar share, their bill-weighted marginal rate
topmean <- function(a, w, v, x) { o <- order(-a); cw <- cumsum(w[o]) / sum(w); k <- cw <= x | c(TRUE, head(cw, -1) < x)   # include the household that crosses x
  if (x <= 0) return(0); sum((w[o] * v[o])[k]) / sum(w[o][k]) }
r <- m[, { a17 <- topdw(agi, hhwt, tax, mr17, x17[1]); a18 <- topdw(agi, hhwt, tax, mr18, x18[1])
  .(owners_acs = .N, m17 = topmean(agi, hhwt, mr17, x17[1]), m18 = topmean(agi, hhwt, mr18, x18[1]), m17_all = weighted.mean(mr17, hhwt), m18_all = weighted.mean(mr18, hhwt), agi_med = median(agi),
    dsh17 = a17[1], mdw17 = a17[2], dsh18 = a18[1], mdw18 = a18[2]) }, by = zip]
z <- merge(z, r, by = "zip"); z[, `:=`(FO17 = x17 * m17, FO18 = x18 * m18, F17 = dsh17 * mdw17, F18 = dsh18 * mdw18)]
pq <- function(d, f) { c2 <- dbConnect(duckdb()); duckdb_register(c2, "d", d); dbExecute(c2, sprintf("COPY d TO '%s' (FORMAT parquet)", f)); dbDisconnect(c2, shutdown = TRUE) }
pq(z[, .(zip, fips, puma5, owners, re_deductors_2017, re_deductors_2018, x17, x18, salt, mi, m17, m18, m17_all, m18_all, agi_med, dsh17, dsh18, mdw17, mdw18, FO17, FO18, F17, F18)], file.path(B, "zip_deduction_factor.parquet"))
sm <- z[, .(zips = .N, x17 = weighted.mean(x17, owners), x18 = weighted.mean(x18, owners), m17 = weighted.mean(m17, owners), m18 = weighted.mean(m18, owners), F17 = weighted.mean(F17, owners), F18 = weighted.mean(F18, owners)), by = .(st = substr(fips, 1, 2))]
fwrite(sm, file.path(OUT, "13_zip_deduction_factor_by_state.csv"))
cat("owner-weighted means: x17", round(z[, weighted.mean(x17, owners)], 3), "x18", round(z[, weighted.mean(x18, owners)], 3), "| m17 (top x)", round(z[, weighted.mean(m17, owners)], 3),
    "m18", round(z[, weighted.mean(m18, owners)], 3), "| m17 all owners", round(z[, weighted.mean(m17_all, owners)], 3), "| F17", round(z[, weighted.mean(F17, owners)], 3), "F18", round(z[, weighted.mean(F18, owners)], 3), "\n")
cat("dollar shares of itemisers: 2017", round(z[, weighted.mean(dsh17, owners)], 3), "2018", round(z[, weighted.mean(dsh18, owners)], 3), "| owner-weighted versions FO17", round(z[, weighted.mean(FO17, owners)], 3), "FO18", round(z[, weighted.mean(FO18, owners)], 3), "\n")
cat("F17 - F18 p10/50/90:", round(quantile(z$F17 - z$F18, c(.1, .5, .9)), 3), "\n")
