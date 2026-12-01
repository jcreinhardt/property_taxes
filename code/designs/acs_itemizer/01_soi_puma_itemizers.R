# SOI ZIP x AGI-stub tables -> 2010 PUMA x stub x tax year: returns, itemizers, SALT components (2026-11-06).
# ZIP -> ZCTA (same code) -> 2010 tracts by housing-unit share (Census ZCTA-tract relationship file, HUPT / ZHU)
# -> 2010 PUMA (Census tract-PUMA relationship file). Suppressed ZIP x stub cells (returns = 0 in the source, < 20 returns)
# drop out; PUMA x stub shares come from the ZIPs that report. State x stub from the SOI state file (10 stubs collapsed to
# the ZIP file's 6; the 200k+ detail kept for the ACS top bins) is the fallback for thin PUMA cells.
# Output: data/built/acs_itemizer/soi_puma_stub.csv (puma5, year, agi_stub, returns, n_item, n_pt, a_pt, n_mi, a_mi, n_sit,
#   a_sit, n_ch, a_ch, n_salt, a_salt, sh_item, sh_zip_matched), soi_state_stub.csv (state x 10 stubs).
suppressPackageStartupMessages({library(data.table); library(duckdb)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); BUILT <- file.path(DATA, "built/acs_itemizer"); dir.create(BUILT, showWarnings = FALSE)

# ---- crosswalk ZIP -> PUMA -------------------------------------------------------------------------------------------------
zt <- fread(file.path(DATA, "external/zcta_rel/zcta_tract_rel_10.txt"), colClasses = "character", select = c("ZCTA5", "GEOID", "HUPT", "ZHU", "POPPT", "ZPOP"))
zt[, `:=`(hu = as.numeric(HUPT), zhu = as.numeric(ZHU), pop = as.numeric(POPPT), zpop = as.numeric(ZPOP))]
tp <- fread(file.path(DATA, "external/puma_rel/2010_Census_Tract_to_2010_PUMA.txt"), colClasses = "character")
tp[, `:=`(GEOID = paste0(STATEFP, COUNTYFP, TRACTCE), puma5 = paste0(STATEFP, PUMA5CE))]
zp <- merge(zt, tp[, .(GEOID, puma5)], by = "GEOID")[, .(hu = sum(hu), pop = sum(pop), zhu = zhu[1], zpop = zpop[1]), by = .(zip = as.integer(ZCTA5), puma5)]
zp[, w := fifelse(zhu > 0, hu / zhu, fifelse(zpop > 0, pop / zpop, 1 / .N)), by = zip]
zp[, w := w / sum(w), by = zip]
cat("ZCTAs:", uniqueN(zp$zip), "| ZCTA-PUMA pieces:", nrow(zp), "| PUMAs:", uniqueN(zp$puma5), "| share of ZCTAs in one PUMA:", round(zp[, .N, by = zip][, mean(N == 1)], 3), "\n")

# ---- SOI ZIP x stub ------------------------------------------------------------------------------------------------------
con <- db_open("database.db")
z <- dq("SELECT year, zipcode::INT zip, agi_stub, returns, returns_w_items n_item, property_taxes_returns n_pt, property_taxes_amount a_pt,
  mortgage_interest_returns n_mi, mortgage_interest_amount a_mi, state_and_local_income_taxes_returns n_sit, state_and_local_income_taxes_amount a_sit,
  charitable_contributions_returns n_ch, charitable_contributions_amount a_ch, taxes_paid_returns n_salt, taxes_paid_amount a_salt,
  state_and_local_sales_tax_returns n_sales, state_and_local_sales_tax_amount a_sales
  FROM returns_zipcode_agi WHERE zipcode::INT > 0 AND returns > 0", con)
st <- dq("SELECT year, state, agi_stub, returns, returns_w_items n_item, property_taxes_returns n_pt, property_taxes_amount a_pt,
  mortgage_interest_returns n_mi, mortgage_interest_amount a_mi, state_and_local_income_taxes_returns n_sit, state_and_local_income_taxes_amount a_sit,
  charitable_contributions_returns n_ch, charitable_contributions_amount a_ch, taxes_paid_returns n_salt, taxes_paid_amount a_salt
  FROM returns_state", con)
dbDisconnect(con, shutdown = TRUE)
vars <- c("returns", "n_item", "n_pt", "a_pt", "n_mi", "a_mi", "n_sit", "a_sit", "n_ch", "a_ch", "n_salt", "a_salt", "n_sales", "a_sales")
z[, (vars) := lapply(.SD, as.numeric), .SDcols = vars]
zz <- merge(z, zp[, .(zip, puma5, w)], by = "zip", allow.cartesian = TRUE)
cat("ZIP-year-stub rows:", nrow(z), "| matched to a PUMA:", round(100 * sum(z$returns[z$zip %in% zp$zip]) / sum(z$returns), 2), "% of returns\n")
pz <- zz[, c(lapply(.SD, \(x) sum(x * w)), .(n_zip = uniqueN(zip))), by = .(puma5, year, agi_stub), .SDcols = vars]
pz[, sh_item := n_item / returns]
# state-level: collapse 10 stubs to the ZIP file's 6 (1-3 -> 1 <25k, 4 -> 2, 5 -> 3, 6 -> 4, 7 -> 5, 8-10 -> 6) and keep 8-10 separately
st[, (vars[1:12]) := lapply(.SD, as.numeric), .SDcols = vars[1:12]]
st[, stub6 := c(1L, 1L, 1L, 2L, 3L, 4L, 5L, 6L, 6L, 6L)[agi_stub]]
st6 <- st[, lapply(.SD, sum), by = .(state, year, agi_stub = stub6), .SDcols = vars[1:12]][, sh_item := n_item / returns]
fwrite(pz, file.path(BUILT, "soi_puma_stub.csv")); fwrite(st, file.path(BUILT, "soi_state_stub10.csv")); fwrite(st6, file.path(BUILT, "soi_state_stub.csv"))

sink(file.path(OUT, "01_soi_puma_itemizers.txt"), split = TRUE)
cat("SOI ZIP x AGI stub -> 2010 PUMA. PUMAs with data by year:\n"); print(pz[, .(pumas = uniqueN(puma5), returns_m = round(sum(returns) / 1e6, 1), item_m = round(sum(n_item) / 1e6, 1)), by = year][order(year)])
cat("\nTY2016 itemizer share by stub: PUMA-aggregated ZIP file vs state file\n")
print(merge(pz[year == 2016, .(zip_file = sum(n_item) / sum(returns)), by = agi_stub], st6[year == 2016, .(state_file = sum(n_item) / sum(returns)), by = agi_stub], by = "agi_stub"))
cat("\nTY2016 PUMA x stub cell sizes (returns): quantiles\n"); print(pz[year == 2016, as.list(round(quantile(returns, c(.01, .05, .1, .25, .5)))), by = agi_stub])
cat("\nTY2016 itemizer share across PUMAs (all stubs pooled): quantiles\n"); print(pz[year == 2016, .(sh = sum(n_item) / sum(returns)), by = puma5][, round(quantile(sh, c(.05, .25, .5, .75, .95)), 3)])
cat("\nTY2016 among itemizers, share claiming each component by stub (ZIP file, national):\n")
print(pz[year == 2016, .(pt = sum(n_pt) / sum(n_item), mi = sum(n_mi) / sum(n_item), sit = sum(n_sit) / sum(n_item), sales = sum(n_sales) / sum(n_item), ch = sum(n_ch) / sum(n_item),
  a_pt = 1000 * sum(a_pt) / sum(n_pt), a_mi = 1000 * sum(a_mi) / sum(n_mi), a_sit = 1000 * sum(a_sit) / sum(n_sit), a_ch = 1000 * sum(a_ch) / sum(n_ch), a_salt = 1000 * sum(a_salt) / sum(n_salt)), by = agi_stub][order(agi_stub)][, lapply(.SD, round, 3)])
sink()
