# State x calendar-year controls of Diop & Green (2026) Table A.1 (2026-11-06): ln per-capita personal income and ln
# population (BEA SAINC1 lines 3 and 2; their source is the Census Bureau, BEA's population is the Census estimate),
# FHFA all-transactions state HPI (annual mean of the quarterly NSA index, 1980Q1 = 100; their Table 1 mean 343, range
# 157-823 is this index, not the purchase-only one) and its annual percentage change, BLS LAUS statewide unemployment
# rate (annual mean of the seasonally adjusted monthly rate, public API v1, no key), real GDP growth (BEA SAGDP1 line 1,
# chained 2017 dollars, % change), and the no-income-tax (AK FL NV NH SD TN TX WA WY) and no-sales-tax (AK DE MT NH OR)
# indicators. 2011-2022, 50 states + DC.
# Inputs: data/external/bea/SAINC1__ALL_AREAS_1929_2025.csv, SAGDP1__ALL_AREAS_1997_2025.csv (apps.bea.gov/regional/zip/
#   SAINC.zip, SAGDP.zip, 2026-11-06), data/external/fhfa/hpi_at_state.csv (fhfa.gov quarterly_datasets), data/external/
#   bls/laus_state_annual.csv (api.bls.gov v1, series LASST..0000000000003, M01-M12 averaged; scratch script bls_laus.py).
# Output: data/built/exposure/state_controls.csv (fips, st, year, pc_income, pop, hpi, dhpi, unemp, gdp_growth, nit, nst).
suppressPackageStartupMessages(library(data.table))
source("code/R/paths.R"); X <- file.path(DATA, "external")
ab <- unique(as.data.table(tigris::fips_codes)[, .(fips = as.integer(state_code), st = state)])[fips <= 56]
stopifnot(nrow(ab) == 51, ab[st == "NY", fips] == 36, ab[st == "IA", fips] == 19)
bea <- function(f, line, name) { d <- fread(file.path(X, "bea", f), colClasses = "character"); d <- d[LineCode == as.character(line) & grepl("^\\d{5}$", GeoFIPS)]
  d[, fips := as.integer(substr(GeoFIPS, 1, 2))][, GeoFIPS := NULL]; d <- d[fips %in% ab$fips]
  d <- melt(d[, c("fips", grep("^\\d{4}$", names(d), value = TRUE)), with = FALSE], id.vars = "fips", variable.name = "year", value.name = name)
  d[, year := as.integer(as.character(year))][, (name) := as.numeric(get(name))][!is.na(get(name))] }
inc <- merge(bea("SAINC1__ALL_AREAS_1929_2025.csv", 3, "pci"), bea("SAINC1__ALL_AREAS_1929_2025.csv", 2, "popn"), by = c("fips", "year"))
gdp <- bea("SAGDP1__ALL_AREAS_1997_2025.csv", 1, "rgdp")[order(fips, year)][, gdp_growth := 100 * (rgdp / shift(rgdp) - 1), by = fips]
hp <- fread(file.path(X, "fhfa/hpi_at_state.csv"), col.names = c("st", "year", "qtr", "hpi"))[, .(hpi = mean(hpi)), by = .(st, year)][order(st, year)][, dhpi := hpi / shift(hpi) - 1, by = st]
hp <- merge(hp, ab, by = "st")
un <- fread(file.path(X, "bls/laus_state_annual.csv"))[, .(fips, year, unemp)]
ctl <- Reduce(\(a, b) merge(a, b, by = c("fips", "year")), list(inc, gdp[, .(fips, year, gdp_growth)], hp[, .(fips, year, hpi, dhpi)], un))[year >= 2010 & year <= 2022]
ctl <- merge(ctl, ab, by = "fips")[, .(fips, st, year, pc_income = log(pci), pop = log(popn), hpi, dhpi, unemp, gdp_growth,
                                      nit = as.integer(st %in% c("AK", "FL", "NV", "NH", "SD", "TN", "TX", "WA", "WY")), nst = as.integer(st %in% c("AK", "DE", "MT", "NH", "OR")))][order(fips, year)]
stopifnot(nrow(ctl) == 51 * 12, !anyNA(ctl))                                           # 2011-2022 (LAUS pull starts 2011)
fwrite(ctl, file.path(DATA, "built/exposure/state_controls.csv"))
cat("state_controls.csv:", nrow(ctl), "rows; 2011-2019 means of the 50 states (D&G Table 1: pc_income 10.60, pop 15.15, hpi 343, dhpi 0.034, unemp 5.57, gdp 1.79):\n")
print(ctl[year %in% 2011:2019 & fips != 11, lapply(.SD, \(v) round(mean(v), 3)), .SDcols = c("pc_income", "pop", "hpi", "dhpi", "unemp", "gdp_growth", "nit", "nst")])
