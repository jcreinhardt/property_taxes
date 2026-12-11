# ZCTA age shares from the ACS 2013-2017 5-year estimates, table B01001 (sex by age) (user, 2026-12-10: age controls for the ZIP
# event studies, as the county 2017 age shares of build/geo/10). Shares of the total population (%): 0-19, 20-24, 25-34, 35-44,
# 45-54, 55-64, 65-74, 75+ (male and female cells summed). ZCTAs approximate ZIP codes (PO-box and single-building ZIPs have none).
# Census API key from the environment (CENSUS_API_KEY, ~/.Renviron); the raw table is cached.
# Output: data/external/acs/acs5_2017_zcta_b01001.csv (raw), data/built/geo/zcta_age_2017.csv (zip, pop17, a00_19 ... a75p).
suppressPackageStartupMessages({library(data.table); library(jsonlite)})
source("code/R/paths.R"); RAW <- file.path(DATA, "external/acs/acs5_2017_zcta_b01001.csv")
V <- sprintf("B01001_%03dE", c(1, 3:25, 27:49))
if (!file.exists(RAW)) {
  u <- sprintf("https://api.census.gov/data/2017/acs/acs5?get=%s&for=zip%%20code%%20tabulation%%20area:*&key=%s", paste(V, collapse = ","), Sys.getenv("CENSUS_API_KEY"))
  j <- fromJSON(u); x <- as.data.table(j[-1, , drop = FALSE]); setnames(x, j[1, ]); fwrite(x, RAW) }
x <- fread(RAW, colClasses = list(character = "zip code tabulation area"))
setnames(x, "zip code tabulation area", "zcta"); for (v in V) set(x, j = v, value = as.numeric(x[[v]]))
# age group of the male cells 3-25 (female 27-49 the same order)
G <- c("a00_19", "a00_19", "a00_19", "a00_19", "a00_19", "a20_24", "a20_24", "a20_24", "a25_34", "a25_34", "a35_44", "a35_44", "a45_54", "a45_54",
       "a55_64", "a55_64", "a55_64", "a65_74", "a65_74", "a65_74", "a75p", "a75p", "a75p")
L <- melt(x, id.vars = "zcta", measure.vars = V[-1], variable.factor = FALSE)
L[, g := G[(as.integer(sub("B01001_(\\d+)E", "\\1", variable)) - 3L) %% 24L + 1L]]
A <- dcast(L[, .(p = sum(value)), by = .(zcta, g)], zcta ~ g, value.var = "p")
A <- merge(A, x[, .(zcta, pop17 = B01001_001E)], by = "zcta")
stopifnot(A[, all(abs(a00_19 + a20_24 + a25_34 + a35_44 + a45_54 + a55_64 + a65_74 + a75p - pop17) < 1)])
S <- c("a00_19", "a20_24", "a25_34", "a35_44", "a45_54", "a55_64", "a65_74", "a75p")
A <- A[pop17 > 0][, (S) := lapply(.SD, function(v) 100 * v / pop17), .SDcols = S]
fwrite(A[, c("zcta", "pop17", S), with = FALSE][, .(zip = as.integer(zcta), pop17, a00_19, a20_24, a25_34, a35_44, a45_54, a55_64, a65_74, a75p)], file.path(DATA, "built/geo/zcta_age_2017.csv"))
cat(sprintf("ZCTAs %d (population > 0), population %.1f m; population-weighted shares:\n", nrow(A), A[, sum(pop17)] / 1e6))
print(A[, lapply(.SD, function(v) round(weighted.mean(v, pop17), 2)), .SDcols = S])
