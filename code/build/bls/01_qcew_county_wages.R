# County wages by year, BLS Quarterly Census of Employment and Wages (QCEW), annual averages 2010-2022 (user, 2026-12-10:
# control the county return regressions for wage growth at t).
#   County, total covered employment (all ownerships, all industries: agglvl_code 70, own_code 0, industry 10), by place of work.
#   avg_annual_pay = total annual wages / annual average employment ($); dlog_pay = 100 x (log avg_annual_pay_t - log avg_annual_pay_t-1),
#   the year-on-year growth in % (log points), same county code in both years.
#   Sources: 2014-2022 from the QCEW open-data API (https://data.bls.gov/cew/data/api/{year}/a/industry/10.csv; the API starts
#   in 2014); 2010-2013 from the annual single files (https://data.bls.gov/cew/data/files/{year}/csv/{year}_annual_singlefile.zip).
#   Both are the published annual averages. Missing files are downloaded into data/external/bls/qcew/ (downloaded 2026-12-10).
#   Suppressed county totals (disclosure_code "N") are missing.
# Output: data/built/bls/qcew_county_wages.csv (year, statefips, countyfips, emp, wages, avg_annual_pay, dlog_pay).
suppressPackageStartupMessages({library(data.table)})
source("code/R/paths.R"); RAW <- file.path(DATA, "external/bls/qcew"); dir.create(RAW, recursive = TRUE, showWarnings = FALSE)
dir.create(file.path(DATA, "built/bls"), showWarnings = FALSE)
get <- function(url, f) if (!file.exists(f) || file.size(f) == 0) download.file(url, f, mode = "wb", quiet = TRUE, headers = c("User-Agent" = "Mozilla/5.0"))
COLS <- c("area_fips", "own_code", "industry_code", "agglvl_code", "year", "disclosure_code", "annual_avg_emplvl", "total_annual_wages", "avg_annual_pay")
rd <- function(y) {
  if (y >= 2014) { f <- file.path(RAW, sprintf("%d_a_industry_10.csv", y)); get(sprintf("https://data.bls.gov/cew/data/api/%d/a/industry/10.csv", y), f)
    x <- fread(f, select = COLS, colClasses = list(character = c("area_fips", "industry_code", "disclosure_code")))
  } else { f <- file.path(RAW, sprintf("%d_annual_singlefile.zip", y)); get(sprintf("https://data.bls.gov/cew/data/files/%d/csv/%d_annual_singlefile.zip", y, y), f)
    x <- fread(cmd = sprintf("unzip -p '%s'", f), select = COLS, colClasses = list(character = c("area_fips", "industry_code", "disclosure_code"))) }
  x[agglvl_code == 70 & own_code == 0 & industry_code == "10"] }
Q <- rbindlist(lapply(2010:2022, rd))
Q <- Q[grepl("^[0-9]{5}$", area_fips) & substr(area_fips, 3, 5) != "999"]
Q[, `:=`(statefips = as.integer(substr(area_fips, 1, 2)), countyfips = as.integer(substr(area_fips, 3, 5)))]
Q[disclosure_code == "N" | annual_avg_emplvl <= 0, `:=`(annual_avg_emplvl = NA, total_annual_wages = NA, avg_annual_pay = NA)]
Q <- Q[, .(year, statefips, countyfips, emp = annual_avg_emplvl, wages = total_annual_wages, avg_annual_pay)]
stopifnot(Q[, .N, by = .(year, statefips, countyfips)][, all(N == 1)])
setorder(Q, statefips, countyfips, year)
Q[, dlog_pay := fifelse(shift(year) == year - 1L, 100 * (log(avg_annual_pay) - log(shift(avg_annual_pay))), NA_real_), by = .(statefips, countyfips)]
fwrite(Q, file.path(DATA, "built/bls/qcew_county_wages.csv"))
print(Q[, .(counties = .N, missing = sum(is.na(avg_annual_pay)), emp_m = round(sum(emp, na.rm = TRUE) / 1e6, 1),
            pay_emp_wtd = round(sum(wages, na.rm = TRUE) / sum(emp, na.rm = TRUE)), dlog_pay_median = round(median(dlog_pay, na.rm = TRUE), 2)), by = year])
