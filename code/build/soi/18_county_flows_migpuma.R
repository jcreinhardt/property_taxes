# SOI county-to-county migration flows summed to the 2010 migration PUMAs of the ACS (build/acs/10), files 1112-2021
# (labelled by the second year: 2012-2021, matching ACS survey years) (user, 2026-12-09).
# County -> migration PUMA: 2010 tract -> PUMA (data/external/puma_rel/2010_Census_Tract_to_2010_PUMA.txt) -> migration
# PUMA (data/built/acs/puma_migpuma_2010.csv); every county lies in exactly one migration PUMA (checked). County codes
# that postdate 2010 are mapped to their 2010 predecessor: 46102 Oglala Lakota -> 46113 Shannon, 02158 Kusilvak -> 02270
# Wade Hampton, 02063 Chugach and 02066 Copper River -> 02261 Valdez-Cordova.
# Only listed county pairs enter. SOI lists a county pair only if it has at least 10 returns (files 1112, 1213) or 20
# (from 1314); smaller flows are lumped into "Other flows" rows (57-59) that name no destination county and are left
# out, so a pair absent from a file counts as 0, as do suppressed (-1) or missing values (user, 2026-12-09). Non-migrant
# rows (origin = destination county) and state / US totals are out. Pairs of counties in the same migration PUMA give
# the diagonal (orig = dest) cells.
# Output: data/built/soi/migpuma_flows_soi.csv: year, orig, dest (migration PUMA ids = state FIPS x 100000 + code),
#   returns (n1), individuals (n2), agi (thousands), county_pairs (listed county pairs summed).
suppressPackageStartupMessages(library(data.table))
source("code/R/paths.R"); YRS <- 2012:2021
t <- fread(file.path(DATA, "external/puma_rel/2010_Census_Tract_to_2010_PUMA.txt"), colClasses = "character")
t <- unique(t[, .(county = as.integer(STATEFP) * 1000L + as.integer(COUNTYFP), puma_id = as.integer(STATEFP) * 100000L + as.integer(PUMA5CE))])
pm <- fread(file.path(DATA, "built/acs/puma_migpuma_2010.csv"))
cm <- unique(merge(t, pm[, .(puma_id, migpuma_id)], by = "puma_id")[, .(county, migpuma_id)])
stopifnot(cm[, .N, by = county][, all(N == 1)])                                                   # counties nest in migration PUMAs
cm <- rbind(cm, data.table(county = c(46102L, 2158L, 2063L, 2066L), migpuma_id = cm[match(c(46113L, 2270L, 2261L, 2261L), county), migpuma_id]))
rd <- function(y) {
  f <- file.path(DATA, sprintf("SOI/migration_county/countyoutflow%02d%02d.csv", (y - 1) %% 100, y %% 100))
  x <- fread(f, colClasses = list(character = c("y1_statefips", "y1_countyfips", "y2_statefips", "y2_countyfips")))
  x <- x[as.integer(y2_statefips) <= 56 & as.integer(y1_countyfips) > 0 & as.integer(y2_countyfips) > 0]
  x[, `:=`(o = as.integer(y1_statefips) * 1000L + as.integer(y1_countyfips), d = as.integer(y2_statefips) * 1000L + as.integer(y2_countyfips))]
  x <- x[o != d]
  for (v in c("n1", "n2", "agi")) set(x, which(is.na(x[[v]]) | x[[v]] < 0), v, 0)                    # NA / suppressed -> 0 (user)
  x[, year := y] }
X <- rbindlist(lapply(YRS, rd))
X[, `:=`(orig = cm$migpuma_id[match(o, cm$county)], dest = cm$migpuma_id[match(d, cm$county)])]
if (X[is.na(orig) | is.na(dest), .N] > 0) stop("unmapped counties: ", paste(X[is.na(orig), unique(o)], X[is.na(dest), unique(d)]))
M <- X[, .(returns = sum(n1), individuals = sum(n2), agi = sum(agi), county_pairs = .N), keyby = .(year, orig, dest)]
fwrite(M, file.path(DATA, "built/soi/migpuma_flows_soi.csv"))
cat("SOI listed county pairs by year -> migration PUMA cells (off-diagonal) and returns (millions):\n")
print(M[, .(county_pairs = sum(county_pairs), cells_offdiag = sum(orig != dest), returns_offdiag_m = round(sum(returns[orig != dest]) / 1e6, 2),
            returns_diag_m = round(sum(returns[orig == dest]) / 1e6, 2)), keyby = year])
