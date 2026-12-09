# Migration-PUMA to migration-PUMA flows from the ACS 1-year microdata, 2012-2021 (user, 2026-12-04: stop at 2021,
# migration PUMAs). The ACS records the residence one year ago only as a migration PUMA (MIGPUMA1, 2010 definitions in
# 2012-2021: 982 units in the 50 states + DC, the same codes every year; 2011 and 2022 use other definitions). Year t =
# ACS survey year (moves between t-1 and t, as SOI file (t-1)(t) = t and build/acs/09).
# Origin (orig_st, orig_mp): the current migration PUMA if the person lived in the same house a year ago (MIGRATE1 1);
# (MIGPLAC1, MIGPUMA1) if they moved within or between states (MIGRATE1 2, 3); (110, 0) = Puerto Rico; (900, 0) = abroad
# (MIGRATE1 4). Destination (dest_st, dest_mp) = (STATEFIP, MIGPUMANOW). Persons under 1 are out. The diagonal holds
# stayers and moves within the migration PUMA. Only cells with at least one record are written (all other cells are 0).
# Measures as build/acs/09: persons (PERWT), persons_hh (households only, GQ 1, 2, 5), households (householders, HHWT),
# n_persons, n_households (unweighted records). 2020 = the IPUMS 2020 ACS with experimental weights (fewer records).
# Input: data/database.db table acs_microdata (IPUMS extract usa_00004, build/acs/01); check against
# data/built/acs/state_flows_acs.csv (09). Output: data/built/acs/migpuma_flows_acs.csv; the PUMA -> migration PUMA
# mapping of 2010 definitions (2,351 PUMAs in 982 migration PUMAs, each PUMA in exactly one; ids = state FIPS x 100000 +
# code) in data/built/acs/puma_migpuma_2010.csv; checks in output/build/acs/10_migpuma_flows.txt.
suppressPackageStartupMessages({library(data.table); library(DBI)})
source("code/R/paths.R"); OUT <- out_dir("build/acs"); YRS <- 2012:2021
con <- db_open("database.db")
codes <- as.data.table(dbGetQuery(con, sprintf("
  SELECT year::INT AS year, count(DISTINCT statefip * 100000 + migpumanow)::INT AS n_now,
         count(DISTINCT CASE WHEN migrate1 IN (2, 3) AND migplac1 BETWEEN 1 AND 56 THEN migplac1 * 100000 + migpuma1 END)::INT AS n_orig
  FROM acs_microdata WHERE year BETWEEN %d AND %d GROUP BY 1 ORDER BY 1", min(YRS), max(YRS))))
ids <- as.data.table(dbGetQuery(con, sprintf("SELECT DISTINCT year::INT AS year, (statefip * 100000 + migpumanow)::INT AS id FROM acs_microdata WHERE year BETWEEN %d AND %d", min(YRS), max(YRS))))
stopifnot(ids[, uniqueN(id)] == ids[year == min(YRS), .N], ids[, .N, by = year][, all(N == N[1])])          # same unit set every year
# PUMA -> migration PUMA (2010 definitions), from the codes on the microdata records; every PUMA lies in one migration PUMA
pm <- as.data.table(dbGetQuery(con, sprintf("SELECT DISTINCT statefip::INT AS statefip, puma::INT AS puma, migpumanow::INT AS migpuma FROM acs_microdata WHERE year BETWEEN %d AND %d", min(YRS), max(YRS))))
stopifnot(pm[, .N, by = .(statefip, puma)][, all(N == 1)], pm[, all(statefip * 100000 + migpuma %in% ids$id)])
setorder(pm, statefip, migpuma, puma)
fwrite(pm[, .(statefip, puma, migpuma, puma_id = statefip * 100000L + puma, migpuma_id = statefip * 100000L + migpuma)], file.path(DATA, "built/acs/puma_migpuma_2010.csv"))
F <- as.data.table(dbGetQuery(con, sprintf("
  SELECT year::INT AS year,
         CASE WHEN migrate1 = 1 THEN statefip WHEN migrate1 = 4 THEN 900 ELSE migplac1 END::INT AS orig_st,
         CASE WHEN migrate1 = 1 THEN migpumanow WHEN migrate1 IN (2, 3) AND migplac1 BETWEEN 1 AND 56 THEN migpuma1 ELSE 0 END::INT AS orig_mp,
         statefip::INT AS dest_st, migpumanow::INT AS dest_mp,
         sum(perwt) AS persons, sum(perwt) FILTER (WHERE gq IN (1, 2, 5)) AS persons_hh,
         sum(hhwt) FILTER (WHERE gq IN (1, 2, 5) AND relate = 1) AS households,
         count(*)::INT AS n_persons, (count(*) FILTER (WHERE gq IN (1, 2, 5) AND relate = 1))::INT AS n_households
  FROM acs_microdata WHERE year BETWEEN %d AND %d AND migrate1 IN (1, 2, 3, 4) GROUP BY ALL", min(YRS), max(YRS))))
dbDisconnect(con, shutdown = TRUE)
for (v in c("persons_hh", "households")) set(F, which(is.na(F[[v]])), v, 0)
stopifnot(F[orig_st <= 56, all(orig_st * 100000 + orig_mp %in% ids$id)])                                  # origins are current-residence units
setorder(F, year, orig_st, orig_mp, dest_st, dest_mp)
fwrite(F, file.path(DATA, "built/acs/migpuma_flows_acs.csv"))

# ---- checks ----
sink(file.path(OUT, "10_migpuma_flows.txt"), split = TRUE)
cat("Migration PUMAs by year (current residence; origins of within- and between-state movers):\n"); print(codes)
S <- fread(file.path(DATA, "built/acs/state_flows_acs.csv"))[year %in% YRS]
A <- F[, lapply(.SD, sum), by = .(year, orig = orig_st, dest = dest_st), .SDcols = c("persons", "persons_hh", "households", "n_persons", "n_households")]
M <- merge(A, S, by = c("year", "orig", "dest"), all = TRUE, suffixes = c("", "_st"))
cat(sprintf("\nSummed to states vs build/acs/09: %d cells, max abs difference persons %.6f, households %.6f, records %d\n", nrow(M),
            M[, max(abs(persons - persons_st))], M[, max(abs(households - households_st))], M[, max(abs(n_persons - n_persons_st))]))
ST <- setdiff(1:56, c(3, 7, 14, 43, 52)); U <- ids[year == min(YRS), .N]
O <- F[orig_st %in% ST & !(orig_st == dest_st & orig_mp == dest_mp)][, within := orig_st == dest_st]
cat(sprintf("\n== Off-diagonal cells between the %d migration PUMAs (%s ordered pairs) ==\n", U, format(U * (U - 1), big.mark = ",")))
print(O[, .(nonzero_cells = .N, share_nonzero = round(.N / (U * (U - 1)), 4), share_cells_within_state = round(mean(within), 3),
            hh_records = sum(n_households), median_records_nonzero = as.numeric(median(n_households)), cells_ge20_hh = sum(n_households >= 20),
            flow_share_cells_ge20 = round(sum(households[n_households >= 20]) / sum(households), 3),
            movers_hh_m = round(sum(households) / 1e6, 2), within_state_hh_m = round(sum(households[within]) / 1e6, 2)), keyby = year])
cat("\n== Size of a migration PUMA: households living there a year ago (stayers + movers out), 2019 ==\n")
print(F[year == 2019 & orig_st %in% ST, .(hh = sum(households), rec = sum(n_households)), by = .(orig_st, orig_mp)][, .(units = .N, min_hh = min(hh), p10_hh = quantile(hh, .1), median_hh = median(hh),
      max_hh = max(hh), median_records = as.numeric(median(rec)))])
sink()
