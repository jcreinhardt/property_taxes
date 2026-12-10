# State-to-state migration flows from the ACS 1-year microdata (IPUMS USA), the ACS counterpart of the SOI state dyads
# (build/soi/10, `data/built/soi/state_dyads.csv`) (user, 2026-12-01).
# Year t = ACS survey year t: state of residence one year before the interview (MIGRATE1, MIGPLAC1) -> current state
# (STATEFIP). Moves fall between t-1 and t, which lines up with the SOI file (t-1)(t), labelled t here (file 1718 = 2018).
# Origin: STATEFIP if the person lived in the same house or the same state a year ago (MIGRATE1 1, 2); MIGPLAC1 if they
# moved between states (MIGRATE1 3; 110 = Puerto Rico, other 100-120 = US outlying areas, which IPUMS counts as
# "between states"); 900 if abroad a year ago (MIGRATE1 4). Persons under 1 (MIGRATE1 0) are out.
# The diagonal (orig = dest) holds everyone who lived in the state a year ago: stayers and within-state movers.
# Measures per year x orig x dest:
#   persons      all persons, PERWT (group quarters are in the ACS from 2006 only);
#   persons_hh   persons in households (GQ 1, 2, 5), PERWT: the same universe in every year;
#   households   householders (RELATE 1) in households, HHWT: a household moves with its householder (the closest
#                ACS unit to an SOI return, which is a tax unit, not a household);
#   n_persons, n_households   unweighted records (sampling noise; dyad cells are small).
# Inputs: ACS 2011-2024 from `data/database.db` table `acs_microdata` (IPUMS extract usa_00004, build/acs/01). Earlier
#   years from IPUMS extracts passed as EXTRACT=path1.csv.gz,path2.csv.gz (columns YEAR, PERWT, HHWT, GQ, STATEFIP,
#   RELATE, MIGRATE1, MIGPLAC1); years already in database.db are taken from there. The ACS starts in 2000 (2000-2004
#   test samples about 0.4% of the population, households only; 2005 on about 1%).
# Output: data/built/acs/state_flows_acs.csv; checks against SOI in output/build/acs/09_state_migration_flows.txt.
suppressPackageStartupMessages({library(data.table); library(DBI)})
source("code/R/paths.R"); OUT <- out_dir("build/acs")
con <- db_open("database.db")

flows_sql <- function(src) sprintf("
  SELECT year::INT AS year,
         CASE WHEN migrate1 IN (1, 2) THEN statefip WHEN migrate1 = 3 THEN migplac1 ELSE 900 END::INT AS orig, statefip::INT AS dest,
         sum(perwt) AS persons, sum(perwt) FILTER (WHERE gq IN (1, 2, 5)) AS persons_hh,
         sum(hhwt) FILTER (WHERE gq IN (1, 2, 5) AND relate = 1) AS households,
         count(*)::INT AS n_persons, (count(*) FILTER (WHERE gq IN (1, 2, 5) AND relate = 1))::INT AS n_households
  FROM %s WHERE migrate1 IN (1, 2, 3, 4) GROUP BY ALL", src)
chk <- dbGetQuery(con, "SELECT count(*) n FROM acs_microdata WHERE migrate1 NOT IN (0, 1, 2, 3, 4) OR (migrate1 = 3 AND migplac1 = statefip)")$n
stopifnot(chk == 0)
F <- as.data.table(dbGetQuery(con, flows_sql("acs_microdata")))
ex <- Sys.getenv("EXTRACT")
if (nzchar(ex)) for (f in strsplit(ex, ",")[[1]]) {
  m <- db_mem(); e <- as.data.table(dbGetQuery(m, flows_sql(sprintf("(SELECT * FROM read_csv('%s', normalize_names = true))", f)))); dbDisconnect(m, shutdown = TRUE)
  F <- rbind(F, e[!year %in% F$year]) }
dbDisconnect(con, shutdown = TRUE)
for (v in c("persons_hh", "households")) set(F, which(is.na(F[[v]])), v, 0)
setorder(F, year, orig, dest); dir.create(file.path(DATA, "built/acs"), showWarnings = FALSE)
fwrite(F, file.path(DATA, "built/acs/state_flows_acs.csv"))

# ---- checks ----
S <- fread(file.path(DATA, "built/soi/state_dyads.csv"))[, .(year = y2, orig = o, dest = d, returns = n1, individuals = n2)]
S[returns < 0, `:=`(returns = NA, individuals = NA)]                                    # suppressed dyad-years carry -1
ST <- c(1:56)[!c(1:56) %in% c(3, 7, 14, 43, 52)]                                       # 50 states + DC
I <- F[orig %in% ST & dest %in% ST & orig != dest]
sink(file.path(OUT, "09_state_migration_flows.txt"), split = TRUE)
cat("ACS state-to-state flows: years", paste(range(F$year), collapse = "-"), "\n\n== Interstate movers among 50 states + DC (millions) and records ==\n")
print(I[, .(persons = round(sum(persons) / 1e6, 2), persons_hh = round(sum(persons_hh) / 1e6, 2), households = round(sum(households) / 1e6, 2),
            n_households = sum(n_households), pairs_with_records = sum(n_households > 0), median_n_per_pair = as.numeric(median(n_households))), keyby = year])
cat("\n== Against SOI (file (t-1)(t) = year t), 2,550 ordered pairs; corr of logs over pairs with both > 0 ==\n")
J <- merge(S[orig %in% ST & dest %in% ST], I[, .(year, orig, dest, households, persons_hh, n_households)], by = c("year", "orig", "dest"), all.x = TRUE)
J[is.na(households), `:=`(households = 0, persons_hh = 0, n_households = 0)]
J[, ok := !is.na(returns) & returns > 0 & households > 0]
print(J[, .(soi_returns_m = round(sum(returns, na.rm = TRUE) / 1e6, 2), acs_households_m = round(sum(households) / 1e6, 2), soi_indiv_m = round(sum(individuals, na.rm = TRUE) / 1e6, 2),
            acs_persons_m = round(sum(persons_hh) / 1e6, 2), pairs_acs_zero = sum(households == 0),
            corr_log_hh = round(cor(log(returns[ok]), log(households[ok])), 3), corr_log_hh_n50 = round(cor(log(returns[ok & n_households >= 50]), log(households[ok & n_households >= 50])), 3)), keyby = year])
setorder(J, orig, dest, year); J[, `:=`(d_soi = log(returns) - shift(log(returns)), d_acs = log(households) - shift(log(households)), n_prev = shift(n_households)), by = .(orig, dest)]
cat("\n== Year-to-year change in log flows, SOI vs ACS households: corr over pairs (all with flows; with >= 50 ACS records both years) ==\n")
print(J[is.finite(d_soi) & is.finite(d_acs), .(pairs = .N, corr = round(cor(d_soi, d_acs), 3), sd_soi = round(sd(d_soi), 3), sd_acs = round(sd(d_acs), 3),
                                               corr_n50 = round(.SD[n_households >= 50 & n_prev >= 50, cor(d_soi, d_acs)], 3)), keyby = year])
O <- J[, .(soi = sum(returns, na.rm = TRUE), acs = sum(households)), by = .(orig, year)][order(orig, year)][, `:=`(d_soi = log(soi) - shift(log(soi)), d_acs = log(acs) - shift(log(acs))), by = orig]
cat("\n== State out-migration (all other states): ACS households vs SOI returns, corr over the 51 origins ==\n")
print(O[, .(corr_log_level = round(cor(log(soi), log(acs)), 3), corr_change = round(cor(d_soi, d_acs), 3), sd_change_soi = round(sd(d_soi), 3), sd_change_acs = round(sd(d_acs), 3)), keyby = year])
sink()
