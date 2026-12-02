# code/designs/border_parcel/09a_acs_owners17.R  (laptop: reads data/database.db)
# The 2017 ACS owner-occupier heads with the TAXSIM inputs of build/exposure/10_parcel_net_rate.R owners() (same SQL and
# definitions, ACS year 2017) plus the reported property-tax bracket proptx99 and the imputed property tax imp_proptx, for the
# roll-based SALT treatment of 09_salt_treatment_roll.R (run on Bouchet: copy the parquet to ~/ptax_repo/data/built/exposure/).
# Output: data/built/exposure/acs_owner_heads2017.parquet
source("code/R/paths.R"); suppressPackageStartupMessages({library(data.table); library(duckdb)})
fips_ab <- unique(as.data.table(tigris::fips_codes)[, .(statefip = as.integer(state_code), ab = state)])[statefip <= 56]
con <- db_open("database.db")
hh <- dq("SELECT h.serial, h.statefip, h.puma, h.hhwt, h.valueh, h.proptx99, h.age, h.marst, h.nchild,
    CASE WHEN h.incwage = 9999999 THEN 0 ELSE h.incwage END wage_h, CASE WHEN h.inctot = 9999999 THEN 0 ELSE h.inctot END inc_h,
    h.imp_proptx, h.imp_mort_interest, s.sage, s.wage_s, s.inc_s
  FROM acs_microdata h LEFT JOIN (SELECT year, serial, min(age) sage, sum(CASE WHEN incwage = 9999999 THEN 0 ELSE incwage END) wage_s,
    sum(CASE WHEN inctot = 9999999 THEN 0 ELSE inctot END) inc_s FROM acs_microdata WHERE relate = 2 AND year = 2017 GROUP BY 1, 2) s USING (year, serial)
  WHERE h.year = 2017 AND h.pernum = 1 AND h.ownershp = 1 AND h.gq IN (1, 2) AND h.statefip <= 56 AND h.valueh BETWEEN 1 AND 9999998", con)
dbDisconnect(con, shutdown = TRUE)
hh <- merge(hh, fips_ab, by = "statefip")
hh[, `:=`(puma5 = sprintf("%02d%05d", statefip, puma), married = marst == 1L)]
hh[, mstat := fifelse(married, "married, jointly", fifelse(nchild > 0, "head of household", "single"))]
hh[, `:=`(page = as.integer(age), sage = fifelse(married, fcoalesce(as.integer(sage), as.integer(age)), 0L), depx = pmin(nchild, 9L),
          pwages = pmax(0, wage_h), swages = fifelse(married, pmax(0, fcoalesce(wage_s, 0)), 0), mortgage = pmax(0, fcoalesce(imp_mort_interest, 0)))]
hh[, otherprop := pmax(0, inc_h + fifelse(married, fcoalesce(inc_s, 0), 0) - pwages - swages)]
hh[, `:=`(age1 = fifelse(depx >= 1, 10L, 0L), age2 = fifelse(depx >= 2, 10L, 0L), age3 = fifelse(depx >= 3, 10L, 0L))]
out <- hh[, .(serial, statefip, ab, puma5, hhwt, valueh, proptx99, imp_proptx = fcoalesce(imp_proptx, 0), mstat, page, sage, depx, age1, age2, age3, pwages, swages, otherprop, mortgage)]
f <- file.path(DATA, "built/exposure/acs_owner_heads2017.parquet"); con <- dbConnect(duckdb()); duckdb_register(con, "x", out)
dbExecute(con, sprintf("COPY x TO '%s' (FORMAT parquet, COMPRESSION zstd)", f)); dbDisconnect(con, shutdown = TRUE)
cat("2017 owner heads:", nrow(out), "| PUMAs:", uniqueN(out$puma5), "| top-coded proptx99 == 69:", sum(out$proptx99 == 69, na.rm = TRUE), "| file", round(file.size(f) / 1e6, 1), "MB\n")
