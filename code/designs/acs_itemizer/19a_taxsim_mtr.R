# TAXSIM marginal rates for every ACS head 2012-2021 (2026-11-09): the same inputs as 02's state-tax run (each year's law,
# wages, non-wage income, dependents, ages, property tax and mortgage interest), keeping the federal and state marginal rates
# on wages (frate, srate) and the state tax; ~30 min at 7.5k rows/s. Cached in data/built/acs_itemizer/taxsim_mtr.parquet.
# Inputs: data/database.db acs_microdata (as 02), data/built/exposure/simulated_instrument_puma.csv. Output: taxsim_mtr.parquet (year, serial, frate, srate, siitax).
suppressPackageStartupMessages({library(data.table); library(duckdb); library(usincometaxes)})
pq_write <- function(x, f) { con <- dbConnect(duckdb::duckdb()); duckdb_register(con, "x", x); dbExecute(con, sprintf("COPY x TO '%s' (FORMAT parquet)", f)); dbDisconnect(con, shutdown = TRUE) }
source("code/R/paths.R"); BUILT <- file.path(DATA, "built/acs_itemizer")
YEARS <- if (length(commandArgs(TRUE))) as.integer(commandArgs(TRUE)[1]) else 2012:2021   # one year per R process: the WebAssembly TAXSIM leaks heap across calls
fips_ab <- unique(as.data.table(tigris::fips_codes)[, .(statefip = as.integer(state_code), ab = state)])[statefip <= 56]
f_out <- file.path(BUILT, sprintf("taxsim_mtr_%s.parquet", paste(range(YEARS), collapse = "_"))); if (file.exists(f_out)) quit(save = "no")
con <- db_open("database.db")
hh <- dq(sprintf("SELECT h.year, h.serial, h.statefip, h.puma, h.age, h.marst, h.nchild, h.ownershp, h.valueh, h.proptx99, h.imp_proptx, h.imp_mort_interest mi, h.imp_loan_balance bal,
    CASE WHEN h.inctot = 9999999 THEN 0 ELSE h.inctot END inc_h, CASE WHEN h.incwage = 9999999 THEN 0 ELSE h.incwage END wage_h, s.sage, s.inc_s, s.wage_s
  FROM acs_microdata h LEFT JOIN (SELECT year, serial, min(age) sage, sum(CASE WHEN inctot = 9999999 THEN 0 ELSE inctot END) inc_s,
    sum(CASE WHEN incwage = 9999999 THEN 0 ELSE incwage END) wage_s
    FROM acs_microdata WHERE relate = 2 AND year BETWEEN %d AND %d GROUP BY 1, 2) s USING (year, serial)
  WHERE h.year BETWEEN %d AND %d AND h.pernum = 1 AND h.gq IN (1, 2) AND h.statefip <= 56 AND h.age >= 18", min(YEARS), max(YEARS), min(YEARS), max(YEARS)), con)
dbDisconnect(con, shutdown = TRUE); cat("heads:", nrow(hh), "\n")
hh[, `:=`(puma5 = sprintf("%02d%05d", statefip, puma), married = marst == 1L)]; hh[, agi := inc_h + fifelse(married, fcoalesce(inc_s, 0), 0)]
pr <- fread(file.path(DATA, "built/exposure/simulated_instrument_puma.csv"), colClasses = list(character = "puma5"))[, .(puma5, rate)]
hh <- merge(hh, pr, by = "puma5", all.x = TRUE); hh[, rate := fcoalesce(rate, median(rate, na.rm = TRUE)), by = statefip]
hh[, pt := fifelse(ownershp == 1L, fifelse(proptx99 >= 69L, pmax(10000, rate * valueh), fcoalesce(imp_proptx, 0)), 0)]
hh[, `:=`(mi = fcoalesce(mi, 0), bal = fcoalesce(bal, 0))][, mi17 := fifelse(bal > 1e6, mi * 1e6 / bal, mi)]
tx_in <- hh[, .(taxsimid = .I, year = as.integer(year), state = fips_ab$ab[match(statefip, fips_ab$statefip)], mstat = fifelse(married, "married, jointly", fifelse(nchild > 0, "head of household", "single")),
  page = as.integer(age), sage = fifelse(married, as.integer(fcoalesce(as.numeric(sage), as.numeric(age))), 0L), depx = pmin(nchild, 9L), pwages = pmax(0, wage_h),
  swages = fifelse(married, pmax(0, fcoalesce(wage_s, 0)), 0), proptax = pt, mortgage = mi17)]
tx_in[, otherprop := pmax(0, hh$agi - pwages - swages)]; tx_in[, `:=`(age1 = fifelse(depx >= 1, 10L, 0L), age2 = fifelse(depx >= 2, 10L, 0L), age3 = fifelse(depx >= 3, 10L, 0L))]
chunks <- split(seq_len(nrow(tx_in)), ceiling(seq_len(nrow(tx_in)) / 100000))
res <- rbindlist(lapply(seq_along(chunks), function(i) { cat("TAXSIM chunk", i, "of", length(chunks), format(Sys.time(), "%H:%M"), "\n")
  r <- as.data.table(taxsim_calculate_taxes(as.data.frame(tx_in[chunks[[i]]]), return_all_information = TRUE)); r[, .(taxsimid, frate, srate, siitax, fiitax)] }))
res <- merge(hh[, .(taxsimid = .I, year, serial)], res, by = "taxsimid")[, -"taxsimid"]; pq_write(res, f_out)
cat("written", f_out, nrow(res), "rows\n"); print(res[, .(frate = mean(frate), srate = mean(srate), sh_srate0 = mean(srate == 0)), by = year][order(year)])
