# Parcel-level SALT-cap exposure, step 1: the ACS draws and their federal tax as a function of total SALT.
# (Design: text/notes/border_parcel_rd_design.md §10. Step 2 = 09_parcel_salt_exposure.R.)
# A parcel's exposure is an average over 2016 ACS owner households ("draws") of the surrounding PUMA in the parcel's AGI
# bin, with the parcel's own property-tax bill substituted for the draw's. The federal tax of a draw depends on the bill only
# through the total SALT amount (state income tax S, rescaled to the SOI ZIP x bin mean in step 2, plus the bill), so here
# each draw is run through TAXSIM 35 (usincometaxes, WebAssembly, ~10k rows/s) federal-only (state = 0; the SALT total goes
# in as `proptax`, which TAXSIM treats as deductible real-estate tax, capped at 10k under 2018 law) on a grid of SALT totals:
#   T17(g)  2017 law;  T18(g)  2018 law;  T18nc(g)  2018 law with the excess over 10k allowed (added to `mortgage`, as 06).
# Step 2 interpolates T(.) at the parcel's SALT total; the slope between grid points is the marginal value of a deducted
# dollar (d x m, AMT and phase-outs included), the level difference the liability change.
# Draws: 2016 ACS owner-occupier heads (as 06) in the PUMAs touching a border tract within 35 mi (1,193 PUMAs, ~460k heads);
# the national file of all owner heads (861k) carries TAXSIM AGI and house value for the value -> AGI-bin likelihood of step 2.
# Runtime: ~30 min on the laptop (10.6m grid rows per law at ~10k rows/s). To cut it for a rerun, cap the draws per PUMA x stub x
# filing-status cell (MAXD below; 40 keeps the within-cell spread and halves the rows) or drop grid points above 30k (few bills).
# Outputs (data/built/exposure/): acs_owner_draws2016.parquet (one row per owner head: serial, puma5, ab, hhwt, valueh,
#   hhincome, agi (TAXSIM 2017 law), mstat, depx, s17 = state income tax under the draw's own state, 2017 law, from taxsim_z1,
#   mortgage, border = in a border PUMA), taxsim_salt_grid.parquet (border draws x grid: serial, g, t17, t18, t18nc, it17, it18).
suppressPackageStartupMessages({library(data.table); library(duckdb); library(usincometaxes)})
source("code/R/paths.R"); BUILT <- file.path(DATA, "built/exposure"); t0 <- Sys.time()
G <- c(0, 500, 1000, 1500, 2000, 3000, 4000, 5000, 6000, 7000, 8000, 9000, 10000, 11000, 12000, 14000, 16000, 20000, 25000, 30000, 40000, 60000, 100000)
fips_ab <- unique(as.data.table(tigris::fips_codes)[, .(statefip = as.integer(state_code), ab = state)])[statefip <= 56]

# ---- 1. 2016 owner-occupier heads, exactly as build/exposure/06 ------------------------------------------------------------------
con <- db_open("database.db")
hh <- dq("SELECT h.serial, h.statefip, h.countyfip, h.puma, h.hhwt, h.hhincome, h.valueh, h.proptx99, h.age, h.marst, h.nchild,
    CASE WHEN h.incwage = 9999999 THEN 0 ELSE h.incwage END wage_h, CASE WHEN h.inctot = 9999999 THEN 0 ELSE h.inctot END inc_h,
    h.imp_proptx, h.imp_mort_interest, s.sage, s.wage_s, s.inc_s
  FROM acs_microdata h LEFT JOIN (SELECT year, serial, min(age) sage, sum(CASE WHEN incwage = 9999999 THEN 0 ELSE incwage END) wage_s,
    sum(CASE WHEN inctot = 9999999 THEN 0 ELSE inctot END) inc_s FROM acs_microdata WHERE relate = 2 AND year = 2016 GROUP BY 1, 2) s
    USING (year, serial)
  WHERE h.year = 2016 AND h.pernum = 1 AND h.ownershp = 1 AND h.gq IN (1, 2) AND h.statefip <= 56", con)
dbDisconnect(con, shutdown = TRUE)
hh <- merge(hh, fips_ab, by = "statefip")
hh[, `:=`(puma5 = sprintf("%02d%05d", statefip, puma), married = marst == 1L)]
hh[, mstat := fifelse(married, "married, jointly", fifelse(nchild > 0, "head of household", "single"))]
hh[, `:=`(page = as.integer(age), sage = fifelse(married, fcoalesce(as.integer(sage), as.integer(age)), 0L), depx = pmin(nchild, 9L),
          pwages = pmax(0, wage_h), swages = fifelse(married, pmax(0, fcoalesce(wage_s, 0)), 0), mortgage = pmax(0, fcoalesce(imp_mort_interest, 0)))]
hh[, otherprop := pmax(0, inc_h + fifelse(married, fcoalesce(inc_s, 0), 0) - pwages - swages)]
hh[, `:=`(age1 = fifelse(depx >= 1, 10L, 0L), age2 = fifelse(depx >= 2, 10L, 0L), age3 = fifelse(depx >= 3, 10L, 0L))]
# the draw's own state income tax under 2017 law (TAXSIM with its own state, cached by 06)
z1 <- dq(sprintf("SELECT serial, st17, it17 FROM read_parquet('%s')", file.path(BUILT, "taxsim_z1.parquet")))
hh <- merge(hh, z1, by = "serial"); hh[, s17 := pmax(0, st17)]
cat("2016 owner heads:", nrow(hh), "| with 06 state tax:", sum(!is.na(hh$st17)), "\n")

# ---- 2. border PUMAs: those touching a tract within 35 mi of a state line (own-state assignment) -------------------------------
xw <- fread(file.path(DATA, "external/puma_rel/2010_Census_Tract_to_2010_PUMA.txt"), colClasses = "character")[, .(tract = paste0(STATEFP, COUNTYFP, TRACTCE), puma5 = paste0(STATEFP, PUMA5CE))]
bt <- as.data.table(readRDS(file.path(DATA, "built/geo/iv_tract_side_ownstate.rds")))[dist_own <= 35, .(tract)]
bp <- unique(merge(bt, xw, by = "tract")$puma5); hh[, border := puma5 %in% bp]
cat("border PUMAs:", length(bp), "| border draws:", sum(hh$border), "\n")

# ---- 3. TAXSIM AGI (2017 law, own state) for every owner head: the income concept of the SOI bins ------------------------------
tx_cols <- c("taxsimid", "year", "state", "mstat", "page", "sage", "depx", "age1", "age2", "age3", "pwages", "swages", "otherprop", "proptax", "mortgage")
run_tx <- function(df, keep, chunk = 200000L) { out <- vector("list", ceiling(nrow(df) / chunk))
  for (i in seq_along(out)) { idx <- ((i - 1) * chunk + 1):min(i * chunk, nrow(df))
    r <- as.data.table(taxsim_calculate_taxes(as.data.frame(df[idx, ..tx_cols]), return_all_information = TRUE)); out[[i]] <- r[, ..keep] }
  rbindlist(out) }
hh[, `:=`(taxsimid = .I, year = 2017L, state = ab, proptax = fcoalesce(imp_proptx, 0))]
a <- run_tx(hh, c("taxsimid", "v10_federal_agi")); hh <- merge(hh, a, by = "taxsimid"); setnames(hh, "v10_federal_agi", "agi")
cat("AGI done:", round(as.numeric(difftime(Sys.time(), t0, units = "mins")), 1), "min | AGI quantiles:", quantile(hh$agi, c(.1, .5, .9)), "\n")
pq <- function(x, f) { con <- dbConnect(duckdb()); duckdb_register(con, "x", x); dbExecute(con, sprintf("COPY x TO '%s' (FORMAT parquet)", f)); dbDisconnect(con, shutdown = TRUE) }
pq(hh[, .(serial, puma5, ab, statefip, hhwt, valueh, hhincome, agi, mstat, depx, s17, it17, mortgage, proptax_own = proptax, border)], file.path(BUILT, "acs_owner_draws2016.parquet"))

# ---- 4. federal-only TAXSIM on the SALT grid for the border draws ---------------------------------------------------------------
# state = 0: no state tax computed; the SALT total g enters as `proptax` (deductible, capped at 10k under 2018 law).
MAXD <- as.integer(Sys.getenv("MAXD", "0"))   # 0 = all border draws; else at most MAXD per PUMA x stub x status (random, weight-preserving)
b <- hh[border == TRUE, .(serial, mstat, page, sage, depx, age1, age2, age3, pwages, swages, otherprop, mortgage, puma5, agi)]
if (MAXD > 0) { set.seed(20261103); b[, stub := pmin(6L, pmax(1L, findInterval(agi, c(-Inf, 25000, 50000, 75000, 100000, 200000))))]
  b <- b[, if (.N <= MAXD) .SD else .SD[sample(.N, MAXD)], by = .(puma5, stub, mstat)]; cat("draws capped at", MAXD, "per cell:", nrow(b), "\n") }
b <- b[, .(serial, mstat, page, sage, depx, age1, age2, age3, pwages, swages, otherprop, mortgage)]
g <- b[rep(seq_len(nrow(b)), each = length(G))][, g := rep(G, times = nrow(b))][, `:=`(state = 0L, proptax = g, taxsimid = .I)]
cat("grid rows:", nrow(g), "\n")
g[, year := 2017L]; r17 <- run_tx(g, c("taxsimid", "fiitax", "v17_itemized_deductions")); cat("2017 law done", round(as.numeric(difftime(Sys.time(), t0, units = "mins")), 1), "min\n")
g[, year := 2018L]; r18 <- run_tx(g, c("taxsimid", "fiitax", "v17_itemized_deductions")); cat("2018 law done", round(as.numeric(difftime(Sys.time(), t0, units = "mins")), 1), "min\n")
nc <- g[g > 10000][, mortgage := mortgage + (g - 10000)]
rnc <- run_tx(nc, c("taxsimid", "fiitax")); cat("2018 law, cap removed, done", round(as.numeric(difftime(Sys.time(), t0, units = "mins")), 1), "min\n")
res <- merge(g[, .(taxsimid, serial, g)], r17[, .(taxsimid, t17 = fiitax, it17 = as.integer(v17_itemized_deductions > 0))], by = "taxsimid")
res <- merge(res, r18[, .(taxsimid, t18 = fiitax, it18 = as.integer(v17_itemized_deductions > 0))], by = "taxsimid")
res <- merge(res, rnc[, .(taxsimid, t18nc = fiitax)], by = "taxsimid", all.x = TRUE)[is.na(t18nc), t18nc := t18]
setorder(res, serial, g)
pq(res[, .(serial, g, t17, t18, t18nc, it17, it18)], file.path(BUILT, "taxsim_salt_grid.parquet"))
# sanity: the marginal value of a deducted dollar between 9k and 10k vs 10k and 11k, 2018 law (should drop to ~0 above the cap for itemisers)
chk <- res[g %in% c(9000, 10000, 11000)][, .(m_below = -(t18[g == 10000] - t18[g == 9000]) / 1000, m_above = -(t18[g == 11000] - t18[g == 10000]) / 1000,
                                            m17_below = -(t17[g == 10000] - t17[g == 9000]) / 1000), by = serial]
cat("2018-law marginal value of SALT, 9-10k:", round(mean(chk$m_below), 3), "| 10-11k:", round(mean(chk$m_above), 3), "| 2017 law 9-10k:", round(mean(chk$m17_below), 3), "\n")
cat("done:", format(Sys.time()), "|", round(as.numeric(difftime(Sys.time(), t0, units = "mins")), 1), "min\n")
