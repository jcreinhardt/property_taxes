# TAXSIM grids for the parcel-level SALT treatment (design: text/notes/border_parcel_rd_design.md §10, revised 2026-11-04).
# Parcels never go through TAXSIM; they interpolate on these grids.
#   fed_grid: federal income tax (fiitax), itemisation flag and federal marginal rate (frate) under 2017 and 2018 law, by
#     filing status (single / married jointly / head of household), dependents 0-3, AGI (all as wages), total SALT (passed in
#     TAXSIM's proptax field, which 2018 law caps at $10k and the 2017 AMT treats as a preference item), and mortgage
#     interest. state = 0 (federal only). Head age 45, spouse 45, children aged 10.
#   state_grid: state income tax (siitax) under 2017 law by state, filing status, dependents and AGI (wages), no property tax.
# Output: data/built/exposure/salt_fed_grid.parquet, salt_state_grid.parquet.
suppressPackageStartupMessages({library(data.table); library(duckdb); library(usincometaxes)})
source("code/R/paths.R"); BUILT <- file.path(DATA, "built/exposure"); t0 <- Sys.time()
AGI <- c(0, 5e3, 1e4, 1.5e4, 2e4, 2.5e4, 3e4, 3.5e4, 4e4, 5e4, 6e4, 7e4, 8e4, 9e4, 1e5, 1.15e5, 1.3e5, 1.5e5, 1.75e5, 2e5, 2.25e5, 2.5e5,
         3e5, 3.5e5, 4e5, 5e5, 6e5, 7.5e5, 1e6, 1.5e6, 2e6, 3e6)
SALT <- c(0, 1e3, 2e3, 3e3, 4e3, 5e3, 6e3, 7e3, 8e3, 9e3, 1e4, 1.2e4, 1.4e4, 1.7e4, 2e4, 2.5e4, 3e4, 4e4, 5e4, 7e4, 1e5)
MI <- c(0, 2e3, 4e3, 6e3, 8e3, 1e4, 1.5e4, 2e4, 3e4, 5e4)
MS <- c("single", "married, jointly", "head of household")
base <- function(d) { d <- d[!(mstat == "head of household" & depx == 0L)]   # head of household needs a dependent
  d[, `:=`(page = 45L, sage = fifelse(mstat == "married, jointly", 45L, 0L), age1 = fifelse(depx >= 1, 10L, 0L), age2 = fifelse(depx >= 2, 10L, 0L),
                                age3 = fifelse(depx >= 3, 10L, 0L), swages = 0, otherprop = 0)]; d }
run <- function(d, keep) { out <- list(); ch <- 100000L
  for (i in seq(1, nrow(d), by = ch)) { idx <- i:min(i + ch - 1L, nrow(d))
    r <- as.data.table(taxsim_calculate_taxes(as.data.frame(d[idx, .(taxsimid, year, state, mstat, page, sage, depx, age1, age2, age3, pwages, swages, otherprop, proptax, mortgage)]), return_all_information = TRUE))
    out[[length(out) + 1]] <- r[, ..keep] }
  rbindlist(out) }
f <- CJ(law = c(2017L, 2018L), mstat = MS, depx = 0:3, pwages = AGI, proptax = SALT, mortgage = MI)
f <- unique(base(f))[, `:=`(taxsimid = .I, year = law, state = 0L)]
cat("federal grid rows:", nrow(f), "\n")
r <- run(f, c("taxsimid", "fiitax", "frate", "v17_itemized_deductions"))
f <- merge(f, r, by = "taxsimid")[, .(law, mstat, depx, agi = pwages, salt = proptax, mi = mortgage, fiitax, frate, item = as.integer(v17_itemized_deductions > 0))]
cat(sprintf("[%.1f min] federal grid done\n", as.numeric(difftime(Sys.time(), t0, units = "mins"))))
st <- setdiff(unique(as.data.table(tigris::fips_codes)[as.integer(state_code) <= 56, state]), character(0))
s <- CJ(state = st, mstat = MS, depx = 0:3, pwages = AGI); s <- unique(base(s))[, `:=`(taxsimid = .I, year = 2017L, proptax = 0, mortgage = 0)]
r <- run(s, c("taxsimid", "siitax")); s <- merge(s, r, by = "taxsimid")[, .(state, mstat, depx, agi = pwages, siitax = pmax(0, siitax))]
cat(sprintf("[%.1f min] state grid done: %d rows\n", as.numeric(difftime(Sys.time(), t0, units = "mins")), nrow(s)))
pq <- function(x, fn) { con <- dbConnect(duckdb()); duckdb_register(con, "x", x); dbExecute(con, sprintf("COPY x TO '%s' (FORMAT parquet)", fn)); dbDisconnect(con, shutdown = TRUE) }
pq(f, file.path(BUILT, "salt_fed_grid.parquet")); pq(s, file.path(BUILT, "salt_state_grid.parquet"))
# sanity: married, 2 kids, AGI 200k, mortgage 10k: tax by SALT under both laws
print(dcast(f[mstat == "married, jointly" & depx == 2 & agi == 2e5 & mi == 1e4 & salt %in% c(0, 5e3, 1e4, 2e4, 4e4)], salt ~ law, value.var = "fiitax"))
print(s[state %in% c("NJ", "NY", "PA", "TX", "NH") & mstat == "married, jointly" & depx == 2 & agi %in% c(1e5, 2e5, 5e5)][order(state, agi)])
