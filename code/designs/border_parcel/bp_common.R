# code/designs/border_parcel/bp_common.R -- shared definitions for designs/border_parcel (sourced by 00-06 after paths.R).
# A source name is e.g. "corelogic", "altos", "dataaxle"; a suffix after an underscore ("corelogic_1pct") marks a test
# sample: its files live in data/built/<base>/border_units_<suffix>/ and its outputs carry the full source name, so that
# subsample results are never mistaken for full-data ones.
YEARS <- 2012:2024; REF <- 2017; RMAX <- 30; BIN <- 0.1; MI <- 1609.344
src_dir <- function(src) { base <- sub("_.*$", "", src); sfx <- sub("^[^_]*", "", src); d <- file.path(DATA, "built", base, paste0("border_units", sfx)); dir.create(d, showWarnings = FALSE, recursive = TRUE); d }
units_file <- function(src) file.path(src_dir(src), sprintf("units_%s.parquet", src))
events_file <- function(src) file.path(src_dir(src), sprintf("events_%s.parquet", src))
points_file <- function(src) file.path(src_dir(src), sprintf("units_%s_points.parquet", src))
GEO <- file.path(DATA, "built/geo/border_points")
# outcomes: event outcomes (one row per unit-year in events_*), indicator outcomes (ind_<name>_<year> columns of units_*)
EV_OUT <- list(corelogic = c("eff_rate", "eff_rate_t", "ratio", "ratio_mv", "nominal_mv", "nominal_mv_lag", "exempt_resid", "log_bill", "log_av", "log_price", "log_eff", "log_ratio"),   # nominal_mv replaces nominal / nominal_lag / log_nominal (2026-11-04: per-AV rates are not comparable across fractional-assessment states)
               altos = c("log_rent"), dataaxle = character(0))
IND_OUT <- list(corelogic = c("sale", "turnover"), altos = character(0), dataaxle = c("hh_turnover"))
ev_out <- function(src) EV_OUT[[sub("_.*$", "", src)]]; ind_out <- function(src) IND_OUT[[sub("_.*$", "", src)]]
# floors of the local fits: sale events / listing-years per side, and parcel-years per side for the indicators
NMIN_EV <- 30; NMIN_IND <- 200
tri <- function(x, h) pmax(1 - abs(x) / h, 0)
db_lap <- function(threads = as.integer(Sys.getenv("PTAX_DB_THREADS", "6")), mem = Sys.getenv("PTAX_DB_MEM", "12GB")) { con <- db_mem(); dir.create(file.path(DATA, "tmp"), showWarnings = FALSE)
  for (s in c(sprintf("SET threads = %d", threads), sprintf("SET memory_limit = '%s'", mem), sprintf("SET temp_directory = '%s'", file.path(DATA, "tmp")), "SET preserve_insertion_order = false")) DBI::dbExecute(con, s); con }
# EPSG 5070 (NAD83 / Conus Albers equal-area conic, GRS80, standard parallels 29.5 / 45.5, origin 23 N / 96 W, no false
# offsets) in closed form (Snyder 1987, eqs 14-1..14-12), so that the cluster runs do not need sf. lon/lat in degrees -> x, y in m.
albers <- function(lon, lat) { a <- 6378137; e2 <- 0.00669438002290; e <- sqrt(e2); r <- pi / 180
  qf <- function(p) (1 - e2) * (sin(p) / (1 - e2 * sin(p)^2) - log((1 - e * sin(p)) / (1 + e * sin(p))) / (2 * e)); mf <- function(p) cos(p) / sqrt(1 - e2 * sin(p)^2)
  p1 <- 29.5 * r; p2 <- 45.5 * r; p0 <- 23 * r; l0 <- -96 * r; m1 <- mf(p1); m2 <- mf(p2); q1 <- qf(p1); q2 <- qf(p2); q0 <- qf(p0)
  n <- (m1^2 - m2^2) / (q2 - q1); C <- m1^2 + n * q1; rho0 <- a * sqrt(C - n * q0) / n
  rho <- a * sqrt(C - n * qf(lat * r)) / n; th <- n * (lon * r - l0); list(x = rho * sin(th), y = rho0 - rho * cos(th)) }
# DuckDB on the laptop (6 threads, 12 GB, spill only to data/tmp) or on a cluster node (PTAX_DB_THREADS / PTAX_DB_MEM)
# state codes: units files may carry the 2-digit state FIPS (Data Axle) instead of the USPS code (CoreLogic, pairs.csv); 00 maps
# them to USPS, so units_<src>_points.parquet always has USPS codes. Codes that are not FIPS are returned unchanged.
ST_FIPS <- c("01" = "AL", "04" = "AZ", "05" = "AR", "06" = "CA", "08" = "CO", "09" = "CT", "10" = "DE", "11" = "DC", "12" = "FL", "13" = "GA", "16" = "ID", "17" = "IL", "18" = "IN", "19" = "IA", "20" = "KS",
             "21" = "KY", "22" = "LA", "23" = "ME", "24" = "MD", "25" = "MA", "26" = "MI", "27" = "MN", "28" = "MS", "29" = "MO", "30" = "MT", "31" = "NE", "32" = "NV", "33" = "NH", "34" = "NJ", "35" = "NM",
             "36" = "NY", "37" = "NC", "38" = "ND", "39" = "OH", "40" = "OK", "41" = "OR", "42" = "PA", "44" = "RI", "45" = "SC", "46" = "SD", "47" = "TN", "48" = "TX", "49" = "UT", "50" = "VT", "51" = "VA",
             "53" = "WA", "54" = "WV", "55" = "WI", "56" = "WY")
st_postal <- function(st) { st <- as.character(st); m <- unname(ST_FIPS[st]); ifelse(is.na(m), st, m) }
