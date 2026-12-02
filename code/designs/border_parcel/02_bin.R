# code/designs/border_parcel/02_bin.R
# Binned sufficient statistics for the local fits (design note §4; skill boundary-rd §6). Usage:
#   Rscript code/designs/border_parcel/02_bin.R <source>      (corelogic, corelogic_1pct, altos, dataaxle, ...)
# Units are binned by (pair, seg_line, side_a, half, fips, pbin = 0.1-mile perpendicular bin, sbin = 1-km along-boundary bin,
# year, outcome) with the moments every local polynomial fit needs: n, sum r, r^2, r^3, r^4 (r = unsigned perpendicular distance in
# miles; the side sign is applied per point in 03), sum s, s^2, r s (s = arc position in km), and per outcome sum y, r y, r^2 y,
# s y, y^2. Kernel weights are evaluated at the bin midpoints in 03; everything else is exact.
#   bins_ev_<source>.parquet  : the event outcomes (events_<source>.parquet, one row per unit-year with a measured outcome)
#   bins_ind_<source>.parquet : the indicator outcomes of units_<source>.parquet, expanded from the ind_<name>_<year> columns
#                               inside the query: the level (outcome <name>) and the within-unit change vs 2017 (<name>_d,
#                               NA when either year is NA); built state by state (the laptop's DuckDB stays in memory).
# Output: src_dir/bins_{ev,ind}_<source>.parquet; output/designs/border_parcel/p02_<source>_bins.csv (sizes and coverage).
source("code/R/paths.R"); source("code/designs/border_parcel/bp_common.R")
suppressPackageStartupMessages({library(data.table); library(DBI)})
SRC <- commandArgs(TRUE)[1]; if (is.na(SRC)) stop("source?"); OUT <- out_dir("designs/border_parcel"); UD <- src_dir(SRC)
con <- db_lap(); on.exit(dbDisconnect(con, shutdown = TRUE)); q <- function(s) dq(s, con); x <- function(s) invisible(dbExecute(con, s))
t0 <- Sys.time(); el <- function() sprintf("[%.1f min]", as.numeric(difftime(Sys.time(), t0, units = "mins")))
x(sprintf("CREATE VIEW k AS SELECT uid, st, fips, pair, seg_line, side_a, half, floor(d_mi / %g)::SMALLINT pbin, floor(s_km)::INT sbin, d_mi r, s_km s FROM '%s'", BIN, points_file(SRC)))
KEY <- "pair, seg_line, side_a, half, fips, pbin, sbin, \"year\", outcome"
MOM <- "count(*) n, sum(r) sr, sum(r * r) sr2, sum(r * r * r) sr3, sum(r * r * r * r) sr4, sum(s) ss, sum(s * s) ss2, sum(r * s) srs, sum(y) sy, sum(r * y) sry, sum(r * r * y) sr2y, sum(s * y) ssy, sum(y * y) sy2"
## event outcomes
evo <- ev_out(SRC); EV <- file.path(UD, sprintf("bins_ev_%s.parquet", SRC))
if (length(evo) && file.exists(events_file(SRC))) {
  sel <- paste(sprintf("SELECT k.*, e.\"year\"::SMALLINT AS \"year\", '%s' outcome, e.%s::DOUBLE y FROM '%s' e JOIN k USING (uid) WHERE e.%s IS NOT NULL", evo, evo, events_file(SRC), evo), collapse = " UNION ALL ")
  x(sprintf("COPY (SELECT %s, %s FROM (%s) GROUP BY ALL) TO '%s' (FORMAT parquet, COMPRESSION zstd)", KEY, MOM, sel, EV))
  cat(el(), "event bins written\n") }
## indicator outcomes, state by state
ino <- ind_out(SRC); IND <- file.path(UD, sprintf("bins_ind_%s.parquet", SRC))
if (length(ino)) { PARTS <- file.path(UD, "parts_ind"); dir.create(PARTS, showWarnings = FALSE); unlink(list.files(PARTS, full.names = TRUE))
  sts <- q("SELECT DISTINCT st FROM k ORDER BY st")$st
  ucols <- q(sprintf("DESCRIBE SELECT * FROM '%s'", units_file(SRC)))$column_name; ivars <- intersect(sprintf("ind_%s_%d", rep(ino, each = length(YEARS)), YEARS), ucols)   # the years the source has (Data Axle: 2013-2023)
  for (S in sts) { sel <- c()
    for (nm in ino) for (yy in YEARS[sprintf("ind_%s_%d", nm, YEARS) %in% ucols]) { v <- sprintf("ind_%s_%d", nm, yy); v17 <- sprintf("ind_%s_%d", nm, REF)
      sel <- c(sel, sprintf("SELECT kk.*, %d::SMALLINT AS \"year\", '%s' outcome, u.%s::DOUBLE y FROM u JOIN kk USING (uid) WHERE u.%s IS NOT NULL", yy, nm, v, v))
      if (yy != REF) sel <- c(sel, sprintf("SELECT kk.*, %d::SMALLINT AS \"year\", '%s_d' outcome, (u.%s - u.%s)::DOUBLE y FROM u JOIN kk USING (uid) WHERE u.%s IS NOT NULL AND u.%s IS NOT NULL", yy, nm, v, v17, v, v17)) }
    x(sprintf("CREATE OR REPLACE VIEW kk AS SELECT * FROM k WHERE st = '%s'", S))
    x(sprintf("CREATE OR REPLACE TABLE u AS SELECT uid, %s FROM '%s' SEMI JOIN kk USING (uid)", paste(ivars, collapse = ", "), units_file(SRC)))   # by the units of kk: the units file may code st as FIPS (00 maps it to USPS)
    x(sprintf("COPY (SELECT %s, %s FROM (%s) GROUP BY ALL) TO '%s/%s.parquet' (FORMAT parquet, COMPRESSION zstd)", KEY, MOM, paste(sel, collapse = " UNION ALL "), PARTS, S))
    cat(el(), S, "") }
  x(sprintf("COPY (SELECT * FROM read_parquet('%s/*.parquet')) TO '%s' (FORMAT parquet, COMPRESSION zstd)", PARTS, IND)); unlink(PARTS, recursive = TRUE); cat("\n", el(), "indicator bins written\n") }
## sizes and coverage
sz <- rbindlist(lapply(c(ev = EV, ind = IND)[file.exists(c(EV, IND))], function(f) q(sprintf("SELECT outcome, count(*) bins, sum(n) units, count(DISTINCT \"year\") n_years, count(DISTINCT pair || seg_line::VARCHAR || side_a::VARCHAR || pbin::VARCHAR || sbin::VARCHAR) cells FROM '%s' GROUP BY outcome ORDER BY outcome", f))), idcol = "file")
sz[, source := SRC]; fwrite(sz, file.path(OUT, sprintf("p02_%s_bins.csv", SRC))); print(sz)
cat(el(), "files:", paste(basename(c(EV, IND)[file.exists(c(EV, IND))]), round(file.size(c(EV, IND)[file.exists(c(EV, IND))]) / 1e6), "MB"), "\n")
