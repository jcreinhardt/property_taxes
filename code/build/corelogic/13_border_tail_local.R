# code/build/corelogic/13_border_tail_local.R
# Laptop version of the last two steps of build/corelogic/som/m_border_parcels.sbatch for a pull whose per-roll-year files
# (roll_YYYY.parquet, fit_YYYY.parquet, parcel_list.parquet) were copied to DIR: (1) the cell fits (som/m_border_cellfit.R,
# Frisch-Newton), (2) the tail (som/m_border_parcels_tail.sql) with the deeds taken from DIR/deeds.parquet (som/m_border_deeds.sql)
# or, if that is missing, from DIR/sales_attr_1pct.parquet (l_hedonic_sales.sql's arm's-length sales: then ind_turnover is NA).
# Usage: Rscript code/build/corelogic/13_border_tail_local.R data/built/corelogic/border_units_1pct/pull 2011 2024
source("code/R/paths.R"); suppressPackageStartupMessages({library(data.table); library(DBI)})
args <- commandArgs(TRUE); DIR <- normalizePath(args[1]); Y0 <- args[2]; Y1 <- args[3]; t0 <- Sys.time()
if (!file.exists(file.path(DIR, "cell_fits.parquet"))) { system2("Rscript", c("code/build/corelogic/som/m_border_cellfit.R", DIR, Y0, Y1), env = "SLURM_CPUS_PER_TASK=6"); cat(sprintf("[%.1f min] cell fits\n", as.numeric(difftime(Sys.time(), t0, units = "mins")))) }
sql <- readLines("code/build/corelogic/som/m_border_parcels_tail.sql"); sql <- sql[!grepl("^ATTACH|^SET temp_directory|^\\.timer", sql)]
i0 <- grep("^CREATE TEMP TABLE dd AS", sql); i1 <- grep("^GROUP BY d.clip", sql); sql <- sql[-(i0:i1)]
dd <- if (file.exists(file.path(DIR, "deeds.parquet"))) sprintf("CREATE TEMP TABLE dd AS SELECT * FROM '%s/deeds.parquet';", DIR) else
  sprintf("CREATE TEMP TABLE dd AS SELECT s.clip, s.y::SMALLINT y, NULL::BIGINT n_deeds, 1::BIGINT n_al, s.price, s.m::TINYINT m, s.newcon, s.distress FROM '%s/sales_attr_1pct.parquet' s SEMI JOIN p ON s.clip = p.clip;", DIR)
sql <- c("SET threads = 6; SET memory_limit = '12GB'; SET preserve_insertion_order = false;", sprintf("SET temp_directory = '%s';", file.path(DATA, "tmp")), sql[1:(i0 - 1)], dd, sql[i0:length(sql)])
sql <- gsub("__DIR__", DIR, sql, fixed = TRUE)
if (!file.exists(file.path(DIR, "deeds.parquet"))) sql <- gsub("max\\(CASE WHEN d.y = (\\d+) THEN 1::TINYINT END\\) ind_turnover_(\\d+)", "NULL::TINYINT ind_turnover_\\2", sql)
writeLines(sql, file.path(DIR, "m_tail_local.sql"))
con <- dbConnect(duckdb::duckdb()); on.exit(dbDisconnect(con, shutdown = TRUE))
stm <- strsplit(paste(sql[!grepl("^--", sql)], collapse = "\n"), ";\\s*\n")[[1]]
for (s in stm) { s <- trimws(s); if (!nzchar(s)) next; if (grepl("^SELECT", s)) print(as.data.table(dbGetQuery(con, s))) else dbExecute(con, s) }
cat(sprintf("[%.1f min] tail done: %s\n", as.numeric(difftime(Sys.time(), t0, units = "mins")), paste(list.files(DIR, "border_"), collapse = ", ")))
