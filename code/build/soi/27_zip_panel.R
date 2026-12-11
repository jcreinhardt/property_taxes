# ZIP x AGI class panel of returns, people and AGI, TY2011-2022, from the SOI ZIP CSV files (user, 2026-12-10: outcomes of the ZIP
# event studies). Rows as published (collapsed classes: 0; see validation/soi/03); ZIP 0 (state rows) and 99999 (other) dropped.
# Classes 1-6: $1-25k, $25-50k, $50-75k, $75-100k, $100-200k, $200k+ (the same in every year). AGI in $1,000s.
# Output: data/built/soi/zip_panel.csv.gz (year, statefips, state, zip, agi_stub, N1, N2, A00100).
suppressPackageStartupMessages({library(data.table)})
source("code/R/paths.R")
Z <- rbindlist(lapply(2011:2022, function(y) { d <- fread(file.path(DATA, sprintf("SOI/zipcode_returns_w_agi/%02dzpallagi.csv", y %% 100)), colClasses = list(character = c("STATE")))
  setnames(d, toupper(names(d)))
  d[!ZIPCODE %in% c(0L, 99999L), .(year = y, statefips = as.integer(STATEFIPS), state = STATE, zip = as.integer(ZIPCODE), agi_stub = as.integer(AGI_STUB),
                                   N1 = as.numeric(N1), N2 = as.numeric(N2), A00100 = as.numeric(A00100))] }))
nd <- nrow(Z); Z <- unique(Z, by = c("year", "statefips", "zip", "agi_stub")); cat(sprintf("Duplicate ZIP x class rows dropped (first kept): %d (all in 2012)\n", nd - nrow(Z)))
fwrite(Z, file.path(DATA, "built/soi/zip_panel.csv.gz"))
print(Z[, .(zips = uniqueN(paste(statefips, zip)), returns_m = round(sum(N1) / 1e6, 2), agi_bn = round(sum(A00100) / 1e6, 1), zero_cells = sum(N1 == 0)), by = year])
