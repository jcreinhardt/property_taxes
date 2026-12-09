# County population by year, 2010-2023, Census Population Estimates Program (user, 2026-12-09: weight counties by population).
# 2010-2020 from vintage 2020 (Connecticut's eight old counties), 2021-2023 from vintage 2023 (Connecticut's nine planning
# regions, as in the SOI county files from TY2021). July 1 estimates; county codes as in each vintage.
# Inputs: data/external/census_popest/co-est2020-alldata.csv
#   (https://www2.census.gov/programs-surveys/popest/datasets/2010-2020/counties/totals/), co-est2023-alldata.csv
#   (.../datasets/2020-2023/counties/totals/), downloaded 2026-12-09. Output: data/built/geo/county_population.csv
#   (year, statefips, countyfips, pop).
suppressPackageStartupMessages({library(data.table)})
source("code/R/paths.R"); E <- file.path(DATA, "external/census_popest"); dir.create(file.path(DATA, "built/geo"), showWarnings = FALSE)
rd <- function(f, yrs) { x <- fread(file.path(E, f), encoding = "Latin-1")[SUMLEV == 50]
  melt(x[, c("STATE", "COUNTY", paste0("POPESTIMATE", yrs)), with = FALSE], id.vars = c("STATE", "COUNTY"), variable.name = "v", value.name = "pop")[
    , .(year = as.integer(sub("POPESTIMATE", "", v)), statefips = as.integer(STATE), countyfips = as.integer(COUNTY), pop)] }
P <- rbind(rd("co-est2020-alldata.csv", 2010:2020), rd("co-est2023-alldata.csv", 2021:2023))
stopifnot(P[, .N, by = .(year, statefips, countyfips)][, all(N == 1)])
setorder(P, year, statefips, countyfips); fwrite(P, file.path(DATA, "built/geo/county_population.csv"))
print(P[, .(counties = .N, pop_m = round(sum(pop) / 1e6, 1)), by = year])
