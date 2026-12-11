# County demographics as of July 1, 2017, Census Population Estimates Program (user, 2026-12-10: control the county
# return regressions for demographics, e.g. younger treated places).
#   Vintage 2020 county characteristics (same vintage as build/geo/09), YEAR = 10 (7/1/2017 estimate), all races and sexes.
#   Age shares of the total population: 0-19, 20-24, 25-34, 35-44, 45-54, 55-64, 65-74, 75+; female share; race / ethnicity
#   shares: non-Hispanic white alone, non-Hispanic Black alone, non-Hispanic Asian alone, Hispanic (any race), other
#   (non-Hispanic American Indian / Alaska Native, Pacific Islander, two or more races).
#   Valdez-Cordova AK (02261, split 2019): the vintage lists only its successors Chugach (02063) and Copper River (02066);
#   their sum is written under 02261, the code of the SOI files up to TY2018.
# Input: data/external/census_popest/cc_est2020/CC-EST2020-ALLDATA.csv
#   (https://www2.census.gov/programs-surveys/popest/datasets/2010-2020/counties/asrh/, layout cc-est2020-alldata.pdf in the
#   same folder), downloaded 2026-12-10.
# Output: data/built/geo/county_demographics_2017.csv (statefips, countyfips, pop17, a00_19 ... a75p, female, nhwhite,
#   nhblack, nhasian, hisp, other; shares in %).
suppressPackageStartupMessages({library(data.table)})
source("code/R/paths.R"); dir.create(file.path(DATA, "built/geo"), showWarnings = FALSE)
X <- fread(file.path(DATA, "external/census_popest/cc_est2020/CC-EST2020-ALLDATA.csv"), encoding = "Latin-1",
           select = c("SUMLEV", "STATE", "COUNTY", "YEAR", "AGEGRP", "TOT_POP", "TOT_FEMALE", "NHWA_MALE", "NHWA_FEMALE",
                      "NHBA_MALE", "NHBA_FEMALE", "NHAA_MALE", "NHAA_FEMALE", "H_MALE", "H_FEMALE"))[SUMLEV == 50 & YEAR == 10]
NUM <- grep("^TOT_|^NH|^H_", names(X), value = TRUE); X[, (NUM) := lapply(.SD, as.numeric), .SDcols = NUM]   # "X" cells (2010 Census of new areas) make them text
X[, `:=`(statefips = as.integer(STATE), countyfips = as.integer(COUNTY))]
X[statefips == 2L & countyfips %in% c(63L, 66L), countyfips := 261L]
X <- X[, lapply(.SD, sum), by = .(statefips, countyfips, AGEGRP), .SDcols = patterns("^TOT_|^NH|^H_")]
X[, ag := cut(AGEGRP, c(0, 4, 5, 7, 9, 11, 13, 15, 18), labels = c("a00_19", "a20_24", "a25_34", "a35_44", "a45_54", "a55_64", "a65_74", "a75p"))]
A <- dcast(X[AGEGRP > 0, .(p = sum(TOT_POP)), by = .(statefips, countyfips, ag)], statefips + countyfips ~ ag, value.var = "p")
T <- X[AGEGRP == 0, .(statefips, countyfips, pop17 = TOT_POP, female = TOT_FEMALE, nhwhite = NHWA_MALE + NHWA_FEMALE, nhblack = NHBA_MALE + NHBA_FEMALE,
                      nhasian = NHAA_MALE + NHAA_FEMALE, hisp = H_MALE + H_FEMALE)]
T[, other := pop17 - nhwhite - nhblack - nhasian - hisp]
D <- merge(T, A, by = c("statefips", "countyfips"))
V <- setdiff(names(D), c("statefips", "countyfips", "pop17"))
stopifnot(D[, all(abs(a00_19 + a20_24 + a25_34 + a35_44 + a45_54 + a55_64 + a65_74 + a75p - pop17) < 1)], D[, all(other >= 0)])
D[, (V) := lapply(.SD, function(x) 100 * x / pop17), .SDcols = V]
setcolorder(D, c("statefips", "countyfips", "pop17", grep("^a", V, value = TRUE), "female", "nhwhite", "nhblack", "nhasian", "hisp", "other"))
setorder(D, statefips, countyfips); fwrite(D, file.path(DATA, "built/geo/county_demographics_2017.csv"))
cat(sprintf("Counties %d, population %.1f m\n", nrow(D), D[, sum(pop17)] / 1e6))
print(D[, lapply(.SD, function(x) round(weighted.mean(x, pop17), 2)), .SDcols = setdiff(names(D), c("statefips", "countyfips", "pop17"))])
