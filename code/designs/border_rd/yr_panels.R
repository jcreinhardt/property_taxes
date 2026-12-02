# Helper sourced by 39_yearly_rd_all_outcomes.R and 40_grouped_diff_in_disc.R (after tb_build.R): the yearly outcome panels
# and their labels. SRCS[[source]] = list(tab, key, vars); SLAB = source labels. Definitions follow 04 / nb_panels.R / 09.
suppressPackageStartupMessages({library(DBI); library(duckdb)})
REF <- 2017; MIN_ALTOS <- 5
lg <- function(x) ifelse(is.finite(x) & x > 0, log(x), NA_real_)
# ---- outcome panels
tyr <- readRDS(file.path(DATA, "built/corelogic/tract_year.rds"))[n >= MINPARC]
cl <- tyr[, .(tract, y, eff = 100 * eff50, lnom = lg(med_nom_res), lbill = lg(bill / n_bill), lav = lg(av / n), lp50 = lg(p50), lratio = lg(ratio50),
              turn = 100 * n_sales / n, lsales = lg(n_sales), lnres = log(n), newcon_pk = 1000 * fcoalesce(n_newcon, 0) / n)]
pi <- dq(sprintf("SELECT tract, y, med_lp, hed, rep FROM read_parquet('%s/data/built/corelogic/price_indices/price_indices_tract_year.parquet')", ROOT))
ac <- merge(readRDS(file.path(DATA, "built/acs/acs_tract_year.rds")), readRDS(file.path(DATA, "built/acs/acs_tract_composition_year.rds"))[, .(tract, y, sh_u18, sh_65, sh_alone, sh_hh_kids, hhsize)], by = c("tract", "y"), all = TRUE)
seda <- readRDS(file.path(DATA, "built/acs/seda_district_year.rds"))[y >= 2012, .(leaid, y, ach, ses, perfrl)]
fin <- readRDS(file.path(DATA, "built/census_finances/district_finance.rds"))[enr > 0, .(leaid, y, lenr = log(enr), lptax = lg(ptax / enr), lloc = lg(loc / enr), lst = lg(strev / enr), lspend = lg(spend / enr), aid_sh = strev / (strev + loc))]
al <- merge(readRDS(file.path(DATA, "built/altos/tract_year.rds"))[n >= MIN_ALTOS & y >= 2012, .(tract, y = as.integer(y), lr_adj)],
            readRDS(file.path(DATA, "built/altos/tract_year_repeat.rds"))[n_rep >= MIN_ALTOS & is.finite(lr_rep) & y >= 2012, .(tract, y, lr_rep)], by = c("tract", "y"), all = TRUE)
mv <- { m <- dq(sprintf("SELECT * FROM read_parquet('%s/data/built/dataaxle/border_moveout/moveout_tract_full.parquet')", ROOT))
  cut <- c(`2012` = 3, `2013` = 15, `2014` = 27, `2015` = 40, `2016` = 54, `2017` = 65, `2018` = 79, `2019` = 90, `2020` = 102, `2021` = 114)
  merge(m, data.table(y = 2013:2021, months = diff(cut)), by = "y")[n >= 50][, .(tract, y, moveout = 100 * moves / n * 12 / months)] }
for (k in c("lnom", "lbill", "lav", "lp50", "lratio", "lsales")) set(cl, which(!is.finite(cl[[k]])), k, NA)
for (k in c("lptax", "lloc", "lst", "lspend", "aid_sh")) set(fin, which(!is.finite(fin[[k]])), k, NA)
SRCS <- list(
  corelogic = list(tab = cl, key = "tract", vars = c(eff = "effective tax rate, pp (sales)", lnom = "log nominal rate (bill / AV)", lbill = "log tax bill per parcel", lav = "log assessed value per parcel",
    lp50 = "log median sale price", lratio = "log median assessment ratio", turn = "sales per 100 parcels", lsales = "log sales", lnres = "log residential parcels", newcon_pk = "new-construction sales per 1,000 parcels")),
  prices = list(tab = pi, key = "tract", vars = c(med_lp = "price index: median log price", hed = "price index: hedonic", rep = "price index: repeat sales")),
  acs = list(tab = ac, key = "tract", vars = c(linc = "log median HH income", lhval = "log median home value", lpop = "log population", lhu = "log housing units", sh_vac = "vacancy share", sh_own = "owner share",
    sh_ba = "share BA+", sh_white = "share white", age = "median age", yrbuilt = "median year built", sh_u18 = "share under 18", sh_65 = "share 65+", sh_alone = "share living alone", sh_hh_kids = "share of HHs with children", hhsize = "household size")),
  district = list(tab = fin, key = "leaid", vars = c(lenr = "log pupils", lptax = "log property tax per pupil", lloc = "log local revenue per pupil", lst = "log state revenue per pupil", lspend = "log current spending per pupil", aid_sh = "state share of state + local revenue")),
  seda = list(tab = seda, key = "leaid", vars = c(ach = "test scores (SEDA, SD)", ses = "district SES (SEDA)", perfrl = "share free / reduced lunch (SEDA)")),
  rents = list(tab = al, key = "tract", vars = c(lr_adj = "log asking rent, fixed mix (Altos)", lr_rep = "repeat-listing rent index, 2017 = 0 (Altos)")),
  dataaxle = list(tab = mv, key = "tract", vars = c(moveout = "move-out rate, % per year (Data Axle)")))
SLAB <- c(corelogic = "CoreLogic tract roll / sales", prices = "price indices (CoreLogic sales)", acs = "ACS 5-year (release year)", district = "F-33 districts (fiscal year)", seda = "SEDA districts", rents = "Altos rents", dataaxle = "Data Axle")
