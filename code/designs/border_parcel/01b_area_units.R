# Area units for the point x year border RDs (user, 2026-11-06: "areas as units"): tracts, school districts and ZIPs enter
# 10b_point_year_rd_local.R like parcels, each at one point inside its polygon (sf::st_point_on_surface of the cartographic
# boundary file), with the yearly outcomes of border_rd/yr_panels.R and 40_grouped_diff_in_disc.R (same definitions).
#   acs       2010 census tracts (cb_2019_us_tract_500k; the ACS panel is on 2010 tract ids in every release), ACS 5-year release
#             years 2013-2023: linc, lhval, lpop, lhu, sh_vac, sh_own, sh_ba, sh_white, age, yrbuilt, sh_u18, sh_65, sh_alone,
#             sh_hh_kids, hhsize (build/acs).
#   district  school districts (cb_2019 unified, elementary and secondary; GEOID = NCES leaid), F-33 fiscal years 2012-2023:
#             lenr, lptax, lloc, lst, lspend (log per pupil), aid_sh; SEDA 4.1 (to 2018): ach, ses, perfrl.
#   soi       ZIPs at their 2020 ZCTA (cb_2020_us_zcta520_500k), state from the SOI 2017 ZIP file, tax years 2012-2022, ZIP-years with
#             >= 100 returns: lret, sh_item, salt_item, ptax_item, sh_agi100, ind_per_ret, dep_per_ret, sh_joint, sh_elderly.
# Outputs (data/built/<source>/border_units/): units_<source>.parquet (uid, lat, lon, st, fips), events_<source>.parquet (uid, year, outcomes).
# Next: Rscript code/designs/border_parcel/00_points.R <source>, then 10b_point_year_rd_local.R <source>.
source("code/R/paths.R"); source("code/designs/border_parcel/bp_common.R")
suppressPackageStartupMessages({library(data.table); library(sf)}); sf_use_s2(FALSE)
TIG <- path.expand("~/Library/Caches/tigris"); lg <- function(x) ifelse(is.finite(x) & x > 0, log(x), NA_real_)
wpq <- function(d, f) { con <- db_mem(); on.exit(DBI::dbDisconnect(con, shutdown = TRUE)); duckdb::duckdb_register(con, "d", d); DBI::dbExecute(con, sprintf("COPY d TO '%s' (FORMAT parquet, COMPRESSION zstd)", f)) }
pos <- function(shp, id) { g <- st_read(file.path(TIG, shp), quiet = TRUE); p <- suppressWarnings(st_coordinates(st_point_on_surface(st_geometry(g))))
  data.table(uid = as.character(g[[id]]), lon = p[, 1], lat = p[, 2], stfp = if ("STATEFP" %in% names(g)) g$STATEFP else NA_character_) }
put <- function(src, u, e) { D <- src_dir(src); wpq(u, units_file(src)); setnames(e, "y", "year"); wpq(e, events_file(src))
  cat(src, ": units", nrow(u), "| unit-years", nrow(e), "| years", paste(range(e$year), collapse = "-"), "\n") }
## tracts
ac <- merge(readRDS(file.path(DATA, "built/acs/acs_tract_year.rds")), readRDS(file.path(DATA, "built/acs/acs_tract_composition_year.rds"))[, .(tract, y, sh_u18, sh_65, sh_alone, sh_hh_kids, hhsize)], by = c("tract", "y"), all = TRUE)
ac <- ac[, .(uid = tract, y, linc, lhval, lpop, lhu, sh_vac, sh_own, sh_ba, sh_white, age, yrbuilt, sh_u18, sh_65, sh_alone, sh_hh_kids, hhsize)]
for (k in setdiff(names(ac), c("uid", "y"))) set(ac, which(!is.finite(ac[[k]])), k, NA)
tp <- pos("cb_2019_us_tract_500k.shp", "GEOID")[uid %in% ac$uid][, .(uid, lat, lon, st = st_postal(stfp), fips = substr(uid, 1, 5))]
put("acs", tp, ac[uid %in% tp$uid])
## school districts
fin <- readRDS(file.path(DATA, "built/census_finances/district_finance.rds"))[enr > 0, .(uid = leaid, y, lenr = log(enr), lptax = lg(ptax / enr), lloc = lg(loc / enr), lst = lg(strev / enr), lspend = lg(spend / enr), aid_sh = strev / (strev + loc))]
seda <- readRDS(file.path(DATA, "built/acs/seda_district_year.rds"))[y >= 2012, .(uid = leaid, y, ach, ses, perfrl)]
di <- merge(fin, seda, by = c("uid", "y"), all = TRUE); for (k in setdiff(names(di), c("uid", "y"))) set(di, which(!is.finite(di[[k]])), k, NA)
dp <- unique(rbindlist(lapply(c("cb_2019_us_unsd_500k.shp", "cb_2019_us_elsd_500k.shp", "cb_2019_us_scsd_500k.shp"), pos, id = "GEOID")), by = "uid")[uid %in% di$uid]
dp <- dp[, .(uid, lat, lon, st = st_postal(stfp), fips = NA_character_)]
put("district", dp, di[uid %in% dp$uid])
## ZIPs (definitions of 40_grouped_diff_in_disc.R)
con <- db_open("database.db")
rz <- as.data.table(DBI::dbGetQuery(con, "SELECT year y, lpad(zipcode::VARCHAR, 5, '0') zip, returns, returns_w_items, taxes_paid_amount, property_taxes_amount FROM returns_zipcode WHERE year >= 2012"))
ra <- as.data.table(DBI::dbGetQuery(con, "SELECT year y, lpad(zipcode::VARCHAR, 5, '0') zip, sum(CASE WHEN agi_stub >= 5 THEN returns ELSE 0 END) r100, sum(returns) r FROM returns_zipcode_agi WHERE year >= 2012 GROUP BY 1, 2"))
DBI::dbDisconnect(con, shutdown = TRUE)
zc <- fread(file.path(DATA, "built/soi/zip_composition.csv"), colClasses = c(zip = "character"))[, .(zip, y, ind_per_ret, dep_per_ret, sh_joint, sh_elderly)]
soi <- merge(merge(rz, ra, by = c("zip", "y"), all.x = TRUE), zc, by = c("zip", "y"), all.x = TRUE)[returns >= 100]
soi <- soi[, .(uid = zip, y, lret = log(returns), sh_item = returns_w_items / returns, salt_item = taxes_paid_amount / returns_w_items, ptax_item = property_taxes_amount / returns_w_items,
               sh_agi100 = r100 / r, ind_per_ret, dep_per_ret, sh_joint, sh_elderly)]
for (k in setdiff(names(soi), c("uid", "y"))) set(soi, which(!is.finite(soi[[k]])), k, NA)
zst <- fread(file.path(DATA, "SOI/zipcode_returns_w_agi/17zpallagi.csv"), select = c("STATE", "zipcode"))[zipcode > 0 & zipcode != 99999, .(uid = sprintf("%05d", zipcode), st = STATE)][!duplicated(uid)]
zp <- merge(pos("cb_2020_us_zcta520_500k.shp", "ZCTA5CE20")[, .(uid, lat, lon)], zst, by = "uid")[uid %in% soi$uid][, fips := NA_character_]
put("soi", zp[, .(uid, lat, lon, st, fips)], soi[uid %in% zp$uid])
