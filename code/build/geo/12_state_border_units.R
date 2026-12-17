# Counties and ZIPs (ZCTAs) on an interstate border (user, 2026-12-11: rerun the county and ZIP event studies on units bordering
# another state). A unit borders another state when its polygon comes within BUF metres of a shared land boundary between two
# states: the lines of designs/border_parcel/00_points.R (TIGER cb 2020 500k states, contiguous US + DC, EPSG 5070; shared line =
# intersection of the two state boundaries, fragments < 2 km dropped; coastlines and the Great Lakes are not borders).
# Polygons: TIGER cb 2020 500k counties and ZCTAs (tigris cache). ZCTAs stand for ZIP codes (PO-box ZIPs have none).
# Inputs: data/built/geo/border_points/lines.rds, ~/Library/Caches/tigris/cb_2020_us_{county,zcta520}_500k.shp.
# Output: data/built/geo/state_border_units.csv (type = county / zcta, id = 5-digit county FIPS or ZCTA, border_200m, border_1km, pairs = state pairs within 1 km).
suppressPackageStartupMessages({library(sf); library(data.table)})
source("code/R/paths.R"); TIG <- path.expand("~/Library/Caches/tigris"); sf_use_s2(FALSE)
L <- readRDS(file.path(DATA, "built/geo/border_points/lines.rds"))
LN <- st_sf(pair = rep(names(L), lengths(L)), geometry = do.call(c, unname(L)))
st_crs(LN) <- 5070
flag <- function(P, id) { P <- st_transform(P, 5070); out <- data.table(id = id)
  for (b in c(200, 1000)) { x <- st_intersects(P, st_buffer(LN, b)); set(out, j = sprintf("border_%s", if (b < 1000) "200m" else "1km"), value = lengths(x) > 0L)
    if (b == 1000) set(out, j = "pairs", value = vapply(x, function(i) paste(sort(unique(LN$pair[i])), collapse = " "), "")) }
  out }
C <- st_read(file.path(TIG, "cb_2020_us_county_500k.shp"), quiet = TRUE); C <- C[as.integer(C$STATEFP) <= 56, ]
Z <- st_read(file.path(TIG, "cb_2020_us_zcta520_500k.shp"), quiet = TRUE)
B <- rbind(cbind(type = "county", flag(C, C$GEOID)), cbind(type = "zcta", flag(Z, Z$ZCTA5CE20)))
fwrite(B, file.path(DATA, "built/geo/state_border_units.csv"))
print(B[, .(units = .N, border_200m = sum(border_200m), border_1km = sum(border_1km)), by = type])
