# After-deduction effective property tax rates per parcel, under the federal law of the year (pre-TCJA through 2017,
# post-TCJA from 2018). Method: text/notes/border_parcel_rd_design.md §10 (revised 2026-11-04). Supersedes the cell-averaged
# marginal measure of 08/09.
#   (a) match each parcel to K = 20 hypothetical owners: ACS owner-occupier heads of the same PUMA and ACS year with the
#       closest self-reported house value, weighted by hhwt and reweighted within income stub to the filing-status mix of the
#       parcel's SOI cell (ZIP x stub if uncensored, else county, else state);
#   (b) per draw: TAXSIM with its own state under law y -> AGI, state income tax S, own itemisation; S rescaled by kappa
#       (SOI cell mean deducted / PUMA x stub mean among itemising draws); then federal-only TAXSIM under law L with
#       proptax = kappa S + B and = kappa S (the draw's imputed mortgage interest in both): saving s = T(without) - T(with),
#       itemiser and marginal rate (with B). Parcel = draw-weighted means; e = B / V, e_net = (B - s) / V.
# MODE=series : NPER random arm's-length SFR/condo sales per year 2012-2024 (V = price, B = same-year bill), law of the year,
#               ACS of the year (2023 for 2024; TAXSIM law ends in 2023, so 2024 uses 2023 law).
# MODE=treat17: 2017 sales in tracts within 35 mi of a state line (laptop test of the treatment; the full 2017 roll runs on
#               SOM with the same functions), ACS 2017, law 2017 and 2018: delta e_net = e_net(2018) - e_net(2017).
# Outputs (data/built/exposure/): acs_owner_taxsim_YYYY.parquet (cache of the own-state runs), parcel_net_rate_<MODE>.parquet;
#   output/build/exposure/10_<MODE>_*.csv, figures/10_<MODE>_*.png.
suppressPackageStartupMessages({library(data.table); library(duckdb); library(usincometaxes); library(ggplot2)})
source("code/R/paths.R"); BUILT <- file.path(DATA, "built/exposure"); OUT <- out_dir("build/exposure"); dir.create(file.path(OUT, "figures"), showWarnings = FALSE)
MODE <- Sys.getenv("MODE", "series"); K <- as.integer(Sys.getenv("KDRAW", "20")); NPER <- as.integer(Sys.getenv("NPER", "20000")); t0 <- Sys.time(); set.seed(20261104)
el <- function() round(as.numeric(difftime(Sys.time(), t0, units = "mins")), 1)
STUB <- function(agi) pmin(6L, pmax(1L, findInterval(agi, c(-Inf, 25000, 50000, 75000, 100000, 200000))))
NOTAX <- c("AK", "FL", "NV", "NH", "SD", "TN", "TX", "WA", "WY")
fips_ab <- unique(as.data.table(tigris::fips_codes)[, .(stfips = state_code, ab = state)])
LAW <- function(y) pmin(y, 2023L); ACSY <- function(y) pmin(y, 2023L)

## tract -> PUMA for both vintages (ACS 2012-2021: 2010 PUMAs; 2022+: 2020 PUMAs); tracts of either vintage --------------------
x10 <- fread(file.path(DATA, "external/puma_rel/2010_Census_Tract_to_2010_PUMA.txt"), colClasses = "character")[, .(tract = paste0(STATEFP, COUNTYFP, TRACTCE), puma = paste0(STATEFP, PUMA5CE))]
x20 <- fread(file.path(DATA, "external/puma_rel/2020_Census_Tract_to_2020_PUMA.txt"), colClasses = "character", encoding = "UTF-8")
setnames(x20, 1, "STATEFP"); x20 <- x20[, .(tract = paste0(STATEFP, COUNTYFP, TRACTCE), puma = paste0(STATEFP, PUMA5CE))]
rel <- fread(file.path(DATA, "external/tract_rel/tab20_tract20_tract10_natl.txt"), sep = "|", colClasses = "character", encoding = "UTF-8")[, .(t20 = GEOID_TRACT_20, t10 = GEOID_TRACT_10, a = as.numeric(AREALAND_PART))][is.finite(a)]
r20 <- rel[order(-a)][!duplicated(t20), .(tract = t20, t10)]; r10 <- rel[order(-a)][!duplicated(t10), .(tract = t10, t20)]
pmap10 <- rbind(x10, merge(r20, x10[, .(t10 = tract, puma)], by = "t10")[!tract %in% x10$tract, .(tract, puma)])
pmap20 <- rbind(x20, merge(r10, x20[, .(t20 = tract, puma)], by = "t20")[!tract %in% x20$tract, .(tract, puma)])
pmap <- function(ay) if (ay <= 2021) pmap10 else pmap20

## SOI cells of a tax year: ZIP x stub, county x stub (8 stubs collapsed to the ZIP 6), state x stub -------------------------------
soi_cells <- function(sy) {
  rd <- function(f, keys) { h <- tolower(names(fread(f, nrows = 0))); x <- fread(f, col.names = h)
    keep <- c(keys, "agi_stub", "n1", "mars1", "mars2", "mars4", "n18425", "a18425"); x[, ..keep] }
  zp <- rd(file.path(DATA, sprintf("SOI/zipcode_returns_w_agi/%02dzpallagi.csv", sy %% 100)), c("statefips", "zipcode"))[zipcode > 0 & zipcode != 99999]
  zp[, `:=`(level = "zip", key = sprintf("%05d", zipcode), stfips = sprintf("%02d", statefips))][, c("statefips", "zipcode") := NULL]
  cf <- list.files(file.path(DATA, "SOI/county_returns_w_agi"), sprintf("^%02d.*\\.csv$", sy %% 100), full.names = TRUE)[1]
  cy <- rd(cf, c("statefips", "countyfips")); ns <- max(cy$agi_stub)
  cy[, agi_stub := if (ns == 8) pmax(1L, agi_stub - 2L) else pmax(1L, agi_stub - 1L)]
  cy <- cy[, lapply(.SD, sum), by = .(statefips, countyfips, agi_stub)]
  cy[, `:=`(level = fifelse(countyfips == 0, "state", "county"), key = fifelse(countyfips == 0, sprintf("%02d", statefips), sprintf("%02d%03d", statefips, countyfips)), stfips = sprintf("%02d", statefips))][, c("statefips", "countyfips") := NULL]
  s <- merge(rbind(zp, cy), fips_ab, by = "stfips"); setnames(s, "agi_stub", "stub")
  s[, ok := n1 >= 20 & (mars1 + mars2 + mars4) > 0 & (n18425 > 0 | ab %in% NOTAX)]
  s[, `:=`(mean_s = fifelse(n18425 > 0, a18425 * 1000 / n18425, 0), w1 = (n1 - mars2 - mars4) / n1, w2 = mars2 / n1, w3 = mars4 / n1)]
  s[ok == TRUE, .(level, key, stub, mean_s, w1, w2, w3)] }

## ACS owner heads of a year with TAXSIM inputs, and their own-state TAXSIM run (cached) -----------------------------------------
tx_cols <- c("taxsimid", "year", "state", "mstat", "page", "sage", "depx", "age1", "age2", "age3", "pwages", "swages", "otherprop", "proptax", "mortgage")
run_tx <- function(df, chunk = 100000L) { out <- vector("list", ceiling(nrow(df) / chunk))
  for (i in seq_along(out)) { idx <- ((i - 1) * chunk + 1):min(i * chunk, nrow(df))
    r <- as.data.table(taxsim_calculate_taxes(as.data.frame(df[idx, ..tx_cols]), return_all_information = TRUE))
    out[[i]] <- r[, .(taxsimid, fiitax, siitax, frate, agi = v10_federal_agi, item = as.integer(v17_itemized_deductions > 0))] }
  rbindlist(out) }
owners <- function(ay) {
  con <- db_open("database.db")
  hh <- dq(sprintf("SELECT h.serial, h.statefip, h.puma, h.hhwt, h.valueh, h.age, h.marst, h.nchild,
      CASE WHEN h.incwage = 9999999 THEN 0 ELSE h.incwage END wage_h, CASE WHEN h.inctot = 9999999 THEN 0 ELSE h.inctot END inc_h,
      h.imp_proptx, h.imp_mort_interest, s.sage, s.wage_s, s.inc_s
    FROM acs_microdata h LEFT JOIN (SELECT year, serial, min(age) sage, sum(CASE WHEN incwage = 9999999 THEN 0 ELSE incwage END) wage_s,
      sum(CASE WHEN inctot = 9999999 THEN 0 ELSE inctot END) inc_s FROM acs_microdata WHERE relate = 2 AND year = %d GROUP BY 1, 2) s USING (year, serial)
    WHERE h.year = %d AND h.pernum = 1 AND h.ownershp = 1 AND h.gq IN (1, 2) AND h.statefip <= 56 AND h.valueh BETWEEN 1 AND 9999998", ay, ay), con)
  dbDisconnect(con, shutdown = TRUE)
  hh <- merge(hh, fips_ab[, .(statefip = as.integer(stfips), ab)], by = "statefip")
  hh[, `:=`(puma = sprintf("%02d%05d", statefip, puma), married = marst == 1L)]
  hh[, mstat := fifelse(married, "married, jointly", fifelse(nchild > 0, "head of household", "single"))][, ms := fcase(married, 2L, nchild > 0, 3L, default = 1L)]
  hh[, `:=`(page = as.integer(age), sage = fifelse(married, fcoalesce(as.integer(sage), as.integer(age)), 0L), depx = pmin(nchild, 9L),
            pwages = pmax(0, wage_h), swages = fifelse(married, pmax(0, fcoalesce(wage_s, 0)), 0), mortgage = pmax(0, fcoalesce(imp_mort_interest, 0)))]
  hh[, otherprop := pmax(0, inc_h + fifelse(married, fcoalesce(inc_s, 0), 0) - pwages - swages)]
  hh[, `:=`(age1 = fifelse(depx >= 1, 10L, 0L), age2 = fifelse(depx >= 2, 10L, 0L), age3 = fifelse(depx >= 3, 10L, 0L), lv = log(valueh))]
  hh[, ab_h := ab]
  hh }

## the simulation for one set of parcels sharing an ACS year: p has pid, V, B, zip, fips, tract; laws = vector of law years -----
simulate <- function(p, ay, laws, soi, defl = NULL) {
  # defl: optional factor per law (same order); dollar inputs (incomes, mortgage interest, S, B) are multiplied by it before
  # TAXSIM and the saving is divided by it, i.e. the law is applied in constant dollars of another year
  hh <- owners(ay); pm <- pmap(ay)
  p <- merge(copy(p), pm, by = "tract")[, lv := log(V)]
  p[, stfips := substr(fips, 1, 2)]; p <- merge(p, fips_ab, by = "stfips")
  # (a) K nearest owners by log house value within the PUMA
  cand <- merge(p[, .(pid, puma, lv_p = lv)], hh[, .(puma, serial, lv_d = lv)], by = "puma", allow.cartesian = TRUE)
  cand[, dist := abs(lv_p - lv_d)]; setorder(cand, pid, dist); cand <- cand[, head(.SD, K), by = pid]
  # own-state TAXSIM only for the matched draws and a 5% random owner sample (kappa denominators, state x stub)
  need <- unique(c(cand$serial, hh[sample(.N, ceiling(.N * 0.05)), serial]))
  d <- hh[serial %in% need, .(serial, taxsimid = .I, year = LAW(ay), state = ab, mstat, page, sage, depx, age1, age2, age3, pwages, swages, otherprop, proptax = fcoalesce(imp_proptx, 0), mortgage)]
  r <- run_tx(d); r <- merge(d[, .(taxsimid, serial)], r, by = "taxsimid")[, .(serial, agi, s_own = pmax(0, siitax), item_own = item)]
  hs <- merge(hh, r, by = "serial"); hs[, stub := STUB(agi)]
  sd_s <- hs[item_own == 1 & s_own > 0, .(sden = weighted.mean(s_own, hhwt)), by = .(ab, stub)]
  hs <- merge(hs, sd_s, by = c("ab", "stub"), all.x = TRUE)
  cat(sprintf("[%.1f min] own-state TAXSIM, ACS %d: %d households\n", el(), ay, nrow(hs)))
  m <- merge(cand[, .(pid, serial, dist)], hs, by = "serial")
  m <- merge(m, p[, .(pid, V, B, zip, fips, ab_p = ab)], by = "pid")
  # SOI cell per parcel x stub (ZIP, else county, else state) for kappa and the filing-status mix
  m[, stfips := substr(fips, 1, 2)]
  for (lv in c("zip", "county", "state")) {
    k <- switch(lv, zip = "zip", county = "fips", state = "stfips")
    x <- soi[level == lv, .(key, stub, mean_s, w1, w2, w3)]; setnames(x, c("key", "mean_s", "w1", "w2", "w3"), c(k, paste0(c("ms_", "w1_", "w2_", "w3_"), lv)))
    m <- merge(m, x, by = c(k, "stub"), all.x = TRUE) }
  m[, cell := fifelse(!is.na(ms_zip), "zip", fifelse(!is.na(ms_county), "county", "state"))]
  m[, `:=`(mean_s = fcoalesce(ms_zip, ms_county, ms_state), w1c = fcoalesce(w1_zip, w1_county, w1_state), w2c = fcoalesce(w2_zip, w2_county, w2_state), w3c = fcoalesce(w3_zip, w3_county, w3_state))]
  m[, kappa := fifelse(ab_p %in% NOTAX | is.na(mean_s) | is.na(sden) | sden <= 0 | mean_s <= 0, 1, pmin(3, pmax(0.5, mean_s / sden)))]
  # filing-status reweighting within parcel x stub
  m[, msh := sum(hhwt), by = .(pid, stub, ms)][, msh := msh / sum(hhwt), by = .(pid, stub)]
  m[, target := fcase(ms == 1L, w1c, ms == 2L, w2c, default = w3c)]
  m[, w := hhwt * fifelse(is.na(target) | msh <= 0, 1, target / msh)]
  m[, w := w / sum(w), by = pid]
  m[, S := kappa * s_own]
  # (b) federal-only runs under each law, with and without the parcel's bill
  res <- rbindlist(lapply(laws, function(L) {
    f <- if (is.null(defl)) 1 else defl[match(L, laws)]
    base <- m[, .(pid, serial, w, B, V, mstat, page, sage, depx, age1, age2, age3, pwages = pwages * f, swages = swages * f, otherprop = otherprop * f, mortgage = mortgage * f, S = S * f)]
    base[, Bf := B * f]
    d <- rbind(base[, .(pid, serial, run = "with", proptax = S + Bf)], base[, .(pid, serial, run = "wo", proptax = S)])
    d <- merge(d, base[, -c("S", "B", "Bf", "V", "w")], by = c("pid", "serial"))[, `:=`(taxsimid = .I, year = LAW(L), state = 0L)]
    r <- run_tx(d); d <- merge(d[, .(taxsimid, pid, serial, run)], r, by = "taxsimid")
    w <- dcast(d, pid + serial ~ run, value.var = c("fiitax", "frate", "item"))
    w <- merge(w, base[, .(pid, serial, w, B, V)], by = c("pid", "serial"))
    w[, s := pmax(0, fiitax_wo - fiitax_with) / f]
    cat(sprintf("[%.1f min] law %d: %d parcel-draws\n", el(), L, nrow(w)))
    w[, .(law = L, B = B[1], V = V[1], saving = sum(w * s), item = sum(w * item_with), mrate = sum(w * frate_with) / 100,
          item_wo = sum(w * item_wo), n_draws = .N), by = pid] }))
  res[, `:=`(eff = 100 * B / V, eff_net = 100 * (B - saving) / V, sh_saved = saving / B)]
  cells <- m[, .(kappa = sum(w * kappa), sh_zip_cell = sum(w * (cell == "zip")), agi = sum(w * agi), dist = mean(dist)), by = pid]
  merge(merge(res, cells, by = "pid"), p[, .(pid, ab, puma)], by = "pid") }

pq <- function(x, f) { con <- dbConnect(duckdb()); duckdb_register(con, "x", x); dbExecute(con, sprintf("COPY x TO '%s' (FORMAT parquet)", f)); dbDisconnect(con, shutdown = TRUE) }
sales <- function(y, where = "", n = NPER) {
  con <- dbConnect(duckdb())
  x <- dq(sprintf("SELECT * FROM (SELECT zip, fips, tract, price V, bill B FROM read_parquet('%s') WHERE pic IN (10, 11) AND price BETWEEN 10000 AND 20000000
      AND bill > 0 AND bill / price BETWEEN 0.0005 AND 0.10 AND zip IS NOT NULL AND tract IS NOT NULL %s) USING SAMPLE reservoir(%d ROWS) REPEATABLE (%d)",
    file.path(DATA, sprintf("built/corelogic/kpanel/sales_%d.parquet", y)), where, n, y), con)
  dbDisconnect(con, shutdown = TRUE); x[, pid := sprintf("%d_%07d", y, .I)][, y := y] }

if (MODE == "series") {
  # one year per call (YEARS=2015) writes parcel_net_rate_series_YYYY.parquet; SUMMARY=1 combines whatever years exist
  YEARS <- eval(parse(text = Sys.getenv("YEARS", "2012:2024")))
  if (Sys.getenv("SUMMARY") != "1") for (y in YEARS) { p <- sales(y); r <- simulate(p, ACSY(y), LAW(y), soi_cells(min(y, 2022L))); r[, y := y]
    cat(sprintf("[%.1f min] %d: %d parcels | e %.3f | e_net %.3f | itemisers %.3f | mrate %.3f\n", el(), y, nrow(r), mean(r$eff), mean(r$eff_net), mean(r$item), mean(r$mrate)))
    pq(r, file.path(BUILT, sprintf("parcel_net_rate_series_%d.parquet", y))) }
  fs <- list.files(BUILT, "^parcel_net_rate_series_[0-9]{4}\\.parquet$", full.names = TRUE)
  out <- rbindlist(lapply(fs, function(f) dq(sprintf("SELECT * FROM read_parquet('%s')", f))))
  ts <- out[, .(parcels = .N, eff = mean(eff), eff_net = mean(eff_net), gap = mean(eff - eff_net), sh_saved = sum(saving) / sum(B), item = mean(item), mrate = mean(mrate),
                mrate_itemisers = sum(item * mrate) / sum(item), eff_med = median(eff), eff_net_med = median(eff_net), kappa = mean(kappa)), by = y][order(y)]
  fwrite(ts, file.path(OUT, "10_series_national.csv")); print(ts[, lapply(.SD, function(z) round(z, 3))])
  tsb <- out[, .(parcels = .N, eff = mean(eff), eff_net = mean(eff_net), item = mean(item)), by = .(y, ab)][order(ab, y)]
  fwrite(tsb, file.path(OUT, "10_series_by_state.csv"))
  pl <- melt(ts[, .(y, `before deduction` = eff, `after federal deduction` = eff_net)], id.vars = "y")
  g <- ggplot(pl, aes(y, value, colour = variable)) + geom_line() + geom_point(size = 1.2) + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey50") +
    theme_ptax(9) + scale_colour_manual(values = c("#2166ac", "#b2182b")) +
    labs(x = NULL, y = "mean effective property tax rate, % of price", colour = NULL, title = "Effective property tax rates before and after the federal deduction",
         subtitle = sprintf("%s arm's-length sales per year; owners matched from the ACS of the year; law of the year (2024: 2023 law)", format(NPER, big.mark = ",")))
  ggsave(file.path(OUT, "figures/10_series_national.png"), g, width = 7, height = 4.2, dpi = 150)
}
if (MODE == "treat17") {
  bt <- as.data.table(readRDS(file.path(DATA, "built/geo/iv_tract_side_ownstate.rds")))[dist_own <= 35, unique(tract)]
  p <- sales(2017, n = NPER); p <- p[tract %in% bt]
  cat("2017 border sales in the sample:", nrow(p), "\n")
  r <- simulate(p, 2017L, c(2017L, 2018L), soi_cells(2017L))
  w <- dcast(r, pid + ab + puma + B + V + eff + kappa + agi ~ law, value.var = c("eff_net", "saving", "item", "mrate"))
  w[, `:=`(d_eff_net = eff_net_2018 - eff_net_2017, d_item = item_2018 - item_2017)]
  pq(w, file.path(BUILT, "parcel_net_rate_treat17.parquet"))
  sm <- w[, .(parcels = .N, eff = mean(eff), eff_net17 = mean(eff_net_2017), eff_net18 = mean(eff_net_2018), d_eff_net = mean(d_eff_net), d_p90 = quantile(d_eff_net, .9),
              item17 = mean(item_2017), item18 = mean(item_2018), mrate17 = mean(mrate_2017), mrate18 = mean(mrate_2018), kappa = mean(kappa)), by = ab][order(-d_eff_net)]
  fwrite(sm, file.path(OUT, "10_treat17_by_state.csv")); print(sm[, lapply(.SD, function(z) if (is.numeric(z)) round(z, 3) else z)], nrows = 60)
}
cat("done:", format(Sys.time()), "|", el(), "min\n")
if (MODE == "series_both") {
  # every year's sales and ACS owners under BOTH 2017 law and 2018 law (incomes and bills in that year's dollars, thresholds of
  # the law year): isolates the rule change from changes in bills, prices and incomes over time
  YEARS <- eval(parse(text = Sys.getenv("YEARS", "2012:2024")))
  out <- rbindlist(lapply(YEARS, function(y) { p <- sales(y); r <- simulate(p, ACSY(y), c(2017L, 2018L), soi_cells(min(y, 2022L))); r[, y := y]; r }))
  pq(out, file.path(BUILT, "parcel_net_rate_series_both.parquet"))
  ts <- out[, .(parcels = .N, eff = mean(eff), eff_net = mean(eff_net), sh_saved = sum(saving) / sum(B), item = mean(item), mrate = mean(mrate)), by = .(y, law)][order(y, law)]
  w <- dcast(ts, y ~ law, value.var = c("eff", "eff_net", "sh_saved", "item"))
  w[, `:=`(eff = eff_2017, d_pp = eff_net_2018 - eff_net_2017, d_pct = 100 * (eff_net_2018 / eff_net_2017 - 1))][, c("eff_2017", "eff_2018") := NULL]
  fwrite(w, file.path(OUT, "10_series_both_laws.csv")); print(w[, lapply(.SD, function(z) round(z, 3))])
  pl <- rbind(w[, .(y, series = "before deduction", v = eff)], w[, .(y, series = "after deduction, 2017 law", v = eff_net_2017)], w[, .(y, series = "after deduction, 2018 law", v = eff_net_2018)])
  pl[, series := factor(series, c("before deduction", "after deduction, 2017 law", "after deduction, 2018 law"))]
  law_used <- data.table(y = YEARS)[, law := fifelse(y <= 2017, "after deduction, 2017 law", "after deduction, 2018 law")]
  g <- ggplot(pl, aes(y, v, colour = series)) + geom_line() + geom_point(size = 1.3) +
    geom_point(data = merge(pl, law_used, by.x = c("y", "series"), by.y = c("y", "law")), size = 3, shape = 1, show.legend = FALSE) +
    geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey50") + theme_ptax(9) + scale_colour_manual(values = c("grey40", "#2166ac", "#b2182b")) +
    labs(x = NULL, y = "mean effective property tax rate, % of price", colour = NULL, title = "After-deduction effective property tax rates under 2017 and 2018 federal law",
         subtitle = sprintf("%s arm's-length sales per year, owners matched from the ACS of the year; circles = the law actually in force", format(NPER, big.mark = ","))) +
    guides(colour = guide_legend(nrow = 1))
  ggsave(file.path(OUT, "figures/10_series_both_laws.png"), g, width = 7.5, height = 4.5, dpi = 150)
}
if (MODE == "plot_actual_cf") {
  # actual after-deduction rate (law in force: 2017 law through 2017, 2018 law after) solid; counterfactual "2017 law stayed"
  # dashed from 2017 on; gross rate solid grey. Reads 10_series_both_laws.csv (MODE=series_both).
  w <- fread(file.path(OUT, "10_series_both_laws.csv"))
  pl <- rbind(w[, .(y, series = "before deduction", lt = "actual", v = eff)],
              w[, .(y, series = "after deduction", lt = "actual", v = fifelse(y <= 2017, eff_net_2017, eff_net_2018))],
              w[y >= 2017, .(y, series = "after deduction", lt = "counterfactual: 2017 law kept", v = eff_net_2017)])
  pl[, series := factor(series, c("before deduction", "after deduction"))][, lt := factor(lt, c("actual", "counterfactual: 2017 law kept"))]
  g <- ggplot(pl, aes(y, v, colour = series, linetype = lt)) + geom_line() + geom_point(data = pl[lt == "actual"], size = 1.3) +
    geom_vline(xintercept = 2017.5, linetype = 3, colour = "grey60") + theme_ptax(9) +
    scale_colour_manual(values = c("grey45", "#b2182b")) + scale_linetype_manual(values = c("solid", "dashed")) +
    labs(x = NULL, y = "mean effective property tax rate, % of price", colour = NULL, linetype = NULL,
         title = "After-deduction effective property tax rates: actual and with 2017 federal law kept",
         subtitle = "2,000 arm's-length sales per year; owners matched from the ACS of the year (nominal incomes, unindexed 2017 thresholds)") +
    guides(colour = guide_legend(order = 1), linetype = guide_legend(order = 2))
  ggsave(file.path(OUT, "figures/10_series_actual_vs_cf.png"), g, width = 7.5, height = 4.5, dpi = 150)
}
if (MODE == "series_cf") {
  # actual: law of the year, nominal dollars; counterfactual (2018 on): 2017 law applied in constant 2017 dollars (incomes,
  # mortgage interest, state tax and bill deflated by CPI-U to 2017, the saving reflated), so the 2017 thresholds keep their real value
  CPI <- c(`2012` = 229.594, `2013` = 232.957, `2014` = 236.736, `2015` = 237.017, `2016` = 240.007, `2017` = 245.120, `2018` = 251.107,
           `2019` = 255.657, `2020` = 258.811, `2021` = 270.970, `2022` = 292.655, `2023` = 304.702, `2024` = 313.689)
  YEARS <- eval(parse(text = Sys.getenv("YEARS", "2012:2024")))
  out <- rbindlist(lapply(YEARS, function(y) { p <- sales(y)
    laws <- if (y <= 2017) LAW(y) else c(LAW(y), 2017L); dfl <- if (y <= 2017) 1 else c(1, CPI[["2017"]] / CPI[[as.character(y)]])
    r <- simulate(p, ACSY(y), laws, soi_cells(min(y, 2022L)), defl = dfl); r[, y := y][, kind := fifelse(law == 2017L & y > 2017, "cf", "actual")]; r }))
  pq(out, file.path(BUILT, "parcel_net_rate_series_cf.parquet"))
  ts <- out[, .(parcels = .N, eff = mean(eff), eff_net = mean(eff_net), sh_saved = sum(saving) / sum(B), item = mean(item)), by = .(y, kind)][order(y, kind)]
  w <- dcast(ts, y ~ kind, value.var = c("eff_net", "sh_saved", "item")); w <- merge(w, ts[kind == "actual", .(y, eff)], by = "y")
  w[, `:=`(d_pp = eff_net_actual - eff_net_cf, d_pct = 100 * (eff_net_actual / eff_net_cf - 1))]
  fwrite(w, file.path(OUT, "10_series_actual_vs_cf.csv")); print(w[, lapply(.SD, function(z) round(z, 3))])
  pl <- rbind(w[, .(y, lt = "actual (law in force)", v = eff_net_actual)], w[y == 2017, .(y, lt = "2017 law kept (2017 dollars)", v = eff_net_actual)],
              w[y > 2017, .(y, lt = "2017 law kept (2017 dollars)", v = eff_net_cf)])
  pl[, lt := factor(lt, c("actual (law in force)", "2017 law kept (2017 dollars)"))]
  g <- ggplot(pl, aes(y, v, linetype = lt)) + geom_line(colour = "#b2182b") + geom_point(data = pl[lt == "actual (law in force)"], colour = "#b2182b", size = 1.3) +
    geom_vline(xintercept = 2017.5, linetype = 3, colour = "grey60") + theme_ptax(9) + scale_linetype_manual(values = c("solid", "dashed")) +
    labs(x = NULL, y = "mean after-deduction effective property tax rate, % of price", linetype = NULL,
         title = "After-deduction effective property tax rates: actual and with 2017 federal law kept",
         subtitle = sprintf("%s arm's-length sales per year; owners matched from the ACS of the year; counterfactual in constant 2017 dollars (CPI-U)", format(NPER, big.mark = ",")))
  ggsave(file.path(OUT, "figures/10_series_actual_vs_cf.png"), g, width = 7.5, height = 4.5, dpi = 150)
}
