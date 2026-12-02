# code/designs/assessment_lag/01_ratio_variance_decomposition.R
# How much of the variation in effective property tax rates (bill / sale price) comes from assessment rather than from
# nominal rates? Identity, per sold parcel i in school district j, year t:
#     log eff_it = log(bill/AV)_it + log(AV/price)_it   =:  le = lnom + la
# and, where the assessor's market value (mv) is delivered,  la = log(AV/mv) + log(mv/price) =: lcap + lm
# (lcap = assessment caps / fractional taxable value, lm = the appraisal's distance from the sale price).
# Sample: arm's-length SFR/condo sales 2012-2024 joined to the same-year roll (kpanel/sales_YYYY.parquet, SOM k_panel),
# no new construction, price > 10k, bill and AV > 0, eff 0.05-10%, AV/price 0.01-5, la trimmed at the state-year 1/99 pct.
# School district: tract -> unified/elementary district (geo/iv_tract.parquet, 2010 tracts); 2020-vintage tracts (rolls from
# 2021) mapped to the 2010 tract with the largest land-area overlap first.
# Outputs (output/designs/assessment_lag/):
#   a01_variance_levels.csv      nested variance decomposition of le, lnom, la (year / state / district / tract / within tract)
#   a01_variance_levels_zip.csv  the same for hierarchies with ZIP and county levels (cells = tract x ZIP)
#   a01_timing.csv               lead / same-year / lag of the roll in the nominal-rate and bill regressions
#   a01_assessing_unit.csv       county-years by whether all, some or none of their tracts step in roll AV (assessing unit)
#   a01_changes.csv              across districts: var of changes in district mean le split into lnom and la parts
#   a01_district_year.parquet    district x year: IAAO ratio metrics (median ratio, COD, PRD, PRB slope), means and sds
#   a01_state_year.csv           the same metrics by state x year (medians of the district values)
#   a01_levy_tracking.csv        district panel regressions, yearly changes: nominal rate vs roll AV (levy offset), roll AV vs price index (tracking)
#   a01_levy_tracking_longdiff.csv  the same in long differences (2013-18, 2013-19, 2018-23, 2019-23, 2013-23)
#   a01_revaluation_steps.csv    county-year changes in roll AV per parcel: discrete revaluations
#   a01_changes_scatter.png, a01_variance_levels.png
source("code/R/paths.R")
suppressPackageStartupMessages({library(data.table); library(DBI); library(fixest); library(ggplot2)})
OUT <- out_dir("designs/assessment_lag"); K <- file.path(DATA, "built/corelogic/kpanel")
con <- db_mem(); on.exit(dbDisconnect(con, shutdown = TRUE))
dir.create(file.path(DATA, "tmp"), showWarnings = FALSE)
for (s in c("SET threads = 8", "SET memory_limit = '9GB'", sprintf("SET temp_directory = '%s'", file.path(DATA, "tmp")), "SET preserve_insertion_order = false")) dbExecute(con, s)
q <- function(sql) dq(sql, con)

## 1. tract -> school district (both tract vintages) -------------------------------------------------------------------
xw10 <- q(sprintf("SELECT tract, leaid FROM '%s' WHERE leaid IS NOT NULL", file.path(DATA, "built/geo/iv_tract.parquet")))
rel <- fread(file.path(DATA, "external/tract_rel/tab20_tract20_tract10_natl.txt"), sep = "|", colClasses = "character", encoding = "UTF-8")
rel <- rel[, .(t20 = GEOID_TRACT_20, t10 = GEOID_TRACT_10, a = as.numeric(AREALAND_PART))][is.finite(a)][order(-a)][!duplicated(t20)]
xw20 <- merge(rel[, .(tract = t20, t10)], xw10[, .(t10 = tract, leaid)], by = "t10")[, .(tract, leaid)]
xw <- rbind(xw10, xw20[!tract %in% xw10$tract])
cat("tract -> district:", nrow(xw10), "2010 tracts +", nrow(xw) - nrow(xw10), "2020-only tracts;", uniqueN(xw$leaid), "districts\n")
duckdb::duckdb_register(con, "xw", xw)

## 2. the sale sample as a view -------------------------------------------------------------------------------------------
dbExecute(con, sprintf("CREATE VIEW s0 AS
  SELECT substr(x.tract, 1, 2) st, x.fips, x.tract, x.zip, w.leaid, x.y, x.pic, x.hs, x.price, x.bill, x.av, x.mv,
         ln(x.bill / x.price) le, ln(x.bill / x.av) lnom, ln(x.av / x.price) la,
         CASE WHEN x.mv > 0 THEN ln(x.av / x.mv) END lcap, CASE WHEN x.mv > 0 THEN ln(x.mv / x.price) END lm
  FROM read_parquet('%s/sales_*.parquet') x JOIN xw w USING (tract)
  WHERE NOT coalesce(x.newcon, false) AND x.pic IN (10, 11) AND x.price > 10000 AND x.av > 0 AND x.bill > 0
    AND x.bill / x.price BETWEEN 0.0005 AND 0.10 AND x.av / x.price BETWEEN 0.01 AND 5", K))
dbExecute(con, "CREATE TABLE trim AS SELECT st, y, quantile_cont(la, 0.01) lo, quantile_cont(la, 0.99) hi FROM s0 GROUP BY ALL")
dbExecute(con, "CREATE VIEW s AS SELECT s0.* FROM s0 JOIN trim USING (st, y) WHERE la BETWEEN lo AND hi")
cnt <- q("SELECT y, count(*) n, count(lm) n_mv, count(DISTINCT leaid) districts FROM s GROUP BY y ORDER BY y"); print(cnt)
cat("sales:", format(sum(cnt$n), big.mark = ","), "| with assessor market value:", format(sum(cnt$n_mv), big.mark = ","), "\n")

## 3. nested variance decomposition from tract-year sufficient statistics ---------------------------------------------------
ty <- q("SELECT st, leaid, tract, y, count(*) n,
           sum(le) s_le, sum(lnom) s_ln, sum(la) s_la, sum(le * le) ss_le, sum(lnom * lnom) ss_ln, sum(la * la) ss_la,
           sum(le * la) sp_le_la, sum(le * lnom) sp_le_ln, sum(lnom * la) sp_ln_la,
           count(lm) n_m, sum(le) FILTER (WHERE lm IS NOT NULL) s_le_m, sum(le * le) FILTER (WHERE lm IS NOT NULL) ss_le_m,
           sum(lm) s_lm, sum(lcap) s_lc, sum(lm * lm) ss_lm, sum(lcap * lcap) ss_lc, sum(le * lm) sp_le_lm, sum(le * lcap) sp_le_lc,
           sum(lm * lcap) sp_lm_lc
         FROM s GROUP BY ALL")
# Between-group second moments around the grand mean for a hierarchy of groupings; component at level k = B_k - B_{k-1}.
# sums: named list var -> column of sums (ss_ column = sums of squares); cross: list of c(a, b, column of cross-product sums).
nested <- function(d, ncol, sums, cross, levels, label) {
  d <- copy(d)[, wn := get(ncol)][wn > 0]
  N <- sum(d$wn); mu <- sapply(sums, function(cn) sum(d[[cn]]) / N)
  B <- function(keys) { g <- d[, c(lapply(.SD, sum), list(wn = sum(wn))), .SDcols = unlist(sums), by = keys]
    out <- sapply(names(sums), function(v) sum(g$wn * (g[[sums[[v]]]] / g$wn - mu[v])^2) / N)
    for (cp in cross) out[[paste0(cp[1], "_", cp[2])]] <- sum(g$wn * (g[[sums[[cp[1]]]]] / g$wn - mu[cp[1]]) * (g[[sums[[cp[2]]]]] / g$wn - mu[cp[2]])) / N
    out }
  tot <- sapply(names(sums), function(v) sum(d[[sub("^s_", "ss_", sums[[v]])]]) / N - mu[[v]]^2)
  for (cp in cross) tot[[paste0(cp[1], "_", cp[2])]] <- sum(d[[cp[3]]]) / N - mu[cp[1]] * mu[cp[2]]
  comp <- list(); prev <- setNames(rep(0, length(tot)), names(tot))
  for (k in seq_along(levels)) { Bk <- B(levels[[k]]); comp[[names(levels)[k]]] <- Bk - prev; prev <- Bk }
  comp[["within tract"]] <- tot - prev
  r <- rbindlist(lapply(names(comp), function(l) data.table(sample = label, level = l, stat = names(comp[[l]]), value = as.numeric(comp[[l]]))))
  rbind(r, data.table(sample = label, level = "total", stat = names(tot), value = as.numeric(tot))) }
lv <- list(year = "y", "state | year" = c("st", "y"), "district | state-year" = c("st", "leaid", "y"), "tract | district-year" = c("st", "leaid", "tract", "y"))
v1 <- nested(ty, "n", list(le = "s_le", lnom = "s_ln", la = "s_la"), list(c("le", "la", "sp_le_la"), c("le", "lnom", "sp_le_ln"), c("lnom", "la", "sp_ln_la")), lv, "all sales")
v2 <- nested(ty, "n_m", list(le = "s_le_m", lm = "s_lm", lcap = "s_lc"), list(c("le", "lm", "sp_le_lm"), c("le", "lcap", "sp_le_lc"), c("lm", "lcap", "sp_lm_lc")), lv, "sales with assessor market value")
wide <- dcast(rbind(v1, v2), sample + level ~ stat, value.var = "value")
wide[, share_of_total_var_le := le / le[level == "total"], by = sample]
wide[sample == "all sales", `:=`(cov_share_lnom = le_lnom / le, cov_share_la = le_la / le, sd_le = sqrt(le), sd_lnom = sqrt(lnom), sd_la = sqrt(la))]
wide[sample != "all sales", `:=`(cov_share_lm = le_lm / le, cov_share_lcap = le_lcap / le, sd_le = sqrt(le), sd_lm = sqrt(lm), sd_lcap = sqrt(lcap))]
wide[, level := factor(level, c(names(lv), "within tract", "total"))]; setorder(wide, sample, level)
fwrite(wide, file.path(OUT, "a01_variance_levels.csv"))
print(wide[, .(sample, level, sd_le = round(sd_le, 3), share_var_le = round(share_of_total_var_le, 3), cov_share_lnom = round(cov_share_lnom, 2), cov_share_la = round(cov_share_la, 2), cov_share_lm = round(cov_share_lm, 2), cov_share_lcap = round(cov_share_lcap, 2))])

## 3b. ZIP-level hierarchies (cells = tract x ZIP; ZIPs cross tract and district lines) --------------------------------
tz <- q("SELECT st, fips, leaid, zip, tract, y, count(*) n, sum(le) s_le, sum(lnom) s_ln, sum(la) s_la, sum(le * le) ss_le, sum(lnom * lnom) ss_ln,
           sum(la * la) ss_la, sum(le * la) sp_le_la, sum(le * lnom) sp_le_ln, sum(lnom * la) sp_ln_la FROM s WHERE zip IS NOT NULL GROUP BY ALL")
sums3 <- list(le = "s_le", lnom = "s_ln", la = "s_la"); cross3 <- list(c("le", "la", "sp_le_la"), c("le", "lnom", "sp_le_ln"), c("lnom", "la", "sp_ln_la"))
hier <- list(
  "state > zip" = list(year = "y", "state | year" = c("st", "y"), "zip | state-year" = c("st", "zip", "y"), "tract | zip-year" = c("st", "zip", "tract", "y")),
  "state > county > zip" = list(year = "y", "state | year" = c("st", "y"), "county | state-year" = c("st", "fips", "y"), "zip | county-year" = c("st", "fips", "zip", "y"), "tract | zip-year" = c("st", "fips", "zip", "tract", "y")),
  "state > district > zip" = list(year = "y", "state | year" = c("st", "y"), "district | state-year" = c("st", "leaid", "y"), "zip | district-year" = c("st", "leaid", "zip", "y"), "tract | zip-year" = c("st", "leaid", "zip", "tract", "y")),
  "state > county > district" = list(year = "y", "state | year" = c("st", "y"), "county | state-year" = c("st", "fips", "y"), "district | county-year" = c("st", "fips", "leaid", "y"), "tract | district-year" = c("st", "fips", "leaid", "tract", "y")))
vz <- rbindlist(lapply(names(hier), function(h) nested(tz, "n", sums3, cross3, hier[[h]], h)))
wz <- dcast(vz, sample + level ~ stat, value.var = "value")
wz[, `:=`(share_of_total_var_le = le / le[level == "total"], cov_share_lnom = le_lnom / le, cov_share_la = le_la / le, sd_le = sqrt(le), sd_lnom = sqrt(lnom), sd_la = sqrt(la)), by = sample]
setnames(wz, "sample", "hierarchy"); wz[, order := match(level, c("year", "state | year", "county | state-year", "district | state-year", "district | county-year", "zip | state-year", "zip | county-year", "zip | district-year", "tract | zip-year", "tract | district-year", "within tract", "total"))]
setorder(wz, hierarchy, order); wz[, order := NULL]
fwrite(wz, file.path(OUT, "a01_variance_levels_zip.csv"))
cat("\nZIP-level hierarchies (cells = tract x ZIP):\n"); print(wz[, .(hierarchy, level, share_var_le = round(share_of_total_var_le, 3), sd_le = round(sd_le, 3), cov_share_lnom = round(cov_share_lnom, 2), cov_share_la = round(cov_share_la, 2))])

## 4. district x year ratio metrics (IAAO: median ratio, COD, PRD, PRB-type slope) ------------------------------------------
dy <- q("WITH m AS (SELECT leaid, y, median(av / price) med_r, median(mv / price) med_rm, median(bill / price) med_eff, median(bill / av) med_nom FROM s GROUP BY ALL)
  SELECT any_value(st) st, leaid, y, count(*) n, any_value(med_r) med_ratio, avg(abs(av / price - med_r)) / any_value(med_r) * 100 cod,
         avg(av / price) / (sum(av) / sum(price)) prd, regr_slope(la, ln(price)) prb_slope,
         any_value(med_eff) med_eff, any_value(med_nom) med_nom, avg(le) m_le, avg(lnom) m_ln, avg(la) m_la,
         stddev(le) sd_le, stddev(lnom) sd_ln, stddev(la) sd_la, corr(le, la) corr_le_la,
         count(lm) n_mv, any_value(med_rm) med_ratio_mv, avg(abs(mv / price - med_rm)) / any_value(med_rm) * 100 cod_mv,
         avg(lm) m_lm, avg(lcap) m_lcap, stddev(lm) sd_lm, stddev(lcap) sd_lcap, avg(hs::INT) sh_hs
  FROM s JOIN m USING (leaid, y) GROUP BY leaid, y")
setorder(dy, st, leaid, y)
duckdb::duckdb_register(con, "dy", dy); dbExecute(con, sprintf("COPY dy TO '%s' (FORMAT parquet)", file.path(OUT, "a01_district_year.parquet")))
sy <- dy[n >= 30, .(districts = .N, sales = sum(n), med_ratio = median(med_ratio), cod_p25 = quantile(cod, .25), cod_med = median(cod), cod_p75 = quantile(cod, .75),
                    prd_med = median(prd), prb_slope_med = median(prb_slope), sd_la_med = median(sd_la), sd_le_med = median(sd_le), sd_ln_med = median(sd_ln),
                    sd_lm_med = median(sd_lm, na.rm = TRUE), sd_lcap_med = median(sd_lcap, na.rm = TRUE), sh_mv = mean(n_mv > 0)), by = .(st, y)]
fwrite(sy, file.path(OUT, "a01_state_year.csv"))
cat("\nCOD across districts (n >= 30 sales), 2019: quartiles", round(quantile(dy[y == 2019 & n >= 30, cod], c(.25, .5, .75)), 1), "\n")

## 5. changes in district means: how much of the variation in d(le) is d(la)? ---------------------------------------------
chg <- function(y0, y1, min_n = 50) { a <- dy[y == y0 & n >= min_n]; b <- dy[y == y1 & n >= min_n]
  x <- merge(a[, .(leaid, st, le0 = m_le, ln0 = m_ln, la0 = m_la, lm0 = m_lm, lc0 = m_lcap)], b[, .(leaid, le1 = m_le, ln1 = m_ln, la1 = m_la, lm1 = m_lm, lc1 = m_lcap)], by = "leaid")
  x[, `:=`(dle = le1 - le0, dln = ln1 - ln0, dla = la1 - la0, dlm = lm1 - lm0, dlc = lc1 - lc0)]
  x[, `:=`(dle_w = dle - mean(dle), dln_w = dln - mean(dln), dla_w = dla - mean(dla)), by = st]
  stats <- function(e, a, b, lab) data.table(scope = lab, districts = length(e), sd_dle = sd(e), sd_dlnom = sd(a), sd_dla = sd(b),
                                              cov_share_lnom = cov(e, a) / var(e), cov_share_la = cov(e, b) / var(e), r2_on_la = cor(e, b)^2, r2_on_lnom = cor(e, a)^2,
                                              slope_le_on_la = cov(e, b) / var(b), corr_lnom_la = cor(a, b))
  r <- rbind(stats(x$dle, x$dln, x$dla, "all districts"), stats(x$dle_w, x$dln_w, x$dla_w, "within state"))
  xm <- x[is.finite(dlm) & is.finite(dlc)]
  if (nrow(xm) > 100) { xm[, `:=`(dle_w = dle - mean(dle), dlm_w = dlm - mean(dlm), dlc_w = dlc - mean(dlc)), by = st]
    mv <- rbind(data.table(scope = "all districts, mv states", districts = nrow(xm), cov_share_lm = cov(xm$dle, xm$dlm) / var(xm$dle), cov_share_lcap = cov(xm$dle, xm$dlc) / var(xm$dle), r2_on_lm = cor(xm$dle, xm$dlm)^2),
                data.table(scope = "within state, mv states", districts = nrow(xm), cov_share_lm = cov(xm$dle_w, xm$dlm_w) / var(xm$dle_w), cov_share_lcap = cov(xm$dle_w, xm$dlc_w) / var(xm$dle_w), r2_on_lm = cor(xm$dle_w, xm$dlm_w)^2))
    r <- rbind(r, mv, fill = TRUE) }
  cbind(data.table(horizon = paste(y0, y1, sep = "-")), r) }
yy <- rbindlist(lapply(2013:2024, function(y) chg(y - 1, y)), fill = TRUE)
yy <- yy[, lapply(.SD, mean, na.rm = TRUE), by = scope, .SDcols = setdiff(names(yy), c("horizon", "scope"))][, horizon := "year to year, mean 2013-24"]
ch <- rbind(chg(2013, 2018), chg(2013, 2019), chg(2018, 2023), chg(2019, 2023), chg(2013, 2023), chg(2016, 2019), yy, fill = TRUE)
fwrite(ch, file.path(OUT, "a01_changes.csv")); print(ch[, .(horizon, scope, districts = round(districts), sd_dle = round(sd_dle, 3), cov_share_lnom = round(cov_share_lnom, 2), cov_share_la = round(cov_share_la, 2), r2_on_la = round(r2_on_la, 2), corr_lnom_la = round(corr_lnom_la, 2), cov_share_lm = round(cov_share_lm, 2), cov_share_lcap = round(cov_share_lcap, 2))])
x <- merge(dy[y == 2013 & n >= 50, .(leaid, st, le0 = m_le, la0 = m_la)], dy[y == 2019 & n >= 50, .(leaid, le1 = m_le, la1 = m_la)], by = "leaid")[, .(dle = le1 - le0, dla = la1 - la0)]
g <- ggplot(x, aes(dla, dle)) + geom_bin2d(bins = 70) + geom_abline(slope = 1, intercept = 0, colour = "grey40", linetype = 2) + geom_smooth(method = "lm", colour = COL_PERIOD[["post"]], se = FALSE, formula = y ~ x) +
  coord_cartesian(xlim = c(-0.6, 0.6), ylim = c(-0.6, 0.6)) + scale_fill_viridis_c() + theme_ptax() +
  labs(x = "change in district mean log(AV / price), 2013-2019", y = "change in district mean log(bill / price)", fill = "districts", title = "District effective-rate changes vs assessment-ratio changes", subtitle = "arm's-length SFR/condo sales joined to the same-year roll\ndistricts with >= 50 sales in both years; dashed = identity, red = fit")
ggsave(file.path(OUT, "a01_changes_scatter.png"), g, width = 6.5, height = 5.2, dpi = 150)
pl <- wide[sample == "all sales" & level != "total", .(level, lnom = le_lnom, la = le_la)]
pl <- melt(pl, id.vars = "level", variable.name = "part", value.name = "cov")[, part := factor(part, c("la", "lnom"), c("assessment ratio  log(AV/price)", "nominal rate  log(bill/AV)"))]
g2 <- ggplot(pl, aes(level, cov, fill = part)) + geom_col() + theme_ptax() + scale_fill_manual(values = c("#b2182b", "#2166ac")) +
  labs(x = NULL, y = "contribution to var(log effective rate)", fill = NULL, title = "Where the variance of effective rates sits, and what carries it", subtitle = "cov(log eff, part) at each nesting level; sale-weighted, 2012-2024")
ggsave(file.path(OUT, "a01_variance_levels.png"), g2, width = 7, height = 4.2, dpi = 150)

## 6. district roll panel: levy offset and tracking of the price index -------------------------------------------------------
roll <- q(sprintf("SELECT w.leaid, r.y, sum(r.n) n, sum(r.n_bill) n_bill, sum(r.bill) bill, sum(r.av) av, sum(r.mv) mv
  FROM read_parquet('%s/roll_tract_*.parquet') r JOIN xw w USING (tract) WHERE r.res GROUP BY ALL", K))
setorder(roll, leaid, y)
roll[, `:=`(lav = log(av / n), lnom_roll = log(bill / av), lbill = log(bill / n), ln_n = log(n), st = substr(leaid, 1, 2))]
pi <- q(sprintf("SELECT leaid, y, n_sales, med_lp, hed, rep FROM '%s' QUALIFY row_number() OVER (PARTITION BY leaid, y ORDER BY n_sales DESC) = 1", file.path(DATA, "built/corelogic/price_indices/price_indices_district_year.parquet")))
p <- merge(merge(roll, pi, by = c("leaid", "y"), all.x = TRUE), dy[, .(leaid, y, n_sales_roll = n, m_le, m_ln, m_la, m_lm)], by = c("leaid", "y"), all.x = TRUE)
p <- panel(p, ~ leaid + y)
p[, `:=`(dlav = d(lav), dlnom_roll = d(lnom_roll), dlbill = d(lbill), dln_n = d(ln_n), dhed = d(hed), drep = d(rep), dmed = d(med_lp), dm_le = d(m_le), dm_ln = d(m_ln), dm_la = d(m_la), dm_lm = d(m_lm))]
ok <- p[is.finite(dlav) & is.finite(dlnom_roll) & abs(dln_n) < 0.1 & n >= 200 & av > 0 & bill > 0]
cat("\ndistrict-years in the roll panel:", nrow(ok), "\n")
levy <- list(
  "levy offset: d log(bill/AV) on d log(AV/parcel), roll"        = feols(dlnom_roll ~ dlav | st^y, ok, cluster = ~leaid),
  "levy offset: d log(bill/AV) on d log(AV/parcel), sales-based" = feols(dm_ln ~ dlav | st^y, ok[n_sales_roll >= 50], cluster = ~leaid),
  "d mean log eff (sales) on d log(AV/parcel)"                    = feols(dm_le ~ dlav | st^y, ok[n_sales_roll >= 50], cluster = ~leaid),
  "tracking: d log(AV/parcel) on d hedonic index, lags 0-3"       = feols(dlav ~ dhed + l(dhed, 1) + l(dhed, 2) + l(dhed, 3) | st^y, ok[is.finite(dhed) & n_sales >= 50], cluster = ~leaid),
  "tracking: d log(AV/parcel) on d median log price, lags 0-3"    = feols(dlav ~ dmed + l(dmed, 1) + l(dmed, 2) + l(dmed, 3) | st^y, ok[is.finite(dmed) & n_sales >= 50], cluster = ~leaid),
  "d mean log(AV/price) (sales) on d hedonic index"               = feols(dm_la ~ dhed | st^y, ok[is.finite(dhed) & n_sales_roll >= 50], cluster = ~leaid),
  "d mean log(bill/price) (sales) on d hedonic index"             = feols(dm_le ~ dhed | st^y, ok[is.finite(dhed) & n_sales_roll >= 50], cluster = ~leaid),
  "d log(bill/AV) (roll) on d hedonic index"                      = feols(dlnom_roll ~ dhed | st^y, ok[is.finite(dhed) & n_sales >= 50], cluster = ~leaid))
lt <- rbindlist(lapply(names(levy), function(nm) { m <- levy[[nm]]; ct <- as.data.table(coeftable(m), keep.rownames = "term")
  data.table(model = nm, term = ct$term, estimate = ct$Estimate, se = ct$`Std. Error`, n = nobs(m), r2_within = as.numeric(r2(m, "wr2"))) }))
# the levy offset state by state (slope of d log(bill/AV) on d log(AV/parcel) with year FE)
bs <- ok[, if (.N >= 60) { m <- feols(dlnom_roll ~ dlav | y, .SD); data.table(term = "dlav", estimate = coef(m)[["dlav"]], se = se(m)[["dlav"]], n = nobs(m), r2_within = as.numeric(r2(m, "wr2"))) }, by = st]
bs[, model := paste0("levy offset by state: ", st)][, st := NULL]
lt <- rbind(lt, bs, fill = TRUE); fwrite(lt, file.path(OUT, "a01_levy_tracking.csv")); print(lt[!grepl("by state", model), .(model, term, estimate = round(estimate, 3), se = round(se, 3), n, r2_within = round(r2_within, 3))])
cat("\nlevy offset by state (slope; -1 = levy-driven, 0 = fixed rate):\n"); print(bs[order(estimate), .(model, estimate = round(estimate, 2), se = round(se, 2), n)])

# timing: does the rate respond to the roll (contemporaneous / lagged roll) or the roll to last year's rate?
tl <- list("d log(bill/AV) on d log(AV/parcel): lead, same year, lag" = feols(dlnom_roll ~ f(dlav, 1) + dlav + l(dlav, 1) | st^y, ok, cluster = ~leaid),
           "d log(AV/parcel) on d log(bill/AV): lead, same year, lag"  = feols(dlav ~ f(dlnom_roll, 1) + dlnom_roll + l(dlnom_roll, 1) | st^y, ok, cluster = ~leaid),
           "d log(bill/parcel) on d log(AV/parcel): lead, same year, lag" = feols(dlbill ~ f(dlav, 1) + dlav + l(dlav, 1) | st^y, ok, cluster = ~leaid))
tlt <- rbindlist(lapply(names(tl), function(nm) { m <- tl[[nm]]; ct <- as.data.table(coeftable(m), keep.rownames = "term"); data.table(model = nm, term = ct$term, estimate = ct$Estimate, se = ct$`Std. Error`, n = nobs(m)) }))
fwrite(tlt, file.path(OUT, "a01_timing.csv")); cat("\ntiming (district panel, state x year FE):\n"); print(tlt[, .(model, term, estimate = round(estimate, 3), se = round(se, 3), n)])

## 6b. long differences (less attenuation from noisy yearly district indices): levy offset and tracking ---------------------
pd <- as.data.table(p)[, .(leaid, st, y, n, lav, lnom_roll, hed, med_lp, n_sales, n_sales_roll, m_la, m_le, m_ln)]
row <- function(nm, m, hz) { ct <- as.data.table(coeftable(m), keep.rownames = "term"); data.table(model = nm, horizon = hz, term = ct$term, estimate = ct$Estimate, se = ct$`Std. Error`, n = nobs(m), r2_within = as.numeric(r2(m, "wr2"))) }
ld <- function(y0, y1) { hz <- paste(y0, y1, sep = "-")
  x <- merge(pd[y == y0, .(leaid, st, n0 = n, lav0 = lav, lnom0 = lnom_roll, hed0 = hed, med0 = med_lp, ns0 = n_sales, nsr0 = n_sales_roll, la0 = m_la, le0 = m_le, ln0 = m_ln)],
             pd[y == y1, .(leaid, n1 = n, lav1 = lav, lnom1 = lnom_roll, hed1 = hed, med1 = med_lp, ns1 = n_sales, nsr1 = n_sales_roll, la1 = m_la, le1 = m_le, ln1 = m_ln)], by = "leaid")
  x <- x[pmin(n0, n1) >= 200 & abs(log(n1 / n0)) < 0.2 & is.finite(lav0 + lav1 + lnom0 + lnom1)][, `:=`(dlav = lav1 - lav0, dlnom = lnom1 - lnom0, dhed = hed1 - hed0, dmed = med1 - med0, dla = la1 - la0, dle = le1 - le0, dln = ln1 - ln0)]
  xs <- x[pmin(ns0, ns1) >= 100 & is.finite(dhed + dmed)]; xr <- xs[pmin(nsr0, nsr1) >= 50 & is.finite(dla + dle)]
  rbind(row("levy offset: d log(bill/AV) on d log(AV/parcel), roll | state", feols(dlnom ~ dlav | st, x, cluster = ~leaid), hz),
        row("tracking: d log(AV/parcel) on d hedonic index | state", feols(dlav ~ dhed | st, xs, cluster = ~leaid), hz),
        row("tracking: d log(AV/parcel) on d median log price | state", feols(dlav ~ dmed | st, xs, cluster = ~leaid), hz),
        row("d mean log(AV/price) (sales) on d hedonic index | state", feols(dla ~ dhed | st, xr, cluster = ~leaid), hz),
        row("d mean log(bill/price) (sales) on d hedonic index | state", feols(dle ~ dhed | st, xr, cluster = ~leaid), hz),
        row("d mean log(bill/AV) (sales) on d hedonic index | state", feols(dln ~ dhed | st, xr, cluster = ~leaid), hz),
        row("d log(bill/AV) (roll) on d hedonic index | state", feols(dlnom ~ dhed | st, xs, cluster = ~leaid), hz)) }
ldt <- rbind(ld(2013, 2018), ld(2013, 2019), ld(2018, 2023), ld(2019, 2023), ld(2013, 2023))
fwrite(ldt, file.path(OUT, "a01_levy_tracking_longdiff.csv"))
cat("\nlong differences (district-level, state FE, cluster district):\n"); print(dcast(ldt, model ~ horizon, value.var = "estimate")[, lapply(.SD, function(z) if (is.numeric(z)) round(z, 3) else z)])
print(dcast(ldt, model ~ horizon, value.var = "n"))

## 7. discrete revaluations: county-year change in roll AV per residential parcel ------------------------------------------
cy <- q(sprintf("SELECT fips, y, sum(n) n, sum(av) av FROM read_parquet('%s/roll_tract_*.parquet') WHERE res GROUP BY ALL", K))
setorder(cy, fips, y); cy[, `:=`(dlav = log(av / n) - shift(log(av / n)), dln = log(n) - shift(log(n)), cont = y - shift(y) == 1), by = fips]
cy <- cy[cont == TRUE & abs(dln) < 0.1 & is.finite(dlav)][, st := substr(fips, 1, 2)]
cy[, step := fifelse(abs(dlav) < 0.01, "lt1pct", fifelse(abs(dlav) < 0.05, "1to5pct", fifelse(abs(dlav) < 0.15, "5to15pct", "ge15pct")))]
rv <- rbind(cy[, .(st = "all", step)], cy[, .(st, step)])[, .(n = .N), by = .(st, step)][, share := n / sum(n), by = st]
rv <- merge(dcast(rv, st ~ step, value.var = "share", fill = 0), rv[, .(county_years = sum(n)), by = st], by = "st")
setcolorder(rv, c("st", "county_years", "lt1pct", "1to5pct", "5to15pct", "ge15pct"))
fwrite(rv, file.path(OUT, "a01_revaluation_steps.csv")); cat("\ncounty-year changes in roll AV per parcel:\n"); print(rv[st == "all"])
## 7b. at what level do assessments move? share of a county's tracts that step together in a county-year --------------------
rt <- q(sprintf("SELECT fips, tract, y, n, av FROM read_parquet('%s/roll_tract_*.parquet') WHERE res AND n >= 100 AND av > 0", K))
setorder(rt, tract, y); rt[, `:=`(dlav = log(av / n) - shift(log(av / n)), dln = log(n) - shift(log(n)), cont = y - shift(y) == 1), by = tract]
rt <- rt[cont == TRUE & abs(dln) < 0.1 & is.finite(dlav)]
sync <- rt[, .(tracts = .N, sh_step = mean(abs(dlav) > 0.05), med_step = median(dlav)), by = .(fips, y)][tracts >= 10][, st := substr(fips, 1, 2)]
sync[, kind := fifelse(sh_step < 0.2, "no step", fifelse(sh_step > 0.8, "all tracts step", "some tracts step"))]
su <- rbind(sync[, .(st = "all", county_years = .N, no_step = mean(kind == "no step"), all_step = mean(kind == "all tracts step"), some_step = mean(kind == "some tracts step"))],
            sync[, .(county_years = .N, no_step = mean(kind == "no step"), all_step = mean(kind == "all tracts step"), some_step = mean(kind == "some tracts step")), by = st])
fwrite(su, file.path(OUT, "a01_assessing_unit.csv")); cat("\ncounty-years by how their tracts step (|d log AV/parcel| > 5%): county-wide vs partial revaluation\n"); print(su[st == "all"])
cat("states where partial steps dominate (sub-county assessing units) vs county-wide:\n"); print(su[st != "all" & county_years >= 100][order(-some_step), .(st, county_years, no_step = round(no_step, 2), all_step = round(all_step, 2), some_step = round(some_step, 2))])

cat("\ndone:", format(Sys.time()), "\n")
