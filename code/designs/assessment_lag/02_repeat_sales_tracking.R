# code/designs/assessment_lag/02_repeat_sales_tracking.R
# Parcel-level repeat-sales design: how well do assessed values track prices, how do assessments reset after a sale, and
# how much of a household's change in its effective rate between two sales is assessment rather than the nominal rate?
# Input: data/built/corelogic/sale_roll/sale_wide.parquet (SOM m_sale_roll.sbatch: m_sale_roll.sql joins every arm's-length
# residential sale 2012-2024 to the roll of tax years y-1 .. y+2, m_sale_roll_wide.sql puts the four offsets side by side):
# one row per sale (clip, y, price, state, tract) with av_k, mv_k (assessor's market value where delivered), bill_k, k = -1..2,
# tax area and homestead flag of the sale-year roll.
# Sample: SFR/condo (pic 10, 11), no new construction, no distress sale, price 10k-20m, av > 0 and bill > 0 on the same-year
# roll (ofs 0), AV/price in 0.01-5, eff 0.05-10%, log(AV/price) trimmed at the state-year 1/99 percentiles (as in 01).
# a. post-sale reset: ratios av(y+k)/price and mv(y+k)/price, k = -1..2, by state: median, COD, modal "clean fraction",
#    share of sales within 5% of it (acquisition-value / sales-chasing states reset to the fraction at y+1).
# b. repeat sales: consecutive sample sales of a parcel, t1 - t0 >= 1; pre-sale valuations = roll of the sale year (ofs 0;
#    ofs -1 as robustness). beta = slope of d log AV on d log price: overall, by state, by years between sales, with and
#    without district x (t0, t1) fixed effects; the same for d log(AV/price) (= beta - 1) and for mv.
# c. per-pair decomposition d log(bill/price) = d log(bill/AV) + d log(AV/price): variances and covariance shares, overall,
#    within state x (t0, t1), within district x (t0, t1); var(d log(AV/price)) split into the district x (t0, t1) mean and the rest.
# d. district dispersion of the tracking error (d log AV - d log price): SD by district (>= 50 pairs), vs the district COD of 01.
# e. by-state table of beta and of the within-district shares.
# Outputs (output/designs/assessment_lag/; a02s_* when run on a subsample via SAMPLE_WIDE=path): a02_reset_by_state.csv, a02_reset_by_state_year.csv, a02_tracking_beta.csv,
#   a02_tracking_beta_by_state.csv, a02_decomposition.csv, a02_decomposition_by_state.csv, a02_district_tracking_sd.csv,
#   a02_district_tracking_summary.csv, a02_state_table.csv, a02_beta_by_state.png, a02_reset_profiles.png
source("code/R/paths.R")
suppressPackageStartupMessages({library(data.table); library(DBI); library(fixest); library(ggplot2)}); setFixest_notes(FALSE)
OUT <- out_dir("designs/assessment_lag"); SR <- file.path(DATA, "built/corelogic/sale_roll")
con <- db_mem(); on.exit(dbDisconnect(con, shutdown = TRUE))
dir.create(file.path(DATA, "tmp"), showWarnings = FALSE)
for (s in c("SET threads = 6", "SET memory_limit = '12GB'", sprintf("SET temp_directory = '%s'", file.path(DATA, "tmp")), "SET preserve_insertion_order = false")) dbExecute(con, s)
q <- function(sql) dq(sql, con)
t0 <- Sys.time()

## 1. tract -> school district (both tract vintages), as in 01 --------------------------------------------------------------
xw10 <- q(sprintf("SELECT tract, leaid FROM '%s' WHERE leaid IS NOT NULL", file.path(DATA, "built/geo/iv_tract.parquet")))
rel <- fread(file.path(DATA, "external/tract_rel/tab20_tract20_tract10_natl.txt"), sep = "|", colClasses = "character", encoding = "UTF-8")
rel <- rel[, .(t20 = GEOID_TRACT_20, t10 = GEOID_TRACT_10, a = as.numeric(AREALAND_PART))][is.finite(a)][order(-a)][!duplicated(t20)]
xw20 <- merge(rel[, .(tract = t20, t10)], xw10[, .(t10 = tract, leaid)], by = "t10")[, .(tract, leaid)]
xw <- rbind(xw10, xw20[!tract %in% xw10$tract])
duckdb::duckdb_register(con, "xw", xw)

## 2. one row per sale with the roll values at offsets -1 .. 2 (sale_wide.parquet, SOM m_sale_roll_wide.sql) ------------------
# the wide file already keeps only pic 10/11, no new construction, no distress sale, price 10k-20m (SAMPLE_WIDE overrides the file for tests)
WIDE <- Sys.getenv("SAMPLE_WIDE", file.path(SR, "sale_wide.parquet"))
PFX <- if (nzchar(Sys.getenv("SAMPLE_WIDE"))) "a02s_" else "a02_"   # subsample runs write a02s_* so they are never mistaken for full-data results
o <- function(name) file.path(OUT, paste0(PFX, name))
invisible(dbExecute(con, sprintf("CREATE VIEW w AS SELECT clip, y, m, price, st, fips, tract, av_m1, av_0, av_1, av_2, mv_m1, mv_0, mv_1, mv_2, bill_m1, bill_0, bill_1, bill_2, area_0 area, hs_0 hs
  FROM read_parquet('%s') WHERE pic IN (10, 11) AND price BETWEEN 10000 AND 20000000 AND tract IS NOT NULL", WIDE)))
invisible(dbExecute(con, "CREATE TABLE trim AS SELECT st, y, quantile_cont(ln(av_0 / price), 0.01) lo, quantile_cont(ln(av_0 / price), 0.99) hi
  FROM w WHERE av_0 > 0 AND bill_0 > 0 AND av_0 / price BETWEEN 0.01 AND 5 AND bill_0 / price BETWEEN 0.0005 AND 0.10 GROUP BY ALL"))
invisible(dbExecute(con, "CREATE VIEW s AS SELECT w.*, x.leaid FROM w JOIN trim USING (st, y) LEFT JOIN xw x USING (tract)
  WHERE av_0 > 0 AND bill_0 > 0 AND av_0 / price BETWEEN 0.01 AND 5 AND bill_0 / price BETWEEN 0.0005 AND 0.10 AND ln(av_0 / price) BETWEEN lo AND hi"))
cnt <- q("SELECT y, count(*) n, count(mv_0) n_mv, count(av_1) n_av1, count(av_2) n_av2, count(av_m1) n_avm1, count(leaid) n_leaid FROM s GROUP BY y ORDER BY y"); print(cnt)
cat("sample sales:", format(sum(cnt$n), big.mark = ","), "| with assessor market value:", format(sum(cnt$n_mv), big.mark = ","), "| with district:", format(sum(cnt$n_leaid), big.mark = ","), "\n")

## 3a. post-sale reset by state: ratio to price at each offset --------------------------------------------------------------------
# long form of the ratios (one compact table, ~180m rows on the full data: FLOAT ratios, no trimming yet); the trimming at the
# state x y x ofs 1/99 percentiles and the reset metrics are then computed state by state (every statistic is within state, so
# this is identical to one pass but keeps the exact quantiles in memory: the laptop cannot spill to disk)
# (a UNION ALL of four scans rather than a LATERAL unnest: DuckDB materialises the whole left input of a lateral join)
lb_one <- function(k, av, mv) sprintf("SELECT st, y::SMALLINT y, %d::TINYINT ofs, (%s / price)::FLOAT r, (CASE WHEN %s > 0 AND %s / price BETWEEN 0.01 AND 5 THEN %s / price END)::FLOAT rm,
         (CASE WHEN %s > 0 THEN %s / %s END)::FLOAT frac FROM s WHERE %s > 0 AND %s / price BETWEEN 0.01 AND 5", k, av, mv, mv, mv, mv, av, mv, av, av)
invisible(dbExecute(con, paste("CREATE TABLE lb AS", paste(c(lb_one(-1, "av_m1", "mv_m1"), lb_one(0, "av_0", "mv_0"), lb_one(1, "av_1", "mv_1"), lb_one(2, "av_2", "mv_2")), collapse = " UNION ALL "))))
sts <- q("SELECT DISTINCT st FROM lb ORDER BY st")$st
rs <- lapply(sts, function(S) {
  invisible(dbExecute(con, sprintf("CREATE OR REPLACE TEMP TABLE lr AS
    WITH tr AS (SELECT y, ofs, quantile_cont(ln(r), 0.01) lo, quantile_cont(ln(r), 0.99) hi FROM lb WHERE st = '%s' GROUP BY ALL)
    SELECT st, y, ofs, r::DOUBLE r, rm::DOUBLE rm, frac::DOUBLE frac FROM lb JOIN tr USING (y, ofs) WHERE st = '%s' AND ln(r) BETWEEN lo AND hi", S, S)))
  reset <- q("WITH m AS (SELECT st, ofs, median(r) med_r, median(rm) med_rm, median(frac) med_frac FROM lr GROUP BY ALL),
                   m1 AS (SELECT st, round(med_r, 2) clean_frac FROM m WHERE ofs = 1)
    SELECT lr.st, lr.ofs, count(*) n, any_value(med_r) med_ratio, avg(abs(r - med_r)) / any_value(med_r) * 100 cod,
           quantile_cont(r, 0.1) p10_ratio, quantile_cont(r, 0.9) p90_ratio,
           any_value(clean_frac) clean_frac, avg((abs(r / clean_frac - 1) < 0.05)::INT) sh_within5_clean, avg((abs(r / clean_frac - 1) < 0.02)::INT) sh_within2_clean,
           count(rm) n_mv, any_value(med_rm) med_ratio_mv, avg(abs(rm - med_rm)) / any_value(med_rm) * 100 cod_mv, avg((abs(rm - 1) < 0.05)::INT) sh_mv_within5_price,
           any_value(med_frac) med_av_over_mv
    FROM lr JOIN m USING (st, ofs) JOIN m1 USING (st) GROUP BY lr.st, lr.ofs ORDER BY lr.st, lr.ofs")
  reset_sy <- q("WITH m AS (SELECT st, y, ofs, median(r) med_r, median(rm) med_rm FROM lr GROUP BY ALL)
    SELECT lr.st, lr.y, lr.ofs, count(*) n, any_value(med_r) med_ratio, avg(abs(r - med_r)) / any_value(med_r) * 100 cod,
           count(rm) n_mv, any_value(med_rm) med_ratio_mv, avg(abs(rm - med_rm)) / any_value(med_rm) * 100 cod_mv
    FROM lr JOIN m USING (st, y, ofs) GROUP BY lr.st, lr.y, lr.ofs ORDER BY 1, 2, 3")
  list(reset, reset_sy) })
reset <- rbindlist(lapply(rs, `[[`, 1)); reset_sy <- rbindlist(lapply(rs, `[[`, 2))
invisible(dbExecute(con, "DROP TABLE lr")); invisible(dbExecute(con, "DROP TABLE lb"))
fwrite(reset, o("reset_by_state.csv"))
fwrite(reset_sy, o("reset_by_state_year.csv"))
rw <- dcast(reset, st ~ ofs, value.var = c("med_ratio", "cod", "sh_within5_clean"))
rw <- merge(rw, reset[ofs == 1, .(st, n, clean_frac, med_av_over_mv, med_ratio_mv_1 = med_ratio_mv, cod_mv_1 = cod_mv, sh_mv_within5_price_1 = sh_mv_within5_price)], by = "st")
rw[, cod_drop := `cod_0` - `cod_1`]; setorder(rw, -cod_drop)
cat("\nreset at y+1 (sorted by the fall in COD from the sale-year roll to the next): \n")
print(rw[, .(st, n, clean_frac, av_mv = round(med_av_over_mv, 2), med_m1 = round(`med_ratio_-1`, 2), med_0 = round(med_ratio_0, 2), med_1 = round(med_ratio_1, 2), med_2 = round(med_ratio_2, 2),
             cod_m1 = round(`cod_-1`, 1), cod_0 = round(cod_0, 1), cod_1 = round(cod_1, 1), cod_2 = round(cod_2, 1), sh5_1 = round(sh_within5_clean_1, 2), mv1_near_price = round(sh_mv_within5_price_1, 2))], nrows = 60)

## 3b. repeat-sale pairs ---------------------------------------------------------------------------------------------------------
invisible(dbExecute(con, "CREATE TABLE pr AS
  WITH r AS (SELECT clip, st, leaid, y, price, av_0, av_m1, mv_0, mv_m1, bill_0, bill_m1, hs FROM s
             WHERE clip IN (SELECT clip FROM s GROUP BY clip HAVING count(*) >= 2)),
       o AS (SELECT clip, st, leaid, y, price, av_0, av_m1, mv_0, mv_m1, bill_0, bill_m1, hs,
                    lead(y) OVER w y1, lead(price) OVER w price1, lead(av_0) OVER w av1_0, lead(av_m1) OVER w av1_m1, lead(mv_0) OVER w mv1_0,
                    lead(mv_m1) OVER w mv1_m1, lead(bill_0) OVER w bill1_0, lead(bill_m1) OVER w bill1_m1
             FROM r WINDOW w AS (PARTITION BY clip ORDER BY y))
  SELECT clip, st, leaid, y t0, y1 t1, y1 - y gap, hs,
         ln(price1 / price) dlp, ln(av1_0 / av_0) dlav, ln(av1_0 / av_0) - ln(price1 / price) dla,
         ln(bill1_0 / price1) - ln(bill_0 / price) dle, ln(bill1_0 / av1_0) - ln(bill_0 / av_0) dlnom,
         CASE WHEN av_m1 > 0 AND av1_m1 > 0 THEN ln(av1_m1 / av_m1) END dlav_m1,
         CASE WHEN mv_0 > 0 AND mv1_0 > 0 THEN ln(mv1_0 / mv_0) END dlmv,
         CASE WHEN mv_m1 > 0 AND mv1_m1 > 0 THEN ln(mv1_m1 / mv_m1) END dlmv_m1,
         CASE WHEN bill_m1 > 0 AND bill1_m1 > 0 AND av_m1 > 0 AND av1_m1 > 0 THEN ln(bill1_m1 / price1) - ln(bill_m1 / price) END dle_m1
  FROM o WHERE y1 IS NOT NULL"))
pairs <- q("SELECT clip, st, leaid, t0, t1, gap, dlp, dlav, dla, dle, dlnom, dlav_m1, dlmv, dlmv_m1, dle_m1, hs FROM pr"); invisible(dbExecute(con, "DROP TABLE pr"))
pairs[, gapb := cut(gap, c(0, 2, 5, 99), labels = c("1-2", "3-5", "6+"))]
pairs[, `:=`(dlnom_m1 = dle_m1 - (dlav_m1 - dlp), dla_m1 = dlav_m1 - dlp, dlm = dlmv - dlp, st_tt = paste(st, t0, t1), d_tt = paste(leaid, t0, t1))]
cat("\npairs:", format(nrow(pairs), big.mark = ","), "| with district:", format(sum(!is.na(pairs$leaid)), big.mark = ","), "| with mv:", format(sum(is.finite(pairs$dlmv)), big.mark = ","), "\n")
print(pairs[, .(n = .N, sd_dlp = sd(dlp), sd_dlav = sd(dlav), sd_dla = sd(dla), sd_dle = sd(dle)), by = gapb][order(gapb)])

## 4. tracking elasticity beta ---------------------------------------------------------------------------------------------------
row <- function(nm, m, dep, fe, smp) { ct <- as.data.table(coeftable(m), keep.rownames = "term")[term == "dlp"]
  data.table(sample = smp, dep = dep, fe = fe, model = nm, beta = ct$Estimate, se = ct$`Std. Error`, n = nobs(m), r2 = as.numeric(r2(m, if (fe == "none") "r2" else "wr2"))) }
fit <- function(d, dep, smp) { d <- d[is.finite(get(dep)) & is.finite(dlp)]
  f0 <- as.formula(paste(dep, "~ dlp")); f1 <- as.formula(paste(dep, "~ dlp | st_tt")); f2 <- as.formula(paste(dep, "~ dlp | d_tt"))
  dd <- d[!is.na(leaid)]
  rbind(row("all", feols(f0, d, cluster = ~leaid), dep, "none", smp),
        row("all", feols(f1, d, cluster = ~leaid), dep, "state x t0 x t1", smp),
        row("all", feols(f2, dd, cluster = ~leaid), dep, "district x t0 x t1", smp),
        rbindlist(lapply(levels(d$gapb), function(g) rbind(row(paste("gap", g), feols(f0, d[gapb == g], cluster = ~leaid), dep, "none", smp),
                                                           row(paste("gap", g), feols(f2, dd[gapb == g], cluster = ~leaid), dep, "district x t0 x t1", smp))))) }
beta <- rbind(fit(pairs, "dlav", "all pairs, roll of the sale year (ofs 0)"), fit(pairs, "dla", "all pairs, roll of the sale year (ofs 0)"),
              fit(pairs, "dlav_m1", "all pairs, roll of the year before the sale (ofs -1)"),
              fit(pairs[is.finite(dlmv)], "dlmv", "pairs with assessor market value (ofs 0)"), fit(pairs[is.finite(dlmv)], "dlav", "pairs with assessor market value (ofs 0)"),
              fit(pairs[is.finite(dlmv_m1)], "dlmv_m1", "pairs with assessor market value (ofs -1)"))
fwrite(beta, o("tracking_beta.csv"))
cat("\ntracking elasticity (d log AV on d log price):\n"); print(beta[dep %in% c("dlav", "dlav_m1", "dlmv"), .(sample, dep, fe, model, beta = round(beta, 3), se = round(se, 3), n, r2 = round(r2, 3))], nrows = 80)
# by state: beta without FE and with district x t0 x t1 FE (year-pair FE only where no district), plus the mv version
sl <- function(f, d, min_n = 200) if (nrow(d) >= min_n) coef(feols(f, d))[["dlp"]] else NA_real_   # slope on dlp, NA when the cell is too small
bst <- pairs[, { d <- .SD[is.finite(dlav)]; dd <- d[!is.na(leaid)]
  m0 <- feols(dlav ~ dlp, d); m1 <- if (nrow(dd) >= 200) feols(dlav ~ dlp | d_tt, dd)
  dm <- d[is.finite(dlmv)]; ddm <- dm[!is.na(leaid)]
  data.table(n = nrow(d), beta = coef(m0)[["dlp"]], se = se(m0)[["dlp"]], r2 = r2(m0, "r2"), beta_within_district = if (is.null(m1)) NA_real_ else coef(m1)[["dlp"]], se_within_district = if (is.null(m1)) NA_real_ else se(m1)[["dlp"]], n_within = nrow(dd),
             beta_ofs_m1 = sl(dlav_m1 ~ dlp, d[is.finite(dlav_m1)]), beta_gap12 = sl(dlav ~ dlp, d[gapb == "1-2"]), beta_gap35 = sl(dlav ~ dlp, d[gapb == "3-5"]), beta_gap6 = sl(dlav ~ dlp, d[gapb == "6+"]),
             n_mv = nrow(dm), beta_mv = sl(dlmv ~ dlp, dm, 1000), beta_mv_within_district = sl(dlmv ~ dlp | d_tt, ddm, 1000)) }, by = st][order(beta)]
fwrite(bst, o("tracking_beta_by_state.csv"))
cat("\nbeta by state (no FE | district x t0 x t1 FE | ofs -1 | mv):\n"); print(bst[, .(st, n, beta = round(beta, 2), se = round(se, 3), r2 = round(r2, 2), within = round(beta_within_district, 2), ofs_m1 = round(beta_ofs_m1, 2), g12 = round(beta_gap12, 2), g35 = round(beta_gap35, 2), g6 = round(beta_gap6, 2), mv = round(beta_mv, 2), mv_within = round(beta_mv_within_district, 2))], nrows = 60)

## 5. decomposition of the change in the effective rate between the two sales -----------------------------------------------------
dm <- function(d, cols, by) { d <- copy(d); if (!is.null(by)) d[, (cols) := lapply(.SD, function(z) z - mean(z)), .SDcols = cols, by = by]; d }
decomp <- function(d, lab) {
  d <- d[is.finite(dle) & is.finite(dlnom) & is.finite(dla)]
  one <- function(x, scope) data.table(sample = lab, scope = scope, pairs = nrow(x), var_dle = var(x$dle), var_dlnom = var(x$dlnom), var_dla = var(x$dla), var_dlp = var(x$dlp),
                                        cov_share_dlnom = cov(x$dle, x$dlnom) / var(x$dle), cov_share_dla = cov(x$dle, x$dla) / var(x$dle), r2_dle_on_dla = cor(x$dle, x$dla)^2,
                                        corr_dlnom_dla = cor(x$dlnom, x$dla), slope_dle_on_dlp = cov(x$dle, x$dlp) / var(x$dlp), slope_dla_on_dlp = cov(x$dla, x$dlp) / var(x$dlp))
  dd <- d[!is.na(leaid)]
  r <- rbind(one(d, "overall"), one(dm(d, c("dle", "dlnom", "dla", "dlp"), "st_tt"), "within state x t0 x t1"), one(dm(dd, c("dle", "dlnom", "dla", "dlp"), "d_tt"), "within district x t0 x t1"))
  # split of var(dla): district x (t0, t1) means vs idiosyncratic, among pairs with a district
  g <- dd[, .(n = .N, m_dla = mean(dla), m_dle = mean(dle), m_dlnom = mean(dlnom)), by = d_tt]
  # within shares: SSW / N (plug-in) and SSW / (N - G) (degrees-of-freedom corrected: with G district x (t0, t1) cells of few pairs each
  # the plug-in within variance is biased down by about G / N; on a 1/50 subsample that bias is large)
  r[, `:=`(var_dla_between_district_tt = NA_real_, var_dla_within_district_tt = NA_real_, share_dla_within_district_tt = NA_real_, var_dle_within_district_tt = NA_real_, share_dle_within_district_tt = NA_real_,
           cells = NA_integer_, share_dla_within_district_tt_dfc = NA_real_, share_dle_within_district_tt_dfc = NA_real_, sd_dle_within_district_tt_dfc = NA_real_)]
  G <- uniqueN(dd$d_tt); ssw_la <- dd[, sum((dla - mean(dla))^2), by = d_tt][, sum(V1)]; ssw_le <- dd[, sum((dle - mean(dle))^2), by = d_tt][, sum(V1)]
  r[scope == "overall", `:=`(var_dla_between_district_tt = g[, sum(n * (m_dla - mean(dd$dla))^2) / sum(n)], var_dla_within_district_tt = ssw_la / nrow(dd), var_dle_within_district_tt = ssw_le / nrow(dd), cells = G)]
  r[scope == "overall", `:=`(share_dla_within_district_tt = var_dla_within_district_tt / var(dd$dla), share_dle_within_district_tt = var_dle_within_district_tt / var(dd$dle),
                             share_dla_within_district_tt_dfc = ssw_la / (nrow(dd) - G) / var(dd$dla), share_dle_within_district_tt_dfc = ssw_le / (nrow(dd) - G) / var(dd$dle), sd_dle_within_district_tt_dfc = sqrt(ssw_le / (nrow(dd) - G)))]
  r }
dec <- rbind(decomp(pairs, "all pairs"), decomp(pairs[is.finite(dlmv)], "pairs with assessor market value"), decomp(pairs[gapb == "1-2"], "gap 1-2"), decomp(pairs[gapb == "3-5"], "gap 3-5"), decomp(pairs[gapb == "6+"], "gap 6+"))
# the mv split within the mv states: dla = log(AV/mv) change + log(mv/price) change
pm <- pairs[is.finite(dlmv) & is.finite(dle)][, `:=`(dlcap = dlav - dlmv)]
mvdec <- rbindlist(lapply(list(list(NULL, "overall"), list("st_tt", "within state x t0 x t1"), list("d_tt", "within district x t0 x t1")), function(z) {
  x <- if (is.null(z[[1]])) pm else dm(pm[!is.na(leaid)], c("dle", "dlm", "dlcap", "dlnom"), z[[1]])
  data.table(sample = "pairs with assessor market value", scope = z[[2]], pairs = nrow(x), cov_share_dlm = cov(x$dle, x$dlm) / var(x$dle), cov_share_dlcap = cov(x$dle, x$dlcap) / var(x$dle), cov_share_dlnom = cov(x$dle, x$dlnom) / var(x$dle), var_dlm = var(x$dlm), var_dlcap = var(x$dlcap)) }))
fwrite(rbind(dec, mvdec, fill = TRUE), o("decomposition.csv"))
cat("\ndecomposition of d log(bill/price) between the two sales:\n")
print(dec[, .(sample, scope, pairs, sd_dle = round(sqrt(var_dle), 3), sd_dlnom = round(sqrt(var_dlnom), 3), sd_dla = round(sqrt(var_dla), 3), cov_share_dlnom = round(cov_share_dlnom, 2), cov_share_dla = round(cov_share_dla, 2), r2_on_dla = round(r2_dle_on_dla, 2), corr_nom_la = round(corr_dlnom_dla, 2), sh_dla_within_d = round(share_dla_within_district_tt, 2), sh_dle_within_d = round(share_dle_within_district_tt, 2), cells, sh_dla_w_dfc = round(share_dla_within_district_tt_dfc, 2), sh_dle_w_dfc = round(share_dle_within_district_tt_dfc, 2), sd_dle_w_dfc = round(sd_dle_within_district_tt_dfc, 3))])
print(mvdec[, .(scope, pairs, cov_share_dlm = round(cov_share_dlm, 2), cov_share_dlcap = round(cov_share_dlcap, 2), cov_share_dlnom = round(cov_share_dlnom, 2))])
# by state
decs <- pairs[is.finite(dle) & is.finite(dlnom) & is.finite(dla), { d <- .SD; dd <- d[!is.na(leaid)]; w <- dm(dd, c("dle", "dlnom", "dla", "dlp"), "d_tt")
  data.table(pairs = nrow(d), sd_dle = sd(d$dle), sd_dla = sd(d$dla), sd_dlnom = sd(d$dlnom), cov_share_dla = cov(d$dle, d$dla) / var(d$dle), cov_share_dlnom = cov(d$dle, d$dlnom) / var(d$dle), corr_dlnom_dla = cor(d$dlnom, d$dla),
             pairs_within = nrow(w), sd_dle_within = sd(w$dle), cov_share_dla_within = cov(w$dle, w$dla) / var(w$dle), cov_share_dlnom_within = cov(w$dle, w$dlnom) / var(w$dle), corr_dlnom_dla_within = cor(w$dlnom, w$dla),
             share_dla_within_district_tt = sum(w$dla^2) / sum((dd$dla - mean(dd$dla))^2), share_dle_within_district_tt = sum(w$dle^2) / sum((dd$dle - mean(dd$dle))^2),
             cells = uniqueN(w$d_tt), share_dla_within_district_tt_dfc = sum(w$dla^2) / (nrow(w) - uniqueN(w$d_tt)) / var(dd$dla), share_dle_within_district_tt_dfc = sum(w$dle^2) / (nrow(w) - uniqueN(w$d_tt)) / var(dd$dle)) }, by = st][order(st)]
fwrite(decs, o("decomposition_by_state.csv"))

## 6. district dispersion of the tracking error ------------------------------------------------------------------------------------
dd <- pairs[!is.na(leaid) & is.finite(dla)]
dd[, dla_w := dla - mean(dla), by = d_tt]   # residual after district x (t0, t1) means: idiosyncratic tracking error
dist <- dd[, .(pairs = .N, sd_track = sd(dla), sd_track_within_tt = sd(dla_w), mean_dla = mean(dla), sd_dle = sd(dle), beta = if (.N >= 50) coef(lm(dlav ~ dlp))[[2]] else NA_real_), by = .(st, leaid)][pairs >= 50]
dy <- q(sprintf("SELECT leaid, y, n, cod, sd_la, prb_slope FROM '%s'", file.path(OUT, "a01_district_year.parquet")))
dist <- merge(dist, dy[y == 2019 & n >= 30, .(leaid, cod_2019 = cod, sd_la_2019 = sd_la)], by = "leaid", all.x = TRUE)
dist <- merge(dist, dy[n >= 30, .(cod_pooled = weighted.mean(cod, n), sd_la_pooled = weighted.mean(sd_la, n), prb_slope_pooled = weighted.mean(prb_slope, n)), by = leaid], by = "leaid", all.x = TRUE)
fwrite(dist, o("district_tracking_sd.csv"))
ds <- rbind(dist[, .(stat = "sd_track", districts = .N, p10 = quantile(sd_track, .1), p25 = quantile(sd_track, .25), p50 = median(sd_track), p75 = quantile(sd_track, .75), p90 = quantile(sd_track, .9), corr_cod_2019 = cor(sd_track, cod_2019, use = "complete.obs"), corr_cod_pooled = cor(sd_track, cod_pooled, use = "complete.obs"), corr_sd_la_pooled = cor(sd_track, sd_la_pooled, use = "complete.obs"))],
            dist[, .(stat = "sd_track_within_tt", districts = .N, p10 = quantile(sd_track_within_tt, .1), p25 = quantile(sd_track_within_tt, .25), p50 = median(sd_track_within_tt), p75 = quantile(sd_track_within_tt, .75), p90 = quantile(sd_track_within_tt, .9), corr_cod_2019 = cor(sd_track_within_tt, cod_2019, use = "complete.obs"), corr_cod_pooled = cor(sd_track_within_tt, cod_pooled, use = "complete.obs"), corr_sd_la_pooled = cor(sd_track_within_tt, sd_la_pooled, use = "complete.obs"))],
            dist[, .(stat = "beta (district slope)", districts = sum(is.finite(beta)), p10 = quantile(beta, .1, na.rm = TRUE), p25 = quantile(beta, .25, na.rm = TRUE), p50 = median(beta, na.rm = TRUE), p75 = quantile(beta, .75, na.rm = TRUE), p90 = quantile(beta, .9, na.rm = TRUE), corr_cod_2019 = cor(beta, cod_2019, use = "complete.obs"), corr_cod_pooled = cor(beta, cod_pooled, use = "complete.obs"), corr_sd_la_pooled = cor(beta, sd_la_pooled, use = "complete.obs"))])
fwrite(ds, o("district_tracking_summary.csv")); cat("\ndistrict dispersion of the tracking error (districts with >= 50 pairs):\n"); print(ds[, lapply(.SD, function(z) if (is.numeric(z)) round(z, 3) else z)])
cat("state medians of the district SD of the tracking error:\n"); print(dist[, .(districts = .N, sd_track_med = round(median(sd_track), 3), sd_within_med = round(median(sd_track_within_tt), 3), cod_med = round(median(cod_pooled, na.rm = TRUE), 1)), by = st][order(-sd_track_med)], nrows = 60)

## 7. by-state summary table and figures -------------------------------------------------------------------------------------------
st_tab <- merge(bst[, .(st, pairs = n, beta, beta_within_district, beta_ofs_m1, beta_mv)], decs[, .(st, sd_dle, cov_share_dla, cov_share_dla_within, share_dla_within_district_tt, share_dla_within_district_tt_dfc, share_dle_within_district_tt)], by = "st")
st_tab <- merge(st_tab, rw[, .(st, clean_frac, med_ratio_1, cod_0, cod_1, sh_within5_clean_1)], by = "st", all.x = TRUE)
st_tab <- merge(st_tab, dist[, .(district_sd_track_med = median(sd_track), districts = .N), by = st], by = "st", all.x = TRUE)
levy <- fread(file.path(OUT, "a01_levy_tracking.csv"), colClasses = list(character = "model"))[grepl("levy offset by state", model), .(stfips = sub(".*: ", "", model), levy_offset = estimate)]
fm <- q("SELECT stfips, st FROM (SELECT substr(fips, 1, 2) stfips, st, count(*) n FROM s GROUP BY 1, 2) QUALIFY row_number() OVER (PARTITION BY stfips ORDER BY n DESC) = 1")
st_tab <- merge(st_tab, merge(levy, fm, by = "stfips")[, .(st, levy_offset)], by = "st", all.x = TRUE)[order(beta)]
fwrite(st_tab, o("state_table.csv"))
cat("\nby state: beta, within-district beta, covariance share of the ratio in d log eff (all / within district), levy offset (01):\n")
print(st_tab[, .(st, pairs, beta = round(beta, 2), within = round(beta_within_district, 2), mv = round(beta_mv, 2), sd_dle = round(sd_dle, 2), cs_la = round(cov_share_dla, 2), cs_la_w = round(cov_share_dla_within, 2), sh_la_w = round(share_dla_within_district_tt, 2), sh_la_w_dfc = round(share_dla_within_district_tt_dfc, 2), frac1 = clean_frac, cod1 = round(cod_1, 1), levy = round(levy_offset, 2))], nrows = 60)
pl <- melt(st_tab[pairs >= 20000, .(st, `no FE` = beta, `district x t0 x t1 FE` = beta_within_district)], id.vars = "st", variable.name = "spec", value.name = "beta")
pl[, st := factor(st, st_tab[pairs >= 20000][order(beta), st])]
g <- ggplot(pl, aes(beta, st, colour = spec)) + geom_vline(xintercept = 1, linetype = 2, colour = "grey50") + geom_point(size = 1.8) + theme_ptax(9) + scale_colour_manual(values = c("#b2182b", "#2166ac")) +
  labs(x = "slope of d log AV on d log price between consecutive sales", y = NULL, colour = NULL, title = "How closely assessed values track prices, by state", subtitle = "repeat sales 2012-2024, roll of the sale year; states with >= 20k pairs")
ggsave(o("beta_by_state.png"), g, width = 6.5, height = 8, dpi = 150)
sel <- c("CA", "FL", "GA", "TX", "MI", "NJ", "PA", "NY")
pr2 <- reset[st %in% sel, .(st, ofs, med_ratio, cod)]; pr2 <- merge(pr2, pr2[ofs == -1, .(st, base = med_ratio)], by = "st")[, rel := med_ratio / base]
pr2 <- melt(pr2[, .(st, ofs, `median ratio, relative to y-1` = rel, `COD` = cod)], id.vars = c("st", "ofs"))
g2 <- ggplot(pr2, aes(ofs, value, colour = st)) + geom_line() + geom_point(size = 1) + facet_wrap(~variable, scales = "free_y") + theme_ptax(9) + scale_colour_brewer(palette = "Dark2") +
  labs(x = "roll year minus sale year", y = NULL, colour = NULL, title = "Assessment reset after a sale", subtitle = "median AV/price (relative to the roll before the sale) and COD, by roll offset; selected states") + guides(colour = guide_legend(nrow = 1))
ggsave(o("reset_profiles.png"), g2, width = 8, height = 4.5, dpi = 150)
cat("\ndone:", format(Sys.time()), "| elapsed", round(as.numeric(difftime(Sys.time(), t0, units = "mins")), 1), "min\n")
