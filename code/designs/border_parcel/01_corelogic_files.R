# code/designs/border_parcel/01_corelogic_files.R
# The CoreLogic pull (build/corelogic/som/m_border_parcels.sbatch: border_parcels.parquet, border_events.parquet, copied to
# data/built/corelogic/border_units[_<suffix>]/pull/) -> the §9 files units_corelogic.parquet and events_corelogic.parquet.
# Usage: Rscript code/designs/border_parcel/01_corelogic_files.R [corelogic | corelogic_1pct]
# Units: uid = clip; lat, lon (roll nearest 2016), st, fips, tract, cell, ptype (pic 10 SFR / 11 condo; "type" is reserved in DuckDB), sqft (living area),
#   lot (sq ft; acres x 43,560 where only acres are delivered), year_built, beds, baths, first_year (first roll year 2011+);
#   ind_sale_YYYY = 1 if an arm's-length residential sale in YYYY (deed A, not interfamily, price > 10k), ind_turnover_YYYY = 1 if
#   any owner-transfer deed; both 0 otherwise and NA for years before the parcel's first roll appearance (first_year > 2011).
# Events (one row per parcel-year with an arm's-length sale; outcomes NA where the row fails the filters, design note §2):
#   price filters for all event outcomes: 10k-20m, no new-construction and no distress (REO / foreclosure / short-sale) flag.
#   eff_rate = bill_{t-1} / p_t in percent, kept in 0.05-10% and inside the state-year 1/99 percentiles of log e; eff_rate_t the
#   same with bill_t; ratio = av_{t-1} / p_t (0.01-5, state-year 1/99 of the log), ratio_mv the same with the assessor's market
#   value; nominal = the cell's median-regression slope in the sale year t (homestead group of the parcel's roll row at t; the
#   pooled cell fit when the group fit fails the rule but the pooled one passes), in percent, NA unless nominal_ok (n_fit >= 30 and
#   q02 >= 0.8); the threshold grid {70, 80, 90%} within {2, 3, 5%} is reported in p01_<src>_nominal_rule_grid.csv; nominal_lag the same at t-1
#   (cell and group of the t-1 roll); exempt_resid = log(bill_{t-1} / (a + nu av_{t-1})) with the t-1 fit (NA unless that fit is ok);
#   log_bill, log_av of t-1; log_price; log_eff, log_nominal, log_ratio the logs of the trimmed eff_rate, nominal, ratio.
# Outputs: units_corelogic.parquet, events_corelogic.parquet in src_dir; output/designs/border_parcel/p01_<src>_coverage.csv.
source("code/R/paths.R"); source("code/designs/border_parcel/bp_common.R")
suppressPackageStartupMessages({library(data.table); library(DBI)})
SRC <- commandArgs(TRUE)[1]; if (is.na(SRC)) SRC <- "corelogic"; OUT <- out_dir("designs/border_parcel")
PULL <- file.path(src_dir(SRC), "pull"); con <- db_lap(); on.exit(dbDisconnect(con, shutdown = TRUE)); q <- function(s) dq(s, con); x <- function(s) invisible(dbExecute(con, s))
t0 <- Sys.time()
# units
yrs <- YEARS; has_deeds <- q(sprintf("SELECT count(ind_turnover_%d) n FROM '%s/border_parcels.parquet'", REF, PULL))$n > 0   # the laptop tail without deeds.parquet leaves turnover NULL
# roll presence: the indicators are defined only on a balanced panel of parcels on the roll in every tax year IND0..2024 (county-year
# delivery gaps and late first appearances otherwise make the 0/1 indicators and their within-parcel changes vs 2017 differ in
# composition by side and year); before IND0 they are NA
IND0 <- 2014; NBAL <- 2024 - IND0 + 1
x(sprintf("CREATE TABLE pres AS SELECT clip, count(DISTINCT y) FILTER (WHERE y BETWEEN %d AND 2024) n_bal FROM read_parquet('%s/roll_*.parquet') GROUP BY clip", IND0, PULL))
indc <- paste(c(sprintf("CASE WHEN %d >= %d AND n_bal = %d THEN coalesce(ind_sale_%d, 0) END ind_sale_%d", yrs, IND0, NBAL, yrs, yrs),
                if (has_deeds) sprintf("CASE WHEN %d >= %d AND n_bal = %d THEN coalesce(ind_turnover_%d, 0) END ind_turnover_%d", yrs, IND0, NBAL, yrs, yrs) else sprintf("NULL::TINYINT ind_turnover_%d", yrs)), collapse = ", ")
x(sprintf("COPY (SELECT clip::VARCHAR uid, lat, lon, st, fips, tract, cell, pic::INT ptype, living sqft, coalesce(nullif(lot_sqft, 0), acres * 43560) lot, nullif(year_built, 0) year_built,
                  nullif(beds, 0) beds, nullif(baths, 0) baths, first_year, y_coord, coalesce(n_bal, 0) = %d balanced, %s
           FROM '%s/border_parcels.parquet' LEFT JOIN pres USING (clip) WHERE pic IN (10, 11) AND lat IS NOT NULL AND lon IS NOT NULL) TO '%s' (FORMAT parquet, COMPRESSION zstd)", NBAL, indc, PULL, units_file(SRC)))
ic <- q(sprintf("SELECT %s FROM '%s'", paste(c(sprintf("avg(ind_sale_%d) sale_%d, avg(ind_turnover_%d) turn_%d, count(ind_sale_%d) n_%d", yrs, yrs, yrs, yrs, yrs, yrs)), collapse = ", "), units_file(SRC)))
ic <- data.table(year = yrs, n_nonNA = unlist(ic[, paste0("n_", yrs), with = FALSE]), sale_rate = unlist(ic[, paste0("sale_", yrs), with = FALSE]), turnover_rate = unlist(ic[, paste0("turn_", yrs), with = FALSE]))
fwrite(cbind(source = SRC, ic), file.path(OUT, sprintf("p01_%s_indicator_coverage.csv", SRC))); cat("indicator coverage (balanced panel, roll in every year 2014-2024):\n"); print(ic)
nu <- q(sprintf("SELECT count(*) n, avg((sqft > 0)::INT) sh_sqft, avg((year_built > 0)::INT) sh_yb, avg((beds > 0)::INT) sh_beds, avg((first_year > 2011)::INT) sh_late_first, avg(balanced::INT) sh_balanced, avg(ind_sale_2017) sale_2017, avg(ind_turnover_2017) turn_2017, avg((ptype = 11)::INT) sh_condo FROM '%s'", units_file(SRC)))
cat(sprintf("[%.1f min] units: ", as.numeric(difftime(Sys.time(), t0, units = "mins")))); print(nu)
# events
x(sprintf("CREATE TABLE e0 AS
  SELECT clip::VARCHAR uid, y AS \"year\", price, newcon, distress, st, fips, cell_0, cell_m1, bill_m1, bill_0, av_m1, av_0, mv_m1, hs_m1, hs_0,
         CASE WHEN nominal_n >= 30 AND nominal_q02 >= 0.8 THEN nominal_a WHEN nominal_pool_n >= 30 AND nominal_pool_q02 >= 0.8 THEN nominal_pool_a ELSE coalesce(nominal_a, nominal_pool_a) END nom_a,
         NOT coalesce(newcon, false) AND NOT coalesce(distress, false) AND price BETWEEN 10000 AND 20000000 okp,
         CASE WHEN nominal_n >= 30 AND nominal_q02 >= 0.8 THEN nominal WHEN nominal_pool_n >= 30 AND nominal_pool_q02 >= 0.8 THEN nominal_pool ELSE coalesce(nominal, nominal_pool) END nom_raw,
         CASE WHEN nominal_n >= 30 AND nominal_q02 >= 0.8 THEN nominal_n WHEN nominal_pool_n >= 30 AND nominal_pool_q02 >= 0.8 THEN nominal_pool_n ELSE coalesce(nominal_n, nominal_pool_n) END nom_n,
         CASE WHEN nominal_n >= 30 AND nominal_q02 >= 0.8 THEN nominal_q02 WHEN nominal_pool_n >= 30 AND nominal_pool_q02 >= 0.8 THEN nominal_pool_q02 ELSE coalesce(nominal_q02, nominal_pool_q02) END nom_q02,
         CASE WHEN nominal_lag_n >= 30 AND nominal_lag_q02 >= 0.8 THEN nominal_lag WHEN nominal_lag_pool_n >= 30 AND nominal_lag_pool_q02 >= 0.8 THEN nominal_lag_pool ELSE coalesce(nominal_lag, nominal_lag_pool) END noml_raw,
         CASE WHEN nominal_lag_n >= 30 AND nominal_lag_q02 >= 0.8 THEN nominal_lag_a WHEN nominal_lag_pool_n >= 30 AND nominal_lag_pool_q02 >= 0.8 THEN nominal_lag_pool_a ELSE coalesce(nominal_lag_a, nominal_lag_pool_a) END noml_a,
         CASE WHEN nominal_lag_n >= 30 AND nominal_lag_q02 >= 0.8 THEN nominal_lag_n WHEN nominal_lag_pool_n >= 30 AND nominal_lag_pool_q02 >= 0.8 THEN nominal_lag_pool_n ELSE coalesce(nominal_lag_n, nominal_lag_pool_n) END noml_n,
         CASE WHEN nominal_lag_n >= 30 AND nominal_lag_q02 >= 0.8 THEN nominal_lag_q02 WHEN nominal_lag_pool_n >= 30 AND nominal_lag_pool_q02 >= 0.8 THEN nominal_lag_pool_q02 ELSE coalesce(nominal_lag_q02, nominal_lag_pool_q02) END noml_q02,
         nominal_n g_n, nominal_q02 g_q02, nominal_q03 g_q03, nominal_q05 g_q05, nominal_pool_n p_n, nominal_pool_q02 p_q02, nominal_pool_q03 p_q03, nominal_pool_q05 p_q05
  FROM '%s/border_events.parquet' e JOIN (SELECT clip, st, fips FROM '%s/border_parcels.parquet' WHERE pic IN (10, 11)) p USING (clip)", PULL, PULL))
# assessment fraction f_j = AV / market value per tax-area cell x roll year (county x year fallback): median AV / assessor market value over
# the roll's border parcels where mv is delivered (>= 30 parcels); where mv is not delivered (CA CT DE ME MA NH RI VT ...) the median AV / price
# of the arm's-length sales of that roll year (AV of the sale-year roll; >= 30 sales). nominal_mv = the cell's fitted bill at the parcel's AV
# divided by the implied market value AV / f_j, i.e. f_j (a + slope AV) / AV = f_j slope + f_j a / AV (net of the intercept / exemption term), in %
x(sprintf("CREATE TABLE fmv AS SELECT cell, y, median(av / mv) f, count(*) n FROM read_parquet('%s/roll_*.parquet') WHERE pic IN (10, 11) AND av > 0 AND mv > 0 AND av / mv BETWEEN 0.005 AND 1.5 GROUP BY ALL HAVING count(*) >= 30", PULL))
x("CREATE TABLE fmvc AS SELECT left(cell, 5) fips, y, median(f) f FROM fmv GROUP BY ALL")
x("CREATE TABLE fsl AS SELECT cell_0 cell, \"year\" y, median(av_0 / price) f, count(*) n FROM e0 WHERE okp AND av_0 > 0 AND av_0 / price BETWEEN 0.005 AND 1.5 GROUP BY ALL HAVING count(*) >= 30")
x("CREATE TABLE fslc AS SELECT fips, \"year\" y, median(av_0 / price) f FROM e0 WHERE okp AND av_0 > 0 AND av_0 / price BETWEEN 0.005 AND 1.5 GROUP BY ALL HAVING count(*) >= 30")
x("CREATE TABLE e0f AS SELECT e0.*,
    coalesce(a.f, b.f, c.f, d.f) f_0, CASE WHEN a.f IS NOT NULL THEN 'cell_mv' WHEN b.f IS NOT NULL THEN 'county_mv' WHEN c.f IS NOT NULL THEN 'cell_sales' WHEN d.f IS NOT NULL THEN 'county_sales' END f_src,
    coalesce(a1.f, b1.f, c1.f, d1.f) f_m1
  FROM e0 LEFT JOIN fmv a ON a.cell = e0.cell_0 AND a.y = e0.\"year\" LEFT JOIN fmvc b ON b.fips = e0.fips AND b.y = e0.\"year\"
          LEFT JOIN fsl c ON c.cell = e0.cell_0 AND c.y = e0.\"year\" LEFT JOIN fslc d ON d.fips = e0.fips AND d.y = e0.\"year\"
          LEFT JOIN fmv a1 ON a1.cell = e0.cell_m1 AND a1.y = e0.\"year\" - 1 LEFT JOIN fmvc b1 ON b1.fips = e0.fips AND b1.y = e0.\"year\" - 1
          LEFT JOIN fsl c1 ON c1.cell = e0.cell_m1 AND c1.y = e0.\"year\" - 1 LEFT JOIN fslc d1 ON d1.fips = e0.fips AND d1.y = e0.\"year\" - 1")
x("DROP TABLE e0"); x("ALTER TABLE e0f RENAME TO e0")
x("CREATE TABLE e1 AS
  SELECT *, CASE WHEN okp AND bill_m1 > 0 AND bill_m1 / price * 100 BETWEEN 0.05 AND 10 THEN bill_m1 / price * 100 END e_raw,
            CASE WHEN okp AND bill_0 > 0 AND bill_0 / price * 100 BETWEEN 0.05 AND 10 THEN bill_0 / price * 100 END et_raw,
            CASE WHEN okp AND av_m1 > 0 AND av_m1 / price BETWEEN 0.01 AND 5 THEN av_m1 / price END r_raw,
            CASE WHEN okp AND mv_m1 > 0 AND mv_m1 / price BETWEEN 0.01 AND 5 THEN mv_m1 / price END rm_raw,
            CASE WHEN nom_n >= 30 AND nom_q02 >= 0.8 AND av_0 > 0 AND f_0 > 0 THEN 100 * f_0 * (nom_a + nom_raw * av_0) / av_0 END nmv_raw,
            CASE WHEN noml_n >= 30 AND noml_q02 >= 0.8 AND av_m1 > 0 AND f_m1 > 0 THEN 100 * f_m1 * (noml_a + noml_raw * av_m1) / av_m1 END nmvl_raw
  FROM e0")
x("CREATE TABLE tr AS SELECT st, \"year\", quantile_cont(ln(e_raw), 0.01) e_lo, quantile_cont(ln(e_raw), 0.99) e_hi, quantile_cont(ln(et_raw), 0.01) et_lo, quantile_cont(ln(et_raw), 0.99) et_hi,
  quantile_cont(ln(r_raw), 0.01) r_lo, quantile_cont(ln(r_raw), 0.99) r_hi, quantile_cont(ln(rm_raw), 0.01) rm_lo, quantile_cont(ln(rm_raw), 0.99) rm_hi,
  quantile_cont(nmv_raw, 0.01) n_lo, quantile_cont(nmv_raw, 0.99) n_hi, quantile_cont(nmvl_raw, 0.01) nl_lo, quantile_cont(nmvl_raw, 0.99) nl_hi FROM e1 GROUP BY ALL")
x(sprintf("COPY (SELECT uid, \"year\", price, okp,
    CASE WHEN ln(e_raw) BETWEEN e_lo AND e_hi THEN e_raw END eff_rate, CASE WHEN ln(et_raw) BETWEEN et_lo AND et_hi THEN et_raw END eff_rate_t,
    CASE WHEN ln(r_raw) BETWEEN r_lo AND r_hi THEN r_raw END ratio, CASE WHEN ln(rm_raw) BETWEEN rm_lo AND rm_hi THEN rm_raw END ratio_mv,
    CASE WHEN nom_n >= 30 AND nom_q02 >= 0.8 THEN nom_raw * 100 END nominal, CASE WHEN nom_raw IS NULL THEN NULL ELSE (nom_n >= 30 AND nom_q02 >= 0.8)::INT END nominal_ok,
    CASE WHEN noml_n >= 30 AND noml_q02 >= 0.8 THEN noml_raw * 100 END nominal_lag,
    CASE WHEN noml_n >= 30 AND noml_q02 >= 0.8 AND bill_m1 > 0 AND av_m1 > 0 AND noml_a + noml_raw * av_m1 > 0 THEN ln(bill_m1 / (noml_a + noml_raw * av_m1)) END exempt_resid,
    CASE WHEN okp AND bill_m1 > 0 THEN ln(bill_m1) END log_bill, CASE WHEN okp AND av_m1 > 0 THEN ln(av_m1) END log_av, CASE WHEN okp THEN ln(price) END log_price,
    CASE WHEN ln(e_raw) BETWEEN e_lo AND e_hi THEN ln(e_raw) END log_eff, CASE WHEN nom_n >= 30 AND nom_q02 >= 0.8 AND nom_raw > 0 THEN ln(nom_raw * 100) END log_nominal,
    CASE WHEN ln(r_raw) BETWEEN r_lo AND r_hi THEN ln(r_raw) END log_ratio, hs_0 hs, bill_m1, av_m1,
    CASE WHEN nmv_raw BETWEEN n_lo AND n_hi THEN nmv_raw END nominal_mv, CASE WHEN nmvl_raw BETWEEN nl_lo AND nl_hi THEN nmvl_raw END nominal_mv_lag, f_0 f_mv, f_src
  FROM e1 LEFT JOIN tr USING (st, \"year\")) TO '%s' (FORMAT parquet, COMPRESSION zstd)", events_file(SRC)))
cov <- q(sprintf("SELECT \"year\", count(*) sales, sum(okp::INT) ok_price, count(eff_rate) n_eff, count(eff_rate_t) n_eff_t, count(ratio) n_ratio, count(ratio_mv) n_ratio_mv, count(nominal) n_nominal, avg(nominal_ok) sh_nominal_ok,
  count(nominal_lag) n_nominal_lag, count(exempt_resid) n_exempt, count(log_price) n_price, count(nominal_mv) n_nominal_mv, count(nominal_mv_lag) n_nominal_mv_lag, median(eff_rate) med_eff, median(nominal) med_nominal, median(nominal_mv) med_nominal_mv, median(ratio) med_ratio FROM '%s' GROUP BY \"year\" ORDER BY \"year\"", events_file(SRC)))
# nominal-rate quality rule grid: share of cell x group fits passing, and share of (price-ok) sale events with a nominal rate (group fit, else pooled)
cf <- q(sprintf("SELECT y, hs, n_fit, q02, q03, q05 FROM '%s/cell_fits.parquet'", PULL))
e1r <- q("SELECT okp, g_n, g_q02, g_q03, g_q05, p_n, p_q02, p_q03, p_q05 FROM e1 WHERE okp"); cfg <- cf[!is.na(hs)]; cfp <- cf[is.na(hs)]
grid <- CJ(within = c("q02", "q03", "q05"), share = c(0.7, 0.8, 0.9))
rg <- grid[, { qg <- cfg[[within]]; qp <- cfp[[within]]; eg <- e1r[[paste0("g_", within)]]; ep <- e1r[[paste0("p_", within)]]
  .(fits_group_pass = mean(cfg$n_fit >= 30 & qg >= share, na.rm = TRUE), fits_pooled_pass = mean(cfp$n_fit >= 30 & qp >= share, na.rm = TRUE),
    events_with_nominal = mean(fcoalesce(e1r$g_n >= 30 & eg >= share, FALSE) | fcoalesce(e1r$p_n >= 30 & ep >= share, FALSE)), events_group_only = mean(fcoalesce(e1r$g_n >= 30 & eg >= share, FALSE))) }, by = .(within, share)]
rg[, source := SRC]; fwrite(rg, file.path(OUT, sprintf("p01_%s_nominal_rule_grid.csv", SRC))); cat("\nnominal-rate rule grid (share of group fits passing; share of price-ok sale events with a nominal rate, group-or-pooled / group only):\n"); print(rg)
fs <- q(sprintf("SELECT e.st, count(*) sales_2017, median(v.f_mv) f_median, quantile_cont(v.f_mv, 0.1) f_p10, quantile_cont(v.f_mv, 0.9) f_p90, avg((v.f_src LIKE '%%_mv')::INT) sh_from_mv,
  median(v.nominal) nominal_per_av_median, median(v.nominal_mv) nominal_mv_median, quantile_cont(v.nominal_mv, 0.99) nominal_mv_p99, median(v.eff_rate) eff_rate_median, count(v.nominal_mv) n_nominal_mv
  FROM e1 e JOIN '%s' v ON v.uid = e.uid AND v.\"year\" = e.\"year\" WHERE e.\"year\" = 2017 AND e.okp GROUP BY e.st ORDER BY e.st", events_file(SRC)))
fwrite(cbind(source = SRC, fs), file.path(OUT, sprintf("p01_%s_f_by_state.csv", SRC))); cat("\nassessment fraction f and nominal rate on market value by state, 2017 sales:\n"); print(fs, nrows = 60)
fwrite(cbind(source = SRC, cov), file.path(OUT, sprintf("p01_%s_coverage.csv", SRC))); fwrite(cbind(source = SRC, nu), file.path(OUT, sprintf("p01_%s_units.csv", SRC)))
cat(sprintf("[%.1f min] events:\n", as.numeric(difftime(Sys.time(), t0, units = "mins")))); print(cov)
