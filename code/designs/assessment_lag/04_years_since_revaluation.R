# code/designs/assessment_lag/04_years_since_revaluation.R
# By how much do effective tax rates in a base year (2016) differ with the time since the last revaluation? Tract-level: last roll
# step (|d log AV per parcel| > 5%, as in 03) at or before the base year, observed from 2013 on, so "years since" is 0..3 or
# "4+ / none since 2013" (censored). Outcomes from the base year's sales joined to the roll (kpanel/sales_2016): tract means of
# log(bill/price), log(bill/AV), log(AV/price), and the tract's price growth since the step (tract_year.rds p50). Within-state
# comparisons (state FE, weights = sales, SE clustered by county) on (a) all non-annual tracts, (b) the rare-revaluation group
# (median interval >= 5 years, a single step, or no step in 2012-24), (c) by the NEXT step after the base year for tracts with no
# step observed before it. Outputs output/designs/assessment_lag/a04_*.
source("code/R/paths.R")
suppressPackageStartupMessages({library(data.table); library(fixest)})
OUT <- out_dir("designs/assessment_lag"); K <- file.path(DATA, "built/corelogic/kpanel"); BASE <- 2016
rt <- dq(sprintf("SELECT fips, tract, y, n, av FROM read_parquet('%s/roll_tract_*.parquet') WHERE res AND n >= 100 AND av > 0", K))
setorder(rt, tract, y); rt[, `:=`(dlav = log(av / n) - shift(log(av / n)), dln = log(n) - shift(log(n)), cont = y - shift(y) == 1), by = tract]
rt <- rt[cont == TRUE & abs(dln) < 0.1 & is.finite(dlav)][, `:=`(st = substr(fips, 1, 2), step = abs(dlav) > 0.05)]
tt <- rt[, { ys <- y[step]; g <- if (length(ys) >= 2) diff(ys) else integer(0); bef <- ys[ys <= BASE]; aft <- ys[ys > BASE]
  .(fips = fips[1], years = .N, annual = mean(abs(dlav) > 0.01) >= 0.9, steps = sum(step), medgap = if (length(g)) as.numeric(median(g)) else NA_real_,
    last = if (length(bef)) max(bef) else NA_integer_, nxt = if (length(aft)) min(aft) else NA_integer_, step_size_last = if (length(bef)) dlav[y == max(bef)] else NA_real_) }, by = .(st, tract)][years >= 8]
tt[, rare := !annual & (steps == 0 | steps == 1 | (is.finite(medgap) & medgap >= 5))]
tt[, ysl := fifelse(is.na(last), "4+ / none since 2013", as.character(BASE - last))]
tt[, ytn := fifelse(is.na(nxt), "none by 2024", fifelse(nxt - BASE <= 2, "1-2", fifelse(nxt - BASE <= 4, "3-4", fifelse(nxt - BASE <= 6, "5-6", "7-8"))))]
s16 <- dq(sprintf("SELECT tract, count(*) n_sales, avg(ln(bill / price)) m_le, avg(ln(bill / av)) m_ln, avg(ln(av / price)) m_la, median(bill / price) med_eff
  FROM read_parquet('%s/sales_%d.parquet') WHERE NOT coalesce(newcon, false) AND pic IN (10, 11) AND price > 10000 AND av > 0 AND bill > 0
    AND bill / price BETWEEN 0.0005 AND 0.10 AND av / price BETWEEN 0.01 AND 5 GROUP BY tract", K, BASE))
ty <- as.data.table(readRDS(file.path(DATA, "built/corelogic/tract_year.rds")))[, .(tract, y, p50)]
pg <- merge(tt[!is.na(last), .(tract, last)], ty, by = "tract")[y == last | y == BASE][, if (.N == 2) .(price_growth = log(p50[y == BASE]) - log(p50[y == last])) , by = tract]
d <- merge(merge(tt, s16, by = "tract"), pg, by = "tract", all.x = TRUE)[n_sales >= 10]
d[, ysl := factor(ysl, c("0", "1", "2", "3", "4+ / none since 2013"))]
cat("tracts with 2016 sales:", nrow(d), "| non-annual:", d[annual == FALSE, .N], "| rare:", d[rare == TRUE, .N], "\n")
cat("\ntracts by years since last step (non-annual):\n"); print(d[annual == FALSE, .(tracts = .N, sales = sum(n_sales), med_eff_pct = round(100 * median(med_eff), 2), mean_price_growth_since = round(mean(price_growth, na.rm = TRUE), 3)), by = ysl][order(ysl)])
run <- function(x, lab) rbindlist(lapply(c(m_le = "m_le", m_ln = "m_ln", m_la = "m_la"), function(v) {
  m <- feols(as.formula(paste(v, "~ i(ysl, ref = '0') | st")), x, weights = ~n_sales, cluster = ~fips); ct <- as.data.table(coeftable(m), keep.rownames = "term")
  data.table(sample = lab, outcome = v, term = sub("ysl::", "", ct$term), estimate = ct$Estimate, se = ct$`Std. Error`, n = nobs(m)) }))
res <- rbind(run(d[annual == FALSE], "non-annual tracts"), run(d[rare == TRUE], "rare-revaluation tracts (>= 5 y, one step, none)"),
             run(d[annual == FALSE & rare == FALSE], "cyclical 2-4 year tracts"))
# the same with county FE (within county: town-assessing states)
runc <- function(x, lab) rbindlist(lapply(c(m_le = "m_le", m_ln = "m_ln", m_la = "m_la"), function(v) {
  m <- feols(as.formula(paste(v, "~ i(ysl, ref = '0') | fips")), x, weights = ~n_sales, cluster = ~fips); ct <- as.data.table(coeftable(m), keep.rownames = "term")
  data.table(sample = paste(lab, "| county FE"), outcome = v, term = sub("ysl::", "", ct$term), estimate = ct$Estimate, se = ct$`Std. Error`, n = nobs(m)) }))
res <- rbind(res, runc(d[annual == FALSE], "non-annual tracts"), runc(d[rare == TRUE], "rare-revaluation tracts (>= 5 y, one step, none)"))
fwrite(res, file.path(OUT, "a04_years_since_revaluation.csv"))
show <- dcast(res, sample + term ~ outcome, value.var = "estimate"); shse <- dcast(res, sample + term ~ outcome, value.var = "se")
show <- merge(show, shse, by = c("sample", "term"), suffixes = c("", "_se"))[, .(sample, years_since = term, d_log_eff = round(m_le, 3), se = round(m_le_se, 3), d_log_nominal = round(m_ln, 3), d_log_ratio = round(m_la, 3), ratio_se = round(m_la_se, 3))]
cat("\n2016 tract outcomes relative to tracts revalued in 2016 (state FE; weights = sales; SE by county):\n"); print(show[order(sample, years_since)], nrows = 60)
# forward: tracts with no step observed before the base year, by when the next step comes
fw <- d[annual == FALSE & is.na(last)][, ytn := factor(ytn, c("1-2", "3-4", "5-6", "7-8", "none by 2024"))]
fres <- rbindlist(lapply(c(m_le = "m_le", m_ln = "m_ln", m_la = "m_la"), function(v) { m <- feols(as.formula(paste(v, "~ i(ytn, ref = '1-2') | st")), fw, weights = ~n_sales, cluster = ~fips); ct <- as.data.table(coeftable(m), keep.rownames = "term")
  data.table(outcome = v, term = sub("ytn::", "", ct$term), estimate = round(ct$Estimate, 3), se = round(ct$`Std. Error`, 3), n = nobs(m)) }))
fwrite(fres, file.path(OUT, "a04_next_step.csv")); cat("\ntracts with no step in 2013-16, by years until the next step (ref: next step in 2017-18):\n"); print(dcast(fres, term ~ outcome, value.var = "estimate")); print(fw[, .N, by = ytn][order(ytn)])
# price growth since the step vs the ratio: slope of m_la on price growth among tracts with an observed step, state FE
pm <- feols(m_la ~ price_growth | st, d[annual == FALSE & is.finite(price_growth)], weights = ~n_sales, cluster = ~fips)
cat("\nlog(AV/price) on tract price growth since the last step (non-annual, state FE):", round(coef(pm), 3), "(", round(se(pm), 3), ") n =", nobs(pm), "\n")
cat("\ndone:", format(Sys.time()), "\n")
