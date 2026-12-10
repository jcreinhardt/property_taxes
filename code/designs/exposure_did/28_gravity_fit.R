# How well does a gravity model fit state-to-state migration flows? (user request 2026-12-01). Descriptive, no tax variable.
# Model: flow from origin o to destination d in year t on the population of o, the population of d and a function of the distance between
# them. Three versions of the right-hand side, each with year effects (which take out the national swings and the file 1415 / 1617
# mover-count artifacts):
#   1 populations only     : log pop_o + log pop_d
#   2 + log distance       : ... + log dist                      (the textbook power law)
#   3 + flexible distance  : ... + cubic polynomial in log dist
#   4 = 3 with the three distance coefficients specific to each year; 5 = 3 with the two population coefficients specific to each year;
#   6 = 3 with all coefficients specific to each year (the same as a separate cross-section regression per year). Added the same day.
#   Also the coefficients by year of model 2 with everything year specific (log distance, so the distance elasticity is one number).
# Residuals and the tax change (added the same day): the residual of model 3 (OLS in logs, common coefficients) for the flow o -> d in year t,
#   correlated year by year with the pair's differential in the TY2017 -> TY2018 change of the effective state income tax rate,
#   dD_od = dR_d - dR_o, dR_s = r_net(s, 2018) - r_net(s, 2017), r_net = the rate paid after the federal deduction of script 19
#   (state income tax collections / AGI minus the federal marginal rate of itemisers x deducted state and local income taxes / AGI; pp of AGI).
#   A cap effect on migration is a correlation that turns more negative after 2017 (a larger rise at the destination than at the origin,
#   fewer moves). Also the slope by year (log points per pp, SE clustered by origin and destination) and, in the csv, the same with only the
#   lost federal subsidy (measure "subsidy": minus the change in m x dd, without the states' own collections changes). 50 states: r_net has
#   no DC, so pairs with DC drop out here. Unweighted and weighted by the pair's mean returns 2012-19.
# estimated two ways: OLS on log returns, and Poisson (PPML) on returns with the same right-hand side.
# Fit: OLS R2 of log flows (overall, and by year from the pooled coefficients: 1 - SSR_t / SST_t around the year mean); for PPML the squared
# correlation of actual and fitted flows in returns and in logs. Benchmark: pair + year fixed effects (the most a time-invariant pair
# characteristic can explain; decomposition 1 of script 26 in logs).
# Sample as in script 26: 50 states + DC, the ordered pairs present in all 11 files, migration years 2012-19 (SOI files 1112-1819).
# Flows: returns (n1). Population: SOI filing population of script 20 (individuals: non-migrants + out-migrants), year specific.
# Distance: great-circle miles between the states' 2010 centers of population (Census Bureau, CenPop2010_Mean_ST.txt, downloaded on first
# run to data/external/cenpop/ from https://www2.census.gov/geo/docs/reference/cenpop2010/CenPop2010_Mean_ST.txt).
# Inputs: data/built/soi/state_dyads.csv (build/soi/10); output/designs/exposure_did/20_soi_state_net_migration_panel.csv (script 20).
# Inputs for the tax change: output/designs/exposure_did/c19_net_rate_change_rates.csv (script 19).
# Outputs: output/designs/exposure_did/c28_gravity_fit.{csv,txt}, c28_gravity_fit_by_year.csv, c28_gravity_coefs_by_year.csv,
# figures/c28_gravity_fit.png; c28_gravity_resid_tax_change.{csv,txt}, figures/c28_gravity_resid_tax_change.png.
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/exposure_did"); FIG <- out_dir("designs/exposure_did/figures")
Y0 <- 2012L; Y1 <- 2019L
cp <- file.path(DATA, "external/cenpop/CenPop2010_Mean_ST.txt")
if (!file.exists(cp)) { dir.create(dirname(cp), showWarnings = FALSE, recursive = TRUE)
  download.file("https://www2.census.gov/geo/docs/reference/cenpop2010/CenPop2010_Mean_ST.txt", cp, quiet = TRUE) }
cen <- fread(cp)[, .(s = as.integer(STATEFP), lat = LATITUDE, lon = LONGITUDE)][s <= 56]; stopifnot(cen[, .N] == 51)
hav <- function(lat1, lon1, lat2, lon2) { r <- pi / 180; a <- sin((lat2 - lat1) * r / 2)^2 + cos(lat1 * r) * cos(lat2 * r) * sin((lon2 - lon1) * r / 2)^2; 3958.8 * 2 * asin(sqrt(a)) }
dy <- fread(file.path(DATA, "built/soi/state_dyads.csv"))[o <= 56 & d <= 56, .(o, d, y = y2, n1)]
dy <- dy[, if (.N == 11L && all(n1 > 0)) .SD, by = .(o, d)][y >= Y0 & y <= Y1]
pp <- fread(file.path(OUT, "20_soi_state_net_migration_panel.csv"))[, .(s, y, pop)]
dy <- merge(dy, pp[, .(o = s, y, pop_o = pop)], by = c("o", "y")); dy <- merge(dy, pp[, .(d = s, y, pop_d = pop)], by = c("d", "y"))
dy <- merge(dy, cen[, .(o = s, lat_o = lat, lon_o = lon)], by = "o"); dy <- merge(dy, cen[, .(d = s, lat_d = lat, lon_d = lon)], by = "d")
dy[, `:=`(dist = hav(lat_o, lon_o, lat_d, lon_d), pair = paste(o, d))][, `:=`(ly = log(n1), lpo = log(pop_o), lpd = log(pop_d), ld = log(dist))]
dy[, c("p1", "p2", "p3") := as.data.table(unclass(poly(ld, 3)))]                                  # the cubic's columns, for the year interactions
stopifnot(!anyNA(dy), dy[, uniqueN(pair)] * (Y1 - Y0 + 1L) == dy[, .N])
cat(sprintf("%d pairs x %d years; distance %.0f to %.0f miles (median %.0f)\n", dy[, uniqueN(pair)], Y1 - Y0 + 1L, dy[, min(dist)], dy[, max(dist)], dy[, median(dist)]))

rhs <- c(`1 populations only` = "lpo + lpd", `2 + log distance` = "lpo + lpd + ld", `3 + flexible distance (cubic in log)` = "lpo + lpd + poly(ld, 3)",
         `4 = 3, distance coefficients by year` = "lpo + lpd + i(y, p1) + i(y, p2) + i(y, p3)", `5 = 3, population coefficients by year` = "i(y, lpo) + i(y, lpd) + poly(ld, 3)",
         `6 = 3, all coefficients by year` = "i(y, lpo) + i(y, lpd) + i(y, p1) + i(y, p2) + i(y, p3)")
gc <- function(b, n) if (n %in% names(b)) b[[n]] else NA_real_
r2y <- function(fit) dy[, .(fit = fit, ly, y)][, .(r2 = 1 - sum((ly - fit)^2) / sum((ly - mean(ly))^2)), keyby = y]
res <- list(); by <- list(); fits <- list()
for (k in names(rhs)) {
  m <- feols(as.formula(paste("ly ~", rhs[[k]], "| y")), dy, notes = FALSE); q <- fepois(as.formula(paste("n1 ~", rhs[[k]], "| y")), dy, notes = FALSE)
  fo <- fitted(m); fq <- fitted(q); b <- coef(m); bq <- coef(q); fits[[k]] <- fo
  res[[k]] <- data.table(spec = k, ols_r2 = r2(m, "r2"), ols_rmse = sqrt(mean(resid(m)^2)), ols_pop_o = gc(b, "lpo"), ols_pop_d = gc(b, "lpd"), ols_dist = gc(b, "ld"),
                         ppml_r2_returns = cor(dy$n1, fq)^2, ppml_r2_log = cor(dy$ly, log(fq))^2, ppml_pop_o = gc(bq, "lpo"), ppml_pop_d = gc(bq, "lpd"), ppml_dist = gc(bq, "ld"))
  by[[k]] <- r2y(fo)[, spec := k] }
m0 <- feols(ly ~ 1 | pair + y, dy, notes = FALSE); q0 <- fepois(n1 ~ 1 | pair + y, dy, notes = FALSE)
res[["bench"]] <- data.table(spec = "benchmark: pair + year fixed effects", ols_r2 = r2(m0, "r2"), ols_rmse = sqrt(mean(resid(m0)^2)), ppml_r2_returns = cor(dy$n1, fitted(q0))^2, ppml_r2_log = cor(dy$ly, log(fitted(q0)))^2)
by[["bench"]] <- r2y(fitted(m0))[, spec := "benchmark: pair + year fixed effects"]
res <- rbindlist(res, fill = TRUE); by <- rbindlist(by)
my <- feols(ly ~ i(y, lpo) + i(y, lpd) + i(y, ld) | y, dy, notes = FALSE); cy <- data.table(term = names(coef(my)), b = coef(my))
cy[, `:=`(y = as.integer(sub("y::(\\d+):.*", "\\1", term)), v = sub(".*:", "", term))]; cy <- dcast(cy, y ~ v, value.var = "b")[, .(y, pop_origin = lpo, pop_destination = lpd, log_distance = ld)]
fwrite(cy, file.path(OUT, "c28_gravity_coefs_by_year.csv"))
fwrite(res, file.path(OUT, "c28_gravity_fit.csv")); fwrite(by, file.path(OUT, "c28_gravity_fit_by_year.csv"))
sink(file.path(OUT, "c28_gravity_fit.txt"))
cat(sprintf("Gravity fit, state-to-state flows (returns), %d pairs, migration years %d-%d, year effects in every model\n\n", dy[, uniqueN(pair)], Y0, Y1))
cat("Fit. ols_r2: R2 of log flows; ols_rmse: residual SD in log points; ppml_r2_*: squared correlation of actual and fitted flows (returns / logs)\n")
print(res[, .(spec, ols_r2 = round(ols_r2, 3), ols_rmse = round(ols_rmse, 3), ppml_r2_returns = round(ppml_r2_returns, 3), ppml_r2_log = round(ppml_r2_log, 3))])
cat("\nElasticities (distance only where it enters as log distance)\n")
print(res[!is.na(ols_pop_o), .(spec, ols_pop_o = round(ols_pop_o, 2), ols_pop_d = round(ols_pop_d, 2), ols_dist = round(ols_dist, 2), ppml_pop_o = round(ppml_pop_o, 2), ppml_pop_d = round(ppml_pop_d, 2), ppml_dist = round(ppml_dist, 2))])
cat("\nOLS R2 of log flows by year (pooled coefficients; around the year's mean)\n"); print(dcast(by, y ~ spec, value.var = "r2")[, lapply(.SD, round, 3)])
cat("\nCoefficients by year, model 2 (log distance) with all coefficients year specific, OLS in logs\n"); print(cy[, lapply(.SD, round, 3)])
sink(); cat(readLines(file.path(OUT, "c28_gravity_fit.txt")), sep = "\n")

# Figure: actual vs fitted flows, OLS in logs, model 3.
k3 <- names(rhs)[3]; g <- dy[, .(n1, fit = exp(fits[[k3]]))]
brk <- c(30, 100, 300, 1000, 3000, 10000, 30000)
p <- ggplot(g, aes(fit, n1)) + geom_point(alpha = 0.12, size = 0.5, colour = "#2166ac") + geom_abline(colour = "grey30") +
  scale_x_log10(breaks = brk, labels = scales::comma) + scale_y_log10(breaks = brk, labels = scales::comma) +
  labs(x = "Flow predicted by the gravity model (returns, log scale)", y = "Actual flow (returns, log scale)",
       title = "Gravity model fit: state-to-state migration flows, 2012–19",
       subtitle = sprintf("Log flow on log population of origin and destination, a cubic in log distance and year effects; one dot per pair and year.\nR² = %.2f; pair fixed effects reach %.2f. Line: actual = predicted.", res[spec == k3, ols_r2], res[spec %like% "benchmark", ols_r2])) +
  theme_ptax(9) + theme(plot.subtitle = element_text(size = 7))
ggsave(file.path(FIG, "c28_gravity_fit.png"), p, width = 6.2, height = 5.4, dpi = 200)

# ---- Residuals of model 3 vs the pair's differential in the TY2017 -> TY2018 change of the effective state income tax rate
rn <- dcast(fread(file.path(OUT, "c19_net_rate_change_rates.csv"))[ty %in% 2017:2018], s ~ ty, value.var = c("r_net", "sub"))
rn <- rn[, .(s, dR = r_net_2018 - r_net_2017, dS = -(sub_2018 - sub_2017))]; stopifnot(rn[, .N] == 50)
e <- dy[, .(o, d, y, pair, n1, res = ly - fits[[k3]])][, w := mean(n1), by = pair]
e <- merge(e, rn[, .(o = s, dR_o = dR, dS_o = dS)], by = "o"); e <- merge(e, rn[, .(d = s, dR_d = dR, dS_d = dS)], by = "d")
e[, `:=`(rate = dR_d - dR_o, subsidy = dS_d - dS_o, one = 1)]
wcor <- function(x, z, w) { mx <- weighted.mean(x, w); mz <- weighted.mean(z, w); sum(w * (x - mx) * (z - mz)) / sqrt(sum(w * (x - mx)^2) * sum(w * (z - mz)^2)) }
rt <- rbindlist(lapply(c("rate", "subsidy"), function(v) rbindlist(lapply(c("one", "w"), function(wn) {
  m <- feols(as.formula(sprintf("res ~ i(y, %s) | y", v)), e, weights = as.formula(paste0("~", wn)), cluster = ~o + d, notes = FALSE)
  ct <- as.data.table(coeftable(m), keep.rownames = "t")[, .(y = as.integer(sub("y::(\\d+):.*", "\\1", t)), slope = Estimate, se = `Std. Error`)]
  merge(e[, .(cor = wcor(res, get(v), get(wn))), keyby = y], ct, by = "y")[, `:=`(measure = v, weight = fifelse(wn == "one", "unweighted", "flow-weighted"))] }))))
setcolorder(rt, c("measure", "weight", "y")); fwrite(rt, file.path(OUT, "c28_gravity_resid_tax_change.csv"))
sink(file.path(OUT, "c28_gravity_resid_tax_change.txt"))
cat(sprintf("Gravity residuals (model 3, log points) vs the pair differential (destination - origin) in the TY2017 -> TY2018 change of the effective\nstate income tax rate; %d pairs of 50 states, %d-%d. dR by state: mean %.2f pp, SD %.2f, range %.2f to %.2f; pair differential SD %.2f pp\n\n",
            e[, uniqueN(pair)], Y0, Y1, rn[, mean(dR)], rn[, sd(dR)], rn[, min(dR)], rn[, max(dR)], e[y == Y0, sd(rate)]))
cat("cor: correlation across pairs within the year; slope: log points of flow per pp of differential (SE clustered by origin and destination)\n")
print(rt[, .(measure, weight, y, cor = round(cor, 3), slope = round(slope, 3), se = round(se, 3))])
sink(); cat(readLines(file.path(OUT, "c28_gravity_resid_tax_change.txt")), sep = "\n")
h <- rt[measure == "rate"][, weight := factor(weight, levels = c("unweighted", "flow-weighted"), labels = c("Unweighted", "Flow-weighted"))]
pc <- ggplot(h, aes(y, cor, colour = weight)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey50") +
  geom_line(linewidth = 0.7) + geom_point(size = 1.6) + scale_x_continuous(breaks = Y0:Y1) + scale_colour_manual(values = c(Unweighted = "#2166ac", `Flow-weighted` = "#ef8a62"), name = NULL) +
  labs(x = "Migration year (SOI file ending in that year)", y = "Correlation across state pairs",
       title = "Gravity residuals vs the 2017–18 change in effective state income tax rates",
       subtitle = "Correlation, by year, of the gravity residual of the flow origin → destination with the change in the effective state income tax rate (after the\nfederal deduction, TY2017 to TY2018) at the destination minus the origin. Dashed line: SALT cap (files from 1718 on).") +
  theme_ptax(9) + theme(plot.subtitle = element_text(size = 7))
ggsave(file.path(FIG, "c28_gravity_resid_tax_change.png"), pc, width = 7.4, height = 4.4, dpi = 200)
