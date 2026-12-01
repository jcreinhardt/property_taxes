# Out-migration by origin state x household cell, exposure to the SALT cap from the imputed itemisers (2026-11-06).
# The ACS observes a mover at the destination with the destination's housing, so a household's own itemiser status cannot
# be used for out-migration. Instead: cell g = AGI stub (7: <25k ... 200-500k, 500k+) x age (25-44, 45-64, 65+) x married;
# origin o = state of residence one year ago (migplac1 for interstate movers, statefip otherwise). Exposure E_og = mean
# change in log(1 - ATR) from the cap (ntr_d, 2016 imputation of build 02, same-house heads 2015-17 pooled; also the burden
# in % of AGI and the share bitten). Outcome: out-of-state rate of cell (o, g) in year t = heads who lived in o a year ago
# and now live in another state / all heads who lived in o a year ago (hhwt), also by destination (no-income-tax states,
# FL+TX, other). Event study: r_ogt ~ i(year, E_og, ref 2017) | og + g x year [+ o x year], weights = 2016 cell base,
# SE by origin state; 2x2 DiD post = 2018-19 and (COVID extension) 2021; elasticity = beta / mean rate (E in log points).
# Inputs: data/built/acs_itemizer/heads.parquet (02), soi_state_stub10.csv (01, SOI-only exposure check).
# Outputs: output/designs/acs_itemizer/03_cells.{txt,csv}, 03_es.csv, figures/03_es_*.png
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); BUILT <- file.path(DATA, "built/acs_itemizer")
fips_ab <- unique(as.data.table(tigris::fips_codes)[, .(statefip = as.integer(state_code), ab = state)])[statefip <= 56]
NIT <- c(2, 12, 32, 33, 46, 47, 48, 53, 56); BIG <- c(12, 48)
h <- dq(sprintf("SELECT year, hhwt, statefip, age, married, stub, migrate1, migplac1, agi, item17, bind, dcap, dcap_y, ntr_d, salt_y, ownershp, bind_eq, ntr_d_eq FROM read_parquet('%s') WHERE age >= 25 AND year <> 2020", file.path(BUILT, "heads.parquet")))
h <- h[migrate1 %in% 0:3 & !(migrate1 == 3 & migplac1 > 56)]
h[, o := fifelse(migrate1 == 3L, migplac1, statefip)]
h[, `:=`(stub7 = pmin(stub, 7L), age3 = cut(age, c(24, 44, 64, Inf), labels = FALSE), mar = as.integer(married))]
h[, g := sprintf("s%d_a%d_m%d", stub7, age3, mar)]
h[, `:=`(out = as.integer(migrate1 == 3L), out_nit = as.integer(migrate1 == 3L & statefip %in% NIT), out_big = as.integer(migrate1 == 3L & statefip %in% BIG))]
h[, out_oth := out - out_nit]
h[, `:=`(ntr = ntr_d / 100, ntr_eq = ntr_d_eq / 100)]                     # log points

# ---- exposure by origin state x cell: same-house heads 2015-17 ---------------------------------------------------------------
E <- h[year %in% 2015:2017 & migrate1 == 1L, .(n_e = .N, E_ntr = weighted.mean(ntr, hhwt), E_dcap = weighted.mean(dcap_y, hhwt), E_bind = weighted.mean(bind, hhwt),
                                               E_item = weighted.mean(item17, hhwt), own = weighted.mean(ownershp == 1, hhwt), E_ntr_eq = weighted.mean(ntr_eq, hhwt), E_bind_eq = weighted.mean(bind_eq, hhwt)), by = .(o, g)]
# SOI-only exposure: excess SALT above 10k per return, state x stub (state file 2016, 10 stubs -> 7)
s10 <- fread(file.path(BUILT, "soi_state_stub10.csv"))[year == 2016]
s10[, stub7 := c(1L, 1L, 1L, 2L, 3L, 4L, 5L, 6L, 7L, 7L)[agi_stub]]
s10 <- s10[, .(E_soi = sum(pmax(0, a_salt / pmax(n_salt, 1) - 10) * n_salt) / sum(returns)), by = .(state, stub7)]
s10 <- s10[, .(o = as.integer(state), stub7, E_soi)]
E[, stub7 := as.integer(sub("s(\\d)_.*", "\\1", g))]; E <- merge(E, s10, by = c("o", "stub7"), all.x = TRUE)

# ---- cell-year panel -------------------------------------------------------------------------------------------------------
p <- h[, .(n = .N, base = sum(hhwt), r = 100 * sum(hhwt * out) / sum(hhwt), r_nit = 100 * sum(hhwt * out_nit) / sum(hhwt), r_big = 100 * sum(hhwt * out_big) / sum(hhwt),
           r_oth = 100 * sum(hhwt * out_oth) / sum(hhwt)), by = .(o, g, year)]
p <- merge(p, E[n_e >= 30], by = c("o", "g"))
p <- merge(p, p[year == 2016, .(o, g, w = base)], by = c("o", "g"))
p[, `:=`(og = paste(o, g), gy = paste(g, year), oy = paste(o, year), post = as.integer(year >= 2018), lr = log(pmax(r, 0.05)))]
p[, high_salt := as.integer(o %in% c(6, 36, 34, 9, 25, 24, 17, 11))]
cat("cells:", uniqueN(p$og), "| cell-years:", nrow(p), "| origin states:", uniqueN(p$o), "\n")

es <- function(y, e, fe, d = p[year <= 2019]) { m <- feols(as.formula(sprintf("%s ~ i(year, %s, ref = 2017) | %s", y, e, fe)), d, weights = ~w, cluster = ~o)
  as.data.table(coeftable(m), keep.rownames = "t")[, .(y, e, fe, year = as.integer(sub("year::(\\d+):.*", "\\1", t)), b = Estimate, se = `Std. Error`)] }
dd <- function(y, e, fe, yrs = 2012:2019, post_yrs = 2018:2019) { d <- p[year %in% yrs][, pp := as.integer(year %in% post_yrs)]
  m <- feols(as.formula(sprintf("%s ~ pp:%s | %s", y, e, fe)), d, weights = ~w, cluster = ~o); data.table(y, e, fe, b = coef(m)[1], se = se(m)[1], n = nobs(m)) }
FE <- c(within_state = "og + gy + oy", across_states = "og + gy")
Es <- c("E_ntr", "E_dcap", "E_bind", "E_soi", "E_ntr_eq"); Ys <- c("r", "r_nit", "r_big", "r_oth", "lr")
res_es <- rbindlist(lapply(names(FE), \(f) rbindlist(lapply(Es, \(e) rbindlist(lapply(Ys, \(y) es(y, e, FE[f])[, fe := f]))))))
res_dd <- list()
for (f in names(FE)) for (e in Es) for (y in Ys) res_dd[[length(res_dd) + 1]] <- rbind(
  dd(y, e, FE[f])[, `:=`(fe = f, period = "2018-19")],
  dd(y, e, FE[f], yrs = c(2012:2019, 2021), post_yrs = 2021)[, `:=`(fe = f, period = "2021")],
  dd(y, e, FE[f], yrs = 2012:2017, post_yrs = 2016:2017)[, `:=`(fe = f, period = "placebo 2016-17")])
res_dd <- rbindlist(res_dd)
fwrite(res_es, file.path(OUT, "03_es.csv")); fwrite(res_dd, file.path(OUT, "03_dd.csv")); fwrite(p, file.path(OUT, "03_cells.csv"))

# ---- subsamples: top stubs only; high-SALT origins; renters-free (owners' cells) ------------------------------------------------
ddq <- function(q, fe, s) { m <- feols(as.formula(sprintf("r ~ pp:E_ntr | %s", fe)), q[year <= 2019][, pp := as.integer(year >= 2018)], weights = ~w, cluster = ~o)
  data.table(s, b = coef(m)[1], se = se(m)[1], n = nobs(m)) }
sub <- rbindlist(list(
  ddq(p, FE[1], "all cells, within state"), ddq(p, FE[2], "all cells, across states"),
  ddq(p[grepl("^s[567]", g)], FE[1], "AGI >= 100k cells, within state"), ddq(p[grepl("^s[567]", g)], FE[2], "AGI >= 100k cells, across states"),
  ddq(p[grepl("^s[67]", g)], FE[1], "AGI >= 200k cells, within state"), ddq(p[grepl("^s[67]", g)], FE[2], "AGI >= 200k cells, across states"),
  ddq(p[high_salt == 1], FE[1], "CA NY NJ CT MA MD IL DC origins, within state"), ddq(p[high_salt == 0], FE[1], "other origins, within state")))

trend <- res_es[e == "E_ntr", { pre <- rbind(.SD[year <= 2016, .(year, b)], data.table(year = 2017L, b = 0)); f <- lm(b ~ year, pre)
  .(year = c(2018L, 2019L), b = b[year %in% 2018:2019], se = se[year %in% 2018:2019], trend = predict(f, data.table(year = c(2018, 2019))), slope = coef(f)[2]) }, by = .(y, fe)]
trend[, dev := b - trend]
rbar <- p[year %in% 2012:2017, weighted.mean(r, w)]; rbar_top <- p[year %in% 2012:2017 & grepl("^s[567]", g), weighted.mean(r, w)]
sink(file.path(OUT, "03_cell_outmigration.txt"), split = TRUE)
cat("Cell-level out-migration, ACS heads 25+, 2012-2019 (+2021), origin state x (AGI stub x age x married) cells with >= 30 exposure heads.\n")
cat("cells:", uniqueN(p$og), "| cell-years:", nrow(p), "| mean out-of-state rate 2012-17 (base-weighted):", round(rbar, 3), "% | AGI >= 100k cells:", round(rbar_top, 3), "%\n\n")
cat("== Exposure E_ntr (mean change in log net-of-tax rate from the cap, %) by stub and origin group; share of heads bitten ==\n")
E[, hs := as.integer(o %in% c(6, 36, 34, 9, 25, 24, 17, 11))]
print(dcast(E[, .(cell = sprintf("%.2f | %.2f", 100 * weighted.mean(E_ntr, n_e), weighted.mean(E_bind, n_e))), by = .(stub7, hs)], stub7 ~ hs, value.var = "cell"))
cat("(columns: 0 = other 43 states, 1 = CA NY NJ CT MA MD IL DC; cell = E_ntr % | share bitten)\n")
cat("SD of E_ntr across cells (base-weighted):", round(100 * p[year == 2016, sqrt(weighted.mean((E_ntr - weighted.mean(E_ntr, w))^2, w))], 3), "% | within state:",
    round(100 * p[year == 2016][, d := E_ntr - weighted.mean(E_ntr, w), by = o][, sqrt(weighted.mean(d^2, w))], 3), "% | corr(E_ntr, E_soi) across cells:", round(p[year == 2016, cor(E_ntr, E_soi, use = "complete")], 3), "\n\n")
cat("== Raw out-of-state rates (%) by stub group, high-SALT vs other origins, by year ==\n")
print(dcast(p[, .(r = round(100 * sum(w * r / 100) / sum(w), 2)), by = .(grp = fifelse(grepl("^s[567]", g), "AGI>=100k", "AGI<100k"), hs = high_salt, year)], grp + hs ~ year, value.var = "r"))
cat("\n== 2x2 DiD: out-of-state rate (pp) on post x E; E_ntr in log points (beta = pp per unit; elasticity = beta / mean rate), E_dcap in % of AGI, E_bind share, E_soi $k excess SALT per return ==\n")
res_dd[, cell := sprintf("%+.3f (%.3f)", b, se)]
print(dcast(res_dd[y != "lr"], fe + e + period ~ y, value.var = "cell"))
cat("\n== log rate: elasticity of the out-of-state rate w.r.t. the net-of-tax rate (E_ntr, log points) ==\n")
print(dcast(res_dd[y == "lr" & e == "E_ntr"], fe + period ~ y, value.var = "cell"))
cat("\n== Implied elasticities from the rate regressions (E_ntr): beta / mean rate ==\n")
print(res_dd[y == "r" & e == "E_ntr", .(fe, period, beta_pp = round(b, 3), se = round(se, 3), elasticity = round(b / rbar, 2), ci_lo = round((b - 1.96 * se) / rbar, 2), ci_hi = round((b + 1.96 * se) / rbar, 2))])
cat("\n== Pre-trend adjustment (E_ntr): event-study coefficient, linear 2012-17 trend extrapolated, deviation; slope per year ==\n")
print(trend[y %in% c("r", "r_nit", "r_big"), .(y, fe, year, b = round(b, 2), se = round(se, 2), trend = round(trend, 2), dev = round(dev, 2), slope = round(slope, 2))])
cat("\n== Movers in the exposed cells: interstate moves (unweighted heads) by stub group and origin group, 2012-19 ==\n")
print(dcast(h[year <= 2019, .(movers = sum(out), heads = .N), by = .(grp = fifelse(stub7 >= 6, "AGI>=200k", fifelse(stub7 == 5, "100-200k", "<100k")), hs = as.integer(o %in% c(6, 36, 34, 9, 25, 24, 17, 11)))], grp ~ hs, value.var = c("movers", "heads")))
cat("\n== Subsamples (post 2018-19, E_ntr, rate in pp) ==\n"); print(sub[, .(s, b = round(b, 3), se = round(se, 3), n, elasticity = round(b / rbar, 2))])
cat("\n== Event studies, E_ntr, out-of-state rate and rate to no-income-tax states (pp per log point) ==\n")
print(dcast(res_es[e == "E_ntr" & y %in% c("r", "r_nit", "r_big")][, cell := sprintf("%+.2f (%.2f)", b, se)], fe + y ~ year, value.var = "cell"))
sink()

pl <- res_es[e == "E_ntr" & y %in% c("r", "r_nit", "r_oth")]
pl <- rbind(pl, unique(pl[, .(y, e, fe)])[, `:=`(year = 2017L, b = 0, se = 0)])
pl[, lab := c(r = "all destinations", r_nit = "no-income-tax states", r_oth = "other states")[y]]
g <- ggplot(pl, aes(year, b, colour = fe)) + geom_hline(yintercept = 0, linewidth = .3) + geom_vline(xintercept = 2017.5, linetype = 3) +
  geom_ribbon(aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se, fill = fe), alpha = .12, colour = NA) + geom_line() + geom_point() + facet_wrap(~ lab) +
  scale_colour_manual(values = c(within_state = COL_SIDE[["high"]], across_states = COL_SIDE[["low"]]), aesthetics = c("colour", "fill")) +
  labs(x = NULL, y = "out-of-state rate, pp per log point of E", colour = NULL, fill = NULL, title = "Out-migration by origin state x household cell on SALT-cap exposure (ACS, imputed itemisers)",
       subtitle = "E = mean change in log(1 - ATR) from the cap in the cell; cell + cell-type x year FE (across states) or + origin x year FE (within state); 95% CI, SE by origin state") + theme_ptax()
ggsave(file.path(OUT, "figures/03_es_cells.png"), g, width = 10, height = 4, dpi = 150)
