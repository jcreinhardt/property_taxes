# Migration elasticities with respect to the net-of-tax rate from the SALT cap, SOI state files 2012-2022 (2026-11-06).
# Definitions (the benchmark papers): the stock elasticity eta = d log N_s / d log(1 - tau_s), N = taxpayers (of the group) located in s,
#   tau = their average tax rate (Kleven, Landais, Saez & Schultz 2014; Agrawal & Foremny 2019; Akcigit et al. 2016), the parameter in the
#   top-rate formula tau* = 1 / (1 + a e + eta); the flow elasticity of Moretti & Wilson (2017): log(P_od / P_oo) = eta_f [log(1 - tau_d) -
#   log(1 - tau_o)] + dyad + year FE, with the elasticity of the moving probability e = eta_f (1 - P) ~ eta_f; semi-elasticities per pp of
#   the tax rate (Young & Lurie 2025) and the tax-price elasticity of Drukker (2025) are the other conventions.
# Denominator here: the cap-induced change in the state's net-of-tax rate, x_s = log(1 - atr16_s - D_s / 100) - log(1 - atr16_s), with atr16 =
#   federal income tax after credits / AGI + state income tax collections / AGI at TY2016 and D = the 2016->18 lost federal subsidy of
#   designs/exposure_did/19: D_sub (state average, pp of AGI), D_sub / itemizer share 2016 (per itemizer), D_z1 (TAXSIM cap burden of 2016 owner
#   households / income). x < 0 everywhere; NY, CT, CA lose most. The reduced-form coefficient of a log outcome on x in year t is the elasticity
#   with respect to the net-of-tax rate (Kleven et al. 2020 fn 2: the numerator is the reform effect, the denominator the tax change).
# Estimates: (E1) dyads: log(n_od / nonmig_o) ~ i(y, x_d - x_o, ref 2017) | dyad + year, 2016 origin-return weights, SE two-way origin + destination
#   (Moretti & Wilson's form; dx > 0 when the origin lost more); samples all / strict (no 12 among CA NY FL TX) / broad (no dyad with the four);
#   also the realized-rate OLS: lnt_d - lnt_o with lnt = log(1 - atr_fed - eff_stc / 100) time-varying.
#   (E2) states: log out-of-state rate, log in-from-other-state rate, net rate (pp) ~ i(y, x_s) | state + year, 2016-return weights, SE by state.
#   (E3) stocks: log returns (all; AGI >= 200k, 500k, 1m; TY = y) ~ i(y, x_s) | state + year: the stock elasticity, with the realized-rate OLS version.
# Post-period summaries: mean 2018-19 and 2020-22 coefficients minus the 2013-16 mean; the 2x2 Post x x with the three post periods.
#   (E4) the Moretti & Wilson elasticity proper (2026-11-17): in lodds ~ post x dx | dyad + year the coefficient is their eta (the response of
#   the log odds to the cap-induced log change in the net-of-tax differential); the 2SLS version instruments the realised differential
#   lnt_d - lnt_o with post x dx (first stage ~ 1 if the cap is the only differential change); e = eta (1 - P), P = out-of-state move
#   probability of a return (returns-weighted, 2012-2022 pooled, ~ 0.025), their equation (4).
# Outputs: output/designs/exposure_did/c22_elasticities_{treat,series,summary,post2x2,mw}.csv, c22_mw_yearly.csv, c22_elasticities.txt, figures/c22_elasticities.png, c22_mw_yearly.png.
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
source("code/R/paths.R"); source("code/designs/exposure_did/soi_state_panels.R"); OUT <- out_dir("designs/exposure_did"); FIG <- out_dir("designs/exposure_did/figures")
P <- soi_state_panels(); st <- P$st; dy <- P$dy
# ---- treatments in log net-of-tax units
st[, `:=`(x_sub = log(1 - atr16 - D_sub / 100) - log(1 - atr16), x_item = log(1 - atr16 - D_sub / item16 / 100) - log(1 - atr16), x_z1 = log(1 - atr16 - D_z1 / 100) - log(1 - atr16),
          lnt = log(1 - atr_fed - eff_stc / 100), l_rout = log(out / base), l_rin = log(inn / base), r_net = 100 * (out - inn) / base, l_ret = log(ret),
          l_200k = log(n_200k + n_500k + n_1m), l_500k = log(n_500k + n_1m), l_1m = log(n_1m))]
tr <- st[y == 2017, .(s, st, high6, big4, atr16 = round(atr16, 3), item16 = round(item16, 3), D_sub = round(D_sub, 3), D_item = round(D_sub / item16, 2), D_z1 = round(D_z1, 3), x_sub = round(x_sub, 4), x_item = round(x_item, 4), x_z1 = round(x_z1, 4), lnt16 = round(log(1 - atr16), 4))]
fwrite(tr, file.path(OUT, "c22_elasticities_treat.csv"))
xs <- c(x_sub = "x_sub: state-average lost subsidy", x_item = "x_item: per itemizer", x_z1 = "x_z1: TAXSIM owner households")
for (k in names(xs)) { dy <- merge(dy, st[y == 2017, .(o = s, xo = get(k))], by = "o"); dy <- merge(dy, st[y == 2017, .(d = s, xd = get(k))], by = "d"); dy[, (paste0("d", k)) := xd - xo][, c("xo", "xd") := NULL] }
dy <- merge(dy, st[, .(o = s, y, lnt_o = lnt)], by = c("o", "y")); dy <- merge(dy, st[, .(d = s, y, lnt_d = lnt)], by = c("d", "y")); dy[, dlnt := lnt_d - lnt_o]
# ---- E1 dyads
dsmp <- list("all 2,450 dyads" = quote(TRUE), "strict: no dyads among CA NY FL TX" = quote(smp_strict == TRUE), "broad: no dyad with CA NY FL TX" = quote(smp_broad == TRUE))
run_d <- \(x, sname) { d <- dy[eval(dsmp[[sname]])][is.finite(lodds)]; m <- feols(as.formula(sprintf("lodds ~ i(y, d%s, ref = 2017) | dyad + y", x)), d, weights = ~w_o, vcov = ~o + d)
  es_tab(m, list(level = "dyad log-odds", outcome = "lodds", treat = x, sample = sname, n = uniqueN(d$dyad))) }
g <- CJ(x = names(xs), s = names(dsmp), sorted = FALSE); ser <- rbindlist(Map(run_d, g$x, g$s))
ols <- rbindlist(lapply(names(dsmp), \(sname) rbindlist(lapply(list(2012:2022, 2012:2019), \(yy) { d <- dy[eval(dsmp[[sname]])][is.finite(lodds) & y %in% yy]
  m <- feols(lodds ~ dlnt | dyad + y, d, weights = ~w_o, vcov = ~o + d); data.table(sample = sname, years = paste(range(yy), collapse = "-"), b = coef(m), se = se(m), n = nobs(m)) }))))
# ---- E2, E3 states
ys <- c(l_rout = "log out-of-state rate", l_rin = "log in-from-other-state rate", r_net = "net out-migration rate (pp, semi-elasticity)", l_ret = "log returns (stock)", l_200k = "log returns AGI >= 200k (stock)", l_500k = "log returns AGI >= 500k (stock)", l_1m = "log returns AGI >= 1m (stock)")
ssmp <- list("all 50 states" = quote(TRUE), "other 46 (no CA NY FL TX)" = quote(big4 == FALSE))
run_s <- \(k, x, sname) { d <- st[eval(ssmp[[sname]])]; m <- feols(as.formula(sprintf("%s ~ i(y, %s, ref = 2017) | s + y", k, x)), d, weights = ~w, cluster = ~s)
  es_tab(m, list(level = "state", outcome = k, treat = x, sample = sname, n = uniqueN(d$s))) }
g <- CJ(k = names(ys), x = names(xs), s = names(ssmp), sorted = FALSE); ser <- rbind(ser, rbindlist(Map(run_s, g$k, g$x, g$s))); fwrite(ser, file.path(OUT, "c22_elasticities_series.csv"))
sm <- es_summ(ser, c("level", "outcome", "treat", "sample", "n")); fwrite(sm, file.path(OUT, "c22_elasticities_summary.csv"))
ols_s <- rbindlist(lapply(names(ssmp), \(sname) rbindlist(lapply(names(ys)[ys != ys["r_net"]], \(k) rbindlist(lapply(list(2012:2022, 2012:2019), \(yy) { d <- st[eval(ssmp[[sname]])][y %in% yy]
  m <- feols(as.formula(sprintf("%s ~ lnt | s + y", k)), d, weights = ~w, cluster = ~s); data.table(outcome = k, sample = sname, years = paste(range(yy), collapse = "-"), b = coef(m), se = se(m)) }))))))
# ---- 2x2
posts <- list("2019-20" = 2019:2020, "2018-19" = 2018:2019, "2020-22" = 2020:2022)
p2 <- rbind(rbindlist(lapply(names(posts), \(pn) rbindlist(lapply(names(xs), \(x) rbindlist(lapply(names(dsmp), \(sname) { d <- dy[eval(dsmp[[sname]])][is.finite(lodds) & (y <= 2017 | y %in% posts[[pn]])][, post := as.integer(y > 2017)]
  m <- feols(as.formula(sprintf("lodds ~ post:d%s | dyad + y", x)), d, weights = ~w_o, vcov = ~o + d); data.table(level = "dyad log-odds", outcome = "lodds", treat = x, sample = sname, post = pn, b = coef(m), se = se(m)) })))))),
  rbindlist(lapply(names(posts), \(pn) rbindlist(lapply(names(xs), \(x) rbindlist(lapply(names(ssmp), \(sname) rbindlist(lapply(names(ys), \(k) { d <- st[eval(ssmp[[sname]])][y <= 2017 | y %in% posts[[pn]]][, post := as.integer(y > 2017)]
  m <- feols(as.formula(sprintf("%s ~ post:%s | s + y", k, x)), d, weights = ~w, cluster = ~s); data.table(level = "state", outcome = k, treat = x, sample = sname, post = pn, b = coef(m), se = se(m)) })))))))))
fwrite(p2, file.path(OUT, "c22_elasticities_post2x2.csv"))
# ---- E4 Moretti & Wilson elasticity: eta from the 2x2 log-odds regression (reduced form and 2SLS on the realised differential), e = eta (1 - P)
Pbar <- st[, sum(out) / sum(base)]                                                          # returns-weighted out-of-state move probability, 2012-2022
mw <- rbindlist(lapply(names(posts), \(pn) rbindlist(lapply(names(xs), \(x) rbindlist(lapply(names(dsmp), \(sname) {
  d <- dy[eval(dsmp[[sname]])][is.finite(lodds) & is.finite(dlnt) & (y <= 2017 | y %in% posts[[pn]])][, post := as.integer(y > 2017)]; d[, z := post * get(paste0("d", x))]
  rf <- feols(lodds ~ z | dyad + y, d, weights = ~w_o, vcov = ~o + d); fs <- feols(dlnt ~ z | dyad + y, d, weights = ~w_o, vcov = ~o + d)
  iv <- feols(lodds ~ 1 | dyad + y | dlnt ~ z, d, weights = ~w_o, vcov = ~o + d)
  data.table(treat = x, sample = sname, post = pn, eta_rf = coef(rf)[["z"]], se_rf = se(rf)[["z"]], fs = coef(fs)[["z"]], se_fs = se(fs)[["z"]], eta_iv = coef(iv)[["fit_dlnt"]], se_iv = se(iv)[["fit_dlnt"]],
             P = Pbar, e_rf = coef(rf)[["z"]] * (1 - Pbar), e_iv = coef(iv)[["fit_dlnt"]] * (1 - Pbar), dyads = uniqueN(d$dyad), n = nobs(rf)) }))))))
fwrite(mw, file.path(OUT, "c22_elasticities_mw.csv"))
# ---- E5 yearly elasticities e_t = eta_t (1 - P) (2026-11-17): (a) ours, x_sub x year on all dyads (E1); (b1) Diop & Green's Table 7 out-migration
#   coefficients (thousands per dyad per unit dSALT, ref 2001; their year t = our t+1) re-centred on our 2017, divided by their mean dyad flow
#   (1.297k) to get a proportional change and by |k| = the cap-induced log net-of-tax change per unit of SALT17 (slope of x_sub on SALT17 across
#   states, returns-weighted); their post-2018 coefficients are per unit of the halved post-TCJA dSALT, so an adjusted series halves them;
#   (b2) their regressor dSALT17 in the log-odds form, lodds ~ i(y, dSALT17) | dyad + year, converted with |k| and (1 - P).
k <- coef(lm(x_sub ~ salt, st[y == 2017], weights = w))[[2]]                                   # log points of 1 - ATR per unit SALT17 (< 0)
m_dg <- feols(lodds ~ i(y, dsalt17, ref = 2017) | dyad + y, dy[is.finite(lodds)], weights = ~w_o, vcov = ~o + d)
yr <- rbind(ser[level == "dyad log-odds" & treat == "x_sub" & sample == "all 2,450 dyads", .(y, e = b * (1 - Pbar), se = se * (1 - Pbar), series = "(a) ours: x_sub x year, all dyads")],
            es_tab(m_dg)[, .(y, e = b * (1 - Pbar) / (-k), se = se * (1 - Pbar) / (-k), series = "(b2) D&G regressor dSALT17 in the log-odds form")],
            data.table(y = 2012:2020, b = c(-1.503, -0.619, 0.153, -1.086, 0.641, 4.478, 1.165, 16.886, 23.654), se0 = c(4.562, 4.592, 4.440, 4.004, 4.479, 5.415, 4.651, 7.520, 8.195))[
              , .(y, e = (b - b[y == 2017]) / 1.297 / (-k), se = se0 / 1.297 / (-k), series = "(b1) D&G Table 7 out-migration, converted")])
yr <- rbind(yr, yr[series == "(b1) D&G Table 7 out-migration, converted" & y >= 2019][, `:=`(e = e / 2, se = se / 2, series = "(b1') D&G, post coefficients halved (dSALT halves in 2018)")])
yr[, k := k][, P := Pbar]; fwrite(yr[order(series, y)], file.path(OUT, "c22_mw_yearly.csv"))
# ---- text
f <- \(b, s) sprintf("%7.2f (%5.2f)", b, s)
sink(file.path(OUT, "c22_elasticities.txt"), split = TRUE)
cat("Elasticities w.r.t. the net-of-tax rate, SALT cap, SOI state files 2012-2022. Coefficient on x = cap-induced log change in 1 - ATR (x < 0): a log outcome's\n",
    "coefficient is its elasticity w.r.t. the net-of-tax rate (expected: out-migration < 0, in-migration and stocks > 0); the net rate in pp gives a semi-elasticity.\n",
    "Cells: mean 2018-19 coefficient minus mean 2013-16 (SE) | mean 2020-22 minus mean 2013-16 (SE) | pre slope 2012-17 per year | 2018-19 and 2020-22 means as deviations from the 2012-17 linear trend.\n\n", sep = "")
cat("Treatments (TY2016 ATR = federal tax after credits / AGI + state collections / AGI; D in pp of AGI; x in log points):\n")
print(as.data.frame(tr[order(x_sub)][st %in% c("NY", "CT", "CA", "NJ", "MD", "MA", "IL", "PA", "FL", "TX", "WA", "NV", "AK")]), row.names = FALSE)
cat(sprintf("\nAcross the 50 states: SD of x_sub %.4f, x_item %.4f, x_z1 %.4f; NY - FL: x_sub %.4f, x_item %.4f, x_z1 %.4f\n", sd(tr$x_sub), sd(tr$x_item), sd(tr$x_z1),
            tr[st == "NY", x_sub] - tr[st == "FL", x_sub], tr[st == "NY", x_item] - tr[st == "FL", x_item], tr[st == "NY", x_z1] - tr[st == "FL", x_z1]))
cat("\n== E1. Dyad log-odds log(n_od / nonmig_o) on dx = x_d - x_o (Moretti & Wilson form), dyad + year FE, 2016 origin-return weights, SE two-way origin + destination ==\n")
for (x in names(xs)) { cat(sprintf("-- %s\n", xs[x])); print(as.data.frame(sm[level == "dyad log-odds" & treat == x][, .(sample, cell = sprintf("%s | %s | %+.2f | %+.2f | %+.2f", f(d1819, se1819), f(d2022, se2022), slope, dt1819, dt2022))]), row.names = FALSE) }
cat("   realized rates: lodds ~ (lnt_d - lnt_o), dyad + year FE (OLS on all within-dyad variation in the net-of-tax differential):\n"); print(as.data.frame(ols[, .(sample, years, cell = f(b, se))]), row.names = FALSE)
cat("\n== E2-E3. States: y ~ i(y, x_s, ref 2017) | state + year, 2016-return weights, SE by state ==\n")
for (x in names(xs)) { cat(sprintf("\n-- %s\n", xs[x])); w <- sm[level == "state" & treat == x][, cell := sprintf("%s | %s | %+.2f | %+.2f | %+.2f", f(d1819, se1819), f(d2022, se2022), slope, dt1819, dt2022)]
  print(as.data.frame(dcast(w, outcome ~ sample, value.var = "cell")[match(names(ys), outcome)][, outcome := ys[outcome]]), row.names = FALSE) }
cat("\n   realized rates: y ~ lnt_s,t | state + year (OLS):\n"); print(as.data.frame(dcast(ols_s[, cell := f(b, se)], outcome ~ sample + years, value.var = "cell")[match(names(ys)[names(ys) != "r_net"], outcome)][, outcome := ys[outcome]]), row.names = FALSE)
cat("\n== 2x2 Post x x (post = 2019-20 their files | 2018-19 | 2020-22), x_sub ==\n")
print(as.data.frame(dcast(p2[treat == "x_sub"][, cell := f(b, se)], level + outcome + sample ~ post, value.var = "cell")[, outcome := fifelse(outcome == "lodds", "dyad log-odds", ys[outcome])]), row.names = FALSE)
cat(sprintf("\n== E4. Moretti & Wilson elasticity: lodds ~ post x dx | dyad + year (reduced form, eta_rf) and 2SLS of the realised log net-of-tax differential on post x dx (eta_iv); e = eta (1 - P), P = %.4f ==\n", Pbar))
cat("Cells: eta_rf (SE) | first stage (SE) | eta_iv (SE) | e_rf | e_iv. SE two-way origin + destination.\n")
for (x in names(xs)) { cat(sprintf("-- %s\n", xs[x])); print(as.data.frame(dcast(mw[treat == x][, cell := sprintf("%s | %s | %s | %6.2f | %6.2f", f(eta_rf, se_rf), f(fs, se_fs), f(eta_iv, se_iv), e_rf, e_iv)], sample ~ post, value.var = "cell")), row.names = FALSE) }
cat(sprintf("\n== E5. Yearly elasticities e_t = eta_t (1 - P); |k| = %.3f log points of 1 - ATR per unit SALT17; D&G mean flow 1.297k ==\n", -k))
print(as.data.frame(dcast(yr[, cell := sprintf("%6.1f (%4.1f)", e, se)], y ~ series, value.var = "cell")), row.names = FALSE)
cat("\nYear by year, x_sub: dyad log-odds (all / broad) and state log out-rate, log in-rate, log returns >= 200k (all 50):\n")
yy <- rbind(ser[level == "dyad log-odds" & treat == "x_sub" & sample %in% names(dsmp)[c(1, 3)], .(y, k = paste("lodds", sub(":.*", "", sample)), cell = f(b, se))],
            ser[level == "state" & treat == "x_sub" & sample == "all 50 states" & outcome %in% c("l_rout", "l_rin", "l_200k"), .(y, k = outcome, cell = f(b, se))])
print(as.data.frame(dcast(yy, y ~ k, value.var = "cell")), row.names = FALSE)
sink()
pl <- ser[treat == "x_sub" & ((level == "dyad log-odds" & sample %in% names(dsmp)[c(1, 3)]) | (level == "state" & outcome %in% c("l_rout", "l_rin", "l_200k", "l_1m")))]
pl[, panel := fifelse(level == "dyad log-odds", paste("dyad log-odds,", sub(":.*", "", sample)), paste(ys[outcome], ",", sample))]
g <- ggplot(pl, aes(y, b)) + facet_wrap(~ panel, scales = "free_y", ncol = 3, labeller = label_wrap_gen(45)) + annotate("rect", xmin = 2019.5, xmax = 2022.5, ymin = -Inf, ymax = Inf, alpha = .06) +
  geom_hline(yintercept = 0, colour = "grey50") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey60") + geom_ribbon(aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se), alpha = .12, fill = "#2a64a8") + geom_line(colour = "#2a64a8") + geom_point(size = .8, colour = "#2a64a8") +
  scale_x_continuous(breaks = seq(2012, 2022, 2)) + labs(x = "SOI file year / tax year", y = "elasticity w.r.t. the net-of-tax rate (coefficient on x_sub x year, ref 2017); 95% CI", title = "Cap-induced net-of-tax rate change x year: flows (dyad log-odds, state rates) and stocks of returns", subtitle = "x_sub = log(1 - ATR16 - lost subsidy) - log(1 - ATR16), state average") + theme_minimal(base_size = 8)
ggsave(file.path(FIG, "c22_elasticities.png"), g, width = 12, height = 8, dpi = 150, bg = "white")

yr[, series := factor(series, unique(series))]
g2 <- ggplot(yr, aes(y, e, colour = series)) + annotate("rect", xmin = 2019.5, xmax = 2022.5, ymin = -Inf, ymax = Inf, alpha = .06) + geom_hline(yintercept = 0, colour = "grey50") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey60") +
  geom_ribbon(aes(ymin = e - 1.96 * se, ymax = e + 1.96 * se, fill = series), alpha = .1, colour = NA) + geom_line() + geom_point(size = 1) + scale_x_continuous(breaks = 2012:2022) +
  scale_colour_brewer(NULL, palette = "Dark2") + scale_fill_brewer(NULL, palette = "Dark2") + facet_wrap(~ series, scales = "free_y", ncol = 2) +
  labs(x = "SOI file year (second year; Diop & Green label = first year)", y = "elasticity of the o -> d moving probability w.r.t. the net-of-tax differential, ref 2017; 95% CI",
       title = "Yearly Moretti & Wilson elasticities: ours vs Diop & Green", subtitle = sprintf("e_t = eta_t (1 - P), P = %.3f; D&G converted with their mean dyad flow 1.297k and |k| = %.3f log points per unit SALT17", Pbar, -k)) +
  theme_minimal(base_size = 8) + theme(legend.position = "none")
ggsave(file.path(FIG, "c22_mw_yearly.png"), g2, width = 10, height = 6, dpi = 150, bg = "white")
