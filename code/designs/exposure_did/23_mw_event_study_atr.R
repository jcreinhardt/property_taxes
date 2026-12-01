# Moretti & Wilson (2017) event study on the realised TY2017 -> TY2018 change in states' average effective tax rates (2026-11-17).
# log(n_od / nonmig_o) = origin FE + destination FE + dyad FE + year FE + sum_t beta_t 1[y = t] x (D_d - D_o), ref 2017,
#   D_s = log(1 - ATR_s,2018) - log(1 - ATR_s,2017), ATR = federal income tax after credits / AGI (Historic Table 2) + state income tax
#   collections / AGI (build/exposure/07), i.e. the net-of-tax form of their regressor; beta_t is eta_t. 2016 origin-return weights;
#   three-way clustering by origin, destination and state pair. Suppressed dyad-years (n1 < 20) dropped.
# Second specification (user request 2026-11-17): the same without year FE (origin + destination + pair FE only), so the interactions also fit the
#   common year shifts in the log odds; outputs with suffix _noyearfe.
# Third specification (user request 2026-11-17): the first one unweighted, as Moretti & Wilson estimate theirs; outputs with suffix _unweighted.
# Odds in levels (user request 2026-11-17): the same regression with the odds n_od / nonmig_o (per 1,000 stayers) instead of their log; suffix _odds.
# Outputs: output/designs/exposure_did/c23_mw_event_study_atr.csv, c23_mw_event_study_atr.txt, figures/c23_mw_event_study_atr.png, *_noyearfe.*, *_unweighted.*, *_o_vs_d_weights.* (origin-return, destination-return and directed-flow weights side by side; flow = the pair's mean 2012-2016 migrating returns).
# Descriptives (user requests 2026-11-17): histograms of the two outcomes (figures/c23_outcome_histograms.png); binscatters of the 2012-2017 pooled outcomes on the TY2017
#   differential in log net-of-tax rates (c23_binscatter_x17.png) and in the rates themselves, pp (c23_binscatter_datr17.png); fixed-bin binscatters for 2012-14 / 2015-17 /
#   2018-20 (c23_binscatter_datr17_periods.{png,csv}) and the between-period changes of the bin means (c23_binscatter_datr17_period_diffs.{png,csv}).
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
source("code/R/paths.R"); source("code/designs/exposure_did/soi_state_panels.R"); OUT <- out_dir("designs/exposure_did"); FIG <- out_dir("designs/exposure_did/figures")
P <- soi_state_panels(); st <- P$st; dy <- P$dy
st[, atr := atr_fed + eff_stc / 100]
tr <- merge(st[y == 2017, .(s, st, atr17 = atr)], st[y == 2018, .(s, atr18 = atr)], by = "s")[, D := log(1 - atr18) - log(1 - atr17)]
dy <- merge(dy, tr[, .(o = s, D_o = D)], by = "o"); dy <- merge(dy, tr[, .(d = s, D_d = D)], by = "d"); dy[, dx := D_d - D_o]
d <- dy[is.finite(lodds)]
m <- feols(lodds ~ i(y, dx, ref = 2017) | o + d + dyad + y, d, weights = ~w_o, vcov = ~o + d + dyad)
es <- es_tab(m)[, `:=`(treat = "D_d - D_o, D = log(1 - ATR18) - log(1 - ATR17)", n_dyads = uniqueN(d$dyad), n = nobs(m))]
fwrite(es, file.path(OUT, "c23_mw_event_study_atr.csv"))
sink(file.path(OUT, "c23_mw_event_study_atr.txt"))
cat("Moretti & Wilson event study: lodds ~ i(y, D_d - D_o, ref 2017) | o + d + dyad + y, weights 2016 origin returns, cluster o + d + dyad\n")
cat("D_s = log(1 - ATR_s,2018) - log(1 - ATR_s,2017); ATR = fed tax after credits / AGI + state income tax / AGI\n\n")
print(tr[order(D), .(st, atr17 = round(atr17, 4), atr18 = round(atr18, 4), D = round(D, 4))], nrows = 60)
cat("\nSD of D across states (2016-return weighted):", round(sqrt(Hmisc_wtd_var <- with(merge(tr, st[y == 2016, .(s, w)], by = "s"), sum(w * (D - weighted.mean(D, w))^2) / sum(w))), 4), "\n\n")
print(summary(m)); print(es)
cat("\nSame point estimates, SE clustered two-way o + d (for comparison):\n"); print(es_tab(feols(lodds ~ i(y, dx, ref = 2017) | o + d + dyad + y, d, weights = ~w_o, vcov = ~o + d)))
sink()
g <- ggplot(es, aes(y, b)) + annotate("rect", xmin = 2019.5, xmax = 2022.5, ymin = -Inf, ymax = Inf, alpha = .06) + geom_hline(yintercept = 0, colour = "grey50") +
  geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey60") + geom_ribbon(aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se), alpha = .15) + geom_line() + geom_point() +
  scale_x_continuous(breaks = 2012:2022) + labs(x = "SOI file year (moves during the year; ref 2017)", y = expression(eta[t]),
  title = "Log odds of moving o -> d vs staying, on the TY2017 -> TY2018 change in the net-of-tax rate, destination minus origin",
  subtitle = "Origin, destination, pair and year FE; 2016 origin-return weights; 95% bands from three-way clustering (origin, destination, pair). Shaded: COVID files.") + theme_minimal(base_size = 11)
ggsave(file.path(FIG, "c23_mw_event_study_atr.png"), g, width = 9, height = 5, dpi = 150)
# ---- without year FE
m2 <- feols(lodds ~ i(y, dx, ref = 2017) | o + d + dyad, d, weights = ~w_o, vcov = ~o + d + dyad)
es2 <- es_tab(m2)[, `:=`(treat = "D_d - D_o, D = log(1 - ATR18) - log(1 - ATR17)", fe = "o + d + dyad (no year FE)", n = nobs(m2))]
fwrite(es2, file.path(OUT, "c23_mw_event_study_atr_noyearfe.csv"))
sink(file.path(OUT, "c23_mw_event_study_atr_noyearfe.txt")); cat("Same regression without year FE: lodds ~ i(y, dx, ref 2017) | o + d + dyad, weights 2016 origin returns, cluster o + d + dyad\n\n"); print(summary(m2)); print(es2); sink()
g2 <- g + es2 + labs(subtitle = "Origin, destination and pair FE, no year FE; 2016 origin-return weights; 95% bands from three-way clustering (origin, destination, pair). Shaded: COVID files.")
ggsave(file.path(FIG, "c23_mw_event_study_atr_noyearfe.png"), g2, width = 9, height = 5, dpi = 150)
# ---- unweighted (Moretti & Wilson)
m3 <- feols(lodds ~ i(y, dx, ref = 2017) | o + d + dyad + y, d, vcov = ~o + d + dyad)
es3 <- es_tab(m3)[, `:=`(treat = "D_d - D_o, D = log(1 - ATR18) - log(1 - ATR17)", fe = "o + d + dyad + y, unweighted", n = nobs(m3))]
fwrite(es3, file.path(OUT, "c23_mw_event_study_atr_unweighted.csv"))
sink(file.path(OUT, "c23_mw_event_study_atr_unweighted.txt")); cat("Unweighted: lodds ~ i(y, dx, ref 2017) | o + d + dyad + y, cluster o + d + dyad\n\n"); print(summary(m3)); print(es3); sink()
g3 <- g + es3 + labs(subtitle = "Origin, destination, pair and year FE; unweighted (as Moretti & Wilson); 95% bands from three-way clustering (origin, destination, pair). Shaded: COVID files.")
ggsave(file.path(FIG, "c23_mw_event_study_atr_unweighted.png"), g3, width = 9, height = 5, dpi = 150)
cat("done\n")
# ---- origin- vs destination-return weights (user request 2026-11-17)
d <- merge(d, st[y == 2016, .(d = s, w_d = base)], by = "d")
m4 <- feols(lodds ~ i(y, dx, ref = 2017) | o + d + dyad + y, d, weights = ~w_d, vcov = ~o + d + dyad)
d <- merge(d, d[y %in% 2012:2016, .(n_pre = mean(n1)), by = .(o, d)], by = c("o", "d"))
m5 <- feols(lodds ~ i(y, dx, ref = 2017) | o + d + dyad + y, d, weights = ~n_pre, vcov = ~o + d + dyad)
es4 <- rbind(es[, .(y, b, se, weights = "2016 origin returns (w_o)")], es_tab(m4)[, .(y, b, se, weights = "2016 destination returns (w_d)")],
             es_tab(m5)[, .(y, b, se, weights = "returns migrating o -> d, mean 2012-16 (n_od)")])[, weights := factor(weights, unique(weights))]
fwrite(es4, file.path(OUT, "c23_mw_event_study_atr_o_vs_d_weights.csv"))
g4 <- ggplot(es4, aes(y, b)) + facet_wrap(~ weights) + annotate("rect", xmin = 2019.5, xmax = 2022.5, ymin = -Inf, ymax = Inf, alpha = .06) + geom_hline(yintercept = 0, colour = "grey50") +
  geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey60") + geom_ribbon(aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se), alpha = .15) + geom_line() + geom_point() +
  scale_x_continuous(breaks = 2012:2022) + labs(x = "SOI file year (ref 2017)", y = expression(eta[t]), title = "Log odds of moving o -> d vs staying, on 1[y = t] x (D_d - D_o): origin-return, destination-return and flow weights",
  subtitle = "Origin, destination, pair and year FE; 95% bands from three-way clustering (origin, destination, pair). Shaded: COVID files.") + theme_minimal(base_size = 11) + theme(axis.text.x = element_text(angle = 90, vjust = .5))
ggsave(file.path(FIG, "c23_mw_event_study_atr_o_vs_d_weights.png"), g4, width = 12, height = 4.5, dpi = 150)
# ---- odds in levels (per 1,000 non-migrants of the origin), same FE, weights and clustering as the headline
d[, odds := 1e3 * n1 / nonmig_o]
m6 <- feols(odds ~ i(y, dx, ref = 2017) | o + d + dyad + y, d, weights = ~w_o, vcov = ~o + d + dyad)
es6 <- es_tab(m6)[, `:=`(outcome = "odds per 1,000 stayers", mean_odds_w = d[, weighted.mean(odds, w_o)], mean_odds = d[, mean(odds)], median_odds = d[, median(odds)])]
fwrite(es6, file.path(OUT, "c23_mw_event_study_atr_odds.csv"))
sink(file.path(OUT, "c23_mw_event_study_atr_odds.txt")); cat("Odds in levels: 1000 n_od / nonmig_o ~ i(y, dx, ref 2017) | o + d + dyad + y, weights 2016 origin returns, cluster o + d + dyad\n")
cat("odds per 1,000 stayers: w_o-weighted mean", round(es6$mean_odds_w[1], 3), " mean", round(es6$mean_odds[1], 3), " median", round(es6$median_odds[1], 3), " p90", round(d[, quantile(odds, .9)], 2), " max", round(max(d$odds), 1), "\n\n"); print(summary(m6)); print(es6[, .(y, b, se)]); sink()
g6 <- g + es6 + labs(y = "coefficient (odds per 1,000 stayers, per unit of D_d - D_o)", title = "Odds of moving o -> d vs staying (per 1,000 stayers), on 1[y = t] x (D_d - D_o)",
  subtitle = "Origin, destination, pair and year FE; 2016 origin-return weights; 95% bands from three-way clustering (origin, destination, pair). Shaded: COVID files.")
ggsave(file.path(FIG, "c23_mw_event_study_atr_odds.png"), g6, width = 9, height = 5, dpi = 150)
# ---- distributions of the two outcomes (user request 2026-11-17)
h <- rbind(d[, .(outcome = "(a) log odds  log(n_od / nonmig_o)", v = lodds)], d[, .(outcome = "(b) odds per 1,000 stayers  1000 n_od / nonmig_o", v = odds)])
gh <- ggplot(h, aes(v)) + facet_wrap(~ outcome, scales = "free", ncol = 2) + geom_histogram(bins = 80, fill = "grey40") +
  labs(x = NULL, y = "dyad-years", title = "Distribution of the outcomes over dyad-years, 2012-2022 (2,450 directed state pairs)", subtitle = sprintf("log odds: mean %.2f, SD %.2f; odds per 1,000: mean %.2f, median %.2f, p90 %.2f, max %.1f", mean(d$lodds), sd(d$lodds), mean(d$odds), median(d$odds), quantile(d$odds, .9), max(d$odds))) + theme_minimal(base_size = 11)
ggsave(file.path(FIG, "c23_outcome_histograms.png"), gh, width = 11, height = 4.2, dpi = 150)
# ---- binscatters (user request 2026-11-17): outcomes pooled over the 2012-2017 files against the TY2017 net-of-tax differential
#   x17 = log(1 - ATR_d,2017) - log(1 - ATR_o,2017); 20 equal-count bins, unweighted, with the pooled OLS line; second figure with the
#   differential in the rates themselves, ATR_d,2017 - ATR_o,2017 in pp (c23_binscatter_datr17.png)
d <- merge(d, tr[, .(o = s, l17_o = log(1 - atr17))], by = "o"); d <- merge(d, tr[, .(d = s, l17_d = log(1 - atr17))], by = "d"); d[, x17 := l17_d - l17_o]
pre <- d[y <= 2017]; pre[, bin := cut(x17, quantile(x17, seq(0, 1, .05)), include.lowest = TRUE, labels = FALSE)]
bs <- rbind(pre[, .(outcome = "(a) log odds, 2012-2017 pooled", x = mean(x17), y = mean(lodds)), by = bin], pre[, .(outcome = "(b) odds per 1,000 stayers, 2012-2017 pooled", x = mean(x17), y = mean(odds)), by = bin])
sl <- rbind(data.table(outcome = "(a) log odds, 2012-2017 pooled", t(coef(lm(lodds ~ x17, pre)))), data.table(outcome = "(b) odds per 1,000 stayers, 2012-2017 pooled", t(coef(lm(odds ~ x17, pre))))); setnames(sl, 2:3, c("a", "b"))
gb <- ggplot(bs, aes(x, y)) + facet_wrap(~ outcome, scales = "free_y") + geom_abline(data = sl, aes(intercept = a, slope = b), colour = "grey50") + geom_point(size = 2) +
  labs(x = "TY2017 net-of-tax differential  log(1 - ATR_d) - log(1 - ATR_o)", y = NULL, title = "Binscatter of the outcomes on the 2017 tax differential (20 bins, dyad-years 2012-2017)",
       subtitle = sprintf("OLS slopes: log odds %.1f (eta of the cross-section), odds per 1,000 %.1f", sl$b[1], sl$b[2])) + theme_minimal(base_size = 11)
ggsave(file.path(FIG, "c23_binscatter_x17.png"), gb, width = 11, height = 4.5, dpi = 150)
d <- merge(d, tr[, .(o = s, atr17_o = atr17)], by = "o"); d <- merge(d, tr[, .(d = s, atr17_d = atr17)], by = "d"); d[, datr17 := 100 * (atr17_d - atr17_o)]
pre <- d[y <= 2017]; pre[, bin := cut(datr17, quantile(datr17, seq(0, 1, .05)), include.lowest = TRUE, labels = FALSE)]
bs <- rbind(pre[, .(outcome = "(a) log odds, 2012-2017 pooled", x = mean(datr17), y = mean(lodds)), by = bin], pre[, .(outcome = "(b) odds per 1,000 stayers, 2012-2017 pooled", x = mean(datr17), y = mean(odds)), by = bin])
sl <- rbind(data.table(outcome = "(a) log odds, 2012-2017 pooled", t(coef(lm(lodds ~ datr17, pre)))), data.table(outcome = "(b) odds per 1,000 stayers, 2012-2017 pooled", t(coef(lm(odds ~ datr17, pre))))); setnames(sl, 2:3, c("a", "b"))
gb2 <- ggplot(bs, aes(x, y)) + facet_wrap(~ outcome, scales = "free_y") + geom_abline(data = sl, aes(intercept = a, slope = b), colour = "grey50") + geom_point(size = 2) +
  labs(x = "TY2017 average effective tax rate differential, ATR_d - ATR_o (percentage points)", y = NULL, title = "Binscatter of the outcomes on the 2017 tax-rate differential (20 bins, dyad-years 2012-2017)",
       subtitle = sprintf("OLS slopes per pp: log odds %.3f, odds per 1,000 %.3f", sl$b[1], sl$b[2])) + theme_minimal(base_size = 11)
ggsave(file.path(FIG, "c23_binscatter_datr17.png"), gb2, width = 11, height = 4.5, dpi = 150)
cat("slopes per pp:", round(sl$b, 4), "\n")
# ---- fixed bins, three periods 2012-14 / 2015-17 / 2018-20 overlaid (user request 2026-11-17): 20 equal-count bins of the TY2017 pp differential defined once on all dyad-years
d[, bin := cut(datr17, quantile(datr17, seq(0, 1, .05)), include.lowest = TRUE, labels = FALSE)]; d[, period := fifelse(y <= 2014, "2012-2014", fifelse(y <= 2017, "2015-2017", fifelse(y <= 2020, "2018-2020", "2021-2022")))]
bs <- d[period != "2021-2022", .(x = mean(datr17), `(a) log odds` = mean(lodds), `(b) odds per 1,000 stayers` = mean(odds)), by = .(bin, period)]
bs <- melt(bs, id.vars = c("bin", "period", "x"), variable.name = "outcome", value.name = "y")
gb3 <- ggplot(bs, aes(x, y, colour = period, shape = period)) + facet_wrap(~ outcome, scales = "free_y") + geom_point(size = 2) +
  labs(x = "TY2017 average effective tax rate differential, ATR_d - ATR_o (percentage points)", y = NULL, colour = NULL, shape = NULL,
       title = "Binscatter with fixed bins: 2012-2014, 2015-2017, 2018-2020 (20 equal-count bins of the TY2017 differential, same pairs in every period)") + theme_minimal(base_size = 11) + theme(legend.position = "bottom")
ggsave(file.path(FIG, "c23_binscatter_datr17_periods.png"), gb3, width = 11, height = 4.8, dpi = 150)
fwrite(bs, file.path(OUT, "c23_binscatter_datr17_periods.csv"))
# ---- period differences of the bin means (user request 2026-11-17): (2015-17) - (2012-14) and (2018-20) - (2015-17)
w <- dcast(bs, bin + outcome ~ period, value.var = "y"); w <- merge(w, unique(bs[period == "2012-2014", .(bin, x)]), by = "bin")
df <- rbind(w[, .(bin, outcome, x, diff = "(2015-2017) - (2012-2014)", dy = `2015-2017` - `2012-2014`)], w[, .(bin, outcome, x, diff = "(2018-2020) - (2015-2017)", dy = `2018-2020` - `2015-2017`)])
gb4 <- ggplot(df, aes(x, dy, colour = diff, shape = diff)) + facet_wrap(~ outcome, scales = "free_y") + geom_hline(yintercept = 0, colour = "grey50") + geom_point(size = 2) +
  labs(x = "TY2017 average effective tax rate differential, ATR_d - ATR_o (percentage points)", y = "change in the bin mean", colour = NULL, shape = NULL,
       title = "Changes in the fixed-bin means between periods") + theme_minimal(base_size = 11) + theme(legend.position = "bottom")
ggsave(file.path(FIG, "c23_binscatter_datr17_period_diffs.png"), gb4, width = 11, height = 4.8, dpi = 150)
fwrite(df, file.path(OUT, "c23_binscatter_datr17_period_diffs.csv"))
