# Two-way fixed effects regressions of the stock of tax filers by state on the state's tax change (user request 2026-12-09).
# Instead of the flows of scripts 28-29: does the number of filers in a state respond to the change in its effective tax rate?
# Outcomes (SOI Historic Table 2, state x tax year):
#   (a) log returns, all AGI classes;
#   (b) log returns in the top AGI class (AGI of $1,000,000 or more, nominal dollars; the top class of the table since TY2010);
#   (c) top-class returns as a share of all returns, in pp.
# Treatment / instrument: dR_s = r_net(s, 2018) - r_net(s, 2017), the TY2017 -> TY2018 change of the effective state income tax rate
#   after the federal deduction of script 19 (pp of AGI).
# Models, state and year fixed effects throughout:
#   event study   outcome = state + year + sum over years of beta_t x dR_s, beta_2017 = 0 (the reduced form by year);
#   reduced form  outcome = state + year + beta x dR_s x (year >= 2018);
#   2SLS          outcome = state + year + beta x r_net(s, t), r_net(s, t) instrumented by dR_s x (year >= 2018).
# Sample: 50 states (r_net has no DC), tax years 2012-19 (the window of scripts 26-29; the ten AGI classes are the same throughout).
# A tax year's returns are filed in the following year, so TY2017 counts filers by their address in early 2018.
# Weighted by the state's TY2016 returns (project rule for exposure x year regressions) and unweighted. SE clustered by state.
# Second sample (added the same day, user request): without Florida and Texas, whose returns jump by 5.3% and 3.3% in TY2017 (median
#   income-tax state 1.1%) for reasons unrelated to migration from other states. Same models; rows `sample` = "without FL and TX".
# Reference year 2016 (added the same day, user request): the event study with beta_2016 = 0, all 50 states, in two specifications:
#   "base 2016" as above, and "base 2016 + FL, TX shift" with a level shift for Florida and one for Texas from TY2017 on
#   (dummies FL x (year >= 2017) and TX x (year >= 2017)), which absorb the two states' jump in returns in TY2017.
#   Four outcomes: (a)-(c) and (d) log returns in the top two AGI classes together (AGI of $500,000 or more).
#   Two treatments: dR (pp), and dN_s = log((100 - r_net(s, 2018)) / (100 - r_net(s, 2017))), the log change of the net-of-tax rate
#   1 - effective state income tax rate (added the same day, user request; outputs with suffix _ntr). With dN the coefficients of the log
#   outcomes are elasticities of the stock with respect to the net-of-tax rate; for (c) they are reported as pp of returns per 1% change.
# High-AGI outcomes (b) and (d) with dN, 2016 = 0, TY2012-19, in three versions (added the same day, user request): all 50 states; all 50
#   states with the FL, TX shift; without Florida and Texas (48 states). Asks whether the 2017 coefficient depends on the two states.
#   Outputs c30_state_stock_twfe_highagi_fltx.{csv,txt}, figures/c30_state_stock_twfe_highagi_fltx.png.
# Robustness (added the same day, user request) of the dN event study with 2016 = 0 and the FL, TX shift: (1) baseline; (2) Census region
#   (4) x year effects instead of year effects; (3) time-varying state controls: unemployment rate and real GDP growth (BLS LAUS, BEA; from
#   build/soi/13); (4) both. Of that file's other controls, ln population and ln per-capita income are left out because they are close to
#   the outcomes themselves, and house prices because they respond to the cap.
#   The same four specifications also for TY2012-22 (added the same day, user request; outputs with suffix _2022). TY2020-21 are the
#   pandemic years, in which many more people filed (stimulus payments).
# Inputs: data/built/exposure/state_controls.csv (build/soi/13); data/built/soi/ht2_state_bins.csv (build/soi/14); output/designs/exposure_did/c19_net_rate_change_rates.csv (script 19).
# Raw-data check of (a) (added the same day): total returns of three groups of states, each indexed to 2017 = 100: the 9 states without a
#   broad state income tax (script 27's list), and the 41 income-tax states below / at or above their median dR.
# Outputs: output/designs/exposure_did/c30_state_stock_twfe_tax_change.{csv,txt}, c30_state_stock_twfe_pooled.csv,
#   figures/c30_state_stock_twfe_tax_change.png, figures/c30_state_stock_twfe_tax_change_exFLTX.png; c30_state_stock_groups.csv, figures/c30_state_stock_groups.png;
#   c30_state_stock_twfe_ref2016.{csv,txt}, figures/c30_state_stock_twfe_ref2016.png; c30_state_stock_twfe_ref2016_ntr.{csv,txt},
#   figures/c30_state_stock_twfe_ref2016_ntr.png; c30_state_stock_twfe_robust.{csv,txt}, figures/c30_state_stock_twfe_robust.png,
#   and c30_state_stock_twfe_robust_2022.{csv,txt}, figures/c30_state_stock_twfe_robust_2022.png.
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/exposure_did"); FIG <- out_dir("designs/exposure_did/figures")
Y0 <- 2012L; Y1 <- 2019L; REF <- 2017L; TOP <- 1e6
mk <- function(Y1) {   # state x tax year panel Y0..Y1
r <- fread(file.path(OUT, "c19_net_rate_change_rates.csv"))[ty >= Y0 & ty <= Y1, .(st, y = ty, r_net)]
r <- merge(r, dcast(r[y %in% 2017:2018], st ~ y, value.var = "r_net")[, .(st, dR = `2018` - `2017`, dN = log((100 - `2018`) / (100 - `2017`)))], by = "st")
h <- fread(file.path(DATA, "built/soi/ht2_state_bins.csv"))[year >= Y0 & year <= Y1]
stopifnot(h[, .(k = .N, top = max(lo)), by = .(year, area)][, all(k == 10L & top == TOP)])
h <- h[, .(ret = sum(returns), top = sum(returns[lo >= TOP]), top2 = sum(returns[lo >= TOP / 2])), by = .(st = area, y = year)]
e <- merge(r, h, by = c("st", "y")); stopifnot(e[, .N] == 50L * (Y1 - Y0 + 1L), !anyNA(e), e[, all(top > 0)])
e[, `:=`(l_all = log(ret), l_top = log(top), l_top2 = log(top2), sh_top = 100 * top / ret, post = as.integer(y > REF), one = 1)][, w := ret[y == 2016L], by = st]
e[] }
e <- mk(Y1)

OC <- c(`(a) Log returns, all` = "l_all", `(b) Log returns, AGI $1m or more` = "l_top", `(c) Share of returns with AGI $1m or more (pp)` = "sh_top")
SM <- list(`all 50 states` = e, `without FL and TX` = e[!st %in% c("FL", "TX")])
es <- list(); pl <- list()
for (sm in names(SM)) for (oc in names(OC)) for (wn in c("w", "one")) {
  e1 <- SM[[sm]]
  wl <- fifelse(wn == "one", "unweighted", "weighted by 2016 returns"); wf <- as.formula(paste0("~", wn))
  m <- feols(as.formula(sprintf("%s ~ i(y, dR, ref = %d) | st + y", OC[[oc]], REF)), e1, weights = wf, cluster = ~st, notes = FALSE)
  ct <- as.data.table(coeftable(m), keep.rownames = "t")[, .(y = as.integer(sub("y::(\\d+):.*", "\\1", t)), b = Estimate, se = `Std. Error`)]
  es[[paste(sm, oc, wn)]] <- rbind(ct, data.table(y = REF, b = 0, se = 0))[order(y)][, `:=`(sample = sm, outcome = oc, weight = wl)]
  mr <- feols(as.formula(sprintf("%s ~ dR:post | st + y", OC[[oc]])), e1, weights = wf, cluster = ~st, notes = FALSE)
  mi <- feols(as.formula(sprintf("%s ~ 1 | st + y | r_net ~ dR:post", OC[[oc]])), e1, weights = wf, cluster = ~st, notes = FALSE)
  pl[[paste(sm, oc, wn)]] <- data.table(sample = sm, outcome = oc, weight = wl, b_rf = coef(mr)[[1]], se_rf = se(mr)[[1]], b_fs = coef(mi$iv_first_stage$r_net)[[1]], se_fs = se(mi$iv_first_stage$r_net)[[1]],
                                    F_fs = fitstat(mi, "ivwald1")[[1]]$stat, b_iv = coef(mi)[[1]], se_iv = se(mi)[[1]], mean_2017 = e1[y == REF, weighted.mean(get(OC[[oc]]), get(wn))], n_obs = nobs(mr)) }
es <- rbindlist(es); pl <- rbindlist(pl); setcolorder(es, c("sample", "outcome", "weight", "y"))
fwrite(es, file.path(OUT, "c30_state_stock_twfe_tax_change.csv")); fwrite(pl, file.path(OUT, "c30_state_stock_twfe_pooled.csv"))
sink(file.path(OUT, "c30_state_stock_twfe_tax_change.txt"))
cat(sprintf("Stock of tax filers by state (SOI Historic Table 2) on state + year fixed effects and the TY2017 -> TY2018 change of the effective\nstate income tax rate (dR); 50 states, TY%d-%d, reference year %d. dR: mean %.2f pp, SD %.2f, range %.2f to %.2f\n(weighted by 2016 returns: mean %.2f, SD %.2f). SE clustered by state.\nSample \"without FL and TX\": 48 states (dR of FL %.2f, TX %.2f pp).\n\n",
            Y0, Y1, REF, e[y == REF, mean(dR)], e[y == REF, sd(dR)], e[y == REF, min(dR)], e[y == REF, max(dR)], e[y == REF, weighted.mean(dR, w)], e[y == REF, sqrt(weighted.mean((dR - weighted.mean(dR, w))^2, w))], e[y == REF & st == "FL", dR], e[y == REF & st == "TX", dR]))
cat("Event study: b = change in the outcome per pp of dR, relative to 2017 (log points for a and b, pp of returns for c)\n")
print(dcast(es[, .(sample, outcome, weight, y, v = sprintf("%.4f (%.4f)", b, se))], sample + outcome + weight ~ y, value.var = "v"))
cat("\nPooled. rf = coefficient on dR x (year >= 2018); fs = first stage of r_net on dR x (year >= 2018); iv = 2SLS coefficient on r_net; mean_2017 = mean of the outcome in 2017\n")
print(pl[, .(sample, outcome, weight, b_rf = round(b_rf, 4), se_rf = round(se_rf, 4), b_fs = round(b_fs, 3), se_fs = round(se_fs, 3), F_fs = round(F_fs, 1), b_iv = round(b_iv, 4), se_iv = round(se_iv, 4), mean_2017 = round(mean_2017, 3), n_obs)])
sink(); cat(readLines(file.path(OUT, "c30_state_stock_twfe_tax_change.txt")), sep = "\n")

pd <- position_dodge(width = 0.25)
FN <- c(`all 50 states` = "c30_state_stock_twfe_tax_change.png", `without FL and TX` = "c30_state_stock_twfe_tax_change_exFLTX.png")
SL <- c(`all 50 states` = "50 states", `without FL and TX` = "48 states (without Florida and Texas)")
for (sm in names(SM)) {
  g <- es[sample == sm][, `:=`(weight = factor(weight, levels = c("weighted by 2016 returns", "unweighted"), labels = c("Weighted by 2016 returns", "Unweighted")), outcome = factor(outcome, levels = names(OC)))]
  p <- ggplot(g, aes(y, b, colour = weight)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = REF + 0.5, linetype = 2, colour = "grey50") +
    geom_errorbar(aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se), width = 0, linewidth = 0.5, position = pd) + geom_line(linewidth = 0.6, position = pd) + geom_point(size = 1.7, position = pd) +
    facet_wrap(~outcome, nrow = 1, scales = "free_y") + scale_x_continuous(breaks = seq(Y0, Y1, 2L)) +
    scale_colour_manual(values = c(`Weighted by 2016 returns` = "#ef8a62", Unweighted = "#2166ac"), name = NULL) +
    labs(x = "Tax year", y = "Change per pp of the tax rate change", title = paste0("Stock of tax filers and the 2017–18 change in the effective state income tax rate", if (sm == "all 50 states") "" else ", without Florida and Texas"),
         subtitle = sprintf("Outcome on state and year fixed effects and year × the state's change in the effective state income tax rate (after the federal deduction,\nTY2017 to TY2018); 2017 = 0. Log points in (a) and (b), pp of returns in (c). %s. Bars: 95%% CI, clustered by state. Dashed line: SALT cap (TY2018 on).", SL[[sm]])) +
    theme_ptax(9) + theme(plot.subtitle = element_text(size = 7), legend.position = "bottom")
  ggsave(file.path(FIG, FN[[sm]]), p, width = 9.6, height = 4.2, dpi = 200) }

# Raw data: total returns by group of states, 2017 = 100.
NIT <- c("AK", "FL", "NV", "NH", "SD", "TN", "TX", "WA", "WY"); stopifnot(all(NIT %in% e$st))
med <- e[y == REF & !st %in% NIT, median(dR)]
e[, grp := fcase(st %in% NIT, 1L, dR < med, 2L, default = 3L)]
ng <- e[y == REF, .N, keyby = grp]$N
LG <- c(sprintf("No state income tax (%d states)", ng[1]), sprintf("Income tax, change below the median (%d states)", ng[2]), sprintf("Income tax, change at or above the median (%d states)", ng[3]))
gr <- e[, .(states = .N, ret = sum(ret), dR_mean = weighted.mean(dR, w)), keyby = .(grp, y)][, idx := 100 * ret / ret[y == REF], by = grp][, group := factor(LG[grp], levels = LG)]
fwrite(gr[, .(group, y, states, returns = ret, index_2017 = idx, dR_mean)], file.path(OUT, "c30_state_stock_groups.csv"))
cat(sprintf("\nmedian dR among the %d income-tax states: %.2f pp\n", ng[2] + ng[3], med)); print(e[y == REF, .(states = paste(st, collapse = " "), dR_mean = round(weighted.mean(dR, w), 2)), keyby = grp])
print(dcast(gr, group ~ y, value.var = "idx")[, lapply(.SD, function(x) if (is.numeric(x)) round(x, 2) else x)])
p <- ggplot(gr, aes(y, idx, colour = group)) + geom_vline(xintercept = REF + 0.5, linetype = 2, colour = "grey50") + geom_line(linewidth = 0.7) + geom_point(size = 1.6) +
  scale_x_continuous(breaks = Y0:Y1) + scale_colour_manual(values = setNames(c("#1b9e77", "#7570b3", "#d95f02"), LG), name = NULL) + guides(colour = guide_legend(ncol = 1)) +
  labs(x = "Tax year", y = "Returns, 2017 = 100", title = "Number of tax returns by group of states",
       subtitle = sprintf("SOI Historic Table 2, all returns summed over the states of the group. Change: TY2017 to TY2018 change of the effective state income tax rate\nafter the federal deduction; median over the %d income-tax states %.2f pp. Dashed line: SALT cap (TY2018 on).", ng[2] + ng[3], med)) +
  theme_ptax(9) + theme(plot.subtitle = element_text(size = 7), legend.position = "bottom")
ggsave(file.path(FIG, "c30_state_stock_groups.png"), p, width = 7.4, height = 4.8, dpi = 200)

# Reference year 2016, without and with a level shift for Florida and Texas from TY2017 on; all 50 states.
# Treatments: dR (pp of AGI) and dN (log change of the net-of-tax rate).
REF2 <- 2016L
e[, `:=`(fl17 = as.integer(st == "FL" & y >= 2017L), tx17 = as.integer(st == "TX" & y >= 2017L))]
OC2 <- c(OC, `(d) Log returns, AGI $500k or more` = "l_top2")
SP <- c(`base 2016` = "", `base 2016 + FL, TX shift` = " + fl17 + tx17")
SPL <- c(`base 2016` = "Reference year 2016", `base 2016 + FL, TX shift` = "Reference year 2016, level shift for Florida and Texas from 2017")
TR <- list(rate = list(v = "dR", sfx = "", head = "year x dR (pp)", unit = "b (se) per pp of dR (log points for a, b, d; pp of returns for c)",
                       title = "Stock of tax filers and the 2017–18 change in the effective state income tax rate, 2016 = 0",
                       sub = "Outcome on state and year fixed effects and year × the state's change in the effective state income tax rate (after the federal deduction, TY2017 to TY2018).\nChange per pp of the tax rate change, relative to 2016."),
           ntr = list(v = "dN", sfx = "_ntr", head = "year x dN (log change of the net-of-tax rate, 1 - effective state income tax rate)", unit = "b (se): elasticity with respect to the net-of-tax rate for a, b, d; pp of returns per 1% change of the net-of-tax rate for c",
                      title = "Stock of tax filers and the 2017–18 change in the net-of-tax rate, 2016 = 0",
                      sub = "Outcome on state and year fixed effects and year × the state's log change in the net-of-tax rate (1 − effective state income tax rate after the federal deduction),\nTY2017 to TY2018. (a), (b), (d): elasticity with respect to the net-of-tax rate; (c): pp of returns per 1% change. Relative to 2016."))
for (tr in names(TR)) {
  tv <- TR[[tr]]$v; e2 <- list(); p2 <- list(); sh <- list()
  for (sp in names(SP)) for (oc in names(OC2)) for (wn in c("w", "one")) {
    wl <- fifelse(wn == "one", "unweighted", "weighted by 2016 returns"); wf <- as.formula(paste0("~", wn))
    k <- if (tr == "ntr" && OC2[[oc]] == "sh_top") 0.01 else 1   # (c) with dN: per 1% instead of per unit log change
    m <- feols(as.formula(sprintf("%s ~ i(y, %s, ref = %d)%s | st + y", OC2[[oc]], tv, REF2, SP[[sp]])), e, weights = wf, cluster = ~st, notes = FALSE)
    ct <- as.data.table(coeftable(m), keep.rownames = "t")[, .(t, b = Estimate, se = `Std. Error`)]
    e2[[paste(sp, oc, wn)]] <- rbind(ct[grepl("^y::", t), .(y = as.integer(sub("y::(\\d+):.*", "\\1", t)), b = k * b, se = k * se)], data.table(y = REF2, b = 0, se = 0))[order(y)][, `:=`(spec = sp, outcome = oc, weight = wl)]
    if (nzchar(SP[[sp]])) sh[[paste(oc, wn)]] <- ct[!grepl("^y::", t), .(spec = sp, outcome = oc, weight = wl, state = toupper(substr(t, 1, 2)), shift = b, se)]
    mr <- feols(as.formula(sprintf("%s ~ %s:post%s | st + y", OC2[[oc]], tv, SP[[sp]])), e, weights = wf, cluster = ~st, notes = FALSE)
    p2[[paste(sp, oc, wn)]] <- data.table(spec = sp, outcome = oc, weight = wl, b_post = k * coef(mr)[[paste0(tv, ":post")]], se_post = k * se(mr)[[paste0(tv, ":post")]], n_obs = nobs(mr)) }
  e2 <- rbindlist(e2); p2 <- rbindlist(p2); sh <- rbindlist(sh); setcolorder(e2, c("spec", "outcome", "weight", "y"))
  stopifnot(e2[, .N] == 2L * 4L * 2L * (Y1 - Y0 + 1L), !anyNA(e2))
  fwrite(e2, file.path(OUT, sprintf("c30_state_stock_twfe_ref2016%s.csv", TR[[tr]]$sfx)))
  tx <- file.path(OUT, sprintf("c30_state_stock_twfe_ref2016%s.txt", TR[[tr]]$sfx)); sink(tx)
  cat(sprintf("Stock of tax filers by state on state + year fixed effects and %s, reference year %d; 50 states, TY%d-%d; SE clustered by state.\nSpec \"base 2016 + FL, TX shift\": plus FL x (year >= 2017) and TX x (year >= 2017).\n", TR[[tr]]$head, REF2, Y0, Y1))
  cat(sprintf("%s by state: mean %.4f, SD %.4f, range %.4f to %.4f (weighted by 2016 returns: mean %.4f).\n\nEvent study, relative to %d: %s\n", tv, e[y == REF, mean(get(tv))], e[y == REF, sd(get(tv))], e[y == REF, min(get(tv))], e[y == REF, max(get(tv))], e[y == REF, weighted.mean(get(tv), w)], REF2, TR[[tr]]$unit))
  print(dcast(e2[, .(outcome, spec, weight, y, v = sprintf(if (tr == "ntr") "%.2f (%.2f)" else "%.4f (%.4f)", b, se))], outcome + weight + spec ~ y, value.var = "v"))
  cat("\nLevel shifts of Florida and Texas from TY2017 on (log points for a, b, d; pp for c)\n"); print(dcast(sh[, .(outcome, weight, state, v = sprintf("%.4f (%.4f)", shift, se))], outcome + weight ~ state, value.var = "v"))
  cat(sprintf("\nPooled: coefficient on %s x (year >= 2018)\n", tv)); print(dcast(p2[, .(outcome, weight, spec, v = sprintf(if (tr == "ntr") "%.2f (%.2f)" else "%.4f (%.4f)", b_post, se_post))], outcome + weight ~ spec, value.var = "v"))
  sink(); cat(readLines(tx), sep = "\n")

  g <- copy(e2)[, `:=`(weight = factor(weight, levels = c("weighted by 2016 returns", "unweighted"), labels = c("Weighted by 2016 returns", "Unweighted")),
                       outcome = factor(outcome, levels = names(OC2), labels = c("(a) Log returns, all", "(b) Log returns,\nAGI $1m or more", "(c) Share of returns with\nAGI $1m or more (pp)", "(d) Log returns,\nAGI $500k or more")), spec = factor(SPL[spec], levels = SPL))]
  p <- ggplot(g, aes(y, b, colour = weight)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey50") +
    geom_errorbar(aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se), width = 0, linewidth = 0.5, position = pd) + geom_line(linewidth = 0.6, position = pd) + geom_point(size = 1.7, position = pd) +
    facet_grid(outcome ~ spec, scales = "free_y", switch = "y") + scale_x_continuous(breaks = Y0:Y1) +
    scale_colour_manual(values = c(`Weighted by 2016 returns` = "#ef8a62", Unweighted = "#2166ac"), name = NULL) +
    labs(x = "Tax year", y = NULL, title = TR[[tr]]$title,
         subtitle = paste0(TR[[tr]]$sub, " Right: plus Florida × (year ≥ 2017) and Texas × (year ≥ 2017). 50 states.\nBars: 95% CI, clustered by state. Dashed line: SALT cap (TY2018 on).")) +
    theme_ptax(9) + theme(plot.subtitle = element_text(size = 7), legend.position = "bottom", strip.placement = "outside", panel.spacing = unit(0.9, "lines"))
  ggsave(file.path(FIG, sprintf("c30_state_stock_twfe_ref2016%s.png", TR[[tr]]$sfx)), p, width = 9.6, height = 10.2, dpi = 200) }

# Robustness of the dN event study (2016 = 0, FL and TX shift): region x year effects, state controls.
RG <- list(Northeast = c("CT", "ME", "MA", "NH", "RI", "VT", "NJ", "NY", "PA"), Midwest = c("IL", "IN", "MI", "OH", "WI", "IA", "KS", "MN", "MO", "NE", "ND", "SD"),
           South = c("DE", "FL", "GA", "MD", "NC", "SC", "VA", "WV", "AL", "KY", "MS", "TN", "AR", "LA", "OK", "TX"), West = c("AZ", "CO", "ID", "MT", "NV", "NM", "UT", "WY", "AK", "CA", "HI", "OR", "WA"))
rg <- rbindlist(lapply(names(RG), function(n) data.table(st = RG[[n]], reg = n))); stopifnot(rg[, .N] == 50L, !anyDuplicated(rg$st))
ctl <- fread(file.path(DATA, "built/exposure/state_controls.csv"))[, .(st, y = year, unemp, gdp_growth)]
RBY <- c(Y1, 2022L)   # last tax year of the window
for (yend in RBY) { sfx <- if (yend == Y1) "" else sprintf("_%d", yend)
ee <- mk(yend)[, `:=`(fl17 = as.integer(st == "FL" & y >= 2017L), tx17 = as.integer(st == "TX" & y >= 2017L))]
er <- merge(merge(ee, rg, by = "st"), ctl, by = c("st", "y")); stopifnot(er[, .N] == ee[, .N], !anyNA(er[, .(reg, unemp, gdp_growth)]))
RB <- list(`baseline` = c(x = "", fe = "st + y"), `region x year effects` = c(x = "", fe = "st + reg^y"), `controls` = c(x = " + unemp + gdp_growth", fe = "st + y"),
           `region x year effects + controls` = c(x = " + unemp + gdp_growth", fe = "st + reg^y"))
e3 <- list(); p3 <- list()
for (rb in names(RB)) for (oc in names(OC2)) for (wn in c("w", "one")) {
  wl <- fifelse(wn == "one", "unweighted", "weighted by 2016 returns"); wf <- as.formula(paste0("~", wn)); k <- if (OC2[[oc]] == "sh_top") 0.01 else 1
  m <- feols(as.formula(sprintf("%s ~ i(y, dN, ref = %d) + fl17 + tx17%s | %s", OC2[[oc]], REF2, RB[[rb]][["x"]], RB[[rb]][["fe"]])), er, weights = wf, cluster = ~st, notes = FALSE)
  ct <- as.data.table(coeftable(m), keep.rownames = "t")[grepl("^y::", t), .(y = as.integer(sub("y::(\\d+):.*", "\\1", t)), b = k * Estimate, se = k * `Std. Error`)]
  e3[[paste(rb, oc, wn)]] <- rbind(ct, data.table(y = REF2, b = 0, se = 0))[order(y)][, `:=`(spec = rb, outcome = oc, weight = wl)]
  mr <- feols(as.formula(sprintf("%s ~ dN:post + fl17 + tx17%s | %s", OC2[[oc]], RB[[rb]][["x"]], RB[[rb]][["fe"]])), er, weights = wf, cluster = ~st, notes = FALSE)
  p3[[paste(rb, oc, wn)]] <- data.table(spec = rb, outcome = oc, weight = wl, b_post = k * coef(mr)[["dN:post"]], se_post = k * se(mr)[["dN:post"]], n_obs = nobs(mr)) }
e3 <- rbindlist(e3); p3 <- rbindlist(p3); setcolorder(e3, c("spec", "outcome", "weight", "y")); e3[, spec := factor(spec, levels = names(RB))]; p3[, spec := factor(spec, levels = names(RB))]
stopifnot(e3[, .N] == 4L * 4L * 2L * (yend - Y0 + 1L), !anyNA(e3))
fwrite(e3, file.path(OUT, sprintf("c30_state_stock_twfe_robust%s.csv", sfx)))
sink(file.path(OUT, sprintf("c30_state_stock_twfe_robust%s.txt", sfx)))
cat(sprintf("Robustness of the event study of the stock of filers on year x dN (log change of the net-of-tax rate), reference year %d, with FL x (year >= 2017) and TX x (year >= 2017);\n50 states, TY%d-%d; SE clustered by state. Regions: Census (4). Controls: unemployment rate, real GDP growth.\nSD of dN: %.4f overall, %.4f within region (weighted by 2016 returns: %.4f, %.4f).\n\nEvent study, relative to %d: b (se), elasticity for a, b, d; pp of returns per 1%% change of the net-of-tax rate for c\n", REF2, Y0, yend,
            er[y == REF, sd(dN)], copy(er[y == REF])[, r := dN - mean(dN), by = reg][, sd(r)],
            er[y == REF, sqrt(weighted.mean((dN - weighted.mean(dN, w))^2, w))], copy(er[y == REF])[, r := dN - weighted.mean(dN, w), by = reg][, sqrt(weighted.mean(r^2, w))], REF2))
print(dcast(e3[, .(outcome, weight, spec, y, v = sprintf("%.2f (%.2f)", b, se))], outcome + weight + spec ~ y, value.var = "v"))
cat("\nPooled: coefficient on dN x (year >= 2018)\n"); print(dcast(p3[, .(outcome, weight, spec, v = sprintf("%.2f (%.2f)", b_post, se_post))], outcome + weight ~ spec, value.var = "v"))
sink(); cat(readLines(file.path(OUT, sprintf("c30_state_stock_twfe_robust%s.txt", sfx))), sep = "\n")

pd3 <- position_dodge(width = 0.55)
SPC <- c(`baseline` = "Baseline", `region x year effects` = "Region × year effects", `controls` = "Controls", `region x year effects + controls` = "Region × year effects + controls")
g <- copy(e3)[, `:=`(weight = factor(weight, levels = c("weighted by 2016 returns", "unweighted"), labels = c("Weighted by 2016 returns", "Unweighted")),
                     outcome = factor(outcome, levels = names(OC2), labels = c("(a) Log returns, all", "(b) Log returns,\nAGI $1m or more", "(c) Share of returns with\nAGI $1m or more (pp)", "(d) Log returns,\nAGI $500k or more")), spec = factor(SPC[as.character(spec)], levels = SPC))]
p <- ggplot(g, aes(y, b, colour = spec)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey50") +
  geom_errorbar(aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se), width = 0, linewidth = 0.4, position = pd3) + geom_line(linewidth = 0.5, position = pd3) + geom_point(size = 1.4, position = pd3) +
  facet_grid(outcome ~ weight, scales = "free_y", switch = "y") + scale_x_continuous(breaks = if (yend > Y1) seq(Y0, yend, 2L) else Y0:yend) +
  scale_colour_manual(values = setNames(c("grey25", "#1b9e77", "#7570b3", "#d95f02"), SPC), name = NULL) +
  labs(x = "Tax year", y = NULL, title = "Robustness: stock of tax filers and the 2017–18 change in the net-of-tax rate, 2016 = 0",
       subtitle = "Outcome on state and year fixed effects, year × the state's log change in the net-of-tax rate (TY2017 to TY2018), and level shifts for Florida and Texas from 2017.\n(a), (b), (d): elasticity with respect to the net-of-tax rate; (c): pp of returns per 1% change. Region × year effects: four Census regions. Controls: unemployment rate, real GDP growth.\n50 states. Bars: 95% CI, clustered by state. Dashed line: SALT cap (TY2018 on).") +
  theme_ptax(9) + theme(plot.subtitle = element_text(size = 7), legend.position = "bottom", strip.placement = "outside", panel.spacing = unit(0.9, "lines"))
ggsave(file.path(FIG, sprintf("c30_state_stock_twfe_robust%s.png", sfx)), p, width = 9.6, height = 10.2, dpi = 200) }

# High-AGI outcomes, dN, 2016 = 0, TY2012-19: all 50 states / with the FL, TX shift / without Florida and Texas.
VS <- list(`all 50 states` = list(d = e, x = ""), `all 50 states + FL, TX shift` = list(d = e, x = " + fl17 + tx17"), `without FL and TX` = list(d = e[!st %in% c("FL", "TX")], x = ""))
e4 <- list()
for (vs in names(VS)) for (oc in names(OC2)[c(2, 4)]) for (wn in c("w", "one")) {
  wl <- fifelse(wn == "one", "unweighted", "weighted by 2016 returns")
  m <- feols(as.formula(sprintf("%s ~ i(y, dN, ref = %d)%s | st + y", OC2[[oc]], REF2, VS[[vs]]$x)), VS[[vs]]$d, weights = as.formula(paste0("~", wn)), cluster = ~st, notes = FALSE)
  ct <- as.data.table(coeftable(m), keep.rownames = "t")[grepl("^y::", t), .(y = as.integer(sub("y::(\\d+):.*", "\\1", t)), b = Estimate, se = `Std. Error`)]
  e4[[paste(vs, oc, wn)]] <- rbind(ct, data.table(y = REF2, b = 0, se = 0))[order(y)][, `:=`(version = vs, outcome = oc, weight = wl, n_states = VS[[vs]]$d[, uniqueN(st)])] }
e4 <- rbindlist(e4); setcolorder(e4, c("version", "outcome", "weight", "y")); e4[, version := factor(version, levels = names(VS))]
fwrite(e4, file.path(OUT, "c30_state_stock_twfe_highagi_fltx.csv"))
sink(file.path(OUT, "c30_state_stock_twfe_highagi_fltx.txt"))
cat(sprintf("High-AGI returns on state + year fixed effects and year x dN (log change of the net-of-tax rate), reference year %d, TY%d-%d; SE clustered by state.\nb (se): elasticity with respect to the net-of-tax rate, relative to %d.\n", REF2, Y0, Y1, REF2))
print(dcast(e4[, .(outcome, weight, version, y, v = sprintf("%.2f (%.2f)", b, se))], outcome + weight + version ~ y, value.var = "v"))
sink(); cat(readLines(file.path(OUT, "c30_state_stock_twfe_highagi_fltx.txt")), sep = "\n")
VL <- c(`all 50 states` = "All 50 states", `all 50 states + FL, TX shift` = "All 50 states, level shift for\nFlorida and Texas from 2017", `without FL and TX` = "Without Florida and Texas (48 states)")
g <- copy(e4)[, `:=`(weight = factor(weight, levels = c("weighted by 2016 returns", "unweighted"), labels = c("Weighted by 2016 returns", "Unweighted")),
                     outcome = factor(outcome, levels = names(OC2)[c(2, 4)], labels = c("(b) Log returns,\nAGI $1m or more", "(d) Log returns,\nAGI $500k or more")), version = factor(VL[as.character(version)], levels = VL))]
p <- ggplot(g, aes(y, b, colour = weight)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey50") +
  geom_errorbar(aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se), width = 0, linewidth = 0.5, position = pd) + geom_line(linewidth = 0.6, position = pd) + geom_point(size = 1.7, position = pd) +
  facet_grid(outcome ~ version, scales = "free_y", switch = "y") + scale_x_continuous(breaks = seq(Y0, Y1, 2L)) +
  scale_colour_manual(values = c(`Weighted by 2016 returns` = "#ef8a62", Unweighted = "#2166ac"), name = NULL) +
  labs(x = "Tax year", y = NULL, title = "High-income returns and the change in the net-of-tax rate, with and without Florida and Texas",
       subtitle = "Log returns on state and year fixed effects and year × the state's log change in the net-of-tax rate (TY2017 to TY2018); elasticity with respect to the\nnet-of-tax rate, relative to 2016. Bars: 95% CI, clustered by state. Dashed line: SALT cap (TY2018 on).") +
  theme_ptax(9) + theme(plot.subtitle = element_text(size = 7), legend.position = "bottom", strip.placement = "outside", panel.spacing = unit(0.9, "lines"))
ggsave(file.path(FIG, "c30_state_stock_twfe_highagi_fltx.png"), p, width = 10.4, height = 6.2, dpi = 200)
