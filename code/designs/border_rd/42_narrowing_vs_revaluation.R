# Does the post-2017 narrowing of the effective-rate gap at state borders (39-41: -0.2 to -0.3 pp by 2020-24, through prices
# and assessment ratios, bills and nominal rates flat) reverse when the higher-rate side revalues? Under the appraisal-lag
# reading the rolls lagged a relative price rise on the high side, so bill / price fell there and should jump back when the
# high side's assessing unit revalues; under a genuine rate response the narrowing persists whether or not it revalues.
# Revaluation events: county-wide steps from assessment_lag/03 (a03_county_years.csv: the county's median tract moves its roll
# AV per parcel by > 5%; regime annual = median tract moves > 1% in >= 90% of years, cyclical = some step, rarely = none in
# 2013-24) and, for the town-assessing states (CT, MA, ME, NH, NJ, NY, RI, VT, MI, WI), the tract's own > 5% step from
# kpanel/roll_tract_* (the "assessing-unit" definition; county-wide elsewhere). Border tracts of tb_build.R (own-state
# assignment), CoreLogic tract-year outcomes of yr_panels.R as within-tract changes since 2017.
#   A. event study around every step of the tract's own unit (distributed lag, k = -3..+3, end bins = counts of steps 3+ years
#      away, ref k = -1), by side, with tract and pair x year FE, equal pair-year weights, SE by county; non-annual counties.
#   B. the same around the FIRST step after 2017 (never-stepped tracts as controls).
#   C. yearly border RDs of the change since 2017 (local linear in signed distance, triangular kernel, h = 15 / 30, pair x year
#      FE, equal pair weights, SE by county; the estimator of 40) with the high side split by: regime; stepped 2018-24 or not
#      (county-wide and unit definitions, non-annual counties; all pairs and the pairs whose high side has both groups);
#      years since the last step as of 2024; first-step cohort.
#   D. sizes: mean narrowing 2018-19 and 2020-24 by group with contrasts, share of high-side tracts per group, and the
#      reversal after the first step (delta at tau-1 vs tau..tau+1 from the cohort series).
# Outputs output/designs/border_rd/c54_*.csv, c54_narrowing_vs_revaluation.txt, figures/c54_event_study.png, c54_group_series.png.
source("code/designs/border_rd/tb_build.R")
source("code/designs/border_rd/yr_panels.R")
t0 <- Sys.time(); PFX <- "c54"; HS2 <- c(15, 30); YS <- 2013:2024
TOWN <- c("09", "23", "25", "26", "33", "34", "36", "44", "50", "55")   # town / municipal assessing: CT ME MA MI NH NJ NY RI VT WI (as assessment_lag/03)
OUTS <- c(lratio = "log median assessment ratio", eff = "effective tax rate, pp", leff = "log effective tax rate", lbill = "log tax bill per parcel", lnom = "log nominal rate (bill / AV)", lp50 = "log median sale price", lav = "log assessed value per parcel")
# ---- 1. steps: county-wide (a03) and the tract's own (roll_tract, same rule as assessment_lag/03)
cy <- fread(file.path(OUTPUT, "designs/assessment_lag/a03_county_years.csv"), colClasses = c(fips = "character", st = "character"))
reg <- cy[, .(years_c = .N, steps_c = sum(step), annual = mean(move1) >= 0.9, steps_post_c = sum(step & y >= 2018),
              first_post_c = if (any(step & y >= 2018)) min(y[step & y >= 2018]) else NA_integer_, last_c = if (any(step)) max(y[step]) else NA_integer_), by = .(fips)]
reg[, regime := fifelse(annual, "annual", fifelse(steps_c == 0, "rarely", "cyclical"))]
tr <- s[, .(tract, pair, high, sd_mi, cty, st = substr(cty, 1, 2), pop)]
tr <- merge(tr, reg[, .(cty = fips, regime, years_c, steps_c, steps_post_c, first_post_c, last_c)], by = "cty", all.x = TRUE)
rt <- dq(sprintf("SELECT tract, y, n, av FROM read_parquet('%s/data/built/corelogic/kpanel/roll_tract_*.parquet') WHERE res AND n >= 100 AND av > 0", ROOT))[tract %in% tr$tract]
setorder(rt, tract, y); rt[, `:=`(dlav = log(av / n) - shift(log(av / n)), dln = log(n) - shift(log(n)), cont = y - shift(y) == 1), by = tract]
rt <- rt[cont == TRUE & abs(dln) < 0.1 & is.finite(dlav)][, tstep := abs(dlav) > 0.05]
tt <- rt[, .(years_t = .N, steps_t = sum(tstep), steps_post_t = sum(tstep & y >= 2018), first_post_t = if (any(tstep & y >= 2018)) min(y[tstep & y >= 2018]) else NA_integer_, last_t = if (any(tstep)) max(y[tstep]) else NA_integer_), by = tract]
tr <- merge(tr, tt, by = "tract", all.x = TRUE); tr[, town := st %in% TOWN]
tr[, `:=`(steps_post_u = fifelse(town, steps_post_t, steps_post_c), first_post_u = fifelse(town, first_post_t, first_post_c), last_u = fifelse(town, last_t, last_c), has_u = fifelse(town, !is.na(years_t), !is.na(regime)))]
ysl <- function(last) fifelse(is.na(last), "none since 2013", fifelse(2024 - last <= 1, "0-1", fifelse(2024 - last <= 3, "2-3", "4+")))
tr[, `:=`(ysl24_c = ysl(last_c), ysl24_u = ysl(last_u))]
# step panel, tract x year 2013-2024: county step (NA where the county-year is not in a03: < 10 tracts that year, upstate NY 2019), own step
SP <- merge(CJ(tract = tr$tract, y = YS), tr[, .(tract, cty, town, regime, has_u)], by = "tract")
SP <- merge(SP, cy[, .(cty = fips, y, step_c = step, med_c = med)], by = c("cty", "y"), all.x = TRUE)
SP <- merge(SP, rt[, .(tract, y, step_t = tstep, dlav_t = dlav)], by = c("tract", "y"), all.x = TRUE)
SP[, step_u := fifelse(town, step_t, step_c)]
cat(sprintf("tracts within 30 mi %d; county in a03 %d (%.0f%%); own-tract roll series %d; NY county-years in a03 2019: %d, 2020: %d (upstate NY roll missing in 2019)\n",
            nrow(tr), sum(!is.na(tr$regime)), 100 * mean(!is.na(tr$regime)), sum(!is.na(tr$years_t)), cy[st == "36" & y == 2019, .N], cy[st == "36" & y == 2020, .N]))
# distributed-lag dummies per definition: D_k = step at t - k (k = -2..2), D_p3 = number of steps 3+ years before t, D_m3 = 3+ years after t (ref k = -1 omitted)
lagdum <- function(S, v) { setorder(S, tract, y); z <- S[, { st0 <- fifelse(is.na(get(v)), 0, as.numeric(get(v))); cs <- cumsum(st0); rc <- rev(cumsum(rev(st0)))
  .(y = y, D_m3 = shift(rc, -3, fill = 0), D_m2 = shift(st0, -2, fill = 0), D_0 = st0, D_1 = shift(st0, 1, fill = 0), D_2 = shift(st0, 2, fill = 0), D_p3 = shift(cs, 3, fill = 0)) }, by = tract]; z }
DL <- list(county = lagdum(SP[!is.na(regime)], "step_c"), unit = lagdum(SP[has_u == TRUE], "step_u"))
# first post-2017 step: event time bins (ref -1), never-stepped = all zero
firstdum <- function(v) { z <- merge(CJ(tract = tr$tract, y = YS), tr[, .(tract, tau = get(v))], by = "tract"); z[, k := y - tau]
  z[, `:=`(D_m3 = as.numeric(!is.na(k) & k <= -3), D_m2 = as.numeric(!is.na(k) & k == -2), D_0 = as.numeric(!is.na(k) & k == 0), D_1 = as.numeric(!is.na(k) & k == 1), D_2 = as.numeric(!is.na(k) & k == 2), D_p3 = as.numeric(!is.na(k) & k >= 3))]; z[, .(tract, y, D_m3, D_m2, D_0, D_1, D_2, D_p3)] }
FD <- list(county = firstdum("first_post_c")[tract %in% tr[!is.na(regime), tract]], unit = firstdum("first_post_u")[tract %in% tr[has_u == TRUE, tract]])
# ---- 2. outcomes: within-tract change since 2017 of the CoreLogic tract-year series
P <- cl[tract %in% tr$tract & y >= 2012, .(tract, y, lratio, eff, leff = lg(eff), lbill, lnom, lp50, lav)]
for (k in names(OUTS)) P[, (k) := get(k) - get(k)[y == REF][1], by = tract]
P <- merge(P, tr, by = "tract"); P[, low := 1 - high]
# ---- A / B. event studies by side: tract + pair x year FE, equal pair-year weights, SE by county; non-annual counties (main) and all
KS <- c("D_m3", "D_m2", "D_0", "D_1", "D_2", "D_p3"); KLAB <- c(D_m3 = -3, D_m2 = -2, D_0 = 0, D_1 = 1, D_2 = 2, D_p3 = 3)
fit_es <- function(D, dv) { D <- D[is.finite(get(dv)) & abs(sd_mi) <= 15]; if (nrow(D) < 500) return(NULL); D[, w := 1 / .N, by = .(pair, y)]
  f <- as.formula(sprintf("%s ~ %s | tract + pair^y", dv, paste(c(paste0(KS, ":high"), paste0(KS, ":low")), collapse = " + ")))
  m <- feols(f, D, weights = ~w, cluster = ~cty); ct <- as.data.table(coeftable(m), keep.rownames = "term")
  ct[, `:=`(side = fifelse(grepl("high", term), "high", "low"), k = KLAB[regmatches(term, regexpr("D_(m3|m2|0|1|2|p3)", term))])]   # R names the interaction high:D_m2 once high has appeared
  ct[, .(side, k, est = Estimate, se = `Std. Error`, n = nobs(m), n_tracts = uniqueN(D$tract), n_pairs = uniqueN(D$pair), n_events_high = D[high == 1 & y > 2013, sum(D_0 > 0)], n_events_low = D[high == 0 & y > 2013, sum(D_0 > 0)])] }   # events = tract-years at k = 0
ES <- list()
for (def in c("county", "unit")) for (ev in c("all steps", "first step after 2017")) for (smp in c("non-annual counties", "all counties")) {
  dd <- if (ev == "all steps") DL[[def]] else FD[[def]]
  D0 <- merge(P[if (smp == "non-annual counties") regime != "annual" else !is.na(regime)], dd, by = c("tract", "y"))
  for (k in names(OUTS)) { r <- fit_es(D0, k); if (!is.null(r)) ES[[length(ES) + 1]] <- cbind(data.table(definition = def, events = ev, sample = smp, outcome = k, label = OUTS[k]), r) } }
ES <- rbindlist(ES); fwrite(ES, file.path(OUT, sprintf("%s_event_study.csv", PFX))); cat("event studies done:", format(Sys.time() - t0), "\n")
# ---- C. yearly RDs of the change since 2017 by high-side group (local linear, triangular kernel, pair x year FE, equal pair weights, SE by county)
GROUPINGS <- list(
  list(name = "regime (county-wide steps)", def = "county", g = quote(regime), sub = quote(!is.na(regime))),
  list(name = "county-wide step 2018-24, non-annual", def = "county", g = quote(fifelse(steps_post_c > 0, "stepped 2018-24", "no step 2018-24")), sub = quote(regime != "annual")),
  list(name = "assessing-unit step 2018-24, non-annual", def = "unit", g = quote(fifelse(steps_post_u > 0, "stepped 2018-24", "no step 2018-24")), sub = quote(regime != "annual" & has_u)),
  list(name = "years since last county-wide step as of 2024, non-annual", def = "county", g = quote(ysl24_c), sub = quote(regime != "annual")),
  list(name = "years since last unit step as of 2024, non-annual", def = "unit", g = quote(ysl24_u), sub = quote(regime != "annual" & has_u)),
  list(name = "first county-wide step after 2017 (cohort), non-annual", def = "county", g = quote(fifelse(is.na(first_post_c), "never", as.character(first_post_c))), sub = quote(regime != "annual")),
  list(name = "first unit step after 2017 (cohort), non-annual", def = "unit", g = quote(fifelse(is.na(first_post_u), "never", as.character(first_post_u))), sub = quote(regime != "annual" & has_u)))
fit_grp <- function(D, dv, h) { D <- D[abs(sd_mi) <= h & is.finite(get(dv)) & y != REF]; D[, kw := 1 - abs(sd_mi) / h]; D[, w := kw / sum(kw), by = .(pair, y)]
  G <- sort(unique(D[high == 1 & !is.na(grp), grp])); gid <- setNames(paste0("g", seq_along(G)), G)
  for (g in G) { D[, (gid[g]) := as.numeric(high == 1 & !is.na(grp) & grp == g)]; D[, (paste0(gid[g], "s")) := get(gid[g]) * sd_mi] }
  f <- as.formula(sprintf("%s ~ %s + i(y, sd_mi) + %s | pair^y", dv, paste(sprintf("i(y, %s)", gid), collapse = " + "), paste(sprintf("i(y, %ss)", gid), collapse = " + ")))
  m <- feols(f, D, weights = ~w, cluster = ~cty); b <- coef(m); V <- vcov(m)
  res <- rbindlist(lapply(G, \(g) { nm <- grep(sprintf("^y::\\d+:%s$", gid[g]), names(b), value = TRUE); if (!length(nm)) return(NULL)
    yrs <- as.integer(sub("y::(\\d+):.*", "\\1", nm)); data.table(group = g, year = yrs, est = b[nm], se = sqrt(diag(V)[nm]), n_tracts = uniqueN(D[high == 1 & grp == g, tract]), n_pairs = uniqueN(D[high == 1 & grp == g, pair])) }))
  lin <- function(nm) { if (!length(nm)) return(c(NA_real_, NA_real_)); a <- rep(1 / length(nm), length(nm)); c(sum(a * b[nm]), sqrt(as.numeric(t(a) %*% V[nm, nm] %*% a))) }
  pm <- rbindlist(lapply(G, \(g) { nm <- grep(sprintf("^y::\\d+:%s$", gid[g]), names(b), value = TRUE); yrs <- as.integer(sub("y::(\\d+):.*", "\\1", nm))
    a <- lin(nm[yrs %in% 2018:2019]); p <- lin(nm[yrs %in% 2020:2024]); data.table(group = g, post1819 = a[1], post1819_se = a[2], post2024 = p[1], post2024_se = p[2]) }))
  ctr <- if (length(G) >= 2) rbindlist(lapply(G[-1], \(g) { n1 <- grep(sprintf("^y::\\d+:%s$", gid[G[1]]), names(b), value = TRUE); n2 <- grep(sprintf("^y::\\d+:%s$", gid[g]), names(b), value = TRUE)
    y1 <- as.integer(sub("y::(\\d+):.*", "\\1", n1)); y2 <- as.integer(sub("y::(\\d+):.*", "\\1", n2)); cm <- intersect(y1[y1 %in% 2020:2024], y2); if (!length(cm)) return(NULL)
    a <- c(rep(1 / length(cm), length(cm)), rep(-1 / length(cm), length(cm))); nm <- c(n2[match(cm, y2)], n1[match(cm, y1)])
    data.table(group = g, ref = G[1], contrast2024 = sum(a * b[nm]), contrast2024_se = sqrt(as.numeric(t(a) %*% V[nm, nm] %*% a))) })) else NULL
  list(series = res, post = merge(pm, if (is.null(ctr)) data.table(group = G, ref = NA_character_, contrast2024 = NA_real_, contrast2024_se = NA_real_) else ctr, by = "group", all.x = TRUE), n_pairs_all = uniqueN(D$pair), n_obs = nobs(m)) }
GS <- list(); GP <- list()
for (G0 in GROUPINGS) { base <- copy(P); base[, grp := NA_character_]; base[high == 1 & eval(G0$sub), grp := eval(G0$g)]
  base <- base[high == 0 | !is.na(grp)]   # high-side tracts outside the grouping's sample are dropped; the low side is always kept
  two <- length(unique(na.omit(base$grp))) == 2
  for (smp in c("all pairs", if (two) "pairs with both groups")) { D1 <- if (smp == "all pairs") base else { pb <- base[high == 1, .(n = uniqueN(grp)), by = pair][n == 2, pair]; base[pair %in% pb] }
    for (h in HS2) for (k in names(OUTS)) { r <- fit_grp(D1, k, h)
      sh <- D1[high == 1 & abs(sd_mi) <= h & is.finite(get(k)) & y == 2016, .(n_high = .N), by = .(group = grp)][, share_high := n_high / sum(n_high)]
      GS[[length(GS) + 1]] <- cbind(data.table(grouping = G0$name, definition = G0$def, sample = smp, h = h, outcome = k, label = OUTS[k]), r$series)
      GP[[length(GP) + 1]] <- cbind(data.table(grouping = G0$name, definition = G0$def, sample = smp, h = h, outcome = k, label = OUTS[k], n_pairs_all = r$n_pairs_all, n_obs = r$n_obs), merge(r$post, sh, by = "group", all.x = TRUE)) } }
  cat(sprintf("%s: %s\n", G0$name, format(Sys.time() - t0))) }
GS <- rbindlist(GS); GP <- rbindlist(GP); fwrite(GS, file.path(OUT, sprintf("%s_group_series.csv", PFX))); fwrite(GP, file.path(OUT, sprintf("%s_sizes.csv", PFX)))
# ---- D. reversal after the first post-2017 step, from the cohort series: delta at tau - 1 vs the mean of tau..tau+1 (h = 15, all pairs)
RV <- GS[grepl("cohort", grouping) & sample == "all pairs" & group != "never", { tau <- as.integer(group[1]); pre <- .SD[year == tau - 1]; post <- .SD[year %in% c(tau, tau + 1)]
  if (nrow(pre) == 1 && nrow(post) >= 1 && tau >= 2019) .(tau = tau, pre_step = pre$est, pre_step_se = pre$se, post_step = mean(post$est), post_step_se = sqrt(mean(post$se^2)), reversal = mean(post$est) - pre$est, share_reversed = (mean(post$est) - pre$est) / (-pre$est), n_tracts = n_tracts[1], n_pairs = n_pairs[1]) },
  by = .(grouping, definition, h, outcome, label, group)]
pooled <- RV[, .(tau = NA_integer_, group = "cohorts 2019-23, tract-weighted", pre_step = weighted.mean(pre_step, n_tracts), post_step = weighted.mean(post_step, n_tracts), reversal = weighted.mean(reversal, n_tracts), share_reversed = weighted.mean(reversal, n_tracts) / (-weighted.mean(pre_step, n_tracts)), n_tracts = sum(n_tracts), n_pairs = NA_integer_), by = .(grouping, definition, h, outcome, label)]
RV <- rbind(RV, pooled, fill = TRUE); setorder(RV, definition, h, outcome, tau, na.last = TRUE); fwrite(RV, file.path(OUT, sprintf("%s_reversal.csv", PFX)))
# ---- county table: high-side counties with regime and steps
hc <- tr[high == 1 & abs(sd_mi) <= 15, .(tracts = .N, town = town[1], regime = regime[1], steps_c = steps_c[1], steps_post_c = steps_post_c[1], first_post_c = first_post_c[1], last_c = last_c[1],
                                          share_tracts_unit_step_post = mean(steps_post_u > 0, na.rm = TRUE)), by = .(pair, cty, st)][order(pair, cty)]
fwrite(hc, file.path(OUT, sprintf("%s_highside_counties.csv", PFX)))
# ---- text
sink(file.path(OUT, sprintf("%s_narrowing_vs_revaluation.txt", PFX)), split = TRUE)
cat(sprintf("Narrowing of the border rate gap vs revaluation of the high side. Border tracts within 15 mi: %d (%d pairs); county in a03: %.0f%%.\n", nrow(tr[abs(sd_mi) <= 15]), uniqueN(tr[abs(sd_mi) <= 15, pair]), 100 * mean(!is.na(tr[abs(sd_mi) <= 15, regime]))))
cat("\n== high-side tracts within 15 mi by regime and step history (county-wide / assessing-unit definitions)\n")
print(as.data.frame(tr[high == 1 & abs(sd_mi) <= 15 & !is.na(regime), .(tracts = .N, counties = uniqueN(cty), stepped_1824_county = mean(steps_post_c > 0), stepped_1824_unit = mean(steps_post_u > 0, na.rm = TRUE)), by = regime][, share := tracts / sum(tracts)][]), row.names = FALSE)
cat("\n== A. event study around steps of the high side's own unit (non-annual counties, h = 15): outcome change vs 2017, k relative to the step, ref k = -1 (est [SE])\n")
for (def in c("county", "unit")) for (ev in c("all steps", "first step after 2017")) { cat(sprintf("-- %s steps, %s\n", def, ev)); z <- ES[definition == def & events == ev & sample == "non-annual counties"]
  w <- dcast(z[, .(label, side, k, v = sprintf("%+.3f [%.3f]", est, se))], label + side ~ k, value.var = "v"); print(as.data.frame(merge(w, unique(z[, .(label, n_tracts, n_events_high, n_events_low)]), by = "label")), row.names = FALSE) }
cat("\n== C/D. mean change of the high-low gap vs 2017 by high-side group (h = 15): 2018-19, 2020-24, contrast vs the first group (est [SE]); share = share of high-side tracts in the grouping's sample\n")
for (gn in unique(GP$grouping)) for (smp in unique(GP[grouping == gn, sample])) { cat(sprintf("-- %s | %s\n", gn, smp))
  print(as.data.frame(GP[grouping == gn & sample == smp & h == 15 & outcome %in% c("eff", "lratio", "lp50", "lbill", "lnom"), .(outcome, group, share = round(share_high, 2), n_tracts = n_high, post1819 = sprintf("%+.3f [%.3f]", post1819, post1819_se), post2024 = sprintf("%+.3f [%.3f]", post2024, post2024_se), contrast2024 = ifelse(is.na(contrast2024), "", sprintf("%+.3f [%.3f]", contrast2024, contrast2024_se)))]), row.names = FALSE) }
cat("\n== D. reversal after the first post-2017 step (cohorts, h = 15, all pairs): high-low gap vs 2017 at tau - 1 and at tau..tau+1 (tract-weighted pooled row last)\n")
print(as.data.frame(RV[outcome %in% c("eff", "lratio", "lp50", "lbill", "lnom") & h == 15, .(definition, outcome, group, pre_step = round(pre_step, 3), post_step = round(post_step, 3), reversal = round(reversal, 3), share_reversed = round(share_reversed, 2), n_tracts)]), row.names = FALSE)
cat("\nruntime:", format(Sys.time() - t0), "\n"); sink()
# ---- figures
pe <- ES[sample == "non-annual counties" & outcome %in% c("lratio", "eff", "lbill", "lnom", "lp50")]
pe <- rbind(pe, unique(pe[, .(definition, events, sample, outcome, label)])[, .(side = c("high", "low"), k = -1, est = 0, se = 0), by = .(definition, events, sample, outcome, label)], fill = TRUE)
pe[, `:=`(panel = factor(label, OUTS), run = paste0(definition, " steps: ", events))]
g1 <- ggplot(pe, aes(k, est, colour = side)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = -0.5, linetype = "22", colour = "grey50") +
  geom_errorbar(aes(ymin = est - 1.96 * se, ymax = est + 1.96 * se), width = .2, position = position_dodge(.4)) + geom_point(position = position_dodge(.4), size = 1.2) + geom_line(position = position_dodge(.4), linewidth = .3) +
  facet_grid(panel ~ run, scales = "free_y", labeller = label_wrap_gen(28)) + scale_colour_manual(NULL, values = c(high = "#b2182b", low = "#2166ac"), labels = c(high = "higher-rate side", low = "lower-rate side")) +
  scale_x_continuous(breaks = -3:3, labels = c("<=-3", "-2", "-1", "0", "1", "2", ">=3")) + theme_ptax(8) + theme(legend.position = "bottom") +
  labs(x = "years relative to a > 5% step in the tract's own assessing unit (county-wide; tract in town-assessing states)", y = "change vs 2017, tract + pair x year FE, equal pair-year weights; 95% CI, SE by county",
       title = "Event study around revaluation steps at state borders, by side", subtitle = "non-annual counties within 15 mi; end bins count steps 3+ years away")
ggsave(file.path(OUT, "figures", sprintf("%s_event_study.png", PFX)), g1, width = 10, height = 10, dpi = 150)
pg <- GS[h == 15 & outcome %in% c("eff", "lratio", "lp50") & grouping %in% c("regime (county-wide steps)", "county-wide step 2018-24, non-annual", "assessing-unit step 2018-24, non-annual")]
pg <- rbind(pg, unique(pg[, .(grouping, definition, sample, h, outcome, label, group, n_tracts, n_pairs)])[, .(year = REF, est = 0, se = 0), by = .(grouping, definition, sample, h, outcome, label, group, n_tracts, n_pairs)], fill = TRUE)
pg[, `:=`(panel = factor(label, OUTS), run = paste0(grouping, "\n", sample))]
g2 <- ggplot(pg, aes(year, est, colour = group)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = REF + .5, linetype = "22", colour = "grey50") +
  geom_ribbon(aes(ymin = est - 1.96 * se, ymax = est + 1.96 * se, fill = group), alpha = .12, colour = NA) + geom_line(linewidth = .4) + geom_point(size = .9) +
  facet_grid(panel ~ run, scales = "free_y", labeller = label_wrap_gen(30)) + scale_colour_brewer(NULL, palette = "Dark2") + scale_fill_brewer(NULL, palette = "Dark2") + scale_x_continuous(breaks = seq(2013, 2024, 2)) +
  theme_ptax(8) + theme(legend.position = "bottom") +
  labs(x = "year", y = "high minus low side, change vs 2017 (RD of the within-tract change, h = 15, pair x year FE); 95% CI, SE by county", title = "Border gap after 2017 by whether the higher-rate side revalued", subtitle = "non-annual counties unless the grouping is the regime; equal pair weights")
ggsave(file.path(OUT, "figures", sprintf("%s_group_series.png", PFX)), g2, width = 13, height = 8, dpi = 150)
cat("done:", format(Sys.time() - t0), "\n")
