# Event studies of (a) returns filed, (b) returns in the top AGI class ($200k or more), (c) the top class's share of returns,
# on the county's SALT-cap rate shock (user, 2026-12-09):
#   y_ct = sum_{k != REF} beta_k 1[t = k] x shock_c + county FE + year FE,
#   TY2011-2022 (2011's $200k+ class is class 7, later class 8); weighted by the county's 2016 SOI returns, SE clustered by state.
#   Reference year 2016 and no counties in Florida or Texas (user, 2026-12-09, replacing 2017 and all states): both states' returns
#   jump in TY2017 for reasons unrelated to the cap (notebook 2026-12-09-fl-tx-ty2017-return-jump), and their shock is 0, so a 2017
#   reference year shifts every coefficient. Wald tests: pre = 2011-2015 and 2017, post = 2018-2022. Two specifications:
#   "level" : shock = dtau18_c = tau_c,2018 - tau_c,2017 (post-itemisation state income tax rate, build/soi/22, pp of AGI);
#             outcomes in levels: returns and top-class returns in thousands, top share in %; beta_k = change in y from 2017
#             to k per pp of rate shock (from REF to k).
#   "log_ntr" (added the same day, user request): shock = dN18_c = log((100 - tau_c,2018) / (100 - tau_c,2017)), the log change
#             of the net-of-tax rate 1 - tau; outcomes (a) log returns, (b) log top-class returns, (c) top share in pp.
#             beta_k for (a), (b) = elasticity with respect to the net-of-tax rate; for (c) reported in pp of returns per 1% change
#             of the net-of-tax rate (coefficient x 0.01), as in exposure_did script 30.
# Sample: counties with a rate in 2017 and 2018 under the same code and 2016 returns; county codes change for Connecticut
# (planning regions from 2021) and Valdez-Cordova AK (split 2019), so those counties leave the panel then. Top class folded
# (fewer than 20 returns): (b) and (c) missing for that county-year; a published zero top class is missing for log (b) only.
# Weighted by 2016 returns only (user, 2026-12-09: unweighted series dropped). Figures in the style of exposure_did/30, the
#   state-level analysis: 95% CI bars, title and subtitle, 9.6 x 4.2 in.
# Each model with county and year FE, and with county and state x year FE (user, 2026-12-09: do the results survive state x year
#   effects? identified from the within-state variation of the shock only).
# Inputs: data/built/soi/county_taxsim_rates.csv, data/built/soi/county_agi_excel.csv.gz.
# Outputs: output/designs/acs_itemizer/figures/47_event_studies.{pdf,png}, 47_event_studies.csv (level);
#   figures/47_event_studies_log_ntr.{pdf,png}, 47_event_studies_log_ntr.csv (log_ntr); 47_rate_change_event_studies.txt (both);
#   both FE versions side by side in figures/47_event_studies_stateyear.{pdf,png}, 47_event_studies_log_ntr_stateyear.{pdf,png}.
#   The csv files hold both FE versions (column fe); the figures without suffix show county and year FE.
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
REF <- 2016L; DROP <- c("FL", "TX")
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures")
qpdf <- function(filename, ...) grDevices::quartz(type = "pdf", file = filename, ...)
S <- fread(file.path(DATA, "built/soi/county_taxsim_rates.csv"))
E <- dcast(S[year %in% 2017:2018], statefips + countyfips + state ~ year, value.var = "tau")[!is.na(`2017`) & !is.na(`2018`),
       .(statefips, countyfips, state, dtau18 = `2018` - `2017`, dN18 = log((100 - `2018`) / (100 - `2017`)))]
X <- fread(file.path(DATA, "built/soi/county_agi_excel.csv.gz"), select = c("year", "statefips", "countyfips", "agi_stub", "N1"))[countyfips != 0]
X[, top := fifelse(year == 2011L, 7L, 8L)]
Y <- merge(X[agi_stub == 0, .(year, statefips, countyfips, returns = N1)], X[agi_stub == top, .(year, statefips, countyfips, returns_top = N1)], by = c("year", "statefips", "countyfips"))
W <- Y[year == 2016, .(statefips, countyfips, w16 = returns)]
D <- merge(merge(Y, E, by = c("statefips", "countyfips")), W, by = c("statefips", "countyfips"))[!state %in% DROP]
D[, `:=`(county = statefips * 1000L + countyfips, returns_k = returns / 1e3, returns_top_k = returns_top / 1e3, top_share = 100 * returns_top / returns,
         l_ret = log(returns), l_top = fifelse(returns_top > 0, log(returns_top), NA_real_))]
stopifnot(D[, all(returns > 0)])

SPEC <- list(
  level = list(tv = "dtau18", k = c(1, 1, 1), fn = "47_event_studies", ylab = "Change per pp of the tax rate change",
               oc = c(returns_k = "(a) Returns, all (1,000s)", returns_top_k = "(b) Returns, AGI $200k or more (1,000s)", top_share = "(c) Share of returns with AGI $200k or more (%)"),
               head = "change in the post-itemisation state income tax rate dtau18 (pp)",
               title = "Tax filers by county and the 2017–18 change in the effective state income tax rate, without Florida and Texas",
               sub = "Outcome on county and year fixed effects and year × the county's change in the effective state income tax rate (after the federal deduction,\nTY2017 to TY2018); 2016 = 0. Returns in thousands in (a) and (b), %% of returns in (c).\n%s. Weighted by 2016 returns. Bars: 95%% CI, clustered by state. Dashed line: SALT cap (TY2018 on)."),
  log_ntr = list(tv = "dN18", k = c(1, 1, 0.01), fn = "47_event_studies_log_ntr", ylab = NULL,
                 oc = c(l_ret = "(a) Log returns, all", l_top = "(b) Log returns, AGI $200k or more", top_share = "(c) Share of returns with AGI $200k or more (pp)"),
                 head = "log change of the net-of-tax rate dN18 = log((100 - tau18) / (100 - tau17))",
                 title = "Tax filers by county and the 2017–18 change in the net-of-tax rate, without Florida and Texas",
                 sub = "Outcome on county and year fixed effects and year × the county's log change in the net-of-tax rate (1 − effective state income tax rate after the federal\ndeduction), TY2017 to TY2018; 2016 = 0. (a), (b): elasticity with respect to the net-of-tax rate; (c): pp of returns per 1%% change. %s.\nWeighted by 2016 returns. Bars: 95%% CI, clustered by state. Dashed line: SALT cap (TY2018 on)."))
FE <- c(cy = "county + year", csy = "county + state^year")
FEL <- c(cy = "County and year FE", csy = "County and state × year FE")
wstat <- function(x, w, st) { m <- sum(w * x) / sum(w); ms <- ave(x * w, st, FUN = sum) / ave(w, st, FUN = sum)
  c(mean = m, wsd = sqrt(sum(w * (x - m)^2) / sum(w)), sd = sd(x), within = sum(w * (x - ms)^2) / sum(w * (x - m)^2)) }
EW <- E[W, on = c("statefips", "countyfips"), nomatch = NULL][!state %in% DROP]
SL <- sprintf("%s counties in %d states and DC (without Florida and Texas)", format(uniqueN(D$county), big.mark = ","), uniqueN(D[state != "DC", state]))
pd <- position_dodge(width = 0.3)
esplot <- function(g, s, title, sub, cols, legend) {
  ggplot(g, aes(year, b, colour = fe)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey50") +
    geom_errorbar(aes(ymin = lo, ymax = hi), width = 0, linewidth = 0.5, position = pd) + geom_line(linewidth = 0.6, position = pd) + geom_point(size = 1.7, position = pd) +
    facet_wrap(~panel, nrow = 1, scales = "free_y") + scale_x_continuous(breaks = seq(2012, 2022, 2L)) +
    scale_colour_manual(values = cols, name = NULL, guide = if (legend) "legend" else "none") +
    labs(x = "Tax year", y = s$ylab, title = title, subtitle = sub) +
    theme_ptax(9) + theme(plot.subtitle = element_text(size = 7), legend.position = "bottom") }
save2 <- function(p, fn) { ggsave(file.path(FIG, paste0(fn, ".pdf")), p, width = 9.6, height = 4.2, bg = "white", device = qpdf)
  ggsave(file.path(FIG, paste0(fn, ".png")), p, width = 9.6, height = 4.2, dpi = 200, bg = "white") }

sink(file.path(OUT, "47_rate_change_event_studies.txt"), split = TRUE)
for (sp in names(SPEC)) { s <- SPEC[[sp]]; OUTC <- s$oc
  ts <- EW[, wstat(get(s$tv), w16, state)]
  cat(sprintf("==== Specification '%s': event studies on the county's 2017-18 %s, TY2011-2022, ref %d,\n", sp, s$head, REF))
  cat(sprintf("without %s; county FE and year or state x year FE, weighted by 2016 SOI returns, SE clustered by state\n", paste(DROP, collapse = " and ")))
  cat(sprintf("Counties %s; %s: weighted mean %.4f, weighted SD %.4f, unweighted SD %.4f, share of its weighted variance within states %.2f\n",
              format(uniqueN(D$county), big.mark = ","), s$tv, ts["mean"], ts["wsd"], ts["sd"], ts["within"]))
  if (any(s$k != 1)) cat(sprintf("Coefficients of %s are multiplied by %s in the csv and figure (raw coefficients below)\n", paste(names(OUTC)[s$k != 1], collapse = ", "), paste(s$k[s$k != 1], collapse = ", ")))
  if (sp == "log_ntr") cat(sprintf("Top class published as zero (missing in log): %d county-years\n", D[returns_top == 0, .N]))
  C <- list()
  for (fe in names(FE)) {
    M <- lapply(names(OUTC), function(v) feols(as.formula(sprintf("%s ~ i(year, %s, ref = %d) | %s", v, s$tv, REF, FE[[fe]])), D, weights = ~w16, cluster = ~state))
    names(M) <- names(OUTC)
    C[[fe]] <- rbindlist(lapply(seq_along(M), function(j) { ct <- as.data.table(coeftable(M[[j]]), keep.rownames = "term")
      rbind(ct[, .(outcome = names(M)[j], year = as.integer(sub("year::(\\d+):.*", "\\1", term)), b = s$k[j] * Estimate, se = s$k[j] * `Std. Error`)],
            data.table(outcome = names(M)[j], year = REF, b = 0, se = 0)) }))[, fe := fe]
    cat(sprintf("\n-- %s, weighted by 2016 returns\n", FEL[[fe]])); print(etable(M, digits = 4, digits.stats = 4, fitstat = ~ n + r2 + wr2, signif.code = c("***" = 0.01, "**" = 0.05, "*" = 0.10)))
    cat("Joint tests (Wald, clustered): pre-period 2011-2015 and 2017 = 0, post-period 2018-2022 = 0\n")
    for (v in names(M)) { pre <- wald(M[[v]], keep = "year::(201[1-5]|2017)", print = FALSE); post <- wald(M[[v]], keep = "year::20(1[89]|2[0-2])", print = FALSE)
      cat(sprintf("  %-14s pre: F %.2f, p %.3f | post: F %.2f, p %.3f\n", v, pre$stat, pre$p, post$stat, post$p)) } }
  C <- rbindlist(C)[order(fe, outcome, year)]
  C[, `:=`(lo = b - 1.96 * se, hi = b + 1.96 * se)]
  fwrite(C[, .(fe = FE[fe], outcome, year, b, se, lo, hi)], file.path(OUT, paste0(s$fn, ".csv")))
  cat("\nOutcome means (2016, weighted by 2016 returns):\n")
  print(D[year == 2016, lapply(.SD, function(x) round(sum(w16 * x, na.rm = TRUE) / sum(w16[!is.na(x)]), 3)), .SDcols = names(OUTC)])
  cat("\n")

  g <- copy(C)[, `:=`(fe = factor(FEL[fe], FEL), panel = factor(OUTC[outcome], OUTC))]
  save2(esplot(g[fe == FEL[["cy"]]], s, s$title, sprintf(s$sub, SL), setNames("#ef8a62", FEL[["cy"]]), FALSE), s$fn)
  sub2 <- sub("^Outcome on county and year fixed effects", "Outcome on county fixed effects, year or state × year fixed effects,", sprintf(s$sub, SL))
  save2(esplot(g, s, paste0(sub(", without Florida and Texas", "", s$title), ": year vs state × year FE"), sub2, setNames(c("#ef8a62", "#2166ac"), FEL), TRUE), paste0(s$fn, "_stateyear")) }
sink()
