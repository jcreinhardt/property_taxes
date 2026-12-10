# County event studies of further SOI outcomes on the log change of the net-of-tax rate (user, 2026-12-09), same design as
# script 47's "log_ntr" specification:
#   log y_ct = sum_{k != 2016} beta_k 1[t = k] x dN18_c + county FE + year FE,
#   dN18_c = log((100 - tau_c,2018) / (100 - tau_c,2017)), tau = post-itemisation state income tax rate (build/soi/22, pp of AGI);
#   beta_k = elasticity with respect to the net-of-tax rate, relative to 2016. TY2011-2022; counties in Florida and Texas left out
#   (TY2017 jump in returns); weighted by the county's 2016 returns (unweighted series dropped, user 2026-12-09); SE clustered by state.
#   Pooled version: beta x dN18_c x (year >= 2018), all other years as the base. Wald tests: pre = 2011-2015 and 2017, post = 2018-2022.
# Outcomes (SOI county files by AGI, build/soi/19; county totals and the top class, $200k+, class 7 in 2011 and class 8 later):
#   counts:  returns with wages (N00200) and without wages (N1 - N00200), all returns and $200k+;
#   amounts (all returns, $1,000s): total income A02650 and partnership / S-corp income A26270 (both from TY2013, not in the 2011-12
#            files), AGI A00100, wages A00200, interest A00300, dividends A00600, capital gains A01000, business income A00900,
#            IRA + pensions A01400 + A01700 (TY2018: A01750, the combined line of the 2018 form), Social Security A02500.
#   Non-positive values and starred cells (folded or suppressed) are missing. Amounts dropped by the IRS dominance rule are unmarked and
#   missing from the published values (capital gains 2-2.5% nationally against Historic Table 2, up to 22% in a state-year).
# Figures in the style of exposure_did/30 (95% CI bars).
# Each model with county and year FE, and with county and state x year FE (user, 2026-12-09: identified from the within-state
#   variation of the shock only). Figures without suffix: county and year FE; suffix _stateyear: both side by side.
# Inputs: data/built/soi/county_taxsim_rates.csv, data/built/soi/county_agi_excel.csv.gz.
# Outputs: output/designs/acs_itemizer/50_county_outcomes_event_studies.{txt,csv}, figures/50_es_wage_nonwage.{pdf,png},
#   figures/50_es_income_sources.{pdf,png}, figures/50_es_wage_nonwage_stateyear.{pdf,png}, figures/50_es_income_sources_stateyear.{pdf,png}.
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures")
qpdf <- function(filename, ...) grDevices::quartz(type = "pdf", file = filename, ...)
REF <- 2016L; DROP <- c("FL", "TX")

S <- fread(file.path(DATA, "built/soi/county_taxsim_rates.csv"))
E <- dcast(S[year %in% 2017:2018], statefips + countyfips + state ~ year, value.var = "tau")[!is.na(`2017`) & !is.na(`2018`),
       .(statefips, countyfips, state, dN18 = log((100 - `2018`) / (100 - `2017`)))]
V <- c("N1", "N00200", "A02650", "A00100", "A00200", "A00300", "A00600", "A01000", "A00900", "A26270", "A01400", "A01700", "A01750", "A02500")
X <- fread(file.path(DATA, "built/soi/county_agi_excel.csv.gz"), select = c("year", "statefips", "countyfips", "agi_stub", V))[countyfips != 0]
X[, top := fifelse(year == 2011L, 7L, 8L)]
A <- X[agi_stub == 0, .(year, statefips, countyfips, N1, wage = N00200, nowage = N1 - N00200, inc = A02650, agi = A00100, wages = A00200, int = A00300,
                        div = A00600, cg = A01000, bus = A00900, pscorp = A26270, pens = fifelse(year == 2018L, A01750, A01400 + A01700), ss = A02500)]
Tp <- X[agi_stub == top, .(year, statefips, countyfips, wage_top = N00200, nowage_top = N1 - N00200)]
D <- merge(merge(A, Tp, by = c("year", "statefips", "countyfips"), all.x = TRUE), E, by = c("statefips", "countyfips"))
D <- merge(D, D[year == 2016L, .(statefips, countyfips, w16 = N1)], by = c("statefips", "countyfips"))[!state %in% DROP]
D[, `:=`(county = statefips * 1000L + countyfips, one = 1, post = as.integer(year >= 2018L))]

OC <- list(
  counts = c(wage = "(a) Returns with wages", nowage = "(b) Returns without wages", wage_top = "(c) Returns with wages,\nAGI $200k or more", nowage_top = "(d) Returns without wages,\nAGI $200k or more"),
  amounts = c(inc = "Total income", agi = "AGI", wages = "Wages", int = "Interest", div = "Dividends", cg = "Capital gains", bus = "Business income",
              pscorp = "Partnership / S-corp", pens = "IRA + pensions", ss = "Social Security"))
ALL <- unlist(unname(OC)); LAB <- setNames(gsub("\n", " ", ALL), names(ALL))
nonpos <- sapply(names(ALL), function(v) D[!is.na(get(v)) & get(v) <= 0, .N])
for (v in names(ALL)) D[, (paste0("l_", v)) := fifelse(get(v) > 0, log(pmax(get(v), 1e-9)), NA_real_)]
FE <- c(cy = "county + year", csy = "county + state^year")
FEL <- c(cy = "County and year FE", csy = "County and state × year FE")

ES <- list(); PL <- list()
for (v in names(ALL)) for (fe in names(FE)) { y <- paste0("l_", v)
  m <- feols(as.formula(sprintf("%s ~ i(year, dN18, ref = %d) | %s", y, REF, FE[[fe]])), D, weights = ~w16, cluster = ~state, notes = FALSE)
  ct <- as.data.table(coeftable(m), keep.rownames = "t")[, .(year = as.integer(sub("year::(\\d+):.*", "\\1", t)), b = Estimate, se = `Std. Error`)]
  ES[[paste(v, fe)]] <- rbind(ct, data.table(year = REF, b = 0, se = 0))[order(year)][, `:=`(outcome = v, fe = fe)]
  pre <- wald(m, keep = "year::(201[1-5]|2017)", print = FALSE); po <- wald(m, keep = "year::20(1[89]|2[0-2])", print = FALSE)
  mp <- feols(as.formula(sprintf("%s ~ dN18:post | %s", y, FE[[fe]])), D, weights = ~w16, cluster = ~state, notes = FALSE)
  PL[[paste(v, fe)]] <- data.table(outcome = v, fe = fe, b = coef(mp)[[1]], se = se(mp)[[1]], n = nobs(mp), counties = uniqueN(D[!is.na(get(y)), county]),
                                   years = paste(range(D[!is.na(get(y)), year]), collapse = "-"), pre_p = pre$p, post_p = po$p) }
ES <- rbindlist(ES)[, `:=`(lo = b - 1.96 * se, hi = b + 1.96 * se)]; PL <- rbindlist(PL)
fwrite(rbind(PL[, .(type = "pooled", fe = FE[fe], outcome, year = NA_integer_, b, se)], ES[, .(type = "event study", fe = FE[fe], outcome, year, b, se)]), file.path(OUT, "50_county_outcomes_event_studies.csv"))

st <- function(b, se) sprintf("%+.2f (%.2f)%s", b, se, fifelse(abs(b / se) > 2.576, "***", fifelse(abs(b / se) > 1.96, "**", fifelse(abs(b / se) > 1.645, "*", ""))))
sink(file.path(OUT, "50_county_outcomes_event_studies.txt"), split = TRUE)
cat(sprintf("County event studies on the log change of the net-of-tax rate dN18, TY2011-2022, ref %d, without %s; county FE and year or state x year FE;\n", REF, paste(DROP, collapse = " and ")))
cat("elasticities with respect to the net-of-tax rate; weighted by 2016 returns; SE clustered by state.\n")
cat(sprintf("Counties %s; dN18 weighted mean %.4f, weighted SD %.4f; weighted SD within states %.4f\n", format(uniqueN(D$county), big.mark = ","),
            D[year == 2016, weighted.mean(dN18, w16)], D[year == 2016, sqrt(weighted.mean((dN18 - weighted.mean(dN18, w16))^2, w16))],
            D[year == 2016][, r := dN18 - weighted.mean(dN18, w16), by = state][, sqrt(weighted.mean(r^2, w16))]))
cat("Non-positive values set to missing (county-years): "); cat(paste(sprintf("%s %d", names(nonpos), nonpos), collapse = ", "), "\n")
sh <- D[year == 2016, lapply(.SD, sum, na.rm = TRUE), .SDcols = names(OC$amounts)]
cat("2016 amounts as % of total income (counties in the sample): ", paste(sprintf("%s %.1f", names(sh), 100 * unlist(sh) / sh$inc), collapse = ", "), "\n")
cnt <- D[year == 2016, lapply(.SD, sum, na.rm = TRUE), .SDcols = names(OC$counts)]
cat("2016 counts (millions): ", paste(sprintf("%s %.2f", names(cnt), unlist(cnt) / 1e6), collapse = ", "), "\n\n")
cat("Pooled: coefficient on dN18 x (year >= 2018); Wald p-values of the event study (pre: 2011-15 and 2017; post: 2018-22)\n")
print(dcast(PL[, .(outcome = factor(LAB[outcome], LAB), years, fe = factor(FEL[fe], FEL), v = sprintf("%s  pre p %.3f  post p %.3f", st(b, se), pre_p, post_p))], outcome + years ~ fe, value.var = "v"))
for (fx in names(FE)) { cat(sprintf("\nEvent study, %s, weighted by 2016 returns\n", FEL[[fx]]))
  print(dcast(ES[fe == fx & year != REF, .(outcome = factor(LAB[outcome], LAB), year, v = sprintf("%+.2f (%.2f)", b, se))], outcome ~ year, value.var = "v")) }
sink()

pd <- position_dodge(width = 0.3)
SUB <- sprintf("Log outcome on county and year fixed effects and year × the county's log change in the net-of-tax rate (1 − effective state income tax rate after the federal\ndeduction), TY2017 to TY2018; elasticity with respect to the net-of-tax rate, 2016 = 0. %s counties in %d states and DC (without Florida and Texas).\nWeighted by 2016 returns. Bars: 95%%%% CI, clustered by state. Dashed line: SALT cap (TY2018 on).%s",
               format(uniqueN(D$county), big.mark = ","), uniqueN(D[state != "DC", state]), "%s")
FG <- list(counts = list(fn = "50_es_wage_nonwage", nrow = 2, h = 6.4, title = "Returns with and without wages by county and the 2017–18 change in the net-of-tax rate", note = ""),
           amounts = list(fn = "50_es_income_sources", nrow = 2, h = 6.4, title = "Income by source by county and the 2017–18 change in the net-of-tax rate",
                          note = " Total income and partnership / S-corp income from TY2013."))
for (fg in names(FG)) { f <- FG[[fg]]
  g0 <- ES[outcome %in% names(OC[[fg]])][, `:=`(fe = factor(FEL[fe], FEL), panel = factor(OC[[fg]][outcome], OC[[fg]]))]
  for (ver in c("base", "stateyear")) {
    g <- if (ver == "base") g0[fe == FEL[["cy"]]] else g0
    sub0 <- sprintf(SUB, f$note); if (ver == "stateyear") sub0 <- sub("^Log outcome on county and year fixed effects", "Log outcome on county fixed effects, year or state × year fixed effects,", sub0)
    p <- ggplot(g, aes(year, b, colour = fe)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey50") +
      geom_errorbar(aes(ymin = lo, ymax = hi), width = 0, linewidth = 0.5, position = pd) + geom_line(linewidth = 0.6, position = pd) + geom_point(size = 1.5, position = pd) +
      facet_wrap(~panel, nrow = f$nrow, scales = "free_y") + scale_x_continuous(breaks = seq(2012, 2022, if (fg == "amounts") 4L else 2L)) +
      scale_colour_manual(values = setNames(c("#ef8a62", "#2166ac"), FEL), name = NULL, guide = if (ver == "base") "none" else "legend") +
      labs(x = "Tax year", y = NULL, title = if (ver == "base") f$title else paste0(f$title, ": year vs state × year FE"), subtitle = sub0) +
      theme_ptax(9) + theme(plot.subtitle = element_text(size = 7), legend.position = "bottom")
    fn <- if (ver == "base") f$fn else paste0(f$fn, "_stateyear")
    ggsave(file.path(FIG, paste0(fn, ".pdf")), p, width = 9.6, height = f$h, bg = "white", device = qpdf)
    ggsave(file.path(FIG, paste0(fn, ".png")), p, width = 9.6, height = f$h, dpi = 200, bg = "white") } }
