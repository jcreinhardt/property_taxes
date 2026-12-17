# Income by source within the $200k+ AGI class (user, 2026-12-13: looking only at the $200k+ group, how do the different
# subgroups of AGI respond?). Script 59's income-by-source event studies on the county's $200k+ class rows instead of the county totals:
#   log y_ct = sum_{k != 2016} beta_k 1[t = k] x dN18_c [+ sum_k 1[t = k] x (2016 log mean AGI per return_c, 2017 age shares_c)' g_k] + county FE + FE_t,
#   y = the $200k+ class's total income (A02650, from TY2013), AGI, wages, interest, dividends, capital gains, business income,
#   partnership / S-corp net income (A26270, from TY2013), IRA + pensions (A01400 + A01700; A01750 in 2018, as 59), Social Security;
#   2011's $200k+ class is class 7, later class 8; county-years where the item is published and positive (folded / starred cells of
#   small counties missing). dN18 = log((100 - tau18) / (100 - tau17)) (build/soi/22); FE_t = year or state x year; controls none or
#   58's 2016 log mean AGI per return (county total) and 2017 age shares x year. Sample as 58: without Florida and Texas.
#   TY2011-2022, ref 2016, weights = the county's 2016 total returns, SE clustered by state; pooled dN18 x (year >= 2018); pre-period Wald test.
#   Shares (user, 2026-12-13: each source's share of the class's AGI, to see relative shifts): y = 100 x item / AGI of the $200k+ class
#   (levels, pp; county-years with the item and a positive AGI published; negative items kept), same specifications; coefficients
#   reported as pp of AGI per 1% change in the net-of-tax rate (estimate x 0.01, as 47's top share).
# Inputs: data/built/soi/county_taxsim_rates.csv, county_agi_excel.csv.gz, data/built/geo/county_demographics_2017.csv.
# Outputs: output/designs/acs_itemizer/63_county_es_top_class_sources.{txt,csv}, figures/63_es_top_class_sources_{year,stateyear}.{pdf,png},
#   figures/63_es_top_class_shares_{year,stateyear}.{pdf,png}.
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
REF <- 2016L; DROP <- c("FL", "TX")
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures")
qpdf <- function(filename, ...) grDevices::quartz(type = "pdf", file = filename, ...)

SRC <- c(inc = "A02650", agi = "A00100", wages = "A00200", int = "A00300", div = "A00600", cg = "A01000", bus = "A00900", pscorp = "A26270", ss = "A02500")
S <- fread(file.path(DATA, "built/soi/county_taxsim_rates.csv"))
E <- dcast(S[year %in% 2017:2018], statefips + countyfips + state ~ year, value.var = "tau")[!is.na(`2017`) & !is.na(`2018`),
       .(statefips, countyfips, state, dN18 = log((100 - `2018`) / (100 - `2017`)))]
X <- fread(file.path(DATA, "built/soi/county_agi_excel.csv.gz"), select = c("year", "statefips", "countyfips", "agi_stub", "N1", unname(SRC), "A01400", "A01700", "A01750"))[countyfips != 0]
X[, pens := fifelse(year == 2018L, A01750, A01400 + A01700)]
I16 <- X[year == 2016 & agi_stub == 0 & N1 > 0 & A00100 > 0, .(statefips, countyfips, l_mean16 = log(1e3 * A00100 / N1))]
W <- X[year == 2016 & agi_stub == 0, .(statefips, countyfips, w16 = N1)]
T8 <- X[agi_stub == fifelse(year == 2011L, 7L, 8L)]
AGE <- c("a20_24", "a25_34", "a35_44", "a45_54", "a55_64", "a65_74", "a75p")
G <- fread(file.path(DATA, "built/geo/county_demographics_2017.csv"), select = c("statefips", "countyfips", AGE))
U <- Reduce(function(a, b) merge(a, b, by = c("statefips", "countyfips")), list(E, W, I16, G))[!state %in% DROP]
lg <- function(x) fifelse(!is.na(x) & x > 0, log(pmax(x, 1e-9)), NA_real_)
OC <- c(inc = "Total income", agi = "AGI", wages = "Wages", int = "Interest", div = "Dividends", cg = "Capital gains", bus = "Business income",
        pscorp = "Partnership / S-corp", pens = "IRA + pensions", ss = "Social Security")
SHR <- c("wages", "int", "div", "cg", "bus", "pscorp", "pens", "ss")
OC <- c(OC, setNames(paste(OC[SHR], "(% of AGI)"), paste0("sh_", SHR)))
L <- melt(T8[, c("year", "statefips", "countyfips", unname(SRC), "pens"), with = FALSE], id.vars = c("year", "statefips", "countyfips"), variable.factor = FALSE)
L[, oid := c(setNames(names(SRC), SRC), pens = "pens")[variable]][, y := lg(value)]
A8 <- T8[!is.na(A00100) & A00100 > 0, .(year, statefips, countyfips, agi8 = A00100)]
SH <- merge(L[oid %in% SHR & !is.na(value), .(year, statefips, countyfips, oid = paste0("sh_", oid), value)], A8, by = c("year", "statefips", "countyfips"))[, y := 100 * value / agi8][, agi8 := NULL]
D <- merge(rbind(L[!is.na(y), .(year, statefips, countyfips, oid, y, value)], SH[, .(year, statefips, countyfips, oid, y, value)]), U, by = c("statefips", "countyfips"))
D[, `:=`(county = statefips * 1000L + countyfips, post = as.integer(year >= 2018L))]
setkey(D, oid)

FE <- c(cy = "county + year", csy = "county + state^year"); FEL <- c(cy = "County and year FE", csy = "County and state × year FE")
CT <- c(none = "No controls", incage = "+ income and age × year")
ctl <- function(c) if (c == "incage") paste0(sprintf(" + i(year, l_mean16, ref = %d)", REF), paste(sprintf(" + i(year, %s, ref = %d)", AGE, REF), collapse = "")) else ""
ES <- list(); PL <- list()
for (v in names(OC)) for (fe in names(FE)) for (c in names(CT)) { d <- D[.(v)]
  m <- feols(as.formula(sprintf("y ~ i(year, dN18, ref = %d)%s | %s", REF, ctl(c), FE[[fe]])), d, weights = ~w16, cluster = ~state, notes = FALSE)
  ct <- as.data.table(coeftable(m), keep.rownames = "t")[grepl(":dN18$", t), .(year = as.integer(sub("year::(\\d+):.*", "\\1", t)), b = Estimate, se = `Std. Error`)]
  ES[[paste(v, fe, c)]] <- rbind(ct, data.table(year = REF, b = 0, se = 0))[order(year)][, `:=`(outcome = v, fe = fe, ctrl = c)]
  pre <- tryCatch(wald(m, keep = "year::(201[1-5]|2017):dN18", print = FALSE), error = function(e) NULL)
  mp <- feols(as.formula(sprintf("y ~ dN18:post%s | %s", ctl(c), FE[[fe]])), d, weights = ~w16, cluster = ~state, notes = FALSE)
  PL[[paste(v, fe, c)]] <- data.table(outcome = v, fe = fe, ctrl = c, b = coef(mp)[["dN18:post"]], se = se(mp)[["dN18:post"]], counties = uniqueN(d$county),
                                      county_years = nrow(d), years = paste(range(d$year), collapse = "-"), pre_p = if (is.list(pre)) pre$p else NA_real_) }
ES <- rbindlist(ES); PL <- rbindlist(PL)
ES[grepl("^sh_", outcome), `:=`(b = 0.01 * b, se = 0.01 * se)]; PL[grepl("^sh_", outcome), `:=`(b = 0.01 * b, se = 0.01 * se)]   # pp per 1% change of 1 - tau
ES[, `:=`(lo = b - 1.96 * se, hi = b + 1.96 * se)]
fwrite(rbind(PL[, .(type = "pooled", outcome = OC[outcome], fe = FE[fe], controls = CT[ctrl], year = NA_integer_, b, se, counties, county_years, years, pre_p)],
             ES[, .(type = "event study", outcome = OC[outcome], fe = FE[fe], controls = CT[ctrl], year, b, se, counties = NA_integer_, county_years = NA_integer_, years = NA_character_, pre_p = NA_real_)]),
       file.path(OUT, "63_county_es_top_class_sources.csv"))

st <- function(b, se) sprintf("%+.2f (%.2f)%s", b, se, fifelse(abs(b / se) > 2.576, "***", fifelse(abs(b / se) > 1.96, "**", fifelse(abs(b / se) > 1.645, "*", ""))))
sink(file.path(OUT, "63_county_es_top_class_sources.txt"), split = TRUE)
cat(sprintf("Income by source of the $200k+ AGI class, county event studies on dN18 x year; TY2011-2022, ref %d, without %s, 2016-return weights, SE by state\n", REF, paste(DROP, collapse = " and ")))
sh <- D[year == 2016 & oid %in% names(SRC) | oid == "pens"][year == 2016 & oid != "agi", .(amt = sum(value)), by = oid]; ti <- sh[oid == "inc", amt]
cat("\n$200k+ class, 2016, sample counties with published cells: item as % of the class's total income\n")
print(sh[, .(item = OC[oid], pct_of_total_income = round(100 * amt / ti, 1))][order(-pct_of_total_income)], row.names = FALSE)
cat("\nMean share of the class's AGI, 2016, weighted by 2016 returns (the share outcomes, %):\n")
print(D[year == 2016 & grepl("^sh_", oid), .(share = round(weighted.mean(y, w16), 1)), by = .(item = OC[oid])], row.names = FALSE)
cat("\nPooled: coefficient on dN18 x (year >= 2018); p = pre-period Wald test (2011-15, 2017; series from TY2013: 2013-15, 2017)\nLog amounts: elasticity; shares (% of AGI): pp of the class's AGI per 1% change in the net-of-tax rate\n")
print(dcast(PL[, .(outcome = factor(OC[outcome], OC), counties, years, col = factor(paste(FEL[fe], "|", CT[ctrl]), c(outer(FEL, CT, paste, sep = " | "))), v = sprintf("%s p%.2f", st(b, se), pre_p))][, counties := max(counties), by = outcome],
            outcome + counties + years ~ col, value.var = "v"), row.names = FALSE)
sink()

pd <- position_dodge(width = 0.5); COL <- setNames(c("grey45", "#762a83"), CT)
for (f in names(FE)) { g <- ES[fe == f & !grepl("^sh_", outcome)][, `:=`(panel = factor(OC[outcome], OC), ctl = factor(CT[ctrl], CT))]
  p <- ggplot(g, aes(year, b, colour = ctl)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey50") +
    geom_errorbar(aes(ymin = lo, ymax = hi), width = 0, linewidth = 0.4, position = pd) + geom_line(linewidth = 0.5, position = pd) + geom_point(size = 1, position = pd) +
    facet_wrap(~panel, nrow = 2) + scale_x_continuous(breaks = seq(2012, 2022, 4L)) + scale_colour_manual(values = COL, name = NULL) +
    labs(x = "Tax year", y = "Elasticity w.r.t. the net-of-tax rate", title = sprintf("Income by source of returns with AGI of $200k or more, on the 2017–18 change in the net-of-tax rate, %s", FEL[[f]]),
         subtitle = paste0("Log amount in the county's $200k+ AGI class on county fixed effects, ", if (f == "cy") "year" else "state × year", " fixed effects and year × the county's log change in the net-of-tax rate (TY2017 to TY2018);\n",
                           "purple adds year × the county's 2016 log mean AGI per return and 2017 age shares. 2016 = 0. Total income and partnership / S-corp from TY2013; county-years with a published, positive cell.\n",
                           "Without Florida and Texas. Weighted by 2016 returns. Bars: 95% CI, clustered by state. Dashed line: SALT cap.")) +
    theme_ptax(8) + theme(plot.subtitle = element_text(size = 6.5), legend.position = "bottom")
  fn <- sprintf("63_es_top_class_sources_%s", if (f == "cy") "year" else "stateyear")
  ggsave(file.path(FIG, paste0(fn, ".pdf")), p, width = 11, height = 6.6, bg = "white", device = qpdf)
  ggsave(file.path(FIG, paste0(fn, ".png")), p, width = 11, height = 6.6, dpi = 200, bg = "white") }
for (f in names(FE)) { g <- ES[fe == f & grepl("^sh_", outcome)][, `:=`(panel = factor(sub(" \\(% of AGI\\)", "", OC[outcome]), OC[SHR]), ctl = factor(CT[ctrl], CT))]
  p <- ggplot(g, aes(year, b, colour = ctl)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey50") +
    geom_errorbar(aes(ymin = lo, ymax = hi), width = 0, linewidth = 0.4, position = pd) + geom_line(linewidth = 0.5, position = pd) + geom_point(size = 1, position = pd) +
    facet_wrap(~panel, nrow = 2) + scale_x_continuous(breaks = seq(2012, 2022, 4L)) + scale_colour_manual(values = COL, name = NULL) +
    labs(x = "Tax year", y = "pp of the class's AGI per 1% change in the net-of-tax rate",
         title = sprintf("Composition of AGI of returns with AGI of $200k or more, on the 2017–18 change in the net-of-tax rate, %s", FEL[[f]]),
         subtitle = paste0("Share of the item in the AGI of the county's $200k+ class (%) on county fixed effects, ", if (f == "cy") "year" else "state × year", " fixed effects and year × the county's log change in the net-of-tax rate (TY2017\n",
                           "to TY2018); purple adds year × the county's 2016 log mean AGI per return and 2017 age shares. 2016 = 0. Partnership / S-corp from TY2013; county-years with the item and AGI published.\n",
                           "Without Florida and Texas. Weighted by 2016 returns. Bars: 95% CI, clustered by state. Dashed line: SALT cap.")) +
    theme_ptax(8) + theme(plot.subtitle = element_text(size = 6.5), legend.position = "bottom")
  fn <- sprintf("63_es_top_class_shares_%s", if (f == "cy") "year" else "stateyear")
  ggsave(file.path(FIG, paste0(fn, ".pdf")), p, width = 11, height = 6.6, bg = "white", device = qpdf)
  ggsave(file.path(FIG, paste0(fn, ".png")), p, width = 11, height = 6.6, dpi = 200, bg = "white") }
