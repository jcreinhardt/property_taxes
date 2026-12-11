# Script 51's log_ntr event studies for each AGI class separately (user, 2026-12-10): log returns (N1) and log people (N2) of the
# class on the county's log change in the net-of-tax rate,
#   log y_cgt = sum_{k != 2016} beta_gk 1[t = k] x dN18_c + county FE + year FE (or county + state x year FE), one regression per class g,
#   dN18_c = log((100 - tau_c,2018) / (100 - tau_c,2017)); beta = elasticity w.r.t. the net-of-tax rate, 2016 = 0.
#   TY2011-2022, without Florida and Texas, weighted by the county's 2016 returns (all classes, as in 47 and 51), SE clustered by state.
# AGI classes (nominal; SOI county files by size of AGI, build/soi/19): TY2012-2022 stubs 1-8 = no AGI (under $1), $1-10k, $10-25k,
#   $25-50k, $50-75k, $75-100k, $100-200k, $200k+. TY2011 has 7 stubs with one $1-25k class: stubs 1, 3-7 map to the 2012 classes
#   no AGI, $25-50k ... $200k+; the $1-10k and $10-25k classes are missing in 2011 (their 2011 coefficient is not estimated).
# Starred (folded, fewer than 20 returns) and zero cells are missing; the class that received a fold keeps its published value.
# Pooled: dN18 x (year >= 2018); Wald tests pre = 2011-15 and 2017 (2012-15 and 2017 where 2011 is missing), post = 2018-22.
# Inputs: data/built/soi/county_taxsim_rates.csv, data/built/soi/county_agi_excel.csv.gz.
# Outputs: output/designs/acs_itemizer/52_county_agi_class_event_studies.{txt,csv},
#   figures/52_es_agi_class.{pdf,png} (county and year FE), figures/52_es_agi_class_stateyear.{pdf,png} (county and state x year FE).
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
REF <- 2016L; DROP <- c("FL", "TX")
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures")
qpdf <- function(filename, ...) grDevices::quartz(type = "pdf", file = filename, ...)

CL <- c("No AGI", "$1–10k", "$10–25k", "$25–50k", "$50–75k", "$75–100k", "$100–200k", "$200k+")
S <- fread(file.path(DATA, "built/soi/county_taxsim_rates.csv"))
E <- dcast(S[year %in% 2017:2018], statefips + countyfips + state ~ year, value.var = "tau")[!is.na(`2017`) & !is.na(`2018`),
       .(statefips, countyfips, state, dN18 = log((100 - `2018`) / (100 - `2017`)))]
X <- fread(file.path(DATA, "built/soi/county_agi_excel.csv.gz"), select = c("year", "statefips", "countyfips", "agi_stub", "N1", "N2"))[countyfips != 0]
W <- X[year == 2016 & agi_stub == 0, .(statefips, countyfips, w16 = N1)]
X <- X[agi_stub > 0]
X[, cls := fifelse(year == 2011L, c(1L, NA, 4L, 5L, 6L, 7L, 8L)[agi_stub], agi_stub)]
D <- merge(merge(X[!is.na(cls)], E, by = c("statefips", "countyfips")), W, by = c("statefips", "countyfips"))[!state %in% DROP]
lg <- function(x) fifelse(!is.na(x) & x > 0, log(pmax(x, 1e-9)), NA_real_)
D[, `:=`(county = statefips * 1000L + countyfips, post = as.integer(year >= 2018L), l_ret = lg(N1), l_pers = lg(N2))]

FE <- c(cy = "county + year", csy = "county + state^year")
FEL <- c(cy = "County and year FE", csy = "County and state × year FE")
OC <- c(l_ret = "Returns", l_pers = "People")
ES <- list(); PL <- list()
for (g in 1:8) for (v in names(OC)) for (fe in names(FE)) { d <- D[cls == g]
  m <- feols(as.formula(sprintf("%s ~ i(year, dN18, ref = %d) | %s", v, REF, FE[[fe]])), d, weights = ~w16, cluster = ~state, notes = FALSE)
  ct <- as.data.table(coeftable(m), keep.rownames = "t")[, .(year = as.integer(sub("year::(\\d+):.*", "\\1", t)), b = Estimate, se = `Std. Error`)]
  ES[[paste(g, v, fe)]] <- rbind(ct, data.table(year = REF, b = 0, se = 0))[order(year)][, `:=`(cls = g, outcome = v, fe = fe)]
  pre <- wald(m, keep = "year::(201[1-5]|2017)", print = FALSE); po <- wald(m, keep = "year::20(1[89]|2[0-2])", print = FALSE)
  mp <- feols(as.formula(sprintf("%s ~ dN18:post | %s", v, FE[[fe]])), d, weights = ~w16, cluster = ~state, notes = FALSE)
  PL[[paste(g, v, fe)]] <- data.table(cls = g, outcome = v, fe = fe, b = coef(mp)[[1]], se = se(mp)[[1]], n = nobs(m), counties = uniqueN(d[!is.na(get(v)), county]),
                                      pre_p = pre$p, post_p = po$p) }
ES <- rbindlist(ES)[, `:=`(lo = b - 1.96 * se, hi = b + 1.96 * se)]; PL <- rbindlist(PL)
fwrite(rbind(PL[, .(type = "pooled", fe = FE[fe], agi_class = CL[cls], outcome, year = NA_integer_, b, se, n)],
             ES[, .(type = "event study", fe = FE[fe], agi_class = CL[cls], outcome, year, b, se, n = NA_integer_)]), file.path(OUT, "52_county_agi_class_event_studies.csv"))

st <- function(b, se) sprintf("%+.2f (%.2f)%s", b, se, fifelse(abs(b / se) > 2.576, "***", fifelse(abs(b / se) > 1.96, "**", fifelse(abs(b / se) > 1.645, "*", ""))))
sink(file.path(OUT, "52_county_agi_class_event_studies.txt"), split = TRUE)
cat(sprintf("Log returns and log people (N2) by AGI class on dN18 x year, TY2011-2022 (2012- for $1-10k and $10-25k), ref %d, without %s;\n", REF, paste(DROP, collapse = " and ")))
cat("county FE and year or state x year FE; weighted by the county's 2016 returns (all classes); SE clustered by state. Elasticities w.r.t. the net-of-tax rate.\n")
cat(sprintf("Counties %s\n\n", format(uniqueN(D$county), big.mark = ",")))
cat("Class shares of returns and people, sample counties (2016 / 2022):\n")
sh <- D[year %in% c(2016, 2022), .(ret = sum(N1, na.rm = TRUE), pers = sum(N2, na.rm = TRUE)), by = .(year, cls)][, `:=`(ret = 100 * ret / sum(ret), pers = 100 * pers / sum(pers)), by = year]
print(dcast(sh[, .(class = factor(CL[cls], CL), year, v = sprintf("returns %4.1f%%  people %4.1f%%", ret, pers))], class ~ year, value.var = "v"))
cat("\nPooled: coefficient on dN18 x (year >= 2018); Wald p-values of the event study (pre: 2011-15 and 2017; post: 2018-22)\n")
for (fx in names(FE)) { cat(sprintf("\n-- %s\n", FEL[[fx]]))
  print(dcast(PL[fe == fx, .(class = factor(CL[cls], CL), outcome = OC[outcome], v = sprintf("%s  pre p %.3f  post p %.3f", st(b, se), pre_p, post_p))], class ~ outcome, value.var = "v")) }
for (fx in names(FE)) for (v in names(OC)) { cat(sprintf("\nEvent study, log %s, %s\n", tolower(OC[[v]]), FEL[[fx]]))
  print(dcast(ES[fe == fx & outcome == v & year != REF, .(class = factor(CL[cls], CL), year, v = sprintf("%+.2f (%.2f)", b, se))], class ~ year, value.var = "v")) }
sink()

pd <- position_dodge(width = 0.35)
COL <- c(Returns = "#ef8a62", People = "#2166ac")
SL <- sprintf("%s counties in %d states and DC (without Florida and Texas)", format(uniqueN(D$county), big.mark = ","), uniqueN(D[state != "DC", state]))
for (fx in names(FE)) {
  g <- ES[fe == fx][, `:=`(panel = factor(CL[cls], CL), what = factor(OC[outcome], names(COL)))]
  p <- ggplot(g, aes(year, b, colour = what)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey50") +
    geom_errorbar(aes(ymin = lo, ymax = hi), width = 0, linewidth = 0.5, position = pd) + geom_line(linewidth = 0.6, position = pd) + geom_point(size = 1.4, position = pd) +
    facet_wrap(~panel, nrow = 2, scales = "free_y") + scale_x_continuous(breaks = seq(2012, 2022, 4L)) + scale_colour_manual(values = COL, name = NULL) +
    labs(x = "Tax year", y = NULL, title = sprintf("Returns and people by AGI class and the 2017–18 change in the net-of-tax rate, %s", sub("^C", "c", FEL[[fx]])),
         subtitle = sprintf("Log returns or log people (N2: exemptions to TY2017, individuals from TY2018) in the AGI class on county fixed effects, %s, and year × the county's log change in\nthe net-of-tax rate (1 − effective state income tax rate after the federal deduction), TY2017 to TY2018; elasticity w.r.t. the net-of-tax rate, 2016 = 0. Nominal AGI classes;\n$1–10k and $10–25k from TY2012. %s. Weighted by 2016 returns. Bars: 95%% CI, clustered by state. Dashed line: SALT cap.",
                            if (fx == "cy") "year fixed effects" else "state × year fixed effects", SL)) +
    theme_ptax(9) + theme(plot.subtitle = element_text(size = 7), legend.position = "bottom")
  fn <- if (fx == "cy") "52_es_agi_class" else "52_es_agi_class_stateyear"
  ggsave(file.path(FIG, paste0(fn, ".pdf")), p, width = 9.6, height = 6.4, bg = "white", device = qpdf)
  ggsave(file.path(FIG, paste0(fn, ".png")), p, width = 9.6, height = 6.4, dpi = 200, bg = "white") }
