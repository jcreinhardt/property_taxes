# Script 58's three control versions for the other county outcomes (user, 2026-12-10): log returns and log people by AGI class (as 52)
# and log income by source (as 50), on the county's dN18 x year:
#   log y_ct = sum_{k != 2016} beta_k 1[t = k] x dN18_c [+ sum_k 1[t = k] x log(mean AGI per return)_c,2016] [+ sum_k 1[t = k] x A_c' g_k]
#              + county FE + year FE (or state x year FE);
#   controls: none; 2016 log mean AGI per return x year; that plus 2017 age shares x year (build/geo/10; 20-24 ... 75+, 0-19 omitted).
#   AGI classes (county files, build/soi/19; nominal): under $1 is left out; $1-10k, $10-25k (from TY2012; 2011 has one $1-25k class),
#   $25-50k, $50-75k, $75-100k, $100-200k, $200k+; starred (folded) and zero cells missing (as 52).
#   Income by source (as 50; county totals, $1,000s): total income and partnership / S-corp from TY2013; AGI, wages, interest, dividends,
#   capital gains, business income, IRA + pensions (A01750 in 2018), Social Security; non-positive values missing.
#   All counties of 47: TY2011-2022, ref 2016, without Florida and Texas, 2016-return weights, SE clustered by state; pooled dN18 x (year >= 2018).
# Inputs: data/built/soi/county_taxsim_rates.csv, county_agi_excel.csv.gz, data/built/geo/county_demographics_2017.csv.
# Outputs: output/designs/acs_itemizer/59_county_es_controls_bins_sources.{txt,csv};
#   figures/59_es_class_returns_{year,stateyear}.{pdf,png}, figures/59_es_class_people_{year,stateyear}.{pdf,png},
#   figures/59_es_income_sources_{year,stateyear}.{pdf,png}.
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
REF <- 2016L; DROP <- c("FL", "TX")
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures")
qpdf <- function(filename, ...) grDevices::quartz(type = "pdf", file = filename, ...)
setFixest_nthreads(1)

S <- fread(file.path(DATA, "built/soi/county_taxsim_rates.csv"))
E <- dcast(S[year %in% 2017:2018], statefips + countyfips + state ~ year, value.var = "tau")[!is.na(`2017`) & !is.na(`2018`),
       .(statefips, countyfips, state, dN18 = log((100 - `2018`) / (100 - `2017`)))]
AMT <- c(inc = "A02650", agi = "A00100", wages = "A00200", int = "A00300", div = "A00600", cg = "A01000", bus = "A00900", pscorp = "A26270", ss = "A02500")
X <- fread(file.path(DATA, "built/soi/county_agi_excel.csv.gz"), select = c("year", "statefips", "countyfips", "agi_stub", "N1", "N2", unname(AMT), "A01400", "A01700", "A01750"))[countyfips != 0]
W <- X[year == 2016 & agi_stub == 0, .(statefips, countyfips, w16 = N1, l_mean16 = log(1e3 * A00100 / N1))]
AGE <- c("a20_24", "a25_34", "a35_44", "a45_54", "a55_64", "a65_74", "a75p")
G <- fread(file.path(DATA, "built/geo/county_demographics_2017.csv"), select = c("statefips", "countyfips", AGE))
P <- merge(merge(E, W, by = c("statefips", "countyfips")), G, by = c("statefips", "countyfips"))[!state %in% DROP]
lg <- function(x) fifelse(!is.na(x) & x > 0, log(pmax(x, 1e-9)), NA_real_)
CL <- c("$1–10k", "$10–25k", "$25–50k", "$50–75k", "$75–100k", "$100–200k", "$200k+")
X[, cls := fifelse(agi_stub == 0L, 0L, fifelse(year == 2011L, c(NA, NA, 4L, 5L, 6L, 7L, 8L)[pmax(agi_stub, 1L)], agi_stub))]   # 2011: 1 = under $1, 2 = $1-25k (dropped)
# long panel of outcomes: class returns / people (cls 2-8), and county totals by source (cls 0)
LC <- rbind(X[cls %in% 2:8, .(year, statefips, countyfips, oid = paste0("ret_c", cls), y = lg(N1))], X[cls %in% 2:8, .(year, statefips, countyfips, oid = paste0("pers_c", cls), y = lg(N2))])
TT <- X[agi_stub == 0L, c(list(year = year, statefips = statefips, countyfips = countyfips), lapply(AMT, function(v) get(v)), list(pens = fifelse(year == 2018L, A01750, A01400 + A01700)))]
LS <- melt(TT, id.vars = c("year", "statefips", "countyfips"), variable.name = "oid", value.name = "y", variable.factor = FALSE)[, y := lg(y)]
L <- merge(rbind(LC, LS), P, by = c("statefips", "countyfips"))[!is.na(y)]
L[, `:=`(county = statefips * 1000L + countyfips, post = as.integer(year >= 2018L))]
OL <- c(setNames(paste("Log returns,", CL), paste0("ret_c", 2:8)), setNames(paste("Log people,", CL), paste0("pers_c", 2:8)),
        inc = "Total income", agi = "AGI", wages = "Wages", int = "Interest", div = "Dividends", cg = "Capital gains", bus = "Business income",
        pscorp = "Partnership / S-corp", pens = "IRA + pensions", ss = "Social Security")
setkey(L, oid)

FE <- c(cy = "county + year", csy = "county + state^year"); FEL <- c(cy = "County and year FE", csy = "County and state × year FE")
CT <- c(none = "No controls", inc = "+ 2016 log mean AGI × year", incage = "+ 2016 log mean AGI and 2017 age shares × year")
ctl <- function(c) paste0(if (c %in% c("inc", "incage")) sprintf(" + i(year, l_mean16, ref = %d)", REF) else "",
                          if (c == "incage") paste(sprintf(" + i(year, %s, ref = %d)", AGE, REF), collapse = "") else "")
RUN <- CJ(oid = names(OL), fe = names(FE), c = names(CT))
one <- function(o, fe, c) { d <- L[.(o)]
  m <- feols(as.formula(sprintf("y ~ i(year, dN18, ref = %d)%s | %s", REF, ctl(c), FE[[fe]])), d, weights = ~w16, cluster = ~state, notes = FALSE, warn = FALSE)
  ct <- as.data.table(coeftable(m), keep.rownames = "t")[grepl(":dN18$", t), .(year = as.integer(sub("year::(\\d+):.*", "\\1", t)), b = Estimate, se = `Std. Error`)]
  pre <- tryCatch(wald(m, keep = "year::(201[1-5]|2017):dN18", print = FALSE), error = function(e) NULL)
  mp <- feols(as.formula(sprintf("y ~ dN18:post%s | %s", ctl(c), FE[[fe]])), d, weights = ~w16, cluster = ~state, notes = FALSE, warn = FALSE)
  list(es = rbind(ct, data.table(year = REF, b = 0, se = 0))[order(year)][, `:=`(oid = o, fe = fe, ctrl = c)],
       pl = data.table(oid = o, fe = fe, ctrl = c, b = coef(mp)[["dN18:post"]], se = se(mp)[["dN18:post"]], counties = uniqueN(d$county),
                       years = paste(range(d$year), collapse = "-"), pre_p = if (is.list(pre)) pre$p else NA_real_)) }
RES <- parallel::mclapply(seq_len(nrow(RUN)), function(i) tryCatch(one(RUN$oid[i], RUN$fe[i], RUN$c[i]), error = function(e) conditionMessage(e)), mc.cores = as.integer(Sys.getenv("NCORE", "9")))
bad <- which(!sapply(RES, is.list)); if (length(bad)) { print(RUN[bad]); print(unique(unlist(RES[bad]))); stop("regressions failed") }
ES <- rbindlist(lapply(RES, `[[`, "es"))[, `:=`(lo = b - 1.96 * se, hi = b + 1.96 * se)]; PL <- rbindlist(lapply(RES, `[[`, "pl"))
fwrite(rbind(PL[, .(type = "pooled", outcome = OL[oid], fe = FE[fe], controls = CT[ctrl], year = NA_integer_, b, se, counties, years, pre_p)],
             ES[, .(type = "event study", outcome = OL[oid], fe = FE[fe], controls = CT[ctrl], year, b, se, counties = NA_integer_, years = NA_character_, pre_p = NA_real_)]),
       file.path(OUT, "59_county_es_controls_bins_sources.csv"))

st <- function(b, se) sprintf("%+.2f (%.2f)%s", b, se, fifelse(abs(b / se) > 2.576, "***", fifelse(abs(b / se) > 1.96, "**", fifelse(abs(b / se) > 1.645, "*", ""))))
sink(file.path(OUT, "59_county_es_controls_bins_sources.txt"), split = TRUE)
cat(sprintf("County event studies on dN18 x year with 58's control versions; TY2011-2022, ref %d, without %s, 2016-return weights, SE by state; %d counties\n",
            REF, paste(DROP, collapse = " and "), uniqueN(L$county)))
cat("Pooled: coefficient on dN18 x (year >= 2018), elasticity w.r.t. the net-of-tax rate; pre-period Wald p (2011-15, 2017)\n")
for (f in names(FE)) { cat(sprintf("\n-- %s\n", FEL[[f]]))
  print(dcast(PL[fe == f, .(outcome = factor(OL[oid], OL), years, ctrl = factor(CT[ctrl], CT), v = sprintf("%s p %.2f", st(b, se), pre_p))], outcome + years ~ ctrl, value.var = "v")) }
sink()

pd <- position_dodge(width = 0.5)
COL <- setNames(c("grey45", "#1b7837", "#762a83"), CT)
SUB <- "Log outcome on county fixed effects, %s, year × the county's log change in the net-of-tax rate (TY2017 to TY2018), and year × 2016 log mean AGI per return (green)\nplus 2017 age shares (purple); elasticity, 2016 = 0. %s Without Florida and Texas. Weighted by 2016 returns. Bars: 95%% CI, clustered by state. Dashed line: SALT cap."
FG <- list(class_returns = list(o = paste0("ret_c", 2:8), t = "Returns by AGI class", n = "Nominal AGI classes; $1–10k and $10–25k from TY2012."),
           class_people = list(o = paste0("pers_c", 2:8), t = "People by AGI class", n = "People = N2; nominal AGI classes; $1–10k and $10–25k from TY2012."),
           income_sources = list(o = c("inc", "agi", "wages", "int", "div", "cg", "bus", "pscorp", "pens", "ss"), t = "Income by source", n = "Total income and partnership / S-corp from TY2013."))
for (fg in names(FG)) for (f in names(FE)) { x <- FG[[fg]]
  g <- ES[fe == f & oid %in% x$o][, `:=`(panel = factor(OL[oid], OL[x$o]), ctl = factor(CT[ctrl], CT))]
  p <- ggplot(g, aes(year, b, colour = ctl)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey50") +
    geom_errorbar(aes(ymin = lo, ymax = hi), width = 0, linewidth = 0.4, position = pd) + geom_line(linewidth = 0.5, position = pd) + geom_point(size = 1, position = pd) +
    facet_wrap(~panel, nrow = 2, scales = "free_y") + scale_x_continuous(breaks = seq(2012, 2022, 4L)) + scale_colour_manual(values = COL, name = NULL) +
    labs(x = "Tax year", y = NULL, title = sprintf("%s by county and the 2017–18 change in the net-of-tax rate, %s", x$t, sub("^C", "c", FEL[[f]])),
         subtitle = sprintf(SUB, if (f == "cy") "year fixed effects" else "state × year fixed effects", x$n)) +
    theme_ptax(8) + theme(plot.subtitle = element_text(size = 6.5), legend.position = "bottom")
  fn <- sprintf("59_es_%s_%s", fg, if (f == "cy") "year" else "stateyear")
  ggsave(file.path(FIG, paste0(fn, ".pdf")), p, width = 11, height = 6.4, bg = "white", device = qpdf)
  ggsave(file.path(FIG, paste0(fn, ".png")), p, width = 11, height = 6.4, dpi = 200, bg = "white") }
