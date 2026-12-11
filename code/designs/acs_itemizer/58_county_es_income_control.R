# Script 47's log_ntr event studies (log returns, log $200k+ returns on dN18 x year; and log people, log people on $200k+ returns as in 51) conditioning on the county's 2016 income and, in a
# third version, also its 2017 age shares (build/geo/10; 20-24 ... 75+, 0-19 omitted) x year, as in 53 (user, 2026-12-10;
# 2026-12-10: within states dN18 is almost an income ranking; condition on income to keep the variation from itemisation intensity,
# local income taxes, household composition, income mix):
#   log y_ct = sum_{k != 2016} beta_k 1[t = k] x dN18_c [+ sum_{k != 2016} gamma_k 1[t = k] x log(mean AGI per return)_c,2016] + county FE + FE_t,
#   2016 log mean AGI per return from the county files (AGI / returns, county total row); FE_t = year or state x year.
#   Samples: all counties of 47 and 56's subsets (a) and (b). Same design otherwise: TY2011-2022, ref 2016, without Florida and Texas,
#   2016-return weights, SE clustered by state; pooled dN18 x (year >= 2018). Also: how much of dN18 the 2016 income explains.
# Inputs: data/built/soi/county_taxsim_rates.csv, county_agi_excel.csv.gz, data/built/geo/county_demographics_2017.csv,
#   output/validation/soi/04_zip_vs_county_salt.csv.
# Outputs: output/designs/acs_itemizer/58_county_es_income_control.{txt,csv}, figures/58_es_income_control.{pdf,png} (all counties),
#   figures/58_es_income_control_subsets.{pdf,png} (returns), figures/58_es_income_control_subsets_people.{pdf,png} (people).
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
REF <- 2016L; DROP <- c("FL", "TX")
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures")
qpdf <- function(filename, ...) grDevices::quartz(type = "pdf", file = filename, ...)

S <- fread(file.path(DATA, "built/soi/county_taxsim_rates.csv"))
E <- dcast(S[year %in% 2017:2018], statefips + countyfips + state ~ year, value.var = "tau")[!is.na(`2017`) & !is.na(`2018`),
       .(statefips, countyfips, state, dN18 = log((100 - `2018`) / (100 - `2017`)))]
X <- fread(file.path(DATA, "built/soi/county_agi_excel.csv.gz"), select = c("year", "statefips", "countyfips", "agi_stub", "N1", "N2", "A00100", "A18425"))[countyfips != 0]
I16 <- X[year == 2016 & agi_stub == 0 & N1 > 0 & A00100 > 0, .(statefips, countyfips, l_mean16 = log(1e3 * A00100 / N1))]
X[, top := fifelse(year == 2011L, 7L, 8L)]
Y <- merge(X[agi_stub == 0, .(year, statefips, countyfips, returns = N1, persons = N2)], X[agi_stub == top, .(year, statefips, countyfips, returns_top = N1, persons_top = N2)], by = c("year", "statefips", "countyfips"))
W <- Y[year == 2016, .(statefips, countyfips, w16 = returns)]
AGE <- c("a20_24", "a25_34", "a35_44", "a45_54", "a55_64", "a65_74", "a75p")
G <- fread(file.path(DATA, "built/geo/county_demographics_2017.csv"), select = c("statefips", "countyfips", AGE))
D <- merge(merge(merge(merge(Y, E, by = c("statefips", "countyfips")), W, by = c("statefips", "countyfips")), I16, by = c("statefips", "countyfips")), G, by = c("statefips", "countyfips"))[!state %in% DROP]
D[, `:=`(county = statefips * 1000L + countyfips, post = as.integer(year >= 2018L), l_ret = log(returns), l_top = fifelse(returns_top > 0, log(returns_top), NA_real_),
         l_pers = log(persons), l_pers_top = fifelse(!is.na(persons_top) & persons_top > 0, log(persons_top), NA_real_))]

V <- fread(file.path(OUTPUT, "validation/soi/04_zip_vs_county_salt.csv"))[year %in% 2017:2018]
A <- V[, .(ok = .N == 2L & all(!is.na(share_a18425_pct) & share_a18425_pct >= 90 & share_a18425_pct <= 110)), by = cfips][ok == TRUE, cfips]
B <- X[year %in% 2017:2018 & agi_stub >= 2, .(cens = any(is.na(A18425))), by = .(county = statefips * 1000L + countyfips)][cens == FALSE, county]
SAMP <- list(all = unique(D$county), a = intersect(unique(D$county), A), b = intersect(unique(D$county), B))
SL <- c(all = "All counties (47)", a = "(a) ZIP-observed deductions within 10% of the county total", b = "(b) deductions censored in no AGI class")
w0 <- D[year == 2016]
SH <- rbindlist(lapply(names(SAMP), function(s) data.table(sample = SL[[s]], counties = length(SAMP[[s]]), pct_counties = 100 * length(SAMP[[s]]) / length(SAMP$all),
                                                          pct_returns_2016 = 100 * w0[county %in% SAMP[[s]], sum(w16)] / w0[, sum(w16)])))
ab <- length(intersect(SAMP$a, SAMP$b))

FE <- c(cy = "county + year", csy = "county + state^year"); FEL <- c(cy = "County and year FE", csy = "County and state × year FE")
OC <- c(l_ret = "Log returns", l_pers = "Log people", l_top = "Log returns, AGI $200k or more", l_pers_top = "Log people on $200k+ returns")   # people = N2 (51), added 2026-12-10
CT <- c(none = "No controls (47 / 56)", inc = "+ 2016 log mean AGI × year", incage = "+ 2016 log mean AGI and 2017 age shares × year")
ctl <- function(c) paste0(if (c %in% c("inc", "incage")) sprintf(" + i(year, l_mean16, ref = %d)", REF) else "",
                          if (c == "incage") paste(sprintf(" + i(year, %s, ref = %d)", AGE, REF), collapse = "") else "")
ES <- list(); PL <- list()
for (s in names(SAMP)) for (v in names(OC)) for (fe in names(FE)) for (c in names(CT)) { d <- D[county %in% SAMP[[s]]]
  m <- feols(as.formula(sprintf("%s ~ i(year, dN18, ref = %d)%s | %s", v, REF, ctl(c), FE[[fe]])), d, weights = ~w16, cluster = ~state, notes = FALSE)
  ct <- as.data.table(coeftable(m), keep.rownames = "t")[grepl(":dN18$", t), .(year = as.integer(sub("year::(\\d+):.*", "\\1", t)), b = Estimate, se = `Std. Error`)]
  ES[[paste(s, v, fe, c)]] <- rbind(ct, data.table(year = REF, b = 0, se = 0))[order(year)][, `:=`(sample = s, outcome = v, fe = fe, ctrl = c)]
  pre <- tryCatch(wald(m, keep = "year::(201[1-5]|2017):dN18", print = FALSE), error = function(e) NULL)
  mp <- feols(as.formula(sprintf("%s ~ dN18:post%s | %s", v, ctl(c), FE[[fe]])), d, weights = ~w16, cluster = ~state, notes = FALSE)
  PL[[paste(s, v, fe, c)]] <- data.table(sample = s, outcome = v, fe = fe, ctrl = c, b = coef(mp)[["dN18:post"]], se = se(mp)[["dN18:post"]], counties = uniqueN(d$county), pre_p = if (is.list(pre)) pre$p else NA_real_) }
ES <- rbindlist(ES)[, `:=`(lo = b - 1.96 * se, hi = b + 1.96 * se)]; PL <- rbindlist(PL)
fwrite(rbind(PL[, .(type = "pooled", sample = SL[sample], outcome = OC[outcome], fe = FE[fe], controls = CT[ctrl], year = NA_integer_, b, se, counties, pre_p)],
             ES[, .(type = "event study", sample = SL[sample], outcome = OC[outcome], fe = FE[fe], controls = CT[ctrl], year, b, se, counties = NA_integer_, pre_p = NA_real_)]),
       file.path(OUT, "58_county_es_income_control.csv"))

st <- function(b, se) sprintf("%+.2f (%.2f)%s", b, se, fifelse(abs(b / se) > 2.576, "***", fifelse(abs(b / se) > 1.96, "**", fifelse(abs(b / se) > 1.645, "*", ""))))
sink(file.path(OUT, "58_county_es_income_control.txt"), split = TRUE)
wd <- function(v, g, w) v - ave(v * w, g, FUN = sum) / ave(w, g, FUN = sum)
for (fx in c("none", "state")) { z <- copy(w0); if (fx == "state") z[, `:=`(dN18 = wd(dN18, state, w16), l_mean16 = wd(l_mean16, state, w16))]
  r <- cov.wt(z[, .(dN18, l_mean16)], z$w16, cor = TRUE)$cor[1, 2]
  cat(sprintf("dN18 on 2016 log mean AGI (%s): correlation %.3f, R2 %.3f\n", if (fx == "none") "across counties" else "within states", r, r^2)) }
cat(sprintf("Script 47 (log_ntr) with and without 2016 log mean AGI x year; county subsets; TY2011-2022, ref %d, without %s, 2016-return weights, SE by state\n\nShares of the 47 sample:\n", REF, paste(DROP, collapse = " and ")))
print(SH[, lapply(.SD, function(x) if (is.numeric(x)) round(x, 1) else x)])
cat(sprintf("Counties in both (a) and (b): %d\n", ab))
cat("\nPooled: coefficient on dN18 x (year >= 2018); pre-period Wald p (2011-15, 2017)\n")
print(dcast(PL[, .(outcome = OC[outcome], fe = FEL[fe], ctrl = factor(CT[ctrl], CT), sample = factor(SL[sample], SL), v = sprintf("%s p %.2f", st(b, se), pre_p))], outcome + fe + ctrl ~ sample, value.var = "v"))
for (s in names(SAMP)) for (c in names(CT)) { cat(sprintf("\nEvent study, %s, %s\n", SL[[s]], CT[[c]]))
  print(dcast(ES[sample == s & ctrl == c & year != REF, .(outcome = OC[outcome], fe = FEL[fe], year, v = sprintf("%+.2f (%.2f)", b, se))], outcome + fe ~ year, value.var = "v")) }
sink()

pd <- position_dodge(width = 0.4)
COL <- setNames(c("grey45", "#1b7837", "#762a83"), CT)
esp <- function(g, title, facet) ggplot(g, aes(year, b, colour = ctl)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey50") +
  geom_errorbar(aes(ymin = lo, ymax = hi), width = 0, linewidth = 0.45, position = pd) + geom_line(linewidth = 0.55, position = pd) + geom_point(size = 1.2, position = pd) +
  facet + scale_x_continuous(breaks = seq(2012, 2022, 2L)) + scale_colour_manual(values = COL, name = NULL) +
  labs(x = "Tax year", y = NULL, title = title,
       subtitle = "Log outcome on county fixed effects, year or state × year fixed effects, year × the county's log change in the net-of-tax rate, TY2017 to TY2018, and year × the county's\n2016 log mean AGI per return (green), plus 2017 age shares (Census estimates, 20–24 … 75+; purple); elasticity, 2016 = 0.\nWithout Florida and Texas. Weighted by 2016 returns. Bars: 95% CI, clustered by state. Dashed line: SALT cap.") +
  theme_ptax(9) + theme(plot.subtitle = element_text(size = 7), legend.position = "bottom")
sv <- function(p, fn, w = 9.6, h = 6.4) { ggsave(file.path(FIG, paste0(fn, ".pdf")), p, width = w, height = h, bg = "white", device = qpdf)
  ggsave(file.path(FIG, paste0(fn, ".png")), p, width = w, height = h, dpi = 200, bg = "white") }
g <- ES[, `:=`(ctl = factor(CT[ctrl], CT), panel = factor(OC[outcome], OC), fel = factor(FEL[fe], FEL), smp = factor(c(all = "All counties", a = "(a)", b = "(b)")[sample], c("All counties", "(a)", "(b)")))]
sv(esp(g[sample == "all"], "County event studies of 47 conditioning on 2016 county income and 2017 age shares, all counties", facet_grid(fel ~ panel, scales = "free_y")), "58_es_income_control", 12, 6.4)
sv(esp(g[outcome %in% c("l_ret", "l_top")], "County event studies of 47 conditioning on 2016 income and 2017 age shares: all counties and subsets (a), (b)", facet_grid(fel ~ panel + smp, scales = "free_y")), "58_es_income_control_subsets", 12, 6.4)
sv(esp(g[outcome %in% c("l_pers", "l_pers_top")], "People: county event studies conditioning on 2016 income and 2017 age shares, all counties and subsets (a), (b)", facet_grid(fel ~ panel + smp, scales = "free_y")), "58_es_income_control_subsets_people", 12, 6.4)
