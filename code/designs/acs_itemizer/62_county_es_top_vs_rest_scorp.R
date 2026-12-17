# Script 47's log_ntr county event study of returns, split two ways, each pair in one graph (user, 2026-12-13):
#   (1) returns with AGI of $200k or more vs all other returns (total returns minus the $200k+ class; county-years with a published,
#       positive $200k+ class for both series; 2011's $200k+ class is class 7, later class 8);
#   (2) all returns vs returns without partnership / S-corp income (N1 - N26270, N26270 = returns with partnership / S-corp net income
#       or loss; in the county files from TY2013, so this series runs TY2013-2022);
#   (3) total AGI vs AGI minus partnership / S-corp net income (A00100 - A26270, TY2013-2022; user, 2026-12-13; non-positive
#       differences missing);
#   (4) partnership / S-corp income alone: returns with it (N26270) and its net amount (A26270), TY2013-2022 (user, 2026-12-13;
#       zero counts and non-positive amounts missing);
#   (5) AGI of $200k+ returns vs that AGI minus their partnership / S-corp net income (class rows, A00100 - A26270; the second from
#       TY2013; county-years with a published, positive value; user, 2026-12-13).
#   log y_ct = sum_{k != 2016} beta_k 1[t = k] x dN18_c [+ sum_k 1[t = k] x (2016 log mean AGI per return_c, 2017 age shares_c)' g_k] + county FE + FE_t,
#   dN18 = log((100 - tau18) / (100 - tau17)), post-itemisation state income tax rate (build/soi/22); FE_t = year or state x year;
#   controls: none (47) or 58's 2016 log mean AGI per return and 2017 age shares (20-24 ... 75+) x year.
#   Sample as 58: counties with dN18, 2016 returns, income and age shares, without Florida and Texas. TY2011-2022, ref 2016,
#   weights = the county's 2016 total returns (all series), SE clustered by state; pooled dN18 x (year >= 2018); pre-period Wald test.
# Inputs: data/built/soi/county_taxsim_rates.csv, county_agi_excel.csv.gz, data/built/geo/county_demographics_2017.csv.
# Outputs: output/designs/acs_itemizer/62_county_es_top_vs_rest_scorp.{txt,csv}, figures/62_es_top_vs_rest.{pdf,png}, figures/62_es_returns_vs_no_scorp.{pdf,png},
#   figures/62_es_agi_vs_no_scorp.{pdf,png}, figures/62_es_scorp_returns_amount.{pdf,png},
#   figures/62_es_top_agi_vs_no_scorp.{pdf,png}.
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
REF <- 2016L; DROP <- c("FL", "TX")
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures")
qpdf <- function(filename, ...) grDevices::quartz(type = "pdf", file = filename, ...)

S <- fread(file.path(DATA, "built/soi/county_taxsim_rates.csv"))
E <- dcast(S[year %in% 2017:2018], statefips + countyfips + state ~ year, value.var = "tau")[!is.na(`2017`) & !is.na(`2018`),
       .(statefips, countyfips, state, dN18 = log((100 - `2018`) / (100 - `2017`)))]
X <- fread(file.path(DATA, "built/soi/county_agi_excel.csv.gz"), select = c("year", "statefips", "countyfips", "agi_stub", "N1", "N26270", "A00100", "A26270"))[countyfips != 0]
I16 <- X[year == 2016 & agi_stub == 0 & N1 > 0 & A00100 > 0, .(statefips, countyfips, l_mean16 = log(1e3 * A00100 / N1))]
X[, top := fifelse(year == 2011L, 7L, 8L)]
Y <- merge(X[agi_stub == 0, .(year, statefips, countyfips, returns = N1, scorp = N26270, agi = A00100, agi_scorp = A26270)], X[agi_stub == top, .(year, statefips, countyfips, returns_top = N1, agi_top = A00100, scorp_top = A26270)],
           by = c("year", "statefips", "countyfips"), all.x = TRUE)
W <- Y[year == 2016, .(statefips, countyfips, w16 = returns)]
AGE <- c("a20_24", "a25_34", "a35_44", "a45_54", "a55_64", "a65_74", "a75p")
G <- fread(file.path(DATA, "built/geo/county_demographics_2017.csv"), select = c("statefips", "countyfips", AGE))
D <- Reduce(function(a, b) merge(a, b, by = c("statefips", "countyfips")), list(Y, E, W, I16, G))[!state %in% DROP]
lg <- function(x) fifelse(!is.na(x) & x > 0, log(pmax(x, 1e-9)), NA_real_)
okt <- D$returns_top > 0 & !is.na(D$returns_top)
D[, `:=`(county = statefips * 1000L + countyfips, post = as.integer(year >= 2018L), l_ret = lg(returns),
         l_top = fifelse(okt, lg(returns_top), NA_real_), l_rest = fifelse(okt, lg(returns - returns_top), NA_real_),
         l_noscorp = lg(returns - scorp), l_ret13 = fifelse(year >= 2013L, lg(returns), NA_real_),
         l_agi = lg(agi), l_agi_noscorp = lg(agi - agi_scorp), l_agi13 = fifelse(year >= 2013L, lg(agi), NA_real_),
         l_scorp_n = lg(scorp), l_scorp_a = lg(agi_scorp),
         l_agi_top = lg(agi_top), l_agi_top_noscorp = lg(agi_top - scorp_top))]
D[, l_agi_top_same := fifelse(!is.na(l_agi_top_noscorp), l_agi_top, NA_real_)]

OC <- c(l_top = "Returns, AGI $200k or more", l_rest = "All other returns (under $200k)", l_ret = "All returns",
        l_noscorp = "Returns without partnership / S-corp income", l_ret13 = "All returns, TY2013-2022",
        l_agi = "Total AGI", l_agi_noscorp = "AGI minus partnership / S-corp income", l_agi13 = "Total AGI, TY2013-2022",
        l_scorp_n = "Returns with partnership / S-corp income", l_scorp_a = "Partnership / S-corp net income",
        l_agi_top = "AGI of $200k+ returns", l_agi_top_noscorp = "AGI of $200k+ returns minus their partnership / S-corp income",
        l_agi_top_same = "AGI of $200k+ returns, same county-years as the line above")
FE <- c(cy = "county + year", csy = "county + state^year"); FEL <- c(cy = "County and year FE", csy = "County and state × year FE")
CT <- c(none = "No controls (47)", incage = "+ 2016 log mean AGI and 2017 age shares × year (58)")
ctl <- function(c) if (c == "incage") paste0(sprintf(" + i(year, l_mean16, ref = %d)", REF), paste(sprintf(" + i(year, %s, ref = %d)", AGE, REF), collapse = "")) else ""
ES <- list(); PL <- list()
for (v in names(OC)) for (fe in names(FE)) for (c in names(CT)) { d <- D[!is.na(get(v))]
  m <- feols(as.formula(sprintf("%s ~ i(year, dN18, ref = %d)%s | %s", v, REF, ctl(c), FE[[fe]])), d, weights = ~w16, cluster = ~state, notes = FALSE)
  ct <- as.data.table(coeftable(m), keep.rownames = "t")[grepl(":dN18$", t), .(year = as.integer(sub("year::(\\d+):.*", "\\1", t)), b = Estimate, se = `Std. Error`)]
  ES[[paste(v, fe, c)]] <- rbind(ct, data.table(year = REF, b = 0, se = 0))[order(year)][, `:=`(outcome = v, fe = fe, ctrl = c)]
  pre <- tryCatch(wald(m, keep = "year::(201[1-5]|2017):dN18", print = FALSE), error = function(e) NULL)
  mp <- feols(as.formula(sprintf("%s ~ dN18:post%s | %s", v, ctl(c), FE[[fe]])), d, weights = ~w16, cluster = ~state, notes = FALSE)
  PL[[paste(v, fe, c)]] <- data.table(outcome = v, fe = fe, ctrl = c, b = coef(mp)[["dN18:post"]], se = se(mp)[["dN18:post"]], counties = uniqueN(d$county),
                                      years = paste(range(d$year), collapse = "-"), pre_p = if (is.list(pre)) pre$p else NA_real_) }
ES <- rbindlist(ES)[, `:=`(lo = b - 1.96 * se, hi = b + 1.96 * se)]; PL <- rbindlist(PL)
fwrite(rbind(PL[, .(type = "pooled", outcome = OC[outcome], fe = FE[fe], controls = CT[ctrl], year = NA_integer_, b, se, counties, years, pre_p)],
             ES[, .(type = "event study", outcome = OC[outcome], fe = FE[fe], controls = CT[ctrl], year, b, se, counties = NA_integer_, years = NA_character_, pre_p = NA_real_)]),
       file.path(OUT, "62_county_es_top_vs_rest_scorp.csv"))

st <- function(b, se) sprintf("%+.2f (%.2f)%s", b, se, fifelse(abs(b / se) > 2.576, "***", fifelse(abs(b / se) > 1.96, "**", fifelse(abs(b / se) > 1.645, "*", ""))))
sink(file.path(OUT, "62_county_es_top_vs_rest_scorp.txt"), split = TRUE)
cat(sprintf("Script 47 (log_ntr): $200k+ vs other returns; all returns vs returns without partnership / S-corp income. TY2011-2022, ref %d, without %s, 2016-return weights, SE by state\n", REF, paste(DROP, collapse = " and ")))
cat(sprintf("Returns with partnership / S-corp income, 2016: %.1f%% of returns in the sample (county files report them from TY2013)\n", 100 * D[year == 2016, sum(scorp) / sum(returns)]))
cat(sprintf("Partnership / S-corp net income, 2016: %.1f%% of AGI in the sample; county-years with AGI minus it <= 0 (dropped): %d\n", 100 * D[year == 2016, sum(agi_scorp) / sum(agi)], D[year >= 2013L, sum(agi - agi_scorp <= 0)]))
cat(sprintf("County-years TY2013-2022 with no partnership / S-corp returns: %d; with non-positive partnership / S-corp net income: %d (missing in logs)\n", D[year >= 2013L, sum(scorp == 0)], D[year >= 2013L, sum(agi_scorp <= 0)]))
cat(sprintf("$200k+ class, TY2013-2022: county-years with AGI published %d, partnership / S-corp income published %d, AGI minus it > 0 %d of %d; partnership / S-corp share of $200k+ AGI 2016: %.1f%%\n",
            D[year >= 2013L, sum(!is.na(agi_top))], D[year >= 2013L, sum(!is.na(scorp_top))], D[year >= 2013L, sum(!is.na(l_agi_top_noscorp))], D[year >= 2013L, .N],
            100 * D[year == 2016 & !is.na(scorp_top) & !is.na(agi_top), sum(scorp_top) / sum(agi_top)]))
cat(sprintf("$200k+ returns, 2016: %.1f%% of returns in the sample\n", 100 * D[year == 2016 & okt, sum(returns_top) / sum(returns)]))
cat("\nPooled: coefficient on dN18 x (year >= 2018); p = pre-period Wald test (2011-15, 2017; TY2013-2022 series: 2013-15, 2017)\n")
print(dcast(PL[, .(outcome = factor(OC[outcome], OC), counties, years, col = factor(paste(FEL[fe], "|", CT[ctrl]), c(outer(FEL, CT, paste, sep = " | "))), v = sprintf("%s p%.2f", st(b, se), pre_p))][, counties := max(counties), by = outcome],
            outcome + counties + years ~ col, value.var = "v"), row.names = FALSE)
for (c in names(CT)) for (f in names(FE)) { cat(sprintf("\nEvent study, %s, %s\n", FEL[[f]], CT[[c]]))
  print(dcast(ES[ctrl == c & fe == f & year != REF, .(outcome = factor(OC[outcome], OC), year, v = sprintf("%+.2f (%.2f)", b, se))], outcome ~ year, value.var = "v"), row.names = FALSE) }
sink()

pd <- position_dodge(width = 0.4)
CS <- c(none = "No controls", incage = "+ income and age × year")
esp <- function(vs, cols, title, note, what = "returns") { g <- ES[outcome %in% vs][, `:=`(oc = factor(OC[outcome], OC[vs]), fel = factor(FEL[fe], FEL), ctl = factor(CS[ctrl], CS))]
  ggplot(g, aes(year, b, colour = oc)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey50") +
    geom_errorbar(aes(ymin = lo, ymax = hi), width = 0, linewidth = 0.45, position = pd) + geom_line(linewidth = 0.55, position = pd) + geom_point(size = 1.3, position = pd) +
    facet_grid(ctl ~ fel, scales = "free_y") + scale_x_continuous(breaks = seq(2012, 2022, 2L)) + scale_colour_manual(values = setNames(cols, OC[vs]), name = NULL) +
    labs(x = "Tax year", y = "Elasticity w.r.t. the net-of-tax rate", title = title,
         subtitle = paste0("Log ", what, " on county fixed effects, year or state × year fixed effects and year × the county's log change in the net-of-tax rate (post-itemisation state income tax rate,\n",
                           "TY2017 to TY2018); bottom row adds year × the county's 2016 log mean AGI per return and 2017 age shares. 2016 = 0. ", note, "\n",
                           "Without Florida and Texas. Weighted by 2016 returns. Bars: 95% CI, clustered by state. Dashed line: SALT cap.")) +
    theme_ptax(9) + theme(plot.subtitle = element_text(size = 7), legend.position = "bottom") }
sv <- function(p, fn) { ggsave(file.path(FIG, paste0(fn, ".pdf")), p, width = 9.6, height = 6.4, bg = "white", device = qpdf)
  ggsave(file.path(FIG, paste0(fn, ".png")), p, width = 9.6, height = 6.4, dpi = 200, bg = "white") }
sv(esp(c("l_top", "l_rest"), c("#b2182b", "#2166ac"), "County returns with AGI of $200k or more and all other returns, on the 2017–18 change in the net-of-tax rate",
       "Both series on county-years with a published $200k+ class."), "62_es_top_vs_rest")
sv(esp(c("l_ret", "l_noscorp"), c("grey35", "#e08214"), "County returns with and without partnership / S-corp filers, on the 2017–18 change in the net-of-tax rate",
       "Returns without partnership / S-corp income = all returns minus N26270, from TY2013."), "62_es_returns_vs_no_scorp")
sv(esp(c("l_agi", "l_agi_noscorp"), c("grey35", "#8c510a"), "County AGI with and without partnership / S-corp income, on the 2017–18 change in the net-of-tax rate",
       "AGI minus partnership / S-corp net income (A26270), from TY2013.", "AGI"), "62_es_agi_vs_no_scorp")
sv(esp(c("l_scorp_n", "l_scorp_a"), c("#e08214", "#542788"), "County partnership / S-corp filers and income, on the 2017–18 change in the net-of-tax rate",
       "N26270 and A26270, from TY2013; zero counts and non-positive amounts missing.", "partnership / S-corp returns and net income"), "62_es_scorp_returns_amount")
sv(esp(c("l_agi_top", "l_agi_top_noscorp"), c("#b2182b", "#8c510a"), "County AGI of $200k+ returns with and without their partnership / S-corp income, on the 2017–18 change in the net-of-tax rate",
       "Second series: $200k+ AGI minus $200k+ partnership / S-corp net income, from TY2013.", "AGI of $200k+ returns"), "62_es_top_agi_vs_no_scorp")
