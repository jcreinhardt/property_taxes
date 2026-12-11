# Script 47's log_ntr event studies (log returns, log $200k+ returns on dN18 x year) on two county subsets (user, 2026-12-10):
#   (a) counties whose itemized state and local income tax deduction (A18425) observed in the ZIP files is within 10% of the county
#       total in both TY2017 and TY2018 (share in [90, 110], validation/soi/04: ZIP totals allocated by HUD residential ratios,
#       ZIP 99999 dropped);
#   (b) counties where A18425 is censored (starred, folded into another class) in no AGI class with AGI > 0 ($1-10k ... $200k+,
#       the classes of the rate procedure; the under-$1 class is never starred) in either TY2017 or TY2018 (the years of dN18).
#   Same design as 47: TY2011-2022, ref 2016, without Florida and Texas, county and year FE / county and state x year FE, weights =
#   2016 returns, SE clustered by state; pooled dN18 x (year >= 2018). Shares of the 47 sample: counties and 2016 returns.
# Inputs: data/built/soi/county_taxsim_rates.csv, county_agi_excel.csv.gz, output/validation/soi/04_zip_vs_county_salt.csv.
# Outputs: output/designs/acs_itemizer/56_county_es_coverage_subsets.{txt,csv}, figures/56_es_coverage_subsets.{pdf,png}.
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
REF <- 2016L; DROP <- c("FL", "TX")
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures")
qpdf <- function(filename, ...) grDevices::quartz(type = "pdf", file = filename, ...)

S <- fread(file.path(DATA, "built/soi/county_taxsim_rates.csv"))
E <- dcast(S[year %in% 2017:2018], statefips + countyfips + state ~ year, value.var = "tau")[!is.na(`2017`) & !is.na(`2018`),
       .(statefips, countyfips, state, dN18 = log((100 - `2018`) / (100 - `2017`)))]
X <- fread(file.path(DATA, "built/soi/county_agi_excel.csv.gz"), select = c("year", "statefips", "countyfips", "agi_stub", "N1", "A18425"))[countyfips != 0]
X[, top := fifelse(year == 2011L, 7L, 8L)]
Y <- merge(X[agi_stub == 0, .(year, statefips, countyfips, returns = N1)], X[agi_stub == top, .(year, statefips, countyfips, returns_top = N1)], by = c("year", "statefips", "countyfips"))
W <- Y[year == 2016, .(statefips, countyfips, w16 = returns)]
D <- merge(merge(Y, E, by = c("statefips", "countyfips")), W, by = c("statefips", "countyfips"))[!state %in% DROP]
D[, `:=`(county = statefips * 1000L + countyfips, post = as.integer(year >= 2018L), l_ret = log(returns), l_top = fifelse(returns_top > 0, log(returns_top), NA_real_))]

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
OC <- c(l_ret = "Log returns", l_top = "Log returns, AGI $200k or more")
ES <- list(); PL <- list()
for (s in names(SAMP)) for (v in names(OC)) for (fe in names(FE)) { d <- D[county %in% SAMP[[s]]]
  m <- feols(as.formula(sprintf("%s ~ i(year, dN18, ref = %d) | %s", v, REF, FE[[fe]])), d, weights = ~w16, cluster = ~state, notes = FALSE)
  ct <- as.data.table(coeftable(m), keep.rownames = "t")[, .(year = as.integer(sub("year::(\\d+):.*", "\\1", t)), b = Estimate, se = `Std. Error`)]
  ES[[paste(s, v, fe)]] <- rbind(ct, data.table(year = REF, b = 0, se = 0))[order(year)][, `:=`(sample = s, outcome = v, fe = fe)]
  pre <- wald(m, keep = "year::(201[1-5]|2017)", print = FALSE)
  mp <- feols(as.formula(sprintf("%s ~ dN18:post | %s", v, FE[[fe]])), d, weights = ~w16, cluster = ~state, notes = FALSE)
  PL[[paste(s, v, fe)]] <- data.table(sample = s, outcome = v, fe = fe, b = coef(mp)[[1]], se = se(mp)[[1]], counties = uniqueN(d$county), pre_p = if (is.list(pre)) pre$p else NA_real_) }
ES <- rbindlist(ES)[, `:=`(lo = b - 1.96 * se, hi = b + 1.96 * se)]; PL <- rbindlist(PL)
fwrite(rbind(PL[, .(type = "pooled", sample = SL[sample], outcome = OC[outcome], fe = FE[fe], year = NA_integer_, b, se, counties, pre_p)],
             ES[, .(type = "event study", sample = SL[sample], outcome = OC[outcome], fe = FE[fe], year, b, se, counties = NA_integer_, pre_p = NA_real_)]),
       file.path(OUT, "56_county_es_coverage_subsets.csv"))

st <- function(b, se) sprintf("%+.2f (%.2f)%s", b, se, fifelse(abs(b / se) > 2.576, "***", fifelse(abs(b / se) > 1.96, "**", fifelse(abs(b / se) > 1.645, "*", ""))))
sink(file.path(OUT, "56_county_es_coverage_subsets.txt"), split = TRUE)
cat(sprintf("Script 47 (log_ntr) on county subsets; TY2011-2022, ref %d, without %s, 2016-return weights, SE by state\n\nShares of the 47 sample:\n", REF, paste(DROP, collapse = " and ")))
print(SH[, lapply(.SD, function(x) if (is.numeric(x)) round(x, 1) else x)])
cat(sprintf("Counties in both (a) and (b): %d\n", ab))
cat("\nPooled: coefficient on dN18 x (year >= 2018); pre-period Wald p (2011-15, 2017)\n")
print(dcast(PL[, .(outcome = OC[outcome], fe = FEL[fe], sample = factor(SL[sample], SL), v = sprintf("%s p %.2f", st(b, se), pre_p))], outcome + fe ~ sample, value.var = "v"))
for (s in names(SAMP)) { cat(sprintf("\nEvent study, %s\n", SL[[s]]))
  print(dcast(ES[sample == s & year != REF, .(outcome = OC[outcome], fe = FEL[fe], year, v = sprintf("%+.2f (%.2f)", b, se))], outcome + fe ~ year, value.var = "v")) }
sink()

pd <- position_dodge(width = 0.45)
lab <- setNames(sprintf("%s: %d counties, %.0f%% of 2016 returns", SL, SH$counties, SH$pct_returns_2016), names(SL))
g <- ES[, `:=`(smp = factor(lab[sample], lab), panel = factor(OC[outcome], OC), fel = factor(FEL[fe], FEL))]
p <- ggplot(g, aes(year, b, colour = smp)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey50") +
  geom_errorbar(aes(ymin = lo, ymax = hi), width = 0, linewidth = 0.45, position = pd) + geom_line(linewidth = 0.55, position = pd) + geom_point(size = 1.3, position = pd) +
  facet_grid(fel ~ panel, scales = "free_y") + scale_x_continuous(breaks = seq(2012, 2022, 2L)) +
  scale_colour_manual(values = setNames(c("grey45", "#2166ac", "#ef8a62"), lab), name = NULL) + guides(colour = guide_legend(ncol = 1)) +
  labs(x = "Tax year", y = NULL, title = "County event studies of 47 on subsets with well-measured state income tax deductions",
       subtitle = "Log outcome on county fixed effects, year or state × year fixed effects, and year × the county's log change in the net-of-tax rate, TY2017 to TY2018; elasticity,\n2016 = 0. Without Florida and Texas. (a): ZIP-observed itemized state and local income tax deduction within 10% of the county total in TY2017 and TY2018;\n(b): that deduction censored in no AGI class ($1-10k to $200k+) in TY2017 or TY2018. Weighted by 2016 returns. Bars: 95% CI, clustered by state.") +
  theme_ptax(9) + theme(plot.subtitle = element_text(size = 7), legend.position = "bottom")
ggsave(file.path(FIG, "56_es_coverage_subsets.pdf"), p, width = 9.6, height = 6.6, bg = "white", device = qpdf)
ggsave(file.path(FIG, "56_es_coverage_subsets.png"), p, width = 9.6, height = 6.6, dpi = 200, bg = "white")
