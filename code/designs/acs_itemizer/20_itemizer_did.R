# Interstate migration of hypothetical itemisers vs non-itemisers, ACS 2012-19 and 2021 (2026-11-09).
# Status from 19 (rank in the itemisable-expense distribution, 2017 rule). Origin o = state of residence a year ago
# (migplac1 for interstate movers, statefip otherwise), destination = statefip; movers from abroad dropped; 2020 absent.
# (a) household level: 100 x 1[moved across a state line] ~ i(year, item_hyp, ref 2017) | origin x year + item_hyp, hhwt,
#     SE by origin state; 2x2 DiD post 2018-19 (pre 2015-17 and 2012-17) and 2021; by origin group (high-SALT CA NY NJ CT MA
#     MD IL DC vs other), destination (no-income-tax states), AGI >= 100k; triple difference item x post x high-SALT origin.
# (b) state-to-state rates: movers o -> d per 1,000 heads of origin o in group g (itemiser / not), 2,450 dyads x 2 groups x
#     year; rate ~ i(year, item, ref 2017) | dyad x group + dyad x year, weights = origin group size, three-way clustered
#     (pair, origin-year, destination-year); the panel is saved.
# Inputs: data/built/acs_itemizer/heads_hyp.parquet (19). Outputs: output/designs/acs_itemizer/20_itemizer_did.{txt,csv},
#   20_dyad_rates.csv, figures/20_es_itemizers.png, 20_es_itemizers_groups.png
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures"); BUILT <- file.path(DATA, "built/acs_itemizer")
HS <- c(6, 36, 34, 9, 25, 24, 17, 11); NIT <- c(2, 12, 32, 33, 46, 47, 48, 53, 56)
h <- dq(sprintf("SELECT year, hhwt, statefip, age, agi, stub, ownershp, item_hyp, item17, frate, srate, migrate1, migplac1 FROM read_parquet('%s') WHERE year <> 2020 AND migrate1 BETWEEN 0 AND 3 AND NOT (migrate1 = 3 AND migplac1 > 56)", file.path(BUILT, "heads_hyp.parquet")))
h[, `:=`(o = fifelse(migrate1 == 3L, migplac1, statefip), out = 100 * as.integer(migrate1 == 3L))][, `:=`(out_nit = out * (statefip %in% NIT), out_hs = out * (statefip %in% HS), oy = paste(o, year), hs_o = as.integer(o %in% HS), post = as.integer(year >= 2018))]
cat("heads:", nrow(h), "| interstate movers:", h[out > 0, .N], "\n")
sink(file.path(OUT, "20_itemizer_did.txt"))
cat("Out-of-state move rate (%, hhwt) by hypothetical itemiser status and year; all origins / high-SALT origins:\n")
print(dcast(h[, .(r = round(weighted.mean(out, hhwt), 3)), by = .(year, g = fifelse(item_hyp == 1, "item", "non"), hs = fifelse(hs_o == 1, "highSALT", "other"))], year ~ hs + g, value.var = "r"))
cat("\nMarginal rates (TAXSIM, year's law) by status, 2017: federal", h[year == 2017, round(weighted.mean(frate, hhwt), 1), by = item_hyp][order(item_hyp), V1], "| state", h[year == 2017, round(weighted.mean(srate, hhwt, na.rm = TRUE), 1), by = item_hyp][order(item_hyp), V1], "\n")

# ---- (a) household level -----------------------------------------------------------------------------------------------------
es <- function(y, d, treat = "item_hyp") { m <- feols(as.formula(sprintf("%s ~ i(year, %s, ref = 2017) | oy + %s", y, treat, treat)), d, weights = ~hhwt, cluster = ~o)
  as.data.table(coeftable(m), keep.rownames = "t")[, .(year = as.integer(sub("year::(\\d+):.*", "\\1", t)), b = Estimate, se = `Std. Error`)] }
dd <- function(y, d, pre = 2015:2017, post_yrs = 2018:2019, treat = "item_hyp") { q <- d[year %in% c(pre, post_yrs)][, pp := as.integer(year %in% post_yrs)]
  m <- feols(as.formula(sprintf("%s ~ pp:%s | oy + %s", y, treat, treat)), q, weights = ~hhwt, cluster = ~o); c(b = unname(coef(m)[1]), se = unname(se(m)[1])) }
S <- list(`all origins` = quote(TRUE), `high-SALT origins` = quote(hs_o == 1), `other origins` = quote(hs_o == 0), `AGI >= 100k` = quote(agi >= 1e5), `AGI >= 100k, high-SALT origins` = quote(agi >= 1e5 & hs_o == 1))
YS <- c(out = "any other state", out_nit = "to a no-income-tax state", out_hs = "to a high-SALT state")
E <- rbindlist(lapply(names(S), \(s) rbindlist(lapply(names(YS), \(y) es(y, h[eval(S[[s]])])[, `:=`(sample = s, outcome = YS[y])]))))
D <- rbindlist(lapply(names(S), \(s) rbindlist(lapply(names(YS), \(y) rbind(data.table(period = "2018-19, pre 2015-17", t(dd(y, h[eval(S[[s]])]))), data.table(period = "2018-19, pre 2012-17", t(dd(y, h[eval(S[[s]])], pre = 2012:2017))),
  data.table(period = "2021, pre 2015-17", t(dd(y, h[eval(S[[s]])], post_yrs = 2021))), data.table(period = "placebo 2016-17 vs 2013-15", t(dd(y, h[eval(S[[s]])], pre = 2013:2015, post_yrs = 2016:2017))))[, `:=`(sample = s, outcome = YS[y])]))))
fwrite(rbind(E[, .(design = "household ES", sample, outcome, year, b, se)], D[, .(design = "household DiD", sample, outcome, year = NA_integer_, period, b, se)], fill = TRUE), file.path(OUT, "20_itemizer_did.csv"))
cat("\n== (a) Household level: itemiser - non-itemiser difference in the out-of-state move rate (pp), origin x year FE, hhwt, SE by origin state ==\n")
for (s in names(S)) { cat(sprintf("[%s]\n", s)); for (y in names(YS)) { r <- E[sample == s & outcome == YS[y]][order(year)]; q <- D[sample == s & outcome == YS[y]]
  cat(sprintf("  %-26s ES: %s\n  %-26s DiD: %s\n", YS[y], paste(sprintf("%d %+.3f (%.3f)", r$year, r$b, r$se), collapse = "; "), "", paste(sprintf("%s %+.3f (%.3f)", q$period, q$b, q$se), collapse = "; "))) } }
q <- h[year %in% 2015:2019][, pp := as.integer(year >= 2018)]
m3 <- feols(out ~ pp:item_hyp + pp:item_hyp:hs_o + item_hyp:hs_o | oy + item_hyp, q, weights = ~hhwt, cluster = ~o)
cat(sprintf("\nTriple difference (2015-19): post x itemiser %+.3f (%.3f); post x itemiser x high-SALT origin %+.3f (%.3f)\n", coef(m3)["pp:item_hyp"], se(m3)["pp:item_hyp"], coef(m3)[grep("hs_o", names(coef(m3)))[grep("pp", names(coef(m3))[grep("hs_o", names(coef(m3)))])]], se(m3)[grep("pp.*hs_o|hs_o.*pp", names(coef(m3)))[1]]))
cat(sprintf("Same with the 02 PUMA x stub calibrated status (item17): 2018-19 vs 2015-17, all origins: %+.3f (%.3f); high-SALT origins %+.3f (%.3f)\n", dd("out", h, treat = "item17")["b"], dd("out", h, treat = "item17")["se"], dd("out", h[hs_o == 1], treat = "item17")["b"], dd("out", h[hs_o == 1], treat = "item17")["se"]))

# ---- (b) state-to-state rates by status -------------------------------------------------------------------------------------
st50 <- setdiff(sort(unique(h$statefip)), 11)
base <- h[o %in% st50, .(N = sum(hhwt)), by = .(o, g = item_hyp, year)]
fl <- h[migrate1 == 3L & o %in% st50 & statefip %in% st50 & o != statefip, .(f = sum(hhwt)), by = .(o, d = statefip, g = item_hyp, year)]
Y <- sort(unique(h$year)); Pn <- CJ(o = st50, d = st50, g = 0:1, year = Y)[o != d]
Pn <- merge(Pn, fl, by = c("o", "d", "g", "year"), all.x = TRUE)[is.na(f), f := 0]; Pn <- merge(Pn, base, by = c("o", "g", "year"))
Pn[, `:=`(rate = 1e3 * f / N, od = paste(o, d), odg = paste(o, d, g), ody = paste(o, d, year), ot = paste(o, year), dt = paste(d, year), post = as.integer(year >= 2018), hs_o = as.integer(o %in% HS), nit_d = as.integer(d %in% NIT))]
fwrite(Pn[, .(o, d, g, year, movers = f, origin_group_size = N, rate_per_1000 = rate)], file.path(OUT, "20_dyad_rates.csv"))
md <- function(d, pre = 2015:2017, post_yrs = 2018:2019) { q <- d[year %in% c(pre, post_yrs)][, pp := as.integer(year %in% post_yrs)]
  m <- feols(rate ~ pp:g | odg + ody, q, weights = ~N, vcov = ~od + ot + dt); c(b = unname(coef(m)[1]), se = unname(se(m)[1]), n = nobs(m)) }
me <- feols(rate ~ i(year, g, ref = 2017) | odg + ody, Pn[year <= 2019], weights = ~N, vcov = ~od + ot + dt)
cat("\n== (b) Dyad rates per 1,000 origin heads of the group: itemiser - non-itemiser, dyad x group + dyad x year FE, weights = group size, three-way SE ==\n")
cat("  ES:", paste(sprintf("%d %+.3f (%.3f)", as.integer(sub("year::(\\d+):g", "\\1", names(coef(me)))), coef(me), se(me)), collapse = "; "), "\n")
for (s in c("all dyads", "high-SALT origins", "to no-income-tax states", "high-SALT origins to no-income-tax states")) { d <- switch(s, `all dyads` = Pn, `high-SALT origins` = Pn[hs_o == 1], `to no-income-tax states` = Pn[nit_d == 1], Pn[hs_o == 1 & nit_d == 1])
  r1 <- md(d); r2 <- md(d, pre = 2012:2017); r3 <- md(d, post_yrs = 2021); cat(sprintf("  %-42s 2018-19 vs 2015-17 %+.3f (%.3f) | vs 2012-17 %+.3f (%.3f) | 2021 %+.3f (%.3f)   [n=%d, mean rate non-itemisers 2015-17 %.2f]\n", s, r1["b"], r1["se"], r2["b"], r2["se"], r3["b"], r3["se"], r1["n"], d[g == 0 & year %in% 2015:2017, weighted.mean(rate, N)])) }
sink(); cat(readLines(file.path(OUT, "20_itemizer_did.txt")), sep = "\n")

# ---- figures -------------------------------------------------------------------------------------------------------------------
E[, `:=`(sample = factor(sample, names(S)), outcome = factor(outcome, YS))]
p1 <- ggplot(E[sample %in% c("all origins", "high-SALT origins", "other origins")], aes(year, b, colour = sample)) + geom_hline(yintercept = 0) + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey40") +
  geom_pointrange(aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se), position = position_dodge(width = .5), size = .3) + facet_wrap(~outcome, ncol = 1, scales = "free_y") +
  scale_colour_manual(values = c("grey35", unname(COL_SIDE)), name = NULL) + scale_x_continuous(breaks = c(2012:2019, 2021)) +
  labs(x = NULL, y = "itemiser − non-itemiser, pp of households moving out of state (ref. 2017)", title = "Hypothetical itemisers vs non-itemisers: out-of-state moves in the ACS", subtitle = "status from the rank of state income tax, property tax and mortgage interest (19); origin-state x year FE, hhwt, 95% CI by origin state") + theme_ptax()
ggsave(file.path(FIG, "20_es_itemizers.png"), p1, width = 8.5, height = 8, dpi = 150)
p2 <- ggplot(E[sample %in% c("AGI >= 100k", "AGI >= 100k, high-SALT origins")], aes(year, b, colour = sample)) + geom_hline(yintercept = 0) + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey40") +
  geom_pointrange(aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se), position = position_dodge(width = .5), size = .3) + facet_wrap(~outcome, ncol = 1, scales = "free_y") +
  scale_colour_manual(values = unname(COL_SIDE), name = NULL) + scale_x_continuous(breaks = c(2012:2019, 2021)) +
  labs(x = NULL, y = "itemiser − non-itemiser, pp (ref. 2017)", title = "Same, heads with AGI >= $100k", subtitle = "origin-state x year FE, hhwt, 95% CI by origin state") + theme_ptax()
ggsave(file.path(FIG, "20_es_itemizers_groups.png"), p2, width = 8.5, height = 8, dpi = 150)
