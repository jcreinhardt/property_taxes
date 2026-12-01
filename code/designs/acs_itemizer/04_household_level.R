# Household-level treated vs control comparisons with the imputed itemiser status (2026-11-06).
# Treated = would itemise under 2017 law and bitten by the cap (dcap > 0); control = everyone else, or (narrow) imputed
# itemisers not bitten. Status is measured at the current residence, so the valid household-level outcomes are on the
# destination side: whether the household arrived from another state in the past year, and from which kind of state.
#   y_i ~ i(year, treated, ref 2017) | PUMA x year, hhwt, SE by state; samples: destination = no-income-tax states, the other
#   states outside the high-SALT group, and the high-SALT states themselves.
# The naive out-migration comparison (origin = state a year ago, status at destination) is reported to show the bias.
# Inputs: data/built/acs_itemizer/heads.parquet. Outputs: 04_household_level.{txt,csv}, figures/04_es_inmig.png
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); BUILT <- file.path(DATA, "built/acs_itemizer")
NIT <- c(2, 12, 32, 33, 46, 47, 48, 53, 56); HS <- c(6, 36, 34, 9, 25, 24, 17, 11)
h <- dq(sprintf("SELECT year, hhwt, statefip, puma5, age, married, stub, migrate1, migplac1, agi, ownershp, item17, bind, dcap_y, ntr_d, salt FROM read_parquet('%s') WHERE age >= 25 AND year <> 2020", file.path(BUILT, "heads.parquet")))
h <- h[migrate1 %in% 0:3 & !(migrate1 == 3 & migplac1 > 56)]
h[, `:=`(inm = as.integer(migrate1 == 3L), inm_hs = as.integer(migrate1 == 3L & migplac1 %in% HS), inm_oth = as.integer(migrate1 == 3L & !migplac1 %in% HS),
         py = paste(puma5, year), post = as.integer(year >= 2018), dest = fifelse(statefip %in% NIT, "no-income-tax", fifelse(statefip %in% HS, "high-SALT", "other")))]
h[, ntr := ntr_d / 100]
samples <- list(all = quote(item17 >= 0), itemisers = quote(item17 == 1L), top = quote(stub >= 5L))
run <- function(y, d, treat = "bind") { m <- feols(as.formula(sprintf("%s ~ i(year, %s, ref = 2017) | py", y, treat)), d[year <= 2019], weights = ~hhwt, cluster = ~statefip)
  as.data.table(coeftable(m), keep.rownames = "t")[, .(y, year = as.integer(sub("year::(\\d+):.*", "\\1", t)), b = 100 * Estimate, se = 100 * `Std. Error`)] }
dd <- function(y, d, treat = "bind", yrs = 2012:2019, post_yrs = 2018:2019) { q <- d[year %in% yrs][, pp := as.integer(year %in% post_yrs)]
  m <- tryCatch(feols(as.formula(sprintf("%s ~ pp:%s | py", y, treat)), q, weights = ~hhwt, cluster = ~statefip), error = function(e) { cat("skipped:", y, treat, conditionMessage(e), "\n"); NULL })
  if (is.null(m)) data.table(y, treat, b = NA_real_, se = NA_real_, n = nrow(q)) else data.table(y, treat, b = 100 * coef(m)[1], se = 100 * se(m)[1], n = nobs(m)) }
res <- rbindlist(lapply(names(samples), \(s) rbindlist(lapply(c("no-income-tax", "other", "high-SALT"), \(ds) { d <- h[eval(samples[[s]]) & dest == ds]
  rbindlist(lapply(c("inm", "inm_hs", "inm_oth"), \(y) rbind(dd(y, d)[, period := "2018-19"], dd(y, d, yrs = c(2012:2019, 2021), post_yrs = 2021)[, period := "2021"],
    dd(y, d, yrs = 2012:2017, post_yrs = 2016:2017)[, period := "placebo 2016-17"], dd(y, d, treat = "ntr")[, period := "2018-19"])))[, `:=`(sample = s, dest = ds)] }))))
es <- rbindlist(lapply(c("no-income-tax", "other", "high-SALT"), \(ds) rbindlist(lapply(c("inm_hs", "inm_oth"), \(y) run(y, h[dest == ds])[, dest := ds]))))
fwrite(res, file.path(OUT, "04_dd.csv")); fwrite(es, file.path(OUT, "04_es.csv"))

# naive out-migration: origin = state a year ago, status measured now
h[, o := fifelse(migrate1 == 3L, migplac1, statefip)]
nv <- h[, .(n = .N, out = 100 * weighted.mean(migrate1 == 3L, hhwt), owner = weighted.mean(ownershp == 1, hhwt)), by = .(bind, post = year >= 2018, hs = o %in% HS)][order(hs, bind, post)]
mv <- h[year <= 2019, .(n = .N, owner = weighted.mean(ownershp == 1, hhwt), item = weighted.mean(item17, hhwt), bind = weighted.mean(bind, hhwt), agi = weighted.mean(agi, hhwt)), by = .(mover = migrate1 == 3L, top = stub >= 5L)][order(top, mover)]

sink(file.path(OUT, "04_household_level.txt"), split = TRUE)
cat("Household-level comparisons, ACS heads 25+, 2012-2019 (+2021); treated = imputed 2017-law itemiser bitten by the cap; PUMA x year FE, hhwt, SE by state.\n")
cat("Shares 2016: treated", round(h[year == 2016, weighted.mean(bind, hhwt)], 3), "| among itemisers", round(h[year == 2016 & item17 == 1, weighted.mean(bind, hhwt)], 3), "| among AGI >= 100k", round(h[year == 2016 & stub >= 5, weighted.mean(bind, hhwt)], 3), "\n\n")
cat("== Why status at destination cannot classify out-migrants: interstate movers vs stayers at the destination ==\n"); print(mv[, lapply(.SD, \(x) if (is.numeric(x)) round(x, 3) else x)])
cat("\n== Naive out-of-state rate (%) by destination-measured treatment, origin group and period ==\n"); print(nv[, lapply(.SD, \(x) if (is.numeric(x)) round(x, 3) else x)])
cat("\n== In-migration DiD: pp change in the share of households that arrived from another state in the past year, treated vs control, post x treated (PUMA x year FE) ==\n")
cat("rows: destination type x sample (all heads; imputed itemisers only = narrow control; AGI >= 100k); columns: outcome (any state / from the high-SALT states CA NY NJ CT MA MD IL DC / from other states)\n")
res[, cell := sprintf("%+.3f (%.3f)", b, se)]
print(dcast(res[treat == "bind"], dest + sample + period ~ y, value.var = "cell"))
cat("\n== Intensity version: post x change in log net-of-tax rate (log points), pp of in-migration per log point, 2018-19 ==\n")
print(dcast(res[treat == "ntr"], dest + sample ~ y, value.var = "cell"))
cat("\n== Base rates 2012-17 (%): in-migrants from high-SALT states / from other states, by destination type and treatment ==\n")
print(h[year <= 2017, .(n = .N, inm_hs = round(100 * weighted.mean(inm_hs, hhwt), 3), inm_oth = round(100 * weighted.mean(inm_oth, hhwt), 3)), by = .(dest, bind)][order(dest, bind)])
cat("\n== Event study: in-migrants from high-SALT states, treated x year (pp) by destination type ==\n")
print(dcast(es[y == "inm_hs"][, cell := sprintf("%+.3f (%.3f)", b, se)], dest ~ year, value.var = "cell"))
sink()
pl <- rbind(es, unique(es[, .(y, dest)])[, `:=`(year = 2017L, b = 0, se = 0)])
pl[, lab := c(inm_hs = "arrived from a high-SALT state", inm_oth = "arrived from another state")[y]]
g <- ggplot(pl, aes(year, b, colour = dest)) + geom_hline(yintercept = 0, linewidth = .3) + geom_vline(xintercept = 2017.5, linetype = 3) +
  geom_ribbon(aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se, fill = dest), alpha = .1, colour = NA) + geom_line() + geom_point() + facet_wrap(~ lab) +
  labs(x = NULL, y = "treated - control, pp of households", colour = "destination", fill = "destination", title = "In-migration in the past year: cap-bitten imputed itemisers vs other households, by destination type",
       subtitle = "PUMA x year FE, hhwt, 95% CI with SE by state; treatment measured at the destination") + theme_ptax()
ggsave(file.path(OUT, "figures/04_es_inmig.png"), g, width = 10, height = 4, dpi = 150)
