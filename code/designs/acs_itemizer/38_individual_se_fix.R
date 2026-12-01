# Individual-exposure design with valid clustering (2026-11-09). In 21/22/35/36 the P(move) regressions were clustered two-way by
# origin-year and destination-year; for a head the destination equals the origin unless it moved, so the destination-year
# cluster is a function of the outcome and inflates the SE eightfold (scratch check: two-way 0.088 vs iid 0.008, hetero 0.011,
# origin-year 0.045, origin 0.012, permutation-null SD 0.010). Here: P(interstate move) on T (the head's cap-induced change in
# its effective SALT rate, pp of AGI, as in 21) and on dETR (its change in the effective marginal state income tax rate, as
# in 36), Post 2018-19 vs 2015-17, 2021, placebo, and T x year, origin x year FE, hhwt, SEs clustered by origin-year and by
# origin state (51); LPM; stock elasticity per year = 0.8 x b (T) or b / 1.25 (dETR).
# Input: data/built/acs_itemizer/heads_hyp.parquet (19/19a). Outputs: output/designs/acs_itemizer/38_individual_se_fix.{txt,csv}, figures/38_es_individual.png
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures"); BUILT <- file.path(DATA, "built/acs_itemizer")
MS <- 1.70; MP <- 1.15; cpi <- c(`2012` = 229.594, `2013` = 232.957, `2014` = 236.736, `2015` = 237.017, `2016` = 240.007, `2017` = 245.120, `2018` = 251.107, `2019` = 255.657, `2020` = 258.811, `2021` = 270.970)
h <- dq(sprintf("SELECT year, hhwt, statefip, fstatus, agi, sit, pt, mi17, std17, srate, migrate1, migplac1 FROM read_parquet('%s') WHERE year <> 2020 AND migrate1 BETWEEN 0 AND 3 AND NOT (migrate1 = 3 AND migplac1 > 56)", file.path(BUILT, "heads_hyp.parquet")))
h[, defl := 245.120 / cpi[as.character(year)]]; h[, `:=`(agi17 = agi * defl, salt = (MS * sit + MP * pt) * defl, mi = mi17 * defl)]
h[, std18 := std17 - c(MFJ = 12700, HoH = 9350, Single = 6350)[fstatus] + c(MFJ = 24000, HoH = 18000, Single = 12000)[fstatus]]
br <- list(`2017` = list(r = c(.10, .15, .25, .28, .33, .35, .396), Single = c(0, 9325, 37950, 91900, 191650, 416700, 418400), MFJ = c(0, 18650, 75900, 153100, 233350, 416700, 470700), HoH = c(0, 13350, 50800, 131200, 212500, 416700, 444550)),
           `2018` = list(r = c(.10, .12, .22, .24, .32, .35, .37), Single = c(0, 9525, 38700, 82500, 157500, 200000, 500000), MFJ = c(0, 19050, 77400, 165000, 315000, 400000, 600000), HoH = c(0, 13600, 51800, 82500, 157500, 200000, 500000)))
mtr <- function(ti, fs, y) { out <- numeric(length(ti)); for (f in c("Single", "MFJ", "HoH")) { k <- fs == f; out[k] <- br[[y]]$r[pmax(1L, findInterval(ti[k], br[[y]][[f]]))] }; out * (ti > 0) }
h[, `:=`(mtr17 = mtr(agi17 - std17, fstatus, "2017"), mtr18 = mtr(agi17 - std18, fstatus, "2018"))]; h[, `:=`(item17 = as.integer(salt + mi > std17), item18 = as.integer(pmin(salt, 1e4) + mi > std18))]
h[, T := pmax(0, fifelse(agi17 > 0, 100 * (mtr17 * salt * item17 - mtr18 * pmin(salt, 1e4) * item18) / agi17, 0))]; h[, dETR := pmax(0, srate * (mtr17 * item17 - mtr18 * item18 * (salt <= 1e4)))]
h[, `:=`(o = fifelse(migrate1 == 3L, migplac1, statefip), out = 100 * as.integer(migrate1 == 3L))][, oy := paste(o, year)]
dd <- function(x, pre, post_yrs) { q <- h[year %in% c(pre, post_yrs)][, pp := as.integer(year %in% post_yrs)]; m <- feols(as.formula(sprintf("out ~ %s + pp:%s | oy", x, x)), q, weights = ~hhwt); k <- grep("pp", names(coef(m)))[1]
  data.table(x, period = sprintf("%s vs %s", paste(range(post_yrs), collapse = "-"), paste(range(pre), collapse = "-")), b = coef(m)[k], se_oy = se(m, vcov = ~oy)[k], se_o = se(m, vcov = ~o)[k], se_h = se(m, vcov = "hetero")[k]) }
R <- rbindlist(lapply(c("T", "dETR"), \(x) rbind(dd(x, 2015:2017, 2018:2019), dd(x, 2012:2017, 2018:2019), dd(x, 2015:2017, 2021), dd(x, 2013:2015, 2016:2017))))
R[, conv := fifelse(x == "T", 0.8, 1 / 1.25)][, `:=`(eps = conv * b, eps_lo = conv * (b - 1.96 * se_oy), eps_hi = conv * (b + 1.96 * se_oy))]
es <- function(x) { m <- feols(as.formula(sprintf("out ~ %s + i(year, %s, ref = 2017) | oy", x, x)), h, weights = ~hhwt); k <- grep("^year::", names(coef(m)))
  data.table(x, year = as.integer(sub("year::(\\d+):.*", "\\1", names(coef(m))[k])), b = coef(m)[k], se_oy = se(m, vcov = ~oy)[k], se_o = se(m, vcov = ~o)[k]) }
E <- rbind(es("T"), es("dETR")); fwrite(rbind(R, E, fill = TRUE), file.path(OUT, "38_individual_se_fix.csv"))
sink(file.path(OUT, "38_individual_se_fix.txt"))
cat("P(interstate move, pp) ~ x + Post x x | origin x year, hhwt. x = T (pp of AGI lost) or dETR (pp of effective marginal state rate). SE: origin-year cluster | origin cluster (51) | heteroskedastic. eps = per-year stock elasticity, 95% CI with origin-year SE.\n")
for (i in seq_len(nrow(R))) cat(sprintf("  %-5s %-22s b %+.4f (%.4f | %.4f | %.4f)  eps %+.3f [%+.3f, %+.3f]\n", R$x[i], R$period[i], R$b[i], R$se_oy[i], R$se_o[i], R$se_h[i], R$eps[i], R$eps_lo[i], R$eps_hi[i]))
cat("Event studies (ref 2017; origin-year SE | origin SE):\n"); for (xx in c("T", "dETR")) { r <- E[x == xx][order(year)]; cat(sprintf("  %-5s %s\n", xx, paste(sprintf("%d %+.3f (%.3f | %.3f)", r$year, r$b, r$se_oy, r$se_o), collapse = "; "))) }
cat("For reference, the two-way origin-year + destination-year SE used in 21/36 was 0.088 (T) and 0.326 (dETR).\n")
sink(); cat(readLines(file.path(OUT, "38_individual_se_fix.txt")), sep = "\n")
E[, x := factor(x, c("T", "dETR"), c("T: pp of AGI lost to the cap", "dETR: pp of effective marginal state rate"))]
p <- ggplot(E, aes(year, b)) + geom_hline(yintercept = 0) + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey40") + geom_pointrange(aes(ymin = b - 1.96 * se_oy, ymax = b + 1.96 * se_oy), colour = COL_SIDE["high"], size = .3) +
  facet_wrap(~x, scales = "free_y") + scale_x_continuous(breaks = c(2012:2019, 2021)) + labs(x = NULL, y = "pp of interstate-move probability per pp of exposure (ref. 2017)", title = "ACS heads: P(interstate move) on individual exposure x year, origin-year clustered", subtitle = "origin x year FE, hhwt; 95% CI clustered by origin-year (the destination-year dimension is outcome-defined and is dropped)") + theme_ptax()
ggsave(file.path(FIG, "38_es_individual.png"), p, width = 10, height = 5, dpi = 150)
