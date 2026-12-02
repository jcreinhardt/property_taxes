# Two designs on the TCJA's change in post-deduction effective state income tax rates (2026-11-09), ACS heads 2012-19, 2021.
# (1) P(interstate move) on the head's own change in its effective marginal state income tax rate:
#       dETR_i = srate_i x [MTR17_i x item17_i - MTR18_i x item18_i x 1(SALT_i <= 10k)]   (pp)
#     srate = TAXSIM state marginal rate on wages (19a; the year's law, which is the 2017 schedule for 2017 and close to
#     it elsewhere), MTR17 / MTR18 = federal bracket rates of the filing status at AGI - standard deduction, item17 / item18 =
#     hypothetical itemisation under the 2017 / 2018 rules at the head's expense rank (19: 1.70 x state income tax + 1.15 x
#     property tax + mortgage interest vs the standard deduction; 2018 with SALT capped). Before the cap an itemiser's state
#     tax was deductible, so its effective marginal state rate was srate x (1 - MTR17); after, deductibility survives only for
#     itemisers whose SALT is under the cap. dETR is zero for 2017 non-itemisers.
#     Linear probability and logit, origin x year FE, hhwt, two-way cluster origin-year + destination-year; Post 2018-19 vs
#     2015-17, 2021, placebo; event study (ref 2017).
# (2) Destination choice: origin x destination x AGI group x year cells of interstate moves (hhwt), log odds
#     log(flow / stayers of the origin x group); treatment ddR = DR_o(g) - DR_d(g), DR_s(g) = 2018 - 2017 change in the
#     post-itemisation effective state income tax rate of state s for AGI group g (12: schedule ATR minus MTR x deducted state
#     income tax / AGI, by SOI bin, AGI-weighted into four groups: < 50k, 50-100k, 100-200k, 200k+); pair x group and
#     group x year FE (Moretti & Wilson); three-way cluster (pair, origin-year, destination-year); Post 2018 (their year; no
#     2019), 2018 + 2020; event study. Zero cells dropped. 50 states.
# Inputs: data/built/acs_itemizer/heads_hyp.parquet (19/19a), output/designs/acs_itemizer/12_rates_bins.csv (12).
# Outputs: output/designs/acs_itemizer/36_state_rate_change.{txt,csv}, figures/36_es_detr.png, 36_es_destination.png
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures"); BUILT <- file.path(DATA, "built/acs_itemizer")
MS <- 1.70; MP <- 1.15; cpi <- c(`2012` = 229.594, `2013` = 232.957, `2014` = 236.736, `2015` = 237.017, `2016` = 240.007, `2017` = 245.120, `2018` = 251.107, `2019` = 255.657, `2020` = 258.811, `2021` = 270.970)
h <- dq(sprintf("SELECT year, hhwt, statefip, fstatus, agi, sit, pt, mi17, std17, frate, srate, migrate1, migplac1 FROM read_parquet('%s') WHERE year <> 2020 AND migrate1 BETWEEN 0 AND 3 AND NOT (migrate1 = 3 AND migplac1 > 56) AND statefip <> 11", file.path(BUILT, "heads_hyp.parquet")))
h[, defl := 245.120 / cpi[as.character(year)]]; h[, `:=`(agi17 = agi * defl, salt = (MS * sit + MP * pt) * defl, mi = mi17 * defl)]
h[, std18 := std17 - c(MFJ = 12700, HoH = 9350, Single = 6350)[fstatus] + c(MFJ = 24000, HoH = 18000, Single = 12000)[fstatus]]
br <- list(`2017` = list(r = c(.10, .15, .25, .28, .33, .35, .396), Single = c(0, 9325, 37950, 91900, 191650, 416700, 418400), MFJ = c(0, 18650, 75900, 153100, 233350, 416700, 470700), HoH = c(0, 13350, 50800, 131200, 212500, 416700, 444550)),
           `2018` = list(r = c(.10, .12, .22, .24, .32, .35, .37), Single = c(0, 9525, 38700, 82500, 157500, 200000, 500000), MFJ = c(0, 19050, 77400, 165000, 315000, 400000, 600000), HoH = c(0, 13600, 51800, 82500, 157500, 200000, 500000)))
mtr <- function(ti, fs, y) { out <- numeric(length(ti)); for (f in c("Single", "MFJ", "HoH")) { k <- fs == f; out[k] <- br[[y]]$r[pmax(1L, findInterval(ti[k], br[[y]][[f]]))] }; out * (ti > 0) }
h[, `:=`(mtr17 = mtr(agi17 - std17, fstatus, "2017"), mtr18 = mtr(agi17 - std18, fstatus, "2018"))]
h[, `:=`(item17 = as.integer(salt + mi > std17), item18 = as.integer(pmin(salt, 1e4) + mi > std18))]
h[, dETR := pmax(0, srate * (mtr17 * item17 - mtr18 * item18 * (salt <= 1e4)))]                     # pp of the effective marginal state rate
h[, `:=`(o = fifelse(migrate1 == 3L, migplac1, statefip), out = as.integer(migrate1 == 3L), post = as.integer(year >= 2018))][, `:=`(oy = paste(o, year), dy = paste(statefip, year))]
h <- h[o != 11]
sink(file.path(OUT, "36_state_rate_change.txt"))
cat("(1) dETR = change in the head's effective marginal state income tax rate from the cap (pp): ")
print(h[year == 2017, .(mean = round(weighted.mean(dETR, hhwt), 3), share_pos = round(weighted.mean(dETR > 0, hhwt), 3), p90 = round(Hmisc::wtd.quantile(dETR, hhwt, .9), 2), p99 = round(Hmisc::wtd.quantile(dETR, hhwt, .99), 2), mean_if_pos = round(weighted.mean(dETR[dETR > 0], hhwt[dETR > 0]), 2), srate_item = round(weighted.mean(srate[item17 == 1], hhwt[item17 == 1]), 2))])
cat("by state, 2017 (top 8 and bottom 4, mean dETR):\n"); print(h[year == 2017, .(dETR = round(weighted.mean(dETR, hhwt), 2), share_pos = round(weighted.mean(dETR > 0, hhwt), 2)), by = statefip][order(-dETR)][c(1:8, 47:50)])
Pm <- h[year %in% 2015:2019, weighted.mean(out, hhwt)]
fitp <- function(d, pre, post_yrs, logit = FALSE) { q <- d[year %in% c(pre, post_yrs)][, pp := as.integer(year %in% post_yrs)]
  m <- if (logit) feglm(out ~ dETR + pp:dETR | oy, q, family = binomial(), weights = ~hhwt, vcov = ~oy + dy) else feols(I(100 * out) ~ dETR + pp:dETR | oy, q, weights = ~hhwt, vcov = ~oy + dy)
  k <- grep("pp", names(coef(m)))[1]; c(main = unname(coef(m)["dETR"]), b = unname(coef(m)[k]), se = unname(se(m)[k])) }
cat("\nP(interstate move) ~ dETR + Post x dETR | origin x year, hhwt, two-way cluster origin-year + destination-year. LPM: pp of move probability per pp of dETR; logit: log points of the odds per pp.\n")
for (nm in list(c("2018-19 vs 2015-17", "2015:2017", "2018:2019"), c("2021 vs 2015-17", "2015:2017", "2021"), c("placebo 2016-17 vs 2013-15", "2013:2015", "2016:2017"))) { pre <- eval(parse(text = nm[2])); py <- eval(parse(text = nm[3]))
  a <- fitp(h, pre, py); l <- fitp(h, pre, py, TRUE)
  cat(sprintf("  %-28s LPM: main %+.3f, Post x dETR %+.4f (%.4f) | logit: Post x dETR %+.4f (%.4f) | stock elasticity/yr (LPM, 1 pp of marginal rate = 1.25 log points) %+.3f [%+.3f, %+.3f]\n", nm[1], a["main"], a["b"], a["se"], l["b"], l["se"], a["b"] / 100 / 0.0125, (a["b"] - 1.96 * a["se"]) / 100 / 0.0125, (a["b"] + 1.96 * a["se"]) / 100 / 0.0125)) }
me <- feols(I(100 * out) ~ dETR + i(year, dETR, ref = 2017) | oy, h, weights = ~hhwt, vcov = ~oy + dy); k <- grep("^year::", names(coef(me)))
E1 <- data.table(year = as.integer(sub("year::(\\d+):dETR", "\\1", names(coef(me))[k])), b = coef(me)[k], se = se(me)[k])
cat("  Event study (LPM, dETR x year, ref 2017):", paste(sprintf("%d %+.3f (%.3f)", E1$year, E1$b, E1$se), collapse = "; "), "\n")
# ---- (2) destination choice on the state rate-change differential by AGI group ---------------------------------------------------
B <- fread(file.path(OUT, "12_rates_bins.csv"))[fips != 11 & b >= 2]; B[, g := fifelse(b <= 4, "< 50k", fifelse(b <= 6, "50-100k", fifelse(b == 7, "100-200k", "200k+")))]
G <- dcast(B[, .(tau = weighted.mean(tau, agi)), by = .(fips, g, year)], fips + g ~ year, value.var = "tau")[, DR := `2018` - `2017`]
cat("\n(2) DR_s(g) = 2018 - 2017 change in the post-itemisation state income tax rate by AGI group (pp of AGI); returns-unweighted means over states:\n"); print(G[, .(mean = round(mean(DR), 2), sd = round(sd(DR), 2), max = round(max(DR), 2), max_state = fips[which.max(DR)]), by = g])
h[, g := fifelse(agi17 < 5e4, "< 50k", fifelse(agi17 < 1e5, "50-100k", fifelse(agi17 < 2e5, "100-200k", "200k+")))]; h[, t := year - 1L]
st50 <- sort(unique(G$fips))
N <- h[o %in% st50, .(N = sum(hhwt), out_all = sum(hhwt * (out == 1 & statefip %in% st50))), by = .(o, g, t)]
F <- h[out == 1 & o %in% st50 & statefip %in% st50, .(f = sum(hhwt)), by = .(o, d = statefip, g, t)]
C <- merge(CJ(o = st50, d = st50, g = unique(G$g), t = sort(unique(h$t)))[o != d], F, by = c("o", "d", "g", "t"), all.x = TRUE)[is.na(f), f := 0]; C <- merge(C, N, by = c("o", "g", "t"))
C <- merge(C, G[, .(o = fips, g, DR_o = DR)], by = c("o", "g")); C <- merge(C, G[, .(d = fips, g, DR_d = DR)], by = c("d", "g"))
cat(sprintf("cells: %d, zero flow: %d (%.1f%%) dropped\n", nrow(C), C[f == 0, .N], 100 * C[, mean(f == 0)])); C <- C[f > 0]
C[, `:=`(lo = log(f / (N - out_all)), ddR = DR_o - DR_d, odg = paste(o, d, g), gt = paste(g, t), od = paste(o, d), ot = paste(o, t), dt = paste(d, t))]
fitc <- function(post_yrs) { q <- C[t %in% c(2015:2017, post_yrs)][, pp := as.integer(t %in% post_yrs)]; m <- feols(lo ~ pp:ddR | odg + gt, q, vcov = ~od + ot + dt); k <- grep("pp", names(coef(m)))[1]
  P <- q[, weighted.mean(f / N, f)]; gf <- q[, .(r = out_all[1] / N[1]), by = .(o, g, t)][, mean(r)]; c(b = unname(coef(m)[k]), se = unname(se(m)[k]), n = nobs(m), P = P, out_rate = gf) }
cat("\nlog(flow / stayers) ~ Post x (DR_o - DR_d) | pair x group + group x year, three-way SE; log points of the odds per pp of the differential; stock elasticity per year = b (1 - P) x out-rate / 0.0125 (out only):\n")
for (py in list(2018L, c(2018L, 2020L))) { r <- fitc(py); cat(sprintf("  post %-9s b %+.4f (%.4f) n=%5d out-rate %.4f | stock/yr %+.3f [%+.3f, %+.3f]\n", paste(py, collapse = "+"), r["b"], r["se"], r["n"], r["out_rate"], r["b"] * (1 - r["P"]) * r["out_rate"] / 0.0125, (r["b"] - 1.96 * r["se"]) * (1 - r["P"]) * r["out_rate"] / 0.0125, (r["b"] + 1.96 * r["se"]) * (1 - r["P"]) * r["out_rate"] / 0.0125)) }
m2 <- feols(lo ~ i(t, ddR, ref = 2017) | odg + gt, C, vcov = ~od + ot + dt); k <- grep("^t::", names(coef(m2)))
E2 <- data.table(year = as.integer(sub("t::(\\d+):ddR", "\\1", names(coef(m2))[k])), b = coef(m2)[k], se = se(m2)[k])
cat("  Event study ((DR_o - DR_d) x year, ref 2017):", paste(sprintf("%d %+.4f (%.4f)", E2$year, E2$b, E2$se), collapse = "; "), "\n")
m3 <- feols(lo ~ pp:ddR | odg + gt, C[t %in% 2013:2017][, pp := as.integer(t >= 2016)], vcov = ~od + ot + dt); cat(sprintf("  placebo (post 2016-17 vs 2013-15): %+.4f (%.4f)\n", coef(m3)[1], se(m3)[1]))
sink(); cat(readLines(file.path(OUT, "36_state_rate_change.txt")), sep = "\n")
fwrite(rbind(E1[, design := "P(move) on dETR, LPM"], E2[, design := "destination log odds on DR_o - DR_d"]), file.path(OUT, "36_state_rate_change.csv"))
p1 <- ggplot(E1, aes(year, b)) + geom_hline(yintercept = 0) + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey40") + geom_pointrange(aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se), colour = COL_SIDE["high"], size = .3) + scale_x_continuous(breaks = c(2012:2019, 2021)) +
  labs(x = NULL, y = "pp of interstate-move probability per pp of dETR (ref. 2017)", title = "ACS heads: P(interstate move) on the head's change in its effective marginal state income tax rate x year", subtitle = "dETR = state MTR x lost federal deductibility at the head's itemisation rank; origin x year FE, hhwt; 95% CI two-way clustered") + theme_ptax()
ggsave(file.path(FIG, "36_es_detr.png"), p1, width = 8.5, height = 5.2, dpi = 150)
p2 <- ggplot(E2, aes(year, b)) + geom_hline(yintercept = 0) + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey40") + geom_pointrange(aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se), colour = COL_SIDE["high"], size = .3) + scale_x_continuous(breaks = c(2011:2018, 2020)) +
  labs(x = "their year (ACS survey year − 1)", y = "log points of the out-migration odds per pp of (DR_o − DR_d) (ref. 2017)", title = "ACS flows by AGI group: destination log odds on the change in the post-itemisation state rate differential x year", subtitle = "pair x group + group x year FE; three-way clustered 95% CI; no 2019") + theme_ptax()
ggsave(file.path(FIG, "36_es_destination.png"), p2, width = 8.5, height = 5.2, dpi = 150)
