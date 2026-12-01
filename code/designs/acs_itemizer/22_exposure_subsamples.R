# Subsample cuts of the individual-exposure design (2026-11-09): where, if anywhere, does P(interstate move) respond to the
# head's cap-induced change in the effective SALT rate T (21), with a clean pre-period?
# For each cut: Post x T DiD (2018-19 vs 2015-17 and vs 2012-17), 2021, placebo (2016-17 vs 2013-15), the pre-period slope
# of the T x year coefficients 2012-17 (linear trend per year) and the joint test that the 2012-16 coefficients are zero;
# origin x year FE, hhwt, two-way cluster origin-year + destination-year; stock elasticity eps = 0.8 x b (pp per pp of AGI ->
# d ln N / d ln(1 - tau) at a combined ATR of 0.2), with 95% CI.
# Cuts: filing status (MFJ, Single); AGI stub (2016 $); age < 65 / 65+; tenure; children; origin state above / below the median
# TY2017 SALT / AGI (Diop & Green's variable).
# Inputs: data/built/acs_itemizer/heads_hyp.parquet (19). Outputs: output/designs/acs_itemizer/22_exposure_subsamples.{txt,csv}, figures/22_subsamples.png
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures"); BUILT <- file.path(DATA, "built/acs_itemizer")
HS <- c(6, 36, 34, 9, 25, 24, 17, 11); MS <- 1.70; MP <- 1.15; K <- 0.8
cpi <- c(`2012` = 229.594, `2013` = 232.957, `2014` = 236.736, `2015` = 237.017, `2016` = 240.007, `2017` = 245.120, `2018` = 251.107, `2019` = 255.657, `2020` = 258.811, `2021` = 270.970)
h <- dq(sprintf("SELECT year, hhwt, statefip, fstatus, married, age, nchild, agi, stub, ownershp, sit, pt, mi17, std17, migrate1, migplac1 FROM read_parquet('%s') WHERE year <> 2020 AND migrate1 BETWEEN 0 AND 3 AND NOT (migrate1 = 3 AND migplac1 > 56)", file.path(BUILT, "heads_hyp.parquet")))
h[, defl := 245.120 / cpi[as.character(year)]]; h[, `:=`(agi17 = agi * defl, salt = (MS * sit + MP * pt) * defl, mi = mi17 * defl)]
h[, std18 := std17 - c(MFJ = 12700, HoH = 9350, Single = 6350)[fstatus] + c(MFJ = 24000, HoH = 18000, Single = 12000)[fstatus]]
br <- list(`2017` = list(r = c(.10, .15, .25, .28, .33, .35, .396), Single = c(0, 9325, 37950, 91900, 191650, 416700, 418400), MFJ = c(0, 18650, 75900, 153100, 233350, 416700, 470700), HoH = c(0, 13350, 50800, 131200, 212500, 416700, 444550)),
           `2018` = list(r = c(.10, .12, .22, .24, .32, .35, .37), Single = c(0, 9525, 38700, 82500, 157500, 200000, 500000), MFJ = c(0, 19050, 77400, 165000, 315000, 400000, 600000), HoH = c(0, 13600, 51800, 82500, 157500, 200000, 500000)))
mtr <- function(ti, fs, y) { out <- numeric(length(ti)); for (f in c("Single", "MFJ", "HoH")) { k <- fs == f; out[k] <- br[[y]]$r[pmax(1L, findInterval(ti[k], br[[y]][[f]]))] }; out * (ti > 0) }
h[, `:=`(mtr17 = mtr(agi17 - std17, fstatus, "2017"), mtr18 = mtr(agi17 - std18, fstatus, "2018"))]
h[, `:=`(item17 = as.integer(salt + mi > std17), item18 = as.integer(pmin(salt, 1e4) + mi > std18))]
h[, T := pmax(0, fifelse(agi17 > 0, 100 * (mtr17 * salt * item17 - mtr18 * pmin(salt, 1e4) * item18) / agi17, 0))]
h[, `:=`(o = fifelse(migrate1 == 3L, migplac1, statefip), out = 100 * as.integer(migrate1 == 3L))][, `:=`(oy = paste(o, year), dy = paste(statefip, year), hs_o = as.integer(o %in% HS))]
tq <- h[T > 0 & year == 2017, Hmisc::wtd.quantile(T, hhwt, c(1/3, 2/3))]
h[, `:=`(age3 = cut(age, c(17, 34, 49, 64, Inf), labels = c("18-34", "35-49", "50-64", "65+")), Tq = fifelse(T == 0, "T = 0", fifelse(T <= tq[1], "T tercile 1", fifelse(T <= tq[2], "T tercile 2", "T tercile 3"))))]
sp <- fread(file.path(DATA, "built/exposure/soi_state_salt_panel.csv"))[ty == 2017 & fips != 11, .(fips, salt = salt_inc / agi)]; med <- median(sp$salt)
h <- merge(h, sp[, .(o = fips, salt_o = salt)], by = "o", all.x = TRUE); h[, hi_salt := as.integer(salt_o > med)]     # origin above / below the median state SALT / AGI (TY2017)
cuts <- list(
  `all heads` = quote(TRUE),
  `MFJ` = quote(fstatus == "MFJ"), `Single` = quote(fstatus == "Single"),
  `AGI < 50k` = quote(stub <= 2), `AGI 50-100k` = quote(stub %in% 3:4), `AGI 100-200k` = quote(stub == 5), `AGI 200-500k` = quote(stub == 6), `AGI 500k+` = quote(stub >= 7),
  `age < 65` = quote(age < 65), `age 65+` = quote(age >= 65),
  `owners` = quote(ownershp == 1), `renters` = quote(ownershp != 1),
  `with children` = quote(nchild > 0), `no children` = quote(nchild == 0),
  `origin SALT/AGI above median` = quote(hi_salt == 1), `origin SALT/AGI below median` = quote(hi_salt == 0))
fit <- function(d) {
  q <- d[year %in% 2015:2019][, pp := as.integer(year >= 2018)]; m1 <- feols(out ~ T + pp:T | oy, q, weights = ~hhwt, vcov = ~oy + dy); k <- grep("pp", names(coef(m1)))[1]
  q2 <- d[year <= 2019][, pp := as.integer(year >= 2018)]; m2 <- feols(out ~ T + pp:T | oy, q2, weights = ~hhwt, vcov = ~oy + dy)
  q3 <- d[year %in% c(2015:2017, 2021)][, pp := as.integer(year == 2021)]; m3 <- feols(out ~ T + pp:T | oy, q3, weights = ~hhwt, vcov = ~oy + dy)
  q4 <- d[year %in% 2013:2017][, pp := as.integer(year >= 2016)]; m4 <- feols(out ~ T + pp:T | oy, q4, weights = ~hhwt, vcov = ~oy + dy)
  de <- d[year <= 2019]; me <- feols(out ~ T + i(year, T, ref = 2017) | oy, de, weights = ~hhwt, vcov = ~oy + dy)
  ct <- as.data.table(coeftable(me), keep.rownames = "t")[grepl("^year::", t)][, year := as.integer(sub("year::(\\d+):T", "\\1", t))]
  pre <- ct[year <= 2016]; sl <- coef(lm(Estimate ~ year, pre, weights = 1 / pmax(`Std. Error`, 1e-6)^2))[2]
  kp <- grep("^year::201[2-6]:T$", names(coef(me))); bp <- coef(me)[kp]; Vp <- vcov(me)[kp, kp]
  w <- tryCatch(1 - pchisq(as.numeric(t(bp) %*% solve(Vp) %*% bp), length(kp)), error = function(e) NA_real_)
  data.table(n = nobs(m1), movers = d[year %in% 2015:2019 & out > 0, .N], meanT = d[year == 2017, weighted.mean(T, hhwt)], shareT = d[year == 2017, weighted.mean(T > 0, hhwt)], rate = d[year %in% 2015:2017, weighted.mean(out, hhwt)],
             b = coef(m1)[k], se = se(m1)[k], b_long = coef(m2)[k], se_long = se(m2)[k], b21 = coef(m3)[k], se21 = se(m3)[k], b_pl = coef(m4)[k], se_pl = se(m4)[k], pre_slope = sl, pre_p = w,
             es = paste(sprintf("%d %+.3f (%.3f)", ct$year, ct$Estimate, ct$`Std. Error`), collapse = "; ")) }
R <- rbindlist(lapply(names(cuts), \(s) { cat(s, "\n"); tryCatch(fit(h[eval(cuts[[s]])])[, cut := s], error = function(e) data.table(cut = s, es = conditionMessage(e))) }), fill = TRUE)
R[, `:=`(eps = K * b, eps_lo = K * (b - 1.96 * se), eps_hi = K * (b + 1.96 * se), t = b / se, t_pl = b_pl / se_pl)]
R[, verdict := fifelse(se < 0.005, "SE unreliable (degenerate clusters)", fifelse(abs(t) > 1.96 & !is.na(pre_p) & pre_p > 0.1 & abs(t_pl) < 1.96, "non-null, clean pre", fifelse(abs(t) > 1.96, "non-null, pre-trend or placebo", "null")))]   # single-origin cuts have 5 origin-year clusters; cuts with T ~ 0 everywhere give a degenerate two-way vcov
fwrite(R, file.path(OUT, "22_exposure_subsamples.csv"))
sink(file.path(OUT, "22_exposure_subsamples.txt"))
cat("P(interstate move) on T x Post by subsample; b = pp of move probability per pp of AGI lost to the cap (2018-19 vs 2015-17), origin x year FE, hhwt, two-way cluster origin-year + destination-year.\n")
cat("eps = 0.8 b (per-year stock elasticity, 95% CI); b_long = vs 2012-17; b21 = 2021 vs 2015-17; placebo = 2016-17 vs 2013-15; pre_slope = weighted linear trend of the 2012-16 T x year coefficients per year; pre_p = joint test 2012-16 = 0.\n\n")
print(R[, .(cut, n, movers, meanT = round(meanT, 2), shareT = round(shareT, 2), rate = round(rate, 2), b = sprintf("%+.3f (%.3f)", b, se), eps = sprintf("%+.2f [%+.2f, %+.2f]", eps, eps_lo, eps_hi), long = sprintf("%+.3f (%.3f)", b_long, se_long), y2021 = sprintf("%+.3f (%.3f)", b21, se21), placebo = sprintf("%+.3f (%.3f)", b_pl, se_pl), pre_slope = round(pre_slope, 3), pre_p = round(pre_p, 2), verdict)], nrows = 200)
cat("\nEvent studies (T x year, ref 2017):\n"); for (i in seq_len(nrow(R))) cat(sprintf("  %-34s %s\n", R$cut[i], R$es[i]))
sink(); cat(readLines(file.path(OUT, "22_exposure_subsamples.txt")), sep = "\n")
R[, cut := factor(cut, rev(names(cuts)))]
PL <- R[!is.na(eps) & cut != "AGI < 50k"]          # figure: AGI < 50k has T ~ 0 throughout (degenerate SEs)
p <- ggplot(PL, aes(eps, cut)) + geom_vline(xintercept = 0) + geom_vline(xintercept = c(-0.15, 0.15), linetype = 3, colour = "grey50") +
  geom_errorbarh(aes(xmin = eps_lo, xmax = eps_hi), height = .3, colour = "grey40") + geom_point(aes(colour = verdict), size = 2) +
  scale_colour_manual(values = c(`null` = "grey30", `non-null, pre-trend or placebo` = unname(COL_SIDE["low"]), `non-null, clean pre` = unname(COL_SIDE["high"])), name = NULL) + coord_cartesian(xlim = c(-1.5, 1.5)) +
  labs(x = "per-year stock elasticity (0.8 x Post x T), 2018-19 vs 2015-17, 95% CI", y = NULL, title = "Individual cap exposure and interstate moves, by subsample", subtitle = "origin x year FE, hhwt, two-way cluster origin-year + destination-year; dotted = ±0.15") + theme_ptax()
ggsave(file.path(FIG, "22_subsamples.png"), p, width = 9, height = 7, dpi = 150)
