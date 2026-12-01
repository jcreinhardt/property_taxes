# Individual-level exposure to the SALT cap and migration (2026-11-09).
# For every head in every cross-section (19: expenses in 2017 $, multipliers 1.70 / 1.15), the change in the effective
# post-itemisation SALT rate caused by the TCJA, in pp of AGI:
#   SALT = m_sit x sit + m_pt x pt; 2017 rule: itemiser if SALT + mi > std17, deduction value MTR17 x SALT;
#   2018 rule: itemiser if min(SALT, 10k) + mi > std18, deduction value MTR18 x min(SALT, 10k);
#   T_i = 100 x [MTR17 x SALT x item17 - MTR18 x min(SALT, 10k) x item18] / AGI   (>= 0: the federal offset lost).
#   MTRs from the 2017 and 2018 federal brackets by filing status at AGI minus the standard deduction (arithmetic, as 02).
# (a) P(interstate move): 100 x 1[moved to another state] ~ T + Post x T | origin x year FE (and T x year, ref 2017), hhwt,
#     two-way clustered by origin-state-year and destination-state-year (destination = current state; = origin for stayers);
#     all heads, high-SALT origins, AGI >= 100k; also T split into the itemiser indicator and T within itemisers.
# (b) destination choice conditional on an interstate move: one row per mover x 49 alternatives, y = 1[chosen];
#     y ~ Post x (DIFF_o - DIFF_d) + (DIFF_o - DIFF_d) | mover + destination (DIFF = 2018 - 2017 change in the state's
#     post-itemisation rate, 12), hhwt, two-way clustered origin-year and destination-year; and the mover's own exposure:
#     y ~ Post x T_i x DIFF_d + T_i x DIFF_d + Post x DIFF_d | mover + destination.
# Inputs: data/built/acs_itemizer/heads_hyp.parquet (19), output/designs/acs_itemizer/12_rates_states.csv.
# Outputs: output/designs/acs_itemizer/21_individual_exposure.{txt,csv}, figures/21_es_exposure.png
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures"); BUILT <- file.path(DATA, "built/acs_itemizer")
HS <- c(6, 36, 34, 9, 25, 24, 17, 11); NIT <- c(2, 12, 32, 33, 46, 47, 48, 53, 56); MS <- 1.70; MP <- 1.15
cpi <- c(`2012` = 229.594, `2013` = 232.957, `2014` = 236.736, `2015` = 237.017, `2016` = 240.007, `2017` = 245.120, `2018` = 251.107, `2019` = 255.657, `2020` = 258.811, `2021` = 270.970)
h <- dq(sprintf("SELECT year, serial, hhwt, statefip, fstatus, age, agi, stub, ownershp, sit, pt, mi17, std17, item_hyp, frate, srate, migrate1, migplac1 FROM read_parquet('%s') WHERE year <> 2020 AND migrate1 BETWEEN 0 AND 3 AND NOT (migrate1 = 3 AND migplac1 > 56)", file.path(BUILT, "heads_hyp.parquet")))
h[, defl := 245.120 / cpi[as.character(year)]]; h[, `:=`(agi17 = agi * defl, salt = (MS * sit + MP * pt) * defl, mi = mi17 * defl)]
h[, std18 := std17 - c(MFJ = 12700, HoH = 9350, Single = 6350)[fstatus] + c(MFJ = 24000, HoH = 18000, Single = 12000)[fstatus]]      # 65+ additions kept at the 2017 amounts
br <- list(`2017` = list(r = c(.10, .15, .25, .28, .33, .35, .396), Single = c(0, 9325, 37950, 91900, 191650, 416700, 418400), MFJ = c(0, 18650, 75900, 153100, 233350, 416700, 470700), HoH = c(0, 13350, 50800, 131200, 212500, 416700, 444550)),
           `2018` = list(r = c(.10, .12, .22, .24, .32, .35, .37), Single = c(0, 9525, 38700, 82500, 157500, 200000, 500000), MFJ = c(0, 19050, 77400, 165000, 315000, 400000, 600000), HoH = c(0, 13600, 51800, 82500, 157500, 200000, 500000)))
mtr <- function(ti, fs, y) { out <- numeric(length(ti)); for (f in c("Single", "MFJ", "HoH")) { k <- fs == f; out[k] <- br[[y]]$r[pmax(1L, findInterval(ti[k], br[[y]][[f]]))] }; out * (ti > 0) }
h[, `:=`(mtr17 = mtr(agi17 - std17, fstatus, "2017"), mtr18 = mtr(agi17 - std18, fstatus, "2018"))]
h[, `:=`(item17 = as.integer(salt + mi > std17), item18 = as.integer(pmin(salt, 1e4) + mi > std18))]
h[, T := fifelse(agi17 > 0, 100 * (mtr17 * salt * item17 - mtr18 * pmin(salt, 1e4) * item18) / agi17, 0)][, T := pmax(T, 0)]
h[, `:=`(o = fifelse(migrate1 == 3L, migplac1, statefip), out = 100 * as.integer(migrate1 == 3L), post = as.integer(year >= 2018))][, `:=`(oy = paste(o, year), dy = paste(statefip, year), hs_o = as.integer(o %in% HS))]
sink(file.path(OUT, "21_individual_exposure.txt"))
cat("Cap-induced change in the effective post-itemisation SALT rate, T (pp of AGI), all heads: ")
print(h[, .(mean = round(weighted.mean(T, hhwt), 3), sd = round(sqrt(Hmisc::wtd.var(T, hhwt)), 3), share_pos = round(weighted.mean(T > 0, hhwt), 3), p90 = round(Hmisc::wtd.quantile(T, hhwt, .9), 2), p99 = round(Hmisc::wtd.quantile(T, hhwt, .99), 2), item17 = round(weighted.mean(item17, hhwt), 3), item18 = round(weighted.mean(item18, hhwt), 3)), by = .(year)][order(year)])
cat("T by origin group and AGI stub (2017):\n"); print(dcast(h[year == 2017, .(T = round(weighted.mean(T, hhwt), 2)), by = .(stub, hs = fifelse(hs_o == 1, "highSALT", "other"))], stub ~ hs))
cat("T by state (2017, top 10):\n"); print(h[year == 2017, .(T = round(weighted.mean(T, hhwt), 2), share_pos = round(weighted.mean(T > 0, hhwt), 2)), by = statefip][order(-T)][1:10])
cat("Movers vs stayers 2017: T", h[year == 2017, round(weighted.mean(T, hhwt), 3), by = .(mover = migrate1 == 3)][order(mover), V1], "\n")

# ---- (a) probability of an interstate move -------------------------------------------------------------------------------------
es <- function(d, x = "T") { m <- feols(as.formula(sprintf("out ~ %s + i(year, %s, ref = 2017) | oy", x, x)), d, weights = ~hhwt, vcov = ~oy + dy)
  as.data.table(coeftable(m), keep.rownames = "t")[grepl("^year::", t), .(year = as.integer(sub("year::(\\d+):.*", "\\1", t)), b = Estimate, se = `Std. Error`)] }
dd <- function(d, x = "T", pre = 2015:2017, post_yrs = 2018:2019) { q <- d[year %in% c(pre, post_yrs)][, pp := as.integer(year %in% post_yrs)]
  m <- feols(as.formula(sprintf("out ~ %s + pp:%s | oy", x, x)), q, weights = ~hhwt, vcov = ~oy + dy); k <- grep("pp", names(coef(m)))[1]; c(b = unname(coef(m)[k]), se = unname(se(m)[k]), main = unname(coef(m)[x])) }
S <- list(`all heads` = quote(TRUE), `high-SALT origins` = quote(hs_o == 1), `other origins` = quote(hs_o == 0), `AGI >= 100k` = quote(agi >= 1e5), `itemisers (2017 rule) only` = quote(item17 == 1))
E <- rbindlist(lapply(names(S), \(s) es(h[eval(S[[s]])])[, sample := s]))
D <- rbindlist(lapply(names(S), \(s) rbind(data.table(period = "2018-19 vs 2015-17", t(dd(h[eval(S[[s]])]))), data.table(period = "2018-19 vs 2012-17", t(dd(h[eval(S[[s]])], pre = 2012:2017))),
                                            data.table(period = "2021 vs 2015-17", t(dd(h[eval(S[[s]])], post_yrs = 2021))), data.table(period = "placebo 2016-17 vs 2013-15", t(dd(h[eval(S[[s]])], pre = 2013:2015, post_yrs = 2016:2017))))[, sample := s]))
cat("\n== (a) 100 x 1[interstate move] ~ T + Post x T | origin x year, hhwt, two-way cluster origin-year + destination-year; pp of move probability per pp of AGI lost to the cap ==\n")
for (s in names(S)) { r <- E[sample == s][order(year)]; q <- D[sample == s]
  cat(sprintf("[%s]\n  ES : %s\n  DiD: %s   (T main effect %+.3f)\n", s, paste(sprintf("%d %+.3f (%.3f)", r$year, r$b, r$se), collapse = "; "), paste(sprintf("%s %+.3f (%.3f)", q$period, q$b, q$se), collapse = "; "), q$main[1])) }
q <- h[year %in% 2015:2019][, pp := as.integer(year >= 2018)]
m2 <- feols(out ~ item17 + pp:item17 + T + pp:T | oy, q, weights = ~hhwt, vcov = ~oy + dy)
g2 <- function(m, pat) grep(pat, names(coef(m)))[1]
cat(sprintf("\nIndicator and intensity together (2015-19): post x itemiser %+.3f (%.3f), post x T %+.3f (%.3f)\n", coef(m2)[g2(m2, "pp.*item17|item17.*pp")], se(m2)[g2(m2, "pp.*item17|item17.*pp")], coef(m2)[g2(m2, "^pp:T$|^T:pp$")], se(m2)[g2(m2, "^pp:T$|^T:pp$")]))
m3 <- feols(out ~ T + pp:T + pp:T:hs_o + T:hs_o | oy, q, weights = ~hhwt, vcov = ~oy + dy); k3 <- grep("hs_o", names(coef(m3))); k3 <- k3[grepl("pp", names(coef(m3))[k3])]
cat(sprintf("Triple difference: post x T %+.3f (%.3f); post x T x high-SALT origin %+.3f (%.3f)\n", coef(m3)[g2(m3, "^pp:T$|^T:pp$")], se(m3)[g2(m3, "^pp:T$|^T:pp$")], coef(m3)[k3], se(m3)[k3]))
r0 <- h[year %in% 2015:2017, weighted.mean(out, hhwt)]
cat(sprintf("Scale: mean move rate 2015-17 %.2f%%; a T of 1 pp of AGI (the 90th percentile of itemisers' exposure is about %.1f) with the all-heads DiD coefficient changes the move probability by %+.3f pp = %+.1f%% of the rate.\n", r0, h[item17 == 1 & year == 2017, Hmisc::wtd.quantile(T, hhwt, .9)], D[sample == "all heads" & period == "2018-19 vs 2015-17", b], 100 * D[sample == "all heads" & period == "2018-19 vs 2015-17", b] / r0))

# ---- (b) destination choice conditional on moving ---------------------------------------------------------------------------
W <- fread(file.path(OUT, "12_rates_states.csv"))[, .(fips, DIFF)]; st50 <- setdiff(W$fips, 11)
mv <- h[migrate1 == 3L & o %in% st50 & statefip %in% st50 & o != statefip, .(id = .I, year, hhwt, o, dest = statefip, T, post, hs_o, agi)]
A <- mv[, .(d = st50[st50 != o]), by = .(id, year, hhwt, o, dest, T, post, hs_o, agi)]
A <- merge(A, W[, .(o = fips, D_o = DIFF)], by = "o"); A <- merge(A, W[, .(d = fips, D_d = DIFF)], by = "d")
A[, `:=`(y = 100 * as.integer(d == dest), ddiff = D_o - D_d, oy = paste(o, year), dy = paste(d, year), nit_d = as.integer(d %in% NIT))]
cat(sprintf("\n== (b) Destination choice, %d interstate movers x 49 alternatives = %d rows; y = 100 x 1[chosen] (mean %.2f) ==\n", uniqueN(A$id), nrow(A), 100 / 49))
cb <- function(fml, d = A) { m <- feols(as.formula(fml), d, weights = ~hhwt, vcov = ~oy + dy); as.data.table(coeftable(m), keep.rownames = "term")[, .(term, b = round(Estimate, 4), se = round(`Std. Error`, 4), t = round(`t value`, 2))] }
cat("y ~ (DIFF_o - DIFF_d) + Post x (DIFF_o - DIFF_d) | mover + destination  [pp of choice probability per pp of the rate-change differential]\n"); print(cb("y ~ ddiff + post:ddiff | id + d"))
cat("  with destination x year FE (only the mover's own T can shift choices):  y ~ T x DIFF_d + Post x T x DIFF_d + Post x DIFF_d | mover + destination\n"); print(cb("y ~ T:D_d + post:T:D_d + post:D_d | id + d"))
cat("  same with destination x year FE instead of the Post x DIFF_d term\n"); print(cb("y ~ T:D_d + post:T:D_d | id + dy"))
cat("  no-income-tax destination instead of DIFF_d: y ~ T x NIT_d + Post x T x NIT_d + Post x NIT_d | mover + destination\n"); print(cb("y ~ T:nit_d + post:T:nit_d + post:nit_d | id + d"))
cat("  movers from high-SALT origins only, y ~ T x DIFF_d + Post x T x DIFF_d | mover + destination x year\n"); print(cb("y ~ T:D_d + post:T:D_d | id + dy", A[hs_o == 1]))
cat("  pre-period placebo (2013-15 vs 2016-17), y ~ T x DIFF_d + Post16 x T x DIFF_d | mover + destination x year\n"); print(cb("y ~ T:D_d + p16:T:D_d | id + dy", A[year %in% 2013:2017][, p16 := as.integer(year >= 2016)]))
sink(); cat(readLines(file.path(OUT, "21_individual_exposure.txt")), sep = "\n")
fwrite(rbind(E[, .(design = "ES", sample, year, b, se)], D[, .(design = "DiD", sample, year = NA_integer_, period, b, se)], fill = TRUE), file.path(OUT, "21_individual_exposure.csv"))
E[, sample := factor(sample, names(S))]
p <- ggplot(E[sample %in% c("all heads", "high-SALT origins", "other origins", "AGI >= 100k")], aes(year, b, colour = sample)) + geom_hline(yintercept = 0) + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey40") +
  geom_pointrange(aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se), position = position_dodge(width = .6), size = .3) + scale_colour_manual(values = c("grey35", unname(COL_SIDE), "darkgreen"), name = NULL) + scale_x_continuous(breaks = c(2012:2019, 2021)) +
  labs(x = NULL, y = "pp of interstate-move probability per pp of AGI lost to the cap (ref. 2017)", title = "Individual cap exposure T x year: probability of an interstate move", subtitle = "T = federal deduction value lost under the 2018 rules at the head's rank of itemisable expenses; origin x year FE, hhwt; 95% CI, two-way cluster origin-year + destination-year") + theme_ptax()
ggsave(file.path(FIG, "21_es_exposure.png"), p, width = 8.5, height = 5.5, dpi = 150)
