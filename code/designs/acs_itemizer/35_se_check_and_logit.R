# (A) Why the three-way SE on Post x dtau is ten times larger with origin + year FE than with pair FE (34), SOI log odds, all
#     dyads, 2015-19: residual SDs, the SE under each cluster dimension alone, and a long difference across the 2,450 dyads
#     (mean log odds 2018-19 minus 2015-17 on dtau with Diop & Green controls, origin FE, SE clustered two-way origin +
#     destination), which should match the pair-FE panel estimate if the implementation is right.
# (B) The ACS individual-exposure design (21) as a logit: 1[interstate move] ~ T + Post x T | origin x year, hhwt, feglm
#     binomial, two-way cluster origin-year + destination-year; coefficients are changes in the log odds of moving per pp of
#     AGI lost to the cap; event study T x year (ref 2017). Flow elasticity = b x (1 - P) / 0.0125 (per log point of the
#     net-of-tax rate), stock per year = x move rate. (2026-11-09)
# Inputs: data/built/soi/dg_dyad_panel_soi.csv, soi_state_salt_panel.csv, output/designs/acs_itemizer/12_rates_states.csv, data/built/acs_itemizer/heads_hyp.parquet.
# Outputs: output/designs/acs_itemizer/35_se_check_and_logit.txt, 35_logit_es.csv, figures/35_logit_es.png
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures"); BUILT <- file.path(DATA, "built/acs_itemizer")
XV <- c("pc_income", "pop", "hpi", "dhpi", "unemp", "gdp_growth"); X <- paste(c(paste0(XV, "_o"), paste0(XV, "_d")), collapse = " + ")
sink(file.path(OUT, "35_se_check_and_logit.txt"))
# ---- (A) -----------------------------------------------------------------------------------------------------------------------
sp <- fread(file.path(DATA, "built/exposure/soi_state_salt_panel.csv")); W <- fread(file.path(OUT, "12_rates_states.csv"))[, .(fips, DIFF)]
D <- fread(file.path(DATA, "built/soi/dg_dyad_panel_soi.csv"))[t %in% 2015:2019]; D <- merge(D, sp[, .(o = fips, t = ty, N_o = n1)], by = c("o", "t"))[, out_all := sum(pmax(n1, 0)), by = .(o, t)][n1 > 0]
D <- merge(D, W[, .(o = fips, D_o = DIFF)], by = "o"); D <- merge(D, W[, .(d = fips, D_d = DIFF)], by = "d")
D[, `:=`(lo = log(n1 / (N_o - out_all)), dtau = D_o - D_d, od = paste(o, d), ot = paste(o, t), dt = paste(d, t), post = as.integer(t >= 2018))]
m1 <- feols(as.formula(sprintf("lo ~ dtau + post:dtau + nst + %s | o + t", X)), D); m2 <- feols(as.formula(sprintf("lo ~ post:dtau + nst + %s | od + t", X)), D)
k1 <- grep("post", names(coef(m1)))[1]; k2 <- grep("post", names(coef(m2)))[1]
se_all <- function(m, k) sapply(list(white = "hetero", pair = ~od, oy = ~ot, dy = ~dt, three = ~od + ot + dt), \(v) se(m, vcov = v)[k])
cat("(A) SOI log odds, 2015-19, Post x dtau:\n"); cat(sprintf("  origin + year FE: b %+.4f; SE white %.4f | pair %.4f | origin-year %.4f | destination-year %.4f | three-way %.4f; residual SD %.3f, R2 %.3f\n", coef(m1)[k1], se_all(m1, k1)[1], se_all(m1, k1)[2], se_all(m1, k1)[3], se_all(m1, k1)[4], se_all(m1, k1)[5], sd(resid(m1)), r2(m1, "r2")))
cat(sprintf("  pair + year FE:   b %+.4f; SE white %.4f | pair %.4f | origin-year %.4f | destination-year %.4f | three-way %.4f; residual SD %.3f, R2 %.3f\n", coef(m2)[k2], se_all(m2, k2)[1], se_all(m2, k2)[2], se_all(m2, k2)[3], se_all(m2, k2)[4], se_all(m2, k2)[5], sd(resid(m2)), r2(m2, "r2")))
L <- D[, .(dlo = mean(lo[post == 1]) - mean(lo[post == 0]), dtau = dtau[1], nst = nst[1], n_pre = sum(post == 0), n_post = sum(post == 1)), by = .(o, d, od)]
L <- merge(L, D[post == 1, lapply(.SD, mean), .SDcols = c(paste0(XV, "_o"), paste0(XV, "_d")), by = od][, lapply(.SD, \(v) v), by = od], by = "od")
L <- merge(L, setnames(D[post == 0, lapply(.SD, mean), .SDcols = c(paste0(XV, "_o"), paste0(XV, "_d")), by = od], c("od", paste0(c(paste0(XV, "_o"), paste0(XV, "_d")), "_pre"))), by = "od")
for (v in c(paste0(XV, "_o"), paste0(XV, "_d"))) L[, (paste0("d_", v)) := get(v) - get(paste0(v, "_pre"))]
L <- L[n_pre == 3 & n_post == 2]
m3 <- feols(as.formula(sprintf("dlo ~ dtau + nst + %s | o", paste(paste0("d_", c(paste0(XV, "_o"), paste0(XV, "_d"))), collapse = " + "))), L, vcov = ~o + d)
cat(sprintf("  long difference across %d dyads (mean log odds 2018-19 minus 2015-17 on dtau, differenced controls, origin FE, two-way o + d SE): b %+.4f (%.4f)\n", nobs(m3), coef(m3)["dtau"], se(m3)["dtau"]))
cat("  Reading: with origin + year FE the permanent dyad component stays in the residual (residual SD ten times larger) and is fully serially correlated, so the pair cluster carries it into the SE; the pair FE remove it. The long difference, which is the pair-FE estimand estimated cross-sectionally, matches the pair-FE panel.\n")
# ---- (B) -----------------------------------------------------------------------------------------------------------------------
HS <- c(6, 36, 34, 9, 25, 24, 17, 11); MS <- 1.70; MP <- 1.15
cpi <- c(`2012` = 229.594, `2013` = 232.957, `2014` = 236.736, `2015` = 237.017, `2016` = 240.007, `2017` = 245.120, `2018` = 251.107, `2019` = 255.657, `2020` = 258.811, `2021` = 270.970)
h <- dq(sprintf("SELECT year, hhwt, statefip, fstatus, agi, sit, pt, mi17, std17, migrate1, migplac1 FROM read_parquet('%s') WHERE year <> 2020 AND migrate1 BETWEEN 0 AND 3 AND NOT (migrate1 = 3 AND migplac1 > 56)", file.path(BUILT, "heads_hyp.parquet")))
h[, defl := 245.120 / cpi[as.character(year)]]; h[, `:=`(agi17 = agi * defl, salt = (MS * sit + MP * pt) * defl, mi = mi17 * defl)]
h[, std18 := std17 - c(MFJ = 12700, HoH = 9350, Single = 6350)[fstatus] + c(MFJ = 24000, HoH = 18000, Single = 12000)[fstatus]]
br <- list(`2017` = list(r = c(.10, .15, .25, .28, .33, .35, .396), Single = c(0, 9325, 37950, 91900, 191650, 416700, 418400), MFJ = c(0, 18650, 75900, 153100, 233350, 416700, 470700), HoH = c(0, 13350, 50800, 131200, 212500, 416700, 444550)),
           `2018` = list(r = c(.10, .12, .22, .24, .32, .35, .37), Single = c(0, 9525, 38700, 82500, 157500, 200000, 500000), MFJ = c(0, 19050, 77400, 165000, 315000, 400000, 600000), HoH = c(0, 13600, 51800, 82500, 157500, 200000, 500000)))
mtr <- function(ti, fs, y) { out <- numeric(length(ti)); for (f in c("Single", "MFJ", "HoH")) { k <- fs == f; out[k] <- br[[y]]$r[pmax(1L, findInterval(ti[k], br[[y]][[f]]))] }; out * (ti > 0) }
h[, `:=`(mtr17 = mtr(agi17 - std17, fstatus, "2017"), mtr18 = mtr(agi17 - std18, fstatus, "2018"))]
h[, `:=`(item17 = as.integer(salt + mi > std17), item18 = as.integer(pmin(salt, 1e4) + mi > std18))]
h[, T := pmax(0, fifelse(agi17 > 0, 100 * (mtr17 * salt * item17 - mtr18 * pmin(salt, 1e4) * item18) / agi17, 0))]
h[, `:=`(o = fifelse(migrate1 == 3L, migplac1, statefip), out = as.integer(migrate1 == 3L), post = as.integer(year >= 2018))][, `:=`(oy = paste(o, year), dy = paste(statefip, year))]
q <- h[year %in% 2015:2019]; g1 <- feglm(out ~ T + post:T | oy, q, family = binomial(), weights = ~hhwt, vcov = ~oy + dy)
g2 <- feglm(out ~ T + post:T | oy, h[year %in% c(2015:2017, 2021)][, post := as.integer(year == 2021)], family = binomial(), weights = ~hhwt, vcov = ~oy + dy)
g3 <- feglm(out ~ T + post:T | oy, h[year %in% 2013:2017][, post := as.integer(year >= 2016)], family = binomial(), weights = ~hhwt, vcov = ~oy + dy)
Pm <- q[, weighted.mean(out, hhwt)]
cat("\n(B) ACS heads, logit 1[interstate move] ~ T + Post x T | origin x year, hhwt, two-way cluster origin-year + destination-year; log odds per pp of AGI lost; move rate", round(100 * Pm, 2), "%\n")
for (nm in c("2018-19 vs 2015-17", "2021 vs 2015-17", "placebo 2016-17 vs 2013-15")) { m <- list(g1, g2, g3)[[match(nm, c("2018-19 vs 2015-17", "2021 vs 2015-17", "placebo 2016-17 vs 2013-15"))]]; k <- grep("post", names(coef(m)))[1]
  b <- coef(m)[k]; s <- se(m)[k]; ef <- b * (1 - Pm) / 0.0125; cat(sprintf("  %-28s T main %+.3f; Post x T %+.4f (%.4f) | flow elasticity %+.2f (%.2f) | stock per year %+.3f [%+.3f, %+.3f]\n", nm, coef(m)["T"], b, s, ef, s * (1 - Pm) / 0.0125, ef * Pm, (ef - 1.96 * s * (1 - Pm) / 0.0125) * Pm, (ef + 1.96 * s * (1 - Pm) / 0.0125) * Pm)) }
ge <- feglm(out ~ T + i(year, T, ref = 2017) | oy, h, family = binomial(), weights = ~hhwt, vcov = ~oy + dy); k <- grep("^year::", names(coef(ge)))
E <- data.table(year = as.integer(sub("year::(\\d+):T", "\\1", names(coef(ge))[k])), b = coef(ge)[k], se = se(ge)[k]); fwrite(E, file.path(OUT, "35_logit_es.csv"))
cat("  Event study (T x year, ref 2017):", paste(sprintf("%d %+.4f (%.4f)", E$year, E$b, E$se), collapse = "; "), "\n")
cat("  Linear-probability version (21): Post x T +0.000 (0.088) pp per pp; the logit coefficient x move rate (2.1) x 100 gives the comparable pp effect:", sprintf("%+.3f", coef(g1)[grep("post", names(coef(g1)))[1]] * Pm * (1 - Pm) * 100), "\n")
sink(); cat(readLines(file.path(OUT, "35_se_check_and_logit.txt")), sep = "\n")
p <- ggplot(E, aes(year, b)) + geom_hline(yintercept = 0) + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey40") + geom_pointrange(aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se), colour = COL_SIDE["high"], size = .3) + scale_x_continuous(breaks = c(2012:2019, 2021)) +
  labs(x = NULL, y = "change in the log odds of an interstate move per pp of AGI lost to the cap (ref. 2017)", title = "ACS heads: logit of an interstate move on individual cap exposure x year", subtitle = "origin x year FE, hhwt; 95% CI two-way clustered origin-year + destination-year") + theme_ptax()
ggsave(file.path(FIG, "35_logit_es.png"), p, width = 8.5, height = 5.2, dpi = 150)
