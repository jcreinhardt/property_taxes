# Destination choice of interstate movers by subsample, and event-study versions (2026-11-09).
# Movers (ACS heads, migrate1 = 3, 50 states) x 49 alternatives, y = 100 x 1[chosen]; hhwt; two-way cluster origin-year +
# destination-year. Two treatments: (i) the state-pair differential DR_o - DR_d (DR = 2018 - 2017 change in the schedule-based
# post-itemisation state income tax rate, 12), spec y ~ ddiff + Post x ddiff | mover + destination; (ii) the mover's own cap
# exposure T (21) x the destination's rate change, spec y ~ T x DR_d + Post x T x DR_d | mover + destination x year.
# Cuts as in 22 (MFJ / Single, AGI, age, tenure, children, origin above / below the median SALT / AGI). Event studies: the
# Post terms replaced by year interactions (ref 2017), for all movers and the origin-SALT halves.
# Inputs: data/built/acs_itemizer/heads_hyp.parquet (19), output/designs/acs_itemizer/12_rates_states.csv, data/built/exposure/soi_state_salt_panel.csv.
# Outputs: output/designs/acs_itemizer/24_destination_cuts.{txt,csv}, 24_destination_es.csv, figures/24_destination_cuts.png, 24_destination_es.png
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures"); BUILT <- file.path(DATA, "built/acs_itemizer")
NIT <- c(2, 12, 32, 33, 46, 47, 48, 53, 56); MS <- 1.70; MP <- 1.15
cpi <- c(`2012` = 229.594, `2013` = 232.957, `2014` = 236.736, `2015` = 237.017, `2016` = 240.007, `2017` = 245.120, `2018` = 251.107, `2019` = 255.657, `2020` = 258.811, `2021` = 270.970)
h <- dq(sprintf("SELECT year, hhwt, statefip, fstatus, age, nchild, agi, stub, ownershp, sit, pt, mi17, std17, migrate1, migplac1 FROM read_parquet('%s') WHERE year <> 2020 AND migrate1 = 3 AND migplac1 <= 56", file.path(BUILT, "heads_hyp.parquet")))
h[, defl := 245.120 / cpi[as.character(year)]]; h[, `:=`(agi17 = agi * defl, salt = (MS * sit + MP * pt) * defl, mi = mi17 * defl)]
h[, std18 := std17 - c(MFJ = 12700, HoH = 9350, Single = 6350)[fstatus] + c(MFJ = 24000, HoH = 18000, Single = 12000)[fstatus]]
br <- list(`2017` = list(r = c(.10, .15, .25, .28, .33, .35, .396), Single = c(0, 9325, 37950, 91900, 191650, 416700, 418400), MFJ = c(0, 18650, 75900, 153100, 233350, 416700, 470700), HoH = c(0, 13350, 50800, 131200, 212500, 416700, 444550)),
           `2018` = list(r = c(.10, .12, .22, .24, .32, .35, .37), Single = c(0, 9525, 38700, 82500, 157500, 200000, 500000), MFJ = c(0, 19050, 77400, 165000, 315000, 400000, 600000), HoH = c(0, 13600, 51800, 82500, 157500, 200000, 500000)))
mtr <- function(ti, fs, y) { out <- numeric(length(ti)); for (f in c("Single", "MFJ", "HoH")) { k <- fs == f; out[k] <- br[[y]]$r[pmax(1L, findInterval(ti[k], br[[y]][[f]]))] }; out * (ti > 0) }
h[, `:=`(mtr17 = mtr(agi17 - std17, fstatus, "2017"), mtr18 = mtr(agi17 - std18, fstatus, "2018"))]
h[, `:=`(item17 = as.integer(salt + mi > std17), item18 = as.integer(pmin(salt, 1e4) + mi > std18))]
h[, T := pmax(0, fifelse(agi17 > 0, 100 * (mtr17 * salt * item17 - mtr18 * pmin(salt, 1e4) * item18) / agi17, 0))]
W <- fread(file.path(OUT, "12_rates_states.csv"))[, .(fips, DIFF)]; st50 <- setdiff(W$fips, 11)
sp <- fread(file.path(DATA, "built/exposure/soi_state_salt_panel.csv"))[ty == 2017 & fips != 11, .(fips, salt_st = salt_inc / agi)]; med <- median(sp$salt_st)
mv <- h[migplac1 %in% st50 & statefip %in% st50 & migplac1 != statefip, .(id = .I, year, hhwt, o = migplac1, dest = statefip, T, fstatus, stub, age, ownershp, nchild)]
mv <- merge(mv, sp[, .(o = fips, salt_o = salt_st)], by = "o")[, hi_salt := as.integer(salt_o > med)]
A <- mv[, .(d = st50[st50 != o]), by = .(id, year, hhwt, o, dest, T, fstatus, stub, age, ownershp, nchild, hi_salt)]
A <- merge(A, W[, .(o = fips, D_o = DIFF)], by = "o"); A <- merge(A, W[, .(d = fips, D_d = DIFF)], by = "d")
A[, `:=`(y = 100 * as.integer(d == dest), ddiff = D_o - D_d, oy = paste(o, year), dy = paste(d, year), post = as.integer(year >= 2018))]
cat("movers:", uniqueN(A$id), "rows:", nrow(A), "\n")
cuts <- list(`all movers` = quote(TRUE), `MFJ` = quote(fstatus == "MFJ"), `Single` = quote(fstatus == "Single"),
  `AGI < 50k` = quote(stub <= 2), `AGI 50-100k` = quote(stub %in% 3:4), `AGI 100-200k` = quote(stub == 5), `AGI 200-500k` = quote(stub == 6), `AGI 500k+` = quote(stub >= 7),
  `age < 65` = quote(age < 65), `age 65+` = quote(age >= 65), `owners` = quote(ownershp == 1), `renters` = quote(ownershp != 1), `with children` = quote(nchild > 0), `no children` = quote(nchild == 0),
  `origin SALT/AGI above median` = quote(hi_salt == 1), `origin SALT/AGI below median` = quote(hi_salt == 0))
cf <- function(m, pat) { k <- grep(pat, names(coef(m)))[1]; s2 <- unname(se(m)[k]); if (!is.na(s2) && s2 < 1e-4) s2 <- unname(se(m, vcov = ~oy)[k])   # two-way vcov degenerate (non-PSD fix): fall back to origin-year clusters
  c(b = unname(coef(m)[k]), se = s2) }
fit <- function(d) { q <- d[year %in% 2015:2019]
  m1 <- feols(y ~ ddiff + post:ddiff | id + d, q, weights = ~hhwt, vcov = ~oy + dy); m2 <- feols(y ~ T:D_d + post:T:D_d | id + dy, q, weights = ~hhwt, vcov = ~oy + dy)
  q4 <- d[year %in% 2013:2017][, p16 := as.integer(year >= 2016)]
  m3 <- feols(y ~ ddiff + p16:ddiff | id + d, q4, weights = ~hhwt, vcov = ~oy + dy); m4 <- feols(y ~ T:D_d + p16:T:D_d | id + dy, q4, weights = ~hhwt, vcov = ~oy + dy)
  data.table(movers = uniqueN(q$id), meanT = q[d == dest, weighted.mean(T, hhwt)], pair_main = cf(m1, "^ddiff$")["b"], pair_post = cf(m1, "post")["b"], pair_post_se = cf(m1, "post")["se"], pair_pl = cf(m3, "p16")["b"], pair_pl_se = cf(m3, "p16")["se"],
             own_main = cf(m2, "^T:D_d$")["b"], own_post = cf(m2, "post")["b"], own_post_se = cf(m2, "post")["se"], own_pl = cf(m4, "p16")["b"], own_pl_se = cf(m4, "p16")["se"]) }
R <- rbindlist(lapply(names(cuts), \(s) { cat(s, format(Sys.time(), "%H:%M"), "\n"); tryCatch(fit(A[eval(cuts[[s]])])[, cut := s], error = function(e) data.table(cut = s, note = conditionMessage(e))) }), fill = TRUE)
fwrite(R, file.path(OUT, "24_destination_cuts.csv"))
es <- function(d, which) { if (which == "pair") { m <- feols(y ~ ddiff + i(year, ddiff, ref = 2017) | id + d, d[year <= 2019 | year == 2021], weights = ~hhwt, vcov = ~oy + dy); pat <- "year::(\\d+):ddiff" }
  else { m <- feols(y ~ T:D_d + i(year, T, ref = 2017):D_d | id + dy, d[year <= 2019 | year == 2021], weights = ~hhwt, vcov = ~oy + dy); pat <- "year::(\\d+):T:D_d|year::(\\d+):T" }
  ct <- as.data.table(coeftable(m), keep.rownames = "t")[grepl("year::", t)]; ct[, year := as.integer(sub(".*year::(\\d+).*", "\\1", t))][, .(year, b = Estimate, se = `Std. Error`)] }
E <- rbindlist(lapply(c("all movers", "origin SALT/AGI above median", "origin SALT/AGI below median"), \(s) rbind(es(A[eval(cuts[[s]])], "pair")[, spec := "Post x (DR_o - DR_d) | mover + destination"], es(A[eval(cuts[[s]])], "own")[, spec := "T x DR_d x year | mover + destination x year"])[, cut := s]))
fwrite(E, file.path(OUT, "24_destination_es.csv"))
sink(file.path(OUT, "24_destination_cuts.txt"))
cat("Destination choice of interstate movers x 49 alternatives, y = 100 x 1[chosen] (mean 2.04), hhwt, two-way cluster origin-year + destination-year, 2015-19 (post 2018-19); placebo 2013-17 with post = 2016-17.\n")
cat("pair: y ~ (DR_o - DR_d) + Post x (DR_o - DR_d) | mover + destination   [pp of choice probability per pp of the rate-change differential; the main effect is absorbed by the two FE]\n")
cat("own : y ~ T x DR_d + Post x T x DR_d | mover + destination x year        [pp per (pp of AGI lost) x (pp of destination rate change)]\n\n")
print(R[, .(cut, movers, meanT = round(meanT, 2), pair_post = sprintf("%+.3f (%.3f)", pair_post, pair_post_se), pair_placebo = sprintf("%+.3f (%.3f)", pair_pl, pair_pl_se), own_main = round(own_main, 3), own_post = sprintf("%+.3f (%.3f)", own_post, own_post_se), own_placebo = sprintf("%+.3f (%.3f)", own_pl, own_pl_se))], nrows = 50)
cat("\nEvent studies (ref 2017):\n"); for (s in unique(E$cut)) for (sp_ in unique(E$spec)) { r <- E[cut == s & spec == sp_][order(year)]; cat(sprintf("  %-30s %-46s %s\n", s, sp_, paste(sprintf("%d %+.3f (%.3f)", r$year, r$b, r$se), collapse = "; "))) }
sink(); cat(readLines(file.path(OUT, "24_destination_cuts.txt")), sep = "\n")
RL <- melt(R[!is.na(pair_post)], id.vars = "cut", measure.vars = list(b = c("pair_post", "own_post"), se = c("pair_post_se", "own_post_se")), variable.name = "spec")[, spec := factor(spec, 1:2, c("Post x (DR_o − DR_d), mover + destination FE", "Post x T x DR_d, mover + destination x year FE"))]
RL[, cut := factor(cut, rev(names(cuts)))]
p1 <- ggplot(RL[cut != "AGI < 50k"], aes(b, cut)) + geom_vline(xintercept = 0) + geom_errorbar(aes(xmin = b - 1.96 * se, xmax = b + 1.96 * se), width = .3, colour = "grey40", orientation = "y") + geom_point(size = 2, colour = COL_SIDE["high"]) +
  facet_wrap(~spec, scales = "free_x") + labs(x = "pp of choice probability, 2018-19 vs 2015-17, 95% CI", y = NULL, title = "Destination choice of interstate movers, by subsample", subtitle = "two-way cluster origin-year + destination-year; AGI < 50k omitted (few exposed movers)") + theme_ptax()
ggsave(file.path(FIG, "24_destination_cuts.png"), p1, width = 11, height = 6.5, dpi = 150)
E[, cut := factor(cut, c("all movers", "origin SALT/AGI above median", "origin SALT/AGI below median"))]
p2 <- ggplot(E, aes(year, b, colour = cut)) + geom_hline(yintercept = 0) + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey40") + geom_pointrange(aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se), position = position_dodge(width = .6), size = .3) +
  facet_wrap(~spec, ncol = 1, scales = "free_y") + scale_colour_manual(values = c("grey35", unname(COL_SIDE)), name = NULL) + scale_x_continuous(breaks = c(2012:2019, 2021)) +
  labs(x = NULL, y = "pp of choice probability (ref. 2017)", title = "Destination choice event studies", subtitle = "top: pair rate-change differential x year; bottom: mover's exposure x destination rate change x year; two-way cluster origin-year + destination-year") + theme_ptax()
ggsave(file.path(FIG, "24_destination_es.png"), p2, width = 9, height = 7.5, dpi = 150)
