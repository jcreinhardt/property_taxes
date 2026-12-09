# Stock of tax filers and of income by state, split by wage / non-wage income, on the state's change in the net-of-tax rate
# (user request 2026-12-09; follows script 30).
# The SOI state file has totals by state x AGI class, not single returns, so returns cannot be sorted by their own wage share. Two splits:
#   counts:  (a) log returns with any wage income (N00200), (b) log returns without wage income (N1 - N00200);
#   amounts: (c) log wage income (A00200), (d) log non-wage income (total income A02650 - wages A00200), nominal dollars.
# All AGI classes together, and (added the same day, user request) the top two AGI classes together (AGI of $500,000 or more; outputs
# with suffix _top2). Model: outcome = state + year effects + sum over years of beta_t x dN_s, beta_2016 = 0, where
#   dN_s = log((100 - r_net(s, 2018)) / (100 - r_net(s, 2017))), the log change of the net-of-tax rate 1 - effective state income tax rate
#   after the federal deduction (script 19); beta_t = elasticity of the outcome with respect to the net-of-tax rate, relative to 2016.
#   Also the pooled coefficient on dN x (year >= 2018). No controls, no region effects, no level shifts.
# Samples: all 50 states (r_net has no DC); without Florida and Texas (their returns jump in TY2017 and their high-income returns dip in
#   TY2016, see script 30). Tax years 2012-19. Weighted by the state's TY2016 returns (all classes, also for the top two) and unweighted. SE clustered by state.
# Inputs: data/SOI/state_returns/{12in54cmcsv.csv, 13in54cmcsv.xlsx, 14-17in54cmcsv.csv, 18in55cmagi.csv, 19-22in55cmcsv.csv} (SOI Historic
#   Table 2, raw); output/designs/exposure_did/c19_net_rate_change_rates.csv (script 19).
# Outputs: output/designs/exposure_did/c31_state_stock_by_wage_income.{csv,txt}, c31_state_wage_panel.csv, figures/c31_state_stock_by_wage_income.png;
#   the same with suffix _top2 for the top two AGI classes, and both also for TY2012-22 with suffix _2022 (added the same day, user
#   request; TY2020-21 are the pandemic years, kept in without adjustment).
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/exposure_did"); FIG <- out_dir("designs/exposure_did/figures")
Y0 <- 2012L; Y1 <- 2019L; YMAX <- 2022L; REF <- 2016L
num <- function(x) as.numeric(gsub("[, ]", "", x))
rd <- function(y) {
  f <- file.path(DATA, "SOI/state_returns", fcase(y == 2013L, "13in54cmcsv.xlsx", y == 2018L, "18in55cmagi.csv", y >= 2019L, sprintf("%02din55cmcsv.csv", y - 2000L), default = sprintf("%02din54cmcsv.csv", y - 2000L)))
  a <- if (grepl("xlsx$", f)) as.data.table(readxl::read_excel(f, sheet = 1, col_types = "text")) else fread(f, colClasses = "character")
  setnames(a, toupper(names(a)))
  a <- a[, .(y = y, st = trimws(STATE), stub = as.integer(num(AGI_STUB)), n1 = num(N1), n_wage = num(N00200), wage = num(A00200), tinc = num(A02650))][!is.na(stub) & stub != 0L]
  stopifnot(a[, .N, by = st][, all(N == 10L)])
  rbind(a[, .(grp = "all", ret = sum(n1), n_wage = sum(n_wage), wage = sum(wage), tinc = sum(tinc)), by = .(st, y)],
        a[stub >= 9L, .(grp = "top2", ret = sum(n1), n_wage = sum(n_wage), wage = sum(wage), tinc = sum(tinc)), by = .(st, y)]) }
h <- rbindlist(lapply(Y0:YMAX, rd))
r <- dcast(fread(file.path(OUT, "c19_net_rate_change_rates.csv"))[ty %in% 2017:2018], st ~ ty, value.var = "r_net")[, .(st, dN = log((100 - `2018`) / (100 - `2017`)))]
w16 <- h[grp == "all" & y == 2016L, .(st, w = ret)]
GP <- list(all = list(sfx = "", lab = "all AGI classes", ttl = ""), top2 = list(sfx = "_top2", lab = "AGI of $500,000 or more", ttl = ", AGI $500k or more"))
for (yend in c(Y1, YMAX)) for (gp in names(GP)) { sfx <- paste0(GP[[gp]]$sfx, if (yend > Y1) sprintf("_%d", yend) else "")
e <- merge(merge(h[grp == gp & y <= yend], r, by = "st"), w16, by = "st"); stopifnot(e[, .N] == 50L * (yend - Y0 + 1L), !anyNA(e), e[, all(n_wage > 0 & ret > n_wage & wage > 0 & tinc > wage)])
e[, `:=`(l_nw = log(n_wage), l_nn = log(ret - n_wage), l_w = log(wage), l_o = log(tinc - wage), post = as.integer(y >= 2018L), one = 1)]
fwrite(e[, .(st, y, returns = ret, returns_with_wages = n_wage, wage_income = wage, total_income = tinc, dN)], file.path(OUT, sprintf("c31_state_wage_panel%s.csv", sfx)))

OC <- c(`(a) Log returns with wages` = "l_nw", `(b) Log returns without wages` = "l_nn", `(c) Log wage income` = "l_w", `(d) Log non-wage income` = "l_o")
SM <- list(`all 50 states` = e, `without FL and TX` = e[!st %in% c("FL", "TX")])
es <- list(); pl <- list()
for (sm in names(SM)) for (oc in names(OC)) for (wn in c("w", "one")) {
  wl <- fifelse(wn == "one", "unweighted", "weighted by 2016 returns"); wf <- as.formula(paste0("~", wn))
  m <- feols(as.formula(sprintf("%s ~ i(y, dN, ref = %d) | st + y", OC[[oc]], REF)), SM[[sm]], weights = wf, cluster = ~st, notes = FALSE)
  ct <- as.data.table(coeftable(m), keep.rownames = "t")[, .(y = as.integer(sub("y::(\\d+):.*", "\\1", t)), b = Estimate, se = `Std. Error`)]
  es[[paste(sm, oc, wn)]] <- rbind(ct, data.table(y = REF, b = 0, se = 0))[order(y)][, `:=`(sample = sm, outcome = oc, weight = wl)]
  mp <- feols(as.formula(sprintf("%s ~ dN:post | st + y", OC[[oc]])), SM[[sm]], weights = wf, cluster = ~st, notes = FALSE)
  pl[[paste(sm, oc, wn)]] <- data.table(sample = sm, outcome = oc, weight = wl, b_post = coef(mp)[[1]], se_post = se(mp)[[1]], n_obs = nobs(mp)) }
es <- rbindlist(es); pl <- rbindlist(pl); setcolorder(es, c("sample", "outcome", "weight", "y"))
fwrite(es, file.path(OUT, sprintf("c31_state_stock_by_wage_income%s.csv", sfx)))
sink(file.path(OUT, sprintf("c31_state_stock_by_wage_income%s.txt", sfx)))
cat(sprintf("Returns and income by state (%s), split by wage / non-wage, on state + year fixed effects and year x dN (log change of the net-of-tax rate, TY2017 -> TY2018);\nreference year %d, TY%d-%d, SE clustered by state. b (se): elasticity with respect to the net-of-tax rate.\n", GP[[gp]]$lab, REF, Y0, yend))
cat(sprintf("TY2016, 50 states: %.1f%% of returns report wages; wages are %.1f%% of total income.\n\n", e[y == 2016, 100 * sum(n_wage) / sum(ret)], e[y == 2016, 100 * sum(wage) / sum(tinc)]))
print(dcast(es[, .(outcome, weight, sample, y, v = sprintf("%.2f (%.2f)", b, se))], outcome + weight + sample ~ y, value.var = "v"))
cat("\nPooled: coefficient on dN x (year >= 2018)\n"); print(dcast(pl[, .(outcome, weight, sample, v = sprintf("%.2f (%.2f)", b_post, se_post))], outcome + weight ~ sample, value.var = "v"))
sink(); cat(readLines(file.path(OUT, sprintf("c31_state_stock_by_wage_income%s.txt", sfx))), sep = "\n")

pd <- position_dodge(width = 0.25)
g <- copy(es)[, `:=`(weight = factor(weight, levels = c("weighted by 2016 returns", "unweighted"), labels = c("Weighted by 2016 returns", "Unweighted")),
                     outcome = factor(outcome, levels = names(OC), labels = c("(a) Log returns\nwith wages", "(b) Log returns\nwithout wages", "(c) Log wage income", "(d) Log non-wage\nincome")),
                     sample = factor(sample, levels = names(SM), labels = c("All 50 states", "Without Florida and Texas (48 states)")))]
p <- ggplot(g, aes(y, b, colour = weight)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey50") +
  geom_errorbar(aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se), width = 0, linewidth = 0.5, position = pd) + geom_line(linewidth = 0.6, position = pd) + geom_point(size = 1.7, position = pd) +
  facet_grid(outcome ~ sample, scales = "free_y", switch = "y") + scale_x_continuous(breaks = if (yend > Y1) seq(Y0, yend, 2L) else Y0:yend) +
  scale_colour_manual(values = c(`Weighted by 2016 returns` = "#ef8a62", Unweighted = "#2166ac"), name = NULL) +
  labs(x = "Tax year", y = NULL, title = paste0("Wage and non-wage returns and income", GP[[gp]]$ttl, ", and the 2017–18 change in the net-of-tax rate, 2016 = 0"),
       subtitle = "Outcome on state and year fixed effects and year × the state's log change in the net-of-tax rate (1 − effective state income tax rate after the federal deduction,\nTY2017 to TY2018); elasticity with respect to the net-of-tax rate, relative to 2016. Non-wage income = total income − wages.\nBars: 95% CI, clustered by state. Dashed line: SALT cap (TY2018 on).") +
  theme_ptax(9) + theme(plot.subtitle = element_text(size = 7), legend.position = "bottom", strip.placement = "outside", panel.spacing = unit(0.9, "lines"))
ggsave(file.path(FIG, sprintf("c31_state_stock_by_wage_income%s.png", sfx)), p, width = 9.6, height = 10.2, dpi = 200) }
