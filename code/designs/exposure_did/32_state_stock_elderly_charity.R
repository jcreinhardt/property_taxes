# Elderly returns and charitable contributions by state on the state's change in the net-of-tax rate (user request 2026-12-09;
# follows scripts 30-31, same model).
# Outcomes (SOI Historic Table 2, raw state files), each for all AGI classes and for the top two classes together (AGI of $500,000 or more):
#   log elderly returns (ELDERLY: returns whose primary taxpayer is 60 or older; in the files from TY2015 on);
#   log charitable contributions (A19700: Schedule A amount, so itemisers only, nominal dollars; TY2012 on). The higher standard deduction
#     from TY2018 cut the number of itemisers by about 60%, less so at high incomes, so the all-class series breaks in 2018 in a way that
#     differs by state; the $500k+ series is less affected. Contributions of non-itemisers (A02910, TY2020-21 only) are not included.
# Model: outcome = state + year effects + sum over years of beta_t x dN_s, beta_2016 = 0, dN_s = log((100 - r_net(s, 2018)) / (100 - r_net(s, 2017)))
#   (script 19); beta_t = elasticity with respect to the net-of-tax rate, relative to 2016. Also the pooled coefficient on dN x (year >= 2018).
# Samples: all 50 states; without Florida and Texas. Tax years 2012-22 (elderly returns 2015-22). Weighted by the state's TY2016 returns
# (all classes) and unweighted. SE clustered by state.
# Inputs: data/SOI/state_returns/{12in54cmcsv.csv, 13in54cmcsv.xlsx, 14-17in54cmcsv.csv, 18in55cmagi.csv, 19-22in55cmcsv.csv};
#   output/designs/exposure_did/c19_net_rate_change_rates.csv (script 19).
# Outputs: output/designs/exposure_did/c32_state_stock_elderly_charity.{csv,txt}, c32_state_elderly_charity_panel.csv,
#   figures/c32_state_stock_elderly_charity.png.
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/exposure_did"); FIG <- out_dir("designs/exposure_did/figures")
Y0 <- 2012L; Y1 <- 2022L; REF <- 2016L
num <- function(x) as.numeric(gsub("[, ]", "", x))
rd <- function(y) {
  f <- file.path(DATA, "SOI/state_returns", fcase(y == 2013L, "13in54cmcsv.xlsx", y == 2018L, "18in55cmagi.csv", y >= 2019L, sprintf("%02din55cmcsv.csv", y - 2000L), default = sprintf("%02din54cmcsv.csv", y - 2000L)))
  a <- if (grepl("xlsx$", f)) as.data.table(readxl::read_excel(f, sheet = 1, col_types = "text")) else fread(f, colClasses = "character")
  setnames(a, toupper(names(a))); if (!"ELDERLY" %in% names(a)) a[, ELDERLY := NA_character_]
  a <- a[, .(y = y, st = trimws(STATE), stub = as.integer(num(AGI_STUB)), n1 = num(N1), eld = num(ELDERLY), n_char = num(N19700), char = num(A19700), n_item = num(N04470))][!is.na(stub) & stub != 0L]
  stopifnot(a[, .N, by = st][, all(N == 10L)])
  rbind(a[, .(grp = "all", ret = sum(n1), eld = sum(eld), n_char = sum(n_char), char = sum(char), n_item = sum(n_item)), by = .(st, y)],
        a[stub >= 9L, .(grp = "top2", ret = sum(n1), eld = sum(eld), n_char = sum(n_char), char = sum(char), n_item = sum(n_item)), by = .(st, y)]) }
h <- rbindlist(lapply(Y0:Y1, rd))
r <- dcast(fread(file.path(OUT, "c19_net_rate_change_rates.csv"))[ty %in% 2017:2018], st ~ ty, value.var = "r_net")[, .(st, dN = log((100 - `2018`) / (100 - `2017`)))]
e <- merge(merge(h, r, by = "st"), h[grp == "all" & y == 2016L, .(st, w = ret)], by = "st")
stopifnot(e[, .N] == 2L * 50L * (Y1 - Y0 + 1L), !anyNA(e[, .(ret, char, dN, w)]), e[, all(char > 0)], e[y >= 2015L, all(eld > 0)], e[y < 2015L, all(is.na(eld))])
e[, `:=`(l_eld = log(eld), l_char = log(char), post = as.integer(y >= 2018L), one = 1)]
fwrite(e[, .(st, y, class = grp, returns = ret, elderly_returns = eld, returns_with_contributions = n_char, contributions = char, itemisers = n_item, dN)], file.path(OUT, "c32_state_elderly_charity_panel.csv"))

OC <- list(`(a) Log elderly returns, all` = c(v = "l_eld", g = "all"), `(b) Log elderly returns, AGI $500k or more` = c(v = "l_eld", g = "top2"),
           `(c) Log charitable contributions, all` = c(v = "l_char", g = "all"), `(d) Log charitable contributions, AGI $500k or more` = c(v = "l_char", g = "top2"))
SM <- c(`all 50 states` = TRUE, `without FL and TX` = FALSE)
es <- list(); pl <- list()
for (sm in names(SM)) for (oc in names(OC)) for (wn in c("w", "one")) {
  wl <- fifelse(wn == "one", "unweighted", "weighted by 2016 returns"); wf <- as.formula(paste0("~", wn)); v <- OC[[oc]][["v"]]
  d <- e[grp == OC[[oc]][["g"]] & !is.na(get(v)) & (SM[[sm]] | !st %in% c("FL", "TX"))]
  m <- feols(as.formula(sprintf("%s ~ i(y, dN, ref = %d) | st + y", v, REF)), d, weights = wf, cluster = ~st, notes = FALSE)
  ct <- as.data.table(coeftable(m), keep.rownames = "t")[, .(y = as.integer(sub("y::(\\d+):.*", "\\1", t)), b = Estimate, se = `Std. Error`)]
  es[[paste(sm, oc, wn)]] <- rbind(ct, data.table(y = REF, b = 0, se = 0))[order(y)][, `:=`(sample = sm, outcome = oc, weight = wl)]
  mp <- feols(as.formula(sprintf("%s ~ dN:post | st + y", v)), d, weights = wf, cluster = ~st, notes = FALSE)
  pl[[paste(sm, oc, wn)]] <- data.table(sample = sm, outcome = oc, weight = wl, b_post = coef(mp)[[1]], se_post = se(mp)[[1]], first_year = d[, min(y)], n_obs = nobs(mp)) }
es <- rbindlist(es); pl <- rbindlist(pl); setcolorder(es, c("sample", "outcome", "weight", "y"))
fwrite(es, file.path(OUT, "c32_state_stock_elderly_charity.csv"))
it <- e[y %in% c(2017L, 2018L), .(item = 100 * sum(n_item) / sum(ret), char = sum(char) / 1e6), keyby = .(grp, y)]
sink(file.path(OUT, "c32_state_stock_elderly_charity.txt"))
cat(sprintf("Elderly returns (primary taxpayer 60 or older, TY2015 on) and itemised charitable contributions by state on state + year fixed effects and year x dN\n(log change of the net-of-tax rate, TY2017 -> TY2018); reference year %d, TY%d-%d, SE clustered by state. b (se): elasticity with respect to the net-of-tax rate.\n", REF, Y0, Y1))
cat(sprintf("TY2016, 50 states: elderly returns are %.1f%% of all returns and %.1f%% of returns with AGI of $500k or more.\n", e[grp == "all" & y == 2016, 100 * sum(eld) / sum(ret)], e[grp == "top2" & y == 2016, 100 * sum(eld) / sum(ret)]))
cat(sprintf("Itemisers, 50 states: all classes %.1f%% of returns in 2017, %.1f%% in 2018 (contributions $%.0fbn -> $%.0fbn); AGI $500k or more %.1f%% -> %.1f%% ($%.0fbn -> $%.0fbn).\n\n",
            it[grp == "all" & y == 2017, item], it[grp == "all" & y == 2018, item], it[grp == "all" & y == 2017, char], it[grp == "all" & y == 2018, char],
            it[grp == "top2" & y == 2017, item], it[grp == "top2" & y == 2018, item], it[grp == "top2" & y == 2017, char], it[grp == "top2" & y == 2018, char]))
print(dcast(es[, .(outcome, weight, sample, y, v = sprintf("%.1f (%.1f)", b, se))], outcome + weight + sample ~ y, value.var = "v"))
cat("\nPooled: coefficient on dN x (year >= 2018)\n"); print(dcast(pl[, .(outcome, weight, sample, v = sprintf("%.2f (%.2f)", b_post, se_post))], outcome + weight ~ sample, value.var = "v"))
sink(); cat(readLines(file.path(OUT, "c32_state_stock_elderly_charity.txt")), sep = "\n")

pd <- position_dodge(width = 0.25)
g <- copy(es)[, `:=`(weight = factor(weight, levels = c("weighted by 2016 returns", "unweighted"), labels = c("Weighted by 2016 returns", "Unweighted")),
                     outcome = factor(outcome, levels = names(OC), labels = c("(a) Log elderly\nreturns, all", "(b) Log elderly returns,\nAGI $500k or more", "(c) Log charitable\ncontributions, all", "(d) Log charitable contributions,\nAGI $500k or more")),
                     sample = factor(sample, levels = names(SM), labels = c("All 50 states", "Without Florida and Texas (48 states)")))]
p <- ggplot(g, aes(y, b, colour = weight)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey50") +
  geom_errorbar(aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se), width = 0, linewidth = 0.5, position = pd) + geom_line(linewidth = 0.6, position = pd) + geom_point(size = 1.7, position = pd) +
  facet_grid(outcome ~ sample, scales = "free_y", switch = "y") + scale_x_continuous(breaks = seq(Y0, Y1, 2L), limits = c(Y0 - 0.3, Y1 + 0.3)) +
  scale_colour_manual(values = c(`Weighted by 2016 returns` = "#ef8a62", Unweighted = "#2166ac"), name = NULL) +
  labs(x = "Tax year", y = NULL, title = "Elderly returns and charitable contributions, and the 2017–18 change in the net-of-tax rate, 2016 = 0",
       subtitle = "Outcome on state and year fixed effects and year × the state's log change in the net-of-tax rate (1 − effective state income tax rate after the federal deduction,\nTY2017 to TY2018); elasticity with respect to the net-of-tax rate, relative to 2016. Elderly: primary taxpayer 60 or older (from 2015). Contributions: Schedule A amounts (itemisers).\nBars: 95% CI, clustered by state. Dashed line: SALT cap and higher standard deduction (TY2018 on).") +
  theme_ptax(9) + theme(plot.subtitle = element_text(size = 7), legend.position = "bottom", strip.placement = "outside", panel.spacing = unit(0.9, "lines"))
ggsave(file.path(FIG, "c32_state_stock_elderly_charity.png"), p, width = 9.6, height = 10.2, dpi = 200)
