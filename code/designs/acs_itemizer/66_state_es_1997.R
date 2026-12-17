# State event studies on the 2017-18 change in the net-of-tax rate, extended back to TY1997 with SOI Historic Table 2 (user, 2026-12-17:
# "Extend the state-level series back to 1997. Ignore county-level files."):
#   y_st = sum_{k != 2016} beta_k 1[t = k] x dN18_s [+ sum_k 1[t = k] x (2017 age shares_s)' g_k] + state FE + year FE,
#   (no income x year control at the state level, user 2026-12-17: "It only makes sense in a county-level context"),
#   dN18 = log((100 - tau18) / (100 - tau17)), tau = post-itemisation state income tax rate (build/soi/17).
# Outcomes, state totals from data/built/soi/ht2_state_bins.csv (build/soi/14; AGI classes summed): log returns, log AGI, log returns and
#   log AGI of the $200k+ classes (classes with lower bound >= $200,000, nominal; every year has that bound), the $200k+ share of returns
#   (pp; coefficient x 0.01 = pp per 1% change in the net-of-tax rate, as 47), log state and local income taxes deducted (A18425) and log
#   returns deducting them (N18425). The two tax outcomes also net of 65's simulated mechanical TY2017 -> TY2018 change (state sums of the
#   county D17, D18, N17, N18; states with a simulated 2017 deduction only), in 64's three versions: raw, outcome - m x (year >= 2018), and
#   raw with m x year as a control.
# Treatment, weights and controls from the dashboard's state panel (data/built/dashboard/units_state.rds, code/dashboard/00_build_panels.R):
#   dN18, w16 = 2016 returns from the county files' state block, 2017 age shares (population-weighted county shares).
#   Without Florida and Texas; DC included (as the dashboard). TY1997-2022, ref 2016, weighted by 2016 returns, SE clustered by state.
#   Pooled: dN18 x (year >= 2018), over TY1997-2022 and over the county work's TY2011-2022; pre-period Wald test (all pre years but 2016).
# Inputs: data/built/soi/ht2_state_bins.csv, data/built/dashboard/units_state.rds, data/built/acs_itemizer/county_mech_sit.csv (65).
# Outputs: output/designs/acs_itemizer/66_state_es_1997.{txt,csv}; figures/66_state_es_1997_main.{pdf,png} (all outcomes, raw),
#   figures/66_state_es_1997_sit_mech.{pdf,png} (tax outcomes, raw / net of mechanical / mechanical as a control).
# Variant (user, 2026-12-17: "include FL and TX and change the reference point to 2017"): Rscript code/designs/acs_itemizer/66_state_es_1997.R fltx_ref2017
#   keeps Florida and Texas (51 states incl. DC) and uses TY2017 as the reference year (pre-period test 1997-2016); same outputs with the
#   suffix _fltx_ref2017. The mechanical versions exclude FL and TX either way (no simulated 2017 deduction).
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
REF <- 2016L; DROP <- c("FL", "TX"); Y0 <- 1997L; Y1 <- 2022L; SUF <- ""
if (identical(commandArgs(trailingOnly = TRUE)[1], "fltx_ref2017")) { REF <- 2017L; DROP <- character(0); SUF <- "_fltx_ref2017" }
SMP <- if (length(DROP)) "Without Florida and Texas" else "All states, Florida and Texas included"
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures")
qpdf <- function(filename, ...) grDevices::quartz(type = "pdf", file = filename, ...)
AGE <- c("a20_24", "a25_34", "a35_44", "a45_54", "a55_64", "a65_74", "a75p")
lg <- function(x) fifelse(!is.na(x) & x > 0, log(pmax(x, 1e-9)), NA_real_)

U <- as.data.table(readRDS(file.path(DATA, "built/dashboard/units_state.rds")))[!state %in% DROP]
H <- fread(file.path(DATA, "built/soi/ht2_state_bins.csv"))[year %between% c(Y0, Y1) & area %in% U$state]
H <- H[, .(returns = sum(returns), agi = sum(agi), ret_top = sum(returns[lo >= 2e5]), agi_top = sum(agi[lo >= 2e5]), sit = sum(sit), sit_n = sum(sit_n)), by = .(year, state = area)]
stopifnot(H[, .N, by = state][, all(N == Y1 - Y0 + 1L)], uniqueN(H$state) == nrow(U))
M <- fread(file.path(DATA, "built/acs_itemizer/county_mech_sit.csv"))[, .(m_sit = log(sum(D18) / sum(D17)), m_nsit = log(sum(N18) / sum(N17))), by = statefips]
D <- merge(merge(H, U[, c("state", "statefips", "dN18", "w16", AGE), with = FALSE], by = "state"), M, by = "statefips", all.x = TRUE)
D[, `:=`(post = as.integer(year >= 2018L), l_ret = lg(returns), l_agi = lg(agi), l_top = lg(ret_top), l_agi_top = lg(agi_top),
         top_share = 100 * ret_top / returns, l_sit = lg(sit), l_nsit = lg(sit_n))]
D[!is.finite(m_sit) | !is.finite(m_nsit), `:=`(m_sit = NA_real_, m_nsit = NA_real_)]
D[, `:=`(l_sit_net = l_sit - m_sit * post, l_nsit_net = l_nsit - m_nsit * post)]

OC <- c(l_ret = "Log returns", l_agi = "Log AGI", l_top = "Log returns with AGI $200k+", l_agi_top = "Log AGI of returns with AGI $200k+",
        top_share = "$200k+ share of returns (pp)", l_sit = "Log state and local income taxes deducted", l_nsit = "Log returns deducting state and local income taxes")
CT <- c(none = "No controls", age = "+ age shares × year")
WN <- c(w97 = "TY1997-2022", w11 = "TY2011-2022")
ctl <- function(c) if (c == "age") paste(sprintf(" + i(year, %s, ref = %d)", AGE, REF), collapse = "") else ""
est <- function(y, rhs, d, y0) { d <- d[year >= y0 & !is.na(get(y))]; sc <- if (y == "top_share") 0.01 else 1
  m <- feols(as.formula(sprintf("%s ~ i(year, dN18, ref = %d)%s | state + year", y, REF, rhs)), d, weights = ~w16, cluster = ~state, notes = FALSE)
  ct <- as.data.table(coeftable(m), keep.rownames = "t")[grepl(":dN18$", t), .(year = as.integer(sub("year::(\\d+):.*", "\\1", t)), b = sc * Estimate, se = sc * `Std. Error`)]
  pre <- tryCatch(wald(m, keep = sprintf("year::(%s):dN18", paste(setdiff(y0:2017, REF), collapse = "|")), print = FALSE), error = function(e) NULL)
  mp <- feols(as.formula(sprintf("%s ~ dN18:post%s | state + year", y, rhs)), d, weights = ~w16, cluster = ~state, notes = FALSE)
  list(es = rbind(ct, data.table(year = REF, b = 0, se = 0))[order(year)],
       pl = data.table(b = sc * coef(mp)[["dN18:post"]], se = sc * se(mp)[["dN18:post"]], states = uniqueN(d$state), obs = nrow(d), pre_p = if (is.list(pre)) pre$p else NA_real_)) }

ES <- list(); PL <- list()
for (v in names(OC)) for (c in names(CT)) for (w in names(WN)) { r <- est(v, ctl(c), D, if (w == "w97") Y0 else 2011L)
  PL[[paste(v, c, w)]] <- r$pl[, `:=`(outcome = v, ctrl = c, window = w)]
  if (w == "w97") ES[[paste(v, c)]] <- r$es[, `:=`(outcome = v, ctrl = c)] }
ES <- rbindlist(ES)[, `:=`(lo = b - 1.96 * se, hi = b + 1.96 * se)]; PL <- rbindlist(PL)

# mechanical part netted out (65), on states with a simulated 2017 deduction
DM <- D[!is.na(m_sit)]
VS <- list(l_sit = list(raw = c("l_sit", NA), net = c("l_sit_net", NA), ctrl = c("l_sit", "m_sit")), l_nsit = list(raw = c("l_nsit", NA), net = c("l_nsit_net", NA), ctrl = c("l_nsit", "m_nsit")))
VL <- c(raw = "Raw", net = "Net of the simulated mechanical change", ctrl = "Simulated mechanical change × year as a control")
ES2 <- list(); PL2 <- list()
for (o in names(VS)) for (ver in names(VL)) for (c in names(CT)) for (w in names(WN)) { y <- VS[[o]][[ver]][1]; mv <- VS[[o]][[ver]][2]
  r <- est(y, paste0(ctl(c), if (!is.na(mv)) sprintf(" + i(year, %s, ref = %d)", mv, REF) else ""), DM, if (w == "w97") Y0 else 2011L)
  PL2[[paste(o, ver, c, w)]] <- r$pl[, `:=`(outcome = o, version = ver, ctrl = c, window = w)]
  if (w == "w97") ES2[[paste(o, ver, c)]] <- r$es[, `:=`(outcome = o, version = ver, ctrl = c)] }
ES2 <- rbindlist(ES2)[, `:=`(lo = b - 1.96 * se, hi = b + 1.96 * se)]; PL2 <- rbindlist(PL2)

fwrite(rbind(PL[, .(type = "pooled", outcome = OC[outcome], version = "Raw", sample = "all", controls = CT[ctrl], window = WN[window], year = NA_integer_, b, se, states, obs, pre_p)],
             PL2[, .(type = "pooled", outcome = OC[outcome], version = VL[version], sample = "simulated deduction", controls = CT[ctrl], window = WN[window], year = NA_integer_, b, se, states, obs, pre_p)],
             ES[, .(type = "event study", outcome = OC[outcome], version = "Raw", sample = "all", controls = CT[ctrl], window = WN[["w97"]], year, b, se, states = NA_integer_, obs = NA_integer_, pre_p = NA_real_)],
             ES2[, .(type = "event study", outcome = OC[outcome], version = VL[version], sample = "simulated deduction", controls = CT[ctrl], window = WN[["w97"]], year, b, se, states = NA_integer_, obs = NA_integer_, pre_p = NA_real_)]),
       file.path(OUT, paste0("66_state_es_1997", SUF, ".csv")))

st <- function(b, se) sprintf("%+.2f (%.2f)%s", b, se, fifelse(abs(b / se) > 2.576, "***", fifelse(abs(b / se) > 1.96, "**", fifelse(abs(b / se) > 1.645, "*", ""))))
COLS <- c(outer(WN, CT, paste, sep = " | "))
sink(file.path(OUT, paste0("66_state_es_1997", SUF, ".txt")), split = TRUE); op <- options(width = 260)
cat(sprintf("State event studies on dN18 x year, SOI Historic Table 2, TY%d-%d, ref %d, %s (%d states incl. DC), 2016-return weights, state and year FE, SE by state\n",
            Y0, Y1, REF, tolower(SMP), uniqueN(D$state)))
cat(sprintf("Mechanical versions: %d states with a simulated 2017 deduction (without %s)\n", uniqueN(DM$state), paste(sort(setdiff(unique(D$state), DM$state)), collapse = " ")))
cat("\nSample totals by year:\n")
print(D[, .(returns_m = round(sum(returns) / 1e6, 2), agi_bn = round(sum(agi) / 1e6), pct_200k = round(100 * sum(ret_top) / sum(returns), 2),
            pct_deducting_sit = round(100 * sum(sit_n) / sum(returns), 1), sit_bn = round(sum(sit) / 1e6, 1)), by = year], row.names = FALSE)
cat("\nPooled: coefficient on dN18 x (year >= 2018) (elasticity w.r.t. the net-of-tax rate; $200k+ share: pp per 1%); p = pre-period Wald test\n")
print(dcast(PL[, .(outcome = factor(OC[outcome], OC), col = factor(paste(WN[window], "|", CT[ctrl]), COLS), v = sprintf("%s p%.2f", st(b, se), pre_p))], outcome ~ col, value.var = "v"), row.names = FALSE)
cat("\nTax outcomes with the simulated mechanical change, states with a simulated 2017 deduction\n")
for (o in names(VS)) { cat(sprintf("-- %s\n", OC[[o]]))
  print(dcast(PL2[outcome == o, .(version = factor(VL[version], VL), col = factor(paste(WN[window], "|", CT[ctrl]), COLS), v = sprintf("%s p%.2f", st(b, se), pre_p))], version ~ col, value.var = "v"), row.names = FALSE) }
SH <- c(l_ret = "returns", l_agi = "AGI", l_top = "200k ret", l_agi_top = "200k AGI", top_share = "200k sh", l_sit = "SIT amt", l_nsit = "SIT ret")
for (c in names(CT)) { cat(sprintf("\nEvent study, %s (columns: %s)\n", CT[[c]], paste(sprintf("%s = %s", SH, OC[names(SH)]), collapse = "; ")))
  print(dcast(ES[ctrl == c & year != REF, .(year, o = factor(SH[outcome], SH), v = sprintf("%+.2f (%.2f)", b, se))], year ~ o, value.var = "v"), row.names = FALSE) }
options(op); sink()

XB <- seq(Y0, Y1, 5L); pd <- position_dodge(width = 0.55)
g <- ES[, `:=`(oc = factor(OC[outcome], OC), ctl = factor(CT[ctrl], CT))]
p <- ggplot(g, aes(year, b, colour = ctl)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey50") +
  geom_errorbar(aes(ymin = lo, ymax = hi), width = 0, linewidth = 0.4, position = pd) + geom_line(linewidth = 0.5, position = pd) + geom_point(size = 1.1, position = pd) +
  facet_wrap(~oc, ncol = 2, scales = "free_y") + scale_x_continuous(breaks = XB) + scale_colour_manual(values = setNames(c("grey45", "#2166ac"), CT), name = NULL) +
  labs(x = "Tax year", y = "Elasticity w.r.t. the net-of-tax rate ($200k+ share: pp per 1%)",
       title = "State outcomes TY1997-2022, on the 2017–18 change in the state's net-of-tax rate",
       subtitle = paste0("SOI Historic Table 2, state totals; $200k+ = AGI classes from $200,000 (nominal). State and year fixed effects and year × the state's log change in the net-of-tax rate\n",
                         "(post-itemisation state income tax rate, TY2017 to TY2018); blue adds year × the state's 2017 age shares. ", REF, " = 0.\n",
                         SMP, " (", uniqueN(D$state), " states incl. DC). Weighted by 2016 returns. Bars: 95% CI, clustered by state. Free y-axes. Dashed line: SALT cap.")) +
  theme_ptax(9) + theme(plot.subtitle = element_text(size = 6.8), legend.position = "bottom")
ggsave(file.path(FIG, paste0("66_state_es_1997_main", SUF, ".pdf")), p, width = 9.6, height = 10, bg = "white", device = qpdf)
ggsave(file.path(FIG, paste0("66_state_es_1997_main", SUF, ".png")), p, width = 9.6, height = 10, dpi = 200, bg = "white")

COLV <- setNames(c("grey45", "#e08214", "#542788"), VL)
g <- ES2[, `:=`(oc = factor(OC[outcome], OC[names(VS)]), vr = factor(VL[version], VL), ctl = factor(CT[ctrl], CT))]
p <- ggplot(g, aes(year, b, colour = vr)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey50") +
  geom_errorbar(aes(ymin = lo, ymax = hi), width = 0, linewidth = 0.4, position = position_dodge(width = 0.6)) + geom_line(linewidth = 0.5, position = position_dodge(width = 0.6)) +
  geom_point(size = 1.1, position = position_dodge(width = 0.6)) + facet_grid(ctl ~ oc) + scale_x_continuous(breaks = XB) + scale_colour_manual(values = COLV, name = NULL) +
  labs(x = "Tax year", y = "Elasticity w.r.t. the net-of-tax rate", title = "State and local income taxes deducted TY1997-2022, with the mechanical 2018 drop netted out",
       subtitle = paste0("SOI Historic Table 2, state totals: log amount deducted (A18425) and log returns deducting (N18425), on state and year fixed effects and year × the state's log change\n",
                         "in the net-of-tax rate (TY2017 to TY2018); bottom row adds year × the state's 2017 age shares. Mechanical change: 2017 ACS household heads under\n",
                         "2018 law (script 65), summed by state; orange subtracts it from 2018 on, purple controls for it × year. ", uniqueN(DM$state), " states with a simulated 2017 deduction (without\n",
                         "Florida, Texas and the states without a wage income tax). ", REF, " = 0. Weighted by 2016 returns. Bars: 95% CI, clustered by state. Dashed line: SALT cap.")) +
  theme_ptax(9) + theme(plot.subtitle = element_text(size = 6.5), legend.position = "bottom")
ggsave(file.path(FIG, paste0("66_state_es_1997_sit_mech", SUF, ".pdf")), p, width = 9.6, height = 6.6, bg = "white", device = qpdf)
ggsave(file.path(FIG, paste0("66_state_es_1997_sit_mech", SUF, ".png")), p, width = 9.6, height = 6.6, dpi = 200, bg = "white")
