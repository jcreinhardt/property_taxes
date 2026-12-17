# Itemized state and local income taxes as the outcome (user, 2026-12-16: "a bad specification obviously" -- places with high state
# income taxes itemized more and probably lost more itemizers, so they mechanically show larger losses):
#   log y_ct = sum_{k != 2016} beta_k 1[t = k] x dN18_c [+ sum_k 1[t = k] x (2016 log mean AGI per return_c, 2017 age shares_c)' g_k] + county FE + FE_t,
#   y = A18425 (state and local income taxes deducted on Schedule A, $1,000) or N18425 (returns deducting them), county totals;
#   zero values missing in logs (counties in states without an income tax; more small counties from TY2018).
#   dN18 = log((100 - tau18) / (100 - tau17)) (build/soi/22); FE_t = year or state x year; controls none or 58's 2016 log mean AGI per
#   return and 2017 age shares x year. Sample as 58: without Florida and Texas. TY2011-2022, ref 2016, weights = the county's 2016
#   total returns, SE clustered by state; pooled dN18 x (year >= 2018); pre-period Wald test (2011-15, 2017).
# Mechanical part netted out (user, 2026-12-16): 65's simulated log change from TY2017 to TY2018 law with 2017 behaviour (m_sit for the
#   amount, m_nsit for returns deducting; ACS heads -> PUMA -> county), on counties with both: raw outcome; outcome minus m x (year >= 2018)
#   ("net of mechanical", coefficient 1 imposed); raw outcome with m x year as a control (coefficients free).
# Inputs: data/built/soi/county_taxsim_rates.csv, county_agi_excel.csv.gz, data/built/geo/county_demographics_2017.csv, data/built/acs_itemizer/county_mech_sit.csv (65).
# Outputs: output/designs/acs_itemizer/64_county_es_sit_deducted.{txt,csv}, figures/64_es_sit_deducted.{pdf,png};
#   64_county_es_sit_mech.{txt,csv}, figures/64_es_sit_mech_{amount,returns}.{pdf,png}.
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
REF <- 2016L; DROP <- c("FL", "TX")
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures")
qpdf <- function(filename, ...) grDevices::quartz(type = "pdf", file = filename, ...)

S <- fread(file.path(DATA, "built/soi/county_taxsim_rates.csv"))
E <- dcast(S[year %in% 2017:2018], statefips + countyfips + state ~ year, value.var = "tau")[!is.na(`2017`) & !is.na(`2018`),
       .(statefips, countyfips, state, dN18 = log((100 - `2018`) / (100 - `2017`)))]
X <- fread(file.path(DATA, "built/soi/county_agi_excel.csv.gz"), select = c("year", "statefips", "countyfips", "agi_stub", "N1", "N18425", "A18425", "A00100"))[countyfips != 0 & agi_stub == 0]
I16 <- X[year == 2016 & N1 > 0 & A00100 > 0, .(statefips, countyfips, l_mean16 = log(1e3 * A00100 / N1))]
W <- X[year == 2016, .(statefips, countyfips, w16 = N1)]
AGE <- c("a20_24", "a25_34", "a35_44", "a45_54", "a55_64", "a65_74", "a75p")
G <- fread(file.path(DATA, "built/geo/county_demographics_2017.csv"), select = c("statefips", "countyfips", AGE))
lg <- function(x) fifelse(!is.na(x) & x > 0, log(pmax(x, 1e-9)), NA_real_)
D <- Reduce(function(a, b) merge(a, b, by = c("statefips", "countyfips")), list(X[, .(year, statefips, countyfips, N1, N18425, A18425)], E, W, I16, G))[!state %in% DROP]
D[, `:=`(county = statefips * 1000L + countyfips, post = as.integer(year >= 2018L), l_sit = lg(A18425), l_nsit = lg(N18425))]

OC <- c(l_sit = "State and local income taxes deducted ($)", l_nsit = "Returns deducting state and local income taxes")
FE <- c(cy = "county + year", csy = "county + state^year"); FEL <- c(cy = "County and year FE", csy = "County and state × year FE")
CT <- c(none = "No controls", incage = "+ income and age × year")
ctl <- function(c) if (c == "incage") paste0(sprintf(" + i(year, l_mean16, ref = %d)", REF), paste(sprintf(" + i(year, %s, ref = %d)", AGE, REF), collapse = "")) else ""
ES <- list(); PL <- list()
for (v in names(OC)) for (fe in names(FE)) for (c in names(CT)) { d <- D[!is.na(get(v))]
  m <- feols(as.formula(sprintf("%s ~ i(year, dN18, ref = %d)%s | %s", v, REF, ctl(c), FE[[fe]])), d, weights = ~w16, cluster = ~state, notes = FALSE)
  ct <- as.data.table(coeftable(m), keep.rownames = "t")[grepl(":dN18$", t), .(year = as.integer(sub("year::(\\d+):.*", "\\1", t)), b = Estimate, se = `Std. Error`)]
  ES[[paste(v, fe, c)]] <- rbind(ct, data.table(year = REF, b = 0, se = 0))[order(year)][, `:=`(outcome = v, fe = fe, ctrl = c)]
  pre <- tryCatch(wald(m, keep = "year::(201[1-5]|2017):dN18", print = FALSE), error = function(e) NULL)
  mp <- feols(as.formula(sprintf("%s ~ dN18:post%s | %s", v, ctl(c), FE[[fe]])), d, weights = ~w16, cluster = ~state, notes = FALSE)
  PL[[paste(v, fe, c)]] <- data.table(outcome = v, fe = fe, ctrl = c, b = coef(mp)[["dN18:post"]], se = se(mp)[["dN18:post"]], counties = uniqueN(d$county),
                                      county_years = nrow(d), pre_p = if (is.list(pre)) pre$p else NA_real_) }
ES <- rbindlist(ES)[, `:=`(lo = b - 1.96 * se, hi = b + 1.96 * se)]; PL <- rbindlist(PL)
fwrite(rbind(PL[, .(type = "pooled", outcome = OC[outcome], fe = FE[fe], controls = CT[ctrl], year = NA_integer_, b, se, counties, county_years, pre_p)],
             ES[, .(type = "event study", outcome = OC[outcome], fe = FE[fe], controls = CT[ctrl], year, b, se, counties = NA_integer_, county_years = NA_integer_, pre_p = NA_real_)]),
       file.path(OUT, "64_county_es_sit_deducted.csv"))

st <- function(b, se) sprintf("%+.1f (%.1f)%s", b, se, fifelse(abs(b / se) > 2.576, "***", fifelse(abs(b / se) > 1.96, "**", fifelse(abs(b / se) > 1.645, "*", ""))))
sink(file.path(OUT, "64_county_es_sit_deducted.txt"), split = TRUE)
cat(sprintf("Itemized state and local income taxes (A18425) and returns deducting them (N18425), county event studies on dN18 x year; TY2011-2022, ref %d, without %s, 2016-return weights, SE by state\n", REF, paste(DROP, collapse = " and ")))
cat("\nSample totals by year (zero values are missing in logs):\n")
print(D[, .(deducted_bn = round(sum(A18425) / 1e6, 1), pct_returns_deducting = round(100 * sum(N18425) / sum(N1), 1), counties_zero = sum(A18425 == 0)), by = year], row.names = FALSE)
cat("\nPooled: coefficient on dN18 x (year >= 2018) (elasticity w.r.t. the net-of-tax rate); p = pre-period Wald test (2011-15, 2017)\n")
print(dcast(PL[, .(outcome = factor(OC[outcome], OC), counties, col = factor(paste(FEL[fe], "|", CT[ctrl]), c(outer(FEL, CT, paste, sep = " | "))), v = sprintf("%s p%.2f", st(b, se), pre_p))][, counties := max(counties), by = outcome],
            outcome + counties ~ col, value.var = "v"), row.names = FALSE)
for (c in names(CT)) for (f in names(FE)) { cat(sprintf("\nEvent study, %s, %s\n", FEL[[f]], CT[[c]]))
  print(dcast(ES[ctrl == c & fe == f & year != REF, .(outcome = factor(OC[outcome], OC), year, v = sprintf("%+.1f (%.1f)", b, se))], outcome ~ year, value.var = "v"), row.names = FALSE) }
sink()

pd <- position_dodge(width = 0.4)
g <- ES[, `:=`(oc = factor(OC[outcome], OC), fel = factor(FEL[fe], FEL), ctl = factor(CT[ctrl], CT))]
p <- ggplot(g, aes(year, b, colour = oc)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey50") +
  geom_errorbar(aes(ymin = lo, ymax = hi), width = 0, linewidth = 0.45, position = pd) + geom_line(linewidth = 0.55, position = pd) + geom_point(size = 1.3, position = pd) +
  facet_grid(ctl ~ fel) + scale_x_continuous(breaks = seq(2012, 2022, 2L)) + scale_colour_manual(values = setNames(c("#b2182b", "#2166ac"), OC), name = NULL) +
  labs(x = "Tax year", y = "Elasticity w.r.t. the net-of-tax rate", title = "Itemized state and local income taxes, on the 2017–18 change in the county's net-of-tax rate",
       subtitle = paste0("Log amount deducted (A18425) and log returns deducting (N18425), county totals, on county fixed effects, year or state × year fixed effects and year × the county's log change\n",
                         "in the net-of-tax rate (post-itemisation state income tax rate, TY2017 to TY2018); bottom row adds year × the county's 2016 log mean AGI per return and 2017 age shares.\n",
                         "2016 = 0. Zero values missing. Without Florida and Texas. Weighted by 2016 returns. Bars: 95% CI, clustered by state. Dashed line: SALT cap.")) +
  theme_ptax(9) + theme(plot.subtitle = element_text(size = 7), legend.position = "bottom")
ggsave(file.path(FIG, "64_es_sit_deducted.pdf"), p, width = 9.6, height = 6.4, bg = "white", device = qpdf)
ggsave(file.path(FIG, "64_es_sit_deducted.png"), p, width = 9.6, height = 6.4, dpi = 200, bg = "white")

## ---- mechanical part netted out (65) ------------------------------------------------------------------------------------------
M <- fread(file.path(DATA, "built/acs_itemizer/county_mech_sit.csv"))[, .(statefips, countyfips, m_sit, m_nsit)]
DM <- merge(D, M, by = c("statefips", "countyfips"))[!is.na(m_sit) & !is.na(m_nsit)]
DM[, `:=`(l_sit_net = l_sit - m_sit * post, l_nsit_net = l_nsit - m_nsit * post)]
VS <- list(l_sit = list(raw = c("l_sit", NA), net = c("l_sit_net", NA), ctrl = c("l_sit", "m_sit")), l_nsit = list(raw = c("l_nsit", NA), net = c("l_nsit_net", NA), ctrl = c("l_nsit", "m_nsit")))
VL <- c(raw = "Raw", net = "Net of the simulated mechanical change", ctrl = "Simulated mechanical change × year as a control")
ES2 <- list(); PL2 <- list()
for (o in names(VS)) for (ver in names(VL)) for (fe in names(FE)) for (c in names(CT)) { y <- VS[[o]][[ver]][1]; mv <- VS[[o]][[ver]][2]; d <- DM[!is.na(get(y))]
  rhs <- paste0(ctl(c), if (!is.na(mv)) sprintf(" + i(year, %s, ref = %d)", mv, REF) else "")
  m <- feols(as.formula(sprintf("%s ~ i(year, dN18, ref = %d)%s | %s", y, REF, rhs, FE[[fe]])), d, weights = ~w16, cluster = ~state, notes = FALSE)
  ct <- as.data.table(coeftable(m), keep.rownames = "t")[grepl(":dN18$", t), .(year = as.integer(sub("year::(\\d+):.*", "\\1", t)), b = Estimate, se = `Std. Error`)]
  ES2[[paste(o, ver, fe, c)]] <- rbind(ct, data.table(year = REF, b = 0, se = 0))[order(year)][, `:=`(outcome = o, version = ver, fe = fe, ctrl = c)]
  pre <- tryCatch(wald(m, keep = "year::(201[1-5]|2017):dN18", print = FALSE), error = function(e) NULL)
  mp <- feols(as.formula(sprintf("%s ~ dN18:post%s | %s", y, rhs, FE[[fe]])), d, weights = ~w16, cluster = ~state, notes = FALSE)
  PL2[[paste(o, ver, fe, c)]] <- data.table(outcome = o, version = ver, fe = fe, ctrl = c, b = coef(mp)[["dN18:post"]], se = se(mp)[["dN18:post"]], counties = uniqueN(d$county), pre_p = if (is.list(pre)) pre$p else NA_real_) }
ES2 <- rbindlist(ES2)[, `:=`(lo = b - 1.96 * se, hi = b + 1.96 * se)]; PL2 <- rbindlist(PL2)
fwrite(rbind(PL2[, .(type = "pooled", outcome = OC[outcome], version = VL[version], fe = FE[fe], controls = CT[ctrl], year = NA_integer_, b, se, counties, pre_p)],
             ES2[, .(type = "event study", outcome = OC[outcome], version = VL[version], fe = FE[fe], controls = CT[ctrl], year, b, se, counties = NA_integer_, pre_p = NA_real_)]),
       file.path(OUT, "64_county_es_sit_mech.csv"))
sink(file.path(OUT, "64_county_es_sit_mech.txt"), split = TRUE)
cat(sprintf("64 with 65's simulated mechanical change netted out; counties with both m_sit and m_nsit: %d of %d; corr(m_sit, dN18) in the sample %.3f\n",
            uniqueN(DM$county), uniqueN(D$county), DM[year == 2016, cov.wt(cbind(m_sit, dN18), w16, cor = TRUE)$cor[1, 2]]))
cat("Pooled: coefficient on dN18 x (year >= 2018); p = pre-period Wald test (2011-15, 2017)\n")
for (o in names(VS)) { cat(sprintf("\n-- %s\n", OC[[o]]))
  print(dcast(PL2[outcome == o, .(version = factor(VL[version], VL), col = factor(paste(FEL[fe], "|", CT[ctrl]), c(outer(FEL, CT, paste, sep = " | "))), v = sprintf("%s p%.2f", st(b, se), pre_p))],
              version ~ col, value.var = "v"), row.names = FALSE) }
sink()
COLV <- setNames(c("grey45", "#e08214", "#542788"), VL)
for (o in names(VS)) { g <- ES2[outcome == o][, `:=`(vr = factor(VL[version], VL), fel = factor(FEL[fe], FEL), ctl = factor(CT[ctrl], CT))]
  p <- ggplot(g, aes(year, b, colour = vr)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey50") +
    geom_errorbar(aes(ymin = lo, ymax = hi), width = 0, linewidth = 0.45, position = position_dodge(width = 0.5)) + geom_line(linewidth = 0.55, position = position_dodge(width = 0.5)) +
    geom_point(size = 1.3, position = position_dodge(width = 0.5)) + facet_grid(ctl ~ fel) + scale_x_continuous(breaks = seq(2012, 2022, 2L)) + scale_colour_manual(values = COLV, name = NULL) +
    labs(x = "Tax year", y = "Elasticity w.r.t. the net-of-tax rate", title = sprintf("%s, with the mechanical 2018 drop netted out", OC[[o]]),
         subtitle = paste0("Log ", if (o == "l_sit") "amount deducted (A18425)" else "returns deducting (N18425)", " on county fixed effects, year or state × year fixed effects and year × the county's log change in the net-of-tax rate\n",
                           "(TY2017 to TY2018); bottom row adds year × 2016 log mean AGI per return and 2017 age shares. Mechanical change: 2017 ACS household heads under 2018 law (higher standard\n",
                           "deduction, $10k SALT cap, $750k mortgage cap), PUMA -> county; orange subtracts it from 2018 on, purple controls for it × year. 2016 = 0. Without Florida and Texas.\n",
                           "Weighted by 2016 returns. Bars: 95% CI, clustered by state. Dashed line: SALT cap.")) +
    theme_ptax(9) + theme(plot.subtitle = element_text(size = 6.5), legend.position = "bottom")
  fn <- sprintf("64_es_sit_mech_%s", if (o == "l_sit") "amount" else "returns")
  ggsave(file.path(FIG, paste0(fn, ".pdf")), p, width = 9.6, height = 6.6, bg = "white", device = qpdf)
  ggsave(file.path(FIG, paste0(fn, ".png")), p, width = 9.6, height = 6.6, dpi = 200, bg = "white") }
