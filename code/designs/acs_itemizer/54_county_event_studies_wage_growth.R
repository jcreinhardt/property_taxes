# Script 53 (log_ntr, 2017 age shares x year) plus the county's wage growth or log wage in year t as a control (user, 2026-12-10: incomes may
# have grown differently in exposed counties and pushed filers into higher AGI classes; the user knows wage growth at t is a
# potentially endogenous (bad) control and asked for it anyway).
#   log y_ct = sum_{k != 2016} beta_k 1[t = k] x dN18_c + sum_k 1[t = k] x A_c' gamma_k + delta x g_ct + county FE + year FE (or state x year FE),
#   A_c = 2017 county age shares (build/geo/10; 20-24 ... 75+, 0-19 omitted), g_ct = 100 x d log QCEW average annual pay from t-1 to t
#   (build/bls/01; county, all industries and ownerships, by place of work; %), one coefficient delta for all years.
#   Versions on the same county-years (those with g_ct): none (51 / 52), age (53), age + wage growth g_ct, and age + log wage
#   w_ct = log QCEW average annual pay in t (added the same day, user request; one coefficient, county FE make it cumulative growth).
#   Outcomes and design as 53: log returns, log people, log $200k+ returns and people, log returns and people by AGI class;
#   TY2011-2022, ref 2016, without Florida and Texas, weights = the county's 2016 returns, SE clustered by state; pooled dN18 x (year >= 2018).
#   Also: event study of g_ct itself on dN18 x year (county and year / state x year FE, same weights), i.e. how the control moves with the shock.
#   With controls the model has up to 89 coefficients and 49 state clusters: rank-deficient clustered VCOV, fixest's PSD fix is immaterial
#   for the dN18 SEs (FWL check in 53).
# Inputs: data/built/soi/county_taxsim_rates.csv, data/built/soi/county_agi_excel.csv.gz, data/built/geo/county_demographics_2017.csv,
#   data/built/bls/qcew_county_wages.csv.
# Outputs: output/designs/acs_itemizer/54_county_event_studies_wage_growth.{txt,csv}, figures/54_es_wage_growth.{pdf,png}
#   (totals and $200k+, both FE), figures/54_es_wage_growth_agi_class.{pdf,png} (log returns by class, year FE),
#   figures/54_es_wage_growth_agi_class_stateyear.{pdf,png} (state x year FE).
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
REF <- 2016L; DROP <- c("FL", "TX")
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures")
qpdf <- function(filename, ...) grDevices::quartz(type = "pdf", file = filename, ...)

CL <- c("No AGI", "$1–10k", "$10–25k", "$25–50k", "$50–75k", "$75–100k", "$100–200k", "$200k+")
S <- fread(file.path(DATA, "built/soi/county_taxsim_rates.csv"))
E <- dcast(S[year %in% 2017:2018], statefips + countyfips + state ~ year, value.var = "tau")[!is.na(`2017`) & !is.na(`2018`),
       .(statefips, countyfips, state, dN18 = log((100 - `2018`) / (100 - `2017`)))]
G <- fread(file.path(DATA, "built/geo/county_demographics_2017.csv"))
AGE <- c("a20_24", "a25_34", "a35_44", "a45_54", "a55_64", "a65_74", "a75p")
X <- fread(file.path(DATA, "built/soi/county_agi_excel.csv.gz"), select = c("year", "statefips", "countyfips", "agi_stub", "N1", "N2"))[countyfips != 0]
W <- X[year == 2016 & agi_stub == 0, .(statefips, countyfips, w16 = N1)]
X[, cls := fifelse(agi_stub == 0L, 0L, fifelse(year == 2011L, c(1L, NA, 4L, 5L, 6L, 7L, 8L)[pmax(agi_stub, 1L)], agi_stub))]
X <- X[!is.na(cls)]
lg <- function(x) fifelse(!is.na(x) & x > 0, log(pmax(x, 1e-9)), NA_real_)
X[, `:=`(l_ret = lg(N1), l_pers = lg(N2))]
P <- merge(merge(E, W, by = c("statefips", "countyfips")), G, by = c("statefips", "countyfips"), all.x = TRUE)[!state %in% DROP]
nodem <- P[is.na(a20_24)]; P <- P[!is.na(a20_24)]
Q <- fread(file.path(DATA, "built/bls/qcew_county_wages.csv"), select = c("year", "statefips", "countyfips", "avg_annual_pay", "dlog_pay"))[, l_pay := log(avg_annual_pay)]
D <- merge(merge(X, P, by = c("statefips", "countyfips")), Q, by = c("year", "statefips", "countyfips"), all.x = TRUE)
now <- D[cls == 0L & is.na(dlog_pay)]; D <- D[!is.na(dlog_pay)]
D[, `:=`(county = statefips * 1000L + countyfips, post = as.integer(year >= 2018L))]

CTRL <- list(none = character(0), age = AGE, wage = AGE, lwage = AGE)
WV <- c(none = "", age = "", wage = "dlog_pay", lwage = "l_pay")
CTL <- c(none = "No controls (51 / 52)", age = "+ 2017 age shares × year (53)", wage = "+ age shares × year + wage growth at t", lwage = "+ age shares × year + log wage at t")
FE <- c(cy = "county + year", csy = "county + state^year")
FEL <- c(cy = "County and year FE", csy = "County and state × year FE")
fml <- function(y, rhs, fe, ct, wage = "") {
  if (length(ct)) rhs <- paste(rhs, paste(sprintf("i(year, %s, ref = %d)", ct, REF), collapse = " + "), sep = " + ")
  if (nzchar(wage)) rhs <- paste(rhs, "+", wage)
  as.formula(sprintf("%s ~ %s | %s", y, rhs, FE[[fe]])) }
JOBS <- rbind(data.table(cls = 0L, outcome = c("l_ret", "l_pers")), data.table(cls = 8L, outcome = c("l_ret", "l_pers")),
              CJ(cls = 1:8, outcome = c("l_ret", "l_pers")))[, oid := fifelse(cls == 0L, paste0(outcome, "_all"), fifelse(cls == 8L & .I <= 4, paste0(outcome, "_top"), paste0(outcome, "_c", cls)))]
JOBS <- JOBS[!(cls == 8L & grepl("_c8$", oid))]   # class 8 = the $200k+ outcome of 51, run once
ES <- list(); PL <- list()
for (j in seq_len(nrow(JOBS))) for (fe in names(FE)) for (cs in names(CTRL)) { jb <- JOBS[j]; d <- D[cls == jb$cls]
  m <- feols(fml(jb$outcome, sprintf("i(year, dN18, ref = %d)", REF), fe, CTRL[[cs]], WV[[cs]]), d, weights = ~w16, cluster = ~state, notes = FALSE)
  ct <- as.data.table(coeftable(m), keep.rownames = "t")[grepl("dN18", t), .(year = as.integer(sub("year::(\\d+):.*", "\\1", t)), b = Estimate, se = `Std. Error`)]
  ES[[paste(j, fe, cs)]] <- rbind(ct, data.table(year = REF, b = 0, se = 0))[order(year)][, `:=`(oid = jb$oid, cls = jb$cls, outcome = jb$outcome, fe = fe, ctrl = cs)]
  pre <- wald(m, keep = "year::(201[1-5]|2017):dN18", print = FALSE); po <- wald(m, keep = "year::20(1[89]|2[0-2]):dN18", print = FALSE)
  mp <- feols(fml(jb$outcome, "dN18:post", fe, CTRL[[cs]], WV[[cs]]), d, weights = ~w16, cluster = ~state, notes = FALSE)
  PL[[paste(j, fe, cs)]] <- data.table(oid = jb$oid, cls = jb$cls, outcome = jb$outcome, fe = fe, ctrl = cs, b = coef(mp)[["dN18:post"]], se = se(mp)[["dN18:post"]],
                                       n = nobs(m), pre_p = pre$p, post_p = po$p,
                                       g = if (nzchar(WV[[cs]])) coef(mp)[[WV[[cs]]]] else NA_real_, g_se = if (nzchar(WV[[cs]])) se(mp)[[WV[[cs]]]] else NA_real_) }
ES <- rbindlist(ES)[, `:=`(lo = b - 1.96 * se, hi = b + 1.96 * se)]; PL <- rbindlist(PL)
fwrite(rbind(PL[, .(type = "pooled", fe = FE[fe], controls = ctrl, oid, outcome, agi_class = fifelse(cls == 0L, "all", CL[pmax(cls, 1L)]), year = NA_integer_, b, se)],
             ES[, .(type = "event study", fe = FE[fe], controls = ctrl, oid, outcome, agi_class = fifelse(cls == 0L, "all", CL[pmax(cls, 1L)]), year, b, se)]),
       file.path(OUT, "54_county_event_studies_wage_growth.csv"))

KL <- c(l_ret_all = "Log returns", l_pers_all = "Log people", l_ret_top = "Log $200k+ returns", l_pers_top = "Log people on $200k+ returns",
        setNames(paste("Log returns,", CL[1:7]), paste0("l_ret_c", 1:7)), setNames(paste("Log people,", CL[1:7]), paste0("l_pers_c", 1:7)))
st <- function(b, se) sprintf("%+.2f (%.2f)%s", b, se, fifelse(abs(b / se) > 2.576, "***", fifelse(abs(b / se) > 1.96, "**", fifelse(abs(b / se) > 1.645, "*", ""))))
sink(file.path(OUT, "54_county_event_studies_wage_growth.txt"), split = TRUE)
cat(sprintf("Scripts 51 / 52 (log outcome on dN18 x year, ref %d, without %s, 2016-return weights, SE by state) with 2017 county age shares x year and QCEW wage growth or log wage at t\n", REF, paste(DROP, collapse = " and ")))
cat(sprintf("Counties %s (without 2017 age shares, dropped: %d); county-years without QCEW wage growth, dropped from all versions: %d\n",
            format(uniqueN(D$county), big.mark = ","), nrow(nodem), nrow(now)))
cat(sprintf("Wage growth g (%%, 2016-return weighted): mean %.2f, SD %.2f; SD after county and year FE %.2f\n", D[cls == 0L, weighted.mean(dlog_pay, w16)],
            D[cls == 0L, sqrt(weighted.mean((dlog_pay - weighted.mean(dlog_pay, w16))^2, w16))], D[cls == 0L, sd(resid(feols(dlog_pay ~ 1 | county + year, .SD, weights = ~w16)))]))
cat("\nEvent studies of wage growth g (%) and log wage w (x 100) on dN18 x year (ref 2016), 2016-return weights, SE by state; pooled dN18 x (year >= 2018):\n")
D[, l_pay100 := 100 * l_pay]
GW <- rbindlist(lapply(c("dlog_pay", "l_pay100"), function(wv) rbindlist(lapply(names(FE), function(fx) { m <- feols(as.formula(sprintf("%s ~ i(year, dN18, ref = %d) | %s", wv, REF, FE[[fx]])), D[cls == 0L], weights = ~w16, cluster = ~state)
  mp <- feols(as.formula(sprintf("%s ~ dN18:post | %s", wv, FE[[fx]])), D[cls == 0L], weights = ~w16, cluster = ~state)
  ct <- as.data.table(coeftable(m), keep.rownames = "t")[, .(year = sub("year::(\\d+):.*", "\\1", t), v = sprintf("%+.2f (%.2f)", Estimate, `Std. Error`))]
  rbind(ct, data.table(year = "pooled", v = sprintf("%+.2f (%.2f)", coef(mp)[[1]], se(mp)[[1]])))[, `:=`(var = wv, fe = FEL[[fx]])] }))))
print(dcast(GW, var + fe ~ factor(year, unique(year)), value.var = "v"))
cat("\nCoefficient on the wage control in the pooled models (+ age shares x year + wage): per pp of g (wage), elasticity w.r.t. average pay (lwage):\n")
print(dcast(PL[ctrl %in% c("wage", "lwage") & oid %in% c("l_ret_all", "l_pers_all", "l_ret_top", "l_pers_top"), .(oid, ctrl, fe = FEL[fe], v = sprintf("%+.4f (%.4f)", g, g_se))], oid + ctrl ~ fe, value.var = "v"))
cat("\nBalance: weighted (2016 returns) slope of the 2017 share (%) on dN18 per 1% change of the net-of-tax rate (x 0.01), SE by state\n")
DV <- c("a00_19", AGE); B <- list()
for (v in DV) for (sfe in c("none", "state")) { f <- if (sfe == "none") as.formula(sprintf("%s ~ dN18", v)) else as.formula(sprintf("%s ~ dN18 | state", v))
  m <- feols(f, P, weights = ~w16, cluster = ~state); B[[paste(v, sfe)]] <- data.table(v = v, sfe = sfe, b = 0.01 * coef(m)[["dN18"]], se = 0.01 * se(m)[["dN18"]]) }
B <- rbindlist(B); M <- P[, lapply(.SD, function(x) weighted.mean(x, w16)), .SDcols = DV]
print(dcast(B[, .(share = v, mean = round(unlist(M)[v], 2), sfe = fifelse(sfe == "none", "across counties", "within states"), v2 = sprintf("%+.3f (%.3f)", b, se))], share + mean ~ sfe, value.var = "v2"))
for (cs in "age") { r0 <- feols(as.formula(sprintf("dN18 ~ %s", paste(CTRL[[cs]], collapse = "+"))), P, weights = ~w16)
  r1 <- feols(as.formula(sprintf("dN18 ~ %s | state", paste(CTRL[[cs]], collapse = "+"))), P, weights = ~w16)
  cat(sprintf("R2 of dN18 on %s shares: %.3f across counties; within-state R2 with state FE %.3f\n", cs, r2(r0, "r2"), r2(r1, "wr2"))) }
cat("\nPooled: coefficient on dN18 x (year >= 2018) (elasticity w.r.t. the net-of-tax rate); Wald p-values of the event study (pre: 2011-15 and 2017; post: 2018-22)\n")
for (fx in names(FE)) { cat(sprintf("\n-- %s\n", FEL[[fx]]))
  print(dcast(PL[fe == fx, .(outcome = factor(KL[oid], KL), ctrl = factor(CTL[ctrl], CTL), v = sprintf("%s pre p %.3f", st(b, se), pre_p))], outcome ~ ctrl, value.var = "v")) }
for (fx in names(FE)) for (cs in names(CTRL)) { cat(sprintf("\nEvent study, %s, %s\n", FEL[[fx]], CTL[[cs]]))
  print(dcast(ES[fe == fx & ctrl == cs & year != REF, .(outcome = factor(KL[oid], KL), year, v = sprintf("%+.2f (%.2f)", b, se))], outcome ~ year, value.var = "v")) }
sink()

pd <- position_dodge(width = 0.5)
COL <- setNames(c("grey45", "#2166ac", "#ef8a62", "#7b3294"), CTL)
SL <- sprintf("%s counties in %d states and DC (without Florida and Texas)", format(uniqueN(D$county), big.mark = ","), uniqueN(D[state != "DC", state]))
SUB <- "Log outcome on county fixed effects, %s, year × the county's log change in the net-of-tax rate (1 − effective state income tax rate after the federal deduction),\nTY2017 to TY2018, year × 2017 county age shares (Census estimates; 20–24 … 75+, 0–19 omitted), and in the third / fourth version the county's\nwage growth / log average annual pay in year t (QCEW, by place of work). Elasticity w.r.t. the net-of-tax rate, 2016 = 0.\n%s. Weighted by 2016 returns. Bars: 95%% CI, clustered by state. Dashed line: SALT cap."
esp <- function(g, title, sub, facet) {
  ggplot(g, aes(year, b, colour = ctrl)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey50") +
    geom_errorbar(aes(ymin = lo, ymax = hi), width = 0, linewidth = 0.45, position = pd) + geom_line(linewidth = 0.55, position = pd) + geom_point(size = 1.2, position = pd) +
    facet + scale_x_continuous(breaks = seq(2012, 2022, 4L)) + scale_colour_manual(values = COL, name = NULL) +
    labs(x = "Tax year", y = NULL, title = title, subtitle = sub) + theme_ptax(9) + theme(plot.subtitle = element_text(size = 6.5), legend.position = "bottom") }
sv <- function(p, fn) { ggsave(file.path(FIG, paste0(fn, ".pdf")), p, width = 9.6, height = 6.4, bg = "white", device = qpdf)
  ggsave(file.path(FIG, paste0(fn, ".png")), p, width = 9.6, height = 6.4, dpi = 200, bg = "white") }
K4 <- KL[1:4]
g <- ES[oid %in% names(K4)][, `:=`(panel = factor(K4[oid], K4), ctrl = factor(CTL[ctrl], CTL), fe = factor(FEL[fe], FEL))]
sv(esp(g, "Returns and people by county and the 2017–18 change in the net-of-tax rate, with age shares × year and wages at t", sprintf(SUB, "year or state × year fixed effects", SL),
       facet_grid(fe ~ panel, scales = "free_y")), "54_es_wage_growth")
KC <- setNames(CL, c(paste0("l_ret_c", 1:7), "l_ret_top"))
for (fx in names(FE)) {
  g <- ES[fe == fx & oid %in% names(KC)][, `:=`(panel = factor(KC[oid], KC), ctrl = factor(CTL[ctrl], CTL))]
  sv(esp(g, sprintf("Returns by AGI class and the 2017–18 change in the net-of-tax rate, with wages at t, %s", sub("^C", "c", FEL[[fx]])),
         sprintf(SUB, if (fx == "cy") "year fixed effects" else "state × year fixed effects", paste0(SL, ";\nnominal AGI classes, $1–10k and $10–25k from TY2012")),
         facet_wrap(~panel, nrow = 2, scales = "free_y")), if (fx == "cy") "54_es_wage_growth_agi_class" else "54_es_wage_growth_agi_class_stateyear") }
