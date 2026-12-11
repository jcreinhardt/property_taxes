# The county event studies of 47 / 51-54 at the ZIP level (user, 2026-12-10: "the same set of exercises with ZIP data: return
# numbers by AGI class and return amounts by AGI class, with controls for robustness; make decisions on your own").
#   log y_zt = sum_{k != 2016} beta_k 1[t = k] x dN18_z [+ sum_k 1[t = k] x A_z' gamma_k] [+ delta log w_c(z),t] + ZIP FE + FE_t,
#   dN18_z = log((100 - tau_z,2018) / (100 - tau_z,2017)), tau = post-itemisation state income tax rate of the ZIP (build/soi/26,
#   the county procedure on the ZIP files, TY2017-2018 only); beta = elasticity w.r.t. the net-of-tax rate, 2016 = 0.
# Decisions (Claude, 2026-12-10, user delegated them):
#   - outcomes (SOI ZIP files, build/soi/27): ZIP totals of returns (N1), people (N2), AGI; returns and AGI in each of the six ZIP
#     classes ($1-25k ... $200k+). TY2011-2022, ref 2016, without Florida and Texas (as 47), weights = the ZIP's 2016 returns,
#     SE clustered by state (as 47; county x year FE versions also by state).
#   - folding (validation/soi/03): a class with fewer than 20 returns is 0 and its returns sit in another class of the ZIP (mostly the
#     one below), so class outcomes use ZIPs where the class and the class above have returns in all 12 years (top class: itself);
#     totals use all ZIP-years. Classes are nominal.
#   - fixed effects: ZIP and year; ZIP and state x year; ZIP and county x year (county = the ZIP's main county by residential share,
#     HUD ZIP-county crosswalk 2020Q4), i.e. identified from ZIPs within a county.
#   - controls: none; 2017 age shares of the ZCTA (ACS 2013-17, build/geo/11; 20-24 ... 75+, 0-19 omitted) x year; age x year plus the
#     log QCEW average annual pay of the ZIP's main county at t (build/bls/01; the log-wage version of 54, not with county x year FE);
#     age x year plus 2016 income x year (the ZIP's 2016 log mean AGI per return and share of returns at $100k+; added after the class
#     outcomes showed straight-line pre-trends from 2011, i.e. income-level-dependent growth above fixed nominal thresholds).
#   - common sample: ZIPs with a ZCTA, a main county with QCEW pay in every year, 2016 returns and dN18; all versions on it.
# Inputs: data/built/soi/zip_taxsim_rates.csv.gz, zip_panel.csv.gz, county_taxsim_rates.csv (comparison), data/built/geo/zcta_age_2017.csv,
#   data/built/bls/qcew_county_wages.csv, data/hud_zip_to_county_crosswalk.xlsx.
# Outputs: output/designs/acs_itemizer/55_zip_event_studies.{txt,csv}; figures/55_es_zip_totals.{pdf,png}, figures/55_es_zip_class_returns.{pdf,png},
#   figures/55_es_zip_class_agi.{pdf,png}.
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2); library(readxl)})
REF <- 2016L; DROP <- c("FL", "TX"); YRS <- 2011:2022
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures")
qpdf <- function(filename, ...) grDevices::quartz(type = "pdf", file = filename, ...)
setFixest_nthreads(1)
CL <- c("$1–25k", "$25–50k", "$50–75k", "$75–100k", "$100–200k", "$200k+")
AGE <- c("a20_24", "a25_34", "a35_44", "a45_54", "a55_64", "a65_74", "a75p")

H <- as.data.table(read_excel(file.path(DATA, "hud_zip_to_county_crosswalk.xlsx")))
H <- H[order(ZIP, -RES_RATIO, -TOT_RATIO)][, .SD[1], by = ZIP][, .(zip = as.integer(ZIP), cfips = as.integer(COUNTY))]
TESTC <- nzchar(Sys.getenv("TESTCTY"))   # code test only: the main county's rates stand in for the ZIP rates, outputs get _TESTCTY
if (!TESTC) R <- fread(file.path(DATA, "built/soi/zip_taxsim_rates.csv.gz")) else {
  R <- merge(unique(fread(file.path(DATA, "built/soi/zip_panel.csv.gz"), select = c("year", "statefips", "state", "zip"))[year %in% 2017:2018]), H, by = "zip")
  C0 <- fread(file.path(DATA, "built/soi/county_taxsim_rates.csv"))[, .(year, cfips = statefips * 1000L + countyfips, tau)]
  R <- merge(R, C0, by = c("year", "cfips")) }
E <- dcast(R[year %in% 2017:2018], statefips + state + zip ~ year, value.var = "tau")[!is.na(`2017`) & !is.na(`2018`),
       .(statefips, state, zip, tau17 = `2017`, tau18 = `2018`, dN18 = log((100 - `2018`) / (100 - `2017`)))]
Q <- fread(file.path(DATA, "built/bls/qcew_county_wages.csv"))[, .(year, cfips = statefips * 1000L + countyfips, l_pay = log(avg_annual_pay))]
Qok <- Q[year %in% YRS & !is.na(l_pay), .N, by = cfips][N == length(YRS), cfips]
G <- fread(file.path(DATA, "built/geo/zcta_age_2017.csv"))
Z <- fread(file.path(DATA, "built/soi/zip_panel.csv.gz"))
TOT <- Z[, .(N1 = sum(N1), N2 = sum(N2), A00100 = sum(A00100)), by = .(year, statefips, state, zip)]
W <- TOT[year == 2016 & N1 > 0, .(statefips, zip, w16 = N1)]
I16 <- merge(TOT[year == 2016 & N1 > 0 & A00100 > 0, .(statefips, zip, l_mean16 = log(1e3 * A00100 / N1))],
             Z[year == 2016, .(sh100 = 100 * sum(N1[agi_stub >= 5]) / sum(N1)), by = .(statefips, zip)], by = c("statefips", "zip"))
P <- merge(merge(merge(merge(E, W, by = c("statefips", "zip")), H, by = "zip"), G[, c("zip", AGE), with = FALSE], by = "zip"), I16, by = c("statefips", "zip"))[!state %in% DROP & cfips %in% Qok]
n0 <- c(rated = nrow(E), not_fl_tx = nrow(E[!state %in% DROP]), with_2016_returns = nrow(merge(E, W, by = c("statefips", "zip"))[!state %in% DROP]), common = nrow(P))
P[, `:=`(zid = statefips * 100000L + zip)]

lg <- function(x) fifelse(!is.na(x) & x > 0, log(pmax(x, 1e-9)), NA_real_)
mk <- function(x) { x <- merge(x, P[, c("statefips", "zip", "zid", "cfips", "dN18", "w16", AGE, "l_mean16", "sh100"), with = FALSE], by = c("statefips", "zip"))
  x <- merge(x, Q, by = c("year", "cfips")); x[, post := as.integer(year >= 2018L)]; x }
DT <- mk(TOT[, .(year, statefips, zip, l_ret = lg(N1), l_pers = lg(N2), l_agi = lg(A00100))])
# class panels: the class and the class above have returns in all 12 years
CW <- dcast(Z, year + statefips + zip ~ agi_stub, value.var = "N1")
ok <- function(k) { v <- if (k < 6) CW[[as.character(k)]] > 0 & CW[[as.character(k + 1)]] > 0 else CW[[as.character(k)]] > 0
  CW[, .(ok = all(fcoalesce(v[.I], FALSE)) & .N == length(YRS)), by = .(statefips, zip)][ok == TRUE, .(statefips, zip)] }
DC <- rbindlist(lapply(1:6, function(k) { keep <- ok(k)
  mk(Z[agi_stub == k][keep, on = c("statefips", "zip"), nomatch = NULL][, .(year, statefips, zip, l_ret = lg(N1), l_agi = lg(A00100))])[, cls := k] }))

FE <- c(zy = "zid + year", zsy = "zid + statefips^year", zcy = "zid + cfips^year")
FEL <- c(zy = "ZIP and year FE", zsy = "ZIP and state × year FE", zcy = "ZIP and county × year FE")
CT <- c(none = "No controls", age = "+ 2017 age shares × year", agew = "+ age shares × year + log county wage at t", agei = "+ age shares and 2016 income × year")
SPECS <- rbind(CJ(fe = c("zy", "zsy"), ctrl = names(CT)), data.table(fe = "zcy", ctrl = c("none", "age", "agei")))
fml <- function(y, rhs, fe, ctrl) {
  if (ctrl %in% c("age", "agew", "agei")) rhs <- paste(rhs, paste(sprintf("i(year, %s, ref = %d)", AGE, REF), collapse = " + "), sep = " + ")
  if (ctrl == "agei") rhs <- paste(rhs, paste(sprintf("i(year, %s, ref = %d)", c("l_mean16", "sh100"), REF), collapse = " + "), sep = " + ")
  if (ctrl == "agew") rhs <- paste(rhs, "+ l_pay")
  as.formula(sprintf("%s ~ %s | %s", y, rhs, FE[[fe]])) }
JOBS <- rbind(data.table(set = "total", cls = 0L, y = c("l_ret", "l_pers", "l_agi")), CJ(set = "class", cls = 1:6, y = c("l_ret", "l_agi")))
RUN <- CJ(j = seq_len(nrow(JOBS)), s = seq_len(nrow(SPECS)))
one <- function(j, s) { jb <- JOBS[j]; sp <- SPECS[s]
  d <- if (jb$set == "total") DT else DC[cls == jb$cls]
  m <- feols(fml(jb$y, sprintf("i(year, dN18, ref = %d)", REF), sp$fe, sp$ctrl), d, weights = ~w16, cluster = ~statefips, notes = FALSE, warn = FALSE)
  ct <- as.data.table(coeftable(m), keep.rownames = "t")[grepl(":dN18$", t), .(year = as.integer(sub("year::(\\d+):.*", "\\1", t)), b = Estimate, se = `Std. Error`)]
  es <- rbind(ct, data.table(year = REF, b = 0, se = 0))[order(year)][, `:=`(set = jb$set, cls = jb$cls, y = jb$y, fe = sp$fe, ctrl = sp$ctrl)]
  pre <- tryCatch(wald(m, keep = "year::(201[1-5]|2017):dN18", print = FALSE), error = function(e) NULL)
  mp <- feols(fml(jb$y, "dN18:post", sp$fe, sp$ctrl), d, weights = ~w16, cluster = ~statefips, notes = FALSE, warn = FALSE)
  list(es = es, pl = data.table(set = jb$set, cls = jb$cls, y = jb$y, fe = sp$fe, ctrl = sp$ctrl, b = if ("dN18:post" %in% names(coef(mp))) coef(mp)[["dN18:post"]] else NA_real_, se = if ("dN18:post" %in% names(coef(mp))) se(mp)[["dN18:post"]] else NA_real_,
                                n = nobs(mp), zips = uniqueN(d$zid), pre_p = if (is.list(pre)) pre$p else NA_real_,
                                wage = if (sp$ctrl == "agew") coef(mp)[["l_pay"]] else NA_real_)) }
t0 <- Sys.time()
RES <- parallel::mclapply(seq_len(nrow(RUN)), function(i) tryCatch(suppressWarnings(one(RUN$j[i], RUN$s[i])), error = function(e) conditionMessage(e)), mc.cores = as.integer(Sys.getenv("NCORE", "8")))
bad <- which(!sapply(RES, is.list)); if (length(bad)) { print(RUN[bad]); print(unique(unlist(RES[bad]))); stop("regressions failed") }
ES <- lapply(RES, `[[`, "es"); PL <- lapply(RES, `[[`, "pl"); cat(sprintf("%d model pairs in %.1f min\n", nrow(RUN), as.numeric(difftime(Sys.time(), t0, units = "mins"))))
ES <- rbindlist(ES)[, `:=`(lo = b - 1.96 * se, hi = b + 1.96 * se)]; PL <- rbindlist(PL)
OL <- function(set, cls, y) fifelse(set == "total", c(l_ret = "Log returns", l_pers = "Log people", l_agi = "Log AGI")[y],
                                    paste0(c(l_ret = "Log returns, ", l_agi = "Log AGI, ")[y], CL[pmax(cls, 1L)]))
fwrite(rbind(PL[, .(type = "pooled", outcome = OL(set, cls, y), fe = FE[fe], controls = ctrl, year = NA_integer_, b, se, n, zips, pre_p, wage_coef = wage)],
             ES[, .(type = "event study", outcome = OL(set, cls, y), fe = FE[fe], controls = ctrl, year, b, se, n = NA_integer_, zips = NA_integer_, pre_p = NA_real_, wage_coef = NA_real_)]),
       file.path(OUT, sub("\\.", if (TESTC) "_TESTCTY." else ".", "55_zip_event_studies.csv")))

st <- function(b, se) sprintf("%+.2f (%.2f)%s", b, se, fifelse(abs(b / se) > 2.576, "***", fifelse(abs(b / se) > 1.96, "**", fifelse(abs(b / se) > 1.645, "*", ""))))
wm <- function(x, w) sum(x * w) / sum(w)
sink(file.path(OUT, sub("\\.", if (TESTC) "_TESTCTY." else ".", "55_zip_event_studies.txt")), split = TRUE)
cat(sprintf("ZIP event studies on dN18 x year (ZIP rates of build/soi/26), TY2011-2022, ref %d, without %s, 2016-return weights, SE clustered by state\n", REF, paste(DROP, collapse = " and ")))
cat("ZIPs: "); cat(paste(names(n0), n0, sep = " ", collapse = "; ")); cat("\n")
cat(sprintf("Total-outcome panel: %s ZIP-years; class panels (class and class above with returns in all 12 years): %s\n", format(nrow(DT), big.mark = ","),
            paste(sprintf("%s %d ZIPs", CL, DC[, uniqueN(zid), by = cls][order(cls)]$V1), collapse = ", ")))
P[, `:=`(r_st = dN18 - wm(dN18, w16)), by = statefips]; P[, r_cty := dN18 - wm(dN18, w16), by = cfips]
cat(sprintf("dN18: weighted mean %.4f, weighted SD %.4f; share of its weighted variance within states %.2f, within counties %.2f\n",
            P[, wm(dN18, w16)], P[, sqrt(wm((dN18 - wm(dN18, w16))^2, w16))], P[, wm(r_st^2, w16) / wm((dN18 - wm(dN18, w16))^2, w16)], P[, wm(r_cty^2, w16) / wm((dN18 - wm(dN18, w16))^2, w16)]))
C <- fread(file.path(DATA, "built/soi/county_taxsim_rates.csv"))
CE <- dcast(C[year %in% 2017:2018], statefips + countyfips ~ year, value.var = "tau")[, .(cfips = statefips * 1000L + countyfips, dN18_cty = log((100 - `2018`) / (100 - `2017`)))]
pc <- merge(P, CE, by = "cfips")
cat(sprintf("Correlation of ZIP dN18 with its main county's dN18 (2016-return weighted): %.3f (%d ZIPs)\n", pc[, cov.wt(cbind(dN18, dN18_cty), w16, cor = TRUE)$cor[1, 2]], nrow(pc)))
cat("\nPooled: coefficient on dN18 x (year >= 2018), elasticity w.r.t. the net-of-tax rate; pre-period Wald p (2011-15, 2017)\n")
for (f in names(FE)) { cat(sprintf("\n-- %s\n", FEL[[f]]))
  x <- PL[fe == f, .(outcome = factor(OL(set, cls, y), unique(OL(JOBS$set, JOBS$cls, JOBS$y))), ctrl = factor(CT[ctrl], CT), v = sprintf("%s p %.2f", st(b, se), pre_p))]
  print(dcast(x, outcome ~ ctrl, value.var = "v")) }
cat("\nCoefficient on log county wage (age + wage versions):\n"); print(PL[ctrl == "agew", .(outcome = OL(set, cls, y), fe = FEL[fe], wage = round(wage, 3))])
for (f in names(FE)) { cat(sprintf("\nEvent study, %s, no controls\n", FEL[[f]]))
  print(dcast(ES[fe == f & ctrl == "none" & year != REF, .(outcome = factor(OL(set, cls, y), unique(OL(JOBS$set, JOBS$cls, JOBS$y))), year, v = sprintf("%+.2f (%.2f)", b, se))], outcome ~ year, value.var = "v")) }
sink()

pd <- position_dodge(width = 0.5)
COL <- setNames(c("grey45", "#2166ac", "#ef8a62", "#1b7837"), CT)
SL <- sprintf("%s ZIPs in %d states and DC (without Florida and Texas)", format(nrow(P), big.mark = ","), uniqueN(P[state != "DC", state]))
SUB <- paste0("Log outcome on ZIP fixed effects, year, state × year or county × year fixed effects, and year × the ZIP's log change in the net-of-tax rate (1 − post-itemisation state\n",
              "income tax rate, SOI ZIP files through the county procedure), TY2017 to TY2018; controls: 2017 ZCTA age shares × year, log QCEW pay of the ZIP's main county at t,\n2016 log mean AGI per return and share of returns at $100k+ × year. ",
              "Elasticity w.r.t. the net-of-tax rate, 2016 = 0. %s. Weighted by 2016 returns. Bars: 95%% CI, clustered by state. Dashed line: SALT cap.")
esp <- function(g, title, sub, facet) ggplot(g, aes(year, b, colour = ctrl)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey50") +
  geom_errorbar(aes(ymin = lo, ymax = hi), width = 0, linewidth = 0.4, position = pd) + geom_line(linewidth = 0.5, position = pd) + geom_point(size = 1, position = pd) +
  facet + scale_x_continuous(breaks = seq(2012, 2022, 4L)) + scale_colour_manual(values = COL, name = NULL) +
  labs(x = "Tax year", y = NULL, title = title, subtitle = sub) + theme_ptax(8) + theme(plot.subtitle = element_text(size = 6.5), legend.position = "bottom")
sv <- function(p, fn, h = 6.8) { if (TESTC) fn <- paste0(fn, "_TESTCTY"); ggsave(file.path(FIG, paste0(fn, ".pdf")), p, width = 9.6, height = h, bg = "white", device = qpdf)
  ggsave(file.path(FIG, paste0(fn, ".png")), p, width = 9.6, height = h, dpi = 200, bg = "white") }
g <- ES[set == "total"][, `:=`(panel = factor(OL(set, cls, y), c("Log returns", "Log people", "Log AGI")), ctrl = factor(CT[ctrl], CT), fe = factor(FEL[fe], FEL))]
sv(esp(g, "ZIP returns, people and AGI and the 2017–18 change in the ZIP's net-of-tax rate", sprintf(SUB, SL), facet_grid(fe ~ panel, scales = "free_y")), "55_es_zip_totals")
for (yy in c("l_ret", "l_agi")) {
  g <- ES[set == "class" & y == yy][, `:=`(panel = factor(CL[cls], CL), ctrl = factor(CT[ctrl], CT), fe = factor(FEL[fe], FEL))]
  sv(esp(g, sprintf("ZIP %s by AGI class and the 2017–18 change in the ZIP's net-of-tax rate", c(l_ret = "returns", l_agi = "AGI")[[yy]]),
         sprintf(SUB, paste0(SL, "; per class, ZIPs where the class and the class above have returns in all years")), facet_grid(fe ~ panel, scales = "free_y")),
     c(l_ret = "55_es_zip_class_returns", l_agi = "55_es_zip_class_agi")[[yy]], 7.2) }
