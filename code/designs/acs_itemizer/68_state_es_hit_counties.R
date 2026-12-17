# State event studies side by side (user, 2026-12-17): (a) Historic Table 2 TY1997-2022 with Florida and Texas, (b) the same without
# Florida and Texas, (c) state totals from the county files with the counties hit by Hurricanes Harvey and Irma taken out, TY2011-2022
# (the county files' first year). For the Florida / Texas TY2017 jump in returns (notebook 2026-12-09-fl-tx-ty2017-return-jump, script 67).
#   y_st = sum_{k != 2017} beta_k 1[t = k] x dN18_s + state FE + year FE, no controls (user, 2026-12-17: "I don't want any controls"),
#   reference year 2017 in all three (as 66's fltx_ref2017 variant), so the three differ only in the sample and data source.
# (a), (b): exactly 66 (outcomes from data/built/soi/ht2_state_bins.csv; dN18 and w16 from the dashboard's state panel).
# (c): each state's total row of the county files (data/built/soi/county_agi_excel.csv.gz; equals Historic Table 2 to a ratio of 1.0001)
#   minus its hit counties = counties FEMA designated for individual assistance under DR-4332-TX (Harvey, 41 counties) and DR-4337-FL (Irma,
#   49), none with a starred cell; other states unchanged (51 states incl. DC). Weights = the remaining 2016 returns; dN18 the state's.
# Outcomes (user, 2026-12-17: the $200k+ class only): log returns and log AGI of the $200k+ class (HT2: classes from $200,000; county files:
#   class 8, 2011 class 7) and the $200k+ share of returns (pp; coefficient x 0.01).
# SE clustered by state; pooled dN18 x (year >= 2018) over each regression's own window and over the common TY2011-2022; pre-period Wald
#   test (all pre years but 2017).
# Inputs: the files above, data/built/dashboard/units_state.rds, data/external/fema/dds_4332_4337.json (script 67).
# Outputs: output/designs/acs_itemizer/68_state_es_hit_counties.{txt,csv}, figures/68_state_es_hit_counties.{pdf,png}.
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2); library(jsonlite)})
REF <- 2017L; Y0 <- 1997L; Y1 <- 2022L
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures")
qpdf <- function(filename, ...) grDevices::quartz(type = "pdf", file = filename, ...)
lg <- function(x) fifelse(!is.na(x) & x > 0, log(pmax(x, 1e-9)), NA_real_)
mk <- function(d) d[, `:=`(post = as.integer(year >= 2018L), l_ret = lg(returns), l_agi = lg(agi), l_top = lg(ret_top), l_agi_top = lg(agi_top),
                           top_share = 100 * ret_top / returns, l_sit = lg(sit), l_nsit = lg(sit_n))][]

U <- as.data.table(readRDS(file.path(DATA, "built/dashboard/units_state.rds")))
# (a), (b): Historic Table 2
H <- fread(file.path(DATA, "built/soi/ht2_state_bins.csv"))[year %between% c(Y0, Y1) & area %in% U$state]
H <- H[, .(returns = sum(returns), agi = sum(agi), ret_top = sum(returns[lo >= 2e5]), agi_top = sum(agi[lo >= 2e5]), sit = sum(sit), sit_n = sum(sit_n)), by = .(year, state = area)]
DA <- mk(merge(H, U[, .(state, statefips, dN18, w16)], by = "state"))
# (c): county-file state totals minus the hit counties
F <- as.data.table(fromJSON(file.path(DATA, "external/fema/dds_4332_4337.json"))$DisasterDeclarationsSummaries)[ihProgramDeclared == TRUE,
       .(statefips = as.integer(fipsStateCode), countyfips = as.integer(fipsCountyCode), hit = TRUE)]
F <- unique(F); stopifnot(F[statefips == 12L, .N] == 49L, F[statefips == 48L, .N] == 41L)
X <- fread(file.path(DATA, "built/soi/county_agi_excel.csv.gz"), select = c("year", "statefips", "countyfips", "agi_stub", "N1", "A00100", "N18425", "A18425"))
X[, top := fifelse(year == 2011L, 7L, 8L)]
X <- merge(X, F, by = c("statefips", "countyfips"), all.x = TRUE)[, hit := hit %in% TRUE]
cv <- function(x) x[, .(returns = N1[agi_stub == 0L], agi = A00100[agi_stub == 0L], ret_top = N1[agi_stub == top], agi_top = A00100[agi_stub == top],
                        sit = A18425[agi_stub == 0L], sit_n = N18425[agi_stub == 0L]), by = .(year, statefips, countyfips)]
ST <- cv(X[countyfips == 0L]); HC <- cv(X[hit == TRUE])
stopifnot(!anyNA(HC))
HC <- HC[, lapply(.SD, sum), by = .(year, statefips), .SDcols = c("returns", "agi", "ret_top", "agi_top", "sit", "sit_n")]
V <- c("returns", "agi", "ret_top", "agi_top", "sit", "sit_n")
C <- merge(ST[, -"countyfips"], HC, by = c("year", "statefips"), all.x = TRUE, suffixes = c("", "_hit"))
for (v in V) C[, (v) := get(v) - fcoalesce(get(paste0(v, "_hit")), 0)]
C <- C[, c("year", "statefips", V), with = FALSE]
DC <- merge(C, U[, .(state, statefips, dN18)], by = "statefips")
DC <- mk(merge(DC, DC[year == 2016L, .(statefips, w16 = returns)], by = "statefips"))
stopifnot(uniqueN(DC$statefips) == 51L)

RG <- c(a = "Historic Table 2, all states", b = "Historic Table 2, without Florida and Texas", c = "County files, without the Harvey / Irma counties")
SM <- list(a = DA, b = DA[!state %in% c("FL", "TX")], c = DC)
OC <- c(l_top = "Log returns with AGI $200k+", l_agi_top = "Log AGI of returns with AGI $200k+", top_share = "$200k+ share of returns (pp)")
CT <- c(none = "No controls")
ctl <- function(c) ""
est <- function(y, rhs, d, y0) { d <- d[year >= y0 & !is.na(get(y))]; sc <- if (y == "top_share") 0.01 else 1
  m <- feols(as.formula(sprintf("%s ~ i(year, dN18, ref = %d)%s | state + year", y, REF, rhs)), d, weights = ~w16, cluster = ~state, notes = FALSE)
  ct <- as.data.table(coeftable(m), keep.rownames = "t")[grepl(":dN18$", t), .(year = as.integer(sub("year::(\\d+):.*", "\\1", t)), b = sc * Estimate, se = sc * `Std. Error`)]
  pre <- tryCatch(wald(m, keep = sprintf("year::(%s):dN18", paste(setdiff(y0:2016, REF), collapse = "|")), print = FALSE), error = function(e) NULL)
  mp <- feols(as.formula(sprintf("%s ~ dN18:post%s | state + year", y, rhs)), d, weights = ~w16, cluster = ~state, notes = FALSE)
  list(es = rbind(ct, data.table(year = REF, b = 0, se = 0))[order(year)],
       pl = data.table(b = sc * coef(mp)[["dN18:post"]], se = sc * se(mp)[["dN18:post"]], states = uniqueN(d$state), obs = nrow(d), pre_p = if (is.list(pre)) pre$p else NA_real_)) }
ES <- list(); PL <- list()
for (r in names(RG)) for (v in names(OC)) for (c in names(CT)) {
  y0 <- min(SM[[r]]$year); e <- est(v, ctl(c), SM[[r]], y0)
  ES[[paste(r, v, c)]] <- e$es[, `:=`(reg = r, outcome = v, ctrl = c)]
  PL[[paste(r, v, c, "own")]] <- e$pl[, `:=`(reg = r, outcome = v, ctrl = c, window = sprintf("TY%d-%d", y0, Y1))]
  if (y0 < 2011L) PL[[paste(r, v, c, "11")]] <- est(v, ctl(c), SM[[r]], 2011L)$pl[, `:=`(reg = r, outcome = v, ctrl = c, window = "TY2011-2022")] }
ES <- rbindlist(ES)[, `:=`(lo = b - 1.96 * se, hi = b + 1.96 * se)]; PL <- rbindlist(PL)
fwrite(rbind(PL[, .(type = "pooled", regression = RG[reg], outcome = OC[outcome], controls = CT[ctrl], window, year = NA_integer_, b, se, states, obs, pre_p)],
             ES[, .(type = "event study", regression = RG[reg], outcome = OC[outcome], controls = CT[ctrl], window = NA_character_, year, b, se, states = NA_integer_, obs = NA_integer_, pre_p = NA_real_)]),
       file.path(OUT, "68_state_es_hit_counties.csv"))

st <- function(b, se) sprintf("%+.2f (%.2f)%s", b, se, fifelse(abs(b / se) > 2.576, "***", fifelse(abs(b / se) > 1.96, "**", fifelse(abs(b / se) > 1.645, "*", ""))))
SH <- c(a = "(a) HT2 all", b = "(b) HT2 w/o FL TX", c = "(c) county w/o hit")
sink(file.path(OUT, "68_state_es_hit_counties.txt"), split = TRUE); op <- options(width = 260)
cat(sprintf("State event studies on dN18 x year, ref %d, state and year FE, 2016-return weights, SE by state. (a) %s, %d states, TY%d-%d; (b) %s, %d states;\n(c) %s, %d states, TY2011-%d\n",
            REF, RG[["a"]], uniqueN(DA$state), Y0, Y1, RG[["b"]], uniqueN(SM$b$state), RG[["c"]], uniqueN(DC$state), Y1))
cat(sprintf("(c): Florida keeps %.2fm of %.2fm 2016 returns, Texas %.2fm of %.2fm\n", DC[year == 2016 & state == "FL", returns] / 1e6, DA[year == 2016 & state == "FL", returns] / 1e6,
            DC[year == 2016 & state == "TX", returns] / 1e6, DA[year == 2016 & state == "TX", returns] / 1e6))
cat("\nGrowth of returns, % (log change), Florida and Texas:\n")
gr <- rbind(DA[state %in% c("FL", "TX")][order(state, year), .(src = "HT2 whole state", year, g = 100 * (l_ret - shift(l_ret))), by = state],
            DC[state %in% c("FL", "TX")][order(state, year), .(src = "county files w/o hit counties", year, g = 100 * (l_ret - shift(l_ret))), by = state])
print(dcast(gr[year %between% c(2012, 2022)], src + state ~ year, value.var = "g", fun.aggregate = function(x) round(x, 1)), row.names = FALSE)
cat("\nPooled: coefficient on dN18 x (year >= 2018) (elasticity w.r.t. the net-of-tax rate; $200k+ share: pp per 1%); p = pre-period Wald test\n")
for (c in names(CT)) { cat(sprintf("-- %s\n", CT[[c]]))
  print(dcast(PL[ctrl == c, .(outcome = factor(OC[outcome], OC), col = factor(paste(SH[reg], window), unique(c(paste(SH, sprintf("TY%d-%d", c(Y0, Y0, 2011), Y1)), paste(SH[1:2], "TY2011-2022")))),
                              v = sprintf("%s p%.2f", st(b, se), pre_p))], outcome ~ col, value.var = "v"), row.names = FALSE) }
cat("\nEvent studies (2017 = 0)\n")
print(dcast(ES[year != REF, .(year, col = factor(paste(c(l_top = "200k ret", l_agi_top = "200k AGI", top_share = "200k sh")[outcome], SH[reg]), c(outer(c("200k ret", "200k AGI", "200k sh"), SH, paste))[c(1, 4, 7, 2, 5, 8, 3, 6, 9)]),
                          v = sprintf("%+.2f (%.2f)", b, se))], year ~ col, value.var = "v", fill = ""), row.names = FALSE)
options(op); sink()

g <- ES[, `:=`(oc = factor(OC[outcome], OC), rg = factor(RG[reg], RG), ctl = factor(CT[ctrl], CT))]
pd <- position_dodge(width = 0.6)
p <- ggplot(g, aes(year, b, colour = rg)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey50") +
  geom_errorbar(aes(ymin = lo, ymax = hi), width = 0, linewidth = 0.35, position = pd) + geom_line(linewidth = 0.45, position = pd) + geom_point(size = 0.9, position = pd) +
  facet_wrap(~oc, ncol = 1, scales = "free_y") + scale_x_continuous(breaks = seq(Y0, Y1, 5L)) +
  scale_colour_manual(values = setNames(c("grey45", "#2166ac", "#b2182b"), RG), name = NULL) +
  labs(x = "Tax year", y = "Elasticity w.r.t. the net-of-tax rate ($200k+ share: pp per 1%)", title = "$200k+ returns, state event studies: all states, without Florida and Texas, and without the hurricane counties",
       subtitle = paste0("State and year fixed effects and year × the state's log change in the net-of-tax rate (TY2017 to TY2018), no controls. $200k+ = AGI classes from $200,000. 2017 = 0.\n",
                         "Grey and blue: SOI Historic Table 2, TY1997-2022, 51 and 49 states. Red: county-file state totals minus the counties FEMA designated for individual assistance after\n",
                         "Harvey (41 Texas counties) and Irma (49 Florida counties), TY2011-2022, 51 states. Weighted by 2016 returns. Bars: 95% CI, clustered by state. Dashed line: SALT cap.")) +
  theme_ptax(9) + theme(plot.subtitle = element_text(size = 6.8), legend.position = "bottom")
ggsave(file.path(FIG, "68_state_es_hit_counties.pdf"), p, width = 9.6, height = 8.4, bg = "white", device = qpdf)
ggsave(file.path(FIG, "68_state_es_hit_counties.png"), p, width = 9.6, height = 8.4, dpi = 200, bg = "white")
