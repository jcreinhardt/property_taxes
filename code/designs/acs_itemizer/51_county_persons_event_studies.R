# Scripts 47 and 46 with the number of people instead of the number of returns (user, 2026-12-10: are the post-2017 return
# increases in lower-tax counties filing or people?).
#   People = N2 of the SOI county files (build/soi/19): number of exemptions through TY2017, number of individuals from TY2018
#   (personal exemptions suspended); both count filers (2 on joint returns) plus dependents. National county sums 290.3m (2017),
#   289.1m (2018), so no level break at the switch. N2 folds with N1 (same county-years missing in the top class).
#   (A) Script 47, both specifications and both FE versions, outcomes (a) people, (b) people on $200k+ returns (class 7 in 2011,
#       class 8 later), (c) share of people on $200k+ returns:
#       "level"  : people in thousands, share in %, on dtau18 (pp);
#       "log_ntr": log people, log $200k+ people, share in pp per 1%, on dN18 = log((100 - tau18) / (100 - tau17)).
#       Returns re-estimated on the same sample for comparison, plus log people per return (log N2 - log N1, all and $200k+),
#       whose coefficient is the difference between the people and returns elasticities.
#       Same design as 47: TY2011-2022, ref 2016, without Florida and Texas, county FE and year or state x year FE, weighted by
#       the county's 2016 returns, SE clustered by state; Wald tests pre = 2011-15 and 2017, post = 2018-22; pooled dN18 x (year >= 2018).
#   (B) Script 46 with people: d_tau_ct on people (thousands), $200k+ people, $200k+ share of people, county and year FE,
#       2016-return weights, SE by state.
# Inputs: data/built/soi/county_taxsim_rates.csv, data/built/soi/county_agi_excel.csv.gz.
# Outputs: output/designs/acs_itemizer/51_county_persons_event_studies.{txt,csv}, figures/51_es_persons_vs_returns.{pdf,png}
#   (log_ntr, both FE), figures/51_es_persons_level.{pdf,png} (level spec, both FE).
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
REF <- 2016L; DROP <- c("FL", "TX")
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures")
qpdf <- function(filename, ...) grDevices::quartz(type = "pdf", file = filename, ...)

S <- fread(file.path(DATA, "built/soi/county_taxsim_rates.csv"))
E <- dcast(S[year %in% 2017:2018], statefips + countyfips + state ~ year, value.var = "tau")[!is.na(`2017`) & !is.na(`2018`),
       .(statefips, countyfips, state, dtau18 = `2018` - `2017`, dN18 = log((100 - `2018`) / (100 - `2017`)))]
X <- fread(file.path(DATA, "built/soi/county_agi_excel.csv.gz"), select = c("year", "statefips", "countyfips", "agi_stub", "N1", "N2"))[countyfips != 0]
X[, top := fifelse(year == 2011L, 7L, 8L)]
Y <- merge(X[agi_stub == 0, .(year, statefips, countyfips, returns = N1, persons = N2)],
           X[agi_stub == top, .(year, statefips, countyfips, returns_top = N1, persons_top = N2)], by = c("year", "statefips", "countyfips"))
W <- Y[year == 2016, .(statefips, countyfips, w16 = returns)]
D <- merge(merge(Y, E, by = c("statefips", "countyfips")), W, by = c("statefips", "countyfips"))[!state %in% DROP]
stopifnot(D[, all(returns > 0 & persons > 0)])
lg <- function(x) fifelse(!is.na(x) & x > 0, log(pmax(x, 1e-9)), NA_real_)
D[, `:=`(county = statefips * 1000L + countyfips, post = as.integer(year >= 2018L),
         returns_k = returns / 1e3, returns_top_k = returns_top / 1e3, top_share = 100 * returns_top / returns,
         persons_k = persons / 1e3, persons_top_k = persons_top / 1e3, top_share_p = 100 * persons_top / persons,
         l_ret = lg(returns), l_top = lg(returns_top), l_pers = lg(persons), l_pers_top = lg(persons_top))]
D[, `:=`(l_ppr = l_pers - l_ret, l_ppr_top = l_pers_top - l_top)]

FE <- c(cy = "county + year", csy = "county + state^year")
FEL <- c(cy = "County and year FE", csy = "County and state × year FE")
SPEC <- list(
  level = list(tv = "dtau18", k = c(returns_k = 1, persons_k = 1, returns_top_k = 1, persons_top_k = 1, top_share = 1, top_share_p = 1)),
  log_ntr = list(tv = "dN18", k = c(l_ret = 1, l_pers = 1, l_ppr = 1, l_top = 1, l_pers_top = 1, l_ppr_top = 1, top_share = 0.01, top_share_p = 0.01)))
LAB <- c(returns_k = "Returns (1,000s)", persons_k = "People (1,000s)", returns_top_k = "$200k+ returns (1,000s)", persons_top_k = "People on $200k+ returns (1,000s)",
         top_share = "$200k+ share of returns", top_share_p = "$200k+ share of people", l_ret = "Log returns", l_pers = "Log people", l_ppr = "Log people per return",
         l_top = "Log $200k+ returns", l_pers_top = "Log people on $200k+ returns", l_ppr_top = "Log people per $200k+ return")

ES <- list(); PL <- list()
for (sp in names(SPEC)) { s <- SPEC[[sp]]
  for (v in names(s$k)) for (fe in names(FE)) {
    m <- feols(as.formula(sprintf("%s ~ i(year, %s, ref = %d) | %s", v, s$tv, REF, FE[[fe]])), D, weights = ~w16, cluster = ~state, notes = FALSE)
    ct <- as.data.table(coeftable(m), keep.rownames = "t")[, .(year = as.integer(sub("year::(\\d+):.*", "\\1", t)), b = s$k[[v]] * Estimate, se = s$k[[v]] * `Std. Error`)]
    ES[[paste(sp, v, fe)]] <- rbind(ct, data.table(year = REF, b = 0, se = 0))[order(year)][, `:=`(spec = sp, outcome = v, fe = fe)]
    pre <- wald(m, keep = "year::(201[1-5]|2017)", print = FALSE); po <- wald(m, keep = "year::20(1[89]|2[0-2])", print = FALSE)
    mp <- feols(as.formula(sprintf("%s ~ %s:post | %s", v, s$tv, FE[[fe]])), D, weights = ~w16, cluster = ~state, notes = FALSE)
    PL[[paste(sp, v, fe)]] <- data.table(spec = sp, outcome = v, fe = fe, b = s$k[[v]] * coef(mp)[[1]], se = s$k[[v]] * se(mp)[[1]], n = nobs(m), pre_p = pre$p, post_p = po$p) } }
ES <- rbindlist(ES)[, `:=`(lo = b - 1.96 * se, hi = b + 1.96 * se)]; PL <- rbindlist(PL)
fwrite(rbind(PL[, .(type = "pooled", spec, fe = FE[fe], outcome, year = NA_integer_, b, se)], ES[, .(type = "event study", spec, fe = FE[fe], outcome, year, b, se)]),
       file.path(OUT, "51_county_persons_event_studies.csv"))

# (B) script 46 with people
S2 <- S[order(statefips, countyfips, year)][, `:=`(d_tau = tau - shift(tau), gap = year - shift(year)), by = .(statefips, countyfips)]
D46 <- merge(S2[!is.na(d_tau) & gap == 1L, .(year, statefips, state, countyfips, d_tau)], Y[year >= 2012], by = c("year", "statefips", "countyfips"))
D46 <- merge(D46, W, by = c("statefips", "countyfips"))
D46[, `:=`(county = statefips * 1000L + countyfips, returns_k = returns / 1e3, persons_k = persons / 1e3, returns_top_k = returns_top / 1e3,
           persons_top_k = persons_top / 1e3, top_share = 100 * returns_top / returns, top_share_p = 100 * persons_top / persons)]
m46 <- lapply(c(returns_k = "returns_k", persons_k = "persons_k", returns_top_k = "returns_top_k", persons_top_k = "persons_top_k", top_share = "top_share", top_share_p = "top_share_p"),
              function(v) feols(as.formula(sprintf("d_tau ~ %s | county + year", v)), D46, weights = ~w16, cluster = ~state, notes = FALSE))

st <- function(b, se) sprintf("%+.2f (%.2f)%s", b, se, fifelse(abs(b / se) > 2.576, "***", fifelse(abs(b / se) > 1.96, "**", fifelse(abs(b / se) > 1.645, "*", ""))))
st3 <- function(b, se) sprintf("%+.3f (%.3f)", b, se)
sink(file.path(OUT, "51_county_persons_event_studies.txt"), split = TRUE)
cat(sprintf("Scripts 47 and 46 with people (SOI N2: exemptions to TY2017, individuals from TY2018) next to returns; TY2011-2022, ref %d, without %s;\n", REF, paste(DROP, collapse = " and ")))
cat("county FE and year or state x year FE; weighted by 2016 returns; SE clustered by state.\n")
cat(sprintf("Counties %s, county-years %s\n", format(uniqueN(D$county), big.mark = ","), format(nrow(D), big.mark = ",")))
cat("People per return, 2016-return-weighted mean over the sample counties:\n")
print(D[, .(all = round(sum(persons) / sum(returns), 3), top = round(sum(persons_top, na.rm = TRUE) / sum(returns_top, na.rm = TRUE), 3)), by = year][order(year)])
for (sp in names(SPEC)) {
  cat(sprintf("\n==== Specification '%s' (%s). %s\n", sp, SPEC[[sp]]$tv,
              if (sp == "log_ntr") "Elasticities w.r.t. the net-of-tax rate; shares in pp per 1% change." else "Thousands or % per pp of dtau18."))
  cat("Pooled: coefficient on shock x (year >= 2018); Wald p-values of the event study (pre: 2011-15 and 2017; post: 2018-22)\n")
  print(dcast(PL[spec == sp, .(outcome = factor(LAB[outcome], LAB[names(SPEC[[sp]]$k)]), fe = factor(FEL[fe], FEL),
                                v = sprintf("%s  pre p %.3f  post p %.3f", if (sp == "level") st3(b, se) else st(b, se), pre_p, post_p))], outcome ~ fe, value.var = "v"))
  for (fx in names(FE)) { cat(sprintf("\nEvent study, %s\n", FEL[[fx]]))
    print(dcast(ES[spec == sp & fe == fx & year != REF, .(outcome = factor(LAB[outcome], LAB[names(SPEC[[sp]]$k)]), year,
                                                       v = if (sp == "level") sprintf("%+.3f (%.3f)", b, se) else sprintf("%+.2f (%.2f)", b, se))], outcome ~ year, value.var = "v")) } }
cat("\n==== Script 46 with people: d_tau (pp) on the regressor, TY2012-2022, county and year FE, 2016-return weights, SE by state\n")
print(etable(m46, digits = 4, digits.stats = 4, fitstat = ~ n + wr2, signif.code = c("***" = 0.01, "**" = 0.05, "*" = 0.10)))
sink()

# Figures
pd <- position_dodge(width = 0.35)
COL <- c(Returns = "#ef8a62", People = "#2166ac")
mkfig <- function(sp, pairs, fn, title, sub, ylab) {
  g <- rbindlist(lapply(names(pairs), function(p) ES[spec == sp & outcome %in% pairs[[p]]][, `:=`(panel = p, what = fifelse(outcome == pairs[[p]][1], "Returns", "People"))]))
  g[, `:=`(panel = factor(panel, names(pairs)), what = factor(what, names(COL)), fe = factor(FEL[fe], FEL))]
  p <- ggplot(g, aes(year, b, colour = what)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey50") +
    geom_errorbar(aes(ymin = lo, ymax = hi), width = 0, linewidth = 0.5, position = pd) + geom_line(linewidth = 0.6, position = pd) + geom_point(size = 1.5, position = pd) +
    facet_grid(fe ~ panel, scales = "free_y") + scale_x_continuous(breaks = seq(2012, 2022, 2L)) + scale_colour_manual(values = COL, name = NULL) +
    labs(x = "Tax year", y = ylab, title = title, subtitle = sub) + theme_ptax(9) + theme(plot.subtitle = element_text(size = 7), legend.position = "bottom")
  ggsave(file.path(FIG, paste0(fn, ".pdf")), p, width = 9.6, height = 6.4, bg = "white", device = qpdf)
  ggsave(file.path(FIG, paste0(fn, ".png")), p, width = 9.6, height = 6.4, dpi = 200, bg = "white") }
SL <- sprintf("%s counties in %d states and DC (without Florida and Texas)", format(uniqueN(D$county), big.mark = ","), uniqueN(D[state != "DC", state]))
mkfig("log_ntr", list(`(a) All` = c("l_ret", "l_pers"), `(b) AGI $200k or more` = c("l_top", "l_pers_top"), `(c) $200k+ share (pp per 1%)` = c("top_share", "top_share_p")),
      "51_es_persons_vs_returns", "Returns vs people (SOI exemptions / individuals) by county and the 2017–18 change in the net-of-tax rate",
      sprintf("Outcome on county fixed effects, year or state × year fixed effects, and year × the county's log change in the net-of-tax rate (1 − effective state income tax rate\nafter the federal deduction), TY2017 to TY2018; (a), (b): elasticity w.r.t. the net-of-tax rate, (c): pp per 1%% change; 2016 = 0. People = N2 (exemptions to TY2017,\nindividuals from TY2018). %s. Weighted by 2016 returns. Bars: 95%% CI, clustered by state. Dashed line: SALT cap.", SL), NULL)
mkfig("level", list(`(a) All (1,000s)` = c("returns_k", "persons_k"), `(b) AGI $200k or more (1,000s)` = c("returns_top_k", "persons_top_k"), `(c) $200k+ share (%)` = c("top_share", "top_share_p")),
      "51_es_persons_level", "Returns vs people (SOI exemptions / individuals) by county and the 2017–18 change in the effective state income tax rate",
      sprintf("Outcome on county fixed effects, year or state × year fixed effects, and year × the county's change in the effective state income tax rate (after the federal\ndeduction, pp), TY2017 to TY2018; 2016 = 0. People = N2 (exemptions to TY2017, individuals from TY2018). %s.\nWeighted by 2016 returns. Bars: 95%% CI, clustered by state. Dashed line: SALT cap.", SL), "Change per pp of the tax rate change")
