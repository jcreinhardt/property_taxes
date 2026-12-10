# Income by source and by state on the state's change in the net-of-tax rate, without Florida and Texas (user request 2026-12-09;
# follows scripts 30-32, same model).
# Outcomes: log amount (nominal dollars) of total income (A02650) and of eight sources from the raw SOI state files (Historic Table 2):
#   wages (A00200), net capital gains (A01000), partnership and S-corporation income (A26270), business income of sole proprietors (A00900),
#   dividends (A00600), interest (A00300), IRA distributions + pensions and annuities (A01400 + A01700; one item A01750 in TY2018),
#   taxable Social Security (A02500). Left out: unemployment compensation and state tax refunds (under 0.5% of income together; refunds
#   follow itemising) and the residual (rents, farm, other gains and losses), which can be negative.
#   Each for all AGI classes (figure c33_state_income_sources.png) and for the top two classes together, AGI of $500,000 or more (suffix _top2).
# Model: outcome = state + year effects + sum over years of beta_t x dN_s, beta_2016 = 0, dN_s = log((100 - r_net(s, 2018)) / (100 - r_net(s, 2017)))
#   (script 19); beta_t = elasticity of the amount with respect to the net-of-tax rate, relative to 2016. Also the pooled coefficient on dN x (year >= 2018).
# Sample: 48 states (50 states of r_net without Florida and Texas, see script 30), tax years 2012-22. Weighted by the state's TY2016 returns
# (all classes) and unweighted. SE clustered by state.
# Robustness (added the same day, user request), as in script 30: (1) baseline; (2) Census region (4) x year effects instead of year effects;
#   (3) time-varying state controls: unemployment rate and real GDP growth (build/soi/13); (4) both. Of that file's other controls,
#   ln population and ln per-capita income are left out because they are close to the outcomes, and house prices because they respond to the cap.
#   Outputs c33_state_income_sources_robust.{csv,txt}, figures/c33_state_income_sources_robust{,_unw,_top2,_top2_unw}.png.
# Inputs: data/built/exposure/state_controls.csv (build/soi/13); data/SOI/state_returns/{12in54cmcsv.csv, 13in54cmcsv.xlsx, 14-17in54cmcsv.csv, 18in55cmagi.csv, 19-22in55cmcsv.csv};
#   output/designs/exposure_did/c19_net_rate_change_rates.csv (script 19).
# Outputs: output/designs/exposure_did/c33_state_income_sources.{csv,txt}, c33_state_income_sources_panel.csv,
#   figures/c33_state_income_sources.png, figures/c33_state_income_sources_top2.png.
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/exposure_did"); FIG <- out_dir("designs/exposure_did/figures")
Y0 <- 2012L; Y1 <- 2022L; REF <- 2016L
SRC <- c(total = "Total income", wages = "Wages and salaries", capgain = "Net capital gains", partner = "Partnership and\nS-corporation income", business = "Business income\n(sole proprietors)",
         dividends = "Dividends", interest = "Interest", retire = "IRA distributions\nand pensions", socsec = "Taxable Social Security")
num <- function(x) as.numeric(gsub("[, ]", "", x))
rd <- function(y) {
  f <- file.path(DATA, "SOI/state_returns", fcase(y == 2013L, "13in54cmcsv.xlsx", y == 2018L, "18in55cmagi.csv", y >= 2019L, sprintf("%02din55cmcsv.csv", y - 2000L), default = sprintf("%02din54cmcsv.csv", y - 2000L)))
  a <- if (grepl("xlsx$", f)) as.data.table(readxl::read_excel(f, sheet = 1, col_types = "text")) else fread(f, colClasses = "character")
  setnames(a, toupper(names(a)))
  ret <- if ("A01750" %in% names(a)) num(a$A01750) else num(a$A01400) + num(a$A01700)
  a <- a[, .(y = y, st = trimws(STATE), stub = as.integer(num(AGI_STUB)), n1 = num(N1), total = num(A02650), wages = num(A00200), capgain = num(A01000), partner = num(A26270), business = num(A00900),
             dividends = num(A00600), interest = num(A00300), retire = ret, socsec = num(A02500))][!is.na(stub) & stub != 0L]
  stopifnot(a[, .N, by = st][, all(N == 10L)], !anyNA(a))
  rbind(a[, c(.(grp = "all", ret = sum(n1)), lapply(.SD, sum)), by = .(st, y), .SDcols = names(SRC)], a[stub >= 9L, c(.(grp = "top2", ret = sum(n1)), lapply(.SD, sum)), by = .(st, y), .SDcols = names(SRC)]) }
h <- rbindlist(lapply(Y0:Y1, rd))
r <- dcast(fread(file.path(OUT, "c19_net_rate_change_rates.csv"))[ty %in% 2017:2018], st ~ ty, value.var = "r_net")[, .(st, dN = log((100 - `2018`) / (100 - `2017`)))]
e <- merge(merge(h, r, by = "st"), h[grp == "all" & y == 2016L, .(st, w = ret)], by = "st")[!st %in% c("FL", "TX")]
stopifnot(e[, .N] == 2L * 48L * (Y1 - Y0 + 1L), !anyNA(e))
fwrite(e[, c("st", "y", "grp", "ret", names(SRC), "dN"), with = FALSE], file.path(OUT, "c33_state_income_sources_panel.csv"))
neg <- melt(e, id.vars = c("st", "y", "grp"), measure.vars = names(SRC))[value <= 0, .(cells = .N, states = paste(unique(st), collapse = " ")), by = .(grp, variable)]
if (nrow(neg)) { cat("State x year cells with a non-positive amount (dropped from that regression):\n"); print(neg) }
e[, `:=`(post = as.integer(y >= 2018L), one = 1)]

GP <- c(all = "all AGI classes", top2 = "AGI of $500,000 or more")
es <- list(); pl <- list()
for (gp in names(GP)) for (s in names(SRC)) for (wn in c("w", "one")) {
  wl <- fifelse(wn == "one", "unweighted", "weighted by 2016 returns"); wf <- as.formula(paste0("~", wn))
  d <- e[grp == gp & get(s) > 0][, ly := log(get(s))]; d <- d[, if (.N == Y1 - Y0 + 1L) .SD, by = st]   # states with a positive amount in every year
  m <- feols(as.formula(sprintf("ly ~ i(y, dN, ref = %d) | st + y", REF)), d, weights = wf, cluster = ~st, notes = FALSE)
  ct <- as.data.table(coeftable(m), keep.rownames = "t")[, .(y = as.integer(sub("y::(\\d+):.*", "\\1", t)), b = Estimate, se = `Std. Error`)]
  es[[paste(gp, s, wn)]] <- rbind(ct, data.table(y = REF, b = 0, se = 0))[order(y)][, `:=`(class = gp, source = s, weight = wl, n_states = d[, uniqueN(st)])]
  mp <- feols(ly ~ dN:post | st + y, d, weights = wf, cluster = ~st, notes = FALSE)
  pl[[paste(gp, s, wn)]] <- data.table(class = gp, source = s, weight = wl, b_post = coef(mp)[[1]], se_post = se(mp)[[1]], n_states = d[, uniqueN(st)],
                                       share_2016 = 100 * e[grp == gp & y == 2016L, sum(get(s)) / sum(total)]) }
es <- rbindlist(es); pl <- rbindlist(pl); setcolorder(es, c("class", "source", "weight", "y"))
fwrite(es, file.path(OUT, "c33_state_income_sources.csv"))
sink(file.path(OUT, "c33_state_income_sources.txt"))
cat(sprintf("Income by source and state on state + year fixed effects and year x dN (log change of the net-of-tax rate, TY2017 -> TY2018); 48 states (without FL and TX),\nreference year %d, TY%d-%d, SE clustered by state. b (se): elasticity of the amount with respect to the net-of-tax rate.\n\n", REF, Y0, Y1))
for (gp in names(GP)) { cat(sprintf("== %s\n", GP[[gp]]))
  print(dcast(es[class == gp, .(source = factor(source, levels = names(SRC)), weight, y, v = sprintf("%.1f (%.1f)", b, se))], source + weight ~ y, value.var = "v"))
  cat("\nPooled: coefficient on dN x (year >= 2018); share_2016 = source as % of total income in 2016\n")
  print(dcast(pl[class == gp, .(source = factor(source, levels = names(SRC)), share_2016 = round(share_2016, 1), n_states, weight, v = sprintf("%.2f (%.2f)", b_post, se_post))], source + share_2016 + n_states ~ weight, value.var = "v")); cat("\n") }
sink(); cat(readLines(file.path(OUT, "c33_state_income_sources.txt")), sep = "\n")

pd <- position_dodge(width = 0.3)
for (gp in names(GP)) {
  g <- es[class == gp][, `:=`(weight = factor(weight, levels = c("weighted by 2016 returns", "unweighted"), labels = c("Weighted by 2016 returns", "Unweighted")), source = factor(SRC[source], levels = SRC))]
  p <- ggplot(g, aes(y, b, colour = weight)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey50") +
    geom_errorbar(aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se), width = 0, linewidth = 0.45, position = pd) + geom_line(linewidth = 0.55, position = pd) + geom_point(size = 1.4, position = pd) +
    facet_wrap(~source, nrow = 3) + scale_x_continuous(breaks = seq(Y0, Y1, 2L)) + coord_cartesian(ylim = if (gp == "all") c(-30, 50) else c(-50, 80)) +
    scale_colour_manual(values = c(`Weighted by 2016 returns` = "#ef8a62", Unweighted = "#2166ac"), name = NULL) +
    labs(x = "Tax year", y = "Elasticity with respect to the net-of-tax rate, relative to 2016",
         title = paste0("Income by source and the 2017–18 change in the net-of-tax rate, ", if (gp == "all") "all returns" else "returns with AGI of $500k or more", ", 2016 = 0"),
         subtitle = "Log amount on state and year fixed effects and year × the state's log change in the net-of-tax rate (1 − effective state income tax rate after the federal deduction,\nTY2017 to TY2018). 48 states (without Florida and Texas). Same axis in all panels; bars (95% CI, clustered by state) are cut at the axis limits. Dashed line: SALT cap (TY2018 on).") +
    theme_ptax(9) + theme(plot.subtitle = element_text(size = 7), legend.position = "bottom", panel.spacing = unit(0.9, "lines"))
  ggsave(file.path(FIG, sprintf("c33_state_income_sources%s.png", if (gp == "all") "" else "_top2")), p, width = 10.4, height = 8.6, dpi = 200) }

# Robustness: region x year effects, state controls.
RG <- list(Northeast = c("CT", "ME", "MA", "NH", "RI", "VT", "NJ", "NY", "PA"), Midwest = c("IL", "IN", "MI", "OH", "WI", "IA", "KS", "MN", "MO", "NE", "ND", "SD"),
           South = c("DE", "FL", "GA", "MD", "NC", "SC", "VA", "WV", "AL", "KY", "MS", "TN", "AR", "LA", "OK", "TX"), West = c("AZ", "CO", "ID", "MT", "NV", "NM", "UT", "WY", "AK", "CA", "HI", "OR", "WA"))
rg <- rbindlist(lapply(names(RG), function(n) data.table(st = RG[[n]], reg = n))); stopifnot(rg[, .N] == 50L, !anyDuplicated(rg$st))
ctl <- fread(file.path(DATA, "built/exposure/state_controls.csv"))[, .(st, y = year, unemp, gdp_growth)]
er <- merge(merge(e, rg, by = "st"), ctl, by = c("st", "y")); stopifnot(er[, .N] == e[, .N], !anyNA(er[, .(reg, unemp, gdp_growth)]))
RB <- list(`baseline` = c(x = "", fe = "st + y"), `region x year effects` = c(x = "", fe = "st + reg^y"), `controls` = c(x = " + unemp + gdp_growth", fe = "st + y"),
           `region x year effects + controls` = c(x = " + unemp + gdp_growth", fe = "st + reg^y"))
e5 <- list(); p5 <- list()
for (gp in names(GP)) for (s in names(SRC)) for (wn in c("w", "one")) for (rb in names(RB)) {
  wl <- fifelse(wn == "one", "unweighted", "weighted by 2016 returns"); wf <- as.formula(paste0("~", wn))
  d <- er[grp == gp & get(s) > 0][, ly := log(get(s))]; d <- d[, if (.N == Y1 - Y0 + 1L) .SD, by = st]
  m <- feols(as.formula(sprintf("ly ~ i(y, dN, ref = %d)%s | %s", REF, RB[[rb]][["x"]], RB[[rb]][["fe"]])), d, weights = wf, cluster = ~st, notes = FALSE)
  ct <- as.data.table(coeftable(m), keep.rownames = "t")[grepl("^y::", t), .(y = as.integer(sub("y::(\\d+):.*", "\\1", t)), b = Estimate, se = `Std. Error`)]
  e5[[paste(gp, s, wn, rb)]] <- rbind(ct, data.table(y = REF, b = 0, se = 0))[order(y)][, `:=`(class = gp, source = s, weight = wl, spec = rb)]
  mp <- feols(as.formula(sprintf("ly ~ dN:post%s | %s", RB[[rb]][["x"]], RB[[rb]][["fe"]])), d, weights = wf, cluster = ~st, notes = FALSE)
  p5[[paste(gp, s, wn, rb)]] <- data.table(class = gp, source = s, weight = wl, spec = rb, b_post = coef(mp)[["dN:post"]], se_post = se(mp)[["dN:post"]]) }
e5 <- rbindlist(e5); p5 <- rbindlist(p5); setcolorder(e5, c("class", "source", "weight", "spec", "y"))
stopifnot(all.equal(e5[spec == "baseline", b], es[, b]))   # the baseline reproduces the estimates above
fwrite(e5, file.path(OUT, "c33_state_income_sources_robust.csv"))
sink(file.path(OUT, "c33_state_income_sources_robust.txt"))
cat(sprintf("Robustness of the income-source event studies (48 states, year x dN, reference year %d, TY%d-%d, SE clustered by state): Census region (4) x year effects, controls\n(unemployment rate, real GDP growth), both. b (se): elasticity with respect to the net-of-tax rate.\n\n", REF, Y0, Y1))
for (gp in names(GP)) for (wl in c("weighted by 2016 returns", "unweighted")) { cat(sprintf("== %s, %s: event study, selected years\n", GP[[gp]], wl))
  print(dcast(e5[class == gp & weight == wl & y %in% c(2013L, 2015L, 2017L, 2018L, 2019L, 2020L, 2022L), .(source = factor(source, levels = names(SRC)), spec = factor(spec, levels = names(RB)), y, v = sprintf("%.1f (%.1f)", b, se))], source + spec ~ y, value.var = "v"))
  cat("\nPooled: coefficient on dN x (year >= 2018)\n")
  print(dcast(p5[class == gp & weight == wl, .(source = factor(source, levels = names(SRC)), spec = factor(spec, levels = names(RB)), v = sprintf("%.1f (%.1f)", b_post, se_post))], source ~ spec, value.var = "v")); cat("\n") }
sink(); cat(readLines(file.path(OUT, "c33_state_income_sources_robust.txt")), sep = "\n")

pd5 <- position_dodge(width = 0.6)
SPC <- c(`baseline` = "Baseline", `region x year effects` = "Region × year effects", `controls` = "Controls", `region x year effects + controls` = "Region × year effects + controls")
for (gp in names(GP)) for (wl in c("weighted by 2016 returns", "unweighted")) {
  g <- e5[class == gp & weight == wl][, `:=`(spec = factor(SPC[spec], levels = SPC), source = factor(SRC[source], levels = SRC))]
  p <- ggplot(g, aes(y, b, colour = spec)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey50") +
    geom_errorbar(aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se), width = 0, linewidth = 0.35, position = pd5) + geom_line(linewidth = 0.5, position = pd5) + geom_point(size = 1.1, position = pd5) +
    facet_wrap(~source, nrow = 3) + scale_x_continuous(breaks = seq(Y0, Y1, 2L)) + coord_cartesian(ylim = if (gp == "all") c(-30, 50) else c(-50, 80)) +
    scale_colour_manual(values = setNames(c("grey25", "#1b9e77", "#7570b3", "#d95f02"), SPC), name = NULL) +
    labs(x = "Tax year", y = "Elasticity with respect to the net-of-tax rate, relative to 2016",
         title = paste0("Robustness: income by source and the change in the net-of-tax rate, ", if (gp == "all") "all returns" else "returns with AGI of $500k or more", ", ", if (wl == "unweighted") "unweighted" else "weighted by 2016 returns"),
         subtitle = "Log amount on state and year fixed effects and year × the state's log change in the net-of-tax rate (TY2017 to TY2018), 2016 = 0. 48 states (without Florida and Texas).\nRegion × year effects: four Census regions. Controls: unemployment rate, real GDP growth. Same axis in all panels; bars (95% CI, clustered by state) are cut at the axis limits.") +
    theme_ptax(9) + theme(plot.subtitle = element_text(size = 7), legend.position = "bottom", panel.spacing = unit(0.9, "lines"))
  ggsave(file.path(FIG, sprintf("c33_state_income_sources_robust%s%s.png", if (gp == "all") "" else "_top2", if (wl == "unweighted") "_unw" else "")), p, width = 10.4, height = 8.6, dpi = 200) }
