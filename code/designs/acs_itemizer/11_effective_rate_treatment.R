# Treatment as the change in the effective post-itemisation state income tax rate, 2018 - 2017 (2026-11-09).
# tau_{s,y} = (state individual income tax collections - federal deduction value) / AGI, by state and tax year, in % of AGI:
#   collections / AGI = eff_stc of build/exposure/07 (Census STC item T40, FY t and t+1 averaged, over SOI AGI);
#   deduction value = sum over the 10 SOI AGI stubs of MTR_{y,stub} x state income tax deducted (Historic Table 2 A18425;
#   in 2018 the claimed amount scaled by the limited SALT A18460 / total SALT claimed, i.e. the $10k cap allocated pro rata
#   between income, sales, real-estate and personal-property taxes), over AGI. MTR by stub: 2017 brackets
#   10/10/15/15/15/25/25/33/35/39.6%, 2018 10/10/12/12/12/22/24/32/35/37% (<1k .. 1m+), no AMT or Pease.
# d_tau_s = tau_{s,2018} - tau_{s,2017} (pp of AGI) = d_gross (change in collections / AGI: state law changes, income mix,
#   fiscal-year timing) + d_cap (lost federal deduction value, the cap). Both the total and the cap part alone are used.
# Dyad regressors: d_o - d_d for each; top-third split: origin among the 17 states with the largest d.
# (a) y_odt ~ i(t, top_o, ref 2017) + no-sales-tax + their controls | o + t, White SE, on out- and net out-migration per
#     1,000 origin returns (10), SOI and ACS; and the continuous version (d_o - d_d) x year.
# (b) scatter of the 2,450 ordered state pairs: x = d_o - d_d, y = mean 2018-19 minus mean 2015-17 out-migration rate
#     (and net rate) per 1,000 origin returns; pairs touching NY CA FL TX in colour, the 12 pairs among them labelled.
# Inputs: data/database.db returns_state; data/built/exposure/state_income_tax_rates.csv (build/exposure/07),
#   soi_state_salt_panel.csv; data/built/soi/dg_dyad_panel_{soi,acs}.csv (06).
# Outputs: output/designs/acs_itemizer/11_eff_rate_states.csv, 11_eff_rate.{txt,csv}, figures/11_eff_rate_states.png,
#   11_es_topthird_{total,cap}.png, 11_es_cont_{total,cap}.png, 11_scatter_{total,cap}.png
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2); library(ggrepel)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures")
B4 <- c(36, 6, 12, 48); XV <- c("pc_income", "pop", "hpi", "dhpi", "unemp", "gdp_growth"); X <- paste(c(paste0(XV, "_o"), paste0(XV, "_d")), collapse = " + ")
MTR <- list(`2017` = c(.10, .10, .15, .15, .15, .25, .25, .33, .35, .396), `2018` = c(.10, .10, .12, .12, .12, .22, .24, .32, .35, .37))

# ---- 1. effective post-itemisation state income tax rate, 2017 and 2018 ------------------------------------------------------
con <- db_open("database.db")
rs <- dq("SELECT year, CAST(state AS INTEGER) AS fips, CAST(agi_stub AS INTEGER) AS stub, state_and_local_income_taxes_amount AS a_sit, state_and_local_sales_tax_amount AS a_sales,
                 property_taxes_amount AS a_re, personal_property_taxes_amount AS a_pp, limited_state_and_local_taxes_amount AS a_lim FROM returns_state WHERE year IN (2017, 2018) AND state <= 56 AND state <> 11", con)
DBI::dbDisconnect(con, shutdown = TRUE)
rs[, claimed := a_sit + fcoalesce(a_sales, 0) + fcoalesce(a_re, 0) + fcoalesce(a_pp, 0)]
rs[, sit_ded := fifelse(year == 2018, a_sit * pmin(1, fcoalesce(a_lim, 0) / pmax(claimed, 1)), a_sit)]
rs[, mtr := MTR[[as.character(year)]][stub], by = year]
off <- rs[, .(ded_value = sum(mtr * sit_ded)), by = .(fips, year)]
er <- fread(file.path(DATA, "built/exposure/state_income_tax_rates.csv"))[y %in% 2017:2018 & s <= 56 & s != 11, .(fips = s, st = state, year = y, agi, gross = eff_stc, n1)]   # eff_stc already in %
er <- merge(er, off, by = c("fips", "year"))[, offset := 100 * ded_value / agi][, tau := gross - offset]
W <- dcast(er, fips + st ~ year, value.var = c("tau", "gross", "offset"))
W[, `:=`(d_total = tau_2018 - tau_2017, d_gross = gross_2018 - gross_2017, d_cap = -(offset_2018 - offset_2017))]       # d_total = d_gross + d_cap
W <- merge(W, er[year == 2017, .(fips, n1)], by = "fips")[order(-d_total)]
TR <- c(total = "d_tau total (collections and deduction value)", cap = "d_tau cap part (lost deduction value only)")
W[, `:=`(top_total = as.integer(d_total >= sort(d_total, decreasing = TRUE)[17]), top_cap = as.integer(d_cap >= sort(d_cap, decreasing = TRUE)[17]))]
fwrite(W, file.path(OUT, "11_eff_rate_states.csv"))
sink(file.path(OUT, "11_eff_rate.txt"))
cat("Effective post-itemisation state income tax rate (% of AGI): tau = collections / AGI - federal deduction value / AGI. d_total = 2018 - 2017 = d_gross (collections / AGI) + d_cap (lost deduction value).\n")
print(W[, .(st, returns_k = round(n1 / 1e3), gross_2017 = round(gross_2017, 2), offset_2017 = round(offset_2017, 2), tau_2017 = round(tau_2017, 2), tau_2018 = round(tau_2018, 2), d_total = round(d_total, 2), d_gross = round(d_gross, 2), d_cap = round(d_cap, 2), top_total, top_cap)])
for (k in names(TR)) cat(sprintf("Top third by %s: %s (cutoff %.2f pp)\n", TR[k], paste(W[get(paste0("top_", k)) == 1, st], collapse = " "), W[get(paste0("top_", k)) == 1, min(get(paste0("d_", k)))]))
cat(sprintf("Returns-weighted means: d_total %.2f, d_gross %.2f, d_cap %.2f pp; SD across states d_total %.2f, d_gross %.2f, d_cap %.2f; corr(d_gross, d_cap) %.2f\n", weighted.mean(W$d_total, W$n1), weighted.mean(W$d_gross, W$n1), weighted.mean(W$d_cap, W$n1), sd(W$d_total), sd(W$d_gross), sd(W$d_cap), cor(W$d_gross, W$d_cap)))

# ---- 2. dyad panels with the new regressors ----------------------------------------------------------------------------------
sp <- fread(file.path(DATA, "built/exposure/soi_state_salt_panel.csv"))
P <- list(`SOI returns` = fread(file.path(DATA, "built/soi/dg_dyad_panel_soi.csv"))[t <= 2019], `ACS household heads` = fread(file.path(DATA, "built/soi/dg_dyad_panel_acs.csv")))
for (nm in names(P)) { d <- merge(P[[nm]], sp[, .(o = fips, t = ty, N_o = n1)], by = c("o", "t"))
  d <- merge(d, W[, .(o = fips, dtot_o = d_total, dcap_o = d_cap, top_total_o = top_total, top_cap_o = top_cap)], by = "o"); d <- merge(d, W[, .(d = fips, dtot_d = d_total, dcap_d = d_cap)], by = "d")
  d[, `:=`(emig_r = 1e3 * n1 / N_o, net_r = 1e3 * (n1 - n1_rev) / N_o, d_total = dtot_o - dtot_d, d_cap = dcap_o - dcap_d, big4 = o %in% B4 | d %in% B4)]; P[[nm]] <- d }
es <- function(y, x, d) { m <- feols(as.formula(sprintf("%s ~ %s + i(t, %s, ref = 2017) + nst + %s | o + t", y, x, x, X)), d, vcov = "hetero")   # main effect of the dummy is absorbed by the origin FE and dropped
  as.data.table(coeftable(m), keep.rownames = "term")[grepl("^t::", term), .(year = as.integer(sub("t::(\\d+):.*", "\\1", term)), b = Estimate, se = `Std. Error`)][, n := nobs(m)] }
YS <- c(emig_r = "Out-migration per 1,000 origin returns", net_r = "Net out-migration per 1,000 origin returns")
XS <- c(top_total_o = "origin in top third, total", top_cap_o = "origin in top third, cap part", d_total = "(d_o - d_d) total, per pp", d_cap = "(d_o - d_d) cap part, per pp")
R <- rbindlist(lapply(names(P), \(src) rbindlist(lapply(names(YS), \(y) rbindlist(lapply(names(XS), \(x) es(y, x, P[[src]])[, `:=`(source = src, outcome = YS[y], regressor = x)]))))))
R[, `:=`(source = factor(source, names(P)), outcome = factor(outcome, YS))]
fwrite(R, file.path(OUT, "11_eff_rate.csv"))
cat("\n== Event studies, base 2017, their controls, origin + year FE, White SE; rates per 1,000 origin returns ==\n")
for (x in names(XS)) { cat(sprintf("  [%s]\n", XS[x]))
  for (src in names(P)) for (y in names(YS)) { r <- R[regressor == x & source == src & outcome == YS[y]][order(year)]
    cat(sprintf("    %-19s %-42s n=%5d | %s\n", src, YS[y], r$n[1], paste(sprintf("%d %+.3f (%.3f)", r$year, r$b, r$se), collapse = "; "))) } }
# ---- 3. scatter of state pairs -----------------------------------------------------------------------------------------------
S <- P[["SOI returns"]][, .(dy = mean(emig_r[t >= 2018]) - mean(emig_r[t %in% 2015:2017]), dy_n = mean(net_r[t >= 2018]) - mean(net_r[t %in% 2015:2017]), d_total = d_total[1], d_cap = d_cap[1], big4 = big4[1], both4 = o[1] %in% B4 & d[1] %in% B4), by = .(o, d)]
S <- merge(S, W[, .(o = fips, st_o = st)], by = "o"); S <- merge(S, W[, .(d = fips, st_d = st)], by = "d")
S[, `:=`(grp = factor(fifelse(both4, "pair among NY CA FL TX", fifelse(big4, "pair touching one of them", "other pairs")), c("other pairs", "pair touching one of them", "pair among NY CA FL TX")), lab = fifelse(both4, paste(st_o, st_d, sep = "→"), NA_character_))]
slope <- function(dd, yv, xv) { m <- summary(lm(dd[[yv]] ~ dd[[xv]])); sprintf("%+.3f (%.3f)", coef(m)[2, 1], coef(m)[2, 2]) }
cat("\n== Scatter slopes: change in rate (mean 2018-19 minus mean 2015-17, per 1,000 origin returns) per pp of d_o - d_d, OLS, unweighted ==\n")
for (k in names(TR)) for (s in c("all pairs", "pairs not touching NY CA FL TX")) { dd <- if (s == "all pairs") S else S[big4 == FALSE]
  cat(sprintf("  %-6s %-32s out %s | net %s\n", k, s, slope(dd, "dy", paste0("d_", k)), slope(dd, "dy_n", paste0("d_", k)))) }
sink(); cat(readLines(file.path(OUT, "11_eff_rate.txt")), sep = "\n")

# ---- figures -------------------------------------------------------------------------------------------------------------------
WL <- melt(W, id.vars = c("st", "d_total"), measure.vars = c("d_gross", "d_cap"), variable.name = "part", value.name = "v")[, part := factor(part, c("d_gross", "d_cap"), c("collections / AGI", "lost deduction value (cap)"))]
pS <- ggplot(WL, aes(reorder(st, d_total), v, fill = part)) + geom_col() + geom_point(data = W, aes(reorder(st, d_total), d_total), inherit.aes = FALSE, size = 1) + coord_flip() + scale_fill_manual(values = c("grey70", unname(COL_SIDE["high"])), name = NULL) +
  labs(x = NULL, y = "change in effective post-itemisation state income tax rate, 2018 − 2017 (pp of AGI)", title = "Effective state income tax rate net of federal deductibility: change 2018 − 2017 (dot = total)", subtitle = "collections / AGI minus Σ_stub MTR × deducted state income tax / AGI; 2018 deduction limited pro rata by the $10k cap") + theme_ptax(9)
ggsave(file.path(FIG, "11_eff_rate_states.png"), pS, width = 7.5, height = 8.5, dpi = 150)
pE <- function(x, ttl, yl, fn) { p <- ggplot(R[regressor == x], aes(year, b, colour = source)) + geom_hline(yintercept = 0) + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey40") +
  geom_pointrange(aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se), position = position_dodge(width = .5), size = .3) + facet_wrap(~outcome, ncol = 1, scales = "free_y") +
  scale_colour_manual(values = unname(COL_SIDE), name = NULL) + scale_x_continuous(breaks = 2011:2020) + labs(x = "their year (SOI file t/t+1; ACS survey year t+1)", y = yl, title = ttl, subtitle = "base 2017, their controls, origin + year FE, White 95% CI; ACS has no 2019") + theme_ptax()
  ggsave(file.path(FIG, fn), p, width = 8, height = 7, dpi = 150) }
pE("top_total_o", "Origins in the top third of the total effective-rate change (17 states) vs the other 33", "top-third origin x year, per 1,000 origin returns", "11_es_topthird_total.png")
pE("top_cap_o", "Origins in the top third of the cap-induced effective-rate change (17 states) vs the other 33", "top-third origin x year, per 1,000 origin returns", "11_es_topthird_cap.png")
pE("d_total", "Continuous: (d_tau_o − d_tau_d) x year, total change", "per pp of the origin − destination effective-rate change, per 1,000 origin returns", "11_es_cont_total.png")
pE("d_cap", "Continuous: (d_tau_o − d_tau_d) x year, cap part only", "per pp of the origin − destination cap-induced rate change, per 1,000 origin returns", "11_es_cont_cap.png")
pP <- function(xv, ttl, fn) { SS <- melt(S, id.vars = c("o", "d", xv, "grp", "lab"), measure.vars = c("dy", "dy_n"), variable.name = "outcome", value.name = "dy")[, outcome := factor(outcome, c("dy", "dy_n"), c("out-migration rate: mean 2018–19 − mean 2015–17", "net out-migration rate: mean 2018–19 − mean 2015–17"))]
  p <- ggplot(SS[order(grp)], aes(.data[[xv]], dy, colour = grp)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 0, colour = "grey60") + geom_point(alpha = .6, size = 1.2) +
    geom_smooth(data = SS[grp == "other pairs"], method = "lm", se = FALSE, colour = "grey30", linewidth = .6, formula = y ~ x) + geom_text_repel(aes(label = lab), size = 2.6, show.legend = FALSE, max.overlaps = 20, na.rm = TRUE) +
    facet_wrap(~outcome, ncol = 1) + coord_cartesian(ylim = c(-1, 1)) + scale_colour_manual(values = c("grey65", unname(COL_SIDE["low"]), unname(COL_SIDE["high"])), name = NULL) +
    labs(x = sprintf("%s, origin − destination (pp of AGI)", ttl), y = "change in migration rate per 1,000 origin returns", title = sprintf("2,450 ordered state pairs: %s and the change in migration rates", ttl), subtitle = "SOI returns; line = OLS on the pairs not touching NY CA FL TX; y axis cut at ±1 (a few small-state pairs lie outside)") + theme_ptax()
  ggsave(file.path(FIG, fn), p, width = 9, height = 9, dpi = 150) }
pP("d_total", "total effective-rate change 2018 − 2017", "11_scatter_total.png"); pP("d_cap", "cap-induced effective-rate change 2018 − 2017", "11_scatter_cap.png")
