# Diop & Green Figure 10 specification with base year 2017, in levels and per 1,000 origin returns (2026-11-09).
# Levels: thousands of households per dyad (their outcome). Rates: flow / returns of the origin in the first year of the
# SOI file (TY t = their year label, the pre-move stock from Historic Table 2) x 1,000, for out-migration and for net
# out-migration (out minus reverse flow, same denominator); the ACS flows use the same SOI denominator so the two
# sources are on one scale. Regressor dSALT (time-varying, theirs) and fixed at TY2017; their controls incl. ln population;
# origin + year FE; White SE; reference year 2017. Samples: all dyads, dyads touching NY CA FL TX, all other dyads;
# SOI 2011-19 and ACS head flows (their years 2011-18, 2020).
# Elasticities from the rate version: eps_t = n_d b_t / (1000 k), the stock elasticity per year (09), N cancels.
# Inputs: data/built/soi/dg_dyad_panel_{soi,acs}.csv (06), data/built/exposure/soi_state_salt_panel.csv, data/built/acs_itemizer/soi_state_stub10.csv.
# Outputs: output/designs/acs_itemizer/10_base2017.{txt,csv}, figures/10_fig10_base2017_{levels,rates}.png, 10_fig10_base2017_{levels,rates}_split.png
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures"); BUILT <- file.path(DATA, "built/acs_itemizer")
B4 <- c(36, 6, 12, 48); FED_ATR <- 0.147; XV <- c("pc_income", "pop", "hpi", "dhpi", "unemp", "gdp_growth"); X <- paste(c(paste0(XV, "_o"), paste0(XV, "_d")), collapse = " + ")
sp <- fread(file.path(DATA, "built/exposure/soi_state_salt_panel.csv"))
P <- list(`SOI returns` = fread(file.path(DATA, "built/soi/dg_dyad_panel_soi.csv"))[t <= 2019], `ACS household heads` = fread(file.path(DATA, "built/soi/dg_dyad_panel_acs.csv")))
for (nm in names(P)) { d <- merge(P[[nm]], sp[, .(o = fips, t = ty, N_o = n1)], by = c("o", "t"))
  d[, `:=`(emig_r = 1e3 * n1 / N_o, net_r = 1e3 * (n1 - n1_rev) / N_o, big4 = o %in% B4 | d %in% B4)]; P[[nm]] <- d }
# k as in 07 / 09
mtr <- c(.10, .10, .10, .12, .12, .22, .24, .32, .35, .37); s10 <- fread(file.path(BUILT, "soi_state_stub10.csv"))[year == 2017 & state != 11]
st <- merge(s10[, .(lost = sum(mtr[agi_stub] * n_salt * pmax(0, a_salt / pmax(n_salt, 1) - 10))), by = .(fips = as.integer(state))], sp[ty == 2017, .(fips, n1, agi, salt = salt_inc / agi)], by = "fips")[, dln := -lost / (agi * (1 - FED_ATR))]
k <- unname(coef(feols(dln ~ salt, st, weights = ~n1))["salt"])

es <- function(y, x, d) { m <- feols(as.formula(sprintf("%s ~ %s + i(t, %s, ref = 2017) + nst + %s | o + t", y, x, x, X)), d, vcov = "hetero")
  as.data.table(coeftable(m), keep.rownames = "term")[grepl("^t::", term), .(year = as.integer(sub("t::(\\d+):.*", "\\1", term)), b = Estimate, se = `Std. Error`)][, `:=`(main = unname(coef(m)[x]), n = nobs(m))] }
S <- list(`all dyads` = quote(TRUE), `dyads with NY CA FL TX` = quote(big4 == TRUE), `all other dyads` = quote(big4 == FALSE))
YS <- c(emig = "Out-migration (k households)", net = "Net out-migration (k households)", emig_r = "Out-migration per 1,000 origin returns", net_r = "Net out-migration per 1,000 origin returns")
R <- rbindlist(lapply(names(P), \(src) rbindlist(lapply(names(S), \(s) rbindlist(lapply(names(YS), \(y) rbindlist(lapply(c("dsalt", "dsalt17"), \(x)
  es(y, x, P[[src]][eval(S[[s]])])[, `:=`(source = src, sample = s, outcome = y, regressor = x)]))))))))
R[, `:=`(form = fifelse(grepl("_r$", outcome), "rates", "levels"), outcome_lab = factor(YS[outcome], YS), source = factor(source, names(P)), sample = factor(sample, names(S)))]
fwrite(R, file.path(OUT, "10_base2017.csv"))
sink(file.path(OUT, "10_base2017.txt"))
cat("Figure 10 specification, reference year 2017, their controls, origin + year FE, White SE. Levels: k households per dyad per unit dSALT. Rates: per 1,000 origin returns (TY t stock) per unit dSALT.\n")
for (x in c("dsalt", "dsalt17")) { cat(sprintf("\n== regressor %s ==\n", if (x == "dsalt") "dSALT time-varying (theirs)" else "dSALT fixed at TY2017"))
  for (src in names(P)) for (y in names(YS)) for (s in names(S)) { r <- R[source == src & outcome == y & sample == s & regressor == x][order(year)]
    cat(sprintf("  %-19s %-42s %-24s n=%5d | %s\n", src, YS[y], s, r$n[1], paste(sprintf("%d %+.2f (%.2f)", r$year, r$b, r$se), collapse = "; "))) } }
cat("\nMean rates 2011-17 (per 1,000 origin returns): "); for (src in names(P)) for (s in names(S)) cat(sprintf("%s / %s: out %.2f, |net| %.2f; ", src, s, P[[src]][eval(S[[s]]) & t <= 2017, mean(emig_r)], P[[src]][eval(S[[s]]) & t <= 2017, mean(abs(net_r))]))
cat("\n\n== Stock elasticities per year from the rate version, eps_t = n_d b_t / (1000 k), k =", round(k, 3), "(SOI, dSALT fixed at TY2017, base 2017; n_d = 49 all / big-four origins, 45 other) ==\n")
E <- R[source == "SOI returns" & form == "rates" & regressor == "dsalt17" & year >= 2018][, n_d := fifelse(sample == "all other dyads", 45, 49)][, `:=`(eps = n_d * b / (1e3 * k), eps_se = n_d * se / (1e3 * abs(k)))]
for (s in names(S)) for (y in c("emig_r", "net_r")) { r <- E[sample == s & outcome == y][order(year)]
  cat(sprintf("  %-24s %-6s 2018 %+6.3f (%5.3f)  2019 %+6.3f (%5.3f)  cumulative %+6.3f (%5.3f)\n", s, sub("_r", "", y), r$eps[1], r$eps_se[1], r$eps[2], r$eps_se[2], sum(r$eps), sqrt(sum(r$eps_se^2)))) }
sink(); cat(readLines(file.path(OUT, "10_base2017.txt")), sep = "\n")

plot_es <- function(d, colour_var, ttl, sub, fn, w = 11) { p <- ggplot(d, aes(year, b, colour = .data[[colour_var]])) + geom_hline(yintercept = 0) + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey40") +
  geom_pointrange(aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se), position = position_dodge(width = .5), size = .3) + facet_grid(outcome_lab ~ source, scales = "free_y") +
  scale_colour_manual(values = unname(COL_SIDE), name = NULL) + scale_x_continuous(breaks = 2012:2020) +
  labs(x = "their year (SOI file t/t+1; ACS survey year t+1)", y = "dSALT x year (base 2017)", title = ttl, subtitle = sub) + theme_ptax()
  ggsave(file.path(FIG, fn), p, width = w, height = 7, dpi = 150) }
for (f in c("levels", "rates")) { d <- R[form == f & regressor == "dsalt"]
  plot_es(d[sample == "all dyads"][, src := source], "src", sprintf("Figure 10 specification, base 2017, %s: all dyads", f), "time-varying dSALT (theirs), their controls, origin + year FE, White 95% CI; ACS has no 2019", sprintf("10_fig10_base2017_%s.png", f))
  plot_es(d[sample != "all dyads"][, sample := droplevels(sample)], "sample", sprintf("Figure 10 specification, base 2017, %s: dyads touching NY CA FL TX vs all other dyads", f), "time-varying dSALT (theirs), their controls, origin + year FE, White 95% CI; ACS has no 2019", sprintf("10_fig10_base2017_%s_split.png", f)) }
