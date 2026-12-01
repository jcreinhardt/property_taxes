# Event studies with the 2018 - 2017 change in the post-itemisation state income tax rate as treatment (2026-11-09): same
# layout as 10 / 15 (base 2017, their controls, origin + year FE, White SE; SOI and ACS; dyads touching NY CA FL TX vs all
# other dyads), regressor DIFF_o - DIFF_d (12: change in schedule ATR minus federal deduction value, pp of AGI) with its
# main effect, outcomes per 1,000 origin returns (TY t stock) and in levels (k households per dyad).
# Inputs: data/built/soi/dg_dyad_panel_{soi,acs}.csv (06), data/built/exposure/soi_state_salt_panel.csv, output/designs/acs_itemizer/12_rates_states.csv.
# Outputs: output/designs/acs_itemizer/16_es_diff.{txt,csv}, figures/16_es_diff_split_{rates,levels}.png
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures")
B4 <- c(36, 6, 12, 48); XV <- c("pc_income", "pop", "hpi", "dhpi", "unemp", "gdp_growth"); X <- paste(c(paste0(XV, "_o"), paste0(XV, "_d")), collapse = " + ")
sp <- fread(file.path(DATA, "built/exposure/soi_state_salt_panel.csv")); W <- fread(file.path(OUT, "12_rates_states.csv"))[, .(fips, LEVEL, DIFF)]
P <- list(`SOI returns` = fread(file.path(DATA, "built/soi/dg_dyad_panel_soi.csv"))[t <= 2019], `ACS household heads` = fread(file.path(DATA, "built/soi/dg_dyad_panel_acs.csv")))
for (nm in names(P)) { d <- merge(P[[nm]], sp[, .(o = fips, t = ty, N_o = n1)], by = c("o", "t"))
  d <- merge(d, W[, .(o = fips, L_o = DIFF)], by = "o"); d <- merge(d, W[, .(d = fips, L_d = DIFF)], by = "d")
  d[, `:=`(emig_r = 1e3 * n1 / N_o, net_r = 1e3 * (n1 - n1_rev) / N_o, level = L_o - L_d, big4 = o %in% B4 | d %in% B4)]; P[[nm]] <- d }
es <- function(y, d) { m <- feols(as.formula(sprintf("%s ~ level + i(t, level, ref = 2017) + nst + %s | o + t", y, X)), d, vcov = "hetero")
  as.data.table(coeftable(m), keep.rownames = "term")[grepl("^t::", term), .(year = as.integer(sub("t::(\\d+):.*", "\\1", term)), b = Estimate, se = `Std. Error`)][, `:=`(main = unname(coef(m)["level"]), n = nobs(m))] }
YS <- c(emig = "Out-migration (k households)", net = "Net out-migration (k households)", emig_r = "Out-migration per 1,000 origin returns", net_r = "Net out-migration per 1,000 origin returns")
G <- c(`dyads with NY CA FL TX` = TRUE, `all other dyads` = FALSE)
R <- rbindlist(lapply(names(P), \(src) rbindlist(lapply(names(G), \(s) rbindlist(lapply(names(YS), \(y) es(y, P[[src]][big4 == G[s]])[, `:=`(source = src, sample = s, outcome = y)]))))))
R[, `:=`(source = factor(source, names(P)), sample = factor(sample, names(G)), outcome_lab = factor(YS[outcome], YS), form = fifelse(grepl("_r$", outcome), "rates", "levels"))]
fwrite(R, file.path(OUT, "16_es_diff.csv"))
sink(file.path(OUT, "16_es_diff.txt"))
cat("Treatment: DIFF_o - DIFF_d, 2018 - 2017 change in the post-itemisation state income tax rate, origin - destination (pp of AGI). Base 2017, their controls, origin + year FE, White SE. Coefficients per pp of the difference.\n")
for (src in names(P)) for (s in names(G)) for (y in names(YS)) { r <- R[source == src & sample == s & outcome == y][order(year)]
  cat(sprintf("  %-19s %-24s %-42s n=%5d main %+6.3f | %s\n", src, s, YS[y], r$n[1], r$main[1], paste(sprintf("%d %+.3f (%.3f)", r$year, r$b, r$se), collapse = "; "))) }
sink(); cat(readLines(file.path(OUT, "16_es_diff.txt")), sep = "\n")
for (f in c("rates", "levels")) { p <- ggplot(R[form == f], aes(year, b, colour = sample)) + geom_hline(yintercept = 0) + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey40") +
  geom_pointrange(aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se), position = position_dodge(width = .5), size = .3) + facet_grid(outcome_lab ~ source, scales = "free_y") +
  scale_colour_manual(values = unname(COL_SIDE), name = NULL) + scale_x_continuous(breaks = 2011:2020) +
  labs(x = "their year (SOI file t/t+1; ACS survey year t+1)", y = "(DIFF_o − DIFF_d) x year, per pp (base 2017)", title = sprintf("Treatment: 2018 − 2017 change in the post-itemisation state income tax rate, origin − destination, %s", f), subtitle = "their controls, origin + year FE, White 95% CI; dyads touching NY CA FL TX vs all other dyads; ACS has no 2019") + theme_ptax()
  ggsave(file.path(FIG, sprintf("16_es_diff_split_%s.png", f)), p, width = 11, height = 7, dpi = 150) }
