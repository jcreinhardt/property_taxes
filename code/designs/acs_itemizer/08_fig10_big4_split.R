# Diop & Green Figure 10 specification on two complementary subsamples (2026-11-09): dyads with NY, CA, FL or TX as
# origin or destination (4 x 49 x 2 - 12 = 380 ordered dyads a year) vs all other dyads (46 x 45 = 2,070).
# y_odt ~ dSALT + dSALT x year (ref 2011) + no-sales-tax + their 12 controls | origin + year, White SE, SOI 2011-2019,
# out-migration and net out-migration (out minus reverse flow), thousands of households per dyad per unit dSALT; on the
# SOI returns and on the ACS household-head flows (their years 2011-18 and 2020; no ACS 2020 survey).
# Inputs: data/built/soi/dg_dyad_panel_{soi,acs}.csv (06). Outputs: output/designs/acs_itemizer/08_big4_split.{txt,csv}, figures/08_fig10_big4_split.png
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures")
B4 <- c(36, 6, 12, 48); XV <- c("pc_income", "pop", "hpi", "dhpi", "unemp", "gdp_growth"); X <- paste(c(paste0(XV, "_o"), paste0(XV, "_d")), collapse = " + ")
P <- list(`SOI returns` = fread(file.path(DATA, "built/soi/dg_dyad_panel_soi.csv"))[t <= 2019], `ACS household heads` = fread(file.path(DATA, "built/soi/dg_dyad_panel_acs.csv")))
for (d in P) d[, big4 := o %in% B4 | d %in% B4]
es <- function(y, d) { m <- feols(as.formula(sprintf("%s ~ dsalt + i(t, dsalt, ref = 2011) + nst + %s | o + t", y, X)), d, vcov = "hetero")
  as.data.table(coeftable(m), keep.rownames = "term")[grepl("^t::", term), .(year = as.integer(sub("t::(\\d+):.*", "\\1", term)), b = Estimate, se = `Std. Error`)][, `:=`(main = coef(m)["dsalt"], n = nobs(m))] }
G <- c(`dyads with NY, CA, FL or TX` = TRUE, `all other dyads` = FALSE); YS <- c(emig = "Out-migration", net = "Net out-migration")
R <- rbindlist(lapply(names(P), \(src) rbindlist(lapply(names(G), \(s) rbindlist(lapply(names(YS), \(y) es(y, P[[src]][big4 == G[s]])[, `:=`(outcome = YS[y], sample = s, source = src)]))))))
R[, `:=`(outcome = factor(outcome, YS), sample = factor(sample, names(G)), source = factor(source, names(P)))]
fwrite(R, file.path(OUT, "08_big4_split.csv"))
sink(file.path(OUT, "08_big4_split.txt"))
cat("Figure 10 specification by subsample (their controls, origin + year FE, White SE; k households per dyad per unit dSALT, base 2011). SOI 2011-19; ACS heads 2011-18 + 2020 (their labels; survey year = label + 1).\n")
for (src in levels(R$source)) for (s in levels(R$sample)) for (y in levels(R$outcome)) { r <- R[source == src & sample == s & outcome == y][order(year)]
  cat(sprintf("  %-19s %-28s %-18s n=%5d  dSALT %+6.1f | %s\n", src, s, y, r$n[1], r$main[1], paste(sprintf("%d %+.1f (%.1f)", r$year, r$b, r$se), collapse = "; "))) }
for (src in names(P)) cat(sprintf("Mean out-flow 2011-17 per dyad (k), %s: with the four %.3f | other %.3f\n", src, P[[src]][big4 == TRUE & t <= 2017, mean(emig)], P[[src]][big4 == FALSE & t <= 2017, mean(emig)]))
sink(); cat(readLines(file.path(OUT, "08_big4_split.txt")), sep = "\n")
p <- ggplot(R, aes(year, b, colour = sample)) + geom_hline(yintercept = 0) + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey40") +
  geom_pointrange(aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se), position = position_dodge(width = .5), size = .3) + facet_grid(outcome ~ source, scales = "free_y") +
  scale_colour_manual(values = unname(COL_SIDE), name = NULL) + scale_x_continuous(breaks = 2012:2020) +
  labs(x = "their year (SOI file t/t+1; ACS survey year t+1)", y = "dSALT x year, k households per dyad per unit dSALT (base 2011)",
       title = "Diop & Green Figure 10 specification: dyads touching NY, CA, FL or TX vs all other dyads", subtitle = "their controls, origin + year FE, White 95% CI; ACS has no point for 2019 (survey year 2020)") + theme_ptax()
ggsave(file.path(FIG, "08_fig10_big4_split.png"), p, width = 11, height = 7, dpi = 150)
