# Fake cap in 2015 (2026-11-09): their specification on the pre-TCJA years 2011-2017 only, base 2015, with the regressor's
# dispersion path shifted two years earlier: x_t = dSALT_t x SD(dSALT_{t+2}) / SD(dSALT_2017), so 2016 and 2017 carry the
# 2018-19 halving (factor 0.55) while 2011-15 are unchanged (factors 0.98-1.0). Nothing happened in 2015; any jump in the
# 2016-17 coefficients relative to the unscaled time-varying dSALT is the scale effect. Also shown: the unscaled dSALT and
# dSALT fixed at 2017, same years and base. Their controls, origin + year FE, all dyads; White and three-way SE.
# Input: data/built/soi/dg_dyad_panel_soi.csv (06). Outputs: output/designs/acs_itemizer/30_fake_cap_2015.{txt,csv}, figures/30_fake_cap_2015.png
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures")
XV <- c("pc_income", "pop", "hpi", "dhpi", "unemp", "gdp_growth"); X <- paste(c(paste0(XV, "_o"), paste0(XV, "_d")), collapse = " + ")
D0 <- fread(file.path(DATA, "built/soi/dg_dyad_panel_soi.csv"))[t <= 2019]; sdt <- D0[, .(sd = sd(dsalt)), by = t]; s17 <- sdt[t == 2017, sd]
D <- D0[t <= 2017][, `:=`(od = paste(o, d), ot = paste(o, t), dt = paste(d, t))]
D <- merge(D, sdt[, .(t = t - 2L, sd_shift = sd)], by = "t")[, x_fake := dsalt * sd_shift / s17]
cat("scale factor SD(dSALT_{t+2}) / SD(dSALT_2017) by year:", D[, round(sd_shift[1] / s17, 3), by = t][order(t), paste(t, V1, collapse = "; ")], "\n")
es <- function(y, x) { m <- feols(as.formula(sprintf("%s ~ %s + i(t, %s, ref = 2015) + nst + %s | o + t", y, x, x, X)), D, vcov = "hetero"); k <- grep("^t::", names(coef(m)))
  data.table(year = as.integer(sub("t::(\\d+):.*", "\\1", names(coef(m))[k])), b = coef(m)[k], se_w = se(m)[k], se_3 = se(m, vcov = ~od + ot + dt)[k], main = unname(coef(m)[x])) }
XS <- c(x_fake = "time-varying dSALT with the dispersion path shifted to 2015 (fake cap)", dsalt = "time-varying dSALT as observed", dsalt17 = "dSALT fixed at 2017")
YS <- c(emig = "Out-migration", net = "Net out-migration")
R <- rbindlist(lapply(names(XS), \(x) rbindlist(lapply(names(YS), \(y) es(y, x)[, `:=`(x = XS[x], y = YS[y])]))))
fwrite(R, file.path(OUT, "30_fake_cap_2015.csv"))
sink(file.path(OUT, "30_fake_cap_2015.txt"))
cat("Pre-TCJA years 2011-2017, base 2015, their specification, all dyads; k households per dyad per unit dSALT; White SE | three-way SE.\n")
for (xx in XS) for (yy in YS) { q <- R[x == xx & y == yy][order(year)]; cat(sprintf("  %-70s %-18s main %+6.1f | %s\n", xx, yy, q$main[1], paste(sprintf("%d %+.1f (%.1f | %.1f)", q$year, q$b, q$se_w, q$se_3), collapse = "; "))) }
sink(); cat(readLines(file.path(OUT, "30_fake_cap_2015.txt")), sep = "\n")
R[, `:=`(x = factor(x, XS), y = factor(y, YS))]
p <- ggplot(R, aes(year, b)) + geom_hline(yintercept = 0) + geom_vline(xintercept = 2015.5, linetype = 2, colour = "grey40") + geom_linerange(aes(ymin = b - 1.96 * se_3, ymax = b + 1.96 * se_3), colour = "grey55", linewidth = .4) +
  geom_pointrange(aes(ymin = b - 1.96 * se_w, ymax = b + 1.96 * se_w), colour = COL_SIDE["high"], size = .35, linewidth = .9) + facet_grid(y ~ x, scales = "free_y") + scale_x_continuous(breaks = 2011:2017) +
  labs(x = "their year (SOI file t/t+1)", y = "dSALT x year coefficient (base 2015), k households per dyad per unit", title = "Fake cap in 2015: the regressor's 2018-19 halving moved to 2016-17, real pre-TCJA flows", subtitle = "their specification, all dyads, 2011-2017; red = White 95% CI, grey = three-way clustered") + theme_ptax()
ggsave(file.path(FIG, "30_fake_cap_2015.png"), p, width = 12, height = 6.5, dpi = 150)
