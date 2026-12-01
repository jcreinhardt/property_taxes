# dSALT standardised within year (2026-11-09): their specification (levels, their controls, origin + year FE, base 2017, all
# dyads) with the time-varying dSALT z-scored across dyads within each year, next to the raw time-varying dSALT (per 2017 SD)
# and dSALT fixed at 2017 (per its SD). The z-score keeps the spacing of dyads (unlike a rank) and removes only the year's
# scale. Also the regressor's own dispersion by year (SD of dSALT across dyads; mean SALT / AGI of the top-decile and the
# other states) and the path the time-varying coefficient would follow under a constant gradient: beta_17 x SD_17 / SD_t.
# Input: data/built/soi/dg_dyad_panel_soi.csv (06). Outputs: output/designs/acs_itemizer/29_es_zscore.{txt,csv}, figures/29_es_zscore.png, 29_dsalt_dispersion.png
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2); library(patchwork)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures")
XV <- c("pc_income", "pop", "hpi", "dhpi", "unemp", "gdp_growth"); X <- paste(c(paste0(XV, "_o"), paste0(XV, "_d")), collapse = " + ")
D <- fread(file.path(DATA, "built/soi/dg_dyad_panel_soi.csv"))[t <= 2019][, `:=`(od = paste(o, d), ot = paste(o, t), dt = paste(d, t))]
sdt <- D[, .(sd_dsalt = sd(dsalt), sd_dsalt17 = sd(dsalt17)), by = t][order(t)]
D[, z_tv := dsalt / sd(dsalt), by = t]; D[, z_17 := dsalt17 / sd(dsalt17)]; D[, raw_tv := dsalt / sdt[t == 2017, sd_dsalt]]
es <- function(y, x) { m <- feols(as.formula(sprintf("%s ~ %s + i(t, %s, ref = 2017) + nst + %s | o + t", y, x, x, X)), D, vcov = "hetero"); k <- grep("^t::", names(coef(m)))
  data.table(year = as.integer(sub("t::(\\d+):.*", "\\1", names(coef(m))[k])), b = coef(m)[k], se_w = se(m)[k], se_3 = se(m, vcov = ~od + ot + dt)[k], main = unname(coef(m)[x])) }
XS <- c(raw_tv = "time-varying dSALT, per 2017 SD (theirs)", z_tv = "time-varying dSALT, z-scored within year", z_17 = "dSALT fixed at 2017, per SD")
YS <- c(emig = "Out-migration", net = "Net out-migration")
R <- rbindlist(lapply(names(XS), \(x) rbindlist(lapply(names(YS), \(y) es(y, x)[, `:=`(x = XS[x], y = YS[y])]))))
fwrite(R, file.path(OUT, "29_es_zscore.csv"))
# the regressor itself
sp <- fread(file.path(DATA, "built/exposure/soi_state_salt_panel.csv"))[ty %in% 2011:2019 & fips != 11, .(fips, t = ty, salt = 100 * salt_inc / agi)]
top <- sp[t == 2017][order(-salt)][1:5, fips]
S <- sp[, .(`top-5 SALT states (NY CA MD CT OR)` = mean(salt[fips %in% top]), `other 45 states` = mean(salt[!fips %in% top])), by = t]
sink(file.path(OUT, "29_es_zscore.txt"))
cat("Dispersion of the regressor across dyads by year (SD of dSALT) and mean SALT/AGI (%):\n"); print(merge(sdt, S[, t := as.integer(t)], by = "t")[, lapply(.SD, round, 4)])
cat("\nTheir specification, base 2017, all dyads, k households per dyad per unit of regressor; White SE | three-way SE:\n")
for (xx in XS) for (yy in YS) { q <- R[x == xx & y == yy][order(year)]; cat(sprintf("  %-44s %-18s main %+6.2f | %s\n", xx, yy, q$main[1], paste(sprintf("%d %+.2f (%.2f | %.2f)", q$year, q$b, q$se_w, q$se_3), collapse = "; "))) }
cat("\nConstant-gradient benchmark: if flows loaded on the 2017 ranking with the 2017 slope in every year, the raw time-varying coefficient per 2017 SD would be beta_17 x (SD_17 / SD_t - 1) relative to 2017:",
    paste(sprintf("%d %+.2f", sdt$t, R[x == XS["z_17"] & y == "Net out-migration", main[1]] * (sdt[t == 2017, sd_dsalt] / sdt$sd_dsalt - 1)), collapse = "; "), "(net)\n")
sink(); cat(readLines(file.path(OUT, "29_es_zscore.txt")), sep = "\n")
R[, `:=`(x = factor(x, XS), y = factor(y, YS))]
p <- ggplot(R, aes(year, b)) + geom_hline(yintercept = 0) + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey40") + geom_linerange(aes(ymin = b - 1.96 * se_3, ymax = b + 1.96 * se_3), colour = "grey55", linewidth = .4) +
  geom_pointrange(aes(ymin = b - 1.96 * se_w, ymax = b + 1.96 * se_w), colour = COL_SIDE["high"], size = .35, linewidth = .9) + facet_grid(y ~ x, scales = "free_y") + scale_x_continuous(breaks = 2011:2019) +
  labs(x = "their year (SOI file t/t+1)", y = "coefficient per SD of regressor (base 2017), k households per dyad", title = "Their specification: raw time-varying dSALT vs dSALT standardised within year vs fixed 2017 dSALT", subtitle = "all dyads, their controls, origin + year FE; red = White 95% CI, grey = three-way clustered") + theme_ptax()
ggsave(file.path(FIG, "29_es_zscore.png"), p, width = 12, height = 6.5, dpi = 150)
SL <- melt(S, id.vars = "t", variable.name = "group", value.name = "salt")
p1 <- ggplot(SL, aes(t, salt, colour = group)) + geom_line() + geom_point() + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey40") + scale_colour_manual(values = unname(COL_SIDE), name = NULL) + scale_x_continuous(breaks = 2011:2019) + labs(x = NULL, y = "% of AGI", title = "SALT / AGI (itemised state income tax deductions over AGI)") + theme_ptax()
p2 <- ggplot(sdt, aes(t, sd_dsalt)) + geom_line(colour = COL_SIDE["high"]) + geom_point(colour = COL_SIDE["high"]) + geom_hline(aes(yintercept = sd_dsalt17[1]), linetype = 3) + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey40") + scale_x_continuous(breaks = 2011:2019) + labs(x = NULL, y = "SD across dyads", title = "Dispersion of dSALT across the 2,450 dyads (dotted = fixed 2017)") + theme_ptax()
ggsave(file.path(FIG, "29_dsalt_dispersion.png"), p1 + p2, width = 11, height = 4.2, dpi = 150)
