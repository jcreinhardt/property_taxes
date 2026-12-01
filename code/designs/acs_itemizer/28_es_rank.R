# Rank instead of level of the regressor (2026-11-09): their specification (levels, their controls, origin + year FE, base 2017,
# all dyads) with dSALT replaced by its percentile rank across the 2,450 dyads within each year (0-1, time-varying), next to
# the time-varying dSALT itself (standardised by its 2017 SD) and the rank of the fixed 2017 dSALT. A rank keeps the
# cross-dyad ordering of the time-varying regressor and discards its scale, so the gap between the first two shows the
# scale effect of the 2018 halving. Out- and net out-migration; White and three-way SE.
# Input: data/built/soi/dg_dyad_panel_soi.csv (06). Outputs: output/designs/acs_itemizer/28_es_rank.{txt,csv}, figures/28_es_rank.png
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures")
XV <- c("pc_income", "pop", "hpi", "dhpi", "unemp", "gdp_growth"); X <- paste(c(paste0(XV, "_o"), paste0(XV, "_d")), collapse = " + ")
D <- fread(file.path(DATA, "built/soi/dg_dyad_panel_soi.csv"))[t <= 2019][, `:=`(od = paste(o, d), ot = paste(o, t), dt = paste(d, t))]
D[, rank_tv := (frank(dsalt) - 0.5) / .N, by = t]; D[, rank_17 := (frank(dsalt17) - 0.5) / .N, by = t]; D[, dsalt_z := dsalt / D[t == 2017, sd(dsalt)]]
cat("rank correlation of time-varying dSALT with its 2017 values, by year:", D[, round(cor(rank_tv, rank_17), 3), by = t][order(t), paste(t, V1, collapse = "; ")], "\n")
es <- function(y, x) { m <- feols(as.formula(sprintf("%s ~ %s + i(t, %s, ref = 2017) + nst + %s | o + t", y, x, x, X)), D, vcov = "hetero"); k <- grep("^t::", names(coef(m)))
  data.table(year = as.integer(sub("t::(\\d+):.*", "\\1", names(coef(m))[k])), b = coef(m)[k], se_w = se(m)[k], se_3 = se(m, vcov = ~od + ot + dt)[k], main = unname(coef(m)[x])) }
XS <- c(dsalt_z = "time-varying dSALT (per 2017 SD)", rank_tv = "percentile rank of time-varying dSALT, by year", rank_17 = "percentile rank of dSALT fixed at 2017")
R <- rbindlist(lapply(names(XS), \(x) rbindlist(lapply(c(emig = "Out-migration", net = "Net out-migration"), \(y) es(names(which(c(emig = "Out-migration", net = "Net out-migration") == y)), x)[, `:=`(x = XS[x], y = y)]))))
fwrite(R, file.path(OUT, "28_es_rank.csv"))
sink(file.path(OUT, "28_es_rank.txt"))
cat("Their specification, base 2017, all dyads; coefficient per unit of regressor (SD of 2017 dSALT; full 0-1 range of the rank), k households per dyad; White SE | three-way SE.\n")
for (xx in XS) for (yy in c("Out-migration", "Net out-migration")) { q <- R[x == xx & y == yy][order(year)]; cat(sprintf("  %-46s %-18s main %+6.1f | %s\n", xx, yy, q$main[1], paste(sprintf("%d %+.1f (%.1f | %.1f)", q$year, q$b, q$se_w, q$se_3), collapse = "; "))) }
sink(); cat(readLines(file.path(OUT, "28_es_rank.txt")), sep = "\n")
R[, `:=`(x = factor(x, XS), y = factor(y, c("Out-migration", "Net out-migration")))]
p <- ggplot(R, aes(year, b)) + geom_hline(yintercept = 0) + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey40") + geom_linerange(aes(ymin = b - 1.96 * se_3, ymax = b + 1.96 * se_3), colour = "grey55", linewidth = .4) +
  geom_pointrange(aes(ymin = b - 1.96 * se_w, ymax = b + 1.96 * se_w), colour = COL_SIDE["high"], size = .35, linewidth = .9) + facet_grid(y ~ x, scales = "free_y") + scale_x_continuous(breaks = 2011:2019) +
  labs(x = "their year (SOI file t/t+1)", y = "regressor x year coefficient (base 2017), k households per dyad", title = "Their specification with the regressor's level vs its within-year rank", subtitle = "all dyads, their controls, origin + year FE; red = White 95% CI, grey = three-way clustered; the rank keeps the ordering of the time-varying dSALT and drops its scale") + theme_ptax()
ggsave(file.path(FIG, "28_es_rank.png"), p, width = 12, height = 6.5, dpi = 150)
