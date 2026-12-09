# Raw series of the cross-border gap: the aggregated pointwise discontinuity in each year (high-rate minus low-rate side), not
# differenced against 2017, for the effective rate (pp) and its log; pointwise (2016-density and uniform weights) and pooled.
suppressPackageStartupMessages({library(data.table); library(ggplot2)})
source("code/R/paths.R"); SRC <- commandArgs(TRUE)[1]; if (is.na(SRC)) SRC <- "corelogic"; OUT <- out_dir("designs/border_parcel")
a <- fread(file.path(OUT, sprintf("p05_%s_event_studies.csv", SRC)))[smp == "all" & outcome %in% c("eff_rate", "log_eff"), .(outcome, year, est = level, se = se_level, series = fifelse(weighting == "dens", "pointwise, 2016 density weights", "pointwise, uniform per km"))]
b <- fread(file.path(OUT, sprintf("p07_%s_pooled.csv", SRC)))[outcome %in% c("eff_rate", "log_eff"), .(outcome, year, est, se, series = "pooled by distance")]
d <- rbind(a, b)[, panel := fifelse(outcome == "eff_rate", "effective rate gap (pp)", "log effective rate gap")]
fwrite(d, file.path(OUT, sprintf("p05c_%s_gap_levels.csv", SRC)))
g <- ggplot(d, aes(year, est, colour = series)) + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey60") +
  geom_line() + geom_point(size = 1.3) + facet_wrap(~panel, scales = "free_y", ncol = 2) + theme_ptax(9) +
  scale_colour_manual(values = c("#b2182b", "#2166ac", "grey40")) + expand_limits(y = 0) +
  labs(x = NULL, y = "high-rate minus low-rate side, discontinuity at the line", colour = NULL,
       title = "The cross-border gap in effective property tax rates at sale, by year", subtitle = "aggregated border discontinuities, not differenced against 2017") +
  guides(colour = guide_legend(nrow = 1))
ggsave(file.path(OUT, sprintf("p05c_%s_gap_levels.png", SRC)), g, width = 8, height = 4, dpi = 150)
print(dcast(d, year ~ outcome + series, value.var = "est")[, lapply(.SD, round, 3)])
