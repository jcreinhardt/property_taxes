# Event-study figure from p05_<source>_event_studies.csv: yearly difference in discontinuities vs 2017 (high-rate minus low-rate
# side), all parcels, 2016-density and uniform-per-km weights, 95% intervals from the HAC-along-the-boundary SE (county-cluster
# where HAC is missing). Replaces the p05 figure, which plotted the estimation half with a scaling error.
suppressPackageStartupMessages({library(data.table); library(ggplot2)})
source("code/R/paths.R"); SRC <- commandArgs(TRUE)[1]; if (is.na(SRC)) SRC <- "corelogic"
OUT <- out_dir("designs/border_parcel")
d <- fread(file.path(OUT, sprintf("p05_%s_event_studies.csv", SRC)))[smp == "all" & kind == "main"]
lab <- c(eff_rate = "effective rate at sale (pp)", ratio = "assessment ratio at sale", log_bill = "log bill (t-1)", log_av = "log assessed value (t-1)",
         log_price = "log sale price", nominal = "nominal rate (pp)", sale_d = "arm's-length sale (share, within-parcel change)", turnover_d = "turnover (share, within-parcel change)", hh_turnover_d = "household turnover (share, within-address change)")
d <- d[outcome %in% names(lab)][, panel := factor(lab[outcome], lab)]
d[, se := fcoalesce(se_hac, se_diff)][year == 2017, `:=`(diff = 0, se = 0)]
d[, w := fifelse(weighting == "dens", "2016 density weights", "uniform per km")]
g <- ggplot(d, aes(year, diff, colour = w)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey60") +
  geom_pointrange(aes(ymin = diff - 1.96 * se, ymax = diff + 1.96 * se), size = 0.25, position = position_dodge(width = 0.4)) +
  facet_wrap(~panel, scales = "free_y", ncol = 2) + theme_ptax(9) + scale_colour_manual(values = c("#b2182b", "#2166ac")) +
  labs(x = NULL, y = "high-rate minus low-rate side, difference vs 2017", colour = NULL,
       title = "Parcel-level border event studies: yearly discontinuity minus the 2017 discontinuity",
       subtitle = "local-linear fits at boundary points (CTY aggregate bandwidth, fixed across years), aggregated with fixed weights; 95% CI, HAC along the boundary")
ggsave(file.path(OUT, sprintf("p05_%s_event_studies.png", SRC)), g, width = 8, height = 9.5, dpi = 150)
