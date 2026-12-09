# Ratio of the after-deduction gap under 2018 law to the after-deduction gap under 2017 law, by boundary point (from 08):
# r_b = d_net18 / d_net17; e.g. a 2% gap that the TCJA turns into 2.2% gives 1.1 (+10%). Shown for points whose 2017-law gap
# exceeds a floor (the ratio is undefined near zero and meaningless for negative gaps), with the shares at other floors.
suppressPackageStartupMessages({library(data.table); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/border_parcel")
R <- fread(file.path(OUT, "p08_salt_treatment_points.csv"))[, ratio := d_net18 / d_net17]
qs <- function(x) round(quantile(x, c(.1, .25, .5, .75, .9)), 3)
S <- rbindlist(lapply(c(0.1, 0.25, 0.5), function(fl) { x <- R[d_net17 > fl]
  data.table(floor_pp = fl, points = nrow(x), mean = mean(x$ratio), p10 = qs(x$ratio)[1], p25 = qs(x$ratio)[2], p50 = qs(x$ratio)[3], p75 = qs(x$ratio)[4], p90 = qs(x$ratio)[5],
             ratio_of_means = mean(x$d_net18) / mean(x$d_net17), sh_above1 = mean(x$ratio > 1)) }))
fwrite(S, file.path(OUT, "p08b_treatment_ratio.csv")); print(S[, lapply(.SD, function(z) round(z, 3))])
g <- ggplot(R[d_net17 > 0.25], aes(ratio)) + geom_histogram(binwidth = 0.01, fill = "#b2182b") + geom_vline(xintercept = 1, colour = "grey40") +
  coord_cartesian(xlim = c(0.85, 1.35)) + theme_ptax(9) +
  labs(x = "after-deduction gap under 2018 law / after-deduction gap under 2017 law", y = "boundary points",
       title = "How much the TCJA deduction changes alone scale the cross-border gap, by boundary point",
       subtitle = sprintf("2017 sales, local RDs at 8 km; %d points with a 2017-law gap above 0.25 pp; 1.10 = the gap 10%% wider", nrow(R[d_net17 > 0.25])))
ggsave(file.path(OUT, "p08b_treatment_ratio.png"), g, width = 7.5, height = 4.5, dpi = 150)
