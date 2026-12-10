# Binscatters of Data Axle modelled income (find) against HMDA applicant income for linked home buyers:
# levels (inc_levels.sql) and changes between two purchases of the same family (inc_changes.sql).
# Inputs: output/validation/linked/inc_levels_bins.csv, inc_changes_bins.csv (Bouchet aggregates, 20 quantile bins).
source("code/R/paths.R")
suppressMessages({library(ggplot2); library(data.table)})
od <- out_dir("validation/linked")

base <- function(p) p + theme_minimal(base_size = 11) + theme(panel.grid.minor = element_blank(), plot.title.position = "plot")
band <- function(p) p +
  geom_abline(slope = 1, intercept = 0, linetype = "dashed", colour = "grey55") +
  geom_ribbon(aes(ymin = y_p25, ymax = y_p75), fill = "#2a6fdb", alpha = 0.15) +
  geom_line(aes(y = y_med), colour = "#2a6fdb") + geom_point(aes(y = y_med), colour = "#2a6fdb", size = 1.8) +
  geom_point(aes(y = y_mean), colour = "#d1495b", shape = 1, size = 1.8)

# levels: both directions, log axes
d <- fread(file.path(od, "inc_levels_bins.csv"))
d[, panel := factor(fifelse(kind == "by_hmda", "Bins of HMDA income  →  Data Axle income (find)",
                                               "Bins of Data Axle income (find)  →  HMDA income"))]
d[, panel := factor(panel, levels = levels(panel)[c(2, 1)])]
p <- band(ggplot(d, aes(x_med))) +
  scale_x_log10(breaks = c(10, 20, 50, 100, 200, 500)) + scale_y_log10(breaks = c(10, 20, 50, 100, 200, 500)) +
  coord_equal(xlim = c(12, 400), ylim = c(12, 400)) + facet_wrap(~panel) +
  labs(x = "Binned variable, bin median ($000, log)", y = "Other variable ($000, log)",
       title = "Data Axle modelled income vs HMDA applicant income, linked home buyers 2012–23",
       subtitle = "20 quantile bins, 25.5M purchases. Blue: median (band p25–p75); red circles: mean. Dashed: 45° line.")
ggsave(file.path(od, "inc_levels_binscatter.png"), base(p), width = 10, height = 5.4, dpi = 160, bg = "white")

# changes between two purchases: percent and dollars
d <- fread(file.path(od, "inc_changes_bins.csv"))
for (k in c("pct", "raw")) {
  u <- if (k == "pct") "%" else "$000"
  p <- band(ggplot(d[kind == k], aes(x_med)) +
              geom_hline(yintercept = 0, colour = "grey75") + geom_vline(xintercept = 0, colour = "grey75")) +
    labs(x = sprintf("Change in HMDA income between purchases (%s)", u),
         y = sprintf("Change in Data Axle income, find (%s)", u),
         title = sprintf("%s change in income between two purchases: Data Axle vs HMDA", if (k == "pct") "Percent" else "Dollar"),
         subtitle = paste0("Repeat buyers, consecutive purchases > 1 year apart at different parcels; 1.37M pairs.\n",
                           "20 quantile bins of the HMDA change. Blue: median Data Axle change (band p25–p75); red circles: mean. Dashed: 45° line."))
  ggsave(file.path(od, sprintf("inc_changes_%s.png", k)), base(p), width = 8.5, height = 5.6, dpi = 160, bg = "white")
}
