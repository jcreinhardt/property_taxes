# Joint vs non-joint share of returns by AGI, United States, TY1997-2023 (user, 2026-12-01): raw (a step per SOI AGI class)
# and smoothed (linear in AGI). Joint and non-joint only: 2002-2011 files record no single or head-of-household counts.
# Raw: joint share = joint returns / returns in each class of Historic Table 2 (14_ht2_bins.py), drawn over the class's
# AGI range. Smoothed: the class shares placed at the class's mean AGI per return (AGI / returns) and interpolated linearly
# in AGI (dollars, not logs) between these points, constant beyond the first and last; the two shares are interpolated with
# the same weights, so they sum to 1 everywhere. The classes of AGI <= 0 (1997-2001 "breakeven and loss", 2010+ "under $1")
# have no place on the log axis and are left out of both figures; 2002-2009's lowest class (under $20k / $30k / $50k)
# includes them. Axis from $1,000 to $10m: the lowest class starts at the left edge, the open top class ends at the right.
# Input: data/built/soi/ht2_state_bins.csv (area US). Outputs: output/build/soi/figures/15_filing_status_{raw,smooth}.{png,pdf},
#   output/build/soi/15_filing_status_smooth.csv (year, agi, joint share on the plotting grid).
suppressPackageStartupMessages({library(data.table); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("build/soi"); FIG <- out_dir("build/soi/figures")
qpdf <- function(filename, ...) grDevices::quartz(type = "pdf", file = filename, ...)
XL <- c(1e3, 1e7); COL <- c(Joint = "#2166ac", `Non-joint` = "grey82")
d <- fread(file.path(DATA, "built/soi/ht2_state_bins.csv"))[area == "US" & hi > 1][, `:=`(s = joint / returns, m = 1e3 * agi / returns)]
stopifnot(d[, all(is.finite(s) & s >= 0 & s <= 1)], d[, uniqueN(year)] == 27)
d[, `:=`(x0 = pmax(lo, XL[1]), x1 = pmin(hi, XL[2]))]
cat("Classes on the plot by year:\n"); print(d[, .(classes = .N, knots = paste(format(round(m / 1e3), big.mark = ","), collapse = " ")), by = year])

R <- rbind(d[, .(year, x0, x1, ymin = 0, ymax = s, status = "Joint")], d[, .(year, x0, x1, ymin = s, ymax = 1, status = "Non-joint")])[, status := factor(status, names(COL))]
grid <- 10^seq(log10(XL[1]), log10(XL[2]), length.out = 400)
S <- d[order(year, m), .(agi = grid, s = approx(m, s, xout = grid, rule = 2)$y), by = year]
fwrite(S, file.path(OUT, "15_filing_status_smooth.csv"))
S2 <- rbind(S[, .(year, agi, ymin = 0, ymax = s, status = "Joint")], S[, .(year, agi, ymin = s, ymax = 1, status = "Non-joint")])[, status := factor(status, names(COL))]

base <- function(g, cap) g + facet_wrap(~year, ncol = 7) +
  scale_fill_manual(values = COL, name = NULL) +
  scale_x_log10(limits = XL, breaks = c(1e4, 1e5, 1e6), labels = c("10k", "100k", "1m"), expand = c(0, 0)) +
  scale_y_continuous(limits = c(0, 1), breaks = c(0, .5, 1), labels = c("0", "0.5", "1"), expand = c(0, 0)) +
  labs(x = "Adjusted gross income ($, log scale)", y = "Share of returns", caption = cap) +
  theme_ptax(9) + theme(panel.grid = element_blank(), panel.spacing = unit(0.5, "lines"), strip.text = element_text(face = "bold", size = 8.5),
                        axis.text = element_text(size = 6.5), plot.caption = element_text(hjust = 0, size = 7, colour = "grey30"), plot.caption.position = "plot")
CAP0 <- "IRS SOI Historic Table 2, United States (2003: sum of the states, DC and other areas). Joint = married filing jointly; non-joint = all other returns.\nReturns with AGI <= 0 are not shown where they form their own class (1997-2001, 2010-2023)."
g1 <- base(ggplot(R) + geom_rect(aes(xmin = x0, xmax = x1, ymin = ymin, ymax = ymax, fill = status), colour = "white", linewidth = 0.15),
           paste0(CAP0, "\nEach bar is one AGI class of the table: 12 classes in 1997-2001, 7 in 2002, 6 in 2003, 5 in 2004-2009 (top: $200k+), 9 in 2010-2011, 10 from 2012."))
g2 <- base(ggplot(S2) + geom_ribbon(aes(agi, ymin = ymin, ymax = ymax, fill = status)) + geom_point(data = d, aes(m, s), size = 0.45, colour = "grey15"),
           paste0(CAP0, "\nSmoothed: each class's share placed at its mean AGI per return (dots) and interpolated linearly in AGI; constant beyond the first and last class."))
for (k in list(list(g1, "raw"), list(g2, "smooth"))) {
  ggsave(file.path(FIG, sprintf("15_filing_status_%s.png", k[[2]])), k[[1]], width = 11, height = 7, dpi = 300, bg = "white")
  ggsave(file.path(FIG, sprintf("15_filing_status_%s.pdf", k[[2]])), k[[1]], width = 11, height = 7, bg = "white", device = qpdf) }
