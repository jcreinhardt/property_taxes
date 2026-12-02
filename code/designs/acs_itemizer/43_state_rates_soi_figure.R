# Post-itemisation state income tax rate by state, TY1997-2023, from TAXSIM on SOI returns (user, 2026-12-01): every state
# (50 + DC) a very light grey line, the returns-weighted mean over states in black, New York and Texas highlighted (user 2026-12-01: NY instead of CA) and
# labelled. House style (skill beamer-slides): slide size 5.8 x 2.8 in (full width under a one-line headline), theme_ptax(11),
# red = high-tax side (NY), blue = low-tax side (TX), grey = context, direct labels at 11 pt, no title or caption (the source
# goes in \source{} on the slide), vector PDF; a PNG of the same for viewing.
# Source line for the slide: "IRS SOI Historic Table 2 and TAXSIM; state income tax minus the federal value of its deduction,
# % of AGI; mean over states weighted by returns; ages enter in 2015."
# Input: data/built/soi/soi_taxsim_rates.csv (build/soi/17, tau). Outputs: output/designs/acs_itemizer/figures/43_state_rates_soi.{pdf,png}.
suppressPackageStartupMessages({library(data.table); library(ggplot2)})
source("code/R/paths.R"); FIG <- out_dir("designs/acs_itemizer/figures")
qpdf <- function(filename, ...) grDevices::quartz(type = "pdf", file = filename, ...)
S <- fread(file.path(DATA, "built/soi/soi_taxsim_rates.csv"))
M <- S[, .(tau = sum(tau * returns) / sum(returns)), by = year]
H <- S[st %in% c("NY", "TX")][, name := fifelse(st == "NY", "New York", "Texas")]
L <- rbind(H[year == max(year), .(year, tau, name, col = fifelse(st == "NY", COL_SIDE[["high"]], COL_SIDE[["low"]]))], M[year == max(year), .(year, tau, name = "Average", col = "black")])
cat(sprintf("Average %.2f (1997) %.2f (2017) %.2f (2018) %.2f (2023); NY %.2f -> %.2f (2017 -> 2018); TX %.2f -> %.2f\n", M[year == 1997, tau], M[year == 2017, tau], M[year == 2018, tau],
            M[year == 2023, tau], H[st == "NY" & year == 2017, tau], H[st == "NY" & year == 2018, tau], H[st == "TX" & year == 2017, tau], H[st == "TX" & year == 2018, tau]))
g <- ggplot() + annotate("segment", x = min(S$year), xend = max(S$year), y = 0, yend = 0, colour = "grey70", linewidth = 0.3) +
  geom_vline(xintercept = 2017.5, linetype = "22", colour = "grey55", linewidth = 0.3) +
  annotate("text", x = 2017.3, y = S[, max(tau)], label = "SALT cap", hjust = 1, vjust = 1, size = 9 / .pt, colour = "grey45") +
  geom_line(data = S, aes(year, tau, group = st), colour = "grey90", linewidth = 0.25) +
  geom_line(data = M, aes(year, tau), colour = "black", linewidth = 0.9) +
  geom_line(data = H, aes(year, tau, colour = st), linewidth = 0.8) +
  geom_text(data = L, aes(year + 0.4, tau, label = name), colour = L$col, hjust = 0, size = 11 / .pt) +
  scale_colour_manual(values = c(NY = COL_SIDE[["high"]], TX = COL_SIDE[["low"]]), guide = "none") +
  scale_x_continuous(breaks = seq(2000, 2020, 5), expand = expansion(add = c(0.5, 4.2))) +
  labs(x = NULL, y = "% of AGI") + theme_ptax(11) + theme(panel.grid.major.x = element_blank())
ggsave(file.path(FIG, "43_state_rates_soi.pdf"), g, width = 5.8, height = 2.8, bg = "white", device = qpdf)
ggsave(file.path(FIG, "43_state_rates_soi.png"), g, width = 5.8, height = 2.8, dpi = 300, bg = "white")
