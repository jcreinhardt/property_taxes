# Total returns filed by county rate group, TY2011-2022 (user, 2026-12-09): three lines in one plot,
#   (1) counties with a zero post-itemisation state income tax rate (tau = 0, build/soi/22),
#   (2) the population half of the remaining counties with tau below the population-weighted median,
#   (3) the half above it.
# Groups are fixed at TY2017 (last year before the SALT cap): tau and Census July-1 population of 2017 (build/geo/09).
# Median split: counties with tau > 0 sorted by tau; a county is in the lower half if the midpoint of its slice of cumulative
# 2017 population lies below 50%.
# Returns: SOI N1, county totals (agi_stub 0), from build/soi/19, summed over the group's counties in each year; plotted as an
# index, each group's 2017 total = 100 (user, 2026-12-09; levels in the csv and txt).
# County codes that do not exist in 2017 take the group of the 2017 county they map to: AK 02270 -> 02158 and SD 46113 -> 46102
# (renamed 2015), AK 02063 / 02066 -> 02261 (split 2019), Bedford city VA 51515 -> Bedford County 51019 (merged 2013),
# Connecticut planning regions (2021+) -> the group of Connecticut's 8 counties (the script stops if those are not all in one group).
# House style (skill beamer-slides): 5.8 x 2.8 in, theme_ptax(11), COL_SIDE colours, direct labels, no title, PDF + PNG.
# Inputs: data/built/soi/county_taxsim_rates.csv, data/built/soi/county_agi_excel.csv.gz, data/built/geo/county_population.csv.
# Outputs: output/designs/acs_itemizer/figures/48_returns_by_rate_group.{pdf,png}, output/designs/acs_itemizer/48_returns_by_rate_group.{csv,txt}.
suppressPackageStartupMessages({library(data.table); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures")
qpdf <- function(filename, ...) grDevices::quartz(type = "pdf", file = filename, ...)

S <- fread(file.path(DATA, "built/soi/county_taxsim_rates.csv"))
P <- fread(file.path(DATA, "built/geo/county_population.csv"))[year == 2017L, .(statefips, countyfips, pop)]
G <- merge(S[year == 2017L, .(statefips, countyfips, state, tau)], P, by = c("statefips", "countyfips"), all.x = TRUE)
stopifnot(G[tau > 0, !anyNA(pop)])
G[tau > 0][order(tau)][, { cw <- (cumsum(pop) - pop / 2) / sum(pop); .(statefips, countyfips, low = cw < 0.5) }] -> H
G <- merge(G, H, by = c("statefips", "countyfips"), all.x = TRUE)
LAB <- c(zero = "No income tax", low = "Lower-rate half", high = "Higher-rate half")
G[, grp := fifelse(tau == 0, "zero", fifelse(low, "low", "high"))]
med <- G[tau > 0, c(max(tau[low]), min(tau[!low]))]

# map county codes that do not exist in 2017 to a 2017 county
ct <- unique(G[statefips == 9L, grp]); stopifnot(length(ct) == 1L)
X <- fread(file.path(DATA, "built/soi/county_agi_excel.csv.gz"), select = c("year", "statefips", "countyfips", "agi_stub", "N1"))[countyfips != 0 & agi_stub == 0]
MAP <- data.table(statefips = c(2L, 46L, 2L, 2L, 51L), countyfips = c(270L, 113L, 63L, 66L, 515L), c17 = c(158L, 102L, 261L, 261L, 19L))
X <- merge(X, MAP, by = c("statefips", "countyfips"), all.x = TRUE)[, c17 := fcoalesce(c17, countyfips)]
X <- merge(X, G[, .(statefips, c17 = countyfips, grp)], by = c("statefips", "c17"), all.x = TRUE)
X[statefips == 9L & is.na(grp), grp := ct]
stopifnot(!anyNA(X$grp), !anyNA(X$N1))

R <- X[, .(returns_m = sum(N1) / 1e6, counties = .N), by = .(year, grp)][order(grp, year)]
R[, `:=`(idx17 = 100 * returns_m / returns_m[year == 2017L]), by = grp]
fwrite(R, file.path(OUT, "48_returns_by_rate_group.csv"))

sink(file.path(OUT, "48_returns_by_rate_group.txt"), split = TRUE)
cat("County groups fixed at TY2017 (tau = post-itemisation state income tax rate, pp of AGI; population July 1, 2017)\n")
print(G[, .(counties = .N, states = uniqueN(state), pop_m = round(sum(pop, na.rm = TRUE) / 1e6, 2), pop_share = round(100 * sum(pop, na.rm = TRUE) / G[, sum(pop, na.rm = TRUE)], 1),
            tau_min = round(min(tau), 3), tau_max = round(max(tau), 3)), by = grp][order(match(grp, names(LAB)))])
cat(sprintf("Median split between tau %.3f and %.3f pp; Connecticut's counties are all in group '%s'\n", med[1], med[2], ct))
cat("Zero-rate states (all counties): ", G[, .(all0 = all(tau == 0), any0 = any(tau == 0)), by = state][all0 == TRUE, paste(state, collapse = " ")], "\n")
cat("States split between zero and positive: ", G[, .(all0 = all(tau == 0), any0 = any(tau == 0)), by = state][any0 & !all0, paste(state, collapse = " ")], "\n")
cat("States split between the two halves: ", G[tau > 0, uniqueN(grp), by = state][V1 > 1, paste(state, collapse = " ")], "\n\n")
cat("Total returns (millions) and index 2017 = 100:\n")
print(dcast(R, year ~ grp, value.var = "returns_m")[, lapply(.SD, function(x) if (is.double(x)) round(x, 3) else x)])
print(dcast(R, year ~ grp, value.var = "idx17")[, lapply(.SD, function(x) if (is.double(x)) round(x, 1) else x)])
cat("\nGrowth of total returns (%):\n")
print(R[, .(g2011_17 = round(100 * (returns_m[year == 2017] / returns_m[year == 2011] - 1), 2), g2017_19 = round(100 * (returns_m[year == 2019] / returns_m[year == 2017] - 1), 2),
            g2017_22 = round(100 * (returns_m[year == 2022] / returns_m[year == 2017] - 1), 2)), by = grp])
sink()

COL <- c(zero = "grey45", low = unname(COL_SIDE["low"]), high = unname(COL_SIDE["high"]))
R[, grp := factor(grp, names(LAB))]
yr <- max(R$year); L <- R[year == yr][, txt := LAB[as.character(grp)]]
L[, up := idx17 >= max(idx17[grp != "zero"]) & grp != "zero"]   # of the two halves, the label of the higher line goes above
L[, `:=`(vj = fifelse(grp == "zero", 0.5, fifelse(up, 0, 1)), idx17 = idx17 + fifelse(grp == "zero", 0, fifelse(up, 0.2, -0.2)))]
g <- ggplot(R, aes(year, idx17, colour = grp)) +
  geom_hline(yintercept = 100, colour = "grey50", linewidth = 0.3) +
  geom_vline(xintercept = 2017.5, linetype = "22", colour = "grey45", linewidth = 0.3) +
  annotate("text", x = 2017.4, y = R[, max(idx17)], label = "SALT cap", hjust = 1, vjust = 1, size = 9 / .pt, colour = "grey40") +
  geom_line(linewidth = 0.9) + geom_point(size = 1.1) +
  geom_text(data = L, aes(x = yr + 0.3, label = txt, vjust = vj), hjust = 0, size = 11 / .pt) +
  scale_colour_manual(values = COL, guide = "none") +
  scale_x_continuous(breaks = seq(2011, 2022, 1), labels = function(x) ifelse(x %% 2 == 0, x, ""), expand = expansion(add = c(0.3, 3.4))) +
  labs(x = NULL, y = "Returns filed (2017 = 100)") + theme_ptax(11) + theme(panel.grid.major.x = element_blank(), panel.grid.minor = element_blank())
ggsave(file.path(FIG, "48_returns_by_rate_group.pdf"), g, width = 5.8, height = 2.8, bg = "white", device = qpdf)
ggsave(file.path(FIG, "48_returns_by_rate_group.png"), g, width = 5.8, height = 2.8, dpi = 300, bg = "white")
