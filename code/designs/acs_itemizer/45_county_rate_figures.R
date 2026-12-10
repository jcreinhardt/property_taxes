# County post-itemisation state income tax rates, TY2011-2022 (build/soi/22, tau = state income tax / AGI minus the federal
# value of its deduction, floored at 0, pp of AGI) (user, 2026-12-09):
#  (1) 45_hist_dtau_counties_share: year-to-year changes in a county's tau (same county code in consecutive SOI files),
#      2017 -> 2018 in orange vs all other years in grey, each group's bars adding up to 100% of its own changes, unweighted;
#      style of 44_hist_dtau_states_share (grey bars, orange bars in front, grey step outline of the other years on top),
#      bins 0.05 pp closed on the left; x axis shown from -2 to 2 pp (changes outside are counted in the shares and listed
#      in the txt).
#  (2) 45_county_rates_quantiles: population-weighted mean and 10th, 25th, 75th, 90th percentiles of tau across counties by
#      year; bands p10-p90 and p25-p75, mean as a line; dashed line between 2017 and 2018 (SALT cap).
# Population: Census estimates (build/geo/09), July 1 of the tax year; SOI county codes no longer in the estimates are mapped:
#   AK 02270 -> 02158 (renamed 2015), SD 46113 -> 46102 (renamed 2015), AK 02261 -> 02063 + 02066 (split 2019); Bedford city
#   VA 51515 (2011-12) has no separate estimate and is left out of (2).
# All county-years are used, including the flagged ones (bins < 3, files with unreliable stars).
# House style (skill beamer-slides): 5.8 x 2.8 in, theme_ptax(11), direct labels, no title, vector PDF + PNG.
# Inputs: data/built/soi/county_taxsim_rates.csv, data/built/geo/county_population.csv.
# Outputs: output/designs/acs_itemizer/figures/45_hist_dtau_counties_share.{pdf,png}, 45_county_rates_quantiles.{pdf,png},
#   output/designs/acs_itemizer/45_county_rate_figures.txt.
suppressPackageStartupMessages({library(data.table); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures")
qpdf <- function(filename, ...) grDevices::quartz(type = "pdf", file = filename, ...)
ORANGE <- "#E66101"; BW <- 0.05; XL <- c(-2, 2)
S <- fread(file.path(DATA, "built/soi/county_taxsim_rates.csv"))[order(statefips, countyfips, year)]
save2 <- function(p, fn) { ggsave(file.path(FIG, paste0(fn, ".pdf")), p, width = 5.8, height = 2.8, bg = "white", device = qpdf)
  ggsave(file.path(FIG, paste0(fn, ".png")), p, width = 5.8, height = 2.8, dpi = 300, bg = "white") }

# ---- (1) histogram of year-to-year changes ---------------------------------------------------------------------------------------------
S[, `:=`(dl = tau - shift(tau), gap = year - shift(year)), by = .(statefips, countyfips)]
A <- S[!is.na(dl) & gap == 1L]
A[, g := factor(fifelse(year == 2018L, "2017 to 2018", "Other years"), c("Other years", "2017 to 2018"))]
b <- A[, .(n = .N), by = .(lo = round(floor(dl / BW) * BW, 6), g)][, `:=`(hi = lo + BW, s = 100 * n / sum(n)), by = g]
o <- b[g == "Other years"]; e <- b[g == "2017 to 2018"]
g0 <- data.table(lo = round(seq(min(b$lo), max(b$lo), by = BW), 6))[, hi := lo + BW]
o <- merge(g0, o[, .(lo, s)], by = "lo", all.x = TRUE)[, s := fcoalesce(s, 0)][order(lo)]
st <- data.table(x = c(o$lo[1], rbind(o$lo, o$hi), o$hi[nrow(o)]), y = c(0, rbind(o$s, o$s), 0))
YM <- 1.05 * max(b[lo >= XL[1] & hi <= XL[2], s]); ne <- A[g == "2017 to 2018", .N]; no <- A[g == "Other years", .N]
xo <- o[lo > o[which.max(s), lo] & s < 0.4 * YM & lo < XL[2] - 1, min(lo)] + 2 * BW
p1 <- ggplot() + geom_rect(data = o[s > 0], aes(xmin = lo, xmax = hi, ymin = 0, ymax = s), fill = "grey80", colour = "white", linewidth = 0.1) +
  geom_rect(data = e, aes(xmin = lo, xmax = hi, ymin = 0, ymax = s), fill = ORANGE, colour = "white", linewidth = 0.1) +
  geom_path(data = st, aes(x, y), colour = "grey50", linewidth = 0.4) +
  geom_vline(xintercept = 0, colour = "grey40", linewidth = 0.3) +
  annotate("text", x = xo, y = 0.9 * YM, label = sprintf("Other years (%s changes)", format(no, big.mark = ",")), colour = "grey45", hjust = 0, vjust = 1, size = 11 / .pt) +
  annotate("text", x = xo, y = 0.74 * YM, label = sprintf("2017 to 2018 (%s)", format(ne, big.mark = ",")), colour = ORANGE, hjust = 0, vjust = 1, size = 11 / .pt) +
  coord_cartesian(xlim = XL, ylim = c(0, YM)) + scale_y_continuous(expand = expansion(mult = c(0, 0.05))) +
  labs(x = "Year-to-year change in the county's rate (pp of AGI)", y = "% of the group's changes") + theme_ptax(11) + theme(panel.grid.major.x = element_blank())
save2(p1, "45_hist_dtau_counties_share")

# ---- (2) population-weighted mean and percentiles by year ------------------------------------------------------------------------------
P <- fread(file.path(DATA, "built/geo/county_population.csv"))
alias <- rbind(data.table(statefips = 2L, countyfips = 270L, c2 = 158L), data.table(statefips = 46L, countyfips = 113L, c2 = 102L),
               data.table(statefips = 2L, countyfips = 261L, c2 = 63L), data.table(statefips = 2L, countyfips = 261L, c2 = 66L))
PA <- merge(alias, P, by.x = c("statefips", "c2"), by.y = c("statefips", "countyfips"), allow.cartesian = TRUE)[, .(pop = sum(pop)), by = .(year, statefips, countyfips)]
P <- rbind(P, PA[!P, on = c("year", "statefips", "countyfips")])
W <- merge(S[, .(year, statefips, state, countyfips, tau)], P, by = c("year", "statefips", "countyfips"), all.x = TRUE)
wq <- function(x, w, q) { o <- order(x); x <- x[o]; cw <- cumsum(w[o]) / sum(w); sapply(q, function(p) x[which(cw >= p)[1]]) }
Q <- W[!is.na(pop), { qq <- wq(tau, pop, c(.1, .25, .75, .9)); .(mean = sum(tau * pop) / sum(pop), p10 = qq[1], p25 = qq[2], p75 = qq[3], p90 = qq[4], counties = .N, pop_m = sum(pop) / 1e6) }, by = year]
yr <- max(Q$year)
lab <- data.table(y = c(Q[year == yr, mean], Q[year == yr, (p75 + p90) / 2], Q[year == yr, (p25 + p75) / 2] + 0.0), txt = c("Mean", "p10 to p90", "p25 to p75"), col = c("black", "grey50", "grey35"))
lab[txt == "p25 to p75", y := Q[year == yr, (mean + p75) / 2]]
p2 <- ggplot(Q, aes(year)) + geom_ribbon(aes(ymin = p10, ymax = p90), fill = "grey88") + geom_ribbon(aes(ymin = p25, ymax = p75), fill = "grey72") +
  geom_line(aes(y = mean), colour = "black", linewidth = 0.9) +
  geom_vline(xintercept = 2017.5, linetype = "22", colour = "grey45", linewidth = 0.3) +
  annotate("text", x = 2017.4, y = Q[, max(p90)], label = "SALT cap", hjust = 1, vjust = 1, size = 9 / .pt, colour = "grey40") +
  geom_text(data = lab, aes(x = yr + 0.25, y = y, label = txt), colour = lab$col, hjust = 0, size = 11 / .pt) +
  scale_x_continuous(breaks = seq(2011, 2022, 1), labels = function(x) ifelse(x %% 2 == 0, x, ""), expand = expansion(add = c(0.3, 2.6))) +
  labs(x = NULL, y = "% of AGI") + theme_ptax(11) + theme(panel.grid.major.x = element_blank(), panel.grid.minor = element_blank())
save2(p2, "45_county_rates_quantiles")

sink(file.path(OUT, "45_county_rate_figures.txt"), split = TRUE)
cat(sprintf("(1) Year-to-year changes in tau, counties (same code in consecutive files): %s changes, 2017 -> 2018: %s\n", format(nrow(A), big.mark = ","), format(ne, big.mark = ",")))
print(A[, .(n = .N, mean = round(mean(dl), 3), sd = round(sd(dl), 3), p01 = round(quantile(dl, .01), 3), p05 = round(quantile(dl, .05), 3), p50 = round(median(dl), 3),
            p95 = round(quantile(dl, .95), 3), p99 = round(quantile(dl, .99), 3), outside_axis = sum(dl < XL[1] | dl >= XL[2])), by = g])
o_ <- A[g == "Other years", dl]; e_ <- A[g == "2017 to 2018", dl]
cat(sprintf("2017 -> 2018 share of the sum of squared changes %.1f%% (%.1f%% of the changes); 2017 -> 2018 changes beyond the other years' 99th percentile of |change| (%.2f pp): %.0f%%\n",
            100 * sum(e_^2) / sum(A$dl^2), 100 * ne / nrow(A), quantile(abs(o_), .99), 100 * mean(abs(e_) > quantile(abs(o_), .99))))
cat("By year:\n"); print(A[, .(n = .N, mean = round(mean(dl), 3), sd = round(sd(dl), 3)), by = year])
cat(sprintf("\n(2) Population-weighted distribution of tau across counties (pp of AGI); county-years without population: %d (%s)\n",
            W[is.na(pop), .N], W[is.na(pop), paste(unique(sprintf("%s %05d", state, statefips * 1000L + countyfips)), collapse = ", ")]))
print(Q[, lapply(.SD, function(x) if (is.double(x)) round(x, 3) else x)])
sink()
