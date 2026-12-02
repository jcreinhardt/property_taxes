# Histograms of year-to-year changes in the post-itemisation state income tax rate, TY1997-2023 SOI/TAXSIM rates
# (build/soi/17, tau floored at 0), with the 2017 -> 2018 changes in orange (user, 2026-12-01).
# MODE=pp (default; user: back to percentage-point changes): changes in pp, all 50 states + DC.
# MODE=log: 100 x change in log, the 41 states and DC with a positive rate every year (AK FL NV SD TX WA WY have none, NH and
#   TN only tiny interest and dividends taxes that swing by 100% and more).
#  (1) states: tau_st - tau_s,t-1 (or its log version), changes 1998-2023;
#  (2) pairs: (tau_ot - tau_dt) - (tau_o,t-1 - tau_d,t-1) over the ordered pairs of the same areas (log: change in
#      log(tau_o / tau_d)), unweighted (symmetric around 0).
# Three versions of each, bins closed on the left (a change of exactly 0 sits in the bin starting at 0):
#   _cut   counts, 2017 -> 2018 stacked at the bottom in orange, y axis cut at 4 x the tallest orange bar (note: tallest bar);
#   _full  the same with the whole y axis;
#   _share each group as shares of its own changes, so both distributions show at full size and each group's bars add up
#          to 100%: other years as light grey bars, 2017 -> 2018 as orange bars in front, and the other years' outline (grey
#          step line) on top so their shape shows where the orange covers it (user).
# House style (skill beamer-slides): 5.8 x 2.8 in, theme_ptax(11), direct labels, no title or caption, vector PDF + PNG.
# Source line for the slide (pp): "IRS SOI Historic Table 2 and TAXSIM; year-to-year change in the state income tax rate minus
# the federal value of its deduction, pp of AGI; 50 states and DC (ordered pairs), 1998-2023."
# Input: data/built/soi/soi_taxsim_rates.csv. Outputs: output/designs/acs_itemizer/figures/44_hist_{dtau,dlog}_{states,pairs}_{cut,full,share}.{pdf,png},
#   output/designs/acs_itemizer/44_rate_change_histograms[_log].txt.
suppressPackageStartupMessages({library(data.table); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures")
qpdf <- function(filename, ...) grDevices::quartz(type = "pdf", file = filename, ...)
MODE <- Sys.getenv("MODE", "pp"); stopifnot(MODE %in% c("pp", "log")); LOG <- MODE == "log"
ORANGE <- "#E66101"; BW <- if (LOG) 2 else 0.05; NOTAX <- c("AK", "FL", "NV", "SD", "TX", "WA", "WY", "NH", "TN")
STEM <- if (LOG) "44_hist_dlog" else "44_hist_dtau"; UNIT <- if (LOG) "log points" else "pp"
S <- fread(file.path(DATA, "built/soi/soi_taxsim_rates.csv"))[, .(st, year, tau)][order(st, year)]
if (LOG) { S <- S[!st %in% NOTAX]; stopifnot(S[, all(tau > 0)]); S[, x := 100 * log(tau)] } else S[, x := tau]
S[, dl := x - shift(x), by = st]; A <- S[!is.na(dl)]; NS <- A[, uniqueN(st)]
D <- merge(A[, .(o = st, year, d_o = dl)], A[, .(d = st, year, d_d = dl)], by = "year", allow.cartesian = TRUE)[o != d][, dl := d_o - d_d]
stopifnot(D[, .N, by = year][, all(N == NS * (NS - 1))])
grp <- function(y) factor(fifelse(y == 2018L, "2017 to 2018", "Other years"), c("Other years", "2017 to 2018"))
A[, g := grp(year)]; D[, g := grp(year)]

sink(file.path(OUT, sprintf("44_rate_change_histograms%s.txt", if (LOG) "_log" else "")))
cat(sprintf("Year-to-year changes in %s; %d areas\n", UNIT, NS))
for (x in list(list(A, sprintf("states (%d x 26)", NS)), list(D, sprintf("ordered pairs (%s x 26)", format(NS * (NS - 1), big.mark = ","))))) { z <- x[[1]]
  o <- z[g == "Other years", dl]; e <- z[g == "2017 to 2018", dl]
  cat(sprintf("== %s: %s changes; 2017 -> 2018 share of the sum of squared changes %.1f%%; 2017 -> 2018 changes beyond the other years' 99th percentile of |change| (%.2f): %.0f%%\n",
              x[[2]], format(nrow(z), big.mark = ","), 100 * sum(e^2) / sum(z$dl^2), quantile(abs(o), .99), 100 * mean(abs(e) > quantile(abs(o), .99))))
  print(z[, .(n = .N, mean = round(mean(dl), 3), sd = round(sd(dl), 3), p05 = round(quantile(dl, .05), 3), p50 = round(median(dl), 3), p95 = round(quantile(dl, .95), 3)), by = g]) }
sink(); cat(readLines(file.path(OUT, sprintf("44_rate_change_histograms%s.txt", if (LOG) "_log" else ""))), sep = "\n")

save2 <- function(p, fn) { ggsave(file.path(FIG, paste0(fn, ".pdf")), p, width = 5.8, height = 2.8, bg = "white", device = qpdf)
  ggsave(file.path(FIG, paste0(fn, ".png")), p, width = 5.8, height = 2.8, dpi = 300, bg = "white") }
bins <- function(z) z[, .(n = .N), by = .(lo = floor(dl / BW) * BW, g)][, `:=`(hi = lo + BW, mid = lo + BW / 2)]
look <- function(p, ylab) p + geom_vline(xintercept = 0, colour = "grey40", linewidth = 0.3) +
  scale_y_continuous(expand = expansion(mult = c(0, 0.05))) + labs(y = ylab) + theme_ptax(11) + theme(panel.grid.major.x = element_blank())

hist_count <- function(z, xlab, ylab, fn, allow_cut) {                      # versions _cut and _full
  b <- bins(z); top <- b[g == "2017 to 2018"][which.max(n)]; tot <- b[, .(n = sum(n)), by = mid][order(mid)]; oth <- tot[which.max(n)]
  cut <- allow_cut && oth$n > 4 * top$n; YM <- if (cut) 4 * top$n else 1.05 * oth$n
  xr <- tot[mid > oth$mid & n < 0.75 * YM, min(mid)] + BW / 2; x_left <- tot[mid < oth$mid & n < 0.75 * YM, max(mid)] - BW / 2
  p <- ggplot(z, aes(dl, fill = g)) + geom_histogram(binwidth = BW, boundary = 0, closed = "left", colour = "white", linewidth = 0.15) +
    annotate("text", x = tot[mid > oth$mid & n < (if (cut) 0.35 else 0.1) * YM, min(mid)] + BW, y = (if (cut) 0.45 else 0.14) * YM, label = "2017 to 2018", colour = ORANGE, hjust = 0, size = 11 / .pt) +
    annotate("text", x = xr, y = 0.92 * YM, label = "Other years", colour = "grey40", hjust = 0, vjust = 1, size = 11 / .pt) +
    (if (cut) annotate("text", x = x_left, y = 0.92 * YM, label = sprintf("bars cut; tallest %s", format(oth$n, big.mark = ",")), colour = "grey45", hjust = 1, vjust = 1, size = 9 / .pt)) +
    coord_cartesian(ylim = c(0, YM)) + labs(x = xlab) +
    scale_fill_manual(values = c(`Other years` = "grey75", `2017 to 2018` = ORANGE), guide = "none", breaks = c("Other years", "2017 to 2018"))
  save2(look(p, ylab), fn) }

hist_share <- function(z, xlab, fn) {                                       # version _share
  b <- bins(z)[, s := 100 * n / sum(n), by = g]; o <- b[g == "Other years"]; e <- b[g == "2017 to 2018"]
  ne <- z[g == "2017 to 2018", .N]; no <- z[g == "Other years", .N]; YM <- 1.05 * max(b$s)
  xo <- o[mid > o[which.max(s), mid] & s < 0.5 * YM, min(mid)] + BW
  g0 <- data.table(lo = round(seq(min(b$lo), max(b$lo), by = BW), 6))[, hi := lo + BW]            # every bin, empty ones at 0
  o <- merge(g0, o[, .(lo = round(lo, 6), s)], by = "lo", all.x = TRUE)[, s := fcoalesce(s, 0)][order(lo)]
  st <- data.table(x = c(o$lo[1], rbind(o$lo, o$hi), o$hi[nrow(o)]), y = c(0, rbind(o$s, o$s), 0))   # step outline
  p <- ggplot() + geom_rect(data = o[s > 0], aes(xmin = lo, xmax = hi, ymin = 0, ymax = s), fill = "grey80", colour = "white", linewidth = 0.15) +
    geom_rect(data = e, aes(xmin = lo, xmax = hi, ymin = 0, ymax = s), fill = ORANGE, colour = "white", linewidth = 0.15) +
    geom_path(data = st, aes(x, y), colour = "grey50", linewidth = 0.45) +
    annotate("text", x = xo, y = 0.9 * YM, label = sprintf("Other years (%s changes)", format(no, big.mark = ",")), colour = "grey45", hjust = 0, vjust = 1, size = 11 / .pt) +
    annotate("text", x = xo, y = 0.72 * YM, label = sprintf("2017 to 2018 (%s)", format(ne, big.mark = ",")), colour = ORANGE, hjust = 0, vjust = 1, size = 11 / .pt) +
    coord_cartesian(ylim = c(0, YM)) + labs(x = xlab)
  save2(look(p, "% of the group's changes"), fn) }

XS <- sprintf("Year-to-year change in the state's rate (%s)", if (LOG) "log points" else "pp of AGI")
XP <- sprintf("Year-to-year change in the origin %s destination %s (%s)", if (LOG) "/" else "-", if (LOG) "rate" else "differential", UNIT)
for (k in c("cut", "full")) { hist_count(A, XS, "States x years", sprintf("%s_states_%s", STEM, k), k == "cut"); hist_count(D, XP, "Pairs x years", sprintf("%s_pairs_%s", STEM, k), k == "cut") }
hist_share(A, XS, sprintf("%s_states_share", STEM)); hist_share(D, XP, sprintf("%s_pairs_share", STEM))
