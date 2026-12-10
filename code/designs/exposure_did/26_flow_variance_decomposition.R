# Where the variation in state-to-state migration flows sits (user request 2026-12-01). Descriptive only, no tax variable.
# Flow: returns n moving from origin o to destination d in migration year t (SOI file (t-1)t, our label y2). Window 2012-19 (eight files,
# six before the cap and two after, before COVID); pair means are taken over the whole window. Earlier versions of the same day used logs in
# decomposition 1 and the windows 2012-17 / 2012-19 / 2012-22, then 2012-17 / 2018-19 (a pair mean over two files leaves nothing to split).
# Decomposition 1 (level vs change), on raw returns: var(n) = var(pair mean over time) + var(deviation from the pair mean).
# Decomposition 2 (whose change), on log returns: the deviation of log n from its pair mean, dev = N_t + A_ot + D_dt + e_odt, with
#   N_t  national  = mean of dev over pairs in year t (everyone moves more or less; holds the file 1415 / 1617 mover-count artifacts),
#   A_ot origin    = origin x year effect, centred within year (more people leave o to everywhere),
#   D_dt destin.   = destination x year effect, centred within year (more people arrive in d from everywhere),
#   e    pair      = what is left (specific to the pair and year).
#   A, D from one regression of dev on origin x year and destination x year effects; share of component k = cov(k, dev) / var(dev),
#   which sums to 1 (e and N are orthogonal to the rest by construction; the small cov(A, D) is split equally between the two).
# By year: the same split holds within every year, mean_t(dev^2) = N_t^2 + mean_t(A^2) + mean_t(D^2) + 2 mean_t(A D) + mean_t(e^2), because
#   A, D and e have mean zero within a year and e is orthogonal to the origin x year and destination x year dummies. Reported per year:
#   N_t, the SDs of A and D, the root mean square of e, and unexplained = mean_t(e^2) / var_t(dev), the share of that year's variation
#   across pairs (around the national mean) that the origin and destination effects leave over. Also the raw-returns RMS deviation.
#   Year shares (share_*): the year's part of each component's sum of squares over the window, N_t^2 / sum_t N_t^2 and likewise for A, D, e;
#   they sum to 1 over years within a component, and a component spread evenly over the eight years has 1/8 in each.
# Sample: 50 states + DC, ordered pairs present in all 11 files 1112-2122 (pairs below the SOI disclosure threshold in any file drop out).
# Everything is shown unweighted (every pair counts the same) and weighted by the pair's mean returns over the 11 files.
# Input: data/built/soi/state_dyads.csv (build/soi/10). Outputs: output/designs/exposure_did/c26_flow_variance_decomposition.{csv,txt},
# c26_flow_variance_by_year.csv, figures/c26_flow_variance_decomposition.png, figures/c26_flow_variance_by_year.png (sizes),
# figures/c26_flow_variance_year_shares.png (year shares).
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/exposure_did"); FIG <- out_dir("designs/exposure_did/figures")
Y0 <- 2012L; Y1 <- 2019L
dy <- fread(file.path(DATA, "built/soi/state_dyads.csv"))[o <= 56 & d <= 56, .(o, d, y = y2, n1)]
tot <- dy[, sum(n1)]; npair_all <- uniqueN(dy[, .(o, d)])
dy <- dy[, if (.N == 11L && all(n1 > 0)) .SD, by = .(o, d)]
dy[, `:=`(ly = log(n1), w_flow = mean(n1), w_one = 1), by = .(o, d)]
sample_note <- sprintf("%d of %d ordered pairs are in all 11 files; they hold %.2f%% of interstate mover returns", uniqueN(dy[, .(o, d)]), npair_all, 100 * dy[, sum(n1)] / tot)

wvar <- function(x, w) { m <- weighted.mean(x, w); sum(w * (x - m)^2) / sum(w) }
wcov <- function(x, z, w) sum(w * (x - weighted.mean(x, w)) * (z - weighted.mean(z, w))) / sum(w)
wms <- function(x, w) sum(w * x^2) / sum(w)
decomp <- function(wname) {
  x <- dy[y >= Y0 & y <= Y1][, w := get(wname)]
  x[, `:=`(pm = mean(ly), pmn = mean(n1)), by = .(o, d)][, `:=`(dev = ly - pm, devn = n1 - pmn)]   # weights are constant within pair
  x[, N := weighted.mean(dev, w), by = y]
  m <- feols(dev ~ 1 | o^y + d^y, x, weights = ~w, notes = FALSE); fe <- fixef(m)
  x[, `:=`(a = fe[["o^y"]][paste(o, y, sep = "_")], b = fe[["d^y"]][paste(d, y, sep = "_")], e = resid(m))]
  x[, `:=`(A = a - weighted.mean(a, w), D = b - weighted.mean(b, w)), by = y]
  stopifnot(x[, max(abs(dev - (N + A + D + e)))] < 1e-8)
  vt <- x[, wvar(n1, w)]; vb <- x[, wvar(pmn, w)]; vw1 <- x[, wvar(devn, w)]; vw <- x[, wvar(dev, w)]
  sh <- sapply(c(national = "N", origin = "A", destination = "D", pair = "e"), function(k) wcov(x[[k]], x$dev, x$w) / vw)
  all <- data.table(window = sprintf("%d-%d", Y0, Y1), weight = wname, pairs = uniqueN(x[, .(o, d)]), years = Y1 - Y0 + 1L,
             sd_total = sqrt(vt), share_between = vb / vt, share_within = vw1 / vt, sd_within = sqrt(vw1), sd_within_log = sqrt(vw),
             share_national = sh[["national"]], share_origin = sh[["origin"]], share_destination = sh[["destination"]], share_pair = sh[["pair"]],
             sd_national = x[, sqrt(wvar(N, w))], sd_origin = x[, sqrt(wvar(A, w))], sd_destination = x[, sqrt(wvar(D, w))], sd_pair = x[, sqrt(wvar(e, w))])
  yr <- x[, .(weight = wname, rms_dev_returns = sqrt(wms(devn, w)), rms_dev_log = sqrt(wms(dev, w)), national = N[1], sd_origin = sqrt(wms(A, w)),
              sd_destination = sqrt(wms(D, w)), rms_pair = sqrt(wms(e, w)), unexplained = wms(e, w) / wvar(dev, w)), keyby = y]
  stopifnot(yr[, abs(mean(rms_dev_log^2) - vw)] < 1e-10)
  list(all = all, yr = yr)
}
R <- lapply(c("w_one", "w_flow"), decomp); wl <- function(z) fifelse(z == "w_one", "unweighted", "flow-weighted")
res <- rbindlist(lapply(R, `[[`, "all"))[, weight := wl(weight)]; yr <- rbindlist(lapply(R, `[[`, "yr"))[, weight := wl(weight)]
yr[, `:=`(share_national = national^2 / sum(national^2), share_origin = sd_origin^2 / sum(sd_origin^2), share_destination = sd_destination^2 / sum(sd_destination^2),
          share_pair = rms_pair^2 / sum(rms_pair^2)), by = weight]
fwrite(res, file.path(OUT, "c26_flow_variance_decomposition.csv")); fwrite(yr, file.path(OUT, "c26_flow_variance_by_year.csv"))
sink(file.path(OUT, "c26_flow_variance_decomposition.txt"))
cat("Variance decomposition of state-to-state flows (returns), SOI files 1112-1819 (migration years 2012-19)\n", sample_note, "\n\n", sep = "")
cat("1. Level vs change, raw returns: share of var(flow) between pairs (permanent level) and within pair over time; SDs in returns\n")
print(res[, .(window, weight, sd_total = round(sd_total), between = round(100 * share_between, 2), within = round(100 * share_within, 2), sd_within = round(sd_within))])
cat("\n2. Whose change, log returns: shares of the within-pair variance of log flows (%), and SDs in log points\n")
print(res[, .(window, weight, sd_within_log = round(sd_within_log, 3), national = round(100 * share_national, 1), origin = round(100 * share_origin, 1), destination = round(100 * share_destination, 1), pair = round(100 * share_pair, 1),
              sd_national = round(sd_national, 3), sd_origin = round(sd_origin, 3), sd_destination = round(sd_destination, 3), sd_pair = round(sd_pair, 3))])
cat("\n3. By year: deviations from the 2012-19 pair mean. rms_dev_returns in returns; the rest in log points; unexplained = share of the year's\n   variation across pairs left over by the origin and destination effects\n")
print(yr[, .(weight, y, rms_dev_returns = round(rms_dev_returns), rms_dev_log = round(rms_dev_log, 3), national = round(national, 3), sd_origin = round(sd_origin, 3),
             sd_destination = round(sd_destination, 3), rms_pair = round(rms_pair, 3), unexplained = round(unexplained, 3))])
cat("\n4. Year shares (%): each year's part of the component's sum of squares over 2012-19; columns sum to 100 within weight; even spread = 12.5\n")
print(yr[, .(weight, y, national = round(100 * share_national, 1), origin = round(100 * share_origin, 1), destination = round(100 * share_destination, 1), pair = round(100 * share_pair, 1))])
sink()
cat(readLines(file.path(OUT, "c26_flow_variance_decomposition.txt")), sep = "\n")

wf <- function(z) factor(z, levels = c("unweighted", "flow-weighted"), labels = c("Unweighted", "Flow-weighted"))
cols <- c(`Between pairs (permanent level)` = "grey70", `Within pair over time` = "#b2182b", `National (year)` = "grey45", `Origin × year` = "#2166ac",
          `Destination × year` = "#67a9cf", `Pair-specific remainder` = "#ef8a62")
# Figure 1: the two decompositions over the whole window.
g1 <- melt(res[, .(weight, `Between pairs (permanent level)` = share_between, `Within pair over time` = share_within)], id.vars = "weight")
g1[, panel := "1. All variation in flows (returns)"]
g2 <- melt(res[, .(weight, `National (year)` = share_national, `Origin × year` = share_origin, `Destination × year` = share_destination, `Pair-specific remainder` = share_pair)], id.vars = "weight")
g2[, panel := "2. The within-pair part of log flows: whose change is it"]
g <- rbind(g1, g2)[, weight := factor(wf(weight), levels = c("Flow-weighted", "Unweighted"))]
g[, txt := fifelse(value > 0.995, sprintf("%.2f%%", 100 * value), fifelse(value >= 0.04, sprintf("%.0f%%", 100 * value), ""))]
p <- ggplot(g, aes(value, weight, fill = variable)) + geom_col(position = position_stack(reverse = TRUE), width = 0.7) +
  geom_text(aes(label = txt), position = position_stack(vjust = 0.5, reverse = TRUE), size = 2.8, colour = "white") +
  facet_wrap(~panel) + scale_x_continuous(labels = function(v) paste0(100 * v, "%"), expand = c(0, 0.01)) +
  scale_fill_manual(values = cols, breaks = names(cols), name = NULL) + guides(fill = guide_legend(nrow = 2)) +
  labs(x = "Share of variance", y = NULL, title = "Where the variation in state-to-state migration flows sits, 2012–19",
       subtitle = paste0("Left panel raw returns, right panel log returns; SOI files 1112–1819. ", sample_note, ".")) +
  theme_ptax(9) + theme(plot.subtitle = element_text(size = 7), panel.spacing.x = unit(1.6, "lines"))
ggsave(file.path(FIG, "c26_flow_variance_decomposition.png"), p, width = 9.6, height = 3.2, dpi = 200)
# Figure 2: size of each component of the log deviation by year (national shown as its absolute value).
h <- melt(yr[, .(weight = wf(weight), y, `National (year)` = abs(national), `Origin × year` = sd_origin, `Destination × year` = sd_destination, `Pair-specific remainder` = rms_pair)],
          id.vars = c("weight", "y"))
q <- ggplot(h, aes(y, value, colour = variable)) + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey50") + geom_line(linewidth = 0.6) + geom_point(size = 1.4) +
  facet_wrap(~weight) + scale_x_continuous(breaks = Y0:Y1) + scale_y_continuous(limits = c(0, NA), expand = expansion(mult = c(0, 0.05))) +
  scale_colour_manual(values = cols[3:6], name = NULL) +
  labs(x = "Migration year (SOI file ending in that year)", y = "Size of the component (log points)",
       title = "Deviations of log flows from the 2012–19 pair mean, by year and component",
       subtitle = "National: absolute value of the year's mean deviation. Origin and destination: SD of the state × year effects. Remainder: root mean square of what is left.\nDashed line: SALT cap (files from 1718 on).") +
  theme_ptax(9) + theme(plot.subtitle = element_text(size = 7))
ggsave(file.path(FIG, "c26_flow_variance_by_year.png"), q, width = 9, height = 4.2, dpi = 200)
# Figure 3: each year's share of the component's sum of squares over the window (sums to 1 over years within a component).
k <- melt(yr[, .(weight = wf(weight), y, `National (year)` = share_national, `Origin × year` = share_origin, `Destination × year` = share_destination, `Pair-specific remainder` = share_pair)],
          id.vars = c("weight", "y"))
r <- ggplot(k, aes(y, value, colour = variable)) + geom_hline(yintercept = 1 / (Y1 - Y0 + 1), linetype = 3, colour = "grey40") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey50") +
  geom_line(linewidth = 0.6) + geom_point(size = 1.4) + facet_wrap(~weight) + scale_x_continuous(breaks = Y0:Y1) +
  scale_y_continuous(limits = c(0, NA), labels = function(v) paste0(100 * v, "%"), expand = expansion(mult = c(0, 0.05))) + scale_colour_manual(values = cols[3:6], name = NULL) +
  labs(x = "Migration year (SOI file ending in that year)", y = "Year's share of the component", title = "Which years each component of the within-pair variation comes from, 2012–19",
       subtitle = "Each line sums to 100% over the eight years. Dotted line: an even spread (12.5% per year). Dashed line: SALT cap (files from 1718 on).") +
  theme_ptax(9) + theme(plot.subtitle = element_text(size = 7))
ggsave(file.path(FIG, "c26_flow_variance_year_shares.png"), r, width = 9, height = 4.2, dpi = 200)
