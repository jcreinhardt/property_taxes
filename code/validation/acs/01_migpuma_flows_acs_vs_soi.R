# Moves between migration-PUMA pairs: ACS vs SOI, 2012-2021 (user, 2026-12-09). Unit = ordered pair of different 2010
# migration PUMAs (982 x 981 in the 50 states + DC). Outcome = moves per year, averaged over 2012-2021: ACS households
# (householders, HHWT; build/acs/10) and SOI returns (county pairs listed by SOI summed to the pair; build/soi/18).
# Pairs absent from a source count as 0. SOI lists a county pair only from 10 (2012-13) or 20 returns (2014-21), so SOI
# misses the small county pairs inside a migration-PUMA pair.
# Binscatter: the pairs with SOI > 0 in 40 equal-count bins of SOI moves; mean SOI (x) and mean ACS (y, zeros included)
# per bin, both axes log 10, dashed line = equal counts. Pairs with SOI = 0 cannot sit on a log axis: their number and
# ACS moves are reported in the txt.
# House style (skill beamer-slides): theme_ptax(11), left-column size 3.4 x 2.2 in, no title, vector PDF + PNG.
# Inputs: data/built/acs/migpuma_flows_acs.csv, data/built/soi/migpuma_flows_soi.csv, data/built/acs/puma_migpuma_2010.csv.
# Outputs: output/validation/acs/figures/01_migpuma_binscatter.{pdf,png}, output/validation/acs/01_migpuma_binscatter_bins.csv,
#   output/validation/acs/01_migpuma_flows_acs_vs_soi.txt.
suppressPackageStartupMessages({library(data.table); library(ggplot2); library(fixest)})
source("code/R/paths.R"); OUT <- out_dir("validation/acs"); FIG <- out_dir("validation/acs/figures")
qpdf <- function(filename, ...) grDevices::quartz(type = "pdf", file = filename, ...)
NY <- 10; NB <- 40
A <- fread(file.path(DATA, "built/acs/migpuma_flows_acs.csv"))[orig_st <= 56][, `:=`(orig = orig_st * 100000L + orig_mp, dest = dest_st * 100000L + dest_mp)][orig != dest]
A <- A[, .(acs = sum(households) / NY, acs_p = sum(persons_hh) / NY, acs_n = sum(n_households)), by = .(orig, dest)]
S <- fread(file.path(DATA, "built/soi/migpuma_flows_soi.csv"))[orig != dest, .(soi = sum(returns) / NY, soi_p = sum(individuals) / NY), by = .(orig, dest)]
U <- unique(fread(file.path(DATA, "built/acs/puma_migpuma_2010.csv"))$migpuma_id)
stopifnot(A[, all(orig %in% U & dest %in% U)], S[, all(orig %in% U & dest %in% U)])
P <- CJ(orig = U, dest = U)[orig != dest]; P <- merge(merge(P, A, by = c("orig", "dest"), all.x = TRUE), S, by = c("orig", "dest"), all.x = TRUE)
for (v in c("acs", "acs_p", "acs_n", "soi", "soi_p")) set(P, which(is.na(P[[v]])), v, 0)
P[, same_state := orig %/% 100000L == dest %/% 100000L]

sink(file.path(OUT, "01_migpuma_flows_acs_vs_soi.txt"), split = TRUE)
cat(sprintf("Ordered pairs of different migration PUMAs: %s; moves per year averaged over 2012-2021\n", format(nrow(P), big.mark = ",")))
print(P[, .(pairs = .N, soi_pos = sum(soi > 0), acs_pos = sum(acs > 0), both_pos = sum(soi > 0 & acs > 0),
            soi_returns_k = round(sum(soi) / 1e3), acs_households_k = round(sum(acs) / 1e3), soi_indiv_k = round(sum(soi_p) / 1e3), acs_persons_k = round(sum(acs_p) / 1e3),
            acs_share_in_soi_zero = round(sum(acs[soi == 0]) / sum(acs), 3), soi_share_in_acs_zero = round(sum(soi[acs == 0]) / sum(soi), 3)), keyby = .(same_state)])
B <- P[soi > 0, .(orig, dest, soi, acs)][, bin := ceiling(NB * frank(soi, ties.method = "random") / .N)][, .(pairs = .N, soi = mean(soi), acs = mean(acs),
      acs_zero = mean(acs == 0)), keyby = bin]
fwrite(B, file.path(OUT, "01_migpuma_binscatter_bins.csv"))
pos <- P[soi > 0 & acs > 0]; f1 <- feols(log(acs) ~ log(soi), pos, vcov = "hetero"); f2 <- fepois(acs ~ log(soi), P[soi > 0], vcov = "hetero")
cat(sprintf("\nPairs with both > 0 (%s): corr of logs %.3f; OLS slope of log ACS on log SOI %.3f (SE %.3f)\n", format(nrow(pos), big.mark = ","), pos[, cor(log(acs), log(soi))], coef(f1)[2], se(f1)[2]))
cat(sprintf("Pairs with SOI > 0 (%s), ACS zeros included: Poisson slope of ACS on log SOI %.3f (SE %.3f); corr in levels %.3f\n", format(P[soi > 0, .N], big.mark = ","), coef(f2)[2], se(f2)[2], P[soi > 0, cor(acs, soi)]))
cat(sprintf("Persons vs individuals, both > 0: corr of logs %.3f\n", P[soi_p > 0 & acs_p > 0, cor(log(acs_p), log(soi_p))]))
cat("\nBins (equal counts of pairs with SOI > 0):\n"); print(B[, lapply(.SD, function(x) round(x, 3))])
sink()

br <- 10^(-1:4); lab <- c("0.1", "1", "10", "100", "1,000", "10,000"); lim <- range(c(B$soi, B$acs)) * c(0.7, 1.4)
g <- ggplot(B, aes(soi, acs)) + geom_abline(slope = 1, intercept = 0, linetype = "22", colour = "grey55", linewidth = 0.3) +
  geom_point(size = 1.4) + annotate("text", x = lim[2] / 1.6, y = lim[2] / 1.1, label = "equal", hjust = 1, vjust = 1, colour = "grey45", size = 9 / .pt) +
  scale_x_log10(breaks = br, labels = lab) + scale_y_log10(breaks = br, labels = lab) + coord_cartesian(xlim = lim, ylim = lim) +
  labs(x = "SOI returns per year", y = "ACS households per year") + theme_ptax(11) + theme(panel.grid.minor = element_blank())
ggsave(file.path(FIG, "01_migpuma_binscatter.pdf"), g, width = 3.4, height = 2.2, bg = "white", device = qpdf)
ggsave(file.path(FIG, "01_migpuma_binscatter.png"), g, width = 3.4, height = 2.2, dpi = 300, bg = "white")
