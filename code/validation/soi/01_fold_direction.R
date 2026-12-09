# Which neighbouring AGI class receives an item SOI folded away (user, 2026-12-09)? SOI county data by size of AGI: an
# item with fewer than 20 returns in a class is "combined with data in an adjacent size class, as appropriate"; the Excel
# files star the emptied cell (NA in build/soi/19) but not the receiver. For an interior class k (2-7) whose two
# neighbours are both positive, the receiver is not identified by the data. Procedure (user's design):
#   treated    = county-years with item cell k folded (NA), cells k-1 and k+1 published and > 0;
#   comparison = county-years whose item count in k is just above the threshold (20-40 returns), neighbours > 0;
#   both need returns (N1) published in k-1, k, k+1. The folded item count (1-19) sits in the receiver.
#   Per county, take-up of the item in class j relative to the county's overall take-up (item_total / N1_total; county
#   totals include the folded count); expected item_j = N1_j x county take-up x the comparison counties' relative take-up
#   of class j (ratio estimator: sum of item_j / sum of N1_j x county take-up; same item, year and k);
#   excess_j = item_j - expected_j, in returns. The receiving class should show an excess of about the folded count
#   (1-19); classes k-2 and k+2 receive nothing and show how much treated and comparison counties differ otherwise.
# Data: 2012-2022 (2011 has other classes), county class rows, files with unreliable stars (IA 2015, AK 2021, NE 2014,
#   TX 2021) dropped. Items: the count of each item (returns with the item; NUMDEP = dependents).
# Input: data/built/soi/county_agi_excel.csv.gz. Outputs: output/validation/soi/01_fold_direction.txt,
#   01_fold_direction.csv (item x k x period x class offset), figures/01_fold_direction.{pdf,png}.
suppressPackageStartupMessages({library(data.table); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("validation/soi"); FIG <- out_dir("validation/soi/figures")
qpdf <- function(filename, ...) grDevices::quartz(type = "pdf", file = filename, ...)
ITEMS <- c(MARS2 = "joint returns", NUMDEP = "dependents", ELDERLY = "elderly returns", N00200 = "wages", N00300 = "taxable interest",
           N00600 = "ordinary dividends", N01000 = "net capital gain", N01750 = "IRA and pensions", N02300 = "unemployment",
           N18425 = "state and local income tax", N18460 = "limited SALT deduction")
LO <- 20; HI <- 40
d <- fread(file.path(DATA, "built/soi/county_agi_excel.csv.gz"), select = c("year", "statefips", "countyfips", "agi_stub", "stars_unreliable", "N1", names(ITEMS)))
d <- d[countyfips != 0 & stars_unreliable == 0 & year >= 2012]
for (v in c("N1", names(ITEMS))) set(d, j = v, value = as.numeric(d[[v]]))

res <- list(); cnt <- list()
for (it in names(ITEMS)) {
  x <- d[, .(year, statefips, countyfips, agi_stub, n = N1, x = get(it))]
  tot <- x[agi_stub == 0, .(year, statefips, countyfips, Ntot = n, Xtot = x)]
  x <- x[agi_stub > 0]
  if (x[, all(is.na(x))]) next
  yrs <- x[, .(ok = any(!is.na(x))), by = year][ok == TRUE, year]; x <- x[year %in% yrs]
  w <- dcast(x, year + statefips + countyfips ~ agi_stub, value.var = c("x", "n"))
  w <- merge(w, tot, by = c("year", "statefips", "countyfips"))[Xtot > 0 & Ntot > 0]
  w[, R := Xtot / Ntot]
  for (k in 2:7) {
    xk <- w[[paste0("x_", k)]]; xd <- w[[paste0("x_", k - 1)]]; xu <- w[[paste0("x_", k + 1)]]
    nok <- !is.na(w[[paste0("n_", k - 1)]]) & !is.na(w[[paste0("n_", k)]]) & !is.na(w[[paste0("n_", k + 1)]])
    nbr <- !is.na(xd) & !is.na(xu) & xd > 0 & xu > 0 & nok
    grp <- fifelse(is.na(xk) & nbr, "treated", fifelse(!is.na(xk) & xk >= LO & xk <= HI & nbr, "comparison", NA_character_))
    cnt[[length(cnt) + 1]] <- data.table(item = it, k = k, w[, .(year)], grp)[!is.na(grp), .N, by = .(item, k, year, grp)]
    # county take-up: all classes (R), or only the classes outside k-1..k+1 (R2: free of the folded count and of class k)
    nd <- w[[paste0("n_", k - 1)]]; nk <- w[[paste0("n_", k)]]; nu <- w[[paste0("n_", k + 1)]]
    R2 <- (w$Xtot - xd - xu - fcoalesce(xk, 0)) / (w$Ntot - nd - nk - nu)
    for (nm in c("all classes", "outside k-1..k+1")) {
      Rn <- if (nm == "all classes") w$R else R2
      for (o in c(-2, -1, 1, 2)) {
        j <- k + o; if (j < 1 || j > 8) next
        z <- w[, .(year, xj = get(paste0("x_", j)), nj = get(paste0("n_", j)))][, `:=`(R = Rn, grp = grp)]
        z <- z[!is.na(grp) & !is.na(xj) & !is.na(nj) & nj > 0 & !is.na(R) & R > 0]
        shat <- z[grp == "comparison", .(shat = sum(xj) / sum(nj * R), n_comp = .N), by = year]   # ratio estimator: comparison excess sums to 0
        z <- merge(z, shat, by = "year")
        z[, excess := xj - nj * R * shat]
        res[[length(res) + 1]] <- z[, .(item = it, k = k, norm = nm, offset = o, year, grp, excess, xj)]
      }
    }
  }
}
E <- rbindlist(res); C <- rbindlist(cnt)
E[, period := fifelse(year <= 2017, "2012-17", "2018-22")]
summ <- function(D, by) D[, .(counties = .N, excess = mean(excess), se = sd(excess) / sqrt(.N), item_count = mean(xj)), by = by]
S_all <- summ(E, c("item", "k", "norm", "offset", "grp"))[, period := "2012-22"]
S_per <- summ(E, c("item", "k", "norm", "offset", "grp", "period"))
S <- rbind(S_all, S_per, use.names = TRUE)
fwrite(S[order(item, k, norm, period, grp, offset)], file.path(OUT, "01_fold_direction.csv"))

sink(file.path(OUT, "01_fold_direction.txt"), split = TRUE)
cat("Direction of SOI folds: excess item returns in the classes around a folded interior class k, per treated county-year\n")
cat(sprintf("treated: item cell k folded, both neighbours > 0; comparison: item count in k = %d-%d; 2012-22, unreliable files dropped\n", LO, HI))
cat("excess = item count - N1 x county take-up x comparison counties' mean relative take-up of that class (same item, year, k)\n")
cat("columns: k-2, k-1 (down), k+1 (up), k+2 = mean excess returns per treated county-year (SE); comparison counties' mean excess in brackets\n\n")
options(width = 200)
for (pn in list(c("2012-22", "all classes"), c("2012-22", "outside k-1..k+1"), c("2012-17", "all classes"), c("2018-22", "all classes"))) {
  p <- pn[1]; cat("=====", p, "| county take-up from", pn[2], "\n")
  T <- S[period == p & grp == "treated" & norm == pn[2]]
  T[, cell := sprintf("%.1f (%.1f)", excess, se)]
  tt <- dcast(T, item + k ~ offset, value.var = "cell", fill = "")
  setnames(tt, as.character(c(-2, -1, 1, 2)), c("k-2", "k-1 (down)", "k+1 (up)", "k+2"), skip_absent = TRUE)
  per <- if (p == "2012-22") C else if (p == "2012-17") C[year <= 2017] else C[year >= 2018]
  n <- per[, .(treated = sum(N[grp == "treated"]), comparison = sum(N[grp == "comparison"])), by = .(item, k)]
  tt <- merge(n, tt, by = c("item", "k"))[, item := ITEMS[item]]
  print(tt[order(item, k)], row.names = FALSE)
  cat("\n")
}
sink()

# Figure: excess returns per treated county-year by class offset, one panel per k, the two SALT items and the others pooled
F <- S[period == "2012-22" & grp == "treated" & norm == "all classes"]
F[, group := fifelse(item == "N18425", "state and local income tax", fifelse(item == "N18460", "limited SALT deduction", "other items"))]
F <- F[, .(excess = weighted.mean(excess, counties), se = sqrt(sum((counties / sum(counties))^2 * se^2))), by = .(group, k, offset)]
F[, panel := factor(sprintf("folded class %d", k), levels = sprintf("folded class %d", 2:7))]
cols <- c("state and local income tax" = "#C0392B", "limited SALT deduction" = "#E67E22", "other items" = "grey45")
g <- ggplot(F, aes(offset, excess, colour = group)) + geom_hline(yintercept = 0, colour = "grey70", linewidth = 0.3) +
  geom_pointrange(aes(ymin = excess - 1.96 * se, ymax = excess + 1.96 * se), position = position_dodge(width = 0.5), size = 0.15, linewidth = 0.35) +
  facet_wrap(~panel, nrow = 2) + scale_x_continuous(breaks = c(-2, -1, 1, 2), labels = c("k-2", "k-1", "k+1", "k+2")) +
  scale_colour_manual(values = cols, name = NULL) + labs(x = NULL, y = "Excess returns per county") + theme_ptax(11) +
  theme(panel.grid.minor = element_blank(), legend.position = "bottom")
ggsave(file.path(FIG, "01_fold_direction.pdf"), g, width = 6.8, height = 4.2, bg = "white", device = qpdf)
ggsave(file.path(FIG, "01_fold_direction.png"), g, width = 6.8, height = 4.2, dpi = 300, bg = "white")
