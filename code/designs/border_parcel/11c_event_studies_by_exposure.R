# Uniform-average event studies (discontinuity in year t minus the point's 2017 discontinuity, mean over points) computed
# separately for boundary points above and below the median of T_b (the TCJA change in the after-deduction rate gap), plotted
# side by side; one column per treatment version (T1: 2017 sales, T2: indexed last sale, T3: AV / fraction). 95% CI clustered
# by state pair. Also the difference high minus low exposure per outcome-year (OLS of the point's change on the high-exposure
# indicator, SE clustered by state pair): I_exposure_difference.{csv,png}. Usage: Rscript 11c_event_studies_by_exposure.R <pointyear_rd.csv> <outdir>
suppressPackageStartupMessages({library(data.table); library(ggplot2); library(fixest)})
a <- commandArgs(TRUE); OD <- a[2]
d <- fread(a[1])
tr <- dcast(d[src == "salt" & outcome %in% c("d_1", "d_2", "d_3") & is.finite(est)], pt ~ outcome, value.var = "est"); setnames(tr, c("d_1", "d_2", "d_3"), c("T1", "T2", "T3"))
tr <- melt(tr, id.vars = "pt", variable.name = "treat", value.name = "T")[is.finite(T)][, grp := fifelse(T > median(T), "high exposure (above median)", "low exposure (below median)"), by = treat]
O <- c("eff_rate", "log_eff", "effnet", "log_bill", "log_price", "ratio", "sale_d", "turnover_d")
e <- d[src %in% c("ev", "ind") & outcome %in% O & is.finite(est), .(pt, outcome, year, est)]
ref <- e[year == 2017 & !grepl("_d$", outcome), .(pt, outcome, ref = est)]
e <- merge(e, ref, by = c("pt", "outcome"), all.x = TRUE)[, D := fifelse(grepl("_d$", outcome), est, est - ref)][grepl("_d$", outcome) & year == 2017, D := 0][is.finite(D)]
e[, pair := sub(":.*", "", pt)]
x <- merge(e, tr, by = "pt", allow.cartesian = TRUE)
cl <- function(v, g) { m <- mean(v); u <- tapply(v - m, g, sum); c(m, sqrt(sum(u^2)) / length(v)) }
es <- x[, { r <- cl(D, pair); .(points = .N, pairs = uniqueN(pair), mean = r[1], se = r[2]) }, by = .(treat, grp, outcome, year)][order(treat, outcome, grp, year)]
fwrite(es, file.path(OD, "I_event_studies_by_exposure.csv"))
es[, outcome := factor(outcome, O)]
g <- ggplot(es, aes(year, mean, colour = grp)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey60") +
  geom_pointrange(aes(ymin = mean - 1.96 * se, ymax = mean + 1.96 * se), size = 0.15, position = position_dodge(width = 0.5)) +
  facet_grid(outcome ~ treat, scales = "free_y") + theme_minimal(base_size = 9) + scale_colour_manual(values = c("#b2182b", "#2166ac")) +
  labs(x = NULL, y = "uniform mean over points of (discontinuity in t - discontinuity in 2017)", colour = NULL,
       title = "Border event studies for high- and low-exposure points", subtitle = "points split at the median of T_b (T1: 2017 sales, T2: indexed last sale, T3: AV / fraction); 95% CI clustered by state pair") +
  theme(legend.position = "bottom")
ggsave(file.path(OD, "I_event_studies_by_exposure.png"), g, width = 10, height = 14, dpi = 150, bg = "white")
dd <- x[year != 2017, { m <- tryCatch(feols(D ~ hi, data.table(D = D, hi = grp == "high exposure (above median)", pair = pair), cluster = ~pair, notes = FALSE), error = function(e) NULL)
  if (is.null(m)) .(diff = NA_real_, se = NA_real_) else .(diff = coef(m)[["hiTRUE"]], se = se(m)[["hiTRUE"]]) }, by = .(treat, outcome, year)]
dd <- rbind(dd, unique(dd[, .(treat, outcome)])[, `:=`(year = 2017L, diff = 0, se = 0)])[order(treat, outcome, year)]
fwrite(dd, file.path(OD, "I_exposure_difference.csv")); dd[, outcome := factor(outcome, O)]
g2 <- ggplot(dd, aes(year, diff)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey60") +
  geom_pointrange(aes(ymin = diff - 1.96 * se, ymax = diff + 1.96 * se), size = 0.15, colour = "#b2182b") + facet_grid(outcome ~ treat, scales = "free_y") + theme_minimal(base_size = 9) +
  labs(x = NULL, y = "high minus low exposure: change in the discontinuity since 2017", title = "Difference between high- and low-exposure points",
       subtitle = "points split at the median of T_b (T1: 2017 sales, T2: indexed last sale, T3: AV / fraction); 95% CI clustered by state pair")
ggsave(file.path(OD, "I_exposure_difference.png"), g2, width = 10, height = 14, dpi = 150, bg = "white")
cat("done\n")
