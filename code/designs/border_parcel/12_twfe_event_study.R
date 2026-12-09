# TWFE event studies on the point x year discontinuities (as specified by the user 2026-11-05):
#   delta_bt = a_b + l_t + sum_{k != 2017} beta_k (T_b x 1[t = k]) + e_bt
# delta_bt: discontinuity (high minus low side) at boundary point b in year t from 10_point_year_rd.R (estimation half).
# T_b: the TCJA change in the after-deduction effective-rate gap at b, in pp of market value (2018 law minus 2017 law, 2017
# owner-occupied parcels of the sign half), for the three market values T1 (2017 sales), T2 (indexed last sale), T3 (AV /
# fraction). Point and year fixed effects; all points weighted equally; SE clustered by state pair. T_b and each outcome-year's
# discontinuities winsorised at their 1st and 99th percentiles.
# BIN=1: T_b replaced by 1[T_b > median of T_b across points] (high vs low exposure group); outputs G_twfe_bin_*.
# Usage: [BIN=1] Rscript 12_twfe_event_study.R <pointyear_rd.csv> <outdir>
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
a <- commandArgs(TRUE); OD <- a[2]; setFixest_notes(FALSE)
wins <- function(x) { q <- quantile(x, c(.01, .99), na.rm = TRUE); pmin(pmax(x, q[1]), q[2]) }
d <- fread(a[1])
tr <- dcast(d[src == "salt" & outcome %in% c("d_1", "d_2", "d_3") & is.finite(est)], pt ~ outcome, value.var = "est")
setnames(tr, c("d_1", "d_2", "d_3"), c("T1", "T2", "T3")); for (v in c("T1", "T2", "T3")) set(tr, j = v, value = wins(tr[[v]]))
BIN <- Sys.getenv("BIN", "0") == "1"; PFX <- if (BIN) "G_twfe_bin_" else "G_twfe_"
if (BIN) for (v in c("T1", "T2", "T3")) set(tr, j = v, value = as.numeric(tr[[v]] > median(tr[[v]], na.rm = TRUE)))
tr[, pair := sub(":.*", "", pt)]
O <- c("eff_rate", "log_eff", "effnet", "log_bill", "log_price", "ratio", "nominal_mv", "sale", "turnover")
y <- d[src %in% c("ev", "ind") & outcome %in% O & is.finite(est), .(pt, outcome, year, est)][, est := wins(est), by = .(outcome, year)]
y <- merge(y, tr, by = "pt")
res <- list()
for (o in O) for (tv in c("T1", "T2", "T3")) { z <- y[outcome == o & is.finite(get(tv))]
  m <- tryCatch(feols(as.formula(paste0("est ~ i(year, ", tv, ", ref = 2017) | pt + year")), z, cluster = ~pair), error = function(e) NULL); if (is.null(m)) next
  ct <- as.data.table(coeftable(m), keep.rownames = "term")[, year := as.integer(sub("year::(\\d+):.*", "\\1", term))]
  res[[length(res) + 1]] <- ct[, .(outcome = o, treat = tv, year, beta = Estimate, se = `Std. Error`, points = uniqueN(z$pt), pairs = uniqueN(z$pair), nobs = nobs(m))] }
R <- rbindlist(res); R <- rbind(R, unique(R[, .(outcome, treat, points, pairs, nobs)])[, `:=`(year = 2017L, beta = 0, se = 0)], fill = TRUE)[order(outcome, treat, year)]
fwrite(R, file.path(OD, paste0(PFX, "event_studies.csv")))
P <- R[, .(pre_2013_16 = mean(beta[year %in% 2013:2016]), post_2018_24 = mean(beta[year >= 2018])), by = .(outcome, treat, points, pairs)]
fwrite(P, file.path(OD, paste0(PFX, "pre_post.csv")))
g <- ggplot(R, aes(year, beta, colour = treat)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey60") +
  geom_pointrange(aes(ymin = beta - 1.96 * se, ymax = beta + 1.96 * se), size = 0.15, position = position_dodge(width = 0.6)) + facet_wrap(~outcome, scales = "free_y", ncol = 3) +
  theme_minimal(base_size = 9) + scale_colour_manual(values = c("#b2182b", "#2166ac", "grey40")) +
  labs(x = NULL, y = if (BIN) "beta_k: high minus low exposure group, discontinuity in year k relative to 2017" else "beta_k: discontinuity in year k per pp of TCJA treatment, relative to 2017", colour = if (BIN) "split on" else "treatment",
       title = if (BIN) "TWFE event studies: points above vs below the median TCJA change in the after-deduction rate gap" else "TWFE event studies: point x year border discontinuities on the TCJA change in the after-deduction rate",
       subtitle = "point and year FE; T in pp (T1: 2017 sales, T2: indexed last sale, T3: AV / fraction); winsorised 1/99; 95% CI by state pair") + theme(legend.position = "bottom")
ggsave(file.path(OD, paste0(PFX, "event_studies.png")), g, width = 11, height = 10, dpi = 150, bg = "white")
cat("done\n")
