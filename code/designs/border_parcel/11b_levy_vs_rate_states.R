# Event studies (uniform averages over points, 2017 subtracted) split by how the two states' local governments set taxes:
# levy-driven (budget target, the rate is the residual) vs rate-driven (the rate is set, revenue floats with the base).
# Classification from our own estimates: the state-level levy offset of designs/assessment_lag/01 (slope of d log(bill/AV) on
# d log(AV per parcel) across district-years; -1 = the levy is fixed, 0 = the rate is fixed). Levy-driven if <= -0.7,
# rate-driven if >= -0.3, unassigned in between (and AK, DC, HI without an estimate). Points: both sides levy-driven,
# both rate-driven, or one each (mixed); points touching an unassigned state are dropped.
# Usage: Rscript 11b_levy_vs_rate_states.R <pointyear_rd.csv> <outdir>
suppressPackageStartupMessages({library(data.table); library(ggplot2)})
a <- commandArgs(TRUE); OD <- a[2]
lv <- fread("output/designs/assessment_lag/a01_levy_tracking.csv")[grepl("levy offset by state", model), .(stfips = sub(".*: ", "", model), offset = estimate)]
fa <- unique(as.data.table(tigris::fips_codes)[, .(stfips = state_code, ab = state)]); lv <- merge(lv, fa, by = "stfips")
lv[, type := fifelse(offset <= -0.7, "levy", fifelse(offset >= -0.3, "rate", "unassigned"))]
fwrite(lv[order(offset)], file.path(OD, "F_state_levy_offset_types.csv"))
d <- fread(a[1])[src %in% c("ev", "ind") & is.finite(est)]
d[, c("s1", "s2") := tstrsplit(sub(":.*", "", pt), "-", fixed = TRUE)]
d <- merge(d, lv[, .(s1 = ab, t1 = type)], by = "s1", all.x = TRUE); d <- merge(d, lv[, .(s2 = ab, t2 = type)], by = "s2", all.x = TRUE)
d[, grp := fifelse(t1 == "levy" & t2 == "levy", "both levy-driven", fifelse(t1 == "rate" & t2 == "rate", "both rate-driven",
                   fifelse((t1 == "levy" & t2 == "rate") | (t1 == "rate" & t2 == "levy"), "mixed", NA_character_)))]
d <- d[!is.na(grp)][, pair := sub(":.*", "", pt)]
ref <- d[year == 2017 & !grepl("_d$", outcome), .(pt, outcome, ref = est)]
d <- merge(d, ref, by = c("pt", "outcome"), all.x = TRUE)[, D := fifelse(grepl("_d$", outcome), est, est - ref)][grepl("_d$", outcome) & year == 2017, D := 0][is.finite(D)]
cl <- function(x, g) { m <- mean(x); u <- tapply(x - m, g, sum); c(m, sqrt(sum(u^2)) / length(x)) }
es <- d[, { r <- cl(D, pair); l <- cl(est, pair); .(points = .N, pairs = uniqueN(pair), mean = r[1], se = r[2], level = l[1], level_se = l[2]) }, by = .(grp, outcome, year)][order(grp, outcome, year)]
fwrite(es, file.path(OD, "F_event_studies_by_levy_type.csv"))
cat("points and pairs by group (eff_rate, 2017):\n"); print(es[outcome == "eff_rate" & year == 2017, .(grp, points, pairs)])
cat("pairs per group:\n"); print(d[outcome == "eff_rate" & year == 2017, .(pairs = paste(sort(unique(pair)), collapse = " ")), by = grp])
O <- c("eff_rate", "log_eff", "log_bill", "log_price", "ratio", "sale_d", "turnover_d")
g <- ggplot(es[outcome %in% O], aes(year, mean, colour = grp)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey60") +
  geom_pointrange(aes(ymin = mean - 1.96 * se, ymax = mean + 1.96 * se), size = 0.2, position = position_dodge(width = 0.5)) +
  facet_wrap(~outcome, scales = "free_y", ncol = 2) + theme_minimal(base_size = 9) + scale_colour_manual(values = c("#b2182b", "#2166ac", "grey45")) +
  labs(x = NULL, y = "uniform mean of (discontinuity in t - discontinuity in 2017)", colour = NULL,
       title = "Border event studies by how the two states set property taxes", subtitle = "levy-driven: levy offset <= -0.7; rate-driven: >= -0.3 (assessment_lag/01); 95% CI clustered by state pair") +
  guides(colour = guide_legend(nrow = 1)) + theme(legend.position = "bottom")
ggsave(file.path(OD, "F_event_studies_by_levy_type.png"), g, width = 9, height = 10, dpi = 150, bg = "white")
