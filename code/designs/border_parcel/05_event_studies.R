# code/designs/border_parcel/05_event_studies.R
# Event studies Delta_t = Delta_t - Delta_2017 for all outcomes from the aggregates of 03 (binned outcomes 1-7) and 04 (index
# outcomes 8-9): tables under both weightings (w_dens = 2016 units per km, w_unif = boundary length), estimation half and all
# units, conventional (p = 1) and robust bias-corrected (p = 2 at the same h), with the county-cluster SE of 03, the uniform-band
# critical value of the multiplier bootstrap, and a second SE from the between-point variation along the boundary (Bartlett HAC,
# 30 km, on w_b (Delta_bt - Delta_t) over the point-level fits of 03). Figures of the yearly coefficients for the 9 outcomes
# (outcome 4 = log bill and log AV) and the curve delta_bt along selected boundaries. Usage: Rscript .../05_event_studies.R <source>
# Outputs: output/designs/border_parcel/p05_<src>_event_studies.csv, p05_<src>_event_studies.png, p05_<src>_event_studies_all_outcomes.png,
#   p05_<src>_curve_eff_rate.png, p05_<src>_hac.csv
source("code/R/paths.R"); source("code/designs/border_parcel/bp_common.R")
suppressPackageStartupMessages({library(data.table); library(ggplot2)}); options(width = 220)
SRC <- commandArgs(TRUE)[1]; if (is.na(SRC)) stop("source?"); OUT <- out_dir("designs/border_parcel"); UD <- src_dir(SRC); HACC <- 30
agg <- fread(file.path(OUT, sprintf("p03_%s_aggregate.csv", SRC))); f4 <- file.path(OUT, sprintf("p04_%s_index_aggregate.csv", SRC))
a4 <- if (file.exists(f4)) fread(f4) else NULL
LAB <- c(eff_rate = "1 effective rate at sale (pp)", ratio = "2 assessment ratio at sale", nominal_mv = "3 nominal rate on market value (pp)", log_bill = "4a log bill (t-1)", log_av = "4b log AV (t-1)", sale_d = "5 arm's-length sale (pp)", turnover_d = "6 turnover (pp)", hh_turnover_d = "13 household turnover (pp)",
         log_price = "7 log sale price", repeat_index = "8 repeat-sales index", hedonic_index = "9 hedonic index", eff_rate_t = "1' effective rate, bill_t", ratio_mv = "2' MV ratio", nominal_mv_lag = "3' nominal rate on MV, t-1", exempt_resid = "exemption residual", log_eff = "log effective rate", log_nominal = "log nominal rate", log_ratio = "log ratio", sale = "sale (level)", turnover = "turnover (level)", hh_turnover = "household turnover (level)")
## between-point HAC SE from the point-level fits of 03
bp <- dq(sprintf("SELECT pt, pair, seg_line, arc_km s_b, bx / 1000 AS bx, \"by\" / 1000 AS by, len_km w_unif, lon, lat FROM '%s'", file.path(GEO, "points.parquet")))
wd <- dq(sprintf("SELECT pt, w_dens FROM '%s'", file.path(UD, sprintf("points_%s.parquet", SRC)))); bp <- merge(bp, wd, by = "pt")
F <- dq(sprintf("SELECT pt, H, \"year\", smp, outcome, rule, n_raw, a1, a2 FROM '%s' WHERE rule = 'fixed'", file.path(UD, sprintf("fits_%s.parquet", SRC))))
D <- dcast(F, outcome + pt + year + smp ~ H, value.var = c("a1", "a2", "n_raw")); D[, `:=`(d1 = a1_1 - a1_0, d2 = a2_1 - a2_0)]
sup <- D[smp == "all" & year %in% c(2016, 2017), .(n0 = sum(n_raw_0), n1 = sum(n_raw_1)), by = .(outcome, pt)]
sup[, nmin := ifelse(grepl("_d$", outcome) | outcome %in% unlist(IND_OUT), NMIN_IND, NMIN_EV)]; keep <- sup[n0 >= nmin & n1 >= nmin, .(outcome, pt)]
D <- merge(D, keep, by = c("outcome", "pt")); D <- merge(D, bp, by = "pt")
D[, isd := grepl("_d$", outcome)]; D <- merge(D, D[year == REF, .(outcome, pt, smp, d1_17 = d1, d2_17 = d2)], by = c("outcome", "pt", "smp"), all.x = TRUE)
D[, `:=`(diff1 = ifelse(isd, d1, d1 - d1_17), diff2 = ifelse(isd, d2, d2 - d2_17))]
hac_se <- function(e, w, bx, by, cut = HACC) { d <- sqrt(outer(bx, bx, "-")^2 + outer(by, by, "-")^2); K <- pmax(1 - d / cut, 0); u <- w * e / sum(w); sqrt(max(sum(u * as.vector(K %*% u)), 0)) }
H <- D[is.finite(diff1) & year != REF, { r <- list(); for (wt in c("dens", "unif")) { w <- if (wt == "dens") w_dens else w_unif; ok <- w > 0 & is.finite(diff1) & is.finite(diff2); if (sum(ok) < 3) next
    e1 <- sum(w[ok] * diff1[ok]) / sum(w[ok]); e2 <- sum(w[ok] * diff2[ok]) / sum(w[ok])
    r[[wt]] <- data.table(weighting = wt, diff_pts = e1, se_hac = hac_se(diff1[ok] - e1, w[ok], bx[ok], by[ok]), diff2_pts = e2, se_hac2 = hac_se(diff2[ok] - e2, w[ok], bx[ok], by[ok]), K = sum(ok)) }; rbindlist(r) }, by = .(outcome, smp, year)]
fwrite(H, file.path(OUT, sprintf("p05_%s_hac.csv", SRC)))
## table: conventional and RBC side by side, cluster SE, uniform crit, HAC SE
a1 <- agg[rule == "fixed" & deg == 1 & year > 0, .(source, outcome, weighting, smp, year, level = est, se_level = se, diff, se_diff, crit_unif_diff, K, n_clusters)]
a2 <- agg[rule == "fixed" & deg == 2 & year > 0, .(outcome, weighting, smp, year, level_rbc = est, se_level_rbc = se, diff_rbc = diff, se_diff_rbc = se_diff, crit_unif_diff_rbc = crit_unif_diff)]
av <- agg[rule == "varying" & deg == 1 & year > 0, .(outcome, weighting, smp, year, diff_hvar = diff, se_diff_hvar = se_diff)]
ES <- merge(merge(merge(a1, a2, by = c("outcome", "weighting", "smp", "year"), all.x = TRUE), av, by = c("outcome", "weighting", "smp", "year"), all.x = TRUE), H[, .(outcome, weighting, smp, year, se_hac, se_hac2)], by = c("outcome", "weighting", "smp", "year"), all.x = TRUE)
if (!is.null(a4)) ES <- rbind(ES, a4[, .(source, outcome, weighting, smp, year, level = NA_real_, se_level = NA_real_, diff, se_diff, crit_unif_diff = NA_real_, K, n_clusters = NA_integer_, se_hac = se_diff, se_ind = se_ind)], fill = TRUE)
ES[, kind := ifelse(outcome %in% c("eff_rate", "ratio", "nominal_mv", "log_bill", "log_av", "sale_d", "turnover_d", "hh_turnover_d", "log_price", "repeat_index", "hedonic_index"), "main", "other")]; setorder(ES, kind, outcome, weighting, smp, year)
fwrite(ES, file.path(OUT, sprintf("p05_%s_event_studies.csv", SRC)))
cat("event studies vs 2017 (density weights, estimation half, conventional; county-cluster SE):\n")
print(dcast(ES[weighting == "dens" & smp == "est" & kind == "main" & year != REF, .(outcome, year, v = sprintf("%.3f (%.3f)", diff, se_diff))], outcome ~ year, value.var = "v"))
cat("\nuniform-band critical values (sup-t, 95%) and the ratio of the HAC-along-boundary SE to the cluster SE (median over years):\n")
print(ES[weighting == "dens" & smp == "est" & kind == "main" & year != REF, .(crit_unif = round(mean(crit_unif_diff, na.rm = TRUE), 2), hac_over_cluster = round(median(se_hac / se_diff, na.rm = TRUE), 2), rbc_minus_conv_median = round(median(diff_rbc - diff, na.rm = TRUE), 4)), by = outcome])
## figures
pl <- ES[kind == "main" & smp == "est" & year != REF]; pl[, lab := factor(LAB[outcome], levels = LAB[c("eff_rate", "ratio", "nominal_mv", "log_bill", "log_av", "sale_d", "turnover_d", "hh_turnover_d", "log_price", "repeat_index", "hedonic_index")])]
pl[outcome %in% c("sale_d", "turnover_d", "hh_turnover_d"), `:=`(diff = diff * 100, se_diff = se_diff * 100, diff_rbc = diff_rbc * 100, se_diff_rbc = se_diff_rbc * 100)]
pl[, `:=`(lo = diff - 1.96 * se_diff, hi = diff + 1.96 * se_diff, ulo = diff - fcoalesce(crit_unif_diff, 1.96) * se_diff, uhi = diff + fcoalesce(crit_unif_diff, 1.96) * se_diff)]
g <- ggplot(pl, aes(year, diff, colour = weighting, fill = weighting)) + geom_hline(yintercept = 0, colour = "grey50") + geom_vline(xintercept = REF, linetype = 2, colour = "grey70") +
  geom_ribbon(data = pl[weighting == "dens"], aes(ymin = ulo, ymax = uhi), alpha = 0.12, colour = NA) + geom_errorbar(aes(ymin = lo, ymax = hi), width = 0.3, position = position_dodge(0.5)) + geom_line(position = position_dodge(0.5)) + geom_point(position = position_dodge(0.5), size = 1.2) +
  geom_point(data = pl[weighting == "dens" & is.finite(diff_rbc)], aes(y = diff_rbc), shape = 1, size = 1.6, position = position_dodge(0.5)) +
  facet_wrap(~lab, scales = "free_y", ncol = 3) + scale_colour_manual(values = c(dens = "#b2182b", unif = "#2166ac"), labels = c(dens = "2016 density weights", unif = "uniform per km")) + scale_fill_manual(values = c(dens = "#b2182b", unif = "#2166ac"), guide = "none") +
  theme_ptax(9) + labs(x = NULL, y = "high minus low side, difference vs 2017", colour = NULL, title = sprintf("Parcel-level border event studies (%s): high-rate side minus low-rate side, relative to 2017", SRC), subtitle = "estimation half; bars 95% pointwise (county clusters), band 95% uniform over years (multiplier bootstrap); hollow = robust bias-corrected")
ggsave(file.path(OUT, sprintf("p05_%s_event_studies.png", SRC)), g, width = 11, height = 10, dpi = 150)
pl2 <- ES[kind == "other" & smp == "est" & weighting == "dens" & year != REF & !outcome %in% c("sale", "turnover", "hh_turnover")]; if (nrow(pl2)) { pl2[, lab := fcoalesce(LAB[outcome], outcome)]
  g2 <- ggplot(pl2, aes(year, diff)) + geom_hline(yintercept = 0, colour = "grey50") + geom_errorbar(aes(ymin = diff - 1.96 * se_diff, ymax = diff + 1.96 * se_diff), width = 0.3) + geom_line() + geom_point(size = 1.2) + facet_wrap(~lab, scales = "free_y", ncol = 3) + theme_ptax(9) + labs(x = NULL, y = "difference vs 2017", title = sprintf("Other event outcomes (%s), density weights, estimation half", SRC))
  ggsave(file.path(OUT, sprintf("p05_%s_event_studies_all_outcomes.png", SRC)), g2, width = 11, height = 7, dpi = 150) }
# curve delta_bt along the boundary for the effective rate: 2017 level and 2023 difference, longest pairs with support
cv <- D[outcome == "eff_rate" & smp == "est" & year %in% c(REF, 2023)]; top <- cv[, .N, by = pair][order(-N)][1:min(6, .N), pair]
if (nrow(cv) && length(top)) { cv <- cv[pair %in% top]; cv[, what := ifelse(year == REF, "2017 level delta_b", "2023 minus 2017")]; cv[, val := ifelse(year == REF, d1, diff1)]
  g3 <- ggplot(cv, aes(s_b, val, colour = what)) + geom_hline(yintercept = 0, colour = "grey50") + geom_line() + geom_point(size = 0.6) + facet_wrap(~pair, scales = "free_x") + theme_ptax(9) + scale_colour_manual(values = c("#b2182b", "#2166ac")) + labs(x = "arc position along the boundary (km)", y = "effective-rate discontinuity (pp)", colour = NULL, title = sprintf("Effective-rate discontinuity along the boundary (%s, fixed h, estimation half)", SRC))
  ggsave(file.path(OUT, sprintf("p05_%s_curve_eff_rate.png", SRC)), g3, width = 11, height = 6, dpi = 150) }
cat("done\n")
