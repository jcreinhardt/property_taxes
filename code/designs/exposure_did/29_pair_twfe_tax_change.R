# Two-way fixed effects event study of state-to-state flows on the pair's tax change (user request 2026-12-02).
# Model: log returns moving o -> d in year t = pair effect + year effect + sum over years of beta_t x dD_od, beta_2017 = 0, where
#   dD_od = dR_d - dR_o, dR_s = r_net(s, 2018) - r_net(s, 2017), r_net = the effective state income tax rate after the federal deduction
#   of script 19 (state income tax collections / AGI minus the federal marginal rate of itemisers x deducted state and local income
#   taxes / AGI; pp of AGI). beta_t: log points of flow per pp of the differential, relative to 2017. A cap effect is beta < 0 from 2018 on
#   (the rate rose more at the destination than at the origin, fewer moves), with flat coefficients before.
#   Also the pooled coefficient on dD_od x (year >= 2018), and both with only the lost federal subsidy (measure "subsidy").
# Two outcomes: "log flow" = log returns moving o -> d; "log odds" (added the same day) = log(returns moving o -> d / returns staying in o),
#   the log odds of moving to d rather than staying. Stayers = the "Non-migrants" row of the state outflow file (returns that did not move;
#   same-state movers, about 3% of filers, are not in it because files 1112 and 1213 do not report them). The two outcomes differ by
#   log stayers of the origin in year t, which the pair and year effects absorb except for origin-specific changes over time.
# Sample as in script 28's residual section: ordered pairs of the 50 states (r_net has no DC) present in all 11 SOI files with a
# positive count, migration years 2012-19 (SOI files 1112-1819). Unweighted and weighted by the pair's mean returns 2012-19.
# SE clustered by origin and by destination (two-way).
# Inputs: data/built/soi/state_dyads.csv (build/soi/10); data/SOI/migration_state/stateoutflowYYZZ.csv (stayers); output/designs/exposure_did/c19_net_rate_change_rates.csv (script 19).
# Outputs: output/designs/exposure_did/c29_pair_twfe_tax_change.{csv,txt}, figures/c29_pair_twfe_tax_change.png (log flow), figures/c29_pair_twfe_tax_change_logodds.png.
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/exposure_did"); FIG <- out_dir("designs/exposure_did/figures")
Y0 <- 2012L; Y1 <- 2019L; REF <- 2017L
dy <- fread(file.path(DATA, "built/soi/state_dyads.csv"))[o <= 56 & d <= 56, .(o, d, y = y2, n1)]
dy <- dy[, if (.N == 11L && all(n1 > 0)) .SD, by = .(o, d)][y >= Y0 & y <= Y1]
rn <- dcast(fread(file.path(OUT, "c19_net_rate_change_rates.csv"))[ty %in% 2017:2018], s ~ ty, value.var = c("r_net", "sub"))
rn <- rn[, .(s, dR = r_net_2018 - r_net_2017, dS = -(sub_2018 - sub_2017))]; stopifnot(rn[, .N] == 50)
e <- merge(dy, rn[, .(o = s, dR_o = dR, dS_o = dS)], by = "o"); e <- merge(e, rn[, .(d = s, dR_d = dR, dS_d = dS)], by = "d")
st <- rbindlist(lapply((Y0 - 2000L):(Y1 - 2000L), function(yy) {
  x <- fread(file.path(DATA, "SOI/migration_state", sprintf("stateoutflow%02d%02d.csv", yy - 1L, yy)), colClasses = "character", encoding = "Latin-1"); setnames(x, tolower(names(x)))
  x[as.integer(y1_statefips) == as.integer(y2_statefips) & grepl("Non-migrants", y2_state_name), .(o = as.integer(y1_statefips), y = 2000L + yy, stay = as.numeric(n1))] }))
e <- merge(e, st, by = c("o", "y"))
e[, `:=`(pair = paste(o, d), ly = log(n1), lodds = log(n1 / stay), rate = dR_d - dR_o, subsidy = dS_d - dS_o, post = as.integer(y > REF), one = 1)][, w := mean(n1), by = pair]
stopifnot(!anyNA(e), e[, uniqueN(pair)] * (Y1 - Y0 + 1L) == e[, .N])

es <- list(); pl <- list()
OC <- c(`log flow` = "ly", `log odds` = "lodds")
for (oc in names(OC)) for (v in c("rate", "subsidy")) for (wn in c("one", "w")) {
  wl <- fifelse(wn == "one", "unweighted", "flow-weighted"); wf <- as.formula(paste0("~", wn))
  m <- feols(as.formula(sprintf("%s ~ i(y, %s, ref = %d) | pair + y", OC[[oc]], v, REF)), e, weights = wf, cluster = ~o + d, notes = FALSE)
  ct <- as.data.table(coeftable(m), keep.rownames = "t")[, .(y = as.integer(sub("y::(\\d+):.*", "\\1", t)), b = Estimate, se = `Std. Error`)]
  es[[paste(oc, v, wn)]] <- rbind(ct, data.table(y = REF, b = 0, se = 0))[order(y)][, `:=`(outcome = oc, measure = v, weight = wl)]
  mp <- feols(as.formula(sprintf("%s ~ %s:post | pair + y", OC[[oc]], v)), e, weights = wf, cluster = ~o + d, notes = FALSE)
  pl[[paste(oc, v, wn)]] <- data.table(outcome = oc, measure = v, weight = wl, b_post = coef(mp)[[1]], se_post = se(mp)[[1]], n_pairs = e[, uniqueN(pair)], n_obs = nobs(mp)) }
es <- rbindlist(es); pl <- rbindlist(pl); setcolorder(es, c("outcome", "measure", "weight", "y"))
fwrite(es, file.path(OUT, "c29_pair_twfe_tax_change.csv"))
sink(file.path(OUT, "c29_pair_twfe_tax_change.txt"))
cat(sprintf("State-to-state flow (returns; log flow, or log odds of moving o -> d vs staying in o) on pair + year fixed effects and year x the pair differential (destination - origin) in the\nTY2017 -> TY2018 change of the effective state income tax rate; %d pairs of 50 states, %d-%d, reference year %d.\ndR by state: mean %.2f pp, SD %.2f, range %.2f to %.2f; pair differential SD %.2f pp. SE clustered by origin and destination.\n\n",
            e[, uniqueN(pair)], Y0, Y1, REF, rn[, mean(dR)], rn[, sd(dR)], rn[, min(dR)], rn[, max(dR)], e[y == Y0, sd(rate)]))
cat("Event study: b = log points per pp of differential, relative to 2017\n")
print(es[, .(outcome, measure, weight, y, b = round(b, 4), se = round(se, 4))])
cat("\nPooled: coefficient on differential x (year >= 2018)\n"); print(pl[, .(outcome, measure, weight, b_post = round(b_post, 4), se_post = round(se_post, 4), n_pairs, n_obs)])
sink(); cat(readLines(file.path(OUT, "c29_pair_twfe_tax_change.txt")), sep = "\n")

pd <- position_dodge(width = 0.25)
TT <- c(`log flow` = "State-to-state flows and the 2017–18 change in the tax rate differential", `log odds` = "Odds of moving vs staying and the 2017–18 change in the tax rate differential")
LH <- c(`log flow` = "Log returns moving origin → destination", `log odds` = "Log odds of moving origin → destination rather than staying in the origin (returns)")
YL <- c(`log flow` = "Log points of flow per pp of tax change differential", `log odds` = "Log points of odds per pp of tax change differential")
FN <- c(`log flow` = "c29_pair_twfe_tax_change.png", `log odds` = "c29_pair_twfe_tax_change_logodds.png")
for (oc in names(OC)) {
  h <- es[outcome == oc & measure == "rate"][, weight := factor(weight, levels = c("unweighted", "flow-weighted"), labels = c("Unweighted", "Flow-weighted"))]
  p <- ggplot(h, aes(y, b, colour = weight)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = REF + 0.5, linetype = 2, colour = "grey50") +
    geom_errorbar(aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se), width = 0, linewidth = 0.5, position = pd) + geom_line(linewidth = 0.6, position = pd) + geom_point(size = 1.7, position = pd) +
    scale_x_continuous(breaks = Y0:Y1) + scale_colour_manual(values = c(Unweighted = "#2166ac", `Flow-weighted` = "#ef8a62"), name = NULL) +
    labs(x = "Migration year (SOI file ending in that year)", y = YL[[oc]], title = TT[[oc]],
         subtitle = paste0(LH[[oc]], " on pair and year fixed effects and year × the change in the effective\nstate income tax rate (after the federal deduction, TY2017 to TY2018) at the destination minus the origin; 2017 = 0.\nBars: 95% CI, clustered by origin and destination. Dashed line: SALT cap (files from 1718 on).")) +
    theme_ptax(9) + theme(plot.subtitle = element_text(size = 7))
  ggsave(file.path(FIG, FN[[oc]]), p, width = 7.4, height = 4.6, dpi = 200) }
