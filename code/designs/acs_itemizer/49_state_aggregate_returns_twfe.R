# Do the county SOI data, aggregated to states, reproduce the state TWFE results on the stock of filers? (user, 2026-12-09)
# Benchmark: code/designs/exposure_did/30_state_stock_twfe_tax_change.R on branch claude/migration-flow-stability-e54754
#   (notebook 2026-12-09-state-stock-income-source-elasticities): SOI Historic Table 2 returns by state, TY2012-19, 50 states (no DC),
#   outcome = state + year FE + sum_t beta_t x 1[year = t] x dR_s, beta_2017 = 0; pooled: beta x dR_s x (year >= 2018);
#   dR_s = r_net(s, 2018) - r_net(s, 2017) from exposure_did script 19 (output/designs/exposure_did/c19_net_rate_change_rates.csv, pp);
#   weighted by the state's 2016 returns and unweighted; SE clustered by state; all 50 states and without Florida and Texas.
# Here the same models with each of the two pieces swapped for ours:
#   outcome source  "HT2"    = Historic Table 2 (data/built/soi/ht2_state_bins.csv, as in script 30);
#                   "county" = SOI county files by AGI (build/soi/19), summed over each state's counties;
#   treatment       "s19"    = dR from exposure_did script 19, as in script 30;
#                   "county" = 2017 -> 2018 change of our post-itemisation rate tau (build/soi/22), aggregated to the state as the
#                              AGI-weighted mean over its counties.
# Outcomes: (a) log returns, all; (b) log returns with AGI of $200k or more; (c) $200k+ share of returns (pp). The county files' top class
#   is $200k+, so script 30's $1m+ and $500k+ outcomes cannot be built from them; (b) and (c) use $200k+ in both sources. In the county
#   files a county's $200k+ cell with fewer than 20 returns is folded into the class below and counts as 0 here (state sums of the
#   published cells; the gap to the county files' own state rows is printed).
# Weights: each source's own 2016 returns; script 30's unweighted versions are not run (user, 2026-12-09: return-weighted only).
# Sample, years, FE, clustering, reference year as in script 30.
# Inputs: data/built/soi/ht2_state_bins.csv, data/built/soi/county_agi_excel.csv.gz, data/built/soi/county_taxsim_rates.csv,
#   output/designs/exposure_did/c19_net_rate_change_rates.csv.
# Outputs: output/designs/acs_itemizer/49_state_aggregate_returns_twfe.{txt,csv}, figures/49_state_aggregate_returns_es.{pdf,png}.
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures")
qpdf <- function(filename, ...) grDevices::quartz(type = "pdf", file = filename, ...)
Y0 <- 2012L; Y1 <- 2019L; REF <- 2017L

# treatments
r19 <- fread(file.path(OUTPUT, "designs/exposure_did/c19_net_rate_change_rates.csv"))[ty %in% 2017:2018, .(st, y = ty, r_net)]
r19 <- dcast(r19, st ~ y, value.var = "r_net")[, .(st, dR_s19 = `2018` - `2017`)]
ST <- r19$st; stopifnot(length(ST) == 50L)
S <- fread(file.path(DATA, "built/soi/county_taxsim_rates.csv"))[year %in% 2017:2018 & !is.na(tau) & agi > 0]
rc <- dcast(S[, .(tau = sum(tau * agi) / sum(agi)), by = .(st = state, y = year)], st ~ y, value.var = "tau")[, .(st, dR_county = `2018` - `2017`)]
TR <- merge(r19, rc, by = "st"); stopifnot(nrow(TR) == 50L)

# outcomes
h <- fread(file.path(DATA, "built/soi/ht2_state_bins.csv"))[year %between% c(Y0, Y1) & area %in% ST]
stopifnot(h[, .(k = .N, has200 = any(lo == 2e5)), by = .(year, area)][, all(k == 10L & has200)])
h <- h[, .(src = "HT2", ret = sum(returns), r200 = sum(returns[lo >= 2e5])), by = .(st = area, y = year)]
X <- fread(file.path(DATA, "built/soi/county_agi_excel.csv.gz"), select = c("year", "state", "countyfips", "agi_stub", "N1"))[year %between% c(Y0, Y1) & state %in% ST & agi_stub %in% c(0L, 8L)]
cs <- X[countyfips != 0, .(src = "county", ret = sum(N1[agi_stub == 0]), r200 = sum(N1[agi_stub == 8], na.rm = TRUE), folded200 = sum(is.na(N1[agi_stub == 8]))), by = .(st = state, y = year)]
sr <- X[countyfips == 0, .(st = state, y = year, ret_row = N1[agi_stub == 0], r200_row = N1[agi_stub == 8]), by = .(state, year)][, .(st, y, ret_row, r200_row)]
chk <- merge(cs, sr, by = c("st", "y"))
D <- rbind(h, cs[, .(src, st, y, ret, r200)])
stopifnot(D[, .N] == 2L * 50L * (Y1 - Y0 + 1L), !anyNA(D))
D <- merge(D, TR, by = "st")
D[, `:=`(l_all = log(ret), l_200 = log(r200), sh_200 = 100 * r200 / ret, post = as.integer(y > REF), one = 1)][, w := ret[y == 2016L], by = .(src, st)]

OC <- c(l_all = "(a) Log returns, all", l_200 = "(b) Log returns, AGI $200k+", sh_200 = "(c) $200k+ share of returns (pp)")
SM <- c(`50 states` = "", `48 states, no FL TX` = "FL TX")
G <- CJ(src = c("HT2", "county"), tr = c("s19", "county"), oc = names(OC), sm = names(SM), wn = "w", sorted = FALSE)
ES <- list(); PL <- list()
for (i in seq_len(nrow(G))) { g <- G[i]; d <- D[src == g$src & !st %in% strsplit(SM[[g$sm]], " ")[[1]]]; tv <- paste0("dR_", g$tr); wf <- as.formula(paste0("~", g$wn))
  m <- feols(as.formula(sprintf("%s ~ i(y, %s, ref = %d) | st + y", g$oc, tv, REF)), d, weights = wf, cluster = ~st, notes = FALSE)
  ct <- as.data.table(coeftable(m), keep.rownames = "t")[, .(y = as.integer(sub("y::(\\d+):.*", "\\1", t)), b = Estimate, se = `Std. Error`)]
  ES[[i]] <- cbind(g, rbind(ct, data.table(y = REF, b = 0, se = 0))[order(y)])
  mp <- feols(as.formula(sprintf("%s ~ %s:post | st + y", g$oc, tv)), d, weights = wf, cluster = ~st, notes = FALSE)
  PL[[i]] <- cbind(g, b = coef(mp)[[1]], se = se(mp)[[1]], n = nobs(mp)) }
ES <- rbindlist(ES); PL <- rbindlist(PL)
fwrite(rbind(PL[, .(type = "pooled", src, tr, oc, sm, wn, y = NA_integer_, b, se)], ES[, .(type = "event study", src, tr, oc, sm, wn, y, b, se)]), file.path(OUT, "49_state_aggregate_returns_twfe.csv"))

f <- function(b, se) sprintf("%+.4f (%.4f)%s", b, se, fifelse(abs(b / se) > 2.576, "***", fifelse(abs(b / se) > 1.96, "**", fifelse(abs(b / se) > 1.645, "*", ""))))
sink(file.path(OUT, "49_state_aggregate_returns_twfe.txt"), split = TRUE)
cat(sprintf("State TWFE of the stock of filers on dR x post, TY%d-%d, ref %d, state + year FE, SE clustered by state (script 30 of exposure_did, branch migration-flow-stability)\n", Y0, Y1, REF))
cat("Source: HT2 = Historic Table 2; county = SOI county files summed by state. Treatment: s19 = exposure_did script 19 dR; county = our tau, AGI-weighted over counties.\n\n")
cat("Data check, returns: county sums vs HT2 (% difference, all states)\n")
cmp <- merge(cs[, .(st, y, ret_c = ret, r200_c = r200)], h[, .(st, y, ret_h = ret, r200_h = r200)], by = c("st", "y"))
print(cmp[, .(all_pct = round(100 * (sum(ret_c) / sum(ret_h) - 1), 3), all_maxabs_state_pct = round(max(abs(100 * (ret_c / ret_h - 1))), 3),
              r200_pct = round(100 * (sum(r200_c) / sum(r200_h) - 1), 3), r200_maxabs_state_pct = round(max(abs(100 * (r200_c / r200_h - 1))), 3)), by = y])
cat("Largest state gaps in all returns (%, county sums vs HT2):\n"); print(cmp[, .(st, y, pct = round(100 * (ret_c / ret_h - 1), 3))][order(-abs(pct))][1:8])
cat(sprintf("County sums minus the county files' own state rows (counts are rounded to tens): all returns %+.4f%% overall, max |diff| %s returns; $200k+ %+.4f%% overall, range %+.3f%% to %+.3f%% by state-year; folded county $200k+ cells %d\n\n",
            chk[, 100 * (sum(ret) / sum(ret_row) - 1)], chk[, max(abs(ret - ret_row))], chk[, 100 * (sum(r200) / sum(r200_row) - 1)], chk[, min(100 * (r200 / r200_row - 1))], chk[, max(100 * (r200 / r200_row - 1))], chk[, sum(folded200)]))
w16 <- h[y == 2016L, .(st, w = ret)]; tw <- merge(TR, w16, by = "st")
cat(sprintf("Treatments (pp): s19 dR mean %.3f, SD %.3f (weighted mean %.3f); county dR mean %.3f, SD %.3f (weighted mean %.3f); correlation %.3f (weighted %.3f)\n",
            tw[, mean(dR_s19)], tw[, sd(dR_s19)], tw[, weighted.mean(dR_s19, w)], tw[, mean(dR_county)], tw[, sd(dR_county)], tw[, weighted.mean(dR_county, w)],
            tw[, cor(dR_s19, dR_county)], tw[, cov.wt(cbind(dR_s19, dR_county), wt = w, cor = TRUE)$cor[1, 2]]))
print(tw[, .(st, dR_s19 = round(dR_s19, 3), dR_county = round(dR_county, 3), diff = round(dR_county - dR_s19, 3))][order(-abs(diff))][1:10])
cat("\nPooled coefficient on dR x (year >= 2018), per pp; columns = outcome source / treatment\n")
PL[, col := paste0(src, " / ", tr)]
print(dcast(PL[, .(outcome = OC[oc], sm, weight = fifelse(wn == "w", "2016 returns", "unweighted"), col, v = f(b, se))], outcome + sm + weight ~ col, value.var = "v")[, c("outcome", "sm", "weight", "HT2 / s19", "county / s19", "HT2 / county", "county / county"), with = FALSE])
cat("\nEvent study, (a) log returns, weighted by 2016 returns, per pp of dR, ref 2017\n")
ES[, col := paste0(src, " / ", tr)]
print(dcast(ES[oc == "l_all" & wn == "w" & y != REF, .(sm, col, y, v = sprintf("%+.4f (%.4f)", b, se))], sm + col ~ y, value.var = "v"))
sink()

# figure: (a) log returns, weighted, benchmark (HT2 / s19) vs ours (county / county), both samples
LB <- c(`HT2 / s19` = "State data (Historic Table 2), script-19 rate", `county / county` = "County data summed by state, county rate")
g <- ES[oc == "l_all" & wn == "w" & col %in% names(LB)][, `:=`(lab = factor(LB[col], LB), sm = factor(sm, names(SM), c("50 states", "48 states (without Florida and Texas)")))]
pd <- position_dodge(width = 0.35)
p <- ggplot(g, aes(y, b, colour = lab)) + geom_hline(yintercept = 0, colour = "grey50", linewidth = 0.3) +
  geom_vline(xintercept = 2017.5, linetype = "22", colour = "grey45", linewidth = 0.3) +
  geom_errorbar(aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se), width = 0, linewidth = 0.4, position = pd) +
  geom_line(linewidth = 0.6, position = pd) + geom_point(size = 1.2, position = pd) +
  facet_wrap(~sm, nrow = 1) + scale_x_continuous(breaks = c(2012, 2015, 2017, 2019)) +
  scale_colour_manual(values = c("grey35", unname(COL_SIDE["high"])), name = NULL) + guides(colour = guide_legend(nrow = 2)) +
  labs(x = NULL, y = "Log returns per pp of rate change") + theme_ptax(11) +
  theme(legend.position = "bottom", legend.text = element_text(size = 9), panel.grid.minor = element_blank(), panel.grid.major.x = element_blank())
ggsave(file.path(FIG, "49_state_aggregate_returns_es.pdf"), p, width = 5.8, height = 3.2, bg = "white", device = qpdf)
ggsave(file.path(FIG, "49_state_aggregate_returns_es.png"), p, width = 5.8, height = 3.2, dpi = 300, bg = "white")
