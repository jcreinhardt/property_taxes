# Post-itemisation state income tax rates by state x AGI bin, 2017 and 2018, as treatments (2026-11-09).
# For state s, SOI AGI bin b (<$1, 1-10k, 10-25k, 25-50k, 50-75k, 75-100k, 100-200k, 200-500k, 500k-1m, 1m+) and TY y:
#   ATR_sby   = the state's income tax schedule of year y applied to its residents in bin b: TAXSIM state tax of the ACS
#               heads of state s, survey year y, nominal AGI in bin b (build 02 taxsim_sit), sum(tax) / sum(AGI), hhwt;
#               bins with < 30 heads use the state x bin rate pooled over the 2016-18 surveys, and if still < 30 the
#               state's pooled 200k+ rate (top bins of small states);
#   offset_sby = federal value of the state income tax deducted in that bin / bin AGI = MTR_by x A18425_sby / A00100_sby,
#               SOI Historic Table 2 state x AGI-stub files (2018: A18425 scaled by A18460 / total SALT claimed, the $10k cap
#               allocated pro rata); MTR_by from the year's brackets (2017: 10/10/15/15/15/25/25/33/35/39.6%; 2018:
#               10/10/12/12/12/22/24/32/35/37%); the literal "deduction as % of income" (no MTR) is kept as offset_lit;
#   tau_sby   = ATR_sby - offset_sby, the post-itemisation rate in the bin;
#   tau_sy    = sum_b AGI_sby tau_sby / sum_b AGI_sby (bins 2-10; bin 1 has negative AGI).
# Treatments: LEVEL = tau_{s,2017}; DIFF = tau_{s,2018} - tau_{s,2017} (= change in ATR + change in offset). A simulated
# instrument (2018 rules on 2017 itemisers) is not possible without hypothetical itemisation status.
# Regressions (10): out- and net out-migration per 1,000 origin returns, base 2017, their controls, origin + year FE, White
# SE, SOI and ACS: (a) origin in the top third (17 states) of the treatment x year; (b) (T_o - T_d) x year. Scatters of the
# 2,450 ordered pairs with the NY CA FL TX pairs highlighted.
# Inputs: data/SOI/state_returns/17in54cmcsv.csv, 18in55cmagi.csv; data/built/acs_itemizer/heads.parquet (02);
#   data/built/exposure/soi_state_salt_panel.csv; data/built/soi/dg_dyad_panel_{soi,acs}.csv (06).
# Outputs: output/designs/acs_itemizer/12_rates_bins.csv, 12_rates_states.csv, 12_post_itemisation.{txt,csv},
#   figures/12_rates_states.png, 12_es_topthird_{level,diff}.png, 12_es_cont_{level,diff}.png, 12_scatter_{level,diff}.png
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2); library(ggrepel)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures"); BUILT <- file.path(DATA, "built/acs_itemizer")
B4 <- c(36, 6, 12, 48); XV <- c("pc_income", "pop", "hpi", "dhpi", "unemp", "gdp_growth"); X <- paste(c(paste0(XV, "_o"), paste0(XV, "_d")), collapse = " + ")
MTR <- list(`2017` = c(.10, .10, .15, .15, .15, .25, .25, .33, .35, .396), `2018` = c(.10, .10, .12, .12, .12, .22, .24, .32, .35, .37))
BINS <- c(-Inf, 1, 10e3, 25e3, 50e3, 75e3, 100e3, 200e3, 500e3, 1e6, Inf)
fips_ab <- unique(as.data.table(tigris::fips_codes)[, .(fips = as.integer(state_code), st = state)])[fips <= 56 & fips != 11]

# ---- 1. SOI deductions and AGI by state x bin --------------------------------------------------------------------------------
rd <- function(f, y) { x <- fread(file.path(DATA, "SOI/state_returns", f), colClasses = "character"); setnames(x, toupper(names(x)))
  num <- \(v) as.numeric(gsub(",", "", v)); keep <- intersect(c("A00100", "N1", "A18425", "A18450", "A18500", "A18800", "A18460"), names(x))
  x <- x[, c(list(st = STATE, b = as.integer(AGI_STUB)), lapply(.SD, num)), .SDcols = keep][b >= 1 & st %in% fips_ab$st]
  if (!"A18460" %in% names(x)) x[, A18460 := NA_real_]
  x[, `:=`(year = y, claimed = A18425 + fcoalesce(A18450, 0) + fcoalesce(A18500, 0) + fcoalesce(A18800, 0))]
  x[, sit_ded := if (y >= 2018) A18425 * pmin(1, fcoalesce(A18460, 0) / pmax(claimed, 1)) else A18425]
  x[, .(st, b, year, returns = N1, agi = A00100, sit_ded, mtr = MTR[[as.character(y)]][b])] }
soi <- rbind(rd("17in54cmcsv.csv", 2017L), rd("18in55cmagi.csv", 2018L)); soi <- merge(soi, fips_ab, by = "st")
soi[, `:=`(offset = 100 * mtr * sit_ded / agi, offset_lit = 100 * sit_ded / agi)]                   # % of bin AGI

# ---- 2. schedule-based ATR by state x bin: TAXSIM state tax of the ACS heads -----------------------------------------------------
h <- dq(sprintf("SELECT year, statefip AS fips, hhwt, agi, sit FROM read_parquet('%s') WHERE year BETWEEN 2016 AND 2018 AND statefip <= 56 AND statefip <> 11 AND agi > 0", file.path(BUILT, "heads.parquet")))
h[, b := findInterval(agi, BINS)]
atr_y <- h[year >= 2017, .(atr = 100 * sum(hhwt * sit) / sum(hhwt * agi), n_acs = .N), by = .(fips, b, year)]
atr_p <- h[, .(atr_pool = 100 * sum(hhwt * sit) / sum(hhwt * agi), n_pool = .N), by = .(fips, b)]
atr_top <- h[b >= 8, .(atr_top = 100 * sum(hhwt * sit) / sum(hhwt * agi)), by = fips]                                  # 200k+ pooled, for bins with no ACS heads
bins <- merge(merge(merge(soi, atr_y, by = c("fips", "b", "year"), all.x = TRUE), atr_p, by = c("fips", "b"), all.x = TRUE), atr_top, by = "fips", all.x = TRUE)
bins[, atr_used := fifelse(!is.na(n_acs) & n_acs >= 30, atr, fifelse(!is.na(n_pool) & n_pool >= 30, atr_pool, atr_top))][, tau := atr_used - offset][, tau_lit := atr_used - offset_lit]
fwrite(bins, file.path(OUT, "12_rates_bins.csv"))
W <- bins[b >= 2, .(atr = weighted.mean(atr_used, agi), offset = weighted.mean(offset, agi), offset_lit = weighted.mean(offset_lit, agi), tau = weighted.mean(tau, agi), tau_lit = weighted.mean(tau_lit, agi), returns = sum(returns), thin_bins = sum(is.na(n_acs) | n_acs < 30)), by = .(fips, st, year)]
W <- dcast(W, fips + st ~ year, value.var = c("atr", "offset", "offset_lit", "tau", "tau_lit", "returns", "thin_bins"))
W[, `:=`(LEVEL = tau_2017, DIFF = tau_2018 - tau_2017, d_atr = atr_2018 - atr_2017, d_offset = -(offset_2018 - offset_2017), DIFF_lit = tau_lit_2018 - tau_lit_2017)]
W[, `:=`(top_level = as.integer(LEVEL >= sort(LEVEL, decreasing = TRUE)[17]), top_diff = as.integer(DIFF >= sort(DIFF, decreasing = TRUE)[17]))]
fwrite(W[order(-LEVEL)], file.path(OUT, "12_rates_states.csv"))
sink(file.path(OUT, "12_post_itemisation.txt"))
cat("Post-itemisation state income tax rate (% of AGI), AGI-weighted over SOI bins 2-10: tau = schedule ATR (TAXSIM on ACS heads by bin) - MTR x deducted state income tax / AGI (SOI by bin).\n")
print(W[order(-LEVEL), .(st, returns_k = round(returns_2017 / 1e3), atr_2017 = round(atr_2017, 2), offset_2017 = round(offset_2017, 2), LEVEL = round(LEVEL, 2), tau_2018 = round(tau_2018, 2), DIFF = round(DIFF, 2), d_atr = round(d_atr, 2), d_offset = round(d_offset, 2), DIFF_lit = round(DIFF_lit, 2), thin = thin_bins_2017 + thin_bins_2018, top_level, top_diff)])
cat(sprintf("Top third by LEVEL: %s (cutoff %.2f)\nTop third by DIFF: %s (cutoff %.2f)\n", paste(W[top_level == 1][order(-LEVEL), st], collapse = " "), W[top_level == 1, min(LEVEL)], paste(W[top_diff == 1][order(-DIFF), st], collapse = " "), W[top_diff == 1, min(DIFF)]))
cat(sprintf("Returns-weighted: LEVEL %.2f, DIFF %.2f (d_atr %.2f, d_offset %.2f); SD across states LEVEL %.2f, DIFF %.2f, d_atr %.2f, d_offset %.2f; corr(LEVEL, DIFF) %.2f, corr(d_atr, d_offset) %.2f\n",
            weighted.mean(W$LEVEL, W$returns_2017), weighted.mean(W$DIFF, W$returns_2017), weighted.mean(W$d_atr, W$returns_2017), weighted.mean(W$d_offset, W$returns_2017), sd(W$LEVEL), sd(W$DIFF), sd(W$d_atr), sd(W$d_offset), cor(W$LEVEL, W$DIFF), cor(W$d_atr, W$d_offset)))
cat("NY bins 2017 (atr, offset, tau by bin):\n"); print(bins[st == "NY" & year == 2017, .(b, agi_bn = round(agi / 1e6, 1), n_acs, atr = round(atr_used, 2), offset = round(offset, 2), tau = round(tau, 2))])

# ---- 3. dyad regressions ---------------------------------------------------------------------------------------------------
sp <- fread(file.path(DATA, "built/exposure/soi_state_salt_panel.csv"))
P <- list(`SOI returns` = fread(file.path(DATA, "built/soi/dg_dyad_panel_soi.csv"))[t <= 2019], `ACS household heads` = fread(file.path(DATA, "built/soi/dg_dyad_panel_acs.csv")))
for (nm in names(P)) { d <- merge(P[[nm]], sp[, .(o = fips, t = ty, N_o = n1)], by = c("o", "t"))
  d <- merge(d, W[, .(o = fips, L_o = LEVEL, D_o = DIFF, top_level_o = top_level, top_diff_o = top_diff)], by = "o"); d <- merge(d, W[, .(d = fips, L_d = LEVEL, D_d = DIFF)], by = "d")
  d[, `:=`(emig_r = 1e3 * n1 / N_o, net_r = 1e3 * (n1 - n1_rev) / N_o, level = L_o - L_d, diff = D_o - D_d, big4 = o %in% B4 | d %in% B4)]; P[[nm]] <- d }
es <- function(y, x, d) { m <- feols(as.formula(sprintf("%s ~ %s + i(t, %s, ref = 2017) + nst + %s | o + t", y, x, x, X)), d, vcov = "hetero")
  as.data.table(coeftable(m), keep.rownames = "term")[grepl("^t::", term), .(year = as.integer(sub("t::(\\d+):.*", "\\1", term)), b = Estimate, se = `Std. Error`)][, n := nobs(m)] }
YS <- c(emig_r = "Out-migration per 1,000 origin returns", net_r = "Net out-migration per 1,000 origin returns")
XS <- c(top_level_o = "origin in top third by LEVEL (2017 post-itemisation rate)", top_diff_o = "origin in top third by DIFF (2018 - 2017)", level = "(LEVEL_o - LEVEL_d) x year, per pp", diff = "(DIFF_o - DIFF_d) x year, per pp")
R <- rbindlist(lapply(names(P), \(src) rbindlist(lapply(names(YS), \(y) rbindlist(lapply(names(XS), \(x) es(y, x, P[[src]])[, `:=`(source = src, outcome = YS[y], regressor = x)]))))))
R[, `:=`(source = factor(source, names(P)), outcome = factor(outcome, YS))]
fwrite(R, file.path(OUT, "12_post_itemisation.csv"))
cat("\n== Event studies, base 2017, their controls, origin + year FE, White SE; rates per 1,000 origin returns ==\n")
for (x in names(XS)) { cat(sprintf("  [%s]\n", XS[x]))
  for (src in names(P)) for (y in names(YS)) { r <- R[regressor == x & source == src & outcome == YS[y]][order(year)]
    cat(sprintf("    %-19s %-42s n=%5d | %s\n", src, YS[y], r$n[1], paste(sprintf("%d %+.3f (%.3f)", r$year, r$b, r$se), collapse = "; "))) } }
S <- P[["SOI returns"]][, .(dy = mean(emig_r[t >= 2018]) - mean(emig_r[t %in% 2015:2017]), dy_n = mean(net_r[t >= 2018]) - mean(net_r[t %in% 2015:2017]), level = level[1], diff = diff[1], big4 = big4[1], both4 = o[1] %in% B4 & d[1] %in% B4), by = .(o, d)]
S <- merge(S, fips_ab[, .(o = fips, st_o = st)], by = "o"); S <- merge(S, fips_ab[, .(d = fips, st_d = st)], by = "d")
S[, `:=`(grp = factor(fifelse(both4, "pair among NY CA FL TX", fifelse(big4, "pair touching one of them", "other pairs")), c("other pairs", "pair touching one of them", "pair among NY CA FL TX")), lab = fifelse(both4, paste(st_o, st_d, sep = "→"), NA_character_))]
slope <- function(dd, yv, xv) { m <- summary(lm(dd[[yv]] ~ dd[[xv]])); sprintf("%+.3f (%.3f)", coef(m)[2, 1], coef(m)[2, 2]) }
cat("\n== Scatter slopes: change in rate (mean 2018-19 minus mean 2015-17, per 1,000 origin returns) per pp of T_o - T_d, OLS, unweighted ==\n")
for (k in c("level", "diff")) for (s in c("all pairs", "pairs not touching NY CA FL TX")) { dd <- if (s == "all pairs") S else S[big4 == FALSE]
  cat(sprintf("  %-6s %-32s out %s | net %s\n", k, s, slope(dd, "dy", k), slope(dd, "dy_n", k))) }
sink(); cat(readLines(file.path(OUT, "12_post_itemisation.txt")), sep = "\n")

# ---- figures -------------------------------------------------------------------------------------------------------------------
WL <- melt(W, id.vars = c("st", "LEVEL", "DIFF"), measure.vars = c("d_atr", "d_offset"), variable.name = "part", value.name = "v")[, part := factor(part, c("d_atr", "d_offset"), c("schedule ATR change", "lost deduction value"))]
p1 <- ggplot(W, aes(reorder(st, LEVEL), LEVEL)) + geom_col(fill = unname(COL_SIDE["low"])) + geom_point(aes(y = atr_2017), size = .9) + coord_flip() + labs(x = NULL, y = "% of AGI", title = "2017 post-itemisation rate (bar) and schedule ATR (dot)") + theme_ptax(9)
p2 <- ggplot(WL, aes(reorder(st, DIFF), v, fill = part)) + geom_col() + geom_point(data = W, aes(reorder(st, DIFF), DIFF), inherit.aes = FALSE, size = .9) + coord_flip() + scale_fill_manual(values = c("grey70", unname(COL_SIDE["high"])), name = NULL) + labs(x = NULL, y = "pp of AGI", title = "Change 2018 − 2017 (dot = total)") + theme_ptax(9)
ggsave(file.path(FIG, "12_rates_states.png"), patchwork::wrap_plots(p1, p2, ncol = 2), width = 11, height = 8.5, dpi = 150)
pE <- function(x, ttl, yl, fn) { p <- ggplot(R[regressor == x], aes(year, b, colour = source)) + geom_hline(yintercept = 0) + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey40") +
  geom_pointrange(aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se), position = position_dodge(width = .5), size = .3) + facet_wrap(~outcome, ncol = 1, scales = "free_y") +
  scale_colour_manual(values = unname(COL_SIDE), name = NULL) + scale_x_continuous(breaks = 2011:2020) + labs(x = "their year (SOI file t/t+1; ACS survey year t+1)", y = yl, title = ttl, subtitle = "base 2017, their controls, origin + year FE, White 95% CI; ACS has no 2019") + theme_ptax()
  ggsave(file.path(FIG, fn), p, width = 8, height = 7, dpi = 150) }
pE("top_level_o", "Origins in the top third of the 2017 post-itemisation state income tax rate vs the other 33", "top-third origin x year, per 1,000 origin returns", "12_es_topthird_level.png")
pE("top_diff_o", "Origins in the top third of the 2018 − 2017 change in the post-itemisation rate vs the other 33", "top-third origin x year, per 1,000 origin returns", "12_es_topthird_diff.png")
pE("level", "Continuous: (LEVEL_o − LEVEL_d) x year, 2017 post-itemisation rate", "per pp of the origin − destination rate difference, per 1,000 origin returns", "12_es_cont_level.png")
pE("diff", "Continuous: (DIFF_o − DIFF_d) x year, 2018 − 2017 change", "per pp of the origin − destination change difference, per 1,000 origin returns", "12_es_cont_diff.png")
pP <- function(xv, ttl, fn) { SS <- melt(S, id.vars = c("o", "d", xv, "grp", "lab"), measure.vars = c("dy", "dy_n"), variable.name = "outcome", value.name = "dy")[, outcome := factor(outcome, c("dy", "dy_n"), c("out-migration rate: mean 2018–19 − mean 2015–17", "net out-migration rate: mean 2018–19 − mean 2015–17"))]
  p <- ggplot(SS[order(grp)], aes(.data[[xv]], dy, colour = grp)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 0, colour = "grey60") + geom_point(alpha = .6, size = 1.2) +
    geom_smooth(data = SS[grp == "other pairs"], method = "lm", se = FALSE, colour = "grey30", linewidth = .6, formula = y ~ x) + geom_text_repel(aes(label = lab), size = 2.6, show.legend = FALSE, max.overlaps = 20, na.rm = TRUE) +
    facet_wrap(~outcome, ncol = 1) + coord_cartesian(ylim = c(-1, 1)) + scale_colour_manual(values = c("grey65", unname(COL_SIDE["low"]), unname(COL_SIDE["high"])), name = NULL) +
    labs(x = sprintf("%s, origin − destination (pp of AGI)", ttl), y = "change in migration rate per 1,000 origin returns", title = sprintf("2,450 ordered state pairs: %s and the change in migration rates", ttl), subtitle = "SOI returns; line = OLS on the pairs not touching NY CA FL TX; y axis cut at ±1") + theme_ptax()
  ggsave(file.path(FIG, fn), p, width = 9, height = 9, dpi = 150) }
pP("level", "2017 post-itemisation state income tax rate", "12_scatter_level.png"); pP("diff", "2018 − 2017 change in the post-itemisation rate", "12_scatter_diff.png")
