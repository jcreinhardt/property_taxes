# Variation in the post-itemisation state income tax rate differential across state pairs (user, 2026-11-17).
# Rate: tau_sy of 12_post_itemisation_rates.R (schedule ATR = TAXSIM state tax of the ACS heads by SOI AGI bin / bin AGI, minus
# MTR x deducted state income tax / bin AGI from the SOI state x AGI-stub file, AGI-weighted over bins 2-10), computed here for
# every TY 2012-2021 with 12's recipe: the year's SOI file and ACS heads; MTR by bin as 12's 2017 vector for 2013-17 (2012: top
# bin 35%), as 12's 2018 vector for 2019-21; thin bins (< 30 heads) use the state x bin rate pooled over surveys y-1..y+1
# (2016-18 for 2017 and 2018, as in 12), then the state's 200k+ rate pooled over the same surveys.
# Check: 2017 and 2018 reproduce 12_rates_states.csv (output/designs/acs_itemizer/, copied from the 12 branch).
# Dyads: the 2,450 ordered pairs of the 50 states (no DC, as 12), differential tau_o - tau_d in pp of AGI.
#  (1) histogram of dtau = DIFF_o - DIFF_d, DIFF = tau_2018 - tau_2017 of 12_rates_states.csv (the regressor of 34, 40, 41).
#  (1b) histogram of the change in the absolute gap, |tau_o18 - tau_d18| - |tau_o17 - tau_d17|, over the 1,225 unordered pairs
#      (< 0: the gap narrowed) (user, 2026-11-17).
#  (2) tau_ot - tau_dt by year for the high side only (user, 2026-11-17): of each pair, the ordered pair with a positive gap
#      in 2017 (origin = the state with the higher 2017 rate); a thin grey line per pair, NY->FL and CA->TX highlighted, and
#      the mean over these 1,225 pairs weighted by the SOI returns that moved origin -> destination (high -> low; user: SOI
#      flows, to 2021). SOI file (Y-1)Y (address change between the TY Y-1 and TY Y returns, moves during ~Y; dg_dyad_panel_soi
#      t = Y - 1, Diop & Green label files by the first year) weights tax year Y, as the project labels files by the second
#      year (file 1718 = 2018); suppressed cells (n1 = -1) count as 0.
# Outputs: output/designs/acs_itemizer/42_rates_states_years.csv, 42_dyad_differentials.csv, 42_rate_differentials.txt,
#   figures/42_dtau_histogram.{png,pdf}, 42_dabsgap_histogram.{png,pdf}, 42_differentials_over_time.{png,pdf}.
suppressPackageStartupMessages({library(data.table); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures"); BUILT <- file.path(DATA, "built/acs_itemizer")
YRS <- 2012:2021; BINS <- c(-Inf, 1, 10e3, 25e3, 50e3, 75e3, 100e3, 200e3, 500e3, 1e6, Inf)
M17 <- c(.10, .10, .15, .15, .15, .25, .25, .33, .35, .396); M18 <- c(.10, .10, .12, .12, .12, .22, .24, .32, .35, .37)
mtr <- function(y) if (y >= 2018) M18 else if (y == 2012) replace(M17, 10, .35) else M17
pool <- function(y) if (y %in% 2017:2018) 2016:2018 else max(min(YRS), y - 1):min(max(YRS), y + 1)
SF <- c(`2012` = "12in54cmcsv.csv", `2013` = "13in54cmcsv.xlsx", `2014` = "14in54cmcsv.csv", `2015` = "15in54cmcsv.csv", `2016` = "16in54cmcsv.csv",
        `2017` = "17in54cmcsv.csv", `2018` = "18in55cmagi.csv", `2019` = "19in55cmcsv.csv", `2020` = "20in55cmcsv.csv", `2021` = "21in55cmcsv.csv")
qpdf <- function(filename, ...) grDevices::quartz(type = "pdf", file = filename, ...)   # Unicode arrows and minus signs (no cairo here)
HL <- c(`NY→FL` = "#b2182b", `CA→TX` = "#2166ac")
fips_ab <- unique(as.data.table(tigris::fips_codes)[, .(fips = as.integer(state_code), st = state)])[fips <= 56 & fips != 11]

# ---- 1. SOI deductions and AGI by state x bin x year (12's reader) ---------------------------------------------------------------
rd <- function(y) { f <- file.path(DATA, "SOI/state_returns", SF[as.character(y)])
  x <- if (grepl("xlsx$", f)) as.data.table(readxl::read_excel(f, col_types = "text")) else fread(f, colClasses = "character"); setnames(x, toupper(names(x)))
  num <- \(v) as.numeric(gsub(",", "", v)); keep <- intersect(c("A00100", "N1", "A18425", "A18450", "A18500", "A18800", "A18460"), names(x))
  x <- x[, c(list(st = STATE, b = as.integer(AGI_STUB)), lapply(.SD, num)), .SDcols = keep][b >= 1 & st %in% fips_ab$st]
  for (v in c("A18450", "A18500", "A18800", "A18460")) if (!v %in% names(x)) x[, (v) := NA_real_]
  x[, `:=`(year = y, claimed = A18425 + fcoalesce(A18450, 0) + fcoalesce(A18500, 0) + fcoalesce(A18800, 0))]
  x[, sit_ded := if (y >= 2018) A18425 * pmin(1, fcoalesce(A18460, 0) / pmax(claimed, 1)) else A18425]
  x[, .(st, b, year, returns = N1, agi = A00100, sit_ded, mtr = mtr(y)[b])] }
soi <- merge(rbindlist(lapply(YRS, rd)), fips_ab, by = "st")[, offset := 100 * mtr * sit_ded / agi]

# ---- 2. schedule ATR by state x bin x year: TAXSIM state tax of the ACS heads (12's rule for thin bins) ---------------------------
h <- dq(sprintf("SELECT year, statefip AS fips, hhwt, agi, sit FROM read_parquet('%s') WHERE year BETWEEN %d AND %d AND statefip <= 56 AND statefip <> 11 AND agi > 0",
                file.path(BUILT, "heads.parquet"), min(YRS), max(YRS)))
h[, `:=`(year = as.integer(year), b = findInterval(agi, BINS))]
atr_y <- h[, .(atr = 100 * sum(hhwt * sit) / sum(hhwt * agi), n_acs = .N), by = .(fips, b, year)]
atr_p <- rbindlist(lapply(YRS, \(y) h[year %in% pool(y), .(atr_pool = 100 * sum(hhwt * sit) / sum(hhwt * agi), n_pool = .N), by = .(fips, b)][, year := y]))
atr_t <- rbindlist(lapply(YRS, \(y) h[year %in% pool(y) & b >= 8, .(atr_top = 100 * sum(hhwt * sit) / sum(hhwt * agi)), by = fips][, year := y]))
bins <- merge(merge(merge(soi, atr_y, by = c("fips", "b", "year"), all.x = TRUE), atr_p, by = c("fips", "b", "year"), all.x = TRUE), atr_t, by = c("fips", "year"), all.x = TRUE)
bins[, atr_used := fifelse(!is.na(n_acs) & n_acs >= 30, atr, fifelse(!is.na(n_pool) & n_pool >= 30, atr_pool, atr_top))][, tau := atr_used - offset]
W <- bins[b >= 2, .(atr = weighted.mean(atr_used, agi), offset = weighted.mean(offset, agi), tau = weighted.mean(tau, agi), returns = sum(returns),
                    thin_bins = sum(is.na(n_acs) | n_acs < 30)), by = .(fips, st, year)][order(st, year)]
fwrite(W, file.path(OUT, "42_rates_states_years.csv"))
R12 <- fread(file.path(OUT, "12_rates_states.csv"))[, .(fips, DIFF, tau_2017, tau_2018)]
ck <- merge(dcast(W[year %in% 2017:2018], fips ~ year, value.var = "tau"), R12, by = "fips")

# ---- 3. dyads ------------------------------------------------------------------------------------------------------------------
D <- CJ(o = W[, unique(fips)], d = W[, unique(fips)], year = YRS)[o != d]
D <- merge(D, W[, .(o = fips, year, st_o = st, tau_o = tau)], by = c("o", "year")); D <- merge(D, W[, .(d = fips, year, st_d = st, tau_d = tau)], by = c("d", "year"))
fl <- fread(file.path(DATA, "built/soi/dg_dyad_panel_soi.csv"))[, .(o, d, year = t + 1L, n1 = pmax(n1, 0))]                  # file (Y-1)Y -> tax year Y
D <- merge(D, fl, by = c("o", "d", "year"), all.x = TRUE)[, `:=`(diff = tau_o - tau_d, pair = paste(st_o, st_d, sep = "→"))]
D[, hi := diff[year == 2017] > 0, by = .(o, d)]                                                                            # no ties in 2017
fwrite(D[order(o, d, year), .(o, d, st_o, st_d, year, tau_o, tau_d, diff, hi, n1_soi = n1)], file.path(OUT, "42_dyad_differentials.csv"))
DHI <- D[hi == TRUE]; stopifnot(DHI[, uniqueN(pair)] == 1225, !anyNA(DHI$n1))
WM <- DHI[, .(diff = weighted.mean(diff, n1), flows = sum(n1), pairs = .N, unweighted = mean(diff)), by = year][order(year)]
H <- CJ(o = R12$fips, d = R12$fips)[o != d]; H <- merge(merge(H, R12[, .(o = fips, D_o = DIFF)], by = "o"), R12[, .(d = fips, D_d = DIFF)], by = "d")
H <- merge(merge(H, fips_ab[, .(o = fips, st_o = st)], by = "o"), fips_ab[, .(d = fips, st_d = st)], by = "d")[, `:=`(dtau = D_o - D_d, pair = paste(st_o, st_d, sep = "→"))]
A <- merge(merge(CJ(o = R12$fips, d = R12$fips)[o < d], R12[, .(o = fips, a17 = tau_2017, a18 = tau_2018)], by = "o"), R12[, .(d = fips, b17 = tau_2017, b18 = tau_2018)], by = "d")
A <- merge(merge(A, fips_ab[, .(o = fips, st_o = st)], by = "o"), fips_ab[, .(d = fips, st_d = st)], by = "d")
A[, `:=`(gap17 = abs(a17 - b17), gap18 = abs(a18 - b18), cross = sign(a17 - b17) != sign(a18 - b18),
         pair = fifelse(a17 > b17, paste(st_o, st_d, sep = "–"), paste(st_d, st_o, sep = "–")))][, dabs := gap18 - gap17]   # pair: higher 2017 rate first

sink(file.path(OUT, "42_rate_differentials.txt"))
cat(sprintf("Check vs 12_rates_states.csv: max |tau_2017 - 12| = %.2g, max |tau_2018 - 12| = %.2g (%d states)\n", ck[, max(abs(`2017` - tau_2017))], ck[, max(abs(`2018` - tau_2018))], nrow(ck)))
cat("\nPost-itemisation rate (pp of AGI) by year: returns-weighted mean and SD across the 50 states\n")
print(W[, .(mean = round(weighted.mean(tau, returns), 2), sd = round(sd(tau), 2), min = round(min(tau), 2), max = round(max(tau), 2), thin_bins = sum(thin_bins)), by = year])
cat("\n(1) dtau = DIFF_o - DIFF_d over the 2,450 ordered pairs (pp)\n"); print(round(quantile(H$dtau, c(0, .01, .05, .1, .25, .5, .75, .9, .95, .99, 1)), 3))
cat(sprintf("SD %.3f; share |dtau| > 0.5 pp: %.3f; NY→FL %+.3f, CA→TX %+.3f\n", sd(H$dtau), mean(abs(H$dtau) > .5), H[pair == "NY→FL", dtau], H[pair == "CA→TX", dtau]))
cat(sprintf("\n(1b) change in the absolute gap over the %d unordered pairs (pp)\n", nrow(A))); print(round(quantile(A$dabs, c(0, .01, .05, .1, .25, .5, .75, .9, .95, .99, 1)), 3))
cat(sprintf("narrowed (< 0): %d (%.1f%%); narrowed by > 0.25 pp: %d; widened: %d; order flipped (sign of the gap changed): %d; mean gap 2017 %.2f -> 2018 %.2f\n",
            A[, sum(dabs < 0)], 100 * A[, mean(dabs < 0)], A[, sum(dabs < -.25)], A[, sum(dabs > 0)], A[, sum(cross)], A[, mean(gap17)], A[, mean(gap18)]))
cat("Narrowing pairs by the state with the higher 2017 rate (count):\n"); print(A[dabs < 0, .N, by = .(high_2017 = sub("–.*", "", pair))][order(-N)][1:12])
cat("20 largest narrowings (pair: higher 2017 rate first):\n"); print(A[order(dabs)][1:20, .(pair, gap17 = round(gap17, 2), gap18 = round(gap18, 2), dabs = round(dabs, 2), cross)])
cat("\n(2) high side (1,225 ordered pairs, positive 2017 gap): mean weighted by SOI returns moving high -> low, SD over pairs, highlighted pairs\n")
print(merge(DHI[, .(sd_pairs = round(sd(diff), 2), NY_FL = round(diff[pair == "NY→FL"], 2), CA_TX = round(diff[pair == "CA→TX"], 2)), by = year], WM[, .(year, wmean = round(diff, 3), flows, pairs, unweighted = round(unweighted, 3))], by = "year", all.x = TRUE))
sink(); cat(readLines(file.path(OUT, "42_rate_differentials.txt")), sep = "\n")

# ---- figures -------------------------------------------------------------------------------------------------------------------
hl <- H[pair %in% names(HL)]
g1 <- ggplot(H, aes(dtau)) + geom_histogram(binwidth = 0.05, boundary = 0, fill = "grey65", colour = "white", linewidth = 0.2) +
  geom_vline(xintercept = 0, colour = "grey30", linewidth = 0.4) + geom_vline(xintercept = hl[, mean(dtau)], colour = "grey15", linewidth = 0.6) +   # NY->FL and CA->TX coincide (+1.835, +1.837)
  annotate("label", x = hl[, mean(dtau)], y = Inf, label = paste(hl[, sprintf("%s %+.2f", pair, dtau)], collapse = "\n"), vjust = 1.2, hjust = 1.05, size = 2.9, colour = "grey15", linewidth = 0, fill = "white") +
  scale_y_continuous(expand = expansion(mult = c(0, 0.08))) +
  labs(x = "Change 2018 − 2017 in the post-itemisation state income tax rate, origin − destination (pp of AGI)", y = "Ordered state pairs",
       caption = "2,450 ordered pairs of the 50 states; bins of 0.05 pp. Rate: TAXSIM state income tax of ACS household heads by SOI AGI bin\nminus the federal value of the state income tax deduction (SOI), AGI-weighted over bins.") +
  theme_ptax(10) + theme(plot.caption = element_text(hjust = 0, size = 7.5, colour = "grey30"), plot.caption.position = "plot", axis.title.x = element_text(size = 9))
ggsave(file.path(FIG, "42_dtau_histogram.png"), g1, width = 7.5, height = 4.5, dpi = 300, bg = "white"); ggsave(file.path(FIG, "42_dtau_histogram.pdf"), g1, width = 7.5, height = 4.5, bg = "white", device = qpdf)
ha <- A[pair %in% c("NY–FL", "CA–TX")]; nn <- A[, sum(dabs < 0)]
A[, side := factor(fifelse(dabs < 0, "narrowed", "widened"), c("narrowed", "widened"))]
g1b <- ggplot(A, aes(dabs, fill = side)) + geom_histogram(binwidth = 0.05, boundary = 0, colour = "white", linewidth = 0.2) +
  geom_vline(xintercept = 0, colour = "grey30", linewidth = 0.4) + geom_vline(xintercept = ha[, mean(dabs)], colour = "grey15", linewidth = 0.6) +
  annotate("label", x = ha[, mean(dabs)], y = Inf, label = paste(ha[, sprintf("%s %+.2f", pair, dabs)], collapse = "\n"), vjust = 1.2, hjust = 1.05, size = 2.9, colour = "grey15", linewidth = 0, fill = "white") +
  annotate("text", x = -0.05, y = Inf, label = sprintf("Narrowed: %d of %s pairs (%.0f%%)", nn, format(nrow(A), big.mark = ","), 100 * nn / nrow(A)), vjust = 2, hjust = 1, size = 3, colour = "grey15") +
  scale_fill_manual(values = c(narrowed = "grey30", widened = "grey70"), guide = "none") + scale_y_continuous(expand = expansion(mult = c(0, 0.08))) +
  labs(x = "Change 2018 − 2017 in the absolute gap in the post-itemisation state income tax rate (pp of AGI)", y = "State pairs",
       caption = "1,225 unordered pairs of the 50 states; |τ(o, 2018) − τ(d, 2018)| − |τ(o, 2017) − τ(d, 2017)|, bins of 0.05 pp; dark: the gap narrowed. Rate: TAXSIM state income\ntax of ACS household heads by SOI AGI bin minus the federal value of the state income tax deduction (SOI), AGI-weighted over bins.") +
  theme_ptax(10) + theme(plot.caption = element_text(hjust = 0, size = 7.5, colour = "grey30"), plot.caption.position = "plot", axis.title.x = element_text(size = 9))
ggsave(file.path(FIG, "42_dabsgap_histogram.png"), g1b, width = 7.5, height = 4.5, dpi = 300, bg = "white"); ggsave(file.path(FIG, "42_dabsgap_histogram.pdf"), g1b, width = 7.5, height = 4.5, bg = "white", device = qpdf)
DH <- DHI[pair %in% names(HL)]
lab <- rbind(DH[year == max(year), .(year, diff, txt = pair)], WM[year == max(year), .(year, diff, txt = "Flow-weighted mean")])
g2 <- ggplot() + geom_hline(yintercept = 0, colour = "grey30", linewidth = 0.3) + geom_vline(xintercept = 2017.5, linetype = "22", colour = "grey40", linewidth = 0.3) +
  geom_line(data = DHI, aes(year, diff, group = pair), colour = "grey55", linewidth = 0.15, alpha = 0.3) +
  geom_line(data = DH, aes(year, diff, colour = pair), linewidth = 0.9) + geom_point(data = DH, aes(year, diff, colour = pair), size = 1.4) +
  geom_line(data = WM, aes(year, diff), colour = "black", linewidth = 1) + geom_point(data = WM, aes(year, diff), colour = "black", size = 1.6) +
  geom_text(data = lab, aes(year + 0.15, diff, label = txt), hjust = 0, size = 3, colour = "grey15") +
  scale_colour_manual(values = HL, guide = "none") + scale_x_continuous(breaks = YRS, expand = expansion(add = c(0.3, 1.9))) + scale_y_continuous(breaks = seq(-2, 8, 1)) +
  labs(x = "Tax year", y = "Post-itemisation state income tax rate,\norigin − destination (pp of AGI)",
       caption = "Grey: 1,225 pairs of the 50 states, origin = the state with the higher 2017 rate. Black: mean over these pairs weighted by the SOI returns\nthat moved origin → destination (SOI migration file Y−1/Y, moves during ~Y). Rate: TAXSIM state income tax of ACS household heads by SOI AGI bin\nminus the federal value of the state income tax deduction (SOI), AGI-weighted over bins. Dashed line: TCJA (SALT cap from TY2018).") +
  theme_ptax(10) + theme(plot.caption = element_text(hjust = 0, size = 7, colour = "grey30"), plot.caption.position = "plot", panel.grid.minor = element_blank())
ggsave(file.path(FIG, "42_differentials_over_time.png"), g2, width = 7.5, height = 5, dpi = 300, bg = "white"); ggsave(file.path(FIG, "42_differentials_over_time.pdf"), g2, width = 7.5, height = 5, bg = "white", device = qpdf)
