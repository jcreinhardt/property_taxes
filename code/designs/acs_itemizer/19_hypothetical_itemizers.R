# Hypothetical itemiser status from the rank in the itemisable-expense distribution (2026-11-09).
# Three expenses per head (02): state income tax from TAXSIM (sit), property tax (pt, top-code fixed), mortgage interest (mi17).
# Index = m_sit x sit + m_pt x pt + mi17, itemiser if index > the 2017 standard deduction of the filing status (std17,
# incl. the 65+ additions). The two multipliers absorb under-reporting of state income and property taxes and the other
# itemisable expenses (charity, medical, ...) and are chosen on the 2017 cross-section so that (i) the itemiser share of
# households matches SOI TY2017 itemisers / ACS households, (ii) the implied aggregate state income tax deducted (sum of
# m_sit x sit over itemisers) matches SOI A18425 and (iii) the aggregate property tax deducted matches SOI A18500; the
# three moments are fitted by least squares in logs over a grid; the mortgage-interest aggregate (A19300) and total
# itemised deductions (A04470, with SOI charity added) are untargeted benchmarks. Sensitivity: the share of returns (31%)
# as the target instead of the household share.
# Every yearly cross-section 2012-21 then gets the status under the same rule, with expenses deflated to 2017 dollars so
# that the cutoff is the same rank of the distribution, plus the national percentile of the index and the TAXSIM marginal
# federal and state rates of the year's law (19a cache; frate alone from 02 if 19a has not run).
# Inputs: data/built/acs_itemizer/heads.parquet (02), taxsim_mtr.parquet (19a), data/database.db returns_state (SOI targets).
# Outputs: data/built/acs_itemizer/heads_hyp.parquet, output/designs/acs_itemizer/19_hypothetical_itemizers.txt, 19_grid.csv
suppressPackageStartupMessages({library(data.table); library(duckdb)})
pq_write <- function(x, f) { con <- dbConnect(duckdb::duckdb()); duckdb_register(con, "x", x); dbExecute(con, sprintf("COPY x TO '%s' (FORMAT parquet)", f)); dbDisconnect(con, shutdown = TRUE) }
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); BUILT <- file.path(DATA, "built/acs_itemizer")
cpi <- c(`2012` = 229.594, `2013` = 232.957, `2014` = 236.736, `2015` = 237.017, `2016` = 240.007, `2017` = 245.120, `2018` = 251.107, `2019` = 255.657, `2020` = 258.811, `2021` = 270.970)
h <- dq(sprintf("SELECT year, serial, hhwt, statefip, puma5, fstatus, married, age, nchild, ownershp, agi, stub, stub_nom, sit, pt, mi17, std17, frate, item17, migrate1, migplac1, migpuma1, migpumanow FROM read_parquet('%s')", file.path(BUILT, "heads.parquet")))
h[, defl := 245.120 / cpi[as.character(year)]]
con <- db_open("database.db")
soi <- dq("SELECT year, SUM(returns) ret, SUM(returns_w_items) item, SUM(itemized_amount) a_item, SUM(state_and_local_income_taxes_amount) a_sit, SUM(property_taxes_amount) a_re, SUM(mortgage_interest_amount) a_mi, SUM(charitable_contributions_amount) a_ch FROM returns_state WHERE state <= 56 GROUP BY 1 ORDER BY 1", con)
soi_st <- dq("SELECT CAST(state AS INTEGER) statefip, SUM(returns_w_items) / SUM(returns) sh_soi FROM returns_state WHERE year = 2017 AND state <= 56 GROUP BY 1", con)
soi_stub <- dq("SELECT CAST(agi_stub AS INTEGER) stub10, SUM(returns_w_items) / SUM(returns) sh_soi FROM returns_state WHERE year = 2017 AND state <= 56 GROUP BY 1 ORDER BY 1", con)
dbDisconnect(con, shutdown = TRUE)
T17 <- soi[year == 2017]; N_hh <- h[year == 2017, sum(hhwt)]
targets <- c(share = T17$item / N_hh, sit_bn = T17$a_sit / 1e6, re_bn = T17$a_re / 1e6, mi_bn = T17$a_mi / 1e6)
sink(file.path(OUT, "19_hypothetical_itemizers.txt"))
cat(sprintf("SOI TY2017: %.1fm returns, %.1fm itemisers (%.1f%% of returns); deducted state income tax $%.0fbn, real estate tax $%.0fbn, mortgage interest $%.0fbn, charity $%.0fbn, total itemised $%.0fbn.\n",
            T17$ret / 1e6, T17$item / 1e6, 100 * T17$item / T17$ret, T17$a_sit / 1e6, T17$a_re / 1e6, T17$a_mi / 1e6, T17$a_ch / 1e6, T17$a_item / 1e6))
cat(sprintf("ACS 2017 households (heads 18+, gq 1-2): %.1fm; target household itemiser share %.1f%%. Raw ACS aggregates: state income tax $%.0fbn (TAXSIM), property tax $%.0fbn, mortgage interest $%.0fbn; share with sit + pt + mi > std17 at multipliers 1: %.1f%%.\n",
            N_hh / 1e6, 100 * targets["share"], h[year == 2017, sum(hhwt * sit)] / 1e9, h[year == 2017, sum(hhwt * pt)] / 1e9, h[year == 2017, sum(hhwt * mi17)] / 1e9, 100 * h[year == 2017, sum(hhwt * (sit + pt + mi17 > std17)) / sum(hhwt)]))

# ---- 1. multipliers on the 2017 cross-section --------------------------------------------------------------------------------
h17 <- h[year == 2017]
mom <- function(ms, mp, d = h17) { it <- d$sit * ms + d$pt * mp + d$mi17 > d$std17
  c(share = sum(d$hhwt * it) / sum(d$hhwt), sit_bn = sum(d$hhwt * ms * d$sit * it) / 1e9, re_bn = sum(d$hhwt * mp * d$pt * it) / 1e9, mi_bn = sum(d$hhwt * d$mi17 * it) / 1e9) }
grid <- CJ(ms = seq(0.8, 3, 0.05), mp = seq(0.8, 3, 0.05))
G <- grid[, as.list(mom(ms, mp)), by = .(ms, mp)]
G[, `:=`(loss = (log(share / targets["share"]))^2 + (log(sit_bn / targets["sit_bn"]))^2 + (log(re_bn / targets["re_bn"]))^2,
         loss_ret = (log(share / (T17$item / T17$ret)))^2 + (log(sit_bn / targets["sit_bn"]))^2 + (log(re_bn / targets["re_bn"]))^2)]
fwrite(G, file.path(OUT, "19_grid.csv"))
best <- G[which.min(loss)]; best_ret <- G[which.min(loss_ret)]
cat(sprintf("\nMultipliers (grid 0.8-3 by 0.05, least squares in logs on share, SIT and RE aggregates):\n  household-share target: m_sit = %.2f, m_pt = %.2f -> share %.1f%% (target %.1f), SIT $%.0fbn (%.0f), RE $%.0fbn (%.0f), MI $%.0fbn (untargeted, SOI %.0f)\n",
            best$ms, best$mp, 100 * best$share, 100 * targets["share"], best$sit_bn, targets["sit_bn"], best$re_bn, targets["re_bn"], best$mi_bn, targets["mi_bn"]))
cat(sprintf("  returns-share target (%.1f%%): m_sit = %.2f, m_pt = %.2f -> share %.1f%%, SIT $%.0fbn, RE $%.0fbn, MI $%.0fbn\n", 100 * T17$item / T17$ret, best_ret$ms, best_ret$mp, 100 * best_ret$share, best_ret$sit_bn, best_ret$re_bn, best_ret$mi_bn))
cat("  share-only curve (pairs within 0.2 pp of the household target):\n"); print(G[abs(share - targets["share"]) < 0.002][order(ms), .(ms, mp, share = round(100 * share, 1), sit_bn = round(sit_bn), re_bn = round(re_bn), mi_bn = round(mi_bn))][seq(1, .N, length.out = min(.N, 8))])
MS <- best$ms; MP <- best$mp
h17[, item := sit * MS + pt * MP + mi17 > std17]
ch_per <- T17$a_ch / T17$item                                                                    # SOI charity per itemiser ($k -> $)
tot <- h17[item == TRUE, sum(hhwt * (MS * sit + MP * pt + mi17)) / 1e9] + h17[item == TRUE, sum(hhwt)] * ch_per * 1e3 / 1e9
cat(sprintf("\nBenchmark: implied itemised deductions of the imputed itemisers = SIT + RE + MI $%.0fbn + SOI charity per itemiser ($%.0f x %.1fm) = $%.0fbn vs SOI total itemised $%.0fbn (medical, other taxes and the rest make the gap).\n",
            h17[item == TRUE, sum(hhwt * (MS * sit + MP * pt + mi17)) / 1e9], ch_per * 1e3, h17[item == TRUE, sum(hhwt)] / 1e6, tot, T17$a_item / 1e6))
cat("Who itemises (2017): by filing status, tenure, AGI stub (2016 $):\n")
print(h17[, .(n = .N, share = round(100 * weighted.mean(item, hhwt), 1), cal_02 = round(100 * weighted.mean(item17, hhwt), 1)), by = .(fstatus)][order(fstatus)])
print(h17[, .(n = .N, share = round(100 * weighted.mean(item, hhwt), 1), cal_02 = round(100 * weighted.mean(item17, hhwt), 1)), by = .(owner = ownershp == 1)])
print(h17[, .(n = .N, share = round(100 * weighted.mean(item, hhwt), 1), cal_02 = round(100 * weighted.mean(item17, hhwt), 1)), by = stub][order(stub)])
h17[, stub10 := findInterval(agi, c(-Inf, 1, 10e3, 25e3, 50e3, 75e3, 100e3, 200e3, 500e3, 1e6))]
cat("vs SOI by AGI bin (share of returns itemising, SOI 10 bins):\n"); print(merge(h17[, .(acs = round(100 * weighted.mean(item, hhwt), 1)), by = stub10], soi_stub[, .(stub10, soi = round(100 * sh_soi, 1))], by = "stub10"))
st <- merge(h17[, .(acs = 100 * weighted.mean(item, hhwt)), by = statefip], soi_st[, .(statefip, soi = 100 * sh_soi)], by = "statefip")
cat(sprintf("vs SOI by state (share of returns itemising): corr %.2f, mean abs gap %.1f pp\n", cor(st$acs, st$soi), mean(abs(st$acs - st$soi)))); print(st[order(-soi)][c(1:8, 44:51), .(statefip, acs = round(acs, 1), soi = round(soi, 1))])

# ---- 2. every cross-section: status at the same rank, percentile, marginal rates ------------------------------------------------
h[, idx_hyp := (sit * MS + pt * MP + mi17) * defl]; h[, item_hyp := as.integer(idx_hyp > std17)]
h[, pct_idx := (frank(idx_hyp, ties.method = "average") - 0.5) / .N, by = year]
cut17 <- h[year == 2017 & item_hyp == 1, min(pct_idx)]
f_mtr <- file.path(BUILT, "taxsim_mtr_*.parquet")
if (length(Sys.glob(f_mtr))) { h <- merge(h, dq(sprintf("SELECT year, serial, srate FROM read_parquet('%s')", f_mtr)), by = c("year", "serial"), all.x = TRUE); cat("\nstate marginal rates merged from 19a\n") } else { h[, srate := NA_real_]; cat("\n19a not run yet: srate missing\n") }
cat(sprintf("Itemisation cutoff in 2017 = roughly the %.0fth national percentile of the index (varies with the filing-status threshold). Hypothetical itemiser share by year (expenses in 2017 $):\n", 100 * cut17))
print(h[, .(hh_m = round(sum(hhwt) / 1e6, 1), share = round(100 * weighted.mean(item_hyp, hhwt), 1), owner_sh = round(100 * weighted.mean(ownershp == 1, hhwt), 1), frate_it = round(weighted.mean(frate[item_hyp == 1], hhwt[item_hyp == 1]), 1), frate_non = round(weighted.mean(frate[item_hyp == 0], hhwt[item_hyp == 0]), 1),
          srate_it = round(weighted.mean(srate[item_hyp == 1], hhwt[item_hyp == 1], na.rm = TRUE), 1), srate_non = round(weighted.mean(srate[item_hyp == 0], hhwt[item_hyp == 0], na.rm = TRUE), 1)), by = year][order(year)])
cat("Movers vs stayers, 2017 (the mover's expenses are the destination's):\n")
print(h[year == 2017 & migrate1 %in% 1:3, .(n = .N, item_hyp = round(100 * weighted.mean(item_hyp, hhwt), 1), owner = round(100 * weighted.mean(ownershp == 1, hhwt), 1)), by = .(mover = fifelse(migrate1 == 3, "interstate", fifelse(migrate1 == 2, "within state", "same house")))])
sink(); cat(readLines(file.path(OUT, "19_hypothetical_itemizers.txt")), sep = "\n")
pq_write(h[, .(year, serial, hhwt, statefip, puma5, fstatus, married, age, nchild, ownershp, agi, stub, stub_nom, sit, pt, mi17, std17, idx_hyp, pct_idx, item_hyp, item17, frate, srate, migrate1, migplac1, migpuma1, migpumanow)], file.path(BUILT, "heads_hyp.parquet"))
cat("written heads_hyp.parquet; multipliers", MS, MP, "\n")
