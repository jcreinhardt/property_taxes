# code/designs/assessment_lag/03_revaluation_intervals.R
# How often do assessors revalue? From the full-roll tract panel (kpanel/roll_tract_YYYY.parquet, residential parcels, tracts with
# >= 100 parcels and a stable parcel count, |d log n| < 0.1):
#   - county-wide revaluation year: the median tract of the county moves its roll AV per parcel by > 5% (counties with >= 10 tracts);
#   - annual regime: the median tract moves > 1% in >= 90% of the county's years (annual market tracking, or a capped annual growth
#     factor as in OR / CA / OK / NM);
#   - tract-level steps: a tract's own |d log AV/parcel| > 5%, for the states that assess by town / municipality (CT, MA, ME, NH, NJ,
#     NY, RI, VT, MI, WI), where county-wide steps miss staggered town revaluations.
# Intervals = years between consecutive steps inside 2012-2024 (censored: a 6-year cycle shows at most two intervals).
# Outputs output/designs/assessment_lag/: a03_county_years.csv (county x year: median tract step, share of tracts stepping),
#   a03_state_summary.csv (by state: counties, share annual, steps per 13 years, interval distribution, county and tract level),
#   a03_intervals.png.
source("code/R/paths.R")
suppressPackageStartupMessages({library(data.table); library(ggplot2)})
OUT <- out_dir("designs/assessment_lag"); K <- file.path(DATA, "built/corelogic/kpanel")
sn <- c(`01`="AL",`02`="AK",`04`="AZ",`05`="AR",`06`="CA",`08`="CO",`09`="CT",`10`="DE",`11`="DC",`12`="FL",`13`="GA",`15`="HI",`16`="ID",`17`="IL",`18`="IN",`19`="IA",`20`="KS",`21`="KY",`22`="LA",`23`="ME",`24`="MD",`25`="MA",`26`="MI",`27`="MN",`28`="MS",`29`="MO",`30`="MT",`31`="NE",`32`="NV",`33`="NH",`34`="NJ",`35`="NM",`36`="NY",`37`="NC",`38`="ND",`39`="OH",`40`="OK",`41`="OR",`42`="PA",`44`="RI",`45`="SC",`46`="SD",`47`="TN",`48`="TX",`49`="UT",`50`="VT",`51`="VA",`53`="WA",`54`="WV",`55`="WI",`56`="WY")
rt <- dq(sprintf("SELECT fips, tract, y, n, av FROM read_parquet('%s/roll_tract_*.parquet') WHERE res AND n >= 100 AND av > 0", K))
setorder(rt, tract, y); rt[, `:=`(dlav = log(av / n) - shift(log(av / n)), dln = log(n) - shift(log(n)), cont = y - shift(y) == 1), by = tract]
rt <- rt[cont == TRUE & abs(dln) < 0.1 & is.finite(dlav)][, st := substr(fips, 1, 2)]
cy <- rt[, .(tracts = .N, med_abs = median(abs(dlav)), med = median(dlav), sh_step5 = mean(abs(dlav) > 0.05)), by = .(st, fips, y)][tracts >= 10]
setorder(cy, fips, y); cy[, `:=`(step = med_abs > 0.05, move1 = med_abs > 0.01)]
fwrite(cy, file.path(OUT, "a03_county_years.csv"))
gaps_of <- function(y, m) { ys <- y[m]; if (length(ys) >= 2) diff(ys) else integer(0) }
cc <- cy[, .(years = .N, steps = sum(step), annual = mean(move1) >= 0.9, gaps = list(gaps_of(y, step))), by = .(st, fips)][years >= 8]
gc <- cc[, .(gap = unlist(gaps)), by = .(st, fips)]
dist <- function(g) if (nrow(g)) g[, .(intervals = .N, g1 = mean(gap == 1), g2 = mean(gap == 2), g3 = mean(gap == 3), g4 = mean(gap == 4), g5 = mean(gap == 5), g6plus = mean(gap >= 6), modal_gap = as.integer(names(which.max(table(gap)))))] else data.table(intervals = 0L)
sc <- merge(cc[, .(counties = .N, annual = mean(annual), steps_per_13y = mean(steps * 13 / years), no_step = mean(steps == 0), one_step = mean(steps == 1), two_plus = mean(steps >= 2)), by = st],
            gc[, dist(.SD), by = st], by = "st", all.x = TRUE)
# tract-level steps (town-assessing states, but computed for all)
tt <- rt[, .(years = .N, steps = sum(abs(dlav) > 0.05), gaps = list(gaps_of(y, abs(dlav) > 0.05))), by = .(st, tract)][years >= 8]
gt <- tt[, .(gap = unlist(gaps)), by = .(st, tract)]
stt <- merge(tt[, .(tracts = .N, tr_steps_per_13y = mean(steps * 13 / years), tr_no_step = mean(steps == 0)), by = st], gt[, dist(.SD), by = st][, .(st, tr_intervals = intervals, tr_g1 = g1, tr_g2 = g2, tr_g3 = g3, tr_g4 = g4, tr_g5 = g5, tr_g6plus = g6plus, tr_modal_gap = modal_gap)], by = "st", all.x = TRUE)
ss <- merge(sc, stt, by = "st", all = TRUE)[, state := sn[st]]; setcolorder(ss, c("st", "state")); setorder(ss, -annual, -steps_per_13y)
all <- data.table(st = "all", state = "all", counties = nrow(cc), annual = mean(cc$annual), steps_per_13y = mean(cc$steps * 13 / cc$years), no_step = mean(cc$steps == 0), one_step = mean(cc$steps == 1), two_plus = mean(cc$steps >= 2))
all <- cbind(all, dist(gc)); ss <- rbind(all, ss, fill = TRUE)
fwrite(ss, file.path(OUT, "a03_state_summary.csv"))
cat("counties (>= 8 year pairs, >= 10 tracts):", nrow(cc), "| tracts:", nrow(tt), "\n")
cat("all counties: annual", round(all$annual, 2), "| steps per 13 y", round(all$steps_per_13y, 1), "| no county-wide step in the window", round(all$no_step, 2), "| intervals:", round(unlist(all[, .(g1, g2, g3, g4, g5, g6plus)]), 2), "\n")
print(ss[st != "all", .(state, counties, annual = round(annual, 2), steps13 = round(steps_per_13y, 1), no_step = round(no_step, 2), g1 = round(g1, 2), g2 = round(g2, 2), g3 = round(g3, 2), g4 = round(g4, 2), g5 = round(g5, 2), g6p = round(g6plus, 2), modal = modal_gap, tr_steps13 = round(tr_steps_per_13y, 1), tr_none = round(tr_no_step, 2), tr_modal = tr_modal_gap, tr_g1 = round(tr_g1, 2), tr_g3 = round(tr_g3, 2), tr_g4 = round(tr_g4, 2), tr_g5 = round(tr_g5, 2))], nrows = 60)
pl <- cc[st %in% names(sn)][, .(regime = fifelse(annual, "annual", fifelse(steps == 0, "no county-wide step 2012-24", "cyclical"))), by = .(st, fips)][, .(share = .N), by = .(state = sn[st], regime)][, share := share / sum(share), by = state]
ord <- dcast(pl, state ~ regime, value.var = "share", fill = 0)[order(-annual, -cyclical), state]
g <- ggplot(pl[, state := factor(state, ord)], aes(state, share, fill = regime)) + geom_col() + theme_ptax(9) + theme(axis.text.x = element_text(angle = 90, vjust = 0.5)) +
  scale_fill_manual(values = c(annual = "#b2182b", cyclical = "#2166ac", `no county-wide step 2012-24` = "grey70")) +
  labs(x = NULL, y = "share of counties", fill = NULL, title = "Revaluation regimes by state (county level)", subtitle = "annual: the county's median tract moves > 1% in >= 90% of years; cyclical: county-wide steps > 5% in some years; CT, NJ, NY, VT, PA assess by town or rarely")
ggsave(file.path(OUT, "a03_intervals.png"), g, width = 9, height = 4, dpi = 150)
cat("\ndone:", format(Sys.time()), "\n")
