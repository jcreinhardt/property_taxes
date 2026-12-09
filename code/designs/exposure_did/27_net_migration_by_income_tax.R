# Net interstate migration rate of the states without a state income tax vs the states with one, 2012-2022 (user request 2026-12-01).
# Groups: the project's nine no-income-tax states (soi_state_panels.R: AK FL NV NH SD TN TX WA WY; NH and TN taxed only interest and
# dividends in these years) against the other 41 states + DC.
# Rate: as in script 20, individuals (exemptions, n2) and interstate moves only; pooled over the group,
#   net rate = 100 * (in-migrants from other states - out-migrants to other states) / filing population (non-migrants + out-migrants, year y-1),
# so moves between two states of the same group cancel and the two lines are mirror images scaled by group size.
# Net over gross (added the same day): 100 * (in - out) / (in + out), the same pooled in- and out-migrants; a miscount of movers that is
# proportional across states cancels in this ratio. Gross flows include moves between two states of the same group.
# Three groups (added the same day): the income-tax states split at the median 2017 effective state income tax rate, eff_stc of
# build/exposure/07 (state individual income tax collections / AGI of residents, TY2017), median over the 41 income-tax states (the middle
# state, VT, goes to the lower group). DC has no eff_stc (not in the Census collections data) and is put in the upper group: its two
# TAXSIM-based 2017 rates (eff_acs, eff_law) are above their medians. Other 2017 measures in that file move 6-10 states across the median.
# Population-weighted group means (added the same day, user's definition): each state's own net over gross, 100 * (in - out) / (in + out)
# over its interstate moves, averaged within the group with the state's population as weight. Population = the SOI filing population of
# script 20 (individuals: non-migrants + out-migrants) in 2016, fixed over time. Unlike the pooled ratio, moves between two states of the
# same group count in both states' ratios.
# Year y = SOI file (y-1)y. Files 1415 (y = 2015) and 1617 (y = 2017) code about 25% fewer / 30% more movers than their neighbours
# (classification artifact), which scales net rates in those two years by about the same factor.
# Inputs: output/designs/exposure_did/20_soi_state_net_migration_panel.csv (script 20_soi_state_net_migration.R);
# data/built/exposure/state_income_tax_rates.csv (build/exposure/07).
# Outputs: output/designs/exposure_did/c27_net_migration_by_income_tax.csv, figures/c27_net_migration_by_income_tax.png (rate),
# figures/c27_net_over_gross_by_income_tax.png (net over gross); three groups: c27_net_migration_by_income_tax_level.csv,
# c27_income_tax_level_groups.csv (who is where), figures/c27_net_over_gross_by_income_tax_level.png (pooled),
# figures/c27_net_over_gross_by_income_tax_level_popw.png (population-weighted mean of state ratios; column net_gross_popw in the csv).
suppressPackageStartupMessages({library(data.table); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/exposure_did"); FIG <- out_dir("designs/exposure_did/figures")
NIT <- c(2L, 12L, 32L, 33L, 46L, 47L, 48L, 53L, 56L)
p <- fread(file.path(OUT, "20_soi_state_net_migration_panel.csv")); stopifnot(p[, uniqueN(s)] == 51, all(NIT %in% p$s))
p[, grp := fifelse(s %in% NIT, "No state income tax (9 states)", "State income tax (41 states + DC)")]
g <- p[, .(states = .N, pop = sum(pop), inn = sum(in_us_n2), out = sum(out_us_n2)), keyby = .(grp, y)]
g[, `:=`(net = 100 * (inn - out) / pop, net_gross = 100 * (inn - out) / (inn + out), in_rate = 100 * inn / pop, out_rate = 100 * out / pop)]
fwrite(g, file.path(OUT, "c27_net_migration_by_income_tax.csv"))
print(dcast(g, y ~ grp, value.var = "net")[, lapply(.SD, round, 3)]); print(dcast(g, y ~ grp, value.var = "net_gross")[, lapply(.SD, round, 2)])
cols <- setNames(unname(COL_SIDE[c("low", "high")]), c("No state income tax (9 states)", "State income tax (41 states + DC)"))
q <- ggplot(g, aes(y, net, colour = grp)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey50") +
  geom_line(linewidth = 0.7) + geom_point(size = 1.6) + scale_x_continuous(breaks = 2012:2022) + scale_colour_manual(values = cols, name = NULL) +
  labs(x = "Migration year (SOI file ending in that year)", y = "Net migration (% of filing population)",
       title = "Net migration rate: states without a state income tax vs states with one",
       subtitle = "SOI state migration files, individuals (exemptions); in-migrants from other states minus out-migrants to other states, pooled over the group.\nDashed line: SALT cap (files from 1718 on). Files 1415 (2015) and 1617 (2017) code about 25% fewer / 30% more movers than adjacent files.") +
  theme_ptax(9) + theme(plot.subtitle = element_text(size = 7))
ggsave(file.path(FIG, "c27_net_migration_by_income_tax.png"), q, width = 8, height = 4.4, dpi = 200)
q2 <- ggplot(g, aes(y, net_gross, colour = grp)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey50") +
  geom_line(linewidth = 0.7) + geom_point(size = 1.6) + scale_x_continuous(breaks = 2012:2022) + scale_colour_manual(values = cols, name = NULL) +
  labs(x = "Migration year (SOI file ending in that year)", y = "Net migration (% of in- plus out-migrants)",
       title = "Net migration over gross flows: states without a state income tax vs states with one",
       subtitle = "SOI state migration files, individuals (exemptions); (in-migrants − out-migrants) / (in-migrants + out-migrants), interstate moves, pooled over the group.\nDashed line: SALT cap (files from 1718 on).") +
  theme_ptax(9) + theme(plot.subtitle = element_text(size = 7))
ggsave(file.path(FIG, "c27_net_over_gross_by_income_tax.png"), q2, width = 8, height = 4.4, dpi = 200)

# Three groups: no income tax, income tax at or below / above the 2017 median.
rt <- fread(file.path(DATA, "built/exposure/state_income_tax_rates.csv"))[y == 2017 & !s %in% NIT, .(s, eff_stc)]; stopifnot(rt[, .N] == 42, rt[is.na(eff_stc), s] == 11L)
med <- rt[, median(eff_stc, na.rm = TRUE)]; rt[, hi := eff_stc > med][s == 11L, hi := TRUE]
p <- merge(p, rt, by = "s", all.x = TRUE)
L3 <- c("No state income tax (9 states)", sprintf("Income tax at or below the 2017 median (%d states)", rt[hi == FALSE, .N]), sprintf("Income tax above the 2017 median (%d states + DC)", rt[hi == TRUE, .N] - 1L))
p[, grp3 := factor(fcase(s %in% NIT, L3[1], hi, L3[3], default = L3[2]), levels = L3)]
grp <- unique(p[, .(state, s, eff_stc_2017 = eff_stc, grp3)])[order(grp3, -eff_stc_2017)]; fwrite(grp, file.path(OUT, "c27_income_tax_level_groups.csv"))
cat(sprintf("\nmedian 2017 eff_stc among the 41 income-tax states: %.2f%%\n", med)); print(grp[, .(states = paste(state, collapse = " ")), by = grp3])
p[, ng := 100 * (in_us_n2 - out_us_n2) / (in_us_n2 + out_us_n2)][, pop16 := pop[y == 2016], by = s]
g3 <- p[, .(states = .N, pop = sum(pop), inn = sum(in_us_n2), out = sum(out_us_n2), net_gross_popw = weighted.mean(ng, pop16)), keyby = .(grp3, y)]
g3[, `:=`(net = 100 * (inn - out) / pop, net_gross = 100 * (inn - out) / (inn + out))]
fwrite(g3, file.path(OUT, "c27_net_migration_by_income_tax_level.csv"))
print(dcast(g3, y ~ grp3, value.var = "net_gross")[, lapply(.SD, round, 2)]); print(dcast(g3, y ~ grp3, value.var = "net")[, lapply(.SD, round, 3)])
cols3 <- setNames(c("#2166ac", "#ef8a62", "#b2182b"), L3)
q3 <- ggplot(g3, aes(y, net_gross, colour = grp3)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey50") +
  geom_line(linewidth = 0.7) + geom_point(size = 1.6) + scale_x_continuous(breaks = 2012:2022) + scale_colour_manual(values = cols3, name = NULL) +
  guides(colour = guide_legend(nrow = 3)) +
  labs(x = "Migration year (SOI file ending in that year)", y = "Net migration (% of in- plus out-migrants)",
       title = "Net migration over gross flows by level of the state income tax",
       subtitle = sprintf("SOI state migration files, individuals (exemptions); (in-migrants − out-migrants) / (in-migrants + out-migrants), interstate moves, pooled over the group.\nIncome tax level: state income tax collections / AGI in 2017 (median %.2f%%). Dashed line: SALT cap (files from 1718 on).", med)) +
  theme_ptax(9) + theme(plot.subtitle = element_text(size = 7))
ggsave(file.path(FIG, "c27_net_over_gross_by_income_tax_level.png"), q3, width = 8, height = 4.9, dpi = 200)
cat("\npopulation-weighted mean of state net / gross (%), weights = 2016 filing population\n"); print(dcast(g3, y ~ grp3, value.var = "net_gross_popw")[, lapply(.SD, round, 2)])
q4 <- ggplot(g3, aes(y, net_gross_popw, colour = grp3)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey50") +
  geom_line(linewidth = 0.7) + geom_point(size = 1.6) + scale_x_continuous(breaks = 2012:2022) + scale_colour_manual(values = cols3, name = NULL) +
  guides(colour = guide_legend(nrow = 3)) +
  labs(x = "Migration year (SOI file ending in that year)", y = "Net migration (% of in- plus out-migrants)",
       title = "Net migration over gross flows by level of the state income tax: population-weighted state means",
       subtitle = sprintf("SOI state migration files, individuals (exemptions); each state's (in − out) / (in + out) over interstate moves, averaged within the group with 2016 filing population as weight.\nIncome tax level: state income tax collections / AGI in 2017 (median %.2f%%). Dashed line: SALT cap (files from 1718 on).", med)) +
  theme_ptax(9) + theme(plot.subtitle = element_text(size = 6.5), plot.title = element_text(size = 10))
ggsave(file.path(FIG, "c27_net_over_gross_by_income_tax_level_popw.png"), q4, width = 8, height = 4.9, dpi = 200)
