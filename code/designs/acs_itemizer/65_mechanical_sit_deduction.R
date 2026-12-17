# Mechanical drop in itemized state and local income taxes from TY2017 to TY2018 law, with 2017 behaviour held fixed, simulated on
# the ACS household heads (user, 2026-12-16: net out of 64's outcome the part of the deduction that disappears because the
# standard deduction rose; use the ACS heads' joint distribution of state income tax, property tax and mortgage interest).
#   Heads: ACS 2017 household heads of 02 (data/built/acs_itemizer/heads.parquet): TAXSIM state income tax (sit, 2017 law), property
#   tax (pt), mortgage interest under the 2017 and 2018 balance caps (mi17, mi18), SOI charity per itemiser (ch), standard deductions
#   (std17, std18) and the SOI-calibrated 2017 itemiser flag (item17, PUMA x AGI stub shares).
#   2018 law, same households: item18 = item17 and min(sit + pt, 10,000) + mi18 + ch > std18 (02's cap-burden rule; other itemised
#   deductions left out as in 02). SOI's A18425 is Schedule A line 5a, before the cap, so the deducted amount of a household that keeps
#   itemising is unchanged: D_law = sum hhwt x item_law x sit; returns deducting N_law = sum hhwt x item_law x 1[sit > 0].
#   PUMA totals -> counties with the 2010 tract-to-PUMA file and ACS 2013-17 tract population (share of the PUMA's population in the
#   county; tract counts in Alaska and Hawaii, missing from the tract file): D_c = sum_p pi_cp D_p. Mechanical log changes m_sit = log(D18_c / D17_c), m_nsit = log(N18_c / N17_c).
#   County codes moved to the SOI vintage: 46113 -> 46102 (Oglala Lakota), 51515 -> 51019 (Bedford city into Bedford County).
#   Checks: simulated 2017 levels and the mechanical 2018 change against SOI (state files of the county data, all states); county
#   correlation of m with the actual 2017-18 log change; m against dN18 (64's treatment).
# Inputs: data/built/acs_itemizer/heads.parquet, data/external/puma_rel/2010_Census_Tract_to_2010_PUMA.txt, data/external/acs17_tract.csv,
#   data/built/soi/county_agi_excel.csv.gz, county_taxsim_rates.csv.
# Outputs: data/built/acs_itemizer/county_mech_sit.csv (statefips, countyfips, D17, D18, N17, N18 [$ and households, simulated], m_sit,
#   m_nsit), output/designs/acs_itemizer/65_mechanical_sit_deduction.txt, figures/65_mech_vs_actual.{pdf,png}.
suppressPackageStartupMessages({library(data.table); library(duckdb); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures"); BUILT <- file.path(DATA, "built/acs_itemizer")
qpdf <- function(filename, ...) grDevices::quartz(type = "pdf", file = filename, ...)
CAP <- 10000

con <- dbConnect(duckdb())
H <- as.data.table(dbGetQuery(con, sprintf("SELECT hhwt, statefip, puma5, agi, stub_nom, fstatus, sit, pt, mi17, mi18, ch, salt, std17, std18, item17
  FROM read_parquet('%s') WHERE year = 2017", file.path(BUILT, "heads.parquet"))))
dbDisconnect(con, shutdown = TRUE)
H[, item18 := as.integer(item17 == 1L & pmin(sit + pt, CAP) + mi18 + ch > std18)]
H[, `:=`(d17 = item17 * sit, d18 = item18 * sit, n17 = item17 * (sit > 0), n18 = item18 * (sit > 0))]
P <- H[, .(D17 = sum(hhwt * d17), D18 = sum(hhwt * d18), N17 = sum(hhwt * n17), N18 = sum(hhwt * n18), I17 = sum(hhwt * item17), I18 = sum(hhwt * item18), heads = sum(hhwt), n = .N), by = puma5]

# PUMA -> county population shares (2010 tracts, ACS 2013-17 population)
TR <- fread(file.path(DATA, "external/puma_rel/2010_Census_Tract_to_2010_PUMA.txt"), colClasses = "character")
TP <- fread(file.path(DATA, "external/acs17_tract.csv"), select = c("GEOID", "popE"), colClasses = list(character = "GEOID"))
TR[, `:=`(GEOID = paste0(STATEFP, COUNTYFP, TRACTCE), puma5 = paste0(STATEFP, PUMA5CE), cfips = as.integer(paste0(STATEFP, COUNTYFP)))]
TR <- merge(TR, TP, by = "GEOID", all.x = TRUE)
cat("tracts without population:", TR[is.na(popE), .N], "of", nrow(TR), "\n")
TR[, cfips := fcase(cfips == 46113L, 46102L, cfips == 51515L, 51019L, default = cfips)]
PC <- TR[, .(pop = sum(fcoalesce(as.numeric(popE), 0)), ntr = .N), by = .(puma5, cfips)][, pi := if (sum(pop) > 0) pop / sum(pop) else ntr / sum(ntr), by = puma5][pi > 0]   # AK, HI: no tract population in the file -> tract counts
C <- merge(PC, P, by = "puma5")[, .(D17 = sum(pi * D17), D18 = sum(pi * D18), N17 = sum(pi * N17), N18 = sum(pi * N18), I17 = sum(pi * I17), I18 = sum(pi * I18),
                                     heads = sum(pi * heads), pumas = .N), by = cfips]
C[, `:=`(statefips = cfips %/% 1000L, countyfips = cfips %% 1000L, m_sit = fifelse(D17 > 0 & D18 > 0, log(D18 / D17), NA_real_), m_nsit = fifelse(N17 > 0 & N18 > 0, log(N18 / N17), NA_real_))]
fwrite(C[, .(statefips, countyfips, D17, D18, N17, N18, I17, I18, heads, pumas, m_sit, m_nsit)], file.path(BUILT, "county_mech_sit.csv"))

# ---- checks -----------------------------------------------------------------------------------------------------------------------
X <- fread(file.path(DATA, "built/soi/county_agi_excel.csv.gz"), select = c("year", "statefips", "state", "countyfips", "agi_stub", "N1", "N04470", "N18425", "A18425"))[agi_stub == 0 & year %in% 2017:2018]
XS <- X[countyfips == 0]; XC <- X[countyfips != 0]
S <- fread(file.path(DATA, "built/soi/county_taxsim_rates.csv"))
E <- dcast(S[year %in% 2017:2018], statefips + countyfips ~ year, value.var = "tau")[!is.na(`2017`) & !is.na(`2018`), .(statefips, countyfips, dN18 = log((100 - `2018`) / (100 - `2017`)))]
sink(file.path(OUT, "65_mechanical_sit_deduction.txt"), split = TRUE)
cat("Mechanical change in itemized state and local income taxes, TY2017 -> TY2018 law, 2017 behaviour, ACS 2017 household heads (n =", format(nrow(H), big.mark = ","), ")\n\n")
nat <- H[, .(heads_m = sum(hhwt) / 1e6, item17 = sum(hhwt * item17) / sum(hhwt), item18 = sum(hhwt * item18) / sum(hhwt), D17_bn = sum(hhwt * d17) / 1e9, D18_bn = sum(hhwt * d18) / 1e9,
             N17_m = sum(hhwt * n17) / 1e6, N18_m = sum(hhwt * n18) / 1e6)]
soi <- XS[, .(returns_m = sum(N1) / 1e6, item = sum(N04470) / sum(N1), A18425_bn = sum(A18425) / 1e6, N18425_m = sum(N18425) / 1e6), by = year]
cat("National: simulated (households, 2017 behaviour)\n"); print(nat[, lapply(.SD, round, 3)])
cat("SOI actual (returns; state rows of the county files):\n"); print(soi[, lapply(.SD, round, 3)])
cat(sprintf("Log change 2017 -> 2018, deducted amount: simulated mechanical %.3f, SOI actual %.3f; returns deducting: simulated %.3f, SOI actual %.3f\n",
            log(nat$D18_bn / nat$D17_bn), soi[year == 2018, log(A18425_bn)] - soi[year == 2017, log(A18425_bn)], log(nat$N18_m / nat$N17_m), soi[year == 2018, log(N18425_m)] - soi[year == 2017, log(N18425_m)]))
cat("Simulated itemiser share by nominal AGI stub (ACS stubs: <25k, 25-50k, 50-75k, 75-100k, 100-200k, 200-500k, 500k-1m, 1m+):\n")
print(H[, .(item17 = round(weighted.mean(item17, hhwt), 3), item18 = round(weighted.mean(item18, hhwt), 3), keep_sit = round(sum(hhwt * d18) / sum(hhwt * d17), 3)), by = stub_nom][order(stub_nom)], row.names = FALSE)
ss <- merge(H[, .(D17 = sum(hhwt * d17) / 1e3, D18 = sum(hhwt * d18) / 1e3, N17 = sum(hhwt * n17), N18 = sum(hhwt * n18)), by = .(statefips = statefip)],
            dcast(XS, statefips + state ~ year, value.var = c("A18425", "N18425")), by = "statefips")
ss[, `:=`(m_sim = log(D18 / D17), m_act = log(A18425_2018 / A18425_2017), mn_sim = log(N18 / N17), mn_act = log(N18425_2018 / N18425_2017))]
ok <- ss[is.finite(m_sim) & is.finite(m_act) & A18425_2017 > 1e5]
cat(sprintf("\nStates (with a sizeable income-tax deduction, n = %d): 2017 level simulated / SOI, median %.2f (IQR %.2f-%.2f), corr %.3f;\n  log change simulated vs actual: corr %.3f (amount), %.3f (returns); mean simulated %.3f, actual %.3f\n",
            nrow(ok), median(ok$D17 / ok$A18425_2017), quantile(ok$D17 / ok$A18425_2017, .25), quantile(ok$D17 / ok$A18425_2017, .75), cor(ok$D17, ok$A18425_2017),
            cor(ok$m_sim, ok$m_act), cor(ok$mn_sim, ok$mn_act), mean(ok$m_sim), mean(ok$m_act)))
print(ok[order(m_act), .(state, D17_bn = round(D17 / 1e6, 1), A18425_2017_bn = round(A18425_2017 / 1e6, 1), m_sim = round(m_sim, 3), m_act = round(m_act, 3), mn_sim = round(mn_sim, 3), mn_act = round(mn_act, 3))], row.names = FALSE)
cc <- merge(merge(C, dcast(XC, statefips + countyfips + state ~ year, value.var = c("A18425", "N18425", "N1")), by = c("statefips", "countyfips")), E, by = c("statefips", "countyfips"))
cc <- cc[A18425_2017 > 0 & A18425_2018 > 0 & is.finite(m_sit) & !state %in% c("FL", "TX")]
cc[, `:=`(m_act = log(A18425_2018 / A18425_2017), mn_act = log(N18425_2018 / N18425_2017), w = N1_2017)]
wc <- function(a, b, w) cov.wt(cbind(a, b), w, cor = TRUE)$cor[1, 2]
wd <- function(v, g, w) v - ave(v * w, g, FUN = sum) / ave(w, g, FUN = sum)
cat(sprintf("\nCounties (64's sample: without FL and TX, positive deduction both years; n = %d), weighted by 2017 returns:\n", nrow(cc)))
cat(sprintf("  corr(m_sit, actual log change): %.3f across counties, %.3f within states\n", wc(cc$m_sit, cc$m_act, cc$w), wc(wd(cc$m_sit, cc$state, cc$w), wd(cc$m_act, cc$state, cc$w), cc$w)))
cat(sprintf("  corr(m_nsit, actual log change in returns deducting): %.3f across, %.3f within states\n", wc(cc$m_nsit, cc$mn_act, cc$w), wc(wd(cc$m_nsit, cc$state, cc$w), wd(cc$mn_act, cc$state, cc$w), cc$w)))
cat(sprintf("  corr(m_sit, dN18): %.3f across counties, %.3f within states; corr(m_nsit, dN18): %.3f, %.3f\n", wc(cc$m_sit, cc$dN18, cc$w), wc(wd(cc$m_sit, cc$state, cc$w), wd(cc$dN18, cc$state, cc$w), cc$w),
            wc(cc$m_nsit, cc$dN18, cc$w), wc(wd(cc$m_nsit, cc$state, cc$w), wd(cc$dN18, cc$state, cc$w), cc$w)))
cat(sprintf("  weighted means: m_sit %.3f, actual %.3f; m_nsit %.3f, actual %.3f; counties inside a single PUMA (m shared with the PUMA's other counties): %.0f%%\n", weighted.mean(cc$m_sit, cc$w), weighted.mean(cc$m_act, cc$w),
            weighted.mean(cc$m_nsit, cc$w), weighted.mean(cc$mn_act, cc$w), 100 * mean(cc$pumas == 1L)))
sink()

g <- rbind(cc[, .(panel = "Deducted amount (A18425)", sim = m_sit, act = m_act, w)], cc[, .(panel = "Returns deducting (N18425)", sim = m_nsit, act = mn_act, w)])
p <- ggplot(g, aes(sim, act)) + geom_abline(slope = 1, intercept = 0, colour = "grey50", linetype = 2) + geom_point(aes(size = w), alpha = 0.25, colour = "#2166ac", stroke = 0) +
  geom_smooth(aes(weight = w), method = "lm", formula = y ~ x, colour = "#b2182b", se = FALSE, linewidth = 0.6) + facet_wrap(~panel) + scale_size_area(max_size = 4, guide = "none") +
  labs(x = "Simulated mechanical log change, 2017 behaviour under 2018 law (ACS heads)", y = "Actual log change, TY2017 to TY2018 (SOI)",
       title = "Itemized state and local income taxes: simulated mechanical vs actual change by county",
       subtitle = "Counties without Florida and Texas with a positive deduction in both years; point size = 2017 returns; red: weighted linear fit; dashed: 45° line.") +
  theme_ptax(9) + theme(plot.subtitle = element_text(size = 7))
ggsave(file.path(FIG, "65_mech_vs_actual.pdf"), p, width = 9.6, height = 5, bg = "white", device = qpdf)
ggsave(file.path(FIG, "65_mech_vs_actual.png"), p, width = 9.6, height = 5, dpi = 200, bg = "white")
