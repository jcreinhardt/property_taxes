# Why dSALT "works" and the effective-rate treatments do not: the same SOI dyad regression under four regressors x two base
# years x two outcome scalings x two SE schemes (2026-11-09). Regressors (origin - destination): their time-varying dSALT;
# dSALT fixed at TY2017; the 2018-2017 change in the post-itemisation state income tax rate (12, pp of AGI); the change in
# 100 x ln(1 - that rate) (18). Each regressor is standardised to unit SD across dyads (2017 values) so coefficients are per SD.
# Outcomes: net out-migration in k households (levels) and per 1,000 origin returns (rates). Their controls, origin + year FE,
# SOI 2011-19. Reported: 2018 and 2019 coefficients (base 2011 and base 2017) with White and three-way (pair, origin-year,
# destination-year) t-statistics, and the correlation matrix of the regressors.
# Inputs: data/built/soi/dg_dyad_panel_soi.csv (06), data/built/exposure/soi_state_salt_panel.csv, output/designs/acs_itemizer/12_rates_states.csv.
# Output: output/designs/acs_itemizer/25_treatment_vs_design.{txt,csv}
suppressPackageStartupMessages({library(data.table); library(fixest)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer")
XV <- c("pc_income", "pop", "hpi", "dhpi", "unemp", "gdp_growth"); X <- paste(c(paste0(XV, "_o"), paste0(XV, "_d")), collapse = " + ")
D <- fread(file.path(DATA, "built/soi/dg_dyad_panel_soi.csv"))[t <= 2019]
sp <- fread(file.path(DATA, "built/exposure/soi_state_salt_panel.csv")); W <- fread(file.path(OUT, "12_rates_states.csv"))[, .(fips, DIFF, Tl = 100 * (log(1 - tau_2018 / 100) - log(1 - tau_2017 / 100)))]
D <- merge(D, sp[, .(o = fips, t = ty, N_o = n1)], by = c("o", "t")); D <- merge(D, W[, .(o = fips, D_o = DIFF, T_o = Tl)], by = "o"); D <- merge(D, W[, .(d = fips, D_d = DIFF, T_d = Tl)], by = "d")
D[, `:=`(net_r = 1e3 * (n1 - n1_rev) / N_o, emig_r = 1e3 * n1 / N_o, ddiff = D_o - D_d, dlnntr = -(T_o - T_d), od = paste(o, d), ot = paste(o, t), dt = paste(d, t))]   # dlnntr sign flipped so all four rise with the origin's burden
sdz <- D[t == 2017, .(dsalt = sd(dsalt), dsalt17 = sd(dsalt17), ddiff = sd(ddiff), dlnntr = sd(dlnntr))]
for (v in names(sdz)) D[, (paste0(v, "_z")) := get(v) / sdz[[v]]]
cat("Correlations of the regressors across dyads, 2017 values:\n"); print(round(cor(D[t == 2017, .(dsalt, dsalt17, ddiff, dlnntr)]), 3)); cat("dSALT time-varying: correlation of its 2019 and 2017 values across dyads", round(D[t == 2019, cor(dsalt, dsalt17)], 3), "; SD 2017", round(sdz$dsalt, 4), "SD 2019", round(D[t == 2019, sd(dsalt)], 4), "\n")
run <- function(y, x, ref) { m <- feols(as.formula(sprintf("%s ~ %s + i(t, %s, ref = %d) + nst + %s | o + t", y, x, x, ref, X)), D, vcov = "hetero")
  k <- grep("t::201[89]", names(coef(m))); b <- coef(m)[k]; sw <- se(m)[k]; s3 <- se(m, vcov = ~od + ot + dt)[k]
  data.table(y, x = sub("_z$", "", x), ref, year = c(2018L, 2019L), b, se_w = sw, se_3 = s3) }
G <- CJ(y = c("net", "net_r", "emig", "emig_r"), x = paste0(c("dsalt", "dsalt17", "ddiff", "dlnntr"), "_z"), ref = c(2011L, 2017L))
R <- G[, run(y, x, ref), by = .(y, x, ref)][, -(1:3)]
R[, `:=`(t_w = b / se_w, t_3 = b / se_3, units = fifelse(grepl("_r$", y), "per 1,000 origin returns", "k households per dyad"))]
fwrite(R, file.path(OUT, "25_treatment_vs_design.csv"))
sink(file.path(OUT, "25_treatment_vs_design.txt"))
cat("Same regression, four standardised regressors (per SD of the 2017 cross-dyad distribution), two base years, two scalings; cells = 2019 coefficient (White t | three-way t).\n")
for (yy in c("net", "net_r", "emig", "emig_r")) { cat(sprintf("\n== %s (%s) ==\n", yy, R[y == yy, units[1]])); print(dcast(R[y == yy & year == 2019, .(x, ref, cell = sprintf("%+.3f (%.1f | %.1f)", b, t_w, t_3))], x ~ ref, value.var = "cell")) }
cat("\n2018 coefficients, net levels and rates:\n"); print(dcast(R[y %in% c("net", "net_r") & year == 2018, .(y, x, ref, cell = sprintf("%+.3f (%.1f | %.1f)", b, t_w, t_3))], y + x ~ ref, value.var = "cell"))
sink(); cat(readLines(file.path(OUT, "25_treatment_vs_design.txt")), sep = "\n")
