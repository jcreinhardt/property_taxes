# Slide figure: event study of the migration regression in the Moretti & Wilson (2017) form (designs/acs_itemizer/31 SOI, 32 ACS;
# text/reports/2026-11-09_salt_cap_migration_elasticities.md, "Revision"). Redrawn from the saved outputs; nothing re-estimated.
#   log(P_odt / P_oot) = sum_{k != 2017} eta_k 1[t = k] x_od + pair FE + year FE,  x_od = dln(1 - tau_d) - dln(1 - tau_o) from the cap,
#   three-way clustered SE (pair, origin-year, destination-year), all dyads. Each eta_k is converted to the per-year stock
#   elasticity dlnN / dln(1 - tau) = eta_k (1 - P) x out-rate, with P and the out-rate of the Post regression in the same files
#   (SOI 0.0017 / 0.0284; ACS 0.0015 / 0.0244). SOI years are Diop & Green labels 2011-19 (file t/t+1; the 2020 files are COVID
#   and excluded); ACS year = survey year - 1, so 2011-16, 2018, 2020 (the 2020 ACS is unusable: no 2019).
# Inputs: output/designs/acs_itemizer/31_mw_logodds.{txt,csv}, 32_mw_logodds_acs.{txt,csv} (copied from the acs_itemizer branch).
# Outputs: text/slides/figures/migration_es.{csv,pdf} (5.8 x 2.0 in, transparent; SOI red, ACS blue, offset 0.3 year).
suppressPackageStartupMessages({library(data.table); library(ggplot2)})
source("code/R/paths.R")
IN <- file.path(OUTPUT, "designs/acs_itemizer"); FIG <- file.path(ROOT, "text/slides/figures"); BASE <- 2017
parse_es <- function(line) { m <- regmatches(line, gregexpr("(\\d{4}) ([+-][0-9.]+) \\(([0-9.]+)\\)", line))[[1]]
  rbindlist(lapply(m, \(s) { v <- regmatches(s, regexec("(\\d{4}) ([+-][0-9.]+) \\(([0-9.]+)\\)", s))[[1]]; data.table(year = as.integer(v[2]), b = as.numeric(v[3]), se = as.numeric(v[4])) })) }
l31 <- readLines(file.path(IN, "31_mw_logodds.txt")); l32 <- readLines(file.path(IN, "32_mw_logodds_acs.txt"))
soi <- parse_es(sub("all dyads", "", l31[grep("^Event study", l31) + 1])); acs <- parse_es(l32[grep("^Event study", l32)])
# 2026-11-10: (i) the SOI event study extended to labels 2020-21 (files 2020/21 and 2021/22, the COVID files), re-estimated with script 31's
# specification on t <= 2021 when RERUN=1 (needs data/); saved to output/designs/acs_itemizer/31b_mw_logodds_es2020.csv and read
# from there otherwise. (ii) ACS points are labelled by survey year (= their year + 1), so the ACS base year is survey 2018.
F20 <- file.path(IN, "31b_mw_logodds_es2020.csv")
if (Sys.getenv("RERUN") == "1") { suppressPackageStartupMessages(library(fixest))
  D <- fread(file.path(DATA, "built/soi/dg_dyad_panel_soi.csv"))[t <= 2021]; sp <- fread(file.path(DATA, "built/exposure/soi_state_salt_panel.csv"))
  W <- fread(file.path(IN, "12_rates_states.csv"))[, .(fips, T = log(1 - tau_2018 / 100) - log(1 - tau_2017 / 100))]
  D <- merge(D, sp[, .(o = fips, t = ty, N_o = n1)], by = c("o", "t")); D <- merge(D, W[, .(o = fips, T_o = T)], by = "o"); D <- merge(D, W[, .(d = fips, T_d = T)], by = "d")
  D[, out_all := sum(pmax(n1, 0)), by = .(o, t)][, `:=`(lo = suppressWarnings(log(n1 / (N_o - out_all))), x = T_d - T_o, od = paste(o, d), ot = paste(o, t), dt = paste(d, t))]
  D <- D[n1 > 0]; m <- feols(lo ~ i(t, x, ref = 2017) | od + t, D, vcov = ~od + ot + dt); k <- grep("^t::", names(coef(m)))
  fwrite(data.table(year = as.integer(sub("t::(\\d+):x", "\\1", names(coef(m))[k])), b = coef(m)[k], se = se(m)[k], n = nobs(m)), F20) }
if (file.exists(F20)) soi <- fread(F20)[, .(year, b, se)]
acs[, year := year + 1L]
# 2026-11-10 (ii'): the ACS event study re-estimated with base survey year 2017 (script 32's construction, ref t = 2016), so both
# sources are centred on 2017; saved to output/designs/acs_itemizer/32b_mw_logodds_acs_es_base2017.csv (year = survey year).
F32 <- file.path(IN, "32b_mw_logodds_acs_es_base2017.csv")
if (Sys.getenv("RERUN") == "1") { source("code/R/db.R")
  h <- as.data.table(dq(sprintf("SELECT year, hhwt, statefip, migrate1, migplac1 FROM read_parquet('%s') WHERE year <> 2020 AND migrate1 BETWEEN 0 AND 3 AND NOT (migrate1 = 3 AND migplac1 > 56)", file.path(DATA, "built/acs_itemizer/heads_hyp.parquet"))))
  W2 <- fread(file.path(IN, "12_rates_states.csv"))[, .(fips, T = log(1 - tau_2018 / 100) - log(1 - tau_2017 / 100))]; st50 <- setdiff(W2$fips, 11)
  h[, `:=`(o = fifelse(migrate1 == 3L, migplac1, statefip), t = year - 1L)]; h <- h[o %in% st50]
  N <- h[, .(N_o = sum(hhwt), out_all = sum(hhwt * (migrate1 == 3L & statefip %in% st50 & statefip != o))), by = .(o, t)]
  fl <- h[migrate1 == 3L & statefip %in% st50 & statefip != o, .(f = sum(hhwt)), by = .(o, d = statefip, t)]
  DA <- merge(CJ(o = st50, d = st50, t = sort(unique(h$t)))[o != d], fl, by = c("o", "d", "t"), all.x = TRUE)[is.na(f), f := 0]; DA <- merge(DA, N, by = c("o", "t"))
  DA <- merge(DA, W2[, .(o = fips, T_o = T)], by = "o"); DA <- merge(DA, W2[, .(d = fips, T_d = T)], by = "d"); DA <- DA[f > 0]
  DA[, `:=`(lo = log(f / (N_o - out_all)), x = T_d - T_o, od = paste(o, d), ot = paste(o, t), dt = paste(d, t))]
  ma <- feols(lo ~ i(t, x, ref = 2016) | od + t, DA, vcov = ~od + ot + dt); ka <- grep("^t::", names(coef(ma)))
  fwrite(data.table(year = as.integer(sub("t::(\\d+):x", "\\1", names(coef(ma))[ka])) + 1L, b = coef(ma)[ka], se = se(ma)[ka], n = nobs(ma)), F32) }
if (file.exists(F32)) acs <- fread(F32)[, .(year, b, se)]
k31 <- fread(file.path(IN, "31_mw_logodds.csv"))[sample == "all dyads" & ctrl == "pair + year FE", (1 - P) * out_rate]
k32 <- fread(file.path(IN, "32_mw_logodds_acs.csv"))[1, (1 - P) * out_rate]
R <- rbind(soi[, `:=`(source = "soi", k = k31)], acs[, `:=`(source = "acs", k = k32)])
R <- rbind(R, data.table(year = c(BASE, BASE), b = 0, se = 0, source = c("soi", "acs"), k = c(k31, k32)))[order(source, year)]
R[, base := year == BASE]
R[, `:=`(eps = k * b, eps_se = k * se)]
R <- R[year >= 2012]                                                              # the figure starts in 2012 (2026-11-10)
fwrite(R[, .(source, year, eta = b, eta_se = se, eps = round(eps, 4), eps_se = round(eps_se, 4))], file.path(FIG, "migration_es.csv"))
print(R[, .(source, year, eta = sprintf("%+.2f (%.2f)", b, se), eps = sprintf("%+.3f (%.3f)", eps, eps_se))], row.names = FALSE)
COLS <- c(soi = "#B2182B", acs = "#2166AC"); OFF <- c(soi = -.15, acs = .15); LAB <- c(soi = "IRS SOI returns", acs = "ACS households")
R[, x := year + OFF[source]]
R[, `:=`(eps = b, eps_se = se)]                                                   # 2026-11-10: the axis shows the log odds coefficient itself
YL <- ceiling(R[, max(abs(eps) + 1.96 * eps_se)] / 2) * 2; YL <- c(-YL, YL); XL <- range(R$year) + c(-.6, .6)
for (st in 1:2) { CC <- COLS; LC <- "grey20"; if (st == 1) { CC[["acs"]] <- NA; LC <- NA }   # step 1: SOI only, same axes
g <- ggplot(R, aes(x, eps, colour = source)) +
  geom_hline(yintercept = 0, colour = "grey55", linewidth = .4) +
  geom_vline(xintercept = BASE + .5, linetype = "dashed", colour = "grey55", linewidth = .4) +
  geom_errorbar(data = R[base == FALSE], aes(ymin = eps - 1.96 * eps_se, ymax = eps + 1.96 * eps_se), width = 0, linewidth = .45) +
  geom_point(size = 1.6) +
  annotate("point", x = XL[1] + .25, y = YL[2] * .88, size = 1.6, colour = COLS[["soi"]]) +
  annotate("text", x = XL[1] + .45, y = YL[2] * .88, label = LAB[["soi"]], hjust = 0, vjust = .5, size = 11 / .pt, colour = "grey20") +
  annotate("point", x = XL[1] + 3.0, y = YL[2] * .88, size = 1.6, colour = CC[["acs"]]) +
  annotate("text", x = XL[1] + 3.2, y = YL[2] * .88, label = LAB[["acs"]], hjust = 0, vjust = .5, size = 11 / .pt, colour = LC) +
  scale_colour_manual(values = CC, guide = "none", na.value = NA) +
  scale_x_continuous(limits = XL, breaks = seq(min(R$year), max(R$year)), expand = expansion(mult = 0)) +
  scale_y_continuous(limits = YL, expand = expansion(mult = 0)) +
  labs(x = NULL, y = "log odds ratio") + theme_ptax(base_size = 11) +
  theme(legend.position = "none", plot.margin = margin(4, 6, 2, 2),
        plot.background = element_rect(fill = "transparent", colour = NA), panel.background = element_rect(fill = "transparent", colour = NA)) +
  theme(axis.line = element_line(colour = "grey30", linewidth = .3), axis.ticks = element_line(colour = "grey30", linewidth = .3), panel.grid.major.x = element_blank(), panel.grid.minor = element_blank())
ggsave(file.path(FIG, if (st == 1) "migration_es_1.pdf" else "migration_es.pdf"), g, width = 5.8, height = 2.0, units = "in", bg = "transparent") }

# ---- backup: AGI of movers (designs/acs_itemizer/37) -----------------------------------------------------------------------------
# log AGI per out-migrating return on (dR_o - dR_d) x year, ref 2017, pair + year FE, three-way SE, all SOI dyads; per pp of the
# differential in the post-itemisation state income tax rate change. Plotted in % (100 x b).
A <- fread(file.path(IN, "37_other_outcomes.csv"))[src == "SOI" & y == "lagi_pr" & treat == "ddiff" & grepl("^es", spec)]
A <- rbind(A[, .(year = as.integer(sub("es", "", spec)), b = 100 * b, se = 100 * se)], data.table(year = BASE, b = 0, se = 0))[order(year)]
fwrite(A, file.path(FIG, "migration_es_agi.csv"))
ya <- ceiling(A[, max(abs(b) + 1.96 * se)])
ga <- ggplot(A, aes(year, b)) + geom_hline(yintercept = 0, colour = "grey55", linewidth = .4) +
  geom_vline(xintercept = BASE + .5, linetype = "dashed", colour = "grey55", linewidth = .4) +
  geom_errorbar(data = A[year != BASE], aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se), width = 0, linewidth = .45, colour = fifelse(A[year != BASE]$year > BASE, "#B2182B", "#8C8C8C")) +
  geom_point(size = 1.6, colour = fifelse(A$year > BASE, "#B2182B", "#8C8C8C")) +
  scale_x_continuous(breaks = seq(min(A$year), max(A$year))) + scale_y_continuous(limits = c(-ya, ya)) +
  labs(x = NULL, y = "% AGI per mover, vs 2017") + theme_ptax(base_size = 11) +
  theme(legend.position = "none", plot.margin = margin(4, 6, 2, 2),
        plot.background = element_rect(fill = "transparent", colour = NA), panel.background = element_rect(fill = "transparent", colour = NA),
        axis.line = element_line(colour = "grey30", linewidth = .3), axis.ticks = element_line(colour = "grey30", linewidth = .3), panel.grid.major.x = element_blank(), panel.grid.minor = element_blank())
ggsave(file.path(FIG, "migration_es_agi.pdf"), ga, width = 5.8, height = 2.0, units = "in", bg = "transparent")

# ---- rates version (2026-11-10): movers per 1,000 origin returns, the specification of designs/acs_itemizer/18 as an event study ----
#   1000 x flow_odt / returns_ot = b0 x_od + sum_{k != base} b_k 1[t = k] x_od + theta NoSalesTax_d + X_ot' phi_o + X_dt' phi_d + pair FE + year FE,
#   x_od = 100 x [dln(1 - tau_d) - dln(1 - tau_o)] (log points; positive = the origin's net-of-tax rate fell relative to the
#   destination's), Diop & Green controls, three-way clustered SE. SOI labels 2011-21; ACS year = survey year (their t + 1), base
#   survey 2017. Re-estimated with RERUN=1 (needs data/); otherwise read from output/designs/acs_itemizer/18b_rates_es.csv.
FR <- file.path(IN, "18b_rates_es.csv")
if (Sys.getenv("RERUN") == "1") { suppressPackageStartupMessages(library(fixest))
  XV <- c("pc_income", "pop", "hpi", "dhpi", "unemp", "gdp_growth"); X <- paste(c(paste0(XV, "_o"), paste0(XV, "_d")), collapse = " + ")
  sp <- fread(file.path(DATA, "built/exposure/soi_state_salt_panel.csv"))
  W <- fread(file.path(IN, "12_rates_states.csv"))[, .(fips, T = 100 * (log(1 - tau_2018 / 100) - log(1 - tau_2017 / 100)))]
  P <- list(soi = fread(file.path(DATA, "built/soi/dg_dyad_panel_soi.csv"))[t <= 2021], acs = fread(file.path(DATA, "built/soi/dg_dyad_panel_acs.csv")))
  RR <- rbindlist(lapply(names(P), \(nm) { d <- merge(P[[nm]], sp[, .(o = fips, t = ty, N_o = n1)], by = c("o", "t"))
    d <- merge(d, W[, .(o = fips, T_o = T)], by = "o"); d <- merge(d, W[, .(d = fips, T_d = T)], by = "d")
    d[, `:=`(emig_r = 1e3 * n1 / N_o, x = T_d - T_o, od = paste(o, d), ot = paste(o, t), dt = paste(d, t))]
    ref <- if (nm == "acs") 2016 else 2017                                              # ACS: their t = survey year - 1, so base survey 2017
    m <- feols(as.formula(sprintf("emig_r ~ i(t, x, ref = %d) + %s | od + t", ref, X)), d, vcov = ~od + ot + dt)   # pair + year FE (2026-11-10; was origin + year); k <- grep("^t::", names(coef(m)))
    data.table(source = nm, year = as.integer(sub("t::(\\d+):x", "\\1", names(coef(m))[k])), b = coef(m)[k], se = se(m)[k], n = nobs(m)) }))
  fwrite(RR, FR) }
RR <- fread(FR); RR[source == "acs", year := year + 1L]
RR <- rbind(RR[, .(source, year, b, se)], data.table(source = c("soi", "acs"), year = c(BASE, BASE), b = 0, se = 0))[year >= 2012][order(source, year)]
# 2026-11-10: rescaled to dlogN / dlog(1 - tau): outcome as a share of origin returns (/ 1,000), regressor in log units (x 100),
# so each coefficient is b / 10. Per destination pair; an origin has 49 destinations.
RR[, `:=`(b = b / 10, se = se / 10)]
RR[, `:=`(base = year == BASE, x = year + OFF[source])]

fwrite(RR[, .(source, year, b = round(b, 6), se = round(se, 6))], file.path(FIG, "migration_es_rates.csv"))
YR <- ceiling(RR[, max(abs(b) + 1.96 * se)] * 200) / 200; XR <- range(RR$year) + c(-.6, .6)
for (st in 1:2) { CC <- COLS; LC <- "grey20"; if (st == 1) { CC[["acs"]] <- NA; LC <- NA }   # step 1: SOI only, same axes
gr <- ggplot(RR, aes(x, b, colour = source)) + geom_hline(yintercept = 0, colour = "grey55", linewidth = .4) +
  geom_vline(xintercept = BASE + .5, linetype = "dashed", colour = "grey55", linewidth = .4) +
  geom_errorbar(data = RR[base == FALSE], aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se), width = 0, linewidth = .45) + geom_point(size = 1.6) +
  annotate("point", x = XR[1] + .25, y = YR * .88, size = 1.6, colour = COLS[["soi"]]) +
  annotate("text", x = XR[1] + .45, y = YR * .88, label = LAB[["soi"]], hjust = 0, vjust = .5, size = 11 / .pt, colour = "grey20") +
  annotate("point", x = XR[1] + 3.0, y = YR * .88, size = 1.6, colour = CC[["acs"]]) +
  annotate("text", x = XR[1] + 3.2, y = YR * .88, label = LAB[["acs"]], hjust = 0, vjust = .5, size = 11 / .pt, colour = LC) +
  scale_colour_manual(values = CC, guide = "none", na.value = NA) + scale_x_continuous(limits = XR, breaks = seq(min(RR$year), max(RR$year)), expand = expansion(mult = 0)) +
  scale_y_continuous(limits = c(-YR, YR), expand = expansion(mult = 0)) + labs(x = NULL, y = expression(dlogN / dlog(1 - tau))) + theme_ptax(base_size = 11) +
  theme(legend.position = "none", plot.margin = margin(4, 6, 2, 2),
        plot.background = element_rect(fill = "transparent", colour = NA), panel.background = element_rect(fill = "transparent", colour = NA),
        axis.line = element_line(colour = "grey30", linewidth = .3), axis.ticks = element_line(colour = "grey30", linewidth = .3), panel.grid.major.x = element_blank(), panel.grid.minor = element_blank())
ggsave(file.path(FIG, if (st == 1) "migration_es_rates_1.pdf" else "migration_es_rates.pdf"), gr, width = 5.8, height = 2.0, units = "in", bg = "transparent") }

# ---- backup: ACS heterogeneity of the log-odds response (designs/acs_itemizer/41, copied csv) ---------------------------------------
# Flow elasticity el = b / 0.0125 with 95% CI by sample split; Post (2018, 2020) x rate-change differential, pair + year FE,
# Diop & Green controls, three-way clustered SE. Redrawn from the coefficients at slide size.
H <- fread(file.path(IN, "41_mw_heterogeneity_acs.csv"))
HL <- c("All origin-destination pairs" = "All state pairs", "Adjacent states" = "Adjacent states", "Non-adjacent states" = "Non-adjacent states",
        "Above median" = "Origin tax rate above median", "Below median" = "Origin tax rate below median",
        "< $100k" = "AGI below $100k", "$100-200k" = "AGI $100-200k", "$200-300k" = "AGI $200-300k", "$300-400k" = "AGI $300-400k",
        "$400-500k" = "AGI $400-500k", "$500k and above" = "AGI $500k and above", "Under 65" = "Head under 65", "65 and older" = "Head 65 and older",
        "Owner" = "Owners", "Renter" = "Renters")
stopifnot(all(H$group %in% names(HL)))
H[, `:=`(lab = factor(HL[group], rev(unname(HL))), all = split == "All states")]
gh <- ggplot(H, aes(el, lab, colour = all)) + geom_vline(xintercept = 0, colour = "grey55", linewidth = .4) +
  geom_errorbar(aes(xmin = el_lo, xmax = el_hi), width = 0, linewidth = .45, orientation = "y") + geom_point(size = 1.5) +
  scale_colour_manual(values = c(`TRUE` = "#B2182B", `FALSE` = "#8C8C8C"), guide = "none") +
  labs(x = "flow elasticity (95% CI)", y = NULL) + theme_ptax(base_size = 9) +
  theme(legend.position = "none", panel.grid.major.y = element_blank(), panel.grid.minor = element_blank(), plot.margin = margin(4, 6, 2, 2),
        axis.line.x = element_line(colour = "grey30", linewidth = .3), axis.ticks.x = element_line(colour = "grey30", linewidth = .3),
        plot.background = element_rect(fill = "transparent", colour = NA), panel.background = element_rect(fill = "transparent", colour = NA))
ggsave(file.path(FIG, "acs_mw_heterogeneity.pdf"), gh, width = 5.0, height = 2.6, units = "in", bg = "transparent")
