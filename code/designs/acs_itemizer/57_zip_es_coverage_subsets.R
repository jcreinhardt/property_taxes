# Script 56 with the treatment at the ZIP level (user, 2026-12-10: "I want the treatment computed at the zip code level, not county
# level"): ZIPs are the units, dN18_z = log((100 - tau_z,2018) / (100 - tau_z,2017)) from the ZIP rates of build/soi/26.
#   log y_zt = sum_{k != 2016} beta_k 1[t = k] x dN18_z + ZIP FE + year FE (or state x year, or county x year FE)
#   Outcomes (build/soi/27): log returns of the ZIP; log returns of the ZIP's $200k+ class, on ZIPs where that class has returns in all
#   12 years (a collapsed class is 0 and its returns sit in another class; validation/soi/03).
#   Samples: all ZIPs with dN18 and 2016 returns (without Florida and Texas); ZIPs whose main county (HUD ZIP-county crosswalk 2020Q4,
#   largest residential share) is in 56's subset (a) (ZIP-observed itemized state and local income tax deduction within 10% of the
#   county total in TY2017 and TY2018) or (b) (that deduction starred in no AGI class above $1 in the county files, TY2017-18).
#   TY2011-2022, ref 2016, weights = the ZIP's 2016 returns, SE clustered by state; pooled dN18 x (year >= 2018).
# Inputs: data/built/soi/zip_taxsim_rates.csv.gz, zip_panel.csv.gz, county_agi_excel.csv.gz, data/hud_zip_to_county_crosswalk.xlsx,
#   output/validation/soi/04_zip_vs_county_salt.csv.
# Outputs: output/designs/acs_itemizer/57_zip_es_coverage_subsets.{txt,csv}, figures/57_es_zip_coverage_subsets.{pdf,png}.
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2); library(readxl)})
REF <- 2016L; DROP <- c("FL", "TX"); YRS <- 2011:2022
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures")
qpdf <- function(filename, ...) grDevices::quartz(type = "pdf", file = filename, ...)
setFixest_nthreads(1)

R <- fread(file.path(DATA, "built/soi/zip_taxsim_rates.csv.gz"))
E <- dcast(R[year %in% 2017:2018], statefips + state + zip ~ year, value.var = "tau")[!is.na(`2017`) & !is.na(`2018`),
       .(statefips, state, zip, dN18 = log((100 - `2018`) / (100 - `2017`)))]
H <- as.data.table(read_excel(file.path(DATA, "hud_zip_to_county_crosswalk.xlsx")))[order(ZIP, -RES_RATIO, -TOT_RATIO)][, .SD[1], by = ZIP][, .(zip = as.integer(ZIP), cfips = as.integer(COUNTY))]
Z <- fread(file.path(DATA, "built/soi/zip_panel.csv.gz"))
TOT <- Z[, .(N1 = sum(N1)), by = .(year, statefips, zip)]
W <- TOT[year == 2016 & N1 > 0, .(statefips, zip, w16 = N1)]
P <- merge(merge(E, W, by = c("statefips", "zip")), H, by = "zip", all.x = TRUE)[!state %in% DROP]
P[, zid := statefips * 100000L + zip]

V <- fread(file.path(OUTPUT, "validation/soi/04_zip_vs_county_salt.csv"))[year %in% 2017:2018]
A <- V[, .(ok = .N == 2L & all(!is.na(share_a18425_pct) & share_a18425_pct >= 90 & share_a18425_pct <= 110)), by = cfips][ok == TRUE, cfips]
X <- fread(file.path(DATA, "built/soi/county_agi_excel.csv.gz"), select = c("year", "statefips", "countyfips", "agi_stub", "A18425"))[countyfips != 0 & year %in% 2017:2018 & agi_stub >= 2]
B <- X[, .(cens = any(is.na(A18425))), by = .(cfips = statefips * 1000L + countyfips)][cens == FALSE, cfips]

top_ok <- Z[agi_stub == 6L, .(ok = .N == length(YRS) & all(N1 > 0)), by = .(statefips, zip)][ok == TRUE, .(statefips, zip)]
D <- merge(TOT[, .(year, statefips, zip, l_ret = fifelse(N1 > 0, log(N1), NA_real_))],
           Z[agi_stub == 6L][top_ok, on = c("statefips", "zip"), nomatch = NULL][, .(year, statefips, zip, l_top = log(N1))], by = c("year", "statefips", "zip"), all.x = TRUE)
D <- merge(D, P[, .(statefips, zip, zid, state, cfips, dN18, w16)], by = c("statefips", "zip"))[, post := as.integer(year >= 2018L)]

SAMP <- list(all = P$zid, a = P[cfips %in% A, zid], b = P[cfips %in% B, zid])
SL <- c(all = "All ZIPs", a = "(a) ZIPs in counties with ZIP-observed deductions within 10%", b = "(b) ZIPs in counties with deductions censored in no AGI class")
SH <- rbindlist(lapply(names(SAMP), function(s) data.table(sample = SL[[s]], zips = length(SAMP[[s]]), pct_zips = 100 * length(SAMP[[s]]) / length(SAMP$all),
                                                          pct_returns_2016 = 100 * P[zid %in% SAMP[[s]], sum(w16)] / P[, sum(w16)],
                                                          zips_top_panel = uniqueN(D[zid %in% SAMP[[s]] & !is.na(l_top), zid]))))
FE <- c(zy = "zid + year", zsy = "zid + statefips^year", zcy = "zid + cfips^year")
FEL <- c(zy = "ZIP and year FE", zsy = "ZIP and state × year FE", zcy = "ZIP and county × year FE")
OC <- c(l_ret = "Log returns", l_top = "Log returns, AGI $200k or more")
RUN <- CJ(s = names(SAMP), v = names(OC), fe = names(FE))
one <- function(s, v, fe) { d <- D[zid %in% SAMP[[s]] & !is.na(get(v)) & (fe != "zcy" | !is.na(cfips))]
  m <- feols(as.formula(sprintf("%s ~ i(year, dN18, ref = %d) | %s", v, REF, FE[[fe]])), d, weights = ~w16, cluster = ~statefips, notes = FALSE, warn = FALSE)
  ct <- as.data.table(coeftable(m), keep.rownames = "t")[, .(year = as.integer(sub("year::(\\d+):.*", "\\1", t)), b = Estimate, se = `Std. Error`)]
  pre <- tryCatch(wald(m, keep = "year::(201[1-5]|2017)", print = FALSE), error = function(e) NULL)
  mp <- feols(as.formula(sprintf("%s ~ dN18:post | %s", v, FE[[fe]])), d, weights = ~w16, cluster = ~statefips, notes = FALSE, warn = FALSE)
  list(es = rbind(ct, data.table(year = REF, b = 0, se = 0))[order(year)][, `:=`(sample = s, outcome = v, fe = fe)],
       pl = data.table(sample = s, outcome = v, fe = fe, b = coef(mp)[[1]], se = se(mp)[[1]], zips = uniqueN(d$zid), pre_p = if (is.list(pre)) pre$p else NA_real_)) }
RES <- parallel::mclapply(seq_len(nrow(RUN)), function(i) tryCatch(one(RUN$s[i], RUN$v[i], RUN$fe[i]), error = function(e) conditionMessage(e)), mc.cores = as.integer(Sys.getenv("NCORE", "9")))
bad <- which(!sapply(RES, is.list)); if (length(bad)) { print(RUN[bad]); print(unique(unlist(RES[bad]))); stop("regressions failed") }
ES <- rbindlist(lapply(RES, `[[`, "es"))[, `:=`(lo = b - 1.96 * se, hi = b + 1.96 * se)]; PL <- rbindlist(lapply(RES, `[[`, "pl"))
fwrite(rbind(PL[, .(type = "pooled", sample = SL[sample], outcome = OC[outcome], fe = FE[fe], year = NA_integer_, b, se, zips, pre_p)],
             ES[, .(type = "event study", sample = SL[sample], outcome = OC[outcome], fe = FE[fe], year, b, se, zips = NA_integer_, pre_p = NA_real_)]),
       file.path(OUT, "57_zip_es_coverage_subsets.csv"))

st <- function(b, se) sprintf("%+.2f (%.2f)%s", b, se, fifelse(abs(b / se) > 2.576, "***", fifelse(abs(b / se) > 1.96, "**", fifelse(abs(b / se) > 1.645, "*", ""))))
sink(file.path(OUT, "57_zip_es_coverage_subsets.txt"), split = TRUE)
cat(sprintf("ZIP-level event studies on the ZIP's dN18 (build/soi/26), TY2011-2022, ref %d, without %s, 2016-return weights, SE by state\n\nShares of the ZIP sample:\n", REF, paste(DROP, collapse = " and ")))
print(SH[, lapply(.SD, function(x) if (is.numeric(x)) round(x, 1) else x)])
cat(sprintf("ZIPs without a main county in the crosswalk (not in (a) / (b), not in the county x year FE models): %d\n", P[is.na(cfips), .N]))
cat("\nPooled: coefficient on dN18 x (year >= 2018); pre-period Wald p (2011-15, 2017)\n")
print(dcast(PL[, .(outcome = OC[outcome], fe = factor(FEL[fe], FEL), sample = factor(SL[sample], SL), v = sprintf("%s p %.2f", st(b, se), pre_p))], outcome + fe ~ sample, value.var = "v"))
for (s in names(SAMP)) { cat(sprintf("\nEvent study, %s\n", SL[[s]]))
  print(dcast(ES[sample == s & year != REF, .(outcome = OC[outcome], fe = factor(FEL[fe], FEL), year, v = sprintf("%+.2f (%.2f)", b, se))], outcome + fe ~ year, value.var = "v")) }
sink()

pd <- position_dodge(width = 0.45)
lab <- setNames(sprintf("%s: %s ZIPs, %.0f%% of 2016 returns", SL, format(SH$zips, big.mark = ","), SH$pct_returns_2016), names(SL))
g <- ES[, `:=`(smp = factor(lab[sample], lab), panel = factor(OC[outcome], OC), fel = factor(FEL[fe], FEL))]
p <- ggplot(g, aes(year, b, colour = smp)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey50") +
  geom_errorbar(aes(ymin = lo, ymax = hi), width = 0, linewidth = 0.45, position = pd) + geom_line(linewidth = 0.55, position = pd) + geom_point(size = 1.2, position = pd) +
  facet_grid(fel ~ panel, scales = "free_y") + scale_x_continuous(breaks = seq(2012, 2022, 2L)) +
  scale_colour_manual(values = setNames(c("grey45", "#2166ac", "#ef8a62"), lab), name = NULL) + guides(colour = guide_legend(ncol = 1)) +
  labs(x = "Tax year", y = NULL, title = "ZIP event studies on the ZIP's 2017–18 change in the net-of-tax rate, all ZIPs and well-measured counties",
       subtitle = "Log outcome on ZIP fixed effects, year, state × year or county × year fixed effects, and year × the ZIP's log change in the net-of-tax rate (SOI ZIP files through\nthe county procedure), TY2017 to TY2018; elasticity, 2016 = 0. Without Florida and Texas. $200k+: ZIPs where that class has returns in all years. (a), (b): ZIPs whose main\ncounty has ZIP-observed deductions within 10% of the county total / deductions censored in no AGI class, TY2017-18. Weighted by 2016 returns. Bars: 95% CI, by state.") +
  theme_ptax(9) + theme(plot.subtitle = element_text(size = 7), legend.position = "bottom")
ggsave(file.path(FIG, "57_es_zip_coverage_subsets.pdf"), p, width = 9.6, height = 7.6, bg = "white", device = qpdf)
ggsave(file.path(FIG, "57_es_zip_coverage_subsets.png"), p, width = 9.6, height = 7.6, dpi = 200, bg = "white")
