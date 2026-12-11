# How much of a county's itemized state and local income tax deduction (A18425) is observed in the SOI ZIP files? (user,
# 2026-12-10: compare county totals, histogram over counties; the 'other' ZIP 99999 dropped.)
#   ZIP amounts: ZIP totals (zpallnoagi; ZIP 0 and 99999 dropped), allocated to counties with the HUD ZIP-county crosswalk 2020Q4 by
#   residential ratio (total ratio for ZIPs without residential addresses), ratios normalised to 1 per ZIP; ZIPs not in the
#   crosswalk are unallocated (share of the amount reported).
#   County totals: county files (build/soi/19), county total row (agi_stub 0).
#   share_c = 100 x allocated ZIP amount / county total, per county-year; the same for returns (N1) as a reference.
#   TY2011-2022; Connecticut's counties become planning regions in the 2021-22 county files and leave those years (crosswalk has the
#   old counties). Histogram for TY2017 and TY2018 (last year before and first year under the cap).
# Inputs: data/SOI/zipcode_returns/{yy}zpallnoagi.csv, data/built/soi/county_agi_excel.csv.gz, data/hud_zip_to_county_crosswalk.xlsx.
# Outputs: output/validation/soi/04_zip_vs_county_salt.{txt,csv}, figures/04_zip_vs_county_salt_hist.{pdf,png}.
suppressPackageStartupMessages({library(data.table); library(ggplot2); library(readxl)})
source("code/R/paths.R"); OUT <- out_dir("validation/soi"); FIG <- out_dir("validation/soi/figures")
qpdf <- function(filename, ...) grDevices::quartz(type = "pdf", file = filename, ...)
YRS <- 2011:2022; PLOT <- c(2017L, 2018L)

H <- as.data.table(read_excel(file.path(DATA, "hud_zip_to_county_crosswalk.xlsx")))[, .(zip = as.integer(ZIP), cfips = as.integer(COUNTY), RES_RATIO, TOT_RATIO)]
H[, r := if (sum(RES_RATIO) > 0) RES_RATIO / sum(RES_RATIO) else TOT_RATIO / sum(TOT_RATIO), by = zip]
H <- H[is.finite(r) & r > 0, .(zip, cfips, r)]
Z <- rbindlist(lapply(YRS, function(y) { d <- fread(file.path(DATA, sprintf("SOI/zipcode_returns/%02dzpallnoagi.csv", y %% 100))); setnames(d, toupper(names(d)))
  d[!ZIPCODE %in% c(0L, 99999L), .(year = y, statefips = as.integer(STATEFIPS), zip = as.integer(ZIPCODE), n1 = as.numeric(N1), a = as.numeric(A18425))] }))
UN <- Z[, .(unalloc_pct = 100 * sum(a[!zip %in% H$zip], na.rm = TRUE) / sum(a, na.rm = TRUE), zips_unalloc = sum(!zip %in% H$zip)), by = year]
ZC <- merge(Z, H, by = "zip", allow.cartesian = TRUE)[, .(zip_a = sum(a * r, na.rm = TRUE), zip_n1 = sum(n1 * r, na.rm = TRUE)), by = .(year, cfips)]
C <- fread(file.path(DATA, "built/soi/county_agi_excel.csv.gz"), select = c("year", "statefips", "state", "countyfips", "agi_stub", "N1", "A18425"))[agi_stub == 0 & countyfips != 0 & year %in% YRS]
C <- C[, .(year, state, cfips = statefips * 1000L + countyfips, cty_n1 = as.numeric(N1), cty_a = as.numeric(A18425))]
M <- merge(C, ZC, by = c("year", "cfips"), all.x = TRUE)[, `:=`(zip_a = fcoalesce(zip_a, 0), zip_n1 = fcoalesce(zip_n1, 0))]
M <- M[!(state == "CT" & year >= 2021)]
M[, `:=`(share = fifelse(cty_a > 0, 100 * zip_a / cty_a, NA_real_), share_n1 = 100 * zip_n1 / cty_n1)]
sz <- M[year == 2017, .(cfips, size = cut(cty_n1, quantile(cty_n1, 0:5 / 5), include.lowest = TRUE, labels = paste0("Q", 1:5)))]
M <- merge(M, sz, by = "cfips", all.x = TRUE)
fwrite(M[order(year, cfips), .(year, state, cfips, county_returns = cty_n1, county_a18425 = cty_a, zip_alloc_returns = round(zip_n1, 1), zip_alloc_a18425 = round(zip_a, 1),
                               share_a18425_pct = round(share, 2), share_returns_pct = round(share_n1, 2))], file.path(OUT, "04_zip_vs_county_salt.csv"))

q <- function(x) as.list(round(quantile(x, c(.01, .1, .25, .5, .75, .9, .99), na.rm = TRUE), 1))
sink(file.path(OUT, "04_zip_vs_county_salt.txt"), split = TRUE)
cat("Itemized state and local income tax deduction (A18425): ZIP totals allocated to counties (HUD 2020Q4 residential ratios; ZIP 99999 dropped) / county-file total, %\n")
cat("ZIP amount not in the crosswalk (unallocated), % of the ZIP-file total:\n"); print(UN[, .(year, unalloc_pct = round(unalloc_pct, 2), zips_unalloc)])
cat("\nBy year: counties; national share (sum of allocated ZIP amounts / sum of county totals); distribution of the county share (%), quantiles; counties below 50 / 90 % and above 110 %\n")
print(M[!is.na(share), c(list(counties = .N, national = round(100 * sum(zip_a) / sum(cty_a), 1)), q(share),
                          list(lt50 = sum(share < 50), lt90 = sum(share < 90), gt110 = sum(share > 110))), by = year])
cat("\nReference, returns (N1): county share of returns observed in ZIPs, quantiles\n")
print(M[, c(list(counties = .N, national = round(100 * sum(zip_n1) / sum(cty_n1), 1)), q(share_n1)), by = year])
cat("\nTY2017 and TY2018 by county size (quintiles of 2017 returns): counties, median share, share of the quintile's deductions observed\n")
print(M[year %in% PLOT & !is.na(share), .(counties = .N, median_share = round(median(share), 1), pooled_share = round(100 * sum(zip_a) / sum(cty_a), 1),
                                          median_returns = median(cty_n1)), by = .(year, size)][order(year, size)])
sink()

g <- M[year %in% PLOT & !is.na(share)][, x := pmin(share, 150)]
nat <- g[, .(nat = 100 * sum(zip_a) / sum(cty_a), med = median(share), n = .N, over = sum(share > 150)), by = year]
p <- ggplot(g, aes(x)) + geom_histogram(binwidth = 2.5, boundary = 0, fill = "#2166ac", colour = "white", linewidth = 0.15) +
  geom_vline(xintercept = 100, colour = "grey30", linetype = 2) + facet_wrap(~year, nrow = 1) +
  geom_text(data = nat, aes(x = 2, y = Inf, label = sprintf("%d counties\nmedian %.1f%%\nall counties pooled %.1f%%\n> 150%% (in last bar): %d", n, med, nat, over)),
            hjust = 0, vjust = 1.2, size = 2.6, inherit.aes = FALSE) +
  scale_x_continuous(breaks = seq(0, 150, 25), labels = function(v) paste0(v, ifelse(v == 150, "+", ""))) +
  labs(x = "Share of the county's itemized state and local income tax deduction observed in its ZIPs (%)", y = "Counties",
       title = "How much of a county's itemized state and local income tax deduction the SOI ZIP files show",
       subtitle = "ZIP totals (A18425; 'other' ZIP 99999 dropped) allocated to counties by HUD residential ratios (2020Q4) / county-file total. Bars of 2.5 pp; dashed line: 100%.") +
  theme_ptax(9) + theme(plot.subtitle = element_text(size = 7))
ggsave(file.path(FIG, "04_zip_vs_county_salt_hist.pdf"), p, width = 9.6, height = 4.2, bg = "white", device = qpdf)
ggsave(file.path(FIG, "04_zip_vs_county_salt_hist.png"), p, width = 9.6, height = 4.2, dpi = 200, bg = "white")
