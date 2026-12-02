# SOI benchmarks for the bill-rank SALT treatment (bouchet/salt_billrank17.R; agreed with the user 2026-11-05), ZIP by ZIP:
#  (a) property tax deducted: SOI real estate tax deducted (A18500, TY2017 and TY2018) vs the summed 2017 bills of the parcels
#      imputed as itemisers (top x_L of the ZIP's owner parcels by bill); also vs all owner parcels' bills.
#  (b) the cap: SOI deducted / before-cap state and local taxes in TY2018, A18460 / (A18425 + A18450 + A18500 + A18800), vs the
#      imputed sum of min($10k, SIT + B) / sum of (SIT + B) over the 2018 itemisers (no sales tax in the imputation).
#  (c) state income tax: SOI A18425 / N18425 (TY2018, before the cap) vs the imputed mean SIT of the 2018 itemisers.
# ZIPs whose border-sample owner parcels cover 80-125% of the ACS owner households (the sample cuts ZIPs at its edge and the
# owner flag misses owners) are compared; the counts of all others are reported.
# Input: data/built/exposure/billrank_zip.csv (Bouchet ~/ptax_explore/salt17/out/billrank_zip.csv), SOI ZIP files.
# Output: output/build/exposure/14_billrank_soi_benchmark*.csv, figures/14_billrank_soi_benchmark.png
suppressPackageStartupMessages({library(data.table); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("build/exposure")
z <- fread(file.path(DATA, "built/exposure/billrank_zip.csv"), colClasses = c(zip = "character"))
soi <- function(y) { x <- fread(file.path(DATA, sprintf("SOI/zipcode_returns_w_agi/%02dzpallagi.csv", y %% 100))); setnames(x, tolower(names(x)))
  x <- x[zipcode > 0 & zipcode != 99999]; x[, a18460 := if ("a18460" %in% names(x)) a18460 else NA_real_]
  x[, .(n_re = sum(n18500), a_re = sum(a18500) * 1000, a_inc = sum(a18425) * 1000, n_inc = sum(n18425), a_pre = sum(a18425 + a18450 + a18500 + a18800) * 1000, a_ltd = sum(a18460) * 1000),
    by = .(zip = sprintf("%05d", zipcode))][, year := y] }
s <- dcast(rbind(soi(2017), soi(2018)), zip ~ year, value.var = c("n_re", "a_re", "a_inc", "n_inc", "a_pre", "a_ltd"))
d <- merge(z, s, by = "zip")[, cover := parcels / owners]
cat("ZIPs:", nrow(d), "| coverage (owner parcels / ACS owners) p10/50/90:", round(quantile(d$cover, c(.1, .5, .9), na.rm = TRUE), 2), "| compared (0.8-1.25):", d[cover >= 0.8 & cover <= 1.25, .N], "\n")
d[, `:=`(r_re17 = a_re_2017 / sumB_I17, r_re18 = a_re_2018 / sumB_I18, r_all17 = a_re_2017 / sumB, cap_soi = a_ltd_2018 / a_pre_2018, cap_imp = salt_ded18 / salt_pre18,
         sit_soi = a_inc_2018 / n_inc_2018, sit_imp = sit18 / n_I18)]
cmp <- d[cover >= 0.8 & cover <= 1.25]
agg <- function(x) x[, .(zips = .N, parcels = sum(parcels), soi_re17_over_itemisers_bills = sum(a_re_2017) / sum(sumB_I17), soi_re17_over_all_bills = sum(a_re_2017) / sum(sumB),
  itemisers_dollar_share17 = sum(sumB_I17) / sum(sumB), soi_re18_over_itemisers_bills = sum(a_re_2018) / sum(sumB_I18[n_I18 > 0 | a_re_2018 > 0]),
  cap_ratio_soi = sum(a_ltd_2018) / sum(a_pre_2018), cap_ratio_imputed = sum(salt_ded18) / sum(salt_pre18),
  sit_per_return_soi = sum(a_inc_2018) / sum(n_inc_2018), sit_per_itemiser_imputed = sum(sit18) / sum(n_I18))]
A <- rbind(agg(cmp)[, st := "ALL"], cmp[, agg(.SD), by = st], fill = TRUE)[order(st != "ALL", st)]
fwrite(A, file.path(OUT, "14_billrank_soi_benchmark_by_state.csv")); options(width = 250)
print(A[, lapply(.SD, function(v) if (is.numeric(v)) round(v, 3) else v)], nrows = 60)
cat("ZIP-level correlations (compared ZIPs, weighted by parcels): property tax deducted 2017 SOI vs imputed", round(cmp[, cov.wt(cbind(log(a_re_2017 + 1), log(sumB_I17 + 1)), parcels, cor = TRUE)$cor[1, 2]], 3),
    "| cap ratio", round(cmp[is.finite(cap_soi) & is.finite(cap_imp), cov.wt(cbind(cap_soi, cap_imp), parcels, cor = TRUE)$cor[1, 2]], 3), "\n")
fwrite(d[, .(zip, st, parcels, owners, cover, x17, x18, a_re_2017, sumB_I17, sumB, a_re_2018, sumB_I18, cap_soi, cap_imp, sit_soi, sit_imp)], file.path(OUT, "14_billrank_soi_benchmark_zip.csv"))
p <- rbind(cmp[, .(panel = "real estate tax deducted 2017 ($m)", soi = a_re_2017 / 1e6, imputed = sumB_I17 / 1e6, parcels)],
           cmp[, .(panel = "real estate tax deducted 2018, before the cap ($m)", soi = a_re_2018 / 1e6, imputed = sumB_I18 / 1e6, parcels)],
           cmp[is.finite(cap_soi) & is.finite(cap_imp), .(panel = "2018 deducted / before-cap state and local taxes", soi = cap_soi, imputed = cap_imp, parcels)])
g <- ggplot(p, aes(imputed, soi)) + geom_point(aes(size = parcels), alpha = 0.25, colour = "#2166ac", stroke = 0) + geom_abline(slope = 1, intercept = 0, colour = "grey40", linetype = 2) +
  facet_wrap(~panel, scales = "free", ncol = 3) + scale_size_area(max_size = 2.5, guide = "none") + theme_minimal(base_size = 9) +
  labs(x = "imputed (top x of the ZIP's owner parcels by 2017 bill; SIT from the state grid at the rank-matched income)", y = "SOI ZIP file",
       title = "Bill-rank itemisation vs SOI, border-sample ZIPs whose owner parcels cover 80-125% of ACS owners", subtitle = "dashed: 45-degree line")
ggsave(file.path(OUT, "figures/14_billrank_soi_benchmark.png"), g, width = 11, height = 4, dpi = 150, bg = "white")
cat("done\n")
