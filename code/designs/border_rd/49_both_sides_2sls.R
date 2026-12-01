# 2SLS of 44 (GAP=xabs) on both sides of the state line with the instrument of 48 (user, 2026-11-17).
#   Endogenous G_i = largest |own - neighbour| 2016 median effective rate among tracts in another state within 30 min by car, 0 if
#     none (pp; 44's xabs, now computed for high-side tracts too).
#   Instruments: Z = signed distance / 10 mi (low side negative, high side positive), high = 1(high-tax side), Zh = Z x high.
#   First stage (tracts, cross-section): G = b1 Z + b2 high + b3 Zh + pair FE, SE by county; joint F of all three and of the two
#     slopes; also G and the own 2016 rate on Z alone (signed distance without the side terms).
#   2SLS event study: y_it = sum_{t != 2017} beta_t (G_i x 1[t]) + unit FE + pair x year FE, instruments (Z, high, Zh) x 1[t];
#     SE by county; districts and counties take population-weighted instruments and G (nb_panels). F_own = joint Wald F of the
#     year's three instruments in the first stage of G x that year.
#   Samples: rural 45% pairs within 50 mi (44's rule, c22_low_side_metro_pairs, applied to both sides), and tract density cutoffs
#     (no pair rule): density < 500 / 1,000 / 2,000 / 5,000 per sq mi within 50 mi; density < 1,000 within 25 / 100 / 200 mi;
#     density < 5,000 within 25 mi.
# Outputs (output/designs/border_rd/): c60_both_sides_first_stage.csv, c60_both_sides_2sls.csv, c60_both_sides_2sls.txt,
#   figures/c60_both_sides_2sls_2000_50.png
suppressPackageStartupMessages({library(data.table); library(DBI); library(fixest); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/border_rd"); invisible(out_dir("designs/border_rd/figures")); REF <- 2017; TMIN <- 30
l <- readRDS(file.path(DATA, "built/geo/low_side_balance_tracts.rds"))[, side := "low"]
h <- readRDS(file.path(DATA, "built/geo/high_side_balance_tracts.rds"))[, side := "high"]
A <- rbind(l, h, fill = TRUE)[dist_mi < 200][, `:=`(dens = exp(ldens), high = as.integer(side == "high"), Z = fifelse(side == "low", -dist_mi / 10, dist_mi / 10))][, Zh := Z * high]
r16 <- readRDS(file.path(DATA, "built/corelogic/tract_year.rds"))[y == 2016 & n >= 50 & is.finite(eff50), .(tract, r = 100 * eff50)]
con <- db_mem(); duckdb::duckdb_register(con, "r", r16); duckdb::duckdb_register(con, "s", A[, .(tract)])
nb <- as.data.table(dbGetQuery(con, sprintf("SELECT m.o tract, max(abs(a.r - b.r)) abs_max,
  max(abs(a.r - b.r)) FILTER (WHERE substr(m.o, 1, 2) <> substr(m.d, 1, 2)) xabs_max FROM '%s/data/external/csds_ttm/tract_drive_le90.parquet' m
  JOIN s ON s.tract = m.o JOIN r a ON a.tract = m.o JOIN r b ON b.tract = m.d WHERE m.o <> m.d AND m.m <= %d GROUP BY 1", ROOT, TMIN)))
DBI::dbDisconnect(con, shutdown = TRUE)
A <- merge(merge(A, r16[, .(tract, r16 = r)], by = "tract", all.x = TRUE), nb, by = "tract", all.x = TRUE)[, G := fifelse(is.finite(abs_max) & is.na(xabs_max), 0, xabs_max)]
metro <- fread(file.path(OUT, "c22_low_side_metro_pairs.csv"))$pair
S <- list(`rural pairs, 50 mi` = A[dist_mi < 50 & !pair %in% metro])
for (cc in list(c(500, 50), c(1000, 50), c(2000, 50), c(5000, 50), c(1000, 25), c(1000, 100), c(1000, 200), c(5000, 25)))
  S[[sprintf("density < %s, %d mi", format(cc[1], big.mark = ","), cc[2])]] <- A[is.finite(dens) & dens < cc[1] & dist_mi < cc[2]]
source("code/designs/border_rd/nb_panels.R")
V <- list(cl = list(c(lp50 = "log median sale price (CoreLogic)", lbill = "log tax bill per parcel (CoreLogic)", lav = "log assessed value per parcel (CoreLogic)",
             eff50 = "effective tax rate, % (CoreLogic)", turn = "sales per 100 parcels (CoreLogic)"), "tract", "tract"),
  ac = list(c(linc = "log median HH income (ACS 5-yr)", lhval = "log median home value (ACS 5-yr)", lpop = "log population (ACS 5-yr)", sh_own = "owner share (ACS 5-yr)"), "tract", "tract"),
  mv = list(c(moveout = "move-out rate, %/yr (Data Axle)"), "tract", "tract"),
  f = list(c(lptax = "log property tax per pupil (F-33 district)", lloc = "log local revenue per pupil (F-33 district)", lst = "log state revenue per pupil (F-33 district)",
            lspend = "log current spending per pupil (F-33 district)", lenr = "log enrolment (F-33 district)"), "district", "leaid"),
  sd = list(c(lptax = "log property tax, school districts in county (CoG)", ltax = "log total tax, school districts in county (CoG)"), "county", "cty"),
  ar = list(c(lptax = "log property tax, all local govts in county (CoG, census years)", ltax = "log total tax, all local govts (CoG, census years)", lexp = "log expenditure, all local govts (CoG, census years)"), "county", "cty"))
iv <- function(x, fe_unit) { x <- x[is.finite(yv) & is.finite(G)]; if (uniqueN(x$y) < 3) return(NULL)
  m <- feols(as.formula(sprintf("yv ~ 1 | %s + pair^y | i(y, G, ref = %d) ~ i(y, Z, ref = %d) + i(y, high, ref = %d) + i(y, Zh, ref = %d)", fe_unit, REF, REF, REF, REF)), x, cluster = ~cty)
  ct <- as.data.table(coeftable(m), keep.rownames = "term")[, y := as.integer(sub(".*y::(\\d+).*", "\\1", term))]
  fsm <- m$iv_first_stage
  Fown <- vapply(names(fsm), \(k) { yr <- sub(".*y::(\\d+).*", "\\1", k); wald(fsm[[k]], keep = paste0("^y::", yr, ":"), print = FALSE)$stat }, 0)
  ct[, F_own := Fown[sub("^fit_", "", term)]]
  rbind(ct[, .(y, b = Estimate, se = `Std. Error`, F_own)], data.table(y = REF, b = 0, se = 0, F_own = NA_real_))[, `:=`(n = nobs(m), units = uniqueN(x[[fe_unit]]))] }
fs <- list(); res <- list()
for (s in names(S)) { d <- S[[s]]; dg <- d[is.finite(G)]
  m3 <- feols(G ~ Z + high + Zh | pair, dg, cluster = ~cty); c3 <- coeftable(m3); mz <- feols(G ~ Z | pair, dg, cluster = ~cty); mr <- feols(r16 ~ Z | pair, d[is.finite(r16)], cluster = ~cty)
  fs[[s]] <- data.table(sample = s, tracts = nrow(d), low = d[high == 0, .N], high = d[high == 1, .N], pairs = uniqueN(d$pair), n_G = nrow(dg), mean_G = mean(dg$G),
    b_Z = c3["Z", 1], se_Z = c3["Z", 2], b_high = c3["high", 1], se_high = c3["high", 2], b_Zh = c3["Zh", 1], se_Zh = c3["Zh", 2],
    F_all = wald(m3, print = FALSE)$stat, F_slopes = wald(m3, keep = "^Z$|^Zh$", print = FALSE)$stat,
    b_Zonly = coef(mz)[1], F_Zonly = tstat(mz)[1]^2, b_r16_Zonly = coef(mr)[1], F_r16_Zonly = tstat(mr)[1]^2)
  P <- nb_panels(d, c("Z", "high", "Zh", "G"))
  for (pn in names(V)) for (k in names(V[[pn]][[1]])) { p <- copy(P[[pn]]); p[, yv := get(k)]
    r <- iv(p, V[[pn]][[3]]); if (!is.null(r)) res[[length(res) + 1]] <- r[, `:=`(sample = s, outcome = V[[pn]][[1]][k], unit = V[[pn]][[2]])] }
  cat("done:", s, "\n") }
fs <- rbindlist(fs); res <- rbindlist(res)
fwrite(fs, file.path(OUT, "c60_both_sides_first_stage.csv")); fwrite(res, file.path(OUT, "c60_both_sides_2sls.csv"))
su <- res[y != REF, .(units = units[1], pre = mean(b[y < REF & y >= 2013]), post = mean(b[y > REF]), se_post = sqrt(mean(se[y > REF]^2)),
                      sig_pre = sum(abs(b / se)[y < REF] > 1.96), sig_post = sum(abs(b / se)[y > REF] > 1.96), F_own_med = median(F_own, na.rm = TRUE)), by = .(sample, unit, outcome)]
sink(file.path(OUT, "c60_both_sides_2sls.txt"), split = TRUE)
cat("2SLS of 44 (GAP=xabs) on both sides: G x year instrumented by (Z, high, Z x high) x year; unit FE + pair x year FE, SE by county, 2017 = 0.\n",
    "Z = signed distance / 10 mi (low side negative), high = high-tax side. First stage: tracts, pair FE, SE by county.\n\n")
print(as.data.frame(fs[, .(sample, tracts, pairs, mean_G = round(mean_G, 3), Z = sprintf("%+.3f (%.3f)", b_Z, se_Z), high = sprintf("%+.3f (%.3f)", b_high, se_high),
  Zh = sprintf("%+.3f (%.3f)", b_Zh, se_Zh), F_all = round(F_all, 1), F_slopes = round(F_slopes, 1), F_Zonly = round(F_Zonly, 1), F_r16_Zonly = round(F_r16_Zonly, 1))]), row.names = FALSE)
cat("\nPost-2017 mean of beta_t per pp of G (pre = mean 2013-16), RMS SE over post years, significant pre / post years, median own-year first-stage F:\n")
for (s in names(S)) { cat("\n==", s, "\n"); print(as.data.frame(su[sample == s, .(unit, outcome, units, pre = round(pre, 3), post = round(post, 3), se_post = round(se_post, 3), sig_pre, sig_post, F_own_med = round(F_own_med, 1))]), row.names = FALSE) }
sink()
pl <- res[sample == "density < 2,000, 50 mi"][, outcome := factor(outcome, unique(outcome))]; f1 <- fs[sample == "density < 2,000, 50 mi"]
g <- ggplot(pl, aes(y, b)) + geom_hline(yintercept = 0, colour = "grey70") + geom_vline(xintercept = REF + .5, linetype = "22", colour = "grey50") +
  geom_ribbon(aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se), fill = "#B2182B", alpha = .15) + geom_line(colour = "#B2182B") + geom_point(colour = "#B2182B", size = 1) +
  facet_wrap(~ outcome, scales = "free_y", ncol = 4, labeller = label_wrap_gen(34)) + scale_x_continuous(breaks = seq(2012, 2024, 2)) +
  labs(x = NULL, y = "2SLS coefficient on G x year (per pp of cross-border gap), 2017 = 0; 95% CI, SE by county",
       title = "Both sides, density < 2,000 per sq mi, within 50 mi: G x year instrumented by (Z, high, Z x high) x year; unit FE + pair x year FE",
       subtitle = sprintf("%s tracts, %d pairs; first stage G on Z, high, Z x high | pair: joint F %.1f", format(f1$tracts, big.mark = ","), f1$pairs, f1$F_all)) +
  theme_minimal(base_size = 8) + theme(strip.text = element_text(size = 6.5))
ggsave(file.path(OUT, "figures/c60_both_sides_2sls_2000_50.png"), g, width = 11, height = 10, dpi = 150, bg = "white")
