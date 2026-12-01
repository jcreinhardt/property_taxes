# 2SLS version of 13_near_border_event_study.R (user, 2026-11-10): distance to the line instruments the tract's outside-option
# gap instead of entering as a reduced form, so the coefficients are per pp of gap and the SEs are the 2SLS ones.
#   Endogenous G_i = max over tracts j reachable within 30 min by car of (r_i - r_j) = own rate minus the cheapest reachable
#     tract's rate (user: signed, own minus cheapest; > 0: a cheaper tract within 30 min, < 0: the tract is the cheapest).
#     r = tract median effective rate of 2016 arm's-length sales, % (corelogic/tract_year eff50, tracts with >= 50 residential
#     parcels, own and neighbours; user: 2016, pre-cap); neighbours from the CSDS tract-to-tract drive-time matrix
#     (data/external/csds_ttm, as build/geo/04), any state. Districts and counties: population-weighted mean of their tracts'
#     G (nb_panels, as the instrument).
#   Instrument d10_i = distance to the line / 10 mi (13's linear version; positive = farther inland).
#   Sample, outcomes, FE and SEs as 13: rural pairs (no metro >= 0.5m with >= 45% of its population in the window), low-tax
#     side, within 50 mi; unit FE + pair x year FE, SE by county, 2017 = 0.
#   First stage (cross-section, tracts): G_i = pi d10_i + pair FE, SE by county.
#   2SLS event study: y_it = sum_{t != 2017} beta_t (G_i x 1[t]) + unit FE + pair x year FE, instruments d10_i x 1[t]; just
#     identified year by year, so beta_t = reduced form_t / first stage in a balanced panel. Per year two first-stage F: F_own =
#     squared clustered t of the year's own instrument d10 x 1[t] in the first stage of G x 1[t] (the relevant one: the other
#     years' instruments are irrelevant there by construction), F_first = fixest ivwald, all instruments jointly (about F_own / 12).
#   GAP=abs (user, 2026-11-10, after the signed gap had a zero first stage on the low side): G_i = max over the same neighbours
#     of |r_i - r_j|, the largest absolute rate difference within 30 min; outputs with suffix _abs.
#   GAP=xabs (user, 2026-11-10, after the absolute gap's weak first stage): the same maximum over reachable tracts in another
#     state only (state = first two digits of the tract id); 0 when the tract reaches tracts with a 2016 rate but none across a
#     state line (no cross-border option within 30 min); outputs with suffix _xabs.
#   GAP=dist (user, 2026-11-10): the gap between school districts instead of tracts, on either side of the state line.
#     r_j = 2016 district median effective rate = sales-weighted median of the 2016 tract medians above (weights: 2016 sales
#     n_sales; tract -> district (leaid) from data/built/geo/iv_tract.parquet; districts with >= 20 sales, as border_iv/04).
#     District j is reachable from tract i if any tract of j (j != i's own district) is within 30 min of i. G_i = max over
#     reachable j with a rate of |r_own(i) - r_j|; 0 if i reaches tracts but no other district with a rate; missing if the own
#     district has no rate. GAP=distlow: r_own - lowest reachable district rate; GAP=disthigh: highest reachable - r_own (signed
#     readings of "maximum differential"; 0 if no other district). Outputs c56_near_border_2sls_dist[low|high].
# Outputs (output/designs/border_rd/): c54_near_border_2sls[_abs].csv, .txt, figures/c54_near_border_2sls[_abs].png.
suppressPackageStartupMessages({library(data.table); library(DBI); library(fixest); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/border_rd"); invisible(out_dir("designs/border_rd/figures")); MX <- 50; REF <- 2017; TMIN <- 30
GAP <- Sys.getenv("GAP", "signed"); stopifnot(GAP %in% c("signed", "abs", "xabs", "dist", "distlow", "disthigh")); PFX <- if (grepl("^dist", GAP)) "c56" else "c54"; SF <- if (GAP == "signed") "" else paste0("_", GAP)
GDEF <- switch(GAP, abs = sprintf("largest |own - neighbour| 2016 median effective rate among tracts within %d min by car (pp)", TMIN),
  xabs = sprintf("largest |own - neighbour| 2016 median effective rate among tracts in another state within %d min by car, 0 if none (pp)", TMIN),
  signed = sprintf("own 2016 median effective rate - lowest 2016 rate among tracts within %d min by car (pp)", TMIN),
  dist = sprintf("largest |own - other| 2016 school-district median effective rate among districts with a tract within %d min by car, any state, 0 if none (pp)", TMIN),
  distlow = sprintf("own school district's 2016 median effective rate - lowest among districts with a tract within %d min by car, any state, 0 if none (pp)", TMIN),
  disthigh = sprintf("highest 2016 school-district median effective rate among districts with a tract within %d min by car, any state, - own district's, 0 if none (pp)", TMIN))
d <- readRDS(file.path(DATA, "built/geo/low_side_balance_tracts.rds"))[dist_mi < MX]
metro <- fread(file.path(OUT, "c22_low_side_metro_pairs.csv"))$pair
d <- d[!pair %in% metro][, d10 := dist_mi / 10]
## endogenous: own 2016 rate minus the cheapest tract within 30 min
r16 <- readRDS(file.path(DATA, "built/corelogic/tract_year.rds"))[y == 2016 & n >= 50 & is.finite(eff50), .(tract, r = 100 * eff50)]
con <- db_mem(); duckdb::duckdb_register(con, "r", r16); duckdb::duckdb_register(con, "s", d[, .(tract)])
nb <- as.data.table(dbGetQuery(con, sprintf("SELECT m.o tract, count(*) n_nb16, min(b.r) r_min, max(abs(a.r - b.r)) abs_max,
  count(*) FILTER (WHERE substr(m.o, 1, 2) <> substr(m.d, 1, 2)) n_x16, max(abs(a.r - b.r)) FILTER (WHERE substr(m.o, 1, 2) <> substr(m.d, 1, 2)) xabs_max FROM '%s/data/external/csds_ttm/tract_drive_le90.parquet' m
  JOIN s ON s.tract = m.o JOIN r a ON a.tract = m.o JOIN r b ON b.tract = m.d WHERE m.o <> m.d AND m.m <= %d GROUP BY 1", ROOT, TMIN)))
if (grepl("^dist", GAP)) { # district rates from the 2016 tract medians, and the districts each sample tract reaches within TMIN
  tl <- as.data.table(dbGetQuery(con, sprintf("SELECT tract, leaid FROM '%s/data/built/geo/iv_tract.parquet' WHERE leaid IS NOT NULL", ROOT)))
  rs <- merge(readRDS(file.path(DATA, "built/corelogic/tract_year.rds"))[y == 2016 & n >= 50 & is.finite(eff50) & n_sales > 0, .(tract, r = 100 * eff50, w = n_sales)], tl, by = "tract")
  dr <- rs[, .(ns = sum(w), rd = { o <- order(r); m <- r[o]; cw <- cumsum(w[o]) / sum(w); m[which(cw >= .5)[1]] }), by = leaid][ns >= 20, .(leaid, rd)]
  duckdb::duckdb_register(con, "tl", tl); duckdb::duckdb_register(con, "dr", dr); duckdb::duckdb_register(con, "so", d[, .(tract, leaid)])
  nbd <- as.data.table(dbGetQuery(con, sprintf("WITH e AS (SELECT DISTINCT m.o tract, so.leaid own, tl.leaid nb FROM '%s/data/external/csds_ttm/tract_drive_le90.parquet' m
    JOIN so ON so.tract = m.o LEFT JOIN tl ON tl.tract = m.d WHERE m.o <> m.d AND m.m <= %d)
    SELECT e.tract, count(*) n_reach, count(dr.rd) n_dist16, min(dr.rd) rd_min, max(dr.rd) rd_max FROM e LEFT JOIN dr ON dr.leaid = e.nb AND e.nb <> e.own GROUP BY 1", ROOT, TMIN)))
  nbd <- merge(merge(d[, .(tract, leaid)], dr, by = "leaid", all.x = TRUE), nbd, by = "tract", all.x = TRUE)[, .(tract, rd_own = rd, n_reach, n_dist16, rd_min, rd_max)] }
DBI::dbDisconnect(con, shutdown = TRUE)
d <- merge(merge(d, r16[, .(tract, r16 = r)], by = "tract", all.x = TRUE), nb, by = "tract", all.x = TRUE)[, G := switch(GAP, abs = abs_max, xabs = fifelse(is.finite(abs_max) & is.na(xabs_max), 0, xabs_max), signed = r16 - r_min, NA_real_)]
if (grepl("^dist", GAP)) { d <- merge(d, nbd, by = "tract", all.x = TRUE)
  d[, Gx := fifelse(is.finite(abs_max) & is.na(xabs_max), 0, xabs_max)]   # the cross-state tract gap of GAP=xabs, for comparison
  d[, G := fifelse(is.na(rd_own) | is.na(n_reach), NA_real_, fifelse(n_dist16 == 0, 0, switch(GAP, dist = pmax(abs(rd_own - rd_min), abs(rd_own - rd_max)), distlow = rd_own - rd_min, disthigh = rd_max - rd_own)))] }
cat(sprintf("sample: %d tracts in %d pairs | 2016 rate: %d | >= 1 reachable tract with a 2016 rate: %d | G defined: %d (median neighbours %d)\n",
            nrow(d), uniqueN(d$pair), sum(is.finite(d$r16)), sum(is.finite(d$r_min)), sum(is.finite(d$G)), as.integer(median(d$n_nb16, na.rm = TRUE))))
fs0 <- feols(G ~ d10 | pair, d[is.finite(G)], cluster = ~cty)
source("code/designs/border_rd/nb_panels.R")
P <- nb_panels(d, c("d10", "G"))
iv <- function(p, lab, unit, fe_unit, cl) { x <- p[is.finite(yv) & is.finite(G) & is.finite(d10)]; if (uniqueN(x$y) < 3) return(NULL)
  m <- feols(as.formula(sprintf("yv ~ 1 | %s + pair^y | i(y, G, ref = %d) ~ i(y, d10, ref = %d)", fe_unit, REF, REF)), x, cluster = as.formula(paste0("~", cl)))
  ct <- as.data.table(coeftable(m), keep.rownames = "term"); fw <- fitstat(m, "ivwald")
  fsm <- m$iv_first_stage; Fown <- vapply(names(fsm), \(k) { c1 <- coeftable(fsm[[k]]); i <- sub(":G$", ":d10", k); if (i %in% rownames(c1)) c1[i, 3]^2 else NA_real_ }, 0)
  ct[, `:=`(y = as.integer(sub(".*y::(\\d+).*", "\\1", term)), F_first = vapply(term, \(k) { j <- grep(sub("^fit_", "", k), names(fw), fixed = TRUE); if (length(j)) fw[[j[1]]]$stat else NA_real_ }, 0),
            F_own = vapply(term, \(k) { v <- Fown[sub("^fit_", "", k)]; if (length(v) && !is.na(v)) v else NA_real_ }, 0))]
  rbind(ct[, .(y, b = Estimate, se = `Std. Error`, F_first, F_own)], data.table(y = REF, b = 0, se = 0, F_first = NA_real_, F_own = NA_real_))[, `:=`(outcome = lab, unit = unit, n = nobs(m))] }
res <- list(); addv <- function(p, vars, unit, fe_unit, cl) for (k in names(vars)) { p[, yv := get(k)]; res[[length(res) + 1]] <<- iv(p, vars[k], unit, fe_unit, cl) }
addv(P$cl, c(lp50 = "log median sale price (CoreLogic)", lbill = "log tax bill per parcel (CoreLogic)", lav = "log assessed value per parcel (CoreLogic)",
             eff50 = "effective tax rate, % (CoreLogic)", turn = "sales per 100 parcels (CoreLogic)"), "tract", "tract", "cty")
addv(P$ac, c(linc = "log median HH income (ACS 5-yr)", lhval = "log median home value (ACS 5-yr)", lpop = "log population (ACS 5-yr)", sh_own = "owner share (ACS 5-yr)"), "tract", "tract", "cty")
addv(P$mv, c(moveout = "move-out rate, %/yr (Data Axle)"), "tract", "tract", "cty")
addv(P$f, c(lptax = "log property tax per pupil (F-33 district)", lloc = "log local revenue per pupil (F-33 district)", lst = "log state revenue per pupil (F-33 district)",
            lspend = "log current spending per pupil (F-33 district)", lenr = "log enrolment (F-33 district)"), "district", "leaid", "cty")
addv(P$sd, c(lptax = "log property tax, school districts in county (CoG)", ltax = "log total tax, school districts in county (CoG)"), "county", "cty", "cty")
addv(P$ar, c(lptax = "log property tax, all local govts in county (CoG, census years)", ltax = "log total tax, all local govts (CoG, census years)", lexp = "log expenditure, all local govts (CoG, census years)"), "county", "cty", "cty")
res <- rbindlist(res)[order(unit, outcome, y)]; fwrite(res, file.path(OUT, paste0(PFX, "_near_border_2sls", SF, ".csv")))
sink(file.path(OUT, paste0(PFX, "_near_border_2sls", SF, ".txt")), split = TRUE)
cat(sprintf("2SLS of 13's design: G = %s, instrumented by distance / 10 mi.\n", GDEF))
cat(sprintf("Rural pairs, low-tax side, within %d mi: %d tracts, %d pairs, G defined for %d. Unit FE + pair x year FE, SE by county, %d = 0.\n\n", MX, nrow(d), uniqueN(d$pair), sum(is.finite(d$G)), REF))
cat("G (pp), tracts:\n"); print(round(quantile(d$G, c(.1, .25, .5, .75, .9), na.rm = TRUE), 3))
if (GAP == "xabs") { cat("tracts with a cross-border tract within", TMIN, "min, by distance to the line:\n")
  print(d[is.finite(G), .(tracts = .N, with_cross = sum(n_x16 > 0, na.rm = TRUE), mean_G = round(mean(G), 3)), keyby = .(dist = cut(dist_mi, c(0, 5, 10, 20, 30, 50), include.lowest = TRUE))]) }
if (grepl("^dist", GAP)) { cat("G by distance to the line (with_other = tracts reaching >= 1 other district with a rate within", TMIN, "min):\n")
  print(d[is.finite(G), .(tracts = .N, with_other = sum(n_dist16 > 0), sh_G_pos = round(mean(G > 0), 3), sh_G_nonzero = round(mean(G != 0), 3), mean_G = round(mean(G), 3), mean_n_dist = round(mean(n_dist16), 1)), keyby = .(dist = cut(dist_mi, c(0, 5, 10, 20, 30, 50), include.lowest = TRUE))])
  cat(sprintf("share of tracts with G > 0: %.3f | G != 0: %.3f | own district without a rate: %d | no reachable tract: %d\n", mean(d$G > 0, na.rm = TRUE), mean(d$G != 0, na.rm = TRUE), sum(is.na(d$rd_own)), sum(is.na(d$n_reach))))
  cat(sprintf("correlation with the cross-state tract gap of GAP=xabs: %.3f (N = %d); within pair (both demeaned by pair): %.3f\n", d[is.finite(G) & is.finite(Gx), cor(G, Gx)], d[is.finite(G) & is.finite(Gx), .N],
              d[is.finite(G) & is.finite(Gx)][, `:=`(a = G - mean(G), b = Gx - mean(Gx)), by = pair][, cor(a, b)])) }
cat(sprintf("\nFirst stage, cross-section (tracts): G on distance / 10 mi | pair FE: %.4f (SE %.4f, t %.1f, F %.1f), N = %d\n", coef(fs0)[1], se(fs0)[1], coef(fs0)[1] / se(fs0)[1], (coef(fs0)[1] / se(fs0)[1])^2, nobs(fs0)))
for (k in c("leaid", "cty")) { u <- if (k == "leaid") P$dis else P$cnt; f <- feols(G ~ d10 | pair, u[is.finite(G)], cluster = ~pair)
  cat(sprintf("First stage, %s (population-weighted G and distance): %.4f (SE %.4f, t %.1f), N = %d (SE by pair)\n", if (k == "leaid") "districts" else "counties", coef(f)[1], se(f)[1], coef(f)[1] / se(f)[1], nobs(f))) }
cat("\n2SLS: mean of beta_t over 2013-16 and 2018+, per pp of G (RMS SE), significant years, own-instrument first-stage F over years (min, median):\n")
su <- res[y != REF, .(pre = mean(b[y < REF & y >= 2013]), post = mean(b[y > REF]), se_post = sqrt(mean(se[y > REF]^2)), sig_pre = sum(abs(b / se)[y < REF] > 1.96), sig_post = sum(abs(b / se)[y > REF] > 1.96),
              F_own_min = min(F_own, na.rm = TRUE), F_own_med = median(F_own, na.rm = TRUE), n = n[1]), by = .(unit, outcome)]
print(as.data.frame(su[, lapply(.SD, \(v) if (is.numeric(v)) round(v, 4) else v)]), row.names = FALSE)
sink()
pl <- copy(res)[, outcome := factor(outcome, unique(res$outcome))]
g <- ggplot(pl, aes(y, b)) + geom_hline(yintercept = 0, colour = "grey70") + geom_vline(xintercept = REF + .5, linetype = "22", colour = "grey50") +
  geom_ribbon(aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se), fill = "#7b3294", alpha = .15) + geom_line(colour = "#7b3294") + geom_point(colour = "#7b3294", size = 1) +
  facet_wrap(~ outcome, scales = "free_y", ncol = 4, labeller = label_wrap_gen(34)) + scale_x_continuous(breaks = seq(2012, 2024, 2)) +
  labs(x = NULL, y = sprintf("2SLS coefficient on outside-option gap x year (per pp), %d = 0; unit FE + border-pair x year FE; 95%% CI, SE by county", REF),
       title = "2SLS: outside-option gap instrumented by distance to the line.  Low-tax side, rural pairs, within 50 miles",
       subtitle = sprintf("gap = %s\ninstrument distance / 10 mi x year; first stage %.3f pp per 10 mi (t %.1f); %d tracts in %d pairs",
                          GDEF, coef(fs0)[1], coef(fs0)[1] / se(fs0)[1], sum(is.finite(d$G)), uniqueN(d$pair))) +
  theme_minimal(base_size = 8) + theme(strip.text = element_text(size = 6.5))
ggsave(file.path(OUT, paste0("figures/", PFX, "_near_border_2sls", SF, ".png")), g, width = 11, height = 10, dpi = 150, bg = "white")
