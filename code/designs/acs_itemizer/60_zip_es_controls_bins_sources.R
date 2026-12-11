# Script 59 at the ZIP level (user, 2026-12-11: the outcomes of 59's last two graphs, returns by AGI class and income by source, on ZIPs,
# restricted to counties with good ZIP coverage): ZIPs as units, the ZIP's own dN18 (ZIP rates of build/soi/26),
#   log y_zt = sum_{k != 2016} beta_k 1[t = k] x dN18_z [+ sum_k 1[t = k] x log(mean AGI per return)_z,2016] [+ sum_k 1[t = k] x A_z' g_k]
#              + ZIP FE + year FE (or state x year FE);
#   controls as 58 / 59 at the ZIP level: none; the ZIP's 2016 log mean AGI per return x year; plus 2017 ZCTA age shares x year
#   (ACS 2013-17, build/geo/11; 20-24 ... 75+, 0-19 omitted).
#   Sample: ZIPs whose main county (HUD ZIP-county crosswalk 2020Q4, largest residential share) has ZIP-observed itemized state and local
#   income tax deductions within 10% of the county total in TY2017 and TY2018 (56's subset (a), validation/soi/04); without Florida and
#   Texas; with dN18, 2016 returns and a ZCTA (the same ZIPs in all control versions).
#   Outcomes: log returns by ZIP AGI class ($1-25k, $25-50k, $50-75k, $75-100k, $100-200k, $200k+; build/soi/27; ZIPs where the class and the
#   class above have returns in all 12 years, top class: itself, as 55); log income by source of the ZIP (ZIP totals, zpallnoagi; as 59:
#   total income and partnership / S-corp from TY2013, IRA + pensions = A01750 in 2018; non-positive or dropped (<20 returns) values missing).
#   TY2011-2022, ref 2016, 2016-return weights, SE clustered by state; pooled dN18 x (year >= 2018).
# Inputs: data/built/soi/zip_taxsim_rates.csv.gz, zip_panel.csv.gz, data/SOI/zipcode_returns/{yy}zpallnoagi.csv, data/built/geo/zcta_age_2017.csv,
#   data/hud_zip_to_county_crosswalk.xlsx, output/validation/soi/04_zip_vs_county_salt.csv.
# Outputs: output/designs/acs_itemizer/60_zip_es_controls_bins_sources.{txt,csv}, figures/60_es_zip_{class_returns,income_sources}_{year,stateyear}.{pdf,png}.
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2); library(readxl)})
REF <- 2016L; DROP <- c("FL", "TX"); YRS <- 2011:2022
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures")
qpdf <- function(filename, ...) grDevices::quartz(type = "pdf", file = filename, ...)
setFixest_nthreads(1)

R <- fread(file.path(DATA, "built/soi/zip_taxsim_rates.csv.gz"))
E <- dcast(R[year %in% 2017:2018], statefips + state + zip ~ year, value.var = "tau")[!is.na(`2017`) & !is.na(`2018`),
       .(statefips, state, zip, dN18 = log((100 - `2018`) / (100 - `2017`)))]
H <- as.data.table(read_excel(file.path(DATA, "hud_zip_to_county_crosswalk.xlsx")))[order(ZIP, -RES_RATIO, -TOT_RATIO)][, .SD[1], by = ZIP][, .(zip = as.integer(ZIP), cfips = as.integer(COUNTY))]
V <- fread(file.path(OUTPUT, "validation/soi/04_zip_vs_county_salt.csv"))[year %in% 2017:2018]
A <- V[, .(ok = .N == 2L & all(!is.na(share_a18425_pct) & share_a18425_pct >= 90 & share_a18425_pct <= 110)), by = cfips][ok == TRUE, cfips]
AGE <- c("a20_24", "a25_34", "a35_44", "a45_54", "a55_64", "a65_74", "a75p")
G <- fread(file.path(DATA, "built/geo/zcta_age_2017.csv"))[, c("zip", AGE), with = FALSE]
AMT <- c(inc = "A02650", agi = "A00100", wages = "A00200", int = "A00300", div = "A00600", cg = "A01000", bus = "A00900", pscorp = "A26270", ss = "A02500")
NA_ <- rbindlist(lapply(YRS, function(y) { d <- fread(file.path(DATA, sprintf("SOI/zipcode_returns/%02dzpallnoagi.csv", y %% 100))); setnames(d, toupper(names(d)))
  d <- d[!ZIPCODE %in% c(0L, 99999L)]
  out <- d[, .(year = y, statefips = as.integer(STATEFIPS), zip = as.integer(ZIPCODE), N1 = as.numeric(N1))]
  for (k in names(AMT)) set(out, j = k, value = if (AMT[[k]] %in% names(d)) as.numeric(d[[AMT[[k]]]]) else NA_real_)
  set(out, j = "pens", value = if (y == 2018L) as.numeric(d$A01750) else as.numeric(d$A01400) + as.numeric(d$A01700))
  out }), fill = TRUE)
W <- NA_[year == 2016 & N1 > 0 & agi > 0, .(statefips, zip, w16 = N1, l_mean16 = log(1e3 * agi / N1))]
P <- merge(merge(merge(E, W, by = c("statefips", "zip")), H, by = "zip"), G, by = "zip")[!state %in% DROP]
nall <- nrow(P); P <- P[cfips %in% A]; P[, zid := statefips * 100000L + zip]
lg <- function(x) fifelse(!is.na(x) & x > 0, log(pmax(x, 1e-9)), NA_real_)

Z <- fread(file.path(DATA, "built/soi/zip_panel.csv.gz"))
CW <- dcast(Z, year + statefips + zip ~ agi_stub, value.var = "N1")
okc <- function(k) { v <- if (k < 6) CW[[as.character(k)]] > 0 & CW[[as.character(k + 1)]] > 0 else CW[[as.character(k)]] > 0
  CW[, .(ok = all(fcoalesce(v[.I], FALSE)) & .N == length(YRS)), by = .(statefips, zip)][ok == TRUE, .(statefips, zip)] }
CL <- c("$1–25k", "$25–50k", "$50–75k", "$75–100k", "$100–200k", "$200k+")
LC <- rbindlist(lapply(1:6, function(k) Z[agi_stub == k][okc(k), on = c("statefips", "zip"), nomatch = NULL][, .(year, statefips, zip, oid = paste0("ret_c", k), y = lg(N1))]))
LS <- melt(NA_[, c("year", "statefips", "zip", names(AMT), "pens"), with = FALSE], id.vars = c("year", "statefips", "zip"), variable.name = "oid", value.name = "y", variable.factor = FALSE)[, y := lg(y)]
L <- merge(rbind(LC, LS), P, by = c("statefips", "zip"))[!is.na(y)][, post := as.integer(year >= 2018L)]
OL <- c(setNames(paste("Log returns,", CL), paste0("ret_c", 1:6)), inc = "Total income", agi = "AGI", wages = "Wages", int = "Interest", div = "Dividends",
        cg = "Capital gains", bus = "Business income", pscorp = "Partnership / S-corp", pens = "IRA + pensions", ss = "Social Security")
setkey(L, oid)

FE <- c(zy = "zid + year", zsy = "zid + statefips^year"); FEL <- c(zy = "ZIP and year FE", zsy = "ZIP and state × year FE")
CT <- c(none = "No controls", inc = "+ 2016 log mean AGI × year", incage = "+ 2016 log mean AGI and 2017 age shares × year")
ctl <- function(c) paste0(if (c %in% c("inc", "incage")) sprintf(" + i(year, l_mean16, ref = %d)", REF) else "",
                          if (c == "incage") paste(sprintf(" + i(year, %s, ref = %d)", AGE, REF), collapse = "") else "")
RUN <- CJ(oid = names(OL), fe = names(FE), c = names(CT))
one <- function(o, fe, c) { d <- L[.(o)]
  m <- feols(as.formula(sprintf("y ~ i(year, dN18, ref = %d)%s | %s", REF, ctl(c), FE[[fe]])), d, weights = ~w16, cluster = ~statefips, notes = FALSE, warn = FALSE)
  ct <- as.data.table(coeftable(m), keep.rownames = "t")[grepl(":dN18$", t), .(year = as.integer(sub("year::(\\d+):.*", "\\1", t)), b = Estimate, se = `Std. Error`)]
  pre <- tryCatch(wald(m, keep = "year::(201[1-5]|2017):dN18", print = FALSE), error = function(e) NULL)
  mp <- feols(as.formula(sprintf("y ~ dN18:post%s | %s", ctl(c), FE[[fe]])), d, weights = ~w16, cluster = ~statefips, notes = FALSE, warn = FALSE)
  list(es = rbind(ct, data.table(year = REF, b = 0, se = 0))[order(year)][, `:=`(oid = o, fe = fe, ctrl = c)],
       pl = data.table(oid = o, fe = fe, ctrl = c, b = coef(mp)[["dN18:post"]], se = se(mp)[["dN18:post"]], zips = uniqueN(d$zid),
                       years = paste(range(d$year), collapse = "-"), pre_p = if (is.list(pre)) pre$p else NA_real_)) }
RES <- parallel::mclapply(seq_len(nrow(RUN)), function(i) tryCatch(one(RUN$oid[i], RUN$fe[i], RUN$c[i]), error = function(e) conditionMessage(e)), mc.cores = as.integer(Sys.getenv("NCORE", "9")))
bad <- which(!sapply(RES, is.list)); if (length(bad)) { print(RUN[bad]); print(unique(unlist(RES[bad]))); stop("regressions failed") }
ES <- rbindlist(lapply(RES, `[[`, "es"))[, `:=`(lo = b - 1.96 * se, hi = b + 1.96 * se)]; PL <- rbindlist(lapply(RES, `[[`, "pl"))
fwrite(rbind(PL[, .(type = "pooled", outcome = OL[oid], fe = FE[fe], controls = CT[ctrl], year = NA_integer_, b, se, zips, years, pre_p)],
             ES[, .(type = "event study", outcome = OL[oid], fe = FE[fe], controls = CT[ctrl], year, b, se, zips = NA_integer_, years = NA_character_, pre_p = NA_real_)]),
       file.path(OUT, "60_zip_es_controls_bins_sources.csv"))

st <- function(b, se) sprintf("%+.2f (%.2f)%s", b, se, fifelse(abs(b / se) > 2.576, "***", fifelse(abs(b / se) > 1.96, "**", fifelse(abs(b / se) > 1.645, "*", ""))))
sink(file.path(OUT, "60_zip_es_controls_bins_sources.txt"), split = TRUE)
cat(sprintf("ZIP event studies on the ZIP's dN18 x year with 58's control versions; TY2011-2022, ref %d, without %s, 2016-return weights, SE by state\n", REF, paste(DROP, collapse = " and ")))
cat(sprintf("ZIPs in counties with ZIP-observed deductions within 10%% of the county total (TY2017-18): %s of %s ZIPs with dN18, 2016 returns and a ZCTA (%.1f%% of their 2016 returns)\n",
            format(nrow(P), big.mark = ","), format(nall, big.mark = ","), 100 * P[, sum(w16)] / merge(merge(merge(E, W, by = c("statefips", "zip")), H, by = "zip"), G, by = "zip")[!state %in% DROP, sum(w16)]))
cat("Pooled: coefficient on dN18 x (year >= 2018); pre-period Wald p (2011-15, 2017)\n")
for (f in names(FE)) { cat(sprintf("\n-- %s\n", FEL[[f]]))
  print(dcast(PL[fe == f, .(outcome = factor(OL[oid], OL), zips, years, ctrl = factor(CT[ctrl], CT), v = sprintf("%s p %.2f", st(b, se), pre_p))][, zips := max(zips), by = outcome],
              outcome + zips + years ~ ctrl, value.var = "v")) }
sink()

pd <- position_dodge(width = 0.5)
COL <- setNames(c("grey45", "#1b7837", "#762a83"), CT)
SUB <- "Log outcome on ZIP fixed effects, %s, year × the ZIP's log change in the net-of-tax rate (TY2017 to TY2018), and year × the ZIP's 2016 log mean AGI per return (green)\nplus 2017 ZCTA age shares (purple); elasticity, 2016 = 0. ZIPs in counties whose ZIP-observed state and local income tax deductions are within 10%% of the county total\n(TY2017-18), without Florida and Texas. %s Weighted by 2016 returns. Bars: 95%% CI, clustered by state. Dashed line: SALT cap."
FG <- list(class_returns = list(o = paste0("ret_c", 1:6), t = "ZIP returns by AGI class", n = "Nominal classes; ZIPs where the class and the class above have returns in all years.", nr = 2),
           income_sources = list(o = c("inc", "agi", "wages", "int", "div", "cg", "bus", "pscorp", "pens", "ss"), t = "ZIP income by source", n = "Total income and partnership / S-corp from TY2013.", nr = 2))
for (fg in names(FG)) for (f in names(FE)) { x <- FG[[fg]]
  g <- ES[fe == f & oid %in% x$o][, `:=`(panel = factor(OL[oid], OL[x$o]), ctl = factor(CT[ctrl], CT))]
  p <- ggplot(g, aes(year, b, colour = ctl)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey50") +
    geom_errorbar(aes(ymin = lo, ymax = hi), width = 0, linewidth = 0.4, position = pd) + geom_line(linewidth = 0.5, position = pd) + geom_point(size = 1, position = pd) +
    facet_wrap(~panel, nrow = x$nr, scales = "free_y") + scale_x_continuous(breaks = seq(2012, 2022, 4L)) + scale_colour_manual(values = COL, name = NULL) +
    labs(x = "Tax year", y = NULL, title = sprintf("%s and the 2017–18 change in the ZIP's net-of-tax rate, %s", x$t, FEL[[f]]),
         subtitle = sprintf(SUB, if (f == "zy") "year fixed effects" else "state × year fixed effects", x$n)) +
    theme_ptax(8) + theme(plot.subtitle = element_text(size = 6.5), legend.position = "bottom")
  fn <- sprintf("60_es_zip_%s_%s", fg, if (f == "zy") "year" else "stateyear")
  ggsave(file.path(FIG, paste0(fn, ".pdf")), p, width = 11, height = 6.6, bg = "white", device = qpdf)
  ggsave(file.path(FIG, paste0(fn, ".png")), p, width = 11, height = 6.6, dpi = 200, bg = "white") }
