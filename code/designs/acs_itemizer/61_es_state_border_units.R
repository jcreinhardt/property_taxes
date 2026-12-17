# Scripts 58-60 on units that border another state (user, 2026-12-11: filter the sample to counties / ZIP codes bordering another
# state). Border = the unit's polygon within 1 km of a shared land boundary between two states (build/geo/12; counties: TIGER cb
# 2020 counties; ZIPs: their ZCTA).
#   y_ut = sum_{k != 2016} beta_k 1[t = k] x dN18_u [+ sum_k 1[t = k] x log(mean AGI per return)_u,2016] [+ sum_k 1[t = k] x A_u' g_k]
#          + unit FE + year FE (or state x year FE),
#   dN18 = log((100 - tau18) / (100 - tau17)), the unit's own post-itemisation state income tax rate (county build/soi/22, ZIP 26);
#   controls as 58-60: none; 2016 log mean AGI per return x year; plus 2017 age shares x year (county: Census estimates, build/geo/10;
#   ZIP: ACS 2013-17 ZCTA, build/geo/11; 20-24 ... 75+, 0-19 omitted).
#   Samples: county as 58 / 59 (without Florida and Texas, with 2016 income and age shares), all counties vs border counties;
#   ZIP as 60 (without Florida and Texas, with a ZCTA and age shares, main county with ZIP-observed deductions within 10% of the
#   county total in TY2017-18), all such ZIPs vs border ZIPs. The same units in all control versions.
#   Outcomes: log returns, log people (N2), log returns by AGI class (county $1-10k ... $200k+, ZIP $1-25k ... $200k+), log income by
#   source (59 / 60) -- the dashboard panels (code/dashboard/00_build_panels.R).
#   TY2011-2022, ref 2016, 2016-return weights, SE clustered by state; pooled dN18 x (year >= 2018); pre-period Wald test 2011-15, 2017.
# Inputs: data/built/dashboard/{units,outcomes}_{county,zip}.rds, data/built/geo/state_border_units.csv.
# Outputs: output/designs/acs_itemizer/61_es_state_border_units.{txt,csv},
#   figures/61_es_border_{county,zip}_{main,classes,sources}[_{year,stateyear}].{pdf,png} (border units, the three control versions).
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
REF <- 2016L; source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures")
qpdf <- function(filename, ...) grDevices::quartz(type = "pdf", file = filename, ...)
setFixest_nthreads(1); options(width = 250)
AGE <- c("a20_24", "a25_34", "a35_44", "a45_54", "a55_64", "a65_74", "a75p"); DD <- file.path(DATA, "built/dashboard")

BD <- fread(file.path(DATA, "built/geo/state_border_units.csv"), colClasses = list(character = "id"))
BC <- BD[type == "county" & border_1km == TRUE, as.integer(id)]; BZ <- BD[type == "zcta" & border_1km == TRUE, as.integer(id)]
U <- list(county = readRDS(file.path(DD, "units_county.rds"))[fltx == FALSE & !is.na(a20_24) & !is.na(l_mean16)][, border := cfips %in% BC],
          zip = readRDS(file.path(DD, "units_zip.rds"))[fltx == FALSE & cov10 == TRUE & !is.na(a20_24) & !is.na(l_mean16)][, border := (id %% 100000L) %in% BZ])
O <- list(county = setkey(readRDS(file.path(DD, "outcomes_county.rds")), oid), zip = setkey(readRDS(file.path(DD, "outcomes_zip.rds")), oid))
SRC <- paste0("src_", c("inc", "agi", "wages", "int", "div", "cg", "bus", "pscorp", "pens", "ss"))
OC <- list(county = c("l_ret", "l_pers", paste0("ret_c", 2:8), SRC), zip = c("l_ret", "l_pers", paste0("ret_z", 1:6), SRC))
OL <- c(l_ret = "Log returns", l_pers = "Log people", ret_c2 = "$1–10k", ret_c3 = "$10–25k", ret_c4 = "$25–50k", ret_c5 = "$50–75k", ret_c6 = "$75–100k",
        ret_c7 = "$100–200k", ret_c8 = "$200k+", ret_z1 = "$1–25k", ret_z2 = "$25–50k", ret_z3 = "$50–75k", ret_z4 = "$75–100k", ret_z5 = "$100–200k", ret_z6 = "$200k+",
        src_inc = "Total income", src_agi = "AGI", src_wages = "Wages", src_int = "Interest", src_div = "Dividends", src_cg = "Capital gains",
        src_bus = "Business income", src_pscorp = "Partnership / S-corp", src_pens = "IRA + pensions", src_ss = "Social Security")
SL <- c(all = "All", border = "Border"); FEL <- c(uy = "year FE", usy = "state × year FE")
CT <- c(none = "No controls", inc = "+ 2016 log mean AGI × year", incage = "+ 2016 log mean AGI and 2017 age shares × year")
ctl <- function(c) paste0(if (c %in% c("inc", "incage")) sprintf(" + i(year, l_mean16, ref = %d)", REF) else "",
                          if (c == "incage") paste(sprintf(" + i(year, %s, ref = %d)", AGE, REF), collapse = "") else "")
RUN <- rbindlist(lapply(names(OC), function(u) CJ(unit = u, smp = names(SL), oid = OC[[u]], fe = names(FEL), c = names(CT))))
one <- function(u, s, o, fe, c) { d <- merge(O[[u]][.(o), .(id, year, y)], U[[u]][if (s == "border") border == TRUE else TRUE], by = "id")[, post := as.integer(year >= 2018L)]
  f <- c(uy = "id + year", usy = "id + statefips^year")[[fe]]
  m <- feols(as.formula(sprintf("y ~ i(year, dN18, ref = %d)%s | %s", REF, ctl(c), f)), d, weights = ~w16, cluster = ~statefips, notes = FALSE, warn = FALSE)
  ct <- as.data.table(coeftable(m), keep.rownames = "t")[grepl(":dN18$", t), .(year = as.integer(sub("year::(\\d+):.*", "\\1", t)), b = Estimate, se = `Std. Error`)]
  pre <- tryCatch(wald(m, keep = "year::(201[1-5]|2017):dN18", print = FALSE), error = function(e) NULL)
  mp <- feols(as.formula(sprintf("y ~ dN18:post%s | %s", ctl(c), f)), d, weights = ~w16, cluster = ~statefips, notes = FALSE, warn = FALSE)
  k <- data.table(unit = u, smp = s, oid = o, fe = fe, ctrl = c)
  list(es = cbind(k, rbind(ct, data.table(year = REF, b = 0, se = 0))[order(year)]),
       pl = cbind(k, data.table(b = coef(mp)[["dN18:post"]], se = se(mp)[["dN18:post"]], units = uniqueN(d$id), states = uniqueN(d$statefips),
                                years = paste(range(d$year), collapse = "-"), pre_p = if (is.list(pre)) pre$p else NA_real_))) }
t0 <- Sys.time()
RES <- parallel::mclapply(seq_len(nrow(RUN)), function(i) with(RUN[i], tryCatch(one(unit, smp, oid, fe, c), error = function(e) conditionMessage(e))),
                          mc.cores = as.integer(Sys.getenv("NCORE", "9")), mc.preschedule = FALSE)
bad <- which(!sapply(RES, is.list)); if (length(bad)) { print(RUN[bad]); print(unique(unlist(RES[bad]))); stop("regressions failed") }
cat(sprintf("%d regressions in %.1f min\n", nrow(RUN), as.numeric(difftime(Sys.time(), t0, units = "mins"))))
ES <- rbindlist(lapply(RES, `[[`, "es"))[, `:=`(lo = b - 1.96 * se, hi = b + 1.96 * se)]; PL <- rbindlist(lapply(RES, `[[`, "pl"))
fwrite(rbind(PL[, .(type = "pooled", unit, sample = SL[smp], outcome = OL[oid], fe = FEL[fe], controls = CT[ctrl], year = NA_integer_, b, se, units, states, years, pre_p)],
             ES[, .(type = "event study", unit, sample = SL[smp], outcome = OL[oid], fe = FEL[fe], controls = CT[ctrl], year, b, se,
                    units = NA_integer_, states = NA_integer_, years = NA_character_, pre_p = NA_real_)]), file.path(OUT, "61_es_state_border_units.csv"))

st <- function(b, se) sprintf("%+.2f (%.2f)%s", b, se, fifelse(abs(b / se) > 2.576, "***", fifelse(abs(b / se) > 1.96, "**", fifelse(abs(b / se) > 1.645, "*", ""))))
sink(file.path(OUT, "61_es_state_border_units.txt"), split = TRUE)
cat(sprintf("Scripts 58-60 on units bordering another state (within 1 km of a shared state land boundary); TY2011-2022, ref %d, without Florida and Texas, 2016-return weights, SE by state\n\n", REF))
for (u in names(U)) { x <- U[[u]]
  cat(sprintf("%s: %s of %s units border another state (%.1f%% of their 2016 returns), %d states; mean dN18 x 100: border %.2f, others %.2f; SD within state: border %.2f, others %.2f\n",
              if (u == "county") "Counties (58/59 sample)" else "ZIPs (60 sample: counties with ZIP-observed deductions within 10%)", format(sum(x$border), big.mark = ","),
              format(nrow(x), big.mark = ","), 100 * x[border == TRUE, sum(w16)] / sum(x$w16), uniqueN(x[border == TRUE, statefips]),
              100 * x[border == TRUE, weighted.mean(dN18, w16)], 100 * x[border == FALSE, weighted.mean(dN18, w16)],
              100 * x[border == TRUE, sqrt(weighted.mean((dN18 - weighted.mean(dN18, w16))^2, w16)), by = statefips][, mean(V1, na.rm = TRUE)],
              100 * x[border == FALSE, sqrt(weighted.mean((dN18 - weighted.mean(dN18, w16))^2, w16)), by = statefips][, mean(V1, na.rm = TRUE)])) }
cat("\nPooled: coefficient on dN18 x (year >= 2018); p = pre-period Wald test (2011-15, 2017)\n")
for (u in names(U)) for (f in names(FEL)) { cat(sprintf("\n-- %s, unit and %s\n", if (u == "county") "Counties" else "ZIPs", FEL[[f]]))
  z <- PL[unit == u & fe == f, .(outcome = factor(OL[oid], unique(OL[OC[[u]]])), col = factor(paste(SL[smp], c(none = "none", inc = "inc", incage = "inc+age")[ctrl]),
                                                                                          c("All none", "Border none", "All inc", "Border inc", "All inc+age", "Border inc+age")),
                                   v = sprintf("%s p%.2f", st(b, se), pre_p))]
  print(dcast(z, outcome ~ col, value.var = "v"), row.names = FALSE) }
cat("\nUnits per outcome (border; all):\n")
print(dcast(PL[fe == "uy" & ctrl == "none", .(unit, outcome = OL[oid], smp, units)], unit + outcome ~ smp, value.var = "units"), row.names = FALSE)
sink()

pd <- position_dodge(width = 0.5); COL <- setNames(c("grey45", "#1b7837", "#762a83"), CT)
SUB <- "Log outcome on %s fixed effects, %s, year × the %s's log change in the net-of-tax rate (TY2017 to TY2018), and year × its 2016 log mean AGI per return\n(green) plus 2017 age shares (purple); elasticity, 2016 = 0. Weighted by 2016 returns. Bars: 95%% CI, clustered by state. Dashed line: SALT cap.\n%s, without Florida and Texas."
SMP <- c(county = "Counties within 1 km of another state", zip = "ZIPs within 1 km of another state in counties whose ZIP-observed state and local income tax deductions are within 10% of the county total (TY2017-18)")
for (u in names(U)) { cls <- grep("^ret_", OC[[u]], value = TRUE)
  FG <- list(main = list(o = c("l_ret", "l_pers", tail(cls, 1)), t = "Returns, people and $200k+ returns", nr = NULL),
             classes = list(o = cls, t = "Returns by AGI class", nr = 2), sources = list(o = SRC, t = "Income by source", nr = 2))
  for (fg in names(FG)) for (f in if (fg == "main") "both" else names(FEL)) { x <- FG[[fg]]
    g <- ES[unit == u & smp == "border" & oid %in% x$o & (f == "both" | fe == f)][, `:=`(panel = factor(OL[oid], OL[x$o]), ctl = factor(CT[ctrl], CT), fel = factor(FEL[fe], FEL))]
    p <- ggplot(g, aes(year, b, colour = ctl)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey50") +
      geom_errorbar(aes(ymin = lo, ymax = hi), width = 0, linewidth = 0.4, position = pd) + geom_line(linewidth = 0.5, position = pd) + geom_point(size = 1, position = pd) +
      (if (f == "both") facet_grid(fel ~ panel, scales = "free_y") else facet_wrap(~panel, nrow = x$nr, scales = "free_y")) +
      scale_x_continuous(breaks = seq(2012, 2022, if (f == "both") 2L else 4L)) + scale_colour_manual(values = COL, name = NULL) +
      labs(x = "Tax year", y = NULL, title = sprintf("%s in %s bordering another state%s", x$t, if (u == "county") "counties" else "ZIP codes", if (f == "both") "" else paste(",", FEL[[f]])),
           subtitle = sprintf(SUB, if (u == "county") "county" else "ZIP", if (f == "both") "year or state × year fixed effects" else if (f == "uy") "year fixed effects" else "state × year fixed effects",
                              if (u == "county") "county" else "ZIP", SMP[[u]])) +
      theme_ptax(8) + theme(plot.subtitle = element_text(size = 6.5), legend.position = "bottom")
    fn <- sprintf("61_es_border_%s_%s%s", u, fg, if (f == "both") "" else if (f == "uy") "_year" else "_stateyear")
    ggsave(file.path(FIG, paste0(fn, ".pdf")), p, width = 11, height = 6.6, bg = "white", device = qpdf)
    ggsave(file.path(FIG, paste0(fn, ".png")), p, width = 11, height = 6.6, dpi = 200, bg = "white") } }
