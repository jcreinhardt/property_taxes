# Log odds (Moretti-Wilson outcome) on the change in the effective post-itemisation state income tax rate differential
# (2026-11-09), all dyads. Outcome log(flow_od / stayers_o); treatment DR_o - DR_d, DR = 2018 - 2017 change in the
# schedule-based post-itemisation state income tax rate (12, pp of AGI), x year (ref 2017) and x Post (pre 2015-17);
# Diop & Green's controls (ln income, ln population, HPI level and change, unemployment, GDP growth for origin and
# destination, no-sales-tax destination); origin + year FE as in Diop & Green, and pair + year FE as in Moretti & Wilson;
# three-way clustered SE (pair, origin-year, destination-year). SOI returns 2011-19 and ACS household heads (their year =
# survey year - 1; no 2019). Zero and negative flows dropped.
# Inputs: data/built/soi/dg_dyad_panel_{soi,acs}.csv (06), data/built/exposure/soi_state_salt_panel.csv, output/designs/acs_itemizer/12_rates_states.csv, data/built/acs_itemizer/heads_hyp.parquet.
# Outputs: output/designs/acs_itemizer/34_logodds_dtau.{txt,csv}, figures/34_logodds_dtau.png
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures"); BUILT <- file.path(DATA, "built/acs_itemizer")
XV <- c("pc_income", "pop", "hpi", "dhpi", "unemp", "gdp_growth"); X <- paste(c(paste0(XV, "_o"), paste0(XV, "_d")), collapse = " + ")
sp <- fread(file.path(DATA, "built/exposure/soi_state_salt_panel.csv")); W <- fread(file.path(OUT, "12_rates_states.csv"))[, .(fips, DIFF)]
S <- fread(file.path(DATA, "built/soi/dg_dyad_panel_soi.csv"))[t <= 2019]; S <- merge(S, sp[, .(o = fips, t = ty, N_o = n1)], by = c("o", "t"))[, out_all := sum(pmax(n1, 0)), by = .(o, t)]
A <- fread(file.path(DATA, "built/soi/dg_dyad_panel_acs.csv"))
h <- dq(sprintf("SELECT year, hhwt, statefip, migrate1, migplac1 FROM read_parquet('%s') WHERE year <> 2020 AND migrate1 BETWEEN 0 AND 3 AND NOT (migrate1 = 3 AND migplac1 > 56)", file.path(BUILT, "heads_hyp.parquet")))
h[, `:=`(o = fifelse(migrate1 == 3L, migplac1, statefip), t = year - 1L)]; st50 <- sort(unique(A$o))
A <- merge(A, h[o %in% st50, .(N_o = sum(hhwt), out_all = sum(hhwt * (migrate1 == 3L & statefip %in% st50 & statefip != o))), by = .(o, t)], by = c("o", "t"))
P <- list(`SOI returns` = S, `ACS household heads` = A)
for (nm in names(P)) { d <- merge(P[[nm]][n1 > 0], W[, .(o = fips, D_o = DIFF)], by = "o"); d <- merge(d, W[, .(d = fips, D_d = DIFF)], by = "d")
  d[, `:=`(lo = log(n1 / (N_o - out_all)), dtau = D_o - D_d, od = paste(o, d), ot = paste(o, t), dt = paste(d, t), post = as.integer(t >= 2018))]; P[[nm]] <- d }
FE <- c(`origin + year FE (Diop & Green)` = "o + t", `pair + year FE (Moretti & Wilson)` = "od + t")
es <- function(d, fe) { m <- feols(as.formula(sprintf("lo ~ dtau + i(t, dtau, ref = 2017) + nst + %s | %s", X, fe)), d, vcov = ~od + ot + dt); k <- grep("^t::", names(coef(m)))
  data.table(year = as.integer(sub("t::(\\d+):.*", "\\1", names(coef(m))[k])), b = coef(m)[k], se = se(m)[k]) }
dd <- function(d, fe, post_yrs) { q <- d[t %in% c(2015:2017, post_yrs)][, pp := as.integer(t %in% post_yrs)]; m <- feols(as.formula(sprintf("lo ~ dtau + pp:dtau + nst + %s | %s", X, fe)), q, vcov = ~od + ot + dt); k <- grep("pp", names(coef(m)))[1]
  gf <- q[, .(out = out_all[1] / N_o[1]), by = .(o, t)][, mean(out)]; c(b = unname(coef(m)[k]), se = unname(se(m)[k]), n = nobs(m), out_rate = gf) }
R <- rbindlist(lapply(names(P), \(nm) rbindlist(lapply(names(FE), \(f) es(P[[nm]], FE[f])[, `:=`(source = nm, fe = f)])))); fwrite(R, file.path(OUT, "34_logodds_dtau.csv"))
sink(file.path(OUT, "34_logodds_dtau.txt"))
cat("Log odds of out-migration on (DR_o - DR_d) x year, DR = 2018-17 change in the post-itemisation state income tax rate (pp of AGI); Diop & Green controls; three-way SE; base 2017; all dyads. Coefficients = log points of the odds per pp of the differential.\n")
for (nm in names(P)) for (f in names(FE)) { r <- R[source == nm & fe == f][order(year)]; cat(sprintf("  %-19s %-34s %s\n", nm, f, paste(sprintf("%d %+.3f (%.3f)", r$year, r$b, r$se), collapse = "; "))) }
cat("\nPost x (DR_o - DR_d), pre 2015-17; stock elasticity per year = b x (1 - P) x out-rate / 0.0125 (one pp of post-itemisation rate = 1.25 log points of the net-of-tax rate), out-migration only:\n")
for (nm in names(P)) for (f in names(FE)) for (py in if (nm == "SOI returns") list(2018:2019) else list(2018L, c(2018L, 2020L))) { r <- dd(P[[nm]], FE[f], py)
  cat(sprintf("  %-19s %-34s post %-9s b %+.3f (%.3f) n=%5d | stock/yr %+.3f [%+.3f, %+.3f]\n", nm, f, paste(py, collapse = "+"), r["b"], r["se"], r["n"], r["b"] * r["out_rate"] / 0.0125, (r["b"] - 1.96 * r["se"]) * r["out_rate"] / 0.0125, (r["b"] + 1.96 * r["se"]) * r["out_rate"] / 0.0125)) }
sink(); cat(readLines(file.path(OUT, "34_logodds_dtau.txt")), sep = "\n")
R[, `:=`(source = factor(source, names(P)), fe = factor(fe, names(FE)))]
p <- ggplot(R, aes(year, b, colour = fe)) + geom_hline(yintercept = 0) + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey40") + geom_pointrange(aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se), position = position_dodge(width = .5), size = .35) +
  facet_wrap(~source) + scale_colour_manual(values = unname(COL_SIDE), name = NULL) + scale_x_continuous(breaks = c(2011:2019, 2020)) +
  labs(x = "their year (SOI file t/t+1; ACS survey year t+1)", y = "log points of the out-migration odds per pp of the rate-change differential (base 2017)", title = "Log odds of out-migration on the change in the post-itemisation state income tax rate differential", subtitle = "Diop & Green controls; three-way clustered 95% CI (pair, origin-year, destination-year); all dyads") + theme_ptax()
ggsave(file.path(FIG, "34_logodds_dtau.png"), p, width = 10.5, height = 5.2, dpi = 150)
