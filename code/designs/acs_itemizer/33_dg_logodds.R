# Diop & Green specification with the Moretti-Wilson outcome (2026-11-09), all dyads: log odds of out-migration
# log(flow_od / stayers_o) on their time-varying dSALT + dSALT x year (ref 2017) + no-sales-tax + their controls | origin + year
# FE, White SE (theirs) and three-way SE; also the Post x dSALT form (pre 2015-17, post 2018-19). SOI returns and ACS
# household heads (their year = survey year - 1; no 2019). Zero and negative flows dropped.
# Inputs: data/built/soi/dg_dyad_panel_{soi,acs}.csv (06), data/built/exposure/soi_state_salt_panel.csv, data/built/acs_itemizer/heads_hyp.parquet (19, ACS origin populations).
# Outputs: output/designs/acs_itemizer/33_dg_logodds.{txt,csv}, figures/33_dg_logodds.png
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures"); BUILT <- file.path(DATA, "built/acs_itemizer")
XV <- c("pc_income", "pop", "hpi", "dhpi", "unemp", "gdp_growth"); X <- paste(c(paste0(XV, "_o"), paste0(XV, "_d")), collapse = " + ")
sp <- fread(file.path(DATA, "built/exposure/soi_state_salt_panel.csv"))
S <- fread(file.path(DATA, "built/soi/dg_dyad_panel_soi.csv"))[t <= 2019]; S <- merge(S, sp[, .(o = fips, t = ty, N_o = n1)], by = c("o", "t"))[, out_all := sum(pmax(n1, 0)), by = .(o, t)]
A <- fread(file.path(DATA, "built/soi/dg_dyad_panel_acs.csv"))
h <- dq(sprintf("SELECT year, hhwt, statefip, migrate1, migplac1 FROM read_parquet('%s') WHERE year <> 2020 AND migrate1 BETWEEN 0 AND 3 AND NOT (migrate1 = 3 AND migplac1 > 56)", file.path(BUILT, "heads_hyp.parquet")))
h[, `:=`(o = fifelse(migrate1 == 3L, migplac1, statefip), t = year - 1L)]; st50 <- sort(unique(A$o))
NA_ <- h[o %in% st50, .(N_o = sum(hhwt), out_all = sum(hhwt * (migrate1 == 3L & statefip %in% st50 & statefip != o))), by = .(o, t)]
A <- merge(A[, -"N_o"], NA_, by = c("o", "t"))
P <- list(`SOI returns` = S, `ACS household heads` = A)
for (nm in names(P)) { d <- P[[nm]][n1 > 0]; d[, `:=`(lo = log(n1 / (N_o - out_all)), od = paste(o, d), ot = paste(o, t), dt = paste(d, t), post = as.integer(t >= 2018))]; P[[nm]] <- d }
es <- function(d) { m <- feols(as.formula(sprintf("lo ~ dsalt + i(t, dsalt, ref = 2017) + nst + %s | o + t", X)), d, vcov = "hetero"); k <- grep("^t::", names(coef(m)))
  data.table(year = as.integer(sub("t::(\\d+):.*", "\\1", names(coef(m))[k])), b = coef(m)[k], se_w = se(m)[k], se_3 = se(m, vcov = ~od + ot + dt)[k], main = unname(coef(m)["dsalt"])) }
dd <- function(d, post_yrs) { q <- d[t %in% c(2015:2017, post_yrs)][, pp := as.integer(t %in% post_yrs)]; m <- feols(as.formula(sprintf("lo ~ dsalt + pp:dsalt + nst + %s | o + t", X)), q, vcov = "hetero"); k <- grep("pp", names(coef(m)))[1]
  sprintf("%+.2f (White %.2f | 3-way %.2f), n = %d", coef(m)[k], se(m)[k], se(m, vcov = ~od + ot + dt)[k], nobs(m)) }
R <- rbindlist(lapply(names(P), \(nm) es(P[[nm]])[, source := nm])); fwrite(R, file.path(OUT, "33_dg_logodds.csv"))
sink(file.path(OUT, "33_dg_logodds.txt"))
cat("Diop & Green specification (time-varying dSALT, their controls, origin + year FE) with the out-migration log odds as outcome; all dyads; coefficient per unit dSALT (log points of the odds), base 2017; White | three-way SE.\n")
for (nm in names(P)) { r <- R[source == nm][order(year)]; cat(sprintf("  %-19s dSALT main %+.1f | %s\n", nm, r$main[1], paste(sprintf("%d %+.1f (%.1f | %.1f)", r$year, r$b, r$se_w, r$se_3), collapse = "; "))) }
cat("Post x dSALT, pre 2015-17:\n  SOI, post 2018-19: ", dd(P[["SOI returns"]], 2018:2019), "\n  ACS, post 2018:    ", dd(P[["ACS household heads"]], 2018L), "\n  ACS, post 2018+2020:", dd(P[["ACS household heads"]], c(2018L, 2020L)), "\n")
cat("Note: dSALT halves in 2018 (SD 0.022 -> 0.012), so a coefficient per unit dSALT in 2018-19 is on a regressor half as dispersed as before (scripts 27-30).\n")
sink(); cat(readLines(file.path(OUT, "33_dg_logodds.txt")), sep = "\n")
R[, source := factor(source, names(P))]
p <- ggplot(R, aes(year, b)) + geom_hline(yintercept = 0) + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey40") + geom_linerange(aes(ymin = b - 1.96 * se_3, ymax = b + 1.96 * se_3), colour = "grey55", linewidth = .4) +
  geom_pointrange(aes(ymin = b - 1.96 * se_w, ymax = b + 1.96 * se_w), colour = COL_SIDE["high"], size = .35, linewidth = .9) + facet_wrap(~source) + scale_x_continuous(breaks = c(2011:2019, 2020)) +
  labs(x = "their year (SOI file t/t+1; ACS survey year t+1)", y = "dSALT x year coefficient on the out-migration log odds (base 2017)", title = "Diop & Green specification with the Moretti-Wilson outcome: log odds of out-migration, all dyads", subtitle = "time-varying dSALT, their controls, origin + year FE; red = White 95% CI, grey = three-way clustered") + theme_ptax()
ggsave(file.path(FIG, "33_dg_logodds.png"), p, width = 10, height = 5, dpi = 150)
