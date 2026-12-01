# Three event studies on the SOI dyads, base 2017, all 2,450 dyads (2026-11-09): (1) their specification, levels + time-varying
# dSALT; (2) rates per 1,000 origin returns + time-varying dSALT; (3) levels + dSALT fixed at TY2017. Their controls, origin +
# year FE; White 95% CI (thick) and three-way clustered 95% CI (thin). Out- and net out-migration.
# Input: data/built/soi/dg_dyad_panel_soi.csv (06), data/built/exposure/soi_state_salt_panel.csv. Outputs: output/designs/acs_itemizer/26_es_three_specs.csv, figures/26_es_three_specs.png
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures")
XV <- c("pc_income", "pop", "hpi", "dhpi", "unemp", "gdp_growth"); X <- paste(c(paste0(XV, "_o"), paste0(XV, "_d")), collapse = " + ")
D <- fread(file.path(DATA, "built/soi/dg_dyad_panel_soi.csv"))[t <= 2019]; sp <- fread(file.path(DATA, "built/exposure/soi_state_salt_panel.csv"))
D <- merge(D, sp[, .(o = fips, t = ty, N_o = n1)], by = c("o", "t"))[, `:=`(emig_r = 1e3 * n1 / N_o, net_r = 1e3 * (n1 - n1_rev) / N_o, od = paste(o, d), ot = paste(o, t), dt = paste(d, t))]
es <- function(y, x) { m <- feols(as.formula(sprintf("%s ~ %s + i(t, %s, ref = 2017) + nst + %s | o + t", y, x, x, X)), D, vcov = "hetero"); k <- grep("^t::", names(coef(m)))
  data.table(year = as.integer(sub("t::(\\d+):.*", "\\1", names(coef(m))[k])), b = coef(m)[k], se_w = se(m)[k], se_3 = se(m, vcov = ~od + ot + dt)[k]) }
S <- list(`(1) their spec: levels, time-varying dSALT` = list(y = c(emig = "emig", net = "net"), x = "dsalt", u = "k households per dyad per unit dSALT"),
          `(2) rates per 1,000 origin returns, time-varying dSALT` = list(y = c(emig = "emig_r", net = "net_r"), x = "dsalt", u = "per 1,000 returns per unit dSALT"),
          `(3) levels, dSALT fixed at TY2017` = list(y = c(emig = "emig", net = "net"), x = "dsalt17", u = "k households per dyad per unit dSALT"))
R <- rbindlist(lapply(names(S), \(s) rbindlist(lapply(c("emig", "net"), \(o) es(S[[s]]$y[[o]], S[[s]]$x)[, `:=`(spec = s, outcome = c(emig = "Out-migration", net = "Net out-migration")[o])]))))
fwrite(R, file.path(OUT, "26_es_three_specs.csv"))
for (s in names(S)) for (o in c("Out-migration", "Net out-migration")) { r <- R[spec == s & outcome == o][order(year)]; cat(sprintf("%-56s %-18s %s\n", s, o, paste(sprintf("%d %+.1f (%.1f | %.1f)", r$year, r$b, r$se_w, r$se_3), collapse = "; "))) }
R[, `:=`(spec = factor(spec, names(S)), outcome = factor(outcome, c("Out-migration", "Net out-migration")))]
p <- ggplot(R, aes(year, b)) + geom_hline(yintercept = 0) + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey40") +
  geom_linerange(aes(ymin = b - 1.96 * se_3, ymax = b + 1.96 * se_3), colour = "grey55", linewidth = .4) + geom_pointrange(aes(ymin = b - 1.96 * se_w, ymax = b + 1.96 * se_w), colour = COL_SIDE["high"], size = .35, linewidth = .9) +
  facet_grid(outcome ~ spec, scales = "free_y") + scale_x_continuous(breaks = 2011:2019) +
  labs(x = "their year (SOI file t/t+1)", y = "dSALT x year coefficient (base 2017)", title = "Diop & Green dyad regression, base 2017, all dyads: three specifications", subtitle = "their controls, origin + year FE; red = White 95% CI (theirs), grey = three-way clustered 95% CI (pair, origin-year, destination-year)") + theme_ptax()
ggsave(file.path(FIG, "26_es_three_specs.png"), p, width = 12, height = 6.5, dpi = 150)
