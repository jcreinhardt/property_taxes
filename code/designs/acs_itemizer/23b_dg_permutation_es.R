# Event-study view of the permutation placebo (2026-11-09): Diop & Green's exact Figure 10 specification (time-varying dSALT,
# their controls, origin + year FE, ref 2011, SOI 2011-19) with the outcome permuted: flows n1 reshuffled across dyads within
# year (reverse flows recomputed), 300 draws, set.seed(2). Plots the 2.5-97.5% band and median of the permuted dSALT x year
# coefficients against the actual ones, out- and net out-migration.
# Input: data/built/soi/dg_dyad_panel_soi.csv (06). Outputs: output/designs/acs_itemizer/23b_dg_permutation_es.csv, figures/23b_dg_permutation_es.png
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures")
XV <- c("pc_income", "pop", "hpi", "dhpi", "unemp", "gdp_growth"); X <- paste(c(paste0(XV, "_o"), paste0(XV, "_d")), collapse = " + ")
D <- fread(file.path(DATA, "built/soi/dg_dyad_panel_soi.csv"))[t <= 2019]; setkey(D, o, d, t)
es <- function(d, y) { m <- feols(as.formula(sprintf("%s ~ dsalt + i(t, dsalt, ref = 2011) + nst + %s | o + t", y, X)), d, vcov = "hetero")
  as.data.table(coeftable(m), keep.rownames = "term")[grepl("^t::", term), .(year = as.integer(sub("t::(\\d+):.*", "\\1", term)), b = Estimate, se = `Std. Error`)] }
act <- rbind(es(D, "emig")[, y := "Out-migration"], es(D, "net")[, y := "Net out-migration"])
set.seed(2); NP <- as.integer(Sys.getenv("NPERM", "300"))
P <- rbindlist(lapply(seq_len(NP), \(i) { d <- copy(D); d[, n1 := n1[sample.N <- sample(.N)], by = t]
  d <- merge(d[, -"n1_rev"], d[, .(o = d, d = o, t, n1_rev = n1)], by = c("o", "d", "t")); d[, `:=`(emig = n1 / 1e3, net = (n1 - n1_rev) / 1e3)]
  rbind(es(d, "emig")[, y := "Out-migration"], es(d, "net")[, y := "Net out-migration"])[, draw := i] }))
B <- P[, .(lo = quantile(b, .025), hi = quantile(b, .975), med = median(b), sd = sd(b)), by = .(y, year)]
PP <- merge(P, act[, .(y, year, b_act = b)], by = c("y", "year"))[, .(p2 = mean(abs(b) >= abs(b_act))), by = .(y, year)]
R <- merge(merge(act, B, by = c("y", "year")), PP, by = c("y", "year"))
fwrite(rbind(P[, .(y, year, b, se, draw)], act[, .(y, year, b, se, draw = 0L)]), file.path(OUT, "23b_dg_permutation_es.csv"))
cat(sprintf("%d permutations of the flows within year; actual coefficient, permutation 2.5-97.5%% band, two-sided permutation p:\n", NP))
print(R[order(y, year), .(y, year, actual = sprintf("%+.1f (%.1f)", b, se), band = sprintf("[%+.1f, %+.1f]", lo, hi), perm_sd = round(sd, 1), p_perm = round(p2, 3))])
R[, y := factor(y, c("Out-migration", "Net out-migration"))]
p <- ggplot(R, aes(year)) + geom_ribbon(aes(ymin = lo, ymax = hi), fill = "grey80") + geom_line(aes(y = med), colour = "grey40", linetype = 2) + geom_hline(yintercept = 0) + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey40") +
  geom_pointrange(aes(y = b, ymin = b - 1.96 * se, ymax = b + 1.96 * se), colour = COL_SIDE["high"], size = .3) + facet_wrap(~y, ncol = 1, scales = "free_y") + scale_x_continuous(breaks = 2012:2019) +
  labs(x = "their year (SOI file t/t+1)", y = "dSALT x year, k households per dyad per unit dSALT (base 2011)", title = "Diop & Green Figure 10: actual estimates (red, White 95% CI) against the permuted-outcome null (grey band = 2.5-97.5%)", subtitle = sprintf("their exact specification, time-varying dSALT; flows reshuffled across dyads within year, %d draws", NP)) + theme_ptax()
ggsave(file.path(FIG, "23b_dg_permutation_es.png"), p, width = 8, height = 7, dpi = 150)
