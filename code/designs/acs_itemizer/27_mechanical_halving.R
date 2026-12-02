# Does a regressor that halves in the post years inflate the event-study coefficients mechanically? (2026-11-09)
# (A) Real flows, pre-TCJA years only (2011-2017), base 2013: regressor = dSALT fixed at TY2017, halved from 2014 on as if a
#     cap had hit in 2014 (SALT/AGI fell from 0.028 to 0.013 in TY2018, a factor 0.47). Nothing happened in 2014, so any jump
#     in the 2014-17 coefficients relative to the fixed-regressor version is mechanical.
# (B) Simulation: net flows = constant slope beta on dSALT_2017 in every year + dyad and year effects + the real residuals
#     reshuffled; regress on the actual time-varying dSALT (base 2017). The 2018-19 coefficients should be ~2 beta.
# Their controls, origin + year FE, White SE; all dyads. Input: data/built/soi/dg_dyad_panel_soi.csv (06).
# Outputs: output/designs/acs_itemizer/27_mechanical_halving.{txt,csv}, figures/27_mechanical_halving.png
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures")
XV <- c("pc_income", "pop", "hpi", "dhpi", "unemp", "gdp_growth"); X <- paste(c(paste0(XV, "_o"), paste0(XV, "_d")), collapse = " + ")
D <- fread(file.path(DATA, "built/soi/dg_dyad_panel_soi.csv"))[t <= 2019]
es <- function(d, y, x, ref) { m <- feols(as.formula(sprintf("%s ~ %s + i(t, %s, ref = %d) + nst + %s | o + t", y, x, x, ref, X)), d, vcov = "hetero"); k <- grep("^t::", names(coef(m)))
  data.table(year = as.integer(sub("t::(\\d+):.*", "\\1", names(coef(m))[k])), b = coef(m)[k], se = se(m)[k], main = unname(coef(m)[x])) }
# (A) fake halving from 2014 in the pre-period
P <- D[t <= 2017][, `:=`(x_fixed = dsalt17, x_half = dsalt17 * fifelse(t >= 2014, 0.47, 1))]
A <- rbind(es(P, "net", "x_fixed", 2013L)[, x := "dSALT fixed at 2017"], es(P, "net", "x_half", 2013L)[, x := "same, halved from 2014 (fake cap)"],
           es(P, "emig", "x_fixed", 2013L)[, x := "dSALT fixed at 2017"][, y := "Out-migration"], es(P, "emig", "x_half", 2013L)[, x := "same, halved from 2014 (fake cap)"][, y := "Out-migration"], fill = TRUE)[is.na(y), y := "Net out-migration"][, panel := "(A) real flows 2011-17, base 2013, regressor halved from 2014"]
# (B) simulation with a constant true effect
set.seed(3); m0 <- feols(net ~ dsalt17 + nst | o + t, D, vcov = "hetero"); beta <- unname(coef(m0)["dsalt17"]); r <- resid(m0)
S <- copy(D)[, net_sim := fitted(m0) + sample(r)]                                   # constant slope beta on dSALT_2017 in all years, residuals reshuffled
B <- rbind(es(S, "net_sim", "dsalt17", 2017L)[, x := "regressed on dSALT fixed at 2017"], es(S, "net_sim", "dsalt", 2017L)[, x := "regressed on time-varying dSALT"])[, `:=`(y = "Net out-migration (simulated)", panel = sprintf("(B) simulated flows with a constant effect beta = %.1f of dSALT_2017, base 2017", beta))]
R <- rbind(A, B, fill = TRUE); fwrite(R, file.path(OUT, "27_mechanical_halving.csv"))
sink(file.path(OUT, "27_mechanical_halving.txt"))
cat("(A) Real flows 2011-2017, base 2013; dSALT fixed at 2017 vs the same regressor multiplied by 0.47 from 2014 (White SE):\n")
for (yy in unique(A$y)) for (xx in unique(A$x)) { q <- A[y == yy & x == xx][order(year)]; cat(sprintf("  %-18s %-36s main %+6.1f | %s\n", yy, xx, q$main[1], paste(sprintf("%d %+.1f (%.1f)", q$year, q$b, q$se), collapse = "; "))) }
cat(sprintf("\n(B) Simulated net flows = fitted(net ~ dSALT_2017 + nst | o + t) + reshuffled residuals, true slope %.1f in every year, base 2017:\n", beta))
for (xx in unique(B$x)) { q <- B[x == xx][order(year)]; cat(sprintf("  %-36s main %+6.1f | %s\n", xx, q$main[1], paste(sprintf("%d %+.1f (%.1f)", q$year, q$b, q$se), collapse = "; "))) }
cat(sprintf("  Expected mechanical 2018-19 coefficient with the time-varying regressor: beta x (1/0.5x - 1) with the regressor at %.0f%% of its 2017 dispersion in 2018-19 = about %+.1f\n", 100 * D[t == 2019, sd(dsalt)] / D[t == 2017, sd(dsalt)], beta * (D[t == 2017, sd(dsalt)] / D[t == 2019, sd(dsalt)] - 1)))
sink(); cat(readLines(file.path(OUT, "27_mechanical_halving.txt")), sep = "\n")
R[, grp := paste(y, x, sep = " — ")]
p <- ggplot(R, aes(year, b, colour = x)) + geom_hline(yintercept = 0) + geom_pointrange(aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se), position = position_dodge(width = .5), size = .3) +
  geom_vline(data = data.table(panel = unique(R$panel), v = c(2013.5, 2017.5)), aes(xintercept = v), linetype = 2, colour = "grey40") + facet_wrap(~panel + y, scales = "free", ncol = 3) +
  scale_colour_manual(values = c(unname(COL_SIDE["low"]), unname(COL_SIDE["high"]), "grey30", unname(COL_SIDE["high"])), name = NULL) + scale_x_continuous(breaks = 2011:2019) +
  labs(x = "their year", y = "dSALT x year coefficient (k households per dyad per unit)", title = "A regressor that halves in the post years inflates the post coefficients mechanically", subtitle = "their controls, origin + year FE, White 95% CI") + theme_ptax() + theme(legend.position = "bottom") + guides(colour = guide_legend(nrow = 2))
ggsave(file.path(FIG, "27_mechanical_halving.png"), p, width = 13, height = 5.5, dpi = 150)
