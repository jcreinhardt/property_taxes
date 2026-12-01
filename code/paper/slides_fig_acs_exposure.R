# Slide figures for the ACS individual-exposure migration design (designs/acs_itemizer/21, 22, 24), 2026-11-09.
# Redrawn from the saved estimation outputs; nothing is re-estimated here. Exposure T_i = the head's cap-induced change in the
# effective post-itemisation SALT rate, in pp of AGI (21). All three regressions: hhwt weights, two-way clustered SE by
# origin-state-year and destination-state-year.
#   1. acs_es_move.pdf        21_individual_exposure.csv, ES rows, sample "all heads": 100 x 1[interstate move] ~ T + T x year
#                             (ref 2017) | origin x year FE; b_k = pp of move probability per pp of AGI lost, converted as in 22
#                             to the per-year stock elasticity eps_k = 0.8 b_k (95% CI = 0.8 x (b_k +/- 1.96 se_k)).
#   2. acs_es_destination.pdf 24_destination_es.csv, cut "all movers", spec "T x DR_d x year | mover + destination x year":
#                             interstate movers x 49 alternatives, y = 100 x 1[chosen] (mean 2.04 = 100 / 49); b_k = pp of choice
#                             probability per (pp of AGI lost) x (pp of 2018-2017 change in the destination's post-itemisation
#                             state income tax rate, DR_d). The no-income-tax-destination version (T x NIT_d) exists in 21 only
#                             as a Post x T x NIT_d DiD (+0.03 (0.18)), not as an event study, so DR_d is plotted.
#   3. acs_heterogeneity.pdf  22_exposure_subsamples.csv: eps = 0.8 x (Post x T), 2018-19 vs 2015-17, by subsample, origin x
#                             year FE; the AGI < 50k row is dropped (degenerate two-way vcov, SE 1e-6: T ~ 0 in that cell).
# Run from the worktree root with PTAX_ROOT set to it (rprojroot only recognises a .git directory, so in a worktree it
# would otherwise resolve to the main checkout): PTAX_ROOT=$PWD Rscript code/paper/slides_fig_acs_exposure.R
# Inputs: output/designs/acs_itemizer/{21_individual_exposure,22_exposure_subsamples,24_destination_es}.csv (copied from the
#         altos worktree, 2026-11-09).
# Outputs: text/slides/figures/acs_es_move.{csv,pdf} (5.8 x 2.0 in), acs_es_destination.{csv,pdf} (5.8 x 2.0 in),
#          acs_heterogeneity.{csv,pdf} (5.8 x 2.4 in); transparent background, no titles, no legends.
suppressPackageStartupMessages({library(data.table); library(ggplot2)})
source("code/R/paths.R")
IN <- file.path(OUTPUT, "designs/acs_itemizer"); FIG <- file.path(ROOT, "text/slides/figures"); dir.create(FIG, recursive = TRUE, showWarnings = FALSE)
K <- 0.8; BASE <- 2017; GREY <- "#8C8C8C"; RED <- "#B2182B"; ZERO <- "grey55"
YEARS <- c(2012:2019, 2021)

slide_theme <- function() theme_ptax(base_size = 11) +
  theme(legend.position = "none", plot.margin = margin(4, 6, 2, 2),
        plot.background = element_rect(fill = "transparent", colour = NA), panel.background = element_rect(fill = "transparent", colour = NA))

# Event-study panel: years on x (2020 left as a gap), 2017 at zero without CI, grey before 2018 and red from 2018 on.
es_plot <- function(d, ylab) {                    # d: year, est, lo, hi
  d <- rbind(d, data.table(year = BASE, est = 0, lo = NA_real_, hi = NA_real_))[order(year)][, post := year >= 2018]
  YL <- ceiling(d[, max(abs(c(lo, hi)), na.rm = TRUE)] * 20) / 20; YL <- c(-YL, YL)
  XL <- range(YEARS) + c(-.6, .6)
  ggplot(d, aes(year, est, colour = post)) +
    geom_hline(yintercept = 0, colour = ZERO, linewidth = .4) +
    geom_vline(xintercept = BASE + .5, linetype = "dashed", colour = ZERO, linewidth = .4) +
    geom_errorbar(data = d[year != BASE], aes(ymin = lo, ymax = hi), width = 0, linewidth = .45) +
    geom_point(size = 1.6) +
    scale_colour_manual(values = c(`FALSE` = GREY, `TRUE` = RED), guide = "none") +
    scale_x_continuous(limits = XL, breaks = seq(min(YEARS), max(YEARS)), expand = expansion(mult = 0)) +
    scale_y_continuous(limits = YL, expand = expansion(mult = 0)) +
    labs(x = NULL, y = ylab) + slide_theme() +
    theme(axis.line = element_line(colour = "grey30", linewidth = .3), axis.ticks = element_line(colour = "grey30", linewidth = .3), panel.grid.major.x = element_blank(), panel.grid.minor = element_blank()) }

# ---- 1. P(interstate move): T x year, all heads, as the per-year stock elasticity ---------------------------------------------
E1 <- fread(file.path(IN, "21_individual_exposure.csv"))[design == "ES" & sample == "all heads", .(year, b, se)]
E1[, `:=`(eps = K * b, eps_lo = K * (b - 1.96 * se), eps_hi = K * (b + 1.96 * se))]
fwrite(E1[order(year), .(year, b = round(b, 5), se = round(se, 5), eps = round(eps, 4), eps_lo = round(eps_lo, 4), eps_hi = round(eps_hi, 4))], file.path(FIG, "acs_es_move.csv"))
cat("1. P(move), all heads: b (pp per pp of AGI lost), eps = 0.8 b [95% CI]\n")
print(E1[order(year), .(year, b = sprintf("%+.3f (%.3f)", b, se), eps = sprintf("%+.3f [%+.3f, %+.3f]", eps, eps_lo, eps_hi))], row.names = FALSE)
g1 <- es_plot(E1[, .(year, est = b, lo = b - 1.96 * se, hi = b + 1.96 * se)], expression(dP(move) / d * tau))   # pp of move probability per pp of AGI lost
ggsave(file.path(FIG, "acs_es_move.pdf"), g1, width = 5.8, height = 2.0, units = "in", bg = "transparent")

# ---- 2. destination choice: T x DR_d x year, all movers ------------------------------------------------------------------------
E2 <- fread(file.path(IN, "24_destination_es.csv"))[cut == "all movers" & spec == "T x DR_d x year | mover + destination x year", .(year, b, se)]
stopifnot(nrow(E2) == 8)
E2[, `:=`(lo = b - 1.96 * se, hi = b + 1.96 * se)]
fwrite(E2[order(year), .(year, b = round(b, 5), se = round(se, 5), lo = round(lo, 4), hi = round(hi, 4))], file.path(FIG, "acs_es_destination.csv"))
cat("\n2. destination choice, all movers, T x DR_d x year (pp of choice probability per pp of AGI lost x pp of destination rate change; y mean 2.04)\n")
print(E2[order(year), .(year, b = sprintf("%+.3f (%.3f)", b, se))], row.names = FALSE)
g2 <- es_plot(E2[, .(year, est = b, lo, hi)], expression(dP(choose ~ d) / d * tau))   # linear probability, pp per pp x pp
ggsave(file.path(FIG, "acs_es_destination.pdf"), g2, width = 5.8, height = 2.0, units = "in", bg = "transparent")

# ---- 3. heterogeneity: eps by subsample ---------------------------------------------------------------------------------------
ORDER <- c("all heads", "MFJ", "Single", "AGI < 50k", "AGI 50-100k", "AGI 100-200k", "AGI 200-500k", "AGI 500k+", "age < 65", "age 65+",
           "owners", "renters", "with children", "no children", "origin SALT/AGI above median", "origin SALT/AGI below median")
H <- fread(file.path(IN, "22_exposure_subsamples.csv"))[, .(cut, n, movers, b, se, eps, eps_lo, eps_hi, verdict)]
drop <- H[se < 0.005, cut]                        # degenerate two-way vcov (script 22 flags these: "SE unreliable")
cat("\n3. heterogeneity: dropped for degenerate SE:", if (length(drop)) paste(drop, collapse = ", ") else "none", "\n")
H <- H[!cut %in% drop]; stopifnot(all(H$cut %in% ORDER))
H[, cut := factor(cut, rev(ORDER))]
fwrite(H[order(-as.integer(cut)), .(cut, n, movers, b = round(b, 5), se = round(se, 5), eps = round(eps, 4), eps_lo = round(eps_lo, 4), eps_hi = round(eps_hi, 4))], file.path(FIG, "acs_heterogeneity.csv"))
print(H[order(-as.integer(cut)), .(cut, b = sprintf("%+.3f (%.3f)", b, se), eps = sprintf("%+.3f [%+.3f, %+.3f]", eps, eps_lo, eps_hi))], row.names = FALSE)
XL3 <- range(c(H$eps_lo, H$eps_hi)); XL3 <- c(floor(XL3[1] * 2) / 2, ceiling(XL3[2] * 2) / 2)
g3 <- ggplot(H, aes(eps, cut)) +
  geom_vline(xintercept = 0, colour = ZERO, linewidth = .4) +
  geom_errorbar(aes(xmin = eps_lo, xmax = eps_hi), width = 0, linewidth = .45, colour = GREY, orientation = "y") +
  geom_point(aes(colour = cut == "all heads"), size = 1.6) +
  scale_colour_manual(values = c(`FALSE` = GREY, `TRUE` = RED), guide = "none") +
  scale_x_continuous(limits = XL3, expand = expansion(mult = c(.02, .02))) +
  labs(x = "per-year stock elasticity, 2018-19 vs 2015-17 (95% CI)", y = NULL) + slide_theme() +
  theme(panel.grid.major.y = element_blank())
ggsave(file.path(FIG, "acs_heterogeneity.pdf"), g3, width = 5.8, height = 2.4, units = "in", bg = "transparent")
