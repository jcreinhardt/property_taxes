# Diop & Green (2026) on the SOI state files 2012-2022, as event studies, with and without CA NY FL TX (2026-11-06).
# Their designs on state-to-state flows in thousands of households (SOI returns): (i) Table 9 DiD, Post x HighSALT (CA NY CT PA
# MA IL vs the other 44; no origin FE, state-year controls, White SEs); (ii) Tables 6-7, dSALT = SALT_o - SALT_d (itemized state+local
# income tax / AGI) with Post x dSALT and dSALT x year (origin + year FE, controls). Their post period is files 1819 and 1920
# (our y = 2019, 2020; notebook 2026-10-27-diop-green-reconciliation). Here both treatments as year-by-year event studies, ref 2017:
#   (A) "D&G-style": HighSALT: y ~ high6 + i(y, high6) + controls | y; dSALT: y ~ dsalt + i(y, dsalt) + controls | o + y, where the
#       controls are the SOI stand-ins for theirs (log returns and log AGI per return of origin and destination, TY y-1); SE White.
#   (B) dyad + year FE (absorbs destination size and every fixed pair characteristic); SE clustered by origin (two-way in the csv).
# Outcomes: out_k, net_k (thousands, theirs); l_out = log out-migrants (unweighted); out_r = out-migrants per 1,000 origin returns
# (weighted by 2016 origin returns). Treatments: high6; dsalt time-varying (theirs: halves in 2018 when TCJA shrank the itemizer
# pool); dsalt17 fixed at TY2017. Samples: all 2,450 dyads; strict exclusion = drop the 12 dyads among CA NY FL TX; broad exclusion
# = drop every dyad with one of the four as origin or destination (2,070 dyads among the other 46; treated = CT PA MA IL).
# Also the 2x2 Post x treatment with post = 2019-20 (their files), 2018-19 (the pre-COVID post-cap files) and 2020-22.
# Post-period summaries are differences from the 2013-16 mean (the 2017 reference is file 1617, whose mover counts are ~30% high
# in every state; in levels that shifts every coefficient of a series by the same amount, which the difference removes).
# Outputs: output/designs/exposure_did/c20_dg_event_{series,summary}.csv, c20_dg_post2x2.csv, c20_dg_event_studies.txt,
#   figures/c20_dg_event_{high6,dsalt}.png.
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
source("code/R/paths.R"); source("code/designs/exposure_did/soi_state_panels.R"); OUT <- out_dir("designs/exposure_did"); FIG <- out_dir("designs/exposure_did/figures")
P <- soi_state_panels(); dy <- P$dy
smp <- list("all 50 states" = quote(TRUE), "strict: drop the 12 dyads among CA NY FL TX" = quote(smp_strict), "broad: drop every dyad with CA NY FL TX" = quote(smp_broad))
ys <- c(out_k = "out-migration, thousands per dyad", net_k = "net out-migration, thousands per dyad", l_out = "log out-migrants", out_r = "out-migrants per 1,000 origin returns (2016-return weights)")
xs <- c(high6 = "HighSALT (CA NY CT PA MA IL)", dsalt = "dSALT, time-varying (theirs)", dsalt17 = "dSALT fixed at TY2017")
ctrl <- "lret_o + lret_d + linc_o + linc_d"
run <- \(k, x, sname, variant) { d <- dy[eval(smp[[sname]]) & is.finite(get(k))]; wts <- if (k == "out_r") ~w_o else NULL
  f <- if (variant == "A") { if (x == "high6") sprintf("%s ~ high6 + i(y, high6, ref = 2017) + %s | y", k, ctrl) else sprintf("%s ~ %s + i(y, %s, ref = 2017) + %s | o + y", k, x, x, ctrl) }
       else sprintf("%s ~ i(y, %s, ref = 2017) | dyad + y", k, x)
  m <- feols(as.formula(f), d, weights = wts, vcov = if (variant == "A") "hetero" else ~o)
  ct <- es_tab(m, list(outcome = k, treat = x, sample = sname, variant = variant, dyads = uniqueN(d$dyad)))
  ct[, se_od := c(es_tab(m, vc = ~o + d)$se)]; ct[, se_w := c(es_tab(m, vc = "hetero")$se)]; ct }
g <- CJ(k = names(ys), x = names(xs), s = names(smp), v = c("A", "B"), sorted = FALSE)
ser <- rbindlist(Map(run, g$k, g$x, g$s, g$v)); fwrite(ser, file.path(OUT, "c20_dg_event_series.csv"))
sm <- es_summ(ser, c("outcome", "treat", "sample", "variant", "dyads")); fwrite(sm, file.path(OUT, "c20_dg_event_summary.csv"))
# 2x2 Post x treatment
posts <- list("post = 2019-20 (their files 1819, 1920)" = 2019:2020, "post = 2018-19" = 2018:2019, "post = 2020-22" = 2020:2022)
run2 <- \(k, x, sname, variant, pname) { d <- dy[eval(smp[[sname]]) & is.finite(get(k)) & (y <= 2017 | y %in% posts[[pname]])][, post := as.integer(y > 2017)]; wts <- if (k == "out_r") ~w_o else NULL
  f <- if (variant == "A") { if (x == "high6") sprintf("%s ~ post + high6 + post:high6 + %s", k, ctrl) else sprintf("%s ~ post + %s + post:%s + %s | o", k, x, x, ctrl) } else sprintf("%s ~ post:%s | dyad + y", k, x)
  m <- feols(as.formula(f), d, weights = wts, vcov = if (variant == "A") "hetero" else ~o); j <- grep("^post:", names(coef(m)))
  data.table(outcome = k, treat = x, sample = sname, variant = variant, post = pname, b = coef(m)[j], se = se(m)[j], se_od = se(m, vcov = ~o + d)[j], se_w = se(m, vcov = "hetero")[j], n = nobs(m)) }
g2 <- CJ(k = names(ys), x = names(xs), s = names(smp), v = c("A", "B"), p = names(posts), sorted = FALSE)
p2 <- rbindlist(Map(run2, g2$k, g2$x, g2$s, g2$v, g2$p)); fwrite(p2, file.path(OUT, "c20_dg_post2x2.csv"))
# text
f <- \(b, s) sprintf("%8.3f (%6.3f)", b, s)
sink(file.path(OUT, "c20_dg_event_studies.txt"), split = TRUE)
cat("Diop & Green (2026) as event studies on SOI state-to-state flows, files 1112-2122 (y = second file year), 50 states, ref 2017.\n",
    "Variant A = their form (HighSALT: no state FE + SOI stand-in controls; dSALT: origin + year FE + controls; White SE). Variant B = dyad + year FE, SE by origin.\n",
    "Cells: mean 2018-19 coefficient minus mean 2013-16 (SE of the 2018-19 mean) | mean 2020-22 minus mean 2013-16 (SE) | pre-period slope 2012-17 per year | 2018-19 and 2020-22 means as deviations from the 2012-17 linear trend.\n",
    "D&G Table 9 (2001-2019, post = their 2018-19): Post x HighSALT out 0.633 (0.280), net 0.481 (0.158) thousand households per dyad-year.\n",
    "D&G Table 7 net dSALT x year, ref 2001: 2016 8.1, 2017 2.8, 2018 16.3, 2019 31.4 (their 2018-19 = files 1819, 1920 = our 2019, 2020).\n\n", sep = "")
for (v in c("A", "B")) for (x in names(xs)) { cat(sprintf("==== variant %s, treatment %s ====\n", v, xs[x]))
  w <- sm[variant == v & treat == x][, cell := sprintf("%s | %s | %+.3f | %+.3f | %+.3f", f(d1819, se1819), f(d2022, se2022), slope, dt1819, dt2022)]
  print(as.data.frame(dcast(w, outcome ~ sample, value.var = "cell")[match(names(ys), outcome)][, outcome := ys[outcome]]), row.names = FALSE); cat("\n") }
cat("==== 2x2 Post x treatment (variant A: their form; B: dyad + year FE), SE in parentheses (White for A, origin clusters for B) ====\n")
for (x in names(xs)) for (k in names(ys)) { cat(sprintf("-- %s on %s\n", ys[k], xs[x]))
  w <- p2[treat == x & outcome == k][, cell := f(b, se)]; print(as.data.frame(dcast(w, sample ~ variant + post, value.var = "cell")), row.names = FALSE) }
cat("\n==== year by year, variant B (dyad + year FE), net_k and l_out on HighSALT and dSALT17 ====\n")
for (x in c("high6", "dsalt17")) for (k in c("net_k", "l_out")) { cat(sprintf("-- %s on %s (b, SE by origin)\n", ys[k], xs[x]))
  print(as.data.frame(dcast(ser[variant == "B" & treat == x & outcome == k][, cell := f(b, se)], y ~ sample, value.var = "cell")), row.names = FALSE) }
sink()
# figures
pl <- ser[variant == "B"][, `:=`(ol = factor(ys[outcome], ys), sl = factor(sample, names(smp)))]
mk <- \(x, ttl) ggplot(pl[treat == x], aes(y, b, colour = sl)) + facet_wrap(~ ol, scales = "free_y", ncol = 2) +
  annotate("rect", xmin = 2019.5, xmax = 2022.5, ymin = -Inf, ymax = Inf, alpha = .06) + geom_hline(yintercept = 0, colour = "grey50") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey60") +
  geom_ribbon(aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se, fill = sl), alpha = .1, colour = NA) + geom_line() + geom_point(size = 1) +
  scale_x_continuous(breaks = 2012:2022) + scale_colour_brewer(NULL, palette = "Dark2") + scale_fill_brewer(NULL, palette = "Dark2") +
  labs(x = "SOI file year (second year; moves during ~y)", y = "coefficient on treatment x year, ref 2017; 95% CI, SE by origin state", title = ttl,
       subtitle = "dyad + year FE; shaded = 2020-22 files; the 2017 reference is the inflated 1617 file (level shift only)") + theme_minimal(base_size = 8) + theme(legend.position = "bottom")
ggsave(file.path(FIG, "c20_dg_event_high6.png"), mk("high6", "Diop & Green's six high-SALT states x year: all dyads, without the 12 among CA NY FL TX, without the four"), width = 10, height = 7, dpi = 150, bg = "white")
ggsave(file.path(FIG, "c20_dg_event_dsalt.png"), mk("dsalt17", "dSALT (fixed at TY2017) x year: all dyads, without the 12 among CA NY FL TX, without the four"), width = 10, height = 7, dpi = 150, bg = "white")
