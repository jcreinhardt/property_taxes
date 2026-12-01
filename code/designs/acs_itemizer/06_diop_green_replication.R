# Diop & Green (2026, SSRN) replicated to the letter on 2011-2019, with their controls, and then on ACS flows (2026-11-06).
# Their data: SOI state-to-state migration (households = returns, AGI), 50 states, all ordered origin x destination
# dyads ("duplicates" kept except where noted), 2001-2019; their year t = SOI file t(t+1) (= our y1; our other scripts
# label it t+1). SALT = itemized state and local tax deductions / AGI (Table A.1; their Table 1 moments match the
# income-tax-only ratio, see the text output), dSALT = SALT_o - SALT_d, both at tax year t. Controls (Table A.1, column 4 of
# Table A.4): ln per-capita income, ln population, FHFA HPI level and % change, unemployment rate, real GDP growth, each
# for origin and destination (build/soi/13), plus the no-sales-tax destination indicator; no-income-tax destination
# indicator in interactions. White SEs. Here 2011-2019 (reference year 2011 instead of 2001), then 2011-2021.
# Tables: 2/3 (eq. 1-2, 2011-2017, out- and net out-migration), 4/5 (AGI), 6 (eq. 3, Post x dSALT), 7 (dSALT x year =
# Figure 10), 8 (AGI), 9 (eq. 4 DiD, HighSALT = CA NY CT PA MA IL, no origin FE), 10 (AGI). Then Figure 10 variants:
# dSALT fixed at TY2017, 2011-2021, origin-clustered SE, income + real-estate SALT, and the ACS flows (heads, hhwt;
# ACS survey year s = their year s - 1) with the same controls.
# Inputs: data/built/soi/state_dyads.csv (build/soi/10), data/built/exposure/soi_state_salt_panel.csv (build/soi/11),
#   data/built/exposure/state_controls.csv (build/soi/13), data/built/acs_itemizer/heads.parquet (02).
# Then the two subsamples without the big four (no dyad touching NY CA FL TX; only the 12 dyads among them dropped).
# Outputs: output/designs/acs_itemizer/06_diop_green.{txt,csv}, 06_subsamples{,_t6}.csv, figures/06_fig10.png,
#   06_fig10_variants.png, 06_fig10_subsamples.png; the dyad panels with controls for 07: data/built/soi/dg_dyad_panel_{soi,acs}.csv
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures"); BUILT <- file.path(DATA, "built/acs_itemizer")
HS <- c(6, 36, 9, 42, 25, 17)                                                           # CA NY CT PA MA IL
ctl <- fread(file.path(DATA, "built/exposure/state_controls.csv")); st50 <- sort(setdiff(ctl$fips, 11))
sp <- fread(file.path(DATA, "built/exposure/soi_state_salt_panel.csv"))[, .(fips, ty, s_inc = salt_inc / agi, s_ir = (salt_inc + salt_re) / agi, s_tot = salt_tot / agi)]
XV <- c("pc_income", "pop", "hpi", "dhpi", "unemp", "gdp_growth"); X <- paste(c(paste0(XV, "_o"), paste0(XV, "_d")), collapse = " + ")

build <- function(fl, yrs) {                                                             # fl: o, d, t, n1, agi ($k)
  g <- CJ(o = st50, d = st50, t = yrs)[o != d]; g <- merge(g, fl, by = c("o", "d", "t"), all.x = TRUE); g[is.na(n1), `:=`(n1 = 0, agi = 0)]
  g <- merge(g, g[, .(o = d, d = o, t, n1_rev = n1, agi_rev = agi)], by = c("o", "d", "t"))
  for (s in c("o", "d")) { g <- merge(g, setnames(copy(sp), c(s, "t", paste0(c("s_inc", "s_ir", "s_tot"), "_", s))), by = c(s, "t"))
    g <- merge(g, setnames(sp[ty == 2017, .(fips, s17 = s_inc)], c(s, paste0("s17_", s))), by = s)
    g <- merge(g, setnames(ctl[, c("fips", "year", XV, "nit", "nst"), with = FALSE], c(s, "t", paste0(c(XV, "nit", "nst"), "_", s))), by = c(s, "t")) }
  g[, `:=`(emig = n1 / 1e3, net = (n1 - n1_rev) / 1e3, agio = agi / 1e3, nagi = (agi - agi_rev) / 1e3, salt_o = s_inc_o, salt_d = s_inc_d, dsalt = s_inc_o - s_inc_d,
           dsalt_ir = s_ir_o - s_ir_d, dsalt17 = s17_o - s17_d, post = as.integer(t >= 2018), high = as.integer(o %in% HS), nit = nit_d, nst = nst_d, dup = as.integer(o < d))] }
dy <- fread(file.path(DATA, "built/soi/state_dyads.csv"))[o %in% st50 & d %in% st50, .(o, d, t = y1, n1, agi)]
D <- build(dy, 2011:2021)
h <- dq(sprintf("SELECT year, hhwt, statefip, migplac1, agi FROM read_parquet('%s') WHERE migrate1 = 3 AND migplac1 <= 56 AND year <> 2020", file.path(BUILT, "heads.parquet")))
A <- build(h[, .(n1 = sum(hhwt), agi = sum(hhwt * agi) / 1e3), by = .(o = migplac1, d = statefip, t = year - 1L)][o %in% st50 & d %in% st50], c(2011:2018, 2020))
cat("SOI dyad-years:", nrow(D), "| ACS dyad-years:", nrow(A), "\n")
fwrite(D, file.path(DATA, "built/soi/dg_dyad_panel_soi.csv")); fwrite(A, file.path(DATA, "built/soi/dg_dyad_panel_acs.csv"))   # for 07

dict <- c(salt_o = "SALT Origin", salt_d = "SALT Destination", dsalt = "dSALT", nit = "No-Income Tax", nst = "No-Sales Tax", post = "Post", high = "High SALT", t = "Year", o = "Origin", dsalt17 = "dSALT (2017)", dsalt_ir = "dSALT (inc+RE)",
          emig = "Out-migration", net = "Net out-migration", agio = "AGI outflow", nagi = "Net AGI outflow")
fe <- function(f, d, ...) feols(as.formula(f), d, vcov = "hetero", ...)
et <- function(ms, keep = "SALT|Post|High|Sales|Year") etable(ms, keep = keep, dict = dict, digits = 3, digits.stats = 3, fitstat = c("n", "ar2"), depvar = TRUE)
t23 <- function(y, d = D[t <= 2017]) list(fe(sprintf("%s ~ salt_o + salt_d + %s | o", y, X), d), fe(sprintf("%s ~ dsalt + %s | o", y, X), d), fe(sprintf("%s ~ dsalt + %s | o", y, X), d[dup == 1]),
                                        fe(sprintf("%s ~ salt_o + salt_o:nit + salt_d + nst + %s | o", y, X), d), fe(sprintf("%s ~ dsalt + dsalt:nit + nst + %s | o", y, X), d), fe(sprintf("%s ~ dsalt + dsalt:nit + nst + %s | o", y, X), d[dup == 1]))
t6 <- function(y, d = D[t <= 2019]) list(fe(sprintf("%s ~ dsalt + post + post:dsalt + %s | o", y, X), d), fe(sprintf("%s ~ dsalt + dsalt:nit + post + post:dsalt + post:dsalt:nit + nst + %s | o", y, X), d))
t7 <- function(y, d = D[t <= 2019], x = "dsalt", ref = 2011, vc = "hetero") feols(as.formula(sprintf("%s ~ %s + i(t, %s, ref = %d) + nst + %s | o + t", y, x, x, ref, X)), d, vcov = vc)
t9 <- function(y, d = D[t <= 2019]) list(fe(sprintf("%s ~ post + high + post:high + nst + %s", y, X), d), fe(sprintf("%s ~ post + high + high:nit + post:high + post:high:nit + nst + %s", y, X), d))
esd <- function(m, x = "dsalt") as.data.table(coeftable(m), keep.rownames = "term")[grepl("^t::", term), .(year = as.integer(sub("t::(\\d+):.*", "\\1", term)), b = Estimate, se = `Std. Error`)]

sink(file.path(OUT, "06_diop_green.txt"))
cat("Diop & Green (2026) on SOI files 1112-1920 (their years 2011-2019; our label = their year + 1), 50 states, all ordered dyads, White SEs, their controls.\n\n")
cat("== Table 1 moments, 2011-2019 (theirs 2001-2019: emig 1.297 sd 2.706; net sd 1.166; AGI 74.5 sd 190.7; net AGI sd 126.5; SALT 0.026 sd 0.015 max 0.068; dSALT sd 0.020; nit 0.181; nst 0.100; pc_income 10.60; pop 15.15; hpi 343; dhpi 0.034; unemp 5.57; gdp 1.79) ==\n")
m1 <- D[t <= 2019, .(variable = c("emig", "net", "agio", "nagi", "SALT inc only", "SALT inc+RE", "SALT total taxes", "dSALT inc", "dSALT inc+RE", "nit", "nst", "pc_income_o", "pop_o", "hpi_o", "dhpi_o", "unemp_o", "gdp_growth_o"),
                     mean = sapply(list(emig, net, agio, nagi, salt_o, s_ir_o, s_tot_o, dsalt, dsalt_ir, nit, nst, pc_income_o, pop_o, hpi_o, dhpi_o, unemp_o, gdp_growth_o), mean),
                     sd = sapply(list(emig, net, agio, nagi, salt_o, s_ir_o, s_tot_o, dsalt, dsalt_ir, nit, nst, pc_income_o, pop_o, hpi_o, dhpi_o, unemp_o, gdp_growth_o), sd),
                     min = sapply(list(emig, net, agio, nagi, salt_o, s_ir_o, s_tot_o, dsalt, dsalt_ir, nit, nst, pc_income_o, pop_o, hpi_o, dhpi_o, unemp_o, gdp_growth_o), min),
                     max = sapply(list(emig, net, agio, nagi, salt_o, s_ir_o, s_tot_o, dsalt, dsalt_ir, nit, nst, pc_income_o, pop_o, hpi_o, dhpi_o, unemp_o, gdp_growth_o), max))]
print(m1[, lapply(.SD, \(v) if (is.numeric(v)) signif(v, 4) else v)]); cat("obs:", nrow(D[t <= 2019]), "(theirs 46,256 for 19 years = 2,434.5 per year; 2,450 here)\n")
cat("\n== Table 2: out-migration pre-TCJA (2011-2017; theirs 2001-2017: SALT Origin 23.294 (7.386), SALT Dest -23.658 (1.197); dSALT 23.648 (1.185); col 5 dSALT 6.011, dSALT x NIT 30.415, NST 0.160) ==\n"); print(et(t23("emig")))
cat("\n== Table 3: net out-migration pre-TCJA (theirs: SALT Origin n.s., SALT Dest negative; dSALT positive; cols 5-6 dSALT x NIT about twice dSALT) ==\n"); print(et(t23("net")))
cat("\n== Table 4 / 5: AGI outflow and net AGI outflow pre-TCJA ($ millions; theirs net dSALT 1,060.9 / 1,270.7) ==\n"); print(et(t23("agio"))); print(et(t23("nagi")))
cat("\n== Table 6: Post x dSALT, 2011-2019 (theirs: out dSALT 23.273 (1.140), Post -0.135, Post x dSALT 19.576 (5.258); col 2 Post x dSALT 4.406 (4.624), Post x dSALT x NIT 86.204 (18.830); net dSALT 10.667 (0.557), Post x dSALT 24.475 (3.446); col 4 19.285 (3.573), x NIT 29.133 (10.352)) ==\n")
print(et(c(t6("emig"), t6("net"))))
cat("\n== Table 8: AGI, Post x dSALT ==\n"); print(et(c(t6("agio"), t6("nagi"))))
m7 <- list(emig = t7("emig"), net = t7("net")); cat("\n== Table 7 / Figure 10: dSALT x year, year + origin FE, ref 2011 (theirs ref 2001; re-based to 2011 by subtracting their 2011 coefficient: out 2012 +0.88, 2013 +1.66, 2014 +0.42, 2015 +2.14, 2016 +5.98, 2017 +2.67, 2018 +18.39, 2019 +25.16; net 2012 +1.51, 2013 +5.69, 2014 +1.62, 2015 +6.50, 2016 +12.91, 2017 +7.64, 2018 +21.10, 2019 +36.21) ==\n")
print(et(m7, keep = "SALT|Year"))
cat("\n== Table 9: DiD, HighSALT = CA NY CT PA MA IL, no origin FE (theirs: out Post -0.295, High 0.605, Post x High 0.633 (0.280); col 2 High x NIT 1.989, Post x High 0.506, Post x High x NIT 0.690; net High 0.716, Post x High 0.481 (0.158); col 4 0.346, x NIT 0.738) ==\n")
print(et(c(t9("emig"), t9("net")))); cat("\n== Table 10: AGI DiD ==\n"); print(et(c(t9("agio"), t9("nagi"))))

# ---- Figure 10 and variants ------------------------------------------------------------------------------------------------
dg <- data.table(year = 2011:2019, out = c(-1.503, -0.619, 0.153, -1.086, 0.641, 4.478, 1.165, 16.886, 23.654), out_se = c(4.562, 4.592, 4.440, 4.004, 4.479, 5.415, 4.651, 7.520, 8.195),
                 net = c(-4.806, -3.301, 0.887, -3.184, 1.697, 8.104, 2.833, 16.296, 31.405), net_se = c(1.977, 2.134, 2.362, 2.126, 2.576, 3.099, 2.618, 4.419, 5.652))
dg <- rbind(dg[, .(year, outcome = "Out-migration", b = out - out[1], se = out_se)], dg[, .(year, outcome = "Net out-migration", b = net - net[1], se = net_se)])[year > 2011][, variant := "Diop & Green Table 7 (ref 2001, re-based to 2011)"]
V <- rbindlist(list(
  rbindlist(lapply(names(m7), \(y) esd(m7[[y]])[, `:=`(outcome = dict[y], variant = "SOI 2011-19, their specification")])),
  rbindlist(lapply(c("emig", "net"), \(y) esd(t7(y, D[t <= 2019], vc = ~o))[, `:=`(outcome = dict[y], variant = "SOI 2011-19, SE clustered by origin")])),
  rbindlist(lapply(c("emig", "net"), \(y) esd(t7(y, D[t <= 2019], x = "dsalt17"))[, `:=`(outcome = dict[y], variant = "SOI 2011-19, dSALT fixed at TY2017")])),
  rbindlist(lapply(c("emig", "net"), \(y) esd(t7(y, D[t <= 2019], x = "dsalt_ir"))[, `:=`(outcome = dict[y], variant = "SOI 2011-19, SALT = income + real-estate tax")])),
  rbindlist(lapply(c("emig", "net"), \(y) esd(t7(y, D))[, `:=`(outcome = dict[y], variant = "SOI 2011-21, their specification")])),
  rbindlist(lapply(c("emig", "net"), \(y) esd(t7(y, D, x = "dsalt17"))[, `:=`(outcome = dict[y], variant = "SOI 2011-21, dSALT fixed at TY2017")])),
  rbindlist(lapply(c("emig", "net"), \(y) esd(t7(y, A))[, `:=`(outcome = dict[y], variant = "ACS flows 2011-20 (no 2019), their specification")])),
  rbindlist(lapply(c("emig", "net"), \(y) esd(t7(y, A, x = "dsalt17"))[, `:=`(outcome = dict[y], variant = "ACS flows, dSALT fixed at TY2017")]))))
cat("\n== Figure 10 variants (k households per dyad per unit dSALT, ref 2011) ==\n")
for (v in unique(V$variant)) for (y in c("Out-migration", "Net out-migration")) { r <- V[variant == v & outcome == y][order(year)]
  cat(sprintf("  %-48s %-18s %s\n", v, y, paste(sprintf("%d %+.1f (%.1f)", r$year, r$b, r$se), collapse = "; "))) }
cat("  ACS year t is the ACS survey year t+1 (moves in the 12 months before the interview); ACS 2020 is not used, so their 2019 is missing there.\n")
sink()
fwrite(rbind(V, dg, fill = TRUE), file.path(OUT, "06_diop_green.csv"))
V[, outcome := factor(outcome, c("Out-migration", "Net out-migration"))]; dg[, outcome := factor(outcome, levels(V$outcome))]
p1 <- ggplot(rbind(V[variant == "SOI 2011-19, their specification"], dg)[, variant := factor(variant, c("SOI 2011-19, their specification", "Diop & Green Table 7 (ref 2001, re-based to 2011)"))], aes(year, b, colour = variant)) +
  geom_hline(yintercept = 0) + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey40") + geom_pointrange(aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se), position = position_dodge(width = .5), size = .3) +
  facet_wrap(~outcome, ncol = 1, scales = "free_y") + scale_colour_manual(values = c(unname(COL_SIDE["high"]), "grey45"), name = NULL) + scale_x_continuous(breaks = 2012:2019) +
  labs(x = "their year (SOI file t/t+1)", y = "dSALT x year, k households per dyad per unit dSALT (base 2011)", title = "Diop & Green (2026) Figure 10 replicated: dSALT x year with their controls, origin + year FE, White 95% CI",
       subtitle = "SOI state files 2011-2019, 50 states, 22,050 dyad-years; grey = their Table 7 estimates shifted to the 2011 base") + theme_ptax()
ggsave(file.path(FIG, "06_fig10.png"), p1, width = 8, height = 7, dpi = 150)
p2 <- ggplot(V, aes(year, b, colour = variant)) + geom_hline(yintercept = 0) + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey40") +
  geom_pointrange(aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se), position = position_dodge(width = .7), size = .2) + facet_wrap(~outcome, ncol = 1, scales = "free_y") +
  scale_colour_brewer(palette = "Dark2", name = NULL) + scale_x_continuous(breaks = 2012:2021) + guides(colour = guide_legend(ncol = 2)) +
  labs(x = "their year (SOI file t/t+1; ACS survey year t+1)", y = "k households per dyad per unit dSALT (base 2011)", title = "Figure 10 variants: regressor, years, SEs, data source") + theme_ptax()
ggsave(file.path(FIG, "06_fig10_variants.png"), p2, width = 10, height = 8, dpi = 150)

# ---- Subsamples: the big four (NY CA FL TX) ---------------------------------------------------------------------------------
# (i) drop every dyad with one of the four as origin or destination (46 x 45 = 2,070 dyads per year);
# (ii) drop only the 12 ordered dyads among the four (4 x 3; the six unordered pairs seen from both ends), 2,438 per year.
B4 <- c(36, 6, 12, 48)
subs <- list(`all dyads` = quote(TRUE), `excl. any flow into or out of NY CA FL TX` = quote(!(o %in% B4) & !(d %in% B4)), `excl. only the 12 flows among NY CA FL TX` = quote(!(o %in% B4 & d %in% B4)))
S <- rbindlist(lapply(names(subs), \(s) { ds <- D[eval(subs[[s]])]; da <- A[eval(subs[[s]])]
  rbindlist(list(rbindlist(lapply(c("emig", "net"), \(y) esd(t7(y, ds[t <= 2019]))[, `:=`(outcome = dict[y], source = "SOI 2011-19, their specification", sub = s, n = nrow(ds[t <= 2019]))])),
                 rbindlist(lapply(c("emig", "net"), \(y) esd(t7(y, ds))[, `:=`(outcome = dict[y], source = "SOI 2011-21, their specification", sub = s, n = nrow(ds))])),
                 rbindlist(lapply(c("emig", "net"), \(y) esd(t7(y, ds[t <= 2019], x = "dsalt17"))[, `:=`(outcome = dict[y], source = "SOI 2011-19, dSALT fixed at TY2017", sub = s, n = nrow(ds[t <= 2019]))])),
                 rbindlist(lapply(c("emig", "net"), \(y) esd(t7(y, da))[, `:=`(outcome = dict[y], source = "ACS flows 2011-20, their specification", sub = s, n = nrow(da))])))) }))
S6 <- rbindlist(lapply(names(subs), \(s) { ds <- D[eval(subs[[s]])][t <= 2019]
  rbindlist(lapply(c("emig", "net"), \(y) { m <- t6(y, ds)[[1]]; data.table(sub = s, outcome = dict[y], n = nobs(m), dsalt = coef(m)["dsalt"], dsalt_se = se(m)["dsalt"], post_dsalt = coef(m)["dsalt:post"], post_dsalt_se = se(m)["dsalt:post"]) })) }))
sink(file.path(OUT, "06_diop_green.txt"), append = TRUE)
cat("\n== Subsamples: without the big four. Table 6 (Post x dSALT, 2011-19, their controls, White SE) ==\n"); print(S6[, lapply(.SD, \(v) if (is.numeric(v)) round(v, 2) else v)])
cat("\n== Subsamples: Table 7 / Figure 10 (dSALT x year, ref 2011) ==\n")
for (s in names(subs)) for (src in unique(S$source)) for (y in c("Out-migration", "Net out-migration")) { r <- S[sub == s & source == src & outcome == y][order(year)]
  cat(sprintf("  %-44s %-38s %-18s n=%5d | %s\n", s, src, y, r$n[1], paste(sprintf("%d %+.1f (%.1f)", r$year, r$b, r$se), collapse = "; "))) }
sink()
fwrite(S, file.path(OUT, "06_subsamples.csv")); fwrite(S6, file.path(OUT, "06_subsamples_t6.csv"))
S[, `:=`(outcome = factor(outcome, c("Out-migration", "Net out-migration")), sub = factor(sub, names(subs)), source = factor(source, unique(source)))]
p3 <- ggplot(S, aes(year, b, colour = sub)) + geom_hline(yintercept = 0) + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey40") +
  geom_pointrange(aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se), position = position_dodge(width = .6), size = .2) + facet_grid(outcome ~ source, scales = "free_y") +
  scale_colour_manual(values = c("grey40", unname(COL_SIDE)), name = NULL) + scale_x_continuous(breaks = 2012:2021) + guides(colour = guide_legend(nrow = 1)) +
  labs(x = "their year (SOI file t/t+1; ACS survey year t+1)", y = "dSALT x year, k households per dyad per unit dSALT (base 2011)", title = "Diop & Green Figure 10 without the big four: all dyads / no dyad touching NY CA FL TX / only the 12 dyads among them dropped",
       subtitle = "their specification and controls, origin + year FE, White 95% CI") + theme_ptax() + theme(axis.text.x = element_text(angle = 45, hjust = 1))
ggsave(file.path(FIG, "06_fig10_subsamples.png"), p3, width = 13, height = 7, dpi = 150)
cat(readLines(file.path(OUT, "06_diop_green.txt")), sep = "\n")
