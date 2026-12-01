# The literature's event studies, reproduced on the ACS itemiser build (2026-11-06).
# The cell / household event studies of 03 and 04 are a different object from the papers' figures: they regress an
# out-migration *rate* of an origin x income x age cell on a continuous within-state exposure. The papers plot
#  (A) Drukker (2025, ITAX) Fig. 4, eq. 10: ln(N_jt / N_kt), the relative *stock* of top-1%-AGI households in state pair
#      (j, k), on ln(tau_j / tau_k) x year, tau = post-2017 federal tax price of SALT for that household in each state;
#      state j, k and year FE; three-way clustering (origin-year, destination-year, pair); 90% CI; year 0 = 2018.
#      Here: ACS heads with AGI >= the national (hhwt) 99th percentile of the year; tau_j = 1 - sum(mtr18 x min(SALT, 10k)) /
#      sum(SALT) over 2015-17 top-1% non-interstate-movers of state j (the 2018-law deduction value per dollar of SALT);
#      housing-supply adjustment zeta = 1 (his columns 3-4); 2020 absent (experimental ACS), 2021 added; also the
#      treated-minus-control version with the 65th-75th percentile band as the "70th percentile" household.
#  (B) Diop & Green (2026, SSRN) Fig. 10 / Table 7: state-to-state out-migration and net out-migration in thousands of
#      households on dSALT + dSALT x year | origin + year FE, White SE, dSALT = SALT_o - SALT_d with SALT = itemized state
#      and local income tax deductions / AGI (time-varying; also fixed at TY2017 as in notebook 2026-10-27), reference =
#      first year. Here on ACS flows (migplac1 -> statefip, hhwt) next to the SOI state files; 50 states, no DC; our year
#      label = ACS survey year = second year of the SOI file (their label is one lower: their "2019" is our 2020, which the
#      ACS does not have).
#  (C) The project's own Figure 2 design (code/paper/fig2_mover_rates_acs.R): mover rate of heads in 3-pp percentile bands
#      of the itemiser index around the 2017 itemisation cutoff, mover ~ i(year, treated, ref 2017) + age + nchild |
#      state x year + treated, treated = the two bands above the cutoff, control = the two below; MFJ and childless singles.
# Inputs: data/built/acs_itemizer/heads.parquet (02), data/built/exposure/soi_state_salt_panel.csv (build/soi/11),
#         data/built/soi/state_dyads.csv (build/soi/10).
# Outputs: output/designs/acs_itemizer/05_paper_es.{txt,csv}, figures/05_drukker_fig4.png, 05_diop_green_fig10.png, 05_fig2_bands.png
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures"); BUILT <- file.path(DATA, "built/acs_itemizer")
HS <- c(6, 36, 34, 9, 25, 24, 17, 11)
fmt <- \(b, s) sprintf("%+.3f (%.3f)", b, s)
h <- dq(sprintf("SELECT year, hhwt, statefip, age, nchild, fstatus, agi, migrate1, migplac1, salt, mtr18, frate, idx, item17 FROM read_parquet('%s') WHERE year <> 2020", file.path(BUILT, "heads.parquet")))
if (max(h$frate, na.rm = TRUE) > 1) h[, frate := frate / 100]
YRS <- sort(unique(h$year)); res <- list()
sink(file.path(OUT, "05_paper_es.txt"))
cat("Literature event studies on the ACS itemiser build. Years", paste(YRS, collapse = " "), "(2020 dropped).\n")

# ---- (A) Drukker Fig. 4 ------------------------------------------------------------------------------------------------------
wq <- function(x, w, p) { o <- order(x); x[o][which(cumsum(w[o]) / sum(w) >= p)[1]] }
cut99 <- h[, .(p99 = wq(agi, hhwt, .99), p65 = wq(agi, hhwt, .65), p75 = wq(agi, hhwt, .75)), by = year]
h <- merge(h, cut99, by = "year"); h[, `:=`(top = agi >= p99, ctl = agi >= p65 & agi < p75)]
tau <- h[year %in% 2015:2017 & top & migrate1 != 3L & salt > 0, .(tau_post = 1 - sum(hhwt * mtr18 * pmin(salt, 1e4)) / sum(hhwt * salt), tau_pre = 1 - sum(hhwt * frate * salt) / sum(hhwt * salt),
                                                               salt = weighted.mean(salt, hhwt), n = .N), by = .(statefip)][order(tau_post)]
cat("\n== (A) Drukker Fig. 4: tax price of SALT for the top-1% household after 2017, tau_j = 1 - deduction value / SALT (2015-17 top-1% heads of state j; pre-law tau for comparison) ==\n")
print(tau[, .(statefip, n, salt = round(salt), tau_pre = round(tau_pre, 3), tau_post = round(tau_post, 3))][c(1:8, (.N - 7):.N)])
cat(sprintf("SD of ln tau_post across states %.3f (pre-law %.3f)\n", sd(log(tau$tau_post)), sd(log(tau$tau_pre))))
N <- h[, .(n99 = sum(hhwt * top), n70 = sum(hhwt * ctl), n_all = sum(hhwt), k99 = sum(top)), by = .(statefip, year)]
cat("\nTop-1% households (hhwt, share of US) in the eight high-SALT states by year:\n")
print(N[, .(share_hs = round(100 * sum(n99[statefip %in% HS]) / sum(n99), 2), share_hs_all_hh = round(100 * sum(n_all[statefip %in% HS]) / sum(n_all), 2), heads_hs = sum(k99[statefip %in% HS])), by = year][order(year)])
st <- sort(unique(N$statefip))
P <- merge(CJ(j = st, k = st, year = YRS)[j < k], N[, .(j = statefip, year, n99j = n99, n70j = n70)], by = c("j", "year"))
P <- merge(P, N[, .(k = statefip, year, n99k = n99, n70k = n70)], by = c("k", "year"))
P <- merge(P, tau[, .(j = statefip, tj = tau_post)], by = "j"); P <- merge(P, tau[, .(k = statefip, tk = tau_post)], by = "k")
P[, `:=`(y99 = log(n99j) - log(n99k), y70 = log(n70j) - log(n70k), x = log(tj) - log(tk), jt = paste(j, year), kt = paste(k, year), jk = paste(j, k), post = as.integer(year >= 2018))]
P[, yddd := y99 - y70]
stopifnot(all(is.finite(P$y99)), all(is.finite(P$x)))
esA <- function(y, d) { m <- feols(as.formula(sprintf("%s ~ i(year, x, ref = 2017) | j + k + year", y)), d, cluster = ~jt + kt + jk)
  as.data.table(coeftable(m), keep.rownames = "t")[, .(year = as.integer(sub("year::(\\d+):x", "\\1", t)), b = Estimate, se = `Std. Error`)] }
ddA <- function(y, d) { m <- feols(as.formula(sprintf("%s ~ post:x | j + k + year", y)), d, cluster = ~jt + kt + jk); c(b = unname(coef(m)), se = unname(se(m))) }
A <- rbind(esA("y99", P)[, panel := "top 1% stock"], esA("yddd", P)[, panel := "top 1% minus 65-75th pct stock"])
res$A <- copy(A)[, `:=`(design = "A Drukker", source = "ACS")]
cat("\nEvent study: ln(N_jt/N_kt) ~ ln(tau_j/tau_k) x year | j + k + year, 1,275 state pairs, ref 2017, three-way clustered SE (paper: 90% CI):\n")
print(dcast(A, panel ~ year, value.var = c("b", "se"))[, lapply(.SD, \(v) if (is.numeric(v)) round(v, 3) else v)])
for (yy in c("y99", "yddd")) { d1 <- ddA(yy, P[year <= 2019]); d2 <- ddA(yy, P)
  cat(sprintf("  %-6s 2x2 DiD post x ln(tau_j/tau_k): 2018-19 %s | incl. 2021 %s   (Drukker Table 4, unadjusted: -0.59 to -0.35)\n", yy, fmt(d1["b"], d1["se"]), fmt(d2["b"], d2["se"]))) }
pA <- ggplot(A, aes(year, b)) + geom_hline(yintercept = 0) + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey40") +
  geom_ribbon(aes(ymin = b - 1.645 * se, ymax = b + 1.645 * se), alpha = .15, fill = COL_SIDE["high"]) + geom_line(colour = COL_SIDE["high"]) + geom_point(colour = COL_SIDE["high"]) +
  facet_wrap(~panel) + scale_x_continuous(breaks = YRS) + labs(x = NULL, y = "coefficient on ln(tau_j / tau_k) (elasticity of the relative stock)",
  title = "Drukker (2025) Fig. 4 on the ACS: relative stock of top-1%-AGI households by state pair, 90% CI", subtitle = "tau = post-2017 tax price of SALT for the top-1% household; state j, k and year FE; ref. 2017; 2020 missing") + theme_ptax()
ggsave(file.path(FIG, "05_drukker_fig4.png"), pA, width = 9, height = 4.2, dpi = 150)

# ---- (B) Diop & Green Fig. 10 ------------------------------------------------------------------------------------------------
sp <- fread(file.path(DATA, "built/exposure/soi_state_salt_panel.csv"))[, .(fips, ty, salt = salt_inc / agi)]
cat(sprintf("\n== (B) Diop & Green Fig. 10: SALT panel tax years %s ==\n", paste(range(sp$ty), collapse = "-")))
mk_dyads <- function(fl, yrs) { g <- CJ(o = st50, d = st50, year = yrs)[o != d]; g <- merge(g, fl, by = c("o", "d", "year"), all.x = TRUE); g[is.na(f), f := 0]
  g <- merge(g, g[, .(o = d, d = o, year, f_rev = f)], by = c("o", "d", "year")); g[, net := f - f_rev]
  g <- merge(g, sp[, .(o = fips, ty, salt_o = salt)][, year := ty + 1][, -"ty"], by = c("o", "year"), all.x = TRUE); g <- merge(g, sp[, .(d = fips, ty, salt_d = salt)][, year := ty + 1][, -"ty"], by = c("d", "year"), all.x = TRUE)
  g <- merge(g, sp[ty == 2017, .(o = fips, s17_o = salt)], by = "o"); g <- merge(g, sp[ty == 2017, .(d = fips, s17_d = salt)], by = "d")
  g[, `:=`(dsalt = salt_o - salt_d, dsalt17 = s17_o - s17_d)]; g[!is.na(dsalt)] }
st50 <- setdiff(st, 11)
fa <- h[migrate1 == 3L & migplac1 %in% st50 & statefip %in% st50, .(f = sum(hhwt) / 1e3), by = .(o = migplac1, d = statefip, year)]
dy <- fread(file.path(DATA, "built/soi/state_dyads.csv"))[o %in% st50 & d %in% st50, .(o, d, year = y1 + 1L, f = n1 / 1e3)]
DA <- mk_dyads(fa, YRS); DS <- mk_dyads(dy, sort(unique(dy$year)))
cat("ACS dyads:", nrow(DA), "years", paste(range(DA$year), collapse = "-"), "| SOI dyads:", nrow(DS), "years", paste(range(DS$year), collapse = "-"), "\n")
cat("Mean out-flow per dyad (k households) by year, ACS vs SOI:\n"); print(merge(DA[, .(acs = round(mean(f), 3)), by = year], DS[, .(soi = round(mean(f), 3), dsalt_sd = round(sd(dsalt), 4)), by = year], by = "year", all = TRUE)[order(year)])
esB <- function(y, x, d, ref) { m <- feols(as.formula(sprintf("%s ~ %s + i(year, %s, ref = %d) | o + year", y, x, x, ref)), d, vcov = "hetero")
  as.data.table(coeftable(m), keep.rownames = "t")[grepl("^year::", t), .(year = as.integer(sub(sprintf("year::(\\d+):%s", x), "\\1", t)), b = Estimate, se = `Std. Error`)][, main := coef(m)[x]] }
YS <- c(f = "out-migration", net = "net out-migration"); XS <- c(dsalt = "dSALT time-varying (paper)", dsalt17 = "dSALT fixed at TY2017")
B <- rbindlist(lapply(c("ACS", "SOI"), \(s) { d <- if (s == "ACS") DA else DS
  rbindlist(lapply(names(YS), \(yy) rbindlist(lapply(names(XS), \(xx) esB(yy, xx, d, 2012L)[, `:=`(source = s, outcome = YS[yy], x = XS[xx])])))) }))
B[, panel := paste(outcome, "|", source)]; res$B <- copy(B)[, design := "B Diop-Green"]
cat("\nEvent study: y ~ dSALT + dSALT x year | origin + year, White SE, k households per dyad per unit dSALT, ref 2012 (paper: ref 2001, their labels one year lower):\n")
for (s in c("ACS", "SOI")) for (xx in unique(B$x)) { cat(sprintf("  [%s, %s]\n", s, xx))
  for (yy in unique(B$outcome)) { r <- B[source == s & x == xx & outcome == yy][order(year)]
    cat(sprintf("    %-18s main %6.1f | %s\n", yy, r$main[1], paste(sprintf("%d %s", r$year, sprintf("%+.1f (%.1f)", r$b, r$se)), collapse = "; "))) } }
cat("  D&G Table 7 (ref 2001, their labels): out 2016 +4.5 (5.4), 2017 +1.2 (4.7), 2018 +16.9 (7.5), 2019 +23.7 (8.2); net 2016 +8.1 (3.1), 2017 +2.8 (2.6), 2018 +16.3 (4.4), 2019 +31.4 (5.7)\n")
pB <- ggplot(B, aes(year, b, colour = x)) + geom_hline(yintercept = 0) + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey40") +
  geom_pointrange(aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se), position = position_dodge(width = .5), size = .25) + facet_wrap(~panel, scales = "free_y") +
  scale_colour_manual(values = unname(COL_SIDE), name = NULL) + scale_x_continuous(breaks = 2012:2022) +
  labs(x = NULL, y = "k households per dyad per unit dSALT (ref. 2012)", title = "Diop & Green (2026) Fig. 10 on ACS flows and on the SOI files: dSALT x year, origin + year FE, 95% CI",
       subtitle = "year = ACS survey year = second year of the SOI file (their labels are one lower); ACS has no 2020") + theme_ptax() + theme(axis.text.x = element_text(angle = 45, hjust = 1))
ggsave(file.path(FIG, "05_diop_green_fig10.png"), pB, width = 10, height = 6, dpi = 150)

# ---- (C) the project's Figure 2 design -------------------------------------------------------------------------------------
cat("\n== (C) Figure-2 design: 3-pp percentile bands of the itemiser index around the 2017 itemisation cutoff ==\n")
h[, grp := fifelse(fstatus == "MFJ", "MFJ", fifelse(fstatus == "Single" & nchild == 0, "singles, no children", NA_character_))]
hc <- h[!is.na(grp) & migrate1 %in% 1:4]
hc[, pct := (frank(idx, ties.method = "average") - 1) / (.N - 1), by = .(year, grp)]
anc <- hc[year == 2017, .(p = mean(item17 == 0)), by = grp]; hc <- merge(hc, anc, by = "grp")
hc[, band := fifelse(pct >= p - .06 & pct < p, "control (q-2, q-1)", fifelse(pct >= p & pct < p + .06, "treated (q+1, q+2)", NA_character_))]
hc <- hc[!is.na(band)][, `:=`(treated = as.integer(band == "treated (q+1, q+2)"), mover = as.integer(migrate1 %in% 2:4), inter = as.integer(migrate1 == 3L), sy = paste(statefip, year))]
print(anc[, .(grp, anchor_pct = round(100 * p, 1))])
print(hc[, .(n = .N, item17 = round(mean(item17), 3), mover = round(100 * mean(mover), 2), interstate = round(100 * mean(inter), 2)), by = .(grp, band)][order(grp, band)])
esC <- function(y, d) { m <- feols(as.formula(sprintf("%s ~ i(year, treated, ref = 2017) + age + nchild | sy + treated", y)), d, cluster = ~statefip)
  as.data.table(coeftable(m), keep.rownames = "t")[grepl("^year::", t), .(year = as.integer(sub("year::(\\d+):treated", "\\1", t)), b = 100 * Estimate, se = 100 * `Std. Error`)] }
C <- rbindlist(lapply(unique(hc$grp), \(g) rbindlist(lapply(c(mover = "any move", inter = "interstate move"), \(yy) esC(names(which(c(mover = "any move", inter = "interstate move") == yy)), hc[grp == g])[, `:=`(grp = g, outcome = yy)]))))
res$C <- copy(C)[, `:=`(design = "C Figure 2", source = "ACS")]
cat("\nmover ~ i(year, treated, ref 2017) + age + nchild | state x year + treated, pp, SE by state:\n")
for (g in unique(C$grp)) for (yy in unique(C$outcome)) { r <- C[grp == g & outcome == yy][order(year)]; cat(sprintf("  %-22s %-16s %s\n", g, yy, paste(sprintf("%d %+.2f (%.2f)", r$year, r$b, r$se), collapse = "; "))) }
pC <- ggplot(C, aes(year, b, colour = grp)) + geom_hline(yintercept = 0) + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey40") +
  geom_pointrange(aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se), position = position_dodge(width = .5), size = .25) + facet_wrap(~outcome, scales = "free_y") +
  scale_colour_manual(values = unname(COL_SIDE), name = NULL) + scale_x_continuous(breaks = YRS) +
  labs(x = NULL, y = "treated - control mover rate (pp), ref. 2017", title = "Figure-2 design on the itemiser index: bands just above vs just below the 2017 itemisation cutoff",
       subtitle = "3-pp percentile bands of the index within year x filing group; state x year FE, age and children; 95% CI, SE by state") + theme_ptax()
ggsave(file.path(FIG, "05_fig2_bands.png"), pC, width = 9, height = 4.2, dpi = 150)
sink()
fwrite(rbindlist(res, fill = TRUE), file.path(OUT, "05_paper_es.csv"))
cat(readLines(file.path(OUT, "05_paper_es.txt")), sep = "\n")
