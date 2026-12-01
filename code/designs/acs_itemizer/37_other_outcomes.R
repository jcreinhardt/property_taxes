# Other outcomes in the pair-FE rate-differential design (2026-11-09): does the cap change WHO moves and how much income
# moves between states, beyond the number of movers? Origin x destination x year cells; treatment ddiff = DIFF_o - DIFF_d,
# DIFF = 2018 - 2017 change in the post-itemisation state income tax rate (12, pp of AGI; > 0 where the origin's rate rose
# more), x Post (pre 2015-17, post 2018-19; ACS post 2018 + 2020 and 2018 alone) and x year (ref 2017); pair + year FE;
# three-way clustered SE (pair, origin-year, destination-year); all dyads, unweighted cells as in 31/32. Placebo: Post =
# 2016-17 vs 2013-15. SOI (returns, t = first year of the file, 2011-19): log AGI per return, log exemptions per return,
# log AGI outflow, net AGI outflow per 1,000 of origin AGI, out-migration log odds (31). ACS household heads (hhwt; t =
# survey year - 1; no 2019): movers' log mean AGI, shares with AGI >= 100k / 200k and their log rates (movers / origin
# stock of such heads), share hypothetical itemisers, mean age, share married, share with children; out-migration log
# odds for reference. Alternative treatment x = [dln(1 - tau)]_d - [dln(1 - tau)]_o (log units, 31) for SOI (a), ACS (f).
# The IRS state-to-state files in data/SOI/migration_state carry no AGI-class breakdown (n1, n2, AGI only), so no
# high- vs low-AGI SOI flow outcome. Logs: cells with zero or negative flow / AGI dropped.
# Inputs: data/built/soi/dg_dyad_panel_soi.csv (06), data/built/soi/state_dyads.csv (n2), data/built/exposure/soi_state_salt_panel.csv,
#   data/built/acs_itemizer/heads_hyp.parquet (19), output/designs/acs_itemizer/12_rates_states.csv.
# Outputs: output/designs/acs_itemizer/37_other_outcomes.{txt,csv}, figures/37_es_soi.png, figures/37_es_acs.png
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures"); BUILT <- file.path(DATA, "built/acs_itemizer")
W <- fread(file.path(OUT, "12_rates_states.csv"))[, .(fips, DIFF, T = log(1 - tau_2018 / 100) - log(1 - tau_2017 / 100))]; st50 <- setdiff(W$fips, 11)
sp <- fread(file.path(DATA, "built/exposure/soi_state_salt_panel.csv"))[, .(o = fips, t = ty, N_o = n1, AGI_o = agi)]
tr <- function(d) { d <- merge(d, W[, .(o = fips, D_o = DIFF, T_o = T)], by = "o"); d <- merge(d, W[, .(d = fips, D_d = DIFF, T_d = T)], by = "d")
  d[, `:=`(ddiff = D_o - D_d, x = T_d - T_o, od = paste(o, d), ot = paste(o, t), dt = paste(d, t))][] }
# SOI dyads
S <- fread(file.path(DATA, "built/soi/dg_dyad_panel_soi.csv"))[t <= 2019, .(o, d, t, n1, agi, n1_rev, agi_rev)]
S <- merge(S, fread(file.path(DATA, "built/soi/state_dyads.csv"))[, .(o, d, t = y1, n2)], by = c("o", "d", "t"), all.x = TRUE); S <- merge(S, sp, by = c("o", "t"))
S[, out_all := sum(pmax(n1, 0)), by = .(o, t)]; S <- tr(S); ok <- function(...) Reduce(`&`, list(...))
S[, `:=`(lagi_pr = fifelse(ok(n1 > 0, agi > 0), log(pmax(agi, 1) / pmax(n1, 1)), NA_real_), lhh = fifelse(ok(n1 > 0, n2 > 0), log(pmax(n2, 1) / pmax(n1, 1)), NA_real_),
         lagi = fifelse(agi > 0, log(pmax(agi, 1)), NA_real_), netagi = fifelse(ok(n1 > 0, n1_rev > 0), 1e3 * (agi - agi_rev) / AGI_o, NA_real_), lo = fifelse(n1 > 0, log(pmax(n1, 1) / (N_o - out_all)), NA_real_))]
cat(sprintf("SOI dyad-years 2011-19: %d; n1 <= 0: %d, agi <= 0: %d, n2 missing or <= 0: %d, reverse flow <= 0: %d\n", nrow(S), S[n1 <= 0, .N], S[agi <= 0, .N], S[is.na(n2) | n2 <= 0, .N], S[n1_rev <= 0, .N]))
# ACS household-head flows
h <- dq(sprintf("SELECT year, hhwt, statefip, migrate1, migplac1, agi, age, married, nchild, item_hyp FROM read_parquet('%s') WHERE year <> 2020 AND migrate1 BETWEEN 0 AND 3 AND NOT (migrate1 = 3 AND migplac1 > 56)", file.path(BUILT, "heads_hyp.parquet")))
h[, `:=`(o = fifelse(migrate1 == 3L, migplac1, statefip), t = as.integer(year) - 1L, hi1 = agi >= 1e5, hi2 = agi >= 2e5)]; h <- h[o %in% st50]
N <- h[, .(N_o = sum(hhwt), N1_o = sum(hhwt * hi1), N2_o = sum(hhwt * hi2), out_all = sum(hhwt * (migrate1 == 3L & statefip %in% st50 & statefip != o))), by = .(o, t)]
A <- h[migrate1 == 3L & statefip %in% st50 & statefip != o, .(nh = .N, f = sum(hhwt), magi = weighted.mean(agi, hhwt), s100 = weighted.mean(hi1, hhwt), s200 = weighted.mean(hi2, hhwt), f1 = sum(hhwt * hi1), f2 = sum(hhwt * hi2),
  sitem = weighted.mean(item_hyp, hhwt), mage = weighted.mean(age, hhwt), smar = weighted.mean(married, hhwt), skid = weighted.mean(nchild > 0, hhwt)), by = .(o, d = statefip, t)]
A <- tr(merge(A, N, by = c("o", "t")))[, `:=`(lmagi = fifelse(magi > 0, log(pmax(magi, 1)), NA_real_), lr100 = fifelse(f1 > 0, log(pmax(f1, 1e-9) / N1_o), NA_real_), lr200 = fifelse(f2 > 0, log(pmax(f2, 1e-9) / N2_o), NA_real_), lo = log(f / (N_o - out_all)))]
cat(sprintf("ACS cells with movers: %d of %d possible; unweighted movers per cell: median %d, mean %.1f; cells with mean AGI <= 0: %d\n", nrow(A), 2450L * uniqueN(A$t), as.integer(median(A$nh)), mean(A$nh), A[magi <= 0, .N]))
Y <- rbind(data.table(src = "SOI", y = c("lagi_pr", "lhh", "lagi", "netagi", "lo"), lab = c("(a) log AGI per return", "(b) log exemptions per return", "(c) log AGI outflow", "(d) net AGI outflow per 1,000 origin AGI", "(e) out-migration log odds")),
           data.table(src = "ACS", y = c("lmagi", "s100", "lr100", "s200", "lr200", "sitem", "mage", "smar", "skid", "lo"), lab = c("(f) log mean AGI of movers", "(g) share AGI >= 100k", "(g') log movers AGI >= 100k / stock", "(h) share AGI >= 200k", "(h') log movers AGI >= 200k / stock",
             "(i) share hyp. itemisers", "(j) mean age", "(k) share married", "(l) share with children", "(e') out-migration log odds")))
DT <- list(SOI = S, ACS = A)
pdd <- function(d, y, z, pre, post) { q <- d[t %in% c(pre, post) & is.finite(get(y))][, pp := as.integer(t %in% post)]; m <- feols(as.formula(sprintf("%s ~ pp:%s | od + t", y, z)), q, vcov = ~od + ot + dt)
  k <- grep("pp", names(coef(m)))[1]; data.table(b = unname(coef(m)[k]), se = unname(se(m)[k]), n = nobs(m), ybar = q[t %in% pre, mean(get(y))]) }
es <- function(d, y, z) { m <- feols(as.formula(sprintf("%s ~ i(t, %s, ref = 2017) | od + t", y, z)), d[is.finite(get(y))], vcov = ~od + ot + dt); k <- grep("^t::", names(coef(m)))
  data.table(spec = paste0("es", sub("t::(\\d+):.*", "\\1", names(coef(m))[k])), b = unname(coef(m)[k]), se = unname(se(m)[k]), n = nobs(m), ybar = NA_real_) }
PO <- list(SOI = list(post = 2018:2019), ACS = list(post = c(2018L, 2020L), post2018 = 2018L))
run <- function(i, z) { s <- Y$src[i]; d <- DT[[s]]; y <- Y$y[i]
  r <- rbind(rbindlist(lapply(names(PO[[s]]), \(p) pdd(d, y, z, 2015:2017, PO[[s]][[p]])[, spec := p])), pdd(d, y, z, 2013:2015, 2016:2017)[, spec := "placebo"], es(d, y, z))
  r[, `:=`(src = s, y = y, outcome = Y$lab[i], treat = z)] }
R <- rbind(rbindlist(lapply(seq_len(nrow(Y)), run, z = "ddiff")), rbindlist(lapply(which(Y$y %in% c("lagi_pr", "lmagi")), run, z = "x")))
fwrite(R, file.path(OUT, "37_other_outcomes.csv"))
f3 <- function(r, s) { r <- r[spec == s]; if (!nrow(r)) return(sprintf("%-17s", "")); sprintf("%+8.4f (%.4f)", r$b, r$se) }
options(width = 250); sink(file.path(OUT, "37_other_outcomes.txt"))
cat("Other outcomes, origin x destination x year cells, pair + year FE, three-way SE (pair, origin-year, destination-year), all dyads, unweighted.\n")
cat("Treatment ddiff = DIFF_o - DIFF_d (pp of AGI, 2018-17 change in the post-itemisation state income tax rate, 12); coefficients per pp. Post: SOI 2018-19 vs 2015-17; ACS 2018 + 2020 (and 2018 alone) vs 2015-17 (t = survey year - 1, no 2019).\n")
cat("Placebo: 2016-17 vs 2013-15. ES: x year, ref 2017. n = cells in the Post regression. ybar = pre-period mean of the outcome. Shares in [0, 1]; age in years; (d) per 1,000 of origin AGI.\n")
cat("No AGI-class SOI state-to-state files in data/SOI (the migration_state files carry n1, n2, AGI only): high- vs low-AGI flows only from the ACS.\n\n")
cat(sprintf("%-4s %-38s %-7s %-19s %-19s %-19s %-19s %-19s %6s %9s\n", "src", "outcome", "treat", "Post", "Post 2018 only", "placebo 16-17", "ES 2018", "ES 2019 / 2020", "n", "ybar"))
for (z in c("ddiff", "x")) for (i in seq_len(nrow(Y))) { r <- R[treat == z & y == Y$y[i] & src == Y$src[i]]; if (!nrow(r)) next
  cat(sprintf("%-4s %-38s %-7s %-19s %-19s %-19s %-19s %-19s %6d %9.3f\n", Y$src[i], Y$lab[i], z, f3(r, "post"), f3(r, "post2018"), f3(r, "placebo"), f3(r, "es2018"), f3(r, if (Y$src[i] == "SOI") "es2019" else "es2020"), r[spec == "post", n], r[spec == "post", ybar])) }
cat("\nEvent studies (ddiff x year, ref 2017):\n"); for (i in seq_len(nrow(Y))) { r <- R[treat == "ddiff" & y == Y$y[i] & src == Y$src[i] & grepl("^es", spec)]
  cat(sprintf("  %-4s %-38s %s\n", Y$src[i], Y$lab[i], paste(sprintf("%s %+.4f (%.4f)", sub("es", "", r$spec), r$b, r$se), collapse = "; "))) }
sink(); cat(readLines(file.path(OUT, "37_other_outcomes.txt")), sep = "\n")
E <- R[treat == "ddiff" & grepl("^es", spec)][, year := as.integer(sub("es", "", spec))]; E <- rbind(E, unique(E[, .(src, y, outcome, treat)])[, `:=`(year = 2017L, b = 0, se = 0)], fill = TRUE)
for (s in c("SOI", "ACS")) { e <- E[src == s][, outcome := factor(outcome, Y[src == s, lab])]
  p <- ggplot(e, aes(year, b)) + geom_hline(yintercept = 0) + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey40") + geom_pointrange(aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se), colour = COL_SIDE["high"], size = .25) +
    facet_wrap(~outcome, scales = "free_y", ncol = if (s == "SOI") 3 else 4) + scale_x_continuous(breaks = if (s == "SOI") 2011:2019 else c(2011:2018, 2020)) +
    labs(x = if (s == "SOI") "their year (SOI file t/t+1)" else "their year (ACS survey year - 1)", y = "coefficient per pp of DIFF_o - DIFF_d (ref. 2017)",
      title = sprintf("%s dyads: other outcomes on the post-itemisation rate-change differential x year", s), subtitle = "pair + year FE; three-way clustered 95% CI (pair, origin-year, destination-year); all dyads, unweighted cells") + theme_ptax()
  ggsave(file.path(FIG, sprintf("37_es_%s.png", tolower(s))), p, width = if (s == "SOI") 11 else 13, height = if (s == "SOI") 6.5 else 8, dpi = 150) }
