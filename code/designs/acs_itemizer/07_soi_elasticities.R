# Elasticities of interstate migration w.r.t. the net-of-tax rate from the Diop & Green event studies (2026-11-06),
# full sample and without any dyad touching NY CA FL TX.
# Their coefficient b_t is thousands of households per dyad per unit dSALT (SALT / AGI difference, origin - destination).
# Conversion: (1) the cap-induced change in the log net-of-tax rate by state, dln_s = -MTR x excess SALT above $10k /
#   (AGI x (1 - federal ATR)), from the SOI TY2017 state x AGI-stub file (excess per claimant from the stub means, 2018
#   bracket rates by stub; cross-checked against the ACS imputation's state mean ntr_d of build 02); (2) k = d dln / d SALT
#   across the 50 states (returns-weighted), so a dyad's dSALT maps to k x dSALT log points of net-of-tax differential;
#   (3) flow elasticity eps = b / (k x F), F = mean dyad out-flow 2011-17 of the sample (also the base for net flows);
#   (4) stock semi-elasticity per year for an origin with N returns: 49 x b / (k x N) (extra out-migrants to all 49
#   destinations per log point of the origin's net-of-tax rate, relative to its stock), for the mean state, NY and CA.
# b: the 2018 and 2019 dSALT x year coefficients (base 2011 as in the paper, and base 2017) and the Table 6 Post x dSALT,
#   each with the time-varying dSALT (the paper's regressor, which halves in 2018 when the itemiser pool shrinks, so its
#   elasticity is overstated) and with dSALT fixed at TY2017 (the one k is defined for). SEs: delta method, k fixed.
# Inputs: data/built/soi/dg_dyad_panel_soi.csv (06), data/built/acs_itemizer/soi_state_stub10.csv (01),
#   data/built/exposure/soi_state_salt_panel.csv (build/soi/11), data/built/acs_itemizer/heads.parquet (02).
# Outputs: output/designs/acs_itemizer/07_soi_elasticities.{txt,csv}
suppressPackageStartupMessages({library(data.table); library(fixest)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); BUILT <- file.path(DATA, "built/acs_itemizer")
B4 <- c(36, 6, 12, 48); FED_ATR <- 0.147                                   # SOI 2017: total income tax / AGI, all returns
XV <- c("pc_income", "pop", "hpi", "dhpi", "unemp", "gdp_growth"); X <- paste(c(paste0(XV, "_o"), paste0(XV, "_d")), collapse = " + ")
D <- fread(file.path(DATA, "built/soi/dg_dyad_panel_soi.csv"))[t <= 2019]

# ---- 1. cap-induced change in the log net-of-tax rate by state ------------------------------------------------------------
mtr <- c(.10, .10, .10, .12, .12, .22, .24, .32, .35, .37)                     # 2018 brackets by SOI 10-stub (<1 .. 1m+), MFJ-ish
s10 <- fread(file.path(BUILT, "soi_state_stub10.csv"))[year == 2017 & state != 11]
st <- s10[, .(lost = sum(mtr[agi_stub] * n_salt * pmax(0, a_salt / pmax(n_salt, 1) - 10))), by = .(fips = as.integer(state))]   # $k of federal tax
sp <- fread(file.path(DATA, "built/exposure/soi_state_salt_panel.csv"))[ty == 2017, .(fips, st, n1, agi, salt = salt_inc / agi)]
st <- merge(st, sp, by = "fips")[, dln := -lost / (agi * (1 - FED_ATR))]       # log points (fraction)
h <- dq(sprintf("SELECT statefip, hhwt, ntr_d FROM read_parquet('%s') WHERE year BETWEEN 2015 AND 2017 AND migrate1 <> 3", file.path(BUILT, "heads.parquet")))
st <- merge(st, h[, .(dln_acs = weighted.mean(ntr_d, hhwt) / 100), by = .(fips = statefip)], by = "fips")[order(dln)]
kk <- feols(dln ~ salt, st, weights = ~n1); ka <- feols(dln_acs ~ salt, st, weights = ~n1)
k <- unname(coef(kk)["salt"]); k_acs <- unname(coef(ka)["salt"])
sink(file.path(OUT, "07_soi_elasticities.txt"))
cat("== Cap-induced change in log(1 - ATR) by state, TY2017 (SOI excess SALT x 2018 MTR / (AGI x (1 - 0.147)); ACS = build 02 state mean ntr_d, 2015-17 non-movers) ==\n")
print(st[, .(st, returns_k = round(n1 / 1e3), salt_agi = round(salt, 4), dln_soi_pct = round(100 * dln, 2), dln_acs_pct = round(100 * dln_acs, 2))][c(1:10, (.N - 4):.N)])
cat(sprintf("corr(SOI, ACS) %.3f; returns-weighted means %.2f%% / %.2f%%\n", cor(st$dln, st$dln_acs), 100 * weighted.mean(st$dln, st$n1), 100 * weighted.mean(st$dln_acs, st$n1)))
cat(sprintf("k = d dln / d(SALT/AGI): SOI %.3f (se %.3f, R2 %.2f); ACS %.3f (se %.3f, R2 %.2f). A dyad with dSALT = 0.04 (NY vs FL) has a net-of-tax differential change of %.1f log points.\n",
            k, se(kk)["salt"], r2(kk, "r2"), k_acs, se(ka)["salt"], r2(ka, "r2"), 100 * k * 0.04))

# ---- 2. coefficients and elasticities by sample ---------------------------------------------------------------------------
cf <- function(m, nm) c(b = unname(coef(m)[nm]), se = unname(se(m)[nm]))
subs <- c(`all dyads` = "TRUE", `excl. any dyad touching NY CA FL TX` = "!(o %in% B4) & !(d %in% B4)"); XS <- c(dsalt = "time-varying (paper)", dsalt17 = "fixed at TY2017")
res <- rbindlist(lapply(names(subs), \(s) {
  d <- D[eval(parse(text = subs[s]))]; Fbar <- d[t <= 2017, mean(emig)]
  rbindlist(lapply(c("emig", "net"), \(y) rbindlist(lapply(names(XS), \(x) {
    m11 <- feols(as.formula(sprintf("%s ~ %s + i(t, %s, ref = 2011) + nst + %s | o + t", y, x, x, X)), d, vcov = "hetero")
    m17 <- feols(as.formula(sprintf("%s ~ %s + i(t, %s, ref = 2017) + nst + %s | o + t", y, x, x, X)), d, vcov = "hetero")
    m6 <- feols(as.formula(sprintf("%s ~ %s + post + post:%s + nst + %s | o", y, x, x, X)), d, vcov = "hetero")
    r <- rbind(data.table(estimate = "2018 vs 2011", t(cf(m11, sprintf("t::2018:%s", x)))), data.table(estimate = "2019 vs 2011", t(cf(m11, sprintf("t::2019:%s", x)))),
               data.table(estimate = "2018 vs 2017", t(cf(m17, sprintf("t::2018:%s", x)))), data.table(estimate = "2019 vs 2017", t(cf(m17, sprintf("t::2019:%s", x)))),
               data.table(estimate = "Post x dSALT (2018-19 vs 2011-17)", t(cf(m6, grep(sprintf("post:%s$|%s:post$", x, x), names(coef(m6)), value = TRUE)[1]))))
    r[, `:=`(outcome = y, regressor = XS[x], Fbar = Fbar, n = nobs(m11), sample = s)] })))) }))
res[, `:=`(eps = b / (k * Fbar), eps_se = se / (abs(k) * Fbar), eps_hh = b / (k_acs * Fbar), eps_hh_se = se / (abs(k_acs) * Fbar))]   # flow elasticity: k income-weighted (SOI) / household-weighted (ACS)
Nk <- c(mean = mean(sp$n1), NY = sp[st == "NY", n1], CA = sp[st == "CA", n1]) / 1e3   # returns, thousands
for (s in names(Nk)) res[, (paste0("stock_", s)) := 49 * b / (k * Nk[s])]      # per year, relative to the origin's stock
fwrite(res, file.path(OUT, "07_soi_elasticities.csv"))
cat("\n== Flow elasticities: eps = b / (k x F), F = mean dyad out-flow 2011-17 (k households); b in k households per dyad per unit dSALT; White SE, k fixed ==\n")
cat("   Negative = more out-migration (or net out-migration) when the origin's net-of-tax rate falls relative to the destination's.\n")
for (s in unique(res$sample)) { cat(sprintf("\n[%s]  F = %.3f k households per dyad, dyad-years %d\n", s, res[sample == s, Fbar[1]], res[sample == s, n[1]]))
  for (x in c("fixed at TY2017", "time-varying (paper)")) { cat(sprintf("  regressor dSALT %s%s\n", x, if (x == "fixed at TY2017") " (the valid conversion)" else " (regressor halves from 2018: elasticity overstated about 2x)"))
    r <- res[sample == s & regressor == x]
    for (e in unique(r$estimate)) cat(sprintf("    %-34s out: b %+6.1f (%4.1f)  eps %+6.2f (%5.2f) [hh-weighted %+7.1f] | net: b %+6.1f (%4.1f)  eps %+6.2f (%5.2f) [hh-weighted %+7.1f]\n", e,
      r[outcome == "emig" & estimate == e, b], r[outcome == "emig" & estimate == e, se], r[outcome == "emig" & estimate == e, eps], r[outcome == "emig" & estimate == e, eps_se], r[outcome == "emig" & estimate == e, eps_hh],
      r[outcome == "net" & estimate == e, b], r[outcome == "net" & estimate == e, se], r[outcome == "net" & estimate == e, eps], r[outcome == "net" & estimate == e, eps_se], r[outcome == "net" & estimate == e, eps_hh])) } }
cat("   eps uses the income-weighted k (ratio of state aggregates: lost federal tax / AGI); [hh-weighted] uses the ACS household-mean k (mean over households of each one's change, most of which are zero), 8x larger in absolute value.\n")
cat("\n== Stock semi-elasticity per year, 49 b / (k N): extra out-migrants (net: net out-migrants) to all destinations in % of the origin's returns per 100 log points of its net-of-tax rate ==\n")
cat(sprintf("   N: mean state %.0fk returns, NY %.0fk, CA %.0fk. Multiply by the state's cap-induced change (NY %.2f, CA %.2f log points) for the 2018-19 annual effect; two years for the cumulative.\n",
            Nk["mean"], Nk["NY"], Nk["CA"], 100 * st[st == "NY", dln], 100 * st[st == "CA", dln]))
print(res[regressor == "fixed at TY2017", .(sample, outcome, estimate, b = round(b, 1), stock_mean = round(stock_mean, 3), stock_NY = round(stock_NY, 3), stock_CA = round(stock_CA, 3))])
sink(); cat(readLines(file.path(OUT, "07_soi_elasticities.txt")), sep = "\n")
