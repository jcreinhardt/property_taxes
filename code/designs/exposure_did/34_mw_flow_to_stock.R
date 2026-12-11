# Moretti & Wilson (2017) flow elasticity on the SOI state-to-state files, translated into the stock elasticity of script 30
# (user request 2026-12-10). Does the logit flow elasticity, turned into stocks as in their model, reproduce the ~2 elasticity of
# the number of returns with respect to the net-of-tax rate?
# Timing: SOI file YYZZ (house label y = 20ZZ) pairs returns received in 20YY and 20ZZ, i.e. mostly TY(YY-1) and TY(ZZ-1) (IRS
#   migration users guides). File y holds the address changes behind the change of the stock from TY y-2 to TY y-1; script 30's
#   TY t coefficient (ref TY2016) therefore corresponds to files y = 2018 ... t+1. Checked in the data (block 0). The files end at
#   2122, so the comparison runs to TY2021.
# Treatment exactly as in script 30: dN_s = log((100 - r_net(s, 2018)) / (100 - r_net(s, 2017))), r_net of script 19
#   (output/designs/exposure_did/c19_net_rate_change_rates.csv); dyads get dx = dN_d - dN_o.
# 1. Flow elasticity (their eq. 3): log(n_od / stay_o) ~ i(y, dx, ref 2017) | pair + year, with
#    stay_o = "Non-migrants" + "Total Migration-Same State" rows of the state outflow file (stayed in the state; user choice:
#    state files only, so files 1314-2122, y = 2014-2022, because 1112 and 1213 have no Same State row). Pair + year FE only
#    (user choice). Weights: the origin's TY2016 returns (Historic Table 2, as script 30). SE clustered by origin, destination and
#    pair (as script 23). Pooled: dx x (y >= 2019) with dx x (y = 2018) as its own term. e = eta (1 - P), P = flow-weighted mean P_od.
# 2. Translation to the stock, by tax year:
#    (a) their footnote 25: per-year stock elasticity = e_y x g_y, g_y = (in + out) / (stay + out) among the 50 states, 2016-return
#        weighted mean over states;
#    (b) cumulative from TY2016: sum over files y = 2018 ... t+1 of (a), event-study eta_y; SE by the delta method;
#    (c) exact logit counterfactual: each file's observed transition shares among the 50 states (stayers on the diagonal) are the
#        cap world; the no-cap world is P0_od proportional to P_od exp(-eta_y dx_od). The TY2016 matched stock is rolled forward under
#        both, and script 30's regression is run on log N_cap - log N_nocap; 95% band from 500 draws of eta_2018-22 from the
#        event-study VCOV; DC and foreign moves are left out (no rate for DC);
#    (d) long run: stationary distributions of the mean 2014-16 transition matrix with and without the shift (pooled eta);
#        slope of the log difference on dN (2016-return weighted), and the years the TY2016 stock needs to get half / 90% of the way.
# 3. Model-free accounting: M_s,t = sum over files y = 2014 ... t+1 of (in - out)_s,y / returns_s,TY(y-2) (domestic interstate
#    moves of matched returns, SOI "Total Migration-US" rows) is the part of the change of log returns that moves of continuing
#    filers make up. Script 30's regression on M and on log returns - M (entry, exit, filing, foreign moves) splits the ~2 exactly.
# Stock regressions: script 30's robustness baseline, y ~ i(TY, dN, ref 2016) + FL x (TY >= 2017) + TX x (TY >= 2017) | state + TY,
#   weights TY2016 returns, cluster state, TY2012-2021; also without the FL / TX shift.
# Checks: script 23's eta_2019 = 2.6 (1.5) (its stayers, treatment and FE); script 30's TY2019 coefficient 2.86 (1.18) on TY2012-19;
#   eta = 0 gives exactly zero in (c).
# Outputs: output/designs/exposure_did/c34_eta.{csv,txt}, c34_stock_implied.csv, c34_timing_check.csv, c34_mw_flow_to_stock.txt,
#   figures/c34_flow_vs_stock.png. Inputs: data/SOI/migration_state/state{out,in}flowYYZZ.csv, data/built/soi/state_dyads.csv
#   (via soi_state_panels.R), data/built/soi/ht2_state_bins.csv, output/designs/exposure_did/c19_net_rate_change_rates.csv.
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
source("code/R/paths.R"); source("code/designs/exposure_did/soi_state_panels.R")
OUT <- out_dir("designs/exposure_did"); FIG <- out_dir("designs/exposure_did/figures")
set.seed(20261210)
YF <- 2014:2022; REF_F <- 2017L; REF_S <- 2016L; TY0 <- 2012L; TY1 <- 2021L; NDRAW <- 500L; FPOST <- 2018:2022

# ---- tax treatment and stock panel (script 30's mk(), TY2012-2021)
r <- fread(file.path(OUT, "c19_net_rate_change_rates.csv"))
tr <- dcast(r[ty %in% 2017:2018], st + s ~ ty, value.var = "r_net")[, .(st, s = as.integer(s), dR = `2018` - `2017`, dN = log((100 - `2018`) / (100 - `2017`)))]
stopifnot(tr[, .N] == 50L)
h <- fread(file.path(DATA, "built/soi/ht2_state_bins.csv"))[year >= TY0 & year <= TY1, .(ret = sum(returns)), by = .(st = area, y = year)]
e <- merge(h, tr, by = "st"); stopifnot(e[, .N] == 50L * (TY1 - TY0 + 1L), !anyNA(e))
e[, `:=`(l_all = log(ret), fl17 = as.integer(st == "FL" & y >= 2017L), tx17 = as.integer(st == "TX" & y >= 2017L))][, w := ret[y == 2016L], by = st]
W16 <- unique(e[, .(s, st, w)])[order(s)]

# ---- state files: stayers, domestic in and out, files 1314-2122
M <- file.path(DATA, "SOI/migration_state")
rd <- \(kind, yy) { x <- fread(file.path(M, sprintf("state%s%02d%02d.csv", kind, yy - 1, yy)), colClasses = "character", encoding = "Latin-1"); setnames(x, tolower(names(x))); x[, `:=`(n1 = as.numeric(n1), y = 2000L + yy)][] }
ss <- rbindlist(lapply(YF - 2000L, \(yy) { o <- rd("outflow", yy); i <- rd("inflow", yy)
  o[, `:=`(s = as.integer(y1_statefips), d = as.integer(y2_statefips))]; i[, `:=`(s = as.integer(y2_statefips), d = as.integer(y1_statefips))]
  Reduce(\(p, q) merge(p, q, by = "s"), list(o[d == s & grepl("Non-migrants", y2_state_name), .(y = 2000L + yy, s, nonmig = n1)],
    o[d == 97 & grepl("Same State", y2_state_name), .(s, same = n1)], o[d == 97 & grepl("Migration-US$", y2_state_name), .(s, out_us = n1)],
    i[d == 97 & grepl("Migration-US$", y1_state_name), .(s, in_us = n1)])) }))[s %in% W16$s]
stopifnot(ss[, .N] == 50L * length(YF), !anyNA(ss))
ss[, stay := nonmig + same]

# ---- 0. timing check: dlog returns TY t (demeaned by year) vs net domestic migration rate of file y = t + k
hh <- merge(h, W16[, .(st, s)], by = "st")[order(s, y)][, dl := log(ret) - shift(log(ret)), by = s]
tc <- rbindlist(lapply(0:2, \(k) { z <- merge(hh[!is.na(dl), .(s, ty = y, dl)], ss[, .(s, ty = y - k, netr = (in_us - out_us) / (stay + out_us))], by = c("s", "ty"))
  z[, `:=`(dl = dl - mean(dl), netr = netr - mean(netr)), by = ty]; z2 <- z[!s %in% c(12L, 48L)]
  data.table(file_y_minus_ty = k, mapping = c("file y = TY t", "file y = TY t + 1 (IRS guide)", "file y = TY t + 2")[k + 1L], corr = z[, cor(dl, netr)],
             corr_exFLTX = z2[, cor(dl, netr)], slope_exFLTX = coef(lm(dl ~ netr, z2))[[2]], n = nrow(z)) }))
fwrite(tc, file.path(OUT, "c34_timing_check.csv"))

# ---- dyads
P <- soi_state_panels()
dy <- P$dy[y %in% YF, .(o, d, y, dyad, n1)]
dy <- merge(dy, ss[, .(o = s, y, stay_o = stay)], by = c("o", "y"))
dy <- merge(dy, W16[, .(o = s, w_o = w)], by = "o")
dy <- merge(dy, tr[, .(o = s, dN_o = dN)], by = "o"); dy <- merge(dy, tr[, .(d = s, dN_d = dN)], by = "d")
dy[, `:=`(dx = dN_d - dN_o, lodds = log(n1 / stay_o), post = as.integer(y >= 2019L), y18 = as.integer(y == 2018L))]
stopifnot(dy[, .N] == 2450L * length(YF))
d <- dy[is.finite(lodds)]

# ---- 1. flow elasticity
m_es <- feols(lodds ~ i(y, dx, ref = 2017) | dyad + y, d, weights = ~w_o, vcov = ~o + d + dyad)
m_po <- feols(lodds ~ dx:post + dx:y18 | dyad + y, d, weights = ~w_o, vcov = ~o + d + dyad)
og <- dy[!is.na(n1), .(out50 = sum(n1)), by = .(o, y)]
d <- merge(d, og, by = c("o", "y"))[, P := n1 / (stay_o + out50)]
Pbar <- d[, sum(n1 * P) / sum(n1)]
eta <- es_tab(m_es)[, `:=`(spec = "event study", term = paste0("eta_", y))]
eta <- rbind(eta, data.table(y = NA_integer_, b = coef(m_po)[c("dx:post", "dx:y18")], se = se(m_po)[c("dx:post", "dx:y18")], spec = "pooled", term = c("eta, files 2019-2022", "eta, file 2018")))
eta[, `:=`(e = b * (1 - Pbar), n_obs = nobs(m_es), Pbar = Pbar)]
fwrite(eta, file.path(OUT, "c34_eta.csv"))

# ---- 2a/b. their footnote 25, cumulated over files
fl <- dy[!is.na(n1)]
gs <- merge(merge(fl[, .(out50 = sum(n1)), by = .(s = o, y)], fl[, .(in50 = sum(n1)), by = .(s = d, y)], by = c("s", "y")), ss[, .(s, y, stay)], by = c("s", "y"))
gs <- merge(gs, W16[, .(s, w)], by = "s")[, g := (in50 + out50) / (stay + out50)]
gy <- gs[, .(g = weighted.mean(g, w), g_out = weighted.mean(out50 / (stay + out50), w)), by = y][order(y)]
V <- vcov(m_es); nm <- sprintf("y::%d:dx", FPOST); stopifnot(all(nm %in% names(coef(m_es))))
bF <- coef(m_es)[nm]; VF <- V[nm, nm]
fn25 <- rbindlist(lapply(2017:TY1, \(t) { k <- FPOST <= t + 1L; cvec <- (1 - Pbar) * gy[match(FPOST, y), g] * k
  data.table(ty = t, b = sum(cvec * bF), se = sqrt(drop(t(cvec) %*% VF %*% cvec))) }))[, method := "(b) M&W fn. 25, cumulated: sum of e_y x g_y"]
fn25_pool <- rbindlist(lapply(2017:TY1, \(t) { k <- FPOST <= t + 1L; gg <- gy[match(FPOST, y), g] * k
  bp <- coef(m_po)[c("dx:y18", "dx:post")]; cvec <- (1 - Pbar) * c(gg[1], sum(gg[-1]))
  data.table(ty = t, b = sum(cvec * bp), se = sqrt(drop(t(cvec) %*% vcov(m_po)[c("dx:y18", "dx:post"), c("dx:y18", "dx:post")] %*% cvec))) }))[, method := "(b') M&W fn. 25, cumulated, pooled eta"]

# ---- stock regressions (script 30's robustness baseline) on any outcome v of the TY2012-2021 panel
SPS <- c(`FL, TX shift` = " + fl17 + tx17", `no shift` = "")
stock_es <- function(dat, v, sp, ty1 = TY1) {
  m <- feols(as.formula(sprintf("%s ~ i(y, dN, ref = %d)%s | st + y", v, REF_S, SPS[[sp]])), dat[y <= ty1], weights = ~w, cluster = ~st, notes = FALSE)
  ct <- as.data.table(coeftable(m), keep.rownames = "t")[grepl("^y::", t), .(ty = as.integer(sub("y::(\\d+):.*", "\\1", t)), b = Estimate, se = `Std. Error`)]
  rbind(ct, data.table(ty = REF_S, b = 0, se = 0))[order(ty)][, spec := sp][] }

# ---- 2c. exact logit counterfactual
states <- W16$s; S <- length(states)
pmat <- function(yy) { F <- matrix(0, S, S); z <- dy[y == yy & !is.na(n1)]
  F[cbind(match(z$o, states), match(z$d, states))] <- z$n1; diag(F) <- ss[y == yy][match(states, s), stay]; F / rowSums(F) }
PM <- setNames(lapply(YF, pmat), YF)
dNv <- tr[match(states, s), dN]; DX <- outer(dNv, dNv, \(a, b) b - a)   # DX[o, d] = dN_d - dN_o
N16 <- ss[y == 2018L][match(states, s), stay + 0] + gs[y == 2018L][match(states, s), out50]   # matched TY2016 stock (year 1 of file 1718)
sim <- function(et) {   # et: eta for files 2018-2022 -> log N_cap - log N_nocap by state x TY2017-2021
  n1 <- n0 <- N16; res <- vector("list", length(FPOST))
  for (j in seq_along(FPOST)) { P1 <- PM[[as.character(FPOST[j])]]; P0 <- P1 * exp(-et[j] * DX); P0 <- P0 / rowSums(P0)
    n1 <- drop(n1 %*% P1); n0 <- drop(n0 %*% P0); res[[j]] <- data.table(s = states, y = FPOST[j] - 1L, dlog = log(n1) - log(n0)) }
  stopifnot(abs(sum(n1) - sum(N16)) < 1e-6 * sum(N16)); rbindlist(res) }
sim_panel <- function(et) { z <- merge(e[, .(s, st, y, dN, w, fl17, tx17)], sim(et), by = c("s", "y"), all.x = TRUE); z[is.na(dlog), dlog := 0]; z }
stopifnot(sim_panel(rep(0, 5))[, max(abs(dlog))] < 1e-12)
sim_pt <- rbindlist(lapply(names(SPS), \(sp) stock_es(sim_panel(bF), "dlog", sp)))
L <- tryCatch(t(chol(VF)), error = \(err) { ev <- eigen(VF, symmetric = TRUE); ev$vectors %*% diag(sqrt(pmax(ev$values, 0))) })
draws <- rbindlist(lapply(seq_len(NDRAW), \(k) { et <- bF + drop(L %*% rnorm(5))
  rbindlist(lapply(names(SPS), \(sp) stock_es(sim_panel(et), "dlog", sp)[, .(ty, b, spec)]))[, draw := k] }))
sim_ci <- draws[, .(lo = quantile(b, .025), hi = quantile(b, .975), se_draw = sd(b)), by = .(ty, spec)]
sim_pt <- merge(sim_pt[, .(ty, b, spec)], sim_ci, by = c("ty", "spec"))[, method := "(c) logit counterfactual through script 30's regression"]

# ---- 2d. long run
Pb <- Reduce(`+`, PM[as.character(2014:2016)]) / 3; Pb <- Pb / rowSums(Pb)
eta_p <- coef(m_po)[["dx:post"]]; Pc <- Pb * exp(eta_p * DX); Pc <- Pc / rowSums(Pc)
stat <- function(Q) { v <- eigen(t(Q)); x <- Re(v$vectors[, which.min(abs(v$values - 1))]); x / sum(x) }
lr <- data.table(s = states, dN = dNv, w = W16$w, dl = log(stat(Pc)) - log(stat(Pb)))
b_lr <- coef(lm(dl ~ dN, lr, weights = w))[["dN"]]
path <- { n1 <- n0 <- N16; rbindlist(lapply(1:400, \(t) { n1 <<- drop(n1 %*% Pc); n0 <<- drop(n0 %*% Pb)
  data.table(t = t, b = coef(lm(I(log(n1) - log(n0)) ~ dN, lr, weights = w))[["dN"]]) })) }
yrs_half <- path[b >= 0.5 * b_lr, min(t)]; yrs_90 <- path[b >= 0.9 * b_lr, min(t)]

# ---- 3. accounting: cumulative domestic net migration of matched returns
acc <- merge(ss[, .(s, y, net = in_us - out_us)], merge(h, W16[, .(st, s)], by = "st")[, .(s, y = y + 2L, ret_prev = ret)], by = c("s", "y"))[order(s, y)]
acc[, `:=`(ty = y - 1L, M = cumsum(net / ret_prev)), by = s]
e <- merge(e, acc[, .(s, y = ty, M)], by = c("s", "y"), all.x = TRUE); e[y == TY0, M := 0]; stopifnot(!anyNA(e$M))
e[, resid := l_all - M]
OCS <- c(`log returns (script 30)` = "l_all", `net domestic migration of matched returns (accounting)` = "M", `log returns minus migration (entry, exit, filing, foreign)` = "resid")
stk <- rbindlist(lapply(names(SPS), \(sp) rbindlist(lapply(names(OCS), \(oc) stock_es(e, OCS[[oc]], sp)[, method := oc]))))
chk30 <- stock_es(e, "l_all", "FL, TX shift", ty1 = 2019L)[ty == 2019L]

# ---- outputs
imp <- rbind(stk[, .(ty, spec, method, b, se, lo = b - 1.96 * se, hi = b + 1.96 * se)],
             sim_pt[, .(ty, spec, method, b, se = se_draw, lo, hi)],
             rbind(fn25, fn25_pool)[, .(ty, spec = "n/a", method, b, se, lo = b - 1.96 * se, hi = b + 1.96 * se)],
             data.table(ty = NA_integer_, spec = "n/a", method = "(d) long-run steady state, pooled eta", b = b_lr, se = NA_real_, lo = NA_real_, hi = NA_real_))
fwrite(imp, file.path(OUT, "c34_stock_implied.csv"))

# script 23 check: its stayers (Non-migrants), treatment (federal + state ATR) and FE
s23 <- copy(P$st)[, atr := atr_fed + eff_stc / 100]
t23 <- merge(s23[y == 2017, .(s, atr17 = atr)], s23[y == 2018, .(s, atr18 = atr)], by = "s")[, D := log(1 - atr18) - log(1 - atr17)]
z <- merge(merge(P$dy, t23[, .(o = s, D_o = D)], by = "o"), t23[, .(d = s, D_d = D)], by = "d")[, dxx := D_d - D_o]
m23 <- feols(lodds ~ i(y, dxx, ref = 2017) | o + d + dyad + y, z[is.finite(lodds)], weights = ~w_o, vcov = ~o + d + dyad)

sink(file.path(OUT, "c34_mw_flow_to_stock.txt"))
cat("Moretti & Wilson flow elasticity on the SOI state files and the stock elasticity it implies (script 34, 2026-12-10)\n\n")
cat("0. Timing: dlog Historic Table 2 returns (TY t-1 -> t, demeaned by year) vs net domestic migration rate of SOI file y\n"); print(tc[, lapply(.SD, \(v) if (is.double(v)) round(v, 3) else v)])
cat(sprintf("\nTreatment dN (script 30): mean %.4f, SD %.4f, 2016-return weighted mean %.4f; NY %.4f, CA %.4f, FL %.4f, TX %.4f\n", tr[, mean(dN)], tr[, sd(dN)],
            W16[tr, on = "s"][, weighted.mean(dN, w)], tr[st == "NY", dN], tr[st == "CA", dN], tr[st == "FL", dN], tr[st == "TX", dN]))
cat(sprintf("\n1. Flow elasticity: lodds = log(n_od / stay_o) ~ i(y, dN_d - dN_o, ref %d) | pair + year; stay = Non-migrants + Same State; files 1314-2122;\n   weights origin TY2016 returns; SE three-way (origin, destination, pair). %d dyad-years (%d suppressed dropped). P (flow-weighted mean P_od) = %.4f\n",
            REF_F, nobs(m_es), dy[is.na(n1), .N], Pbar))
print(eta[, .(term, b = round(b, 2), se = round(se, 2), e = round(e, 2))])
cat("\n   g_y = (in + out) / (stay + out) among the 50 states, 2016-return weighted mean; out rate alone in g_out\n"); print(gy[, lapply(.SD, \(v) if (is.double(v)) round(v, 4) else v)])
cat("\n2-3. Stock elasticities by tax year (ref TY2016). Script 30's regression: y ~ i(TY, dN, ref 2016) [+ FL, TX x (TY >= 2017)] | state + TY, TY2012-2021, weights TY2016 returns, cluster state\n")
cat("   (c) band: 2.5-97.5 percentiles over", NDRAW, "draws of eta_2018-22; (b) SE: delta method\n")
print(dcast(imp[!is.na(ty) & ty >= 2013, .(method, spec, ty, v = sprintf("%.2f (%.2f)", b, se))], method + spec ~ ty, value.var = "v"))
cat(sprintf("\n   (d) long run (stationary distributions, mean 2014-16 matrix, pooled eta %.2f): stock elasticity %.2f (= %.2f x eta); half of it after %d years, 90%% after %d years\n",
            eta_p, b_lr, b_lr / eta_p, yrs_half, yrs_90))
cat("\nShare of script 30's coefficient (FL, TX shift) accounted for, by tax year:\n")
sh <- dcast(imp[spec %in% c("FL, TX shift", "n/a") & ty >= 2017 & !is.na(ty), .(method, ty, b)], ty ~ method, value.var = "b")
setnames(sh, c("ty", "fn25", "fn25_pool", "sim", "logret", "acc", "resid")[match(names(sh), c("ty", fn25$method[1], fn25_pool$method[1], sim_pt$method[1], names(OCS)))])
print(sh[, .(ty, logret = round(logret, 2), sim = round(sim, 2), share_sim = round(sim / logret, 3), fn25 = round(fn25, 2), acc = round(acc, 2), share_acc = round(acc / logret, 3), resid = round(resid, 2))])
cat(sprintf("\nChecks: script 30 TY2019 on TY2012-19 (shift): %.2f (%.2f) [published 2.86 (1.18)]; script 23 eta_2019: %.2f (%.2f) [published 2.6 (1.5)]\n",
            chk30$b, chk30$se, coef(m23)[["y::2019:dxx"]], se(m23)[["y::2019:dxx"]]))
sink(); cat(readLines(file.path(OUT, "c34_mw_flow_to_stock.txt")), sep = "\n")
sink(file.path(OUT, "c34_eta.txt")); print(summary(m_es)); print(summary(m_po)); sink()

# ---- figure: flow eta_t (left), stock coefficients (right)
FC <- c(`Stock of returns (script 30)` = "grey20", `Net migration of continuing filers (observed)` = "#2166ac",
        `Implied by the flow elasticity (logit)` = "#b2182b", `Moretti & Wilson fn. 25, cumulated` = "#ef8a62")
g1 <- ggplot(eta[spec == "event study"], aes(y, b)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2018.5, linetype = 2, colour = "grey50") +
  geom_errorbar(aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se), width = 0, linewidth = 0.5) + geom_point(size = 1.7) + geom_line(linewidth = 0.5) +
  scale_x_continuous(breaks = YF) + labs(x = "SOI file (second filing year; 2019 = moves spring 2018 to spring 2019)", y = expression(eta[t]),
  title = "(a) Flow elasticity: log odds of moving o to d vs staying", subtitle = "Pair and year FE, file 2017 = 0; 95% CI, three-way clustered") +
  theme_ptax(9) + theme(plot.subtitle = element_text(size = 7), axis.text.x = element_text(angle = 90, vjust = .5))
pd <- position_dodge(width = 0.4)
g2d <- rbind(stk[spec == "FL, TX shift" & method %in% names(OCS)[1:2], .(ty, b, lo = b - 1.96 * se, hi = b + 1.96 * se, series = names(FC)[match(method, names(OCS)[1:2])])],
             sim_pt[spec == "FL, TX shift", .(ty, b, lo, hi, series = names(FC)[3])],
             fn25[, .(ty, b, lo = NA_real_, hi = NA_real_, series = names(FC)[4])])[ty >= 2013][, series := factor(series, names(FC))]
g2 <- ggplot(g2d, aes(ty, b, colour = series)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey50") +
  geom_errorbar(aes(ymin = lo, ymax = hi), width = 0, linewidth = 0.5, position = pd, na.rm = TRUE) + geom_point(size = 1.7, position = pd) + geom_line(linewidth = 0.5, position = pd) +
  scale_colour_manual(values = FC, name = NULL) + scale_x_continuous(breaks = 2013:TY1) + guides(colour = guide_legend(ncol = 2)) +
  labs(x = "Tax year", y = "Elasticity w.r.t. the net-of-tax rate", title = "(b) Stock of returns: observed vs implied by flows",
       subtitle = "State and year FE, TY2016 = 0, FL and TX shift, 2016-return weights; 95% CI by state (logit: over draws of eta)") +
  theme_ptax(9) + theme(plot.subtitle = element_text(size = 7))
ggsave(file.path(FIG, "c34_flow_vs_stock.png"), patchwork::wrap_plots(g1, g2, widths = c(1, 1.25)), width = 11, height = 4.6, dpi = 200)
cat("done\n")
