# What else the SOI state files show around the SALT cap: who moves, where the income goes, and the stock of high-AGI returns (2026-11-06).
# State x year 2012-2022 from the migration files and Historic Table 2 (designs/exposure_did/soi_state_panels.R):
#   lr_out  = log(AGI per out-migrant return / AGI per non-migrant return); lr_in the same for in-migrants;
#   net_agi = (AGI of out-migrants - AGI of in-migrants) / AGI of non-migrants, %;
#   lr_nit  = log(AGI per return of movers to the nine no-income-tax states / movers to the other states); sh_nit = their share of out-migrants;
#   lr_hh   = log(exemptions per return, out-migrants / non-migrants) (household size of movers);
#   l_200k, l_500k, l_1m = log returns with AGI >= 200k / 500k / 1m (TY = y); sh_200k = share of the state's returns >= 200k.
# Event studies y ~ i(y, x, ref 2017) | state + year, 2016-return weights, SE by state; x = HighSALT (CA NY CT PA MA IL) or D_sub (the
# 2016->18 lost federal subsidy, pp of AGI, designs/exposure_did/19); samples all 50 states and the 46 without CA NY FL TX.
# Descriptives: the six states' share of the national count and AGI of returns >= 200k and >= 1m; raw series for nine states.
# Outputs: output/designs/exposure_did/c21_mover_trends_{series,summary,raw,topshare}.csv, c21_mover_trends.txt, figures/c21_mover_trends{,_es}.png.
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2); library(patchwork)})
source("code/R/paths.R"); source("code/designs/exposure_did/soi_state_panels.R"); OUT <- out_dir("designs/exposure_did"); FIG <- out_dir("designs/exposure_did/figures")
P <- soi_state_panels(); st <- P$st
st[, `:=`(agi_pr_out = agi_out / out, agi_pr_stay = agi_stay / nonmig, agi_pr_in = agi_in / inn, agi_pr_nit = agi_out_nit / out_nit, agi_pr_oth = (agi_out - agi_out_nit) / (out - out_nit))]
st[, `:=`(lr_out = log(agi_pr_out / agi_pr_stay), lr_in = log(agi_pr_in / agi_pr_stay), net_agi = 100 * (agi_out - agi_in) / agi_stay, lr_nit = log(agi_pr_nit / agi_pr_oth), sh_nit = 100 * out_nit / out,
          lr_hh = log((n2_out / out) / (n2_stay / nonmig)), n_ge200 = n_200k + n_500k + n_1m, n_ge500 = n_500k + n_1m)]
st[, `:=`(l_200k = log(n_ge200), l_500k = log(n_ge500), l_1m = log(n_1m), sh_200k = 100 * n_ge200 / ret, r_out = 100 * out / base, r_net = 100 * (out - inn) / base)]
ys <- c(lr_out = "log AGI per return, out-migrants / non-migrants", lr_in = "log AGI per return, in-migrants / non-migrants", net_agi = "net AGI outflow, % of non-migrants' AGI",
        lr_nit = "log AGI per return, movers to no-income-tax states / other movers", sh_nit = "share of out-migrants going to no-income-tax states (%)", lr_hh = "log exemptions per return, out-migrants / non-migrants",
        l_200k = "log returns with AGI >= 200k", l_500k = "log returns with AGI >= 500k", l_1m = "log returns with AGI >= 1m", sh_200k = "share of returns with AGI >= 200k (%)")
xs <- c(high6 = "HighSALT (CA NY CT PA MA IL)", D_sub = "lost federal subsidy 2016->18 (pp of AGI)")
smp <- list("all 50 states" = quote(TRUE), "other 46 (no CA NY FL TX)" = quote(!big4))
run <- \(k, x, sname) { d <- st[eval(smp[[sname]]) & is.finite(get(k))]
  m <- feols(as.formula(sprintf("%s ~ i(y, %s, ref = 2017) | s + y", k, x)), d, weights = ~w, cluster = ~s)
  es_tab(m, list(outcome = k, treat = x, sample = sname, n_states = uniqueN(d$s))) }
g <- CJ(k = names(ys), x = names(xs), s = names(smp), sorted = FALSE); ser <- rbindlist(Map(run, g$k, g$x, g$s)); fwrite(ser, file.path(OUT, "c21_mover_trends_series.csv"))
sm <- es_summ(ser, c("outcome", "treat", "sample", "n_states")); fwrite(sm, file.path(OUT, "c21_mover_trends_summary.csv"))
# descriptives
nm9 <- c(`6` = "CA", `36` = "NY", `34` = "NJ", `9` = "CT", `25` = "MA", `17` = "IL", `42` = "PA", `12` = "FL", `48` = "TX")
raw <- st[, .(s, st, y, high6, big4, out, inn, r_out, r_net, agi_pr_out, agi_pr_stay, agi_pr_in, lr_out, lr_in, net_agi, lr_nit, sh_nit, lr_hh, n_ge200, n_ge500, n_1m, sh_200k, ret, agi_ty)]
fwrite(raw, file.path(OUT, "c21_mover_trends_raw.csv"))
ts <- st[, .(sh_n200 = 100 * sum(n_ge200[high6 == 1]) / sum(n_ge200), sh_n1m = 100 * sum(n_1m[high6 == 1]) / sum(n_1m), sh_agi1m = 100 * sum(agi_1m[high6 == 1]) / sum(agi_1m),
             sh_ret = 100 * sum(ret[high6 == 1]) / sum(ret), sh_agi = 100 * sum(agi_ty[high6 == 1]) / sum(agi_ty),
             b4_n1m = 100 * sum(n_1m[s %in% c(6, 36)]) / sum(n_1m), fltx_n1m = 100 * sum(n_1m[s %in% c(12, 48)]) / sum(n_1m)), by = y][order(y)]
fwrite(ts, file.path(OUT, "c21_mover_trends_topshare.csv"))
f <- \(b, s) sprintf("%7.3f (%6.3f)", b, s)
sink(file.path(OUT, "c21_mover_trends.txt"), split = TRUE)
cat("SOI state files 2012-2022 (y = second file year; Historic Table 2 at TY = y), 50 states.\n\n")
cat("Group means by year (six high-SALT states | other 44): AGI per out-migrant return ($k) | log AGI ratio out-migrants/non-migrants | net AGI outflow % | share to no-income-tax states % | share of returns >= 200k %\n")
print(as.data.frame(dcast(st[, .(cell = sprintf("%.0f | %+.3f | %+.2f | %.1f | %.2f", mean(agi_pr_out), mean(lr_out), mean(net_agi), mean(sh_nit), mean(sh_200k))), by = .(high6, y)], y ~ high6, value.var = "cell")), row.names = FALSE)
cat("\nRaw by state: log AGI ratio out/non-migrants | log AGI ratio in/non-migrants | net AGI outflow % | log exemptions ratio out/non-migrants\n")
print(as.data.frame(dcast(st[s %in% as.integer(names(nm9))][, .(st = nm9[as.character(s)], y, cell = sprintf("%+.2f | %+.2f | %+.2f | %+.2f", lr_out, lr_in, net_agi, lr_hh))], st ~ y, value.var = "cell")), row.names = FALSE)
cat("\nRaw by state: returns with AGI >= 1m (thousands) | share of returns >= 200k %\n")
print(as.data.frame(dcast(st[s %in% as.integer(names(nm9))][, .(st = nm9[as.character(s)], y, cell = sprintf("%.1f | %.2f", n_1m / 1e3, sh_200k))], st ~ y, value.var = "cell")), row.names = FALSE)
cat("\nThe six states' share of the national totals (%): returns >= 200k | returns >= 1m | AGI of returns >= 1m | all returns | all AGI; CA+NY share of returns >= 1m | FL+TX share\n")
print(as.data.frame(ts[, lapply(.SD, round, 2), by = y]), row.names = FALSE)
cat("\nEvent studies y ~ i(y, x, ref 2017) | state + year, 2016-return weights, SE by state. Cells: mean 2018-19 minus mean 2013-16 (SE) | mean 2020-22 minus mean 2013-16 (SE) | pre slope 2012-17 per year | 2018-19 and 2020-22 means as deviations from the 2012-17 linear trend.\n")
for (x in names(xs)) { cat(sprintf("\n== x = %s ==\n", xs[x])); w <- sm[treat == x][, cell := sprintf("%s | %s | %+.3f | %+.3f | %+.3f", f(d1819, se1819), f(d2022, se2022), slope, dt1819, dt2022)]
  print(as.data.frame(dcast(w, outcome ~ sample, value.var = "cell")[match(names(ys), outcome)][, outcome := ys[outcome]]), row.names = FALSE) }
cat("\nYear by year, HighSALT, all 50 states (b, SE):\n")
print(as.data.frame(dcast(ser[treat == "high6" & sample == "all 50 states"][, cell := f(b, se)], y ~ outcome, value.var = "cell")[, c("y", names(ys)), with = FALSE]), row.names = FALSE)
sink()
# figures
rw <- st[s %in% as.integer(names(nm9))][, stn := factor(nm9[as.character(s)], nm9)]
g1 <- ggplot(rw, aes(y, lr_out, colour = stn)) + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey60") + geom_line() + geom_point(size = .8) + labs(x = NULL, y = "log ratio", title = "AGI per return: out-migrants vs non-migrants", colour = NULL) + theme_minimal(base_size = 8)
g2 <- ggplot(rw, aes(y, net_agi, colour = stn)) + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey60") + geom_hline(yintercept = 0, colour = "grey50") + geom_line() + geom_point(size = .8) + labs(x = NULL, y = "% of non-migrants' AGI", title = "Net AGI outflow", colour = NULL) + theme_minimal(base_size = 8)
g3 <- ggplot(melt(ts[, .(y, `returns >= 200k` = sh_n200, `returns >= 1m` = sh_n1m, `AGI of returns >= 1m` = sh_agi1m, `all returns` = sh_ret)], id.vars = "y"), aes(y, value, colour = variable)) + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey60") + geom_line() + geom_point(size = .8) +
  labs(x = NULL, y = "% of the national total", title = "The six high-SALT states' share of the national top-bracket returns", colour = NULL) + theme_minimal(base_size = 8)
g4 <- ggplot(rw, aes(y, sh_200k, colour = stn)) + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey60") + geom_line() + geom_point(size = .8) + labs(x = NULL, y = "% of the state's returns", title = "Share of returns with AGI >= 200k", colour = NULL) + theme_minimal(base_size = 8)
ggsave(file.path(FIG, "c21_mover_trends.png"), (g1 | g2) / (g3 | g4), width = 11, height = 7, dpi = 150, bg = "white")
pl <- ser[treat == "high6"][, `:=`(ol = factor(ys[outcome], ys), sl = factor(sample, names(smp)))]
g5 <- ggplot(pl, aes(y, b, colour = sl)) + facet_wrap(~ ol, scales = "free_y", ncol = 3, labeller = label_wrap_gen(40)) + annotate("rect", xmin = 2019.5, xmax = 2022.5, ymin = -Inf, ymax = Inf, alpha = .06) +
  geom_hline(yintercept = 0, colour = "grey50") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey60") + geom_ribbon(aes(ymin = b - 1.96 * se, ymax = b + 1.96 * se, fill = sl), alpha = .1, colour = NA) + geom_line() + geom_point(size = .8) +
  scale_x_continuous(breaks = seq(2012, 2022, 2)) + scale_colour_brewer(NULL, palette = "Dark2") + scale_fill_brewer(NULL, palette = "Dark2") +
  labs(x = "SOI file year", y = "HighSALT x year, ref 2017; 95% CI, SE by state", title = "Movers' income, destination and household size, and the stock of top-bracket returns: six high-SALT states vs the rest", subtitle = "state + year FE, 2016-return weights") + theme_minimal(base_size = 8) + theme(legend.position = "bottom")
ggsave(file.path(FIG, "c21_mover_trends_es.png"), g5, width = 12, height = 9, dpi = 150, bg = "white")
