# Average post-2017 effect of the change in the post-itemisation state income tax rate (2026-11-09): the year dummies of 16
# replaced by Post. y_odt ~ T + Post x T + no-sales-tax + their controls | origin + year (Post itself absorbed), White SE,
# T = DIFF_o - DIFF_d (12, pp of AGI), outcomes per 1,000 origin returns; SOI 2011-19 and ACS; big-four dyads vs the rest;
# pre-period 2015-17 (main, symmetric with the two post years) and 2011-17; SEs White, origin, origin + destination, pair, three-way pair + origin-year + destination-year. Elasticity per year eps = -(1 - ATR) n_d b / 10 (ATR 0.18; n_d 49 / 45),
# cumulative 2018-19 = 2 eps.
# Inputs: data/built/soi/dg_dyad_panel_{soi,acs}.csv (06), data/built/exposure/soi_state_salt_panel.csv, output/designs/acs_itemizer/12_rates_states.csv.
# Output: output/designs/acs_itemizer/17_post_diff.{txt,csv}
suppressPackageStartupMessages({library(data.table); library(fixest)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer")
B4 <- c(36, 6, 12, 48); XV <- c("pc_income", "pop", "hpi", "dhpi", "unemp", "gdp_growth"); X <- paste(c(paste0(XV, "_o"), paste0(XV, "_d")), collapse = " + "); K <- 0.82 / 10
sp <- fread(file.path(DATA, "built/exposure/soi_state_salt_panel.csv")); W <- fread(file.path(OUT, "12_rates_states.csv"))[, .(fips, DIFF)]
P <- list(`SOI returns` = fread(file.path(DATA, "built/soi/dg_dyad_panel_soi.csv"))[t <= 2019], `ACS household heads` = fread(file.path(DATA, "built/soi/dg_dyad_panel_acs.csv")))
for (nm in names(P)) { d <- merge(P[[nm]], sp[, .(o = fips, t = ty, N_o = n1)], by = c("o", "t"))
  d <- merge(d, W[, .(o = fips, D_o = DIFF)], by = "o"); d <- merge(d, W[, .(d = fips, D_d = DIFF)], by = "d")
  d[, `:=`(emig_r = 1e3 * n1 / N_o, net_r = 1e3 * (n1 - n1_rev) / N_o, diff = D_o - D_d, post = as.integer(t >= 2018), big4 = o %in% B4 | d %in% B4)]; P[[nm]] <- d }
G <- c(`dyads with NY CA FL TX` = TRUE, `all other dyads` = FALSE); PRE <- list(`pre 2015-17` = 2015:2017, `pre 2011-17` = 2011:2017)
R <- rbindlist(lapply(names(P), \(src) rbindlist(lapply(names(G), \(s) rbindlist(lapply(names(PRE), \(pr) rbindlist(lapply(c("emig_r", "net_r"), \(y) {
  d <- P[[src]][big4 == G[s] & (t %in% PRE[[pr]] | post == 1)]
  m <- feols(as.formula(sprintf("%s ~ diff + post:diff + nst + %s | o + t", y, X)), d, vcov = "hetero")
  d[, `:=`(od = paste(o, d), ot = paste(o, t), dt = paste(d, t))]; k <- grep("post", names(coef(m)))[1]
  data.table(source = src, sample = s, pre = pr, outcome = y, n = nobs(m), main = coef(m)["diff"], b = coef(m)[k], se = se(m)[k], se_o = se(m, vcov = ~o)[k], se_od = se(m, vcov = ~o + d)[k],
             se_pair = se(m, vcov = ~od)[k], se_3w = se(m, vcov = ~od + ot + dt)[k]) }))))))))
R[, `:=`(n_d = fifelse(sample == "all other dyads", 45, 49))][, `:=`(eps_2y = -2 * K * n_d * b, se_2y = 2 * K * n_d * se, se_2y_od = 2 * K * n_d * se_od, se_2y_pair = 2 * K * n_d * se_pair, se_2y_3w = 2 * K * n_d * se_3w)]
fwrite(R, file.path(OUT, "17_post_diff.csv"))
sink(file.path(OUT, "17_post_diff.txt"))
cat("Post x (DIFF_o - DIFF_d): per 1,000 origin returns per pp of the change differential, their controls, origin + year FE. SEs: White | origin | origin + destination | pair | three-way pair + origin-year + destination-year (Moretti-Wilson). eps_2y = stock elasticity cumulative 2018-19 (= 2 x -(1-ATR) n_d b / 10), 95% CI under pair and three-way SEs.\n")
print(R[, .(source, sample, pre, outcome, b = sprintf("%+.3f (%.3f | %.3f | %.3f | %.3f | %.3f)", b, se, se_o, se_od, se_pair, se_3w), eps_2y = round(eps_2y, 2), ci_pair = sprintf("[%.2f, %.2f]", eps_2y - 1.96 * se_2y_pair, eps_2y + 1.96 * se_2y_pair), ci_3way = sprintf("[%.2f, %.2f]", eps_2y - 1.96 * se_2y_3w, eps_2y + 1.96 * se_2y_3w))])
sink(); cat(readLines(file.path(OUT, "17_post_diff.txt")), sep = "\n")
