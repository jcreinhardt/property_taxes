# Heterogeneity in the Moretti & Wilson dyad elasticity (user, 2026-11-10: pair + year FE only, Diop & Green controls allowed;
# split the sample and plot the coefficients). Specification of 34_logodds_dtau.R's pair + year FE column:
#   lo_odt = log(flow_odt / stayers_ot) on Post_t x (DR_o - DR_d), DR = 2018 - 2017 change in the schedule-based
#   post-itemisation state income tax rate (12_rates_states.csv, pp of AGI); pair + year FE; Diop & Green controls (ln income,
#   ln population, HPI level and change, unemployment, GDP growth of origin and destination; no-sales-tax destination);
#   three-way clustered SE (pair, origin-year, destination-year); pre 2015-17; post 2018-20 (user, 2026-11-10; was SOI 2018-19,
#   ACS 2018 and 2018 + 2020): SOI 2018, 2019, 2020, ACS 2018 and 2020
#   (ACS year = survey year - 1, no 2019); zero flows dropped, so each split keeps its own dyad-years.
#   Flow elasticity = b / 0.0125 (34's conversion: 1 pp of the post-itemisation rate = 1.25 log points of the net-of-tax rate);
#   positive = a larger rise in the origin's rate relative to the destination's raises out-migration.
# Splits (chosen by this script, 2026-11-10):
#   dyad (SOI and ACS): adjacent vs non-adjacent states (border_parcel pairs.csv); origin CA/NY/FL/TX vs other; destination
#     without vs with a state income tax (nit_d); origin's 2017 post-itemisation rate above vs below the median state.
#   household (ACS heads only; flows and stayers rebuilt within the group from heads_hyp.parquet, characteristics at the
#     survey): imputed 2017 itemiser vs not (item17), AGI >= $100k vs below, AGI class (user, 2026-11-10: finer AGI split;
#     heads_hyp's SOI size classes of real AGI, stub 1-5 = < 25k, 25-50k, 50-75k, 75-100k, 100-200k, stubs 6-8 pooled as
#     >= 200k: 7-8 have 86k records), owner vs renter, head < 45 / 45-64 / 65+,
#     married vs not, children vs none.
# Inputs: data/built/soi/dg_dyad_panel_{soi,acs}.csv (acs_itemizer/06), data/built/exposure/soi_state_salt_panel.csv,
#   data/built/acs_itemizer/heads_hyp.parquet, output/designs/acs_itemizer/12_rates_states.csv (copied from the acs_itemizer
#   branch, worktree altos-data-hpc-location-77c629), data/built/geo/border_points/pairs.csv.
# Outputs: output/designs/acs_itemizer/40_mw_heterogeneity.{csv,txt}, figures/40_mw_heterogeneity.png.
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures"); BUILT <- file.path(DATA, "built/acs_itemizer")
XV <- c("pc_income", "pop", "hpi", "dhpi", "unemp", "gdp_growth"); X <- paste(c(paste0(XV, "_o"), paste0(XV, "_d")), collapse = " + "); CONV <- 0.0125
W <- fread(file.path(OUT, "12_rates_states.csv"))[, .(fips, st, DIFF, LEVEL)]
adj <- fread(file.path(DATA, "built/geo/border_points/pairs.csv"))[, .(a = st_a, b = st_b)]
adj <- merge(merge(adj, W[, .(a = st, fa = fips)], by = "a"), W[, .(b = st, fb = fips)], by = "b"); ADJ <- c(paste(adj$fa, adj$fb), paste(adj$fb, adj$fa))
B4 <- W[st %in% c("CA", "NY", "FL", "TX"), fips]; HI <- W[LEVEL > median(LEVEL), fips]
prep <- function(d) { d <- merge(d[n1 > 0], W[, .(o = fips, D_o = DIFF)], by = "o"); d <- merge(d, W[, .(d = fips, D_d = DIFF)], by = "d")
  d[, `:=`(lo = log(n1 / (N_o - out_all)), dtau = D_o - D_d, od = paste(o, d), ot = paste(o, t), dt = paste(d, t))][is.finite(lo)] }
## SOI returns (as 34)
sp <- fread(file.path(DATA, "built/exposure/soi_state_salt_panel.csv"))
S <- fread(file.path(DATA, "built/soi/dg_dyad_panel_soi.csv"))[t <= 2020]; S <- merge(S, sp[, .(o = fips, t = ty, N_o = n1)], by = c("o", "t"))[, out_all := sum(pmax(n1, 0)), by = .(o, t)]
S <- prep(S)
## ACS heads: controls from 06's dyad panel, flows rebuilt from the heads (all heads and within each household group)
Actl <- fread(file.path(DATA, "built/soi/dg_dyad_panel_acs.csv"))[, c("o", "d", "t", "n1", paste0(XV, "_o"), paste0(XV, "_d"), "nit", "nst"), with = FALSE]
h <- dq(sprintf("SELECT year, hhwt, statefip, migrate1, migplac1, item17, agi, stub, ownershp, age, married::INT married, nchild FROM read_parquet('%s')
  WHERE year <> 2020 AND migrate1 BETWEEN 0 AND 3 AND NOT (migrate1 = 3 AND migplac1 > 56)", file.path(BUILT, "heads_hyp.parquet")))
st50 <- sort(unique(Actl$o)); h[, `:=`(o = fifelse(migrate1 == 3L, migplac1, statefip), t = year - 1L)]; h <- h[o %in% st50]
acs <- function(sel) { x <- h[sel]
  s <- x[, .(N_o = sum(hhwt), out_all = sum(hhwt * (migrate1 == 3L & statefip %in% st50 & statefip != o))), by = .(o, t)]
  f <- x[migrate1 == 3L & statefip %in% st50 & statefip != o, .(n1 = sum(hhwt)), by = .(o, d = statefip, t)]
  prep(merge(merge(Actl[, !"n1"], f, by = c("o", "d", "t")), s, by = c("o", "t"))) }
A <- acs(rep(TRUE, nrow(h)))
chk <- merge(A[, .(o, d, t, n1)], Actl[n1 > 0, .(o, d, t, n1_06 = n1)], by = c("o", "d", "t"))
cat(sprintf("ACS rebuild vs 06's panel: %d of %d positive dyad-years matched, total flows %.3f of 06's, corr %.4f\n", nrow(chk), Actl[n1 > 0, .N], sum(chk$n1) / Actl[n1 > 0, sum(n1)], cor(chk$n1, chk$n1_06)))
## estimator
dd <- function(d, py) { q <- d[t %in% c(2015:2017, py)][, pp := as.integer(t %in% py)]   # not "post": the SOI panel has a post column
  m <- tryCatch(feols(as.formula(sprintf("lo ~ pp:dtau + nst + %s | od + t", X)), q, vcov = ~od + ot + dt), error = function(e) NULL); if (is.null(m)) return(NULL)
  k <- which(names(coef(m)) == "pp:dtau"); if (!length(k)) return(NULL)
  data.table(b = unname(coef(m)[k]), se = unname(se(m)[k]), n = nobs(m), dyads = uniqueN(q$od), out_rate = q[, .(r = out_all[1] / N_o[1]), by = .(o, t)][, mean(r)]) }
dsplit <- list(`all dyads` = list(all = function(d) rep(TRUE, nrow(d))),
  `adjacent states` = list(adjacent = function(d) d$od %in% ADJ, `not adjacent` = function(d) !d$od %in% ADJ),
  `origin` = list(`CA, NY, FL, TX` = function(d) d$o %in% B4, `other 46 + DC` = function(d) !d$o %in% B4),
  `destination income tax` = list(`no income tax` = function(d) d$nit == 1, `income tax` = function(d) d$nit == 0),
  `origin 2017 rate` = list(`above median` = function(d) d$o %in% HI, `below median` = function(d) !d$o %in% HI))
hsplit <- list(`itemiser 2017 (imputed)` = list(itemiser = quote(item17 == 1L), `non-itemiser` = quote(item17 == 0L)),
  `AGI` = list(`>= $100k` = quote(agi >= 1e5), `< $100k` = quote(agi < 1e5)),
  `AGI class` = list(`< $25k` = quote(stub == 1L), `$25-50k` = quote(stub == 2L), `$50-75k` = quote(stub == 3L), `$75-100k` = quote(stub == 4L),
                     `$100-200k` = quote(stub == 5L), `>= $200k` = quote(stub >= 6L)),
  `tenure` = list(owner = quote(ownershp == 1), renter = quote(ownershp == 2)),
  `age of head` = list(`< 45` = quote(age < 45), `45-64` = quote(age >= 45 & age < 65), `65+` = quote(age >= 65)),
  `married` = list(married = quote(married == 1L), `not married` = quote(married == 0L)),
  `children` = list(children = quote(nchild > 0), `no children` = quote(nchild == 0)))
POST <- list(`SOI returns` = list(`2018-20` = 2018:2020), `ACS household heads` = list(`2018-20` = c(2018L, 2020L)))
res <- list()
for (src in names(POST)) { D <- if (src == "SOI returns") S else A
  for (sp_ in names(dsplit)) for (g in names(dsplit[[sp_]])) for (pn in names(POST[[src]])) { r <- dd(D[dsplit[[sp_]][[g]](D)], POST[[src]][[pn]])
    if (!is.null(r)) res[[length(res) + 1]] <- r[, `:=`(source = src, family = "dyad", split = sp_, group = g, post = pn)] } }
for (sp_ in names(hsplit)) for (g in names(hsplit[[sp_]])) { Ag <- acs(h[, eval(hsplit[[sp_]][[g]])])
  for (pn in names(POST$`ACS household heads`)) { r <- dd(Ag, POST$`ACS household heads`[[pn]])
    if (!is.null(r)) res[[length(res) + 1]] <- r[, `:=`(source = "ACS household heads", family = "household", split = sp_, group = g, post = pn)] } }
res <- rbindlist(res)[, `:=`(el = b / CONV, el_lo = (b - 1.96 * se) / CONV, el_hi = (b + 1.96 * se) / CONV)]
setcolorder(res, c("source", "family", "split", "group", "post", "b", "se", "el", "el_lo", "el_hi", "n", "dyads", "out_rate"))
fwrite(res, file.path(OUT, "40_mw_heterogeneity.csv"))
sink(file.path(OUT, "40_mw_heterogeneity.txt"), split = TRUE)
cat("Moretti & Wilson dyad design by sample split: log odds of out-migration on Post x (DR_o - DR_d), pair + year FE, Diop & Green controls,\nthree-way clustered SE, pre 2015-17. b in log points per pp; flow elasticity = b / 0.0125 with 95% CI.\n\n")
print(as.data.frame(res[, .(source, split, group, post, b = round(b, 4), se = round(se, 4), elasticity = sprintf("%+.2f [%+.2f, %+.2f]", el, el_lo, el_hi), n, dyads)]), row.names = FALSE)
sink()
## coefficient plot
res[, lab := factor(paste0(split, ": ", group), rev(unique(paste0(split, ": ", group))))]
res[, source := factor(source, names(POST))]
g <- ggplot(res, aes(el, lab, colour = post)) + geom_vline(xintercept = 0, colour = "grey50") +
  geom_pointrange(aes(xmin = el_lo, xmax = el_hi), position = position_dodge(width = 0.6), size = 0.25) +
  facet_grid(family ~ source, scales = "free", space = "free_y") + scale_colour_manual(values = c(`2018-20` = "#2166ac"), guide = "none") +
  theme_minimal(base_size = 9) + theme(legend.position = "bottom") +
  labs(x = "flow elasticity of the out-migration odds w.r.t. the net-of-tax rate differential (b / 0.0125), 95% CI", y = NULL,
       title = "Moretti & Wilson dyad elasticity by sample split: Post x change in the post-itemisation state income tax rate differential",
       subtitle = "log odds of out-migration; pair + year FE, Diop & Green controls; three-way clustered SE (pair, origin-year, destination-year); pre 2015-17, post 2018-20 (SOI 2018, 2019, 2020; ACS 2018 and 2020, no 2019 survey year)\nhousehold splits (ACS only) rebuild ACS flows within the group")
ggsave(file.path(FIG, "40_mw_heterogeneity.png"), g, width = 10, height = 9.5, dpi = 150, bg = "white")
