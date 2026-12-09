# Presentation figure of the Moretti & Wilson dyad elasticity by sample split, ACS household heads only (user, 2026-11-10).
# Specification as 40_mw_heterogeneity.R: log odds of out-migration log(flow_odt / stayers_ot) on Post_t x (DR_o - DR_d),
# DR = 2018 - 2017 change in the post-itemisation state income tax rate (12_rates_states.csv, pp of AGI); pair + year FE;
# Diop & Green controls (ln income, ln population, HPI level and change, unemployment, GDP growth, origin and destination;
# no-sales-tax destination); three-way clustered SE (pair, origin-year, destination-year); pre 2015-17, post 2018 and 2020
# (ACS year = survey year - 1; no 2019); zero flows dropped. Flow elasticity = b / 0.0125 (34's conversion).
# Splits (user): all states; adjacent vs non-adjacent states; origin's 2017 post-itemisation rate above vs below the median
# state; household AGI (survey-year dollars) < 100k, 100-200k, 200-300k, 300-400k, 400-500k, >= 500k; head under 65 vs 65+;
# owner vs renter. Household splits rebuild the dyad flows and the origin stayers within the group.
# dyads_pre_post = pairs with a flow in both a pre and a post year (the ones the pair FE leave to identify b).
# Outputs: output/designs/acs_itemizer/41_mw_heterogeneity_acs.csv, figures/41_mw_heterogeneity_acs.{png,pdf}.
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures"); BUILT <- file.path(DATA, "built/acs_itemizer")
XV <- c("pc_income", "pop", "hpi", "dhpi", "unemp", "gdp_growth"); X <- paste(c(paste0(XV, "_o"), paste0(XV, "_d")), collapse = " + "); CONV <- 0.0125; PY <- c(2018L, 2020L)
W <- fread(file.path(OUT, "12_rates_states.csv"))[, .(fips, st, DIFF, LEVEL)]
adj <- fread(file.path(DATA, "built/geo/border_points/pairs.csv"))[, .(a = st_a, b = st_b)]
adj <- merge(merge(adj, W[, .(a = st, fa = fips)], by = "a"), W[, .(b = st, fb = fips)], by = "b"); ADJ <- c(paste(adj$fa, adj$fb), paste(adj$fb, adj$fa))
HI <- W[LEVEL > median(LEVEL), fips]
prep <- function(d) { d <- merge(d[n1 > 0], W[, .(o = fips, D_o = DIFF)], by = "o"); d <- merge(d, W[, .(d = fips, D_d = DIFF)], by = "d")
  d[, `:=`(lo = log(n1 / (N_o - out_all)), dtau = D_o - D_d, od = paste(o, d), ot = paste(o, t), dt = paste(d, t))][is.finite(lo)] }
Actl <- fread(file.path(DATA, "built/soi/dg_dyad_panel_acs.csv"))[, c("o", "d", "t", paste0(XV, "_o"), paste0(XV, "_d"), "nst"), with = FALSE]
h <- dq(sprintf("SELECT year, hhwt, statefip, migrate1, migplac1, agi, ownershp, age FROM read_parquet('%s')
  WHERE year <> 2020 AND migrate1 BETWEEN 0 AND 3 AND NOT (migrate1 = 3 AND migplac1 > 56)", file.path(BUILT, "heads_hyp.parquet")))
st50 <- sort(unique(Actl$o)); h[, `:=`(o = fifelse(migrate1 == 3L, migplac1, statefip), t = year - 1L)]; h <- h[o %in% st50]
acs <- function(sel) { x <- h[sel]
  s <- x[, .(N_o = sum(hhwt), out_all = sum(hhwt * (migrate1 == 3L & statefip %in% st50 & statefip != o))), by = .(o, t)]
  f <- x[migrate1 == 3L & statefip %in% st50 & statefip != o, .(n1 = sum(hhwt), n_rec = .N), by = .(o, d = statefip, t)]
  prep(merge(merge(Actl, f, by = c("o", "d", "t")), s, by = c("o", "t"))) }
dd <- function(d) { q <- d[t %in% c(2015:2017, PY)][, pp := as.integer(t %in% PY)]
  m <- feols(as.formula(sprintf("lo ~ pp:dtau + nst + %s | od + t", X)), q, vcov = ~od + ot + dt, notes = FALSE); k <- which(names(coef(m)) == "pp:dtau")
  data.table(b = unname(coef(m)[k]), se = unname(se(m)[k]), n = nobs(m), dyads = uniqueN(q$od), dyads_pre_post = q[, any(pp == 1) & any(pp == 0), by = od][, sum(V1)], movers = sum(q$n_rec)) }
A <- acs(rep(TRUE, nrow(h)))
sel_d <- list(`All states` = list(`All origin-destination pairs` = function(d) rep(TRUE, nrow(d))),
  `Adjacency` = list(`Adjacent states` = function(d) d$od %in% ADJ, `Non-adjacent states` = function(d) !d$od %in% ADJ),
  `Origin's 2017 state income tax rate` = list(`Above median` = function(d) d$o %in% HI, `Below median` = function(d) !d$o %in% HI))
sel_h <- list(`Household AGI` = list(`< $100k` = quote(agi < 1e5), `$100-200k` = quote(agi >= 1e5 & agi < 2e5), `$200-300k` = quote(agi >= 2e5 & agi < 3e5),
                                     `$300-400k` = quote(agi >= 3e5 & agi < 4e5), `$400-500k` = quote(agi >= 4e5 & agi < 5e5), `$500k and above` = quote(agi >= 5e5)),
  `Age of household head` = list(`Under 65` = quote(age < 65), `65 and older` = quote(age >= 65)),
  `Tenure` = list(Owner = quote(ownershp == 1), Renter = quote(ownershp == 2)))
res <- list()
for (s in names(sel_d)) for (g in names(sel_d[[s]])) res[[length(res) + 1]] <- dd(A[sel_d[[s]][[g]](A)])[, `:=`(split = s, group = g)]
for (s in names(sel_h)) for (g in names(sel_h[[s]])) res[[length(res) + 1]] <- dd(acs(h[, eval(sel_h[[s]][[g]])]))[, `:=`(split = s, group = g)]
res <- rbindlist(res)[, `:=`(el = b / CONV, el_lo = (b - 1.96 * se) / CONV, el_hi = (b + 1.96 * se) / CONV)]
setcolorder(res, c("split", "group", "b", "se", "el", "el_lo", "el_hi", "n", "dyads", "dyads_pre_post", "movers")); fwrite(res, file.path(OUT, "41_mw_heterogeneity_acs.csv"))
print(res[, .(split, group, b = round(b, 4), se = round(se, 4), el = sprintf("%+.2f [%+.2f, %+.2f]", el, el_lo, el_hi), n, dyads, dyads_pre_post, movers)])
## figure
res[, `:=`(split = factor(split, unique(split)), group = factor(group, rev(unique(group))))]
g <- ggplot(res, aes(el, group)) + geom_vline(xintercept = 0, colour = "grey40", linewidth = 0.4) +
  geom_vline(xintercept = res[split == "All states", el], linetype = "22", colour = "#2166ac", linewidth = 0.3) +
  geom_errorbar(aes(xmin = el_lo, xmax = el_hi), width = 0, orientation = "y", colour = "#2166ac", linewidth = 0.5) + geom_point(colour = "#2166ac", size = 1.8) +
  geom_text(aes(x = Inf, label = format(n, big.mark = ",")), hjust = 1.05, size = 2.6, colour = "grey45") +
  facet_grid(split ~ ., scales = "free_y", space = "free_y", switch = "y", labeller = label_wrap_gen(22)) +
  scale_x_continuous(expand = expansion(mult = c(0.04, 0.12))) +
  labs(x = "Elasticity of out-migration w.r.t. the net-of-tax rate differential (95% CI)", y = NULL,
       caption = "ACS household heads, origin-destination state pairs. Post (2018, 2020) vs 2015-17; pair and year FE,\nDiop & Green controls; SE clustered by pair, origin-year and destination-year. Dashed line: all states.\nNumbers on the right: dyad-years.") +
  theme_ptax(10) + theme(strip.placement = "outside", strip.text.y.left = element_text(angle = 0, hjust = 1, face = "bold", size = 8.5),
                         panel.spacing.y = unit(0.6, "lines"), panel.grid.major.y = element_blank(), plot.caption = element_text(hjust = 0, size = 7.5, colour = "grey30"), plot.caption.position = "plot",
                         axis.title.x = element_text(size = 9, hjust = 0.5))
ggsave(file.path(FIG, "41_mw_heterogeneity_acs.png"), g, width = 7.5, height = 5.8, dpi = 300, bg = "white")
ggsave(file.path(FIG, "41_mw_heterogeneity_acs.pdf"), g, width = 7.5, height = 5.8, bg = "white")
