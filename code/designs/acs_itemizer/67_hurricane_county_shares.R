# Itemisers and low / zero-AGI returns in the counties hit by Hurricanes Harvey and Irma vs the rest (user, 2026-12-17: "How does the share
# of itemizers of hit areas compare to those that were not hit? Give me the time series. Do the same with low/zero AGI returns"), for the
# Florida / Texas TY2017 jump in returns (notebook 2026-12-09-fl-tx-ty2017-return-jump).
# Hit = counties FEMA designated for individual assistance (Individuals and Households Program, ihProgramDeclared) under DR-4332-TX
#   (Harvey, incident from 2017-08-23) and DR-4337-FL (Irma, from 2017-09-04); the other counties of both declarations got public
#   assistance only. Groups: Florida hit / other, Texas hit / other, rest of the US (49 states incl. DC; hurricane counties of other states,
#   e.g. Irma in Georgia, stay in it).
# Shares of all returns (N1 of the county's total row), pooled over the group's counties (= return-weighted): itemisers (N04470), returns
#   with AGI under $1 (zero or negative AGI, agi_stub 1), returns with AGI $1-10k (agi_stub 2, TY2012+; 2011's class 2 is $1-25k).
#   Class cells starred by SOI (folded into another class; 48-70 county-years in class 1) are left out of the numerator.
# Inputs: data/built/soi/county_agi_excel.csv.gz (build/soi/19), TY2011-2022 = returns processed 2012-2023;
#   data/external/fema/dds_4332_4337.json (OpenFEMA DisasterDeclarationsSummaries v2, both disasters; downloaded 2026-12-17, fetched here if missing).
# Outputs: output/designs/acs_itemizer/67_hurricane_county_shares.{txt,csv}, figures/67_hurricane_county_shares.{pdf,png}.
suppressPackageStartupMessages({library(data.table); library(jsonlite); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures")
qpdf <- function(filename, ...) grDevices::quartz(type = "pdf", file = filename, ...)

FJ <- file.path(DATA, "external/fema/dds_4332_4337.json")
if (!file.exists(FJ)) { dir.create(dirname(FJ), recursive = TRUE, showWarnings = FALSE)
  download.file("https://www.fema.gov/api/open/v2/DisasterDeclarationsSummaries?$filter=disasterNumber%20eq%204332%20or%20disasterNumber%20eq%204337&$top=1000", FJ, quiet = TRUE) }
F <- as.data.table(fromJSON(FJ)$DisasterDeclarationsSummaries)[, .(statefips = as.integer(fipsStateCode), countyfips = as.integer(fipsCountyCode), ih = ihProgramDeclared)]
F <- F[, .(ih = any(ih)), by = .(statefips, countyfips)]
stopifnot(F[statefips == 12, .N] == 67L, F[statefips == 48, .N] == 53L)

X <- fread(file.path(DATA, "built/soi/county_agi_excel.csv.gz"), select = c("year", "statefips", "countyfips", "agi_stub", "N1", "N04470"))[countyfips > 0]
X <- merge(X, F, by = c("statefips", "countyfips"), all.x = TRUE)
GR <- c("Florida: Irma individual-assistance counties", "Florida: other counties", "Texas: Harvey individual-assistance counties", "Texas: other counties", "Rest of the US")
X[, grp := factor(fcase(statefips == 12L & ih %in% TRUE, GR[1], statefips == 12L, GR[2], statefips == 48L & ih %in% TRUE, GR[3], statefips == 48L, GR[4], default = GR[5]), GR)]
T <- X[agi_stub == 0L, .(counties = .N, returns = sum(N1), item = sum(N04470)), by = .(grp, year)]
L <- X[agi_stub %in% 1:2, .(n = sum(N1, na.rm = TRUE), starred = sum(is.na(N1))), by = .(grp, year, agi_stub)]
S <- merge(T, dcast(L, grp + year ~ agi_stub, value.var = c("n", "starred")), by = c("grp", "year"))
S[, `:=`(sh_item = 100 * item / returns, sh_neg = 100 * n_1 / returns, sh_1_10 = fifelse(year >= 2012L, 100 * n_2 / returns, NA_real_))]
S[, `:=`(g_returns = 100 * (log(returns) - log(shift(returns))), g_item = 100 * (log(item) - log(shift(item))), g_neg = 100 * (log(n_1) - log(shift(n_1))),
         g_1_10 = fifelse(year >= 2013L, 100 * (log(n_2) - log(shift(n_2))), NA_real_)), by = grp]
setorder(S, grp, year)
fwrite(S[, .(group = grp, year, counties, returns, itemizers = item, agi_under_1 = n_1, agi_1_10k = fifelse(year >= 2012L, n_2, NA_real_), starred_under_1 = starred_1,
             pct_itemizers = sh_item, pct_agi_under_1 = sh_neg, pct_agi_1_10k = sh_1_10, growth_returns = g_returns, growth_itemizers = g_item, growth_agi_under_1 = g_neg, growth_agi_1_10k = g_1_10)],
       file.path(OUT, "67_hurricane_county_shares.csv"))

SH <- c("FL hit", "FL other", "TX hit", "TX other", "Rest")
sink(file.path(OUT, "67_hurricane_county_shares.txt"), split = TRUE); op <- options(width = 220)
cat("Hit = FEMA individual assistance under Harvey (DR-4332-TX) / Irma (DR-4337-FL); SOI county files TY2011-2022 (processed the following year); pooled over counties\n")
print(S[year == 2016, .(group = grp, short = SH[as.integer(grp)], counties, returns_2016_m = round(returns / 1e6, 2))], row.names = FALSE)
pt <- function(v, lab, dig = 1) { cat(sprintf("\n%s\n", lab)); w <- dcast(S[, .(year, g = factor(SH[as.integer(grp)], SH), v = round(get(v), dig))], year ~ g, value.var = "v"); print(w, row.names = FALSE) }
pt("sh_item", "Itemisers, % of returns"); pt("sh_neg", "Returns with AGI under $1 (zero or negative), % of returns", 2); pt("sh_1_10", "Returns with AGI $1-10k, % of returns (2012+)", 2)
pt("g_returns", "Growth of all returns, % (log change from the previous year)"); pt("g_item", "Growth of itemisers, %"); pt("g_neg", "Growth of returns with AGI under $1, %"); pt("g_1_10", "Growth of returns with AGI $1-10k, % (2013+)")
cat(sprintf("\nStarred (folded) class-1 cells by group, all years: %s\n", paste(S[, .(s = sum(starred_1)), by = grp][, sprintf("%s %d", SH[as.integer(grp)], s)], collapse = "; ")))
options(op); sink()

ML <- c(sh_item = "Itemisers", sh_neg = "AGI under $1 (zero or negative)", sh_1_10 = "AGI $1–10k")
g <- melt(S[, .(grp, year, sh_item, sh_neg, sh_1_10)], id.vars = c("grp", "year"), na.rm = TRUE)[, m := factor(ML[as.character(variable)], ML)]
COL <- setNames(c("#b2182b", "#f4a582", "#2166ac", "#92c5de", "grey40"), GR)
p <- ggplot(g, aes(year, value, colour = grp)) + annotate("rect", xmin = 2016.5, xmax = 2017.5, ymin = -Inf, ymax = Inf, fill = "grey92") +
  geom_line(linewidth = 0.6) + geom_point(size = 1.2) + facet_wrap(~m, ncol = 3, scales = "free_y") + scale_x_continuous(breaks = seq(2011, 2022, 2L)) +
  scale_colour_manual(values = COL, name = NULL) + guides(colour = guide_legend(ncol = 2)) +
  labs(x = "Tax year", y = "% of all returns", title = "Itemisers and low-AGI returns in the counties hit by Harvey and Irma",
       subtitle = paste0("SOI county files, shares of all returns pooled over each group's counties. Hit = counties designated by FEMA for individual assistance after Harvey (Texas, August 2017)\n",
                         "or Irma (Florida, September 2017); the other counties of both states as separate groups. Shaded: TY2017 (returns processed in 2018). $1–10k from TY2012.")) +
  theme_ptax(9) + theme(plot.subtitle = element_text(size = 7), legend.position = "bottom")
ggsave(file.path(FIG, "67_hurricane_county_shares.pdf"), p, width = 9.6, height = 4.6, bg = "white", device = qpdf)
ggsave(file.path(FIG, "67_hurricane_county_shares.png"), p, width = 9.6, height = 4.6, dpi = 200, bg = "white")
