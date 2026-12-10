# Do the SOI county files add up to the state totals? (user, 2026-12-09: how prevalent is censoring of items because one return
# is too large a share, the IRS dominance rule, which is not marked in the county files)
# For every item in both files (N1 and the N/A pairs, counts of returns and amounts in $1,000s), TY2012-2022, 50 states and DC:
#   county sum   = sum over the state's counties of the county total (agi_stub 0) in the county files (build/soi/19; starred cells NA);
#   state total  = SOI Historic Table 2, AGI_STUB 0 (data/SOI/state_returns, raw files 12in54cmcsv.csv ... 22in55cmcsv.csv;
#                  2013 is an xlsx with the same flat layout; TY2011 has the old block layout and is not compared);
#   shortfall    = 100 x (1 - county sum / state total), nationally (sum over states) and by state-year.
# What can make the county sums fall short: (1) an item with fewer than 20 returns in a county is starred (marked, NA here);
# (2) dominance: an item where one or a few returns are too large a share is dropped without a mark; (3) rounding (counts to
# tens). Bound on (1): a starred county cell has at most 19 returns, so it can hide at most 19 returns (counts) and, for amounts,
# 19 x the state's mean amount per return with the item (state total A / state total N); "rest" = shortfall minus that bound,
# a lower bound on the unmarked part when the starred returns are not unusually large. The county files' own state rows are
# compared with the county sums too.
# Result (2026-12-09): no county total is starred, counts match within +-0.05%, and the county files' state rows equal the county
#   sums; the amount shortfalls are therefore the unmarked dominance drops (the returns are counted, part of the amount is not).
# Inputs: data/built/soi/county_agi_excel.csv.gz, data/SOI/state_returns/{yy}in5[45]cm*.csv / .xlsx.
# Outputs: output/validation/soi/02_county_vs_state_totals.{txt,csv} (csv: item x state x year), figures/02_county_vs_state_totals.{pdf,png}.
#   figures/02_pscorp_gap_by_state.{pdf,png} (user, 2026-12-09): partnership / S-corp income, state total minus county sum in $bn,
#   one panel per state, common y-axis, dashed line at TY2017, TY2013-2022.
#   The same for the other components of AGI in the county files (user, 2026-12-09): figures/02_{wages,interest,dividends,business,
#   capgain,irapens,unemp,ss}_gap_by_state.{pdf,png}; IRA distributions + pensions as one item (2018: the combined A01750).
suppressPackageStartupMessages({library(data.table); library(readxl); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("validation/soi"); FIG <- out_dir("validation/soi/figures")
qpdf <- function(filename, ...) grDevices::quartz(type = "pdf", file = filename, ...)
YRS <- 2012:2022
FN <- c(`2012` = "12in54cmcsv.csv", `2013` = "13in54cmcsv.xlsx", `2014` = "14in54cmcsv.csv", `2015` = "15in54cmcsv.csv", `2016` = "16in54cmcsv.csv",
        `2017` = "17in54cmcsv.csv", `2018` = "18in55cmagi.csv", `2019` = "19in55cmcsv.csv", `2020` = "20in55cmcsv.csv", `2021` = "21in55cmcsv.csv", `2022` = "22in55cmcsv.csv")
ITEM <- "^(N1|[NA][0-9]{5})$"
LAB <- c(N1 = "returns", `00100` = "AGI", `02650` = "total income", `00200` = "wages", `00300` = "taxable interest", `00600` = "ordinary dividends",
         `00650` = "qualified dividends", `00700` = "state and local tax refunds", `00900` = "business income (Sch. C)", `01000` = "net capital gain",
         `01400` = "taxable IRA distributions", `01700` = "taxable pensions", `01750` = "IRA + pensions (2018)", `02300` = "unemployment comp.",
         `02500` = "taxable Social Security", `26270` = "partnership / S-corp", `02900` = "statutory adjustments", `03220` = "educator expenses",
         `03300` = "self-employed retirement plans", `03270` = "self-employed health insurance", `03150` = "IRA payments", `03210` = "student loan interest",
         `04470` = "itemized deductions", `18425` = "state and local income taxes", `18450` = "general sales taxes", `18500` = "real estate taxes",
         `18800` = "personal property taxes", `18460` = "limited SALT deduction", `18300` = "taxes paid", `19300` = "mortgage interest paid",
         `19700` = "charitable contributions", `04800` = "taxable income", `05800` = "income tax before credits", `09600` = "AMT", `07100` = "total credits",
         `07300` = "foreign tax credit", `07180` = "child care credit", `07230` = "education credit (nonref.)", `07240` = "retirement savings credit",
         `07220` = "child tax credit", `07260` = "residential energy credit", `09400` = "self-employment tax", `85770` = "premium tax credit",
         `85775` = "advance premium tax credit", `09750` = "health care payment", `10600` = "total tax payments", `59660` = "EITC", `59720` = "EITC refundable part",
         `11070` = "additional child tax credit", `10960` = "education credit (ref.)", `11560` = "net premium tax credit", `06500` = "income tax",
         `10300` = "total tax liability", `85530` = "additional Medicare tax", `85300` = "net investment income tax", `11901` = "tax due at filing",
         `11902` = "overpayments refunded", `12000` = "overpayment credited", `04450` = "standard deduction", `04100` = "basic standard deduction",
         `04200` = "additional standard deduction", `17000` = "medical and dental expenses", `25870` = "rental and royalty income", `00400` = "tax-exempt interest",
         `11450` = "qualified sick and family leave credit", `10970` = "recovery rebate credit", `10971` = "economic impact payment", `10973` = "EIP 3",
         `06758` = "qualified business income deduction", `03240` = "domestic production activities deduction", `19500` = "mortgage interest to personal sellers", `19530` = "deductible points",
         `19550` = "mortgage insurance premiums", `19570` = "investment interest paid", `20950` = "other non-limited misc. deductions", `07225` = "other dependent credit", `11520` = "refundable child tax credit", `11530` = "refundable CTC (2021)")
lab <- function(it) { k <- sub("^[NA]", "", it); fifelse(it == "N1", "returns", paste0(fifelse(substr(it, 1, 1) == "N", "count: ", "amount: "), fifelse(k %in% names(LAB), LAB[k], k))) }

num <- function(x) if (is.numeric(x)) x else as.numeric(gsub(",", "", x))
H <- rbindlist(lapply(YRS, function(y) { f <- file.path(DATA, "SOI/state_returns", FN[[as.character(y)]])
  d <- if (grepl("xlsx$", f)) as.data.table(read_excel(f)) else fread(f); setnames(d, toupper(names(d)))
  d <- d[AGI_STUB == 0]; it <- grep(ITEM, names(d), value = TRUE)
  melt(d[, c("STATE", it), with = FALSE][, (it) := lapply(.SD, num), .SDcols = it], id.vars = "STATE", variable.name = "item", value.name = "ht",
       variable.factor = FALSE)[, year := y] }))
setnames(H, "STATE", "state")
X <- fread(file.path(DATA, "built/soi/county_agi_excel.csv.gz"))[agi_stub == 0 & year %in% YRS]
it <- grep(ITEM, names(X), value = TRUE)
XL <- melt(X[, c("year", "state", "countyfips", it), with = FALSE], id.vars = c("year", "state", "countyfips"), variable.name = "item", value.name = "v", variable.factor = FALSE)
ST <- setdiff(unique(X[countyfips != 0, state]), character(0)); stopifnot(length(ST) == 51L)
CS <- XL[countyfips != 0, .(cty = sum(v, na.rm = TRUE), nstar = sum(is.na(v)), ncty = .N), by = .(year, state, item)]
SR <- XL[countyfips == 0, .(row = v), by = .(year, state, item)]
D <- merge(merge(CS, SR, by = c("year", "state", "item")), H[state %in% ST], by = c("year", "state", "item"))
D <- D[!is.na(ht) & !(cty == 0 & nstar == ncty)]                         # item in both files for that year
# mean amount per return with the item (state total) for the small-cell bound on amounts
P <- D[grepl("^A", item) & item != "A00100", .(year, state, item, k = sub("^A", "", item))]
P <- merge(P, D[grepl("^N", item), .(year, state, k = sub("^N", "", item), n_ht = ht)], by = c("year", "state", "k"), all.x = TRUE)
P <- rbind(P[, .(year, state, item, n_ht)], D[item == "A00100", .(year, state, item)][D[item == "N1", .(year, state, n_ht = ht)], on = c("year", "state"), nomatch = NULL])
D <- merge(D, P, by = c("year", "state", "item"), all.x = TRUE)
D[, `:=`(type = fifelse(item == "N1" | grepl("^N", item), "count", "amount"), label = lab(item))]
D[, bound := fifelse(type == "count", 19 * nstar, 19 * nstar * fifelse(n_ht > 0, ht / n_ht, NA_real_))]
D[, `:=`(short = 100 * (1 - cty / ht), bound_pct = 100 * bound / ht, row_diff = 100 * (row / cty - 1))]
fwrite(D[order(item, year, state), .(item, label, type, year, state, state_total = ht, county_sum = cty, county_files_state_row = row, starred_counties = nstar,
                                     counties = ncty, shortfall_pct = short, starred_bound_pct = bound_pct)], file.path(OUT, "02_county_vs_state_totals.csv"))

N <- D[, .(ht = sum(ht), cty = sum(cty), bound = sum(bound, na.rm = TRUE), nstar = sum(nstar), ncty = sum(ncty), st_gt1 = sum(ht > 0 & short > 1), st_gt5 = sum(ht > 0 & short > 5),
           st_lt_m1 = sum(ht > 0 & short < -1), nst = sum(ht > 0)), by = .(item, label, type, year)]
N[, `:=`(short = 100 * (1 - cty / ht), bound_pct = 100 * bound / ht)][, rest := short - bound_pct]
S <- N[ht > 0, .(years = paste(range(year), collapse = "-"), short_med = median(short), short_min = min(short), short_max = max(short), bound_med = median(bound_pct),
                 rest_med = median(rest), starred_cty_share = 100 * sum(nstar) / sum(ncty), stateyears_gt1 = 100 * sum(st_gt1) / sum(nst), stateyears_gt5 = 100 * sum(st_gt5) / sum(nst)),
       by = .(item, label, type)]
MX <- D[ht > 0 & abs(ht) > 0, .SD[which.max(short)], by = item][, .(item, max_state_year = sprintf("%s %d: %.1f%%", state, year, short))]
S <- merge(S, MX, by = "item")[order(type, -short_med)]
r2 <- function(x) round(x, 2)

sink(file.path(OUT, "02_county_vs_state_totals.txt"), split = TRUE)
cat("County files summed by state vs Historic Table 2 state totals, TY2012-2022, 50 states and DC, county totals (agi_stub 0)\n")
cat("shortfall = 100 x (1 - county sum / state total); bound = most the starred (<20 returns) county cells can hide (19 returns per cell;\n")
cat("amounts: x the state's mean amount per return with the item); rest = shortfall - bound (unmarked: dominance, rounding)\n\n")
cat(sprintf("County files' own state rows vs county sums: max |difference| %.3f%% over all items, state-years (rounding)\n\n", D[is.finite(row_diff), max(abs(row_diff))]))
for (ty in c("amount", "count")) {
  cat(sprintf("== %ss: median over years of the national shortfall (min, max), %% of starred county cells, %% of state-years with a shortfall above 1%% / 5%%\n", ty))
  print(S[type == ty, .(item, label, years, short_med = r2(short_med), short_min = r2(short_min), short_max = r2(short_max), bound_med = r2(bound_med), rest_med = r2(rest_med),
                        starred_cty = r2(starred_cty_share), sy_gt1 = r2(stateyears_gt1), sy_gt5 = r2(stateyears_gt5), max_state_year)], nrows = 500)
  cat("\n") }
KEY <- c("N1", "A00100", "A02650", "A00200", "A00300", "A00600", "A01000", "A00900", "A26270", "A01400", "A01700", "A01750", "A02500",
         "N02650", "N00200", "N00300", "N00600", "N01000", "N00900", "N26270", "N02500")
cat("National shortfall by year (%), items used in the county event studies\n")
print(dcast(N[item %in% KEY, .(item = factor(item, KEY), label, year, v = r2(short))], item + label ~ year, value.var = "v"))
cat("\nState-years with the largest shortfalls, income amounts used in the event studies\n")
print(D[item %in% KEY & type == "amount", .SD[order(-short)][1:5, .(state, year, short = r2(short), bound_pct = r2(bound_pct), starred = nstar)], by = .(item, label)])
sink()

g <- N[item %in% c("A02650", "A00100", "A00200", "A00300", "A00600", "A01000", "A00900", "A26270", "A01400", "A01700", "A02500", "N1",
                   "N00200", "N00300", "N00600", "N01000", "N00900", "N26270", "N01400", "N01700", "N02500", "N02650")]
g[, `:=`(k = fifelse(item == "N1", "00100", sub("^[NA]", "", item)), what = fifelse(type == "count", "Returns with the item", "Amount"))]
g[k == "00100", what := fifelse(item == "N1", "Returns with the item", "Amount")]
g[, panel := factor(LAB[k], LAB[unique(k)])]
p <- ggplot(g, aes(year, short, colour = what)) + geom_hline(yintercept = 0, colour = "grey60") + geom_line(linewidth = 0.6) + geom_point(size = 1.3) +
  facet_wrap(~panel, nrow = 3, scales = "free_y") + scale_x_continuous(breaks = seq(2012, 2022, 4L)) +
  scale_colour_manual(values = c(Amount = "#b2182b", `Returns with the item` = "#2166ac"), name = NULL) +
  labs(x = "Tax year", y = "Shortfall of the county sums (% of the state total)", title = "SOI county files summed over counties vs Historic Table 2 state totals",
       subtitle = "National shortfall 100 × (1 − county sum / state total), 50 states and DC. AGI panel: returns (N1) and AGI. Pensions and IRA distributions: one combined item in 2018, not shown.") +
  theme_ptax(9) + theme(plot.subtitle = element_text(size = 7), legend.position = "bottom")
ggsave(file.path(FIG, "02_county_vs_state_totals.pdf"), p, width = 9.6, height = 6.4, bg = "white", device = qpdf)
ggsave(file.path(FIG, "02_county_vs_state_totals.png"), p, width = 9.6, height = 6.4, dpi = 200, bg = "white")

# Components of AGI: state total minus county sum ($bn), one panel per state, common y-axis within a figure
GI <- list(pscorp = list(it = "A26270", lab = "Partnership / S-corp income", fn = "02_pscorp_gap_by_state"),
           wages = list(it = "A00200", lab = "Wages and salaries"), interest = list(it = "A00300", lab = "Taxable interest"),
           dividends = list(it = "A00600", lab = "Ordinary dividends"), business = list(it = "A00900", lab = "Business income (Schedule C)"),
           capgain = list(it = "A01000", lab = "Net capital gain"), irapens = list(it = c("A01400", "A01700", "A01750"), lab = "Taxable IRA distributions and pensions"),
           unemp = list(it = "A02300", lab = "Unemployment compensation"), ss = list(it = "A02500", lab = "Taxable Social Security"))
for (k in names(GI)) { gi <- GI[[k]]
  G <- D[item %in% gi$it, .(gap = sum(as.numeric(ht) - as.numeric(cty)) / 1e6), by = .(state, year)]
  yrs <- paste(range(G$year), collapse = "-")
  p2 <- ggplot(G, aes(year, gap)) + geom_hline(yintercept = 0, colour = "grey60", linewidth = 0.3) + geom_vline(xintercept = 2017, linetype = 2, colour = "grey45", linewidth = 0.3) +
    geom_line(colour = "#b2182b", linewidth = 0.5) + geom_point(colour = "#b2182b", size = 0.8) +
    facet_wrap(~state, ncol = 9) + scale_x_continuous(breaks = c(2014, 2018, 2022)) +
    labs(x = "Tax year", y = "State total minus county sum ($bn)", title = sprintf("%s missing from the SOI county files, by state", gi$lab),
         subtitle = sprintf("Historic Table 2 state total minus the sum of the state's county totals in the SOI county files (%s), $bn, TY%s.%s\nDashed line: TY2017.",
                            paste(gi$it, collapse = " + "), yrs, if (k == "pscorp") " Not in the 2011-12 county files." else if (k == "irapens") " 2018: one combined item (A01750)." else "")) +
    theme_ptax(8) + theme(plot.subtitle = element_text(size = 7), strip.text = element_text(size = 7), axis.text = element_text(size = 6), panel.grid.minor = element_blank())
  fn <- if (is.null(gi$fn)) sprintf("02_%s_gap_by_state", k) else gi$fn
  ggsave(file.path(FIG, paste0(fn, ".pdf")), p2, width = 9.6, height = 7.2, bg = "white", device = qpdf)
  ggsave(file.path(FIG, paste0(fn, ".png")), p2, width = 9.6, height = 7.2, dpi = 200, bg = "white") }
