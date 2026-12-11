# How censored are the SOI ZIP code files? (user, 2026-12-10: before moving the county designs to ZIPs: (a) AGI classes folded
# together, (b) return counts suppressed, (c) amounts by AGI class suppressed; check by aggregating ZIPs to states.)
# SOI disclosure rules (ZIP documentation guides 2017 and 2022, data/SOI/zipcode_returns_w_agi/docs/): ZIPs with fewer than 100
#   returns (and single-building / nonresidential ZIPs) are pooled into "other" (99999) in each state; an item with fewer than 20
#   returns in an AGI class is combined with another AGI class of the same ZIP (the CSV shows 0 in the collapsed class); items
#   with fewer than 20 returns in the whole ZIP are excluded; counts are rounded to tens; returns with negative AGI, without a
#   ZIP, with a ZIP that does not match the state, and APO / foreign / territory addresses are excluded; dominance suppression.
#   Benchmark: Historic Table 2 (HT2), 50 states and DC (its 'OA' other-areas row and US row left out). The ZIP aggregate is the sum of
#   all ZIP rows including 99999 (what a ZIP-level analysis adds up); the ZIP files' own state rows (00000) differ from it slightly
#   (counts: rounding; amounts: some class allocations, e.g. TX partnership income 2013), shown as a check.
# Classes: ZIP 1-6 = $1-25k, $25-50k, $50-75k, $75-100k, $100-200k, $200k+; HT2 2-10 mapped to them (2+3 -> 1, 4 -> 2, 5 -> 3,
#   6 -> 4, 7 -> 5, 8+9+10 -> 6); HT2 class 1 (no AGI, includes negative AGI) has no ZIP counterpart and is left out.
# Measures, TY2011-2022 for the ZIP files, HT2 comparison TY2012-2022 (2011 state file has the old layout, as in 02):
#   (a) folding:   share of ZIP x class cells with 0 returns (collapsed), by class; ZIP sums vs HT2 by class (returns, people N2, AGI):
#                  a class short in the ZIP file and its neighbour over = folded returns; the all-class gap in returns = exclusions,
#                  so class gap minus that is the folding (and, for amounts, suppression) part;
#   (b) suppression of returns: share of returns, people and AGI in "other" (99999), by class; ZIPs in the file;
#   (c) amounts:   every item in both files (counts N, amounts A), ZIP-file total (classes 1-6) vs HT2 (classes 2-10), share in 99999;
#                  share of cells with returns (N1 > 0) but a zero item count; per ZIP, sum over classes vs the no-AGI-class file
#                  (zpallnoagi, the ZIP total) for returns, AGI and items: what class-level suppression loses inside a ZIP.
#   Check: ZIP-file state rows vs ZIP sums, national, by item and class.
# Inputs: data/SOI/zipcode_returns_w_agi/{yy}zpallagi.csv, data/SOI/zipcode_returns/{yy}zpallnoagi.csv, data/SOI/state_returns/ (as 02).
# Outputs: output/validation/soi/03_zip_vs_state_totals.txt, 03_zip_vs_state_totals.csv (item x class x year, national),
#   figures/03_zip_vs_state_totals.{pdf,png} (gap vs HT2 by class: returns, AGI; share in 99999).
suppressPackageStartupMessages({library(data.table); library(readxl); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("validation/soi"); FIG <- out_dir("validation/soi/figures")
qpdf <- function(filename, ...) grDevices::quartz(type = "pdf", file = filename, ...)
YZ <- 2011:2022; YH <- 2012:2022
FN <- c(`2012` = "12in54cmcsv.csv", `2013` = "13in54cmcsv.xlsx", `2014` = "14in54cmcsv.csv", `2015` = "15in54cmcsv.csv", `2016` = "16in54cmcsv.csv",
        `2017` = "17in54cmcsv.csv", `2018` = "18in55cmagi.csv", `2019` = "19in55cmcsv.csv", `2020` = "20in55cmcsv.csv", `2021` = "21in55cmcsv.csv", `2022` = "22in55cmcsv.csv")
ITEM <- "^(N1|N2|[NA][0-9]{5})$"
CL <- c("$1–25k", "$25–50k", "$50–75k", "$75–100k", "$100–200k", "$200k+")
MAP <- c(NA, 1L, 1L, 2L, 3L, 4L, 5L, 6L, 6L, 6L)              # HT2 class 1..10 -> ZIP class
LAB <- c(N1 = "returns", N2 = "people", A00100 = "AGI", A00200 = "wages", A00300 = "taxable interest", A00600 = "ordinary dividends",
         A00900 = "business income", A01000 = "net capital gain", A26270 = "partnership / S-corp", A01400 = "taxable IRA distr.", A01700 = "taxable pensions",
         A02500 = "taxable Social Security", A02650 = "total income", A04470 = "itemized deductions", A18425 = "state and local income taxes",
         A18500 = "real estate taxes", A18300 = "taxes paid", A19300 = "mortgage interest", A19700 = "charitable contributions", A06500 = "income tax",
         A04800 = "taxable income", A59660 = "EITC", N04470 = "count: itemizers", N18500 = "count: real estate taxes", N00200 = "count: wages",
         N01000 = "count: capital gain", N26270 = "count: partnership / S-corp")
num <- function(x) if (is.numeric(x)) as.numeric(x) else as.numeric(gsub(",", "", x))
rdz <- function(f) { d <- fread(f, colClasses = list(character = "STATE")); setnames(d, toupper(names(d))); setnames(d, c("ZIPCODE", "AGI_STUB"), c("zip", "stub"))
  it <- grep(ITEM, names(d), value = TRUE); d[, (it) := lapply(.SD, num), .SDcols = it]; d[, c("STATE", "zip", "stub", it), with = FALSE] }

Z <- list(); C <- list(); K <- list(); NA2 <- list(); CHK <- list()
for (y in YZ) {
  d <- rdz(file.path(DATA, sprintf("SOI/zipcode_returns_w_agi/%02dzpallagi.csv", y %% 100)))
  it <- grep(ITEM, names(d), value = TRUE)
  L <- melt(d, id.vars = c("STATE", "zip", "stub"), measure.vars = it, variable.name = "item", value.name = "v", variable.factor = FALSE)
  L[, kind := fifelse(zip == 0, "row", fifelse(zip == 99999, "other", "zip"))]
  A <- dcast(L[, .(v = sum(v, na.rm = TRUE)), by = .(item, stub, kind)], item + stub ~ kind, value.var = "v")[, year := y]
  Z[[as.character(y)]] <- A
  R <- d[zip > 0 & zip < 99999]
  C[[as.character(y)]] <- R[, .(year = y, cells = .N, zero_cells = sum(N1 == 0), min_pos = min(N1[N1 > 0])), by = stub]
  K[[as.character(y)]] <- data.table(year = y, zips = uniqueN(R[, paste(STATE, zip)]), zips_all_zero = R[, .(z = all(N1 == 0)), by = .(STATE, zip)][, sum(z)])
  # items: cells with returns but a zero (excluded or collapsed) item count
  ni <- intersect(c("N00200", "N00300", "N00600", "N00900", "N01000", "N26270", "N02500", "N04470", "N18500", "N19300"), names(R))
  NA2[[as.character(y)]] <- melt(R[N1 > 0, c("stub", ni), with = FALSE], id.vars = "stub", variable.name = "item", value.name = "n", variable.factor = FALSE)[
    , .(year = y, cells = .N, zero_item = sum(n == 0)), by = .(item, stub)]
  # per ZIP: sum over classes vs the ZIP total file
  na <- rdz(file.path(DATA, sprintf("SOI/zipcode_returns/%02dzpallnoagi.csv", y %% 100)))[zip > 0 & zip < 99999]
  ci <- intersect(c("N1", "A00100", "A00200", "A00300", "A00600", "A01000", "A26270", "A18500", "A04470"), intersect(names(na), names(R)))
  S <- R[, lapply(.SD, sum, na.rm = TRUE), by = .(STATE, zip), .SDcols = ci]
  M <- merge(melt(S, id.vars = c("STATE", "zip"), variable.name = "item", value.name = "cls", variable.factor = FALSE),
             melt(na[, c("STATE", "zip", ci), with = FALSE], id.vars = c("STATE", "zip"), variable.name = "item", value.name = "tot", variable.factor = FALSE), by = c("STATE", "zip", "item"))
  NA2[[paste0("tot", y)]] <- M[, .(year = y, item, zips = .N, zips_off1 = sum(abs(cls - tot) > 0.01 * pmax(abs(tot), 1) & abs(cls - tot) > 10),
                                   cls = sum(cls), tot = sum(tot)), by = item][, .SD[1], by = item]
  rm(d, L, R, na, S, M); gc(verbose = FALSE) }
Z <- rbindlist(Z, fill = TRUE); C <- rbindlist(C); K <- rbindlist(K)
NI <- rbindlist(NA2[!grepl("^tot", names(NA2))]); NT <- rbindlist(NA2[grepl("^tot", names(NA2))], fill = TRUE)

H <- rbindlist(lapply(YH, function(y) { f <- file.path(DATA, "SOI/state_returns", FN[[as.character(y)]])
  d <- if (grepl("xlsx$", f)) as.data.table(read_excel(f)) else fread(f); setnames(d, toupper(names(d)))
  stopifnot(setequal(unique(num(d$AGI_STUB)), 0:10)); d[, AGI_STUB := as.integer(num(AGI_STUB))]
  it <- grep(ITEM, names(d), value = TRUE)
  x <- melt(d[AGI_STUB > 0 & !STATE %in% c("US", "OA"), c("STATE", "AGI_STUB", it), with = FALSE][, (it) := lapply(.SD, num), .SDcols = it], id.vars = c("STATE", "AGI_STUB"),
            variable.name = "item", value.name = "ht", variable.factor = FALSE)
  x[, stub := MAP[AGI_STUB]][!is.na(stub), .(ht = sum(ht, na.rm = TRUE)), by = .(item, stub)][, year := y] }))
D <- merge(Z[year %in% YH], H, by = c("year", "item", "stub"))
D[, zipsum := zip + other]
TOT <- D[, .(row = sum(row), zip = sum(zip), other = sum(other), zipsum = sum(zipsum), ht = sum(ht)), by = .(year, item)]
TOT[, `:=`(gap = 100 * (1 - zipsum / ht), other_sh = 100 * other / zipsum, inzip = 100 * zip / ht, rowdiff = 100 * (row / zipsum - 1))]
D <- merge(D, TOT[item == "N1", .(year, excl = gap)], by = "year")
D[, `:=`(gap = 100 * (1 - zipsum / ht), other_sh = 100 * other / zipsum, inzip = 100 * zip / ht, fold = 100 * (1 - zipsum / ht) - excl, rowdiff = 100 * (row / zipsum - 1))]
fwrite(D[order(item, stub, year), .(item, label = fifelse(item %in% names(LAB), LAB[item], item), agi_class = CL[stub], year, ht2 = ht, zip_file_state_rows = row,
                                    zips = zip, other_99999 = other, gap_vs_ht2_pct = gap, exclusion_gap_returns_pct = excl, other_share_pct = other_sh, in_real_zips_pct_of_ht2 = inzip)],
       file.path(OUT, "03_zip_vs_state_totals.csv"))

f2 <- function(x) sprintf("%.2f", x); rng <- function(x) sprintf("%.2f [%.2f, %.2f]", median(x), min(x), max(x))
sink(file.path(OUT, "03_zip_vs_state_totals.txt"), split = TRUE)
cat("SOI ZIP files (TY2011-2022) vs Historic Table 2 (TY2012-2022), national sums over 50 states and DC; classes ZIP 1-6, HT2 2-10 mapped, HT2 no-AGI class left out\n")
cat("ZIP aggregate = sum of all ZIP rows incl. 99999. Check: ZIP-file state rows vs that sum, national by item x class, 100 x (row / sum - 1): median and max |.| over items x classes\n")
print(D[, .(counts_med = round(median(abs(rowdiff[grepl('^N', item)]), na.rm = TRUE), 3), counts_max = round(max(abs(rowdiff[grepl('^N', item)]), na.rm = TRUE), 2),
          amounts_med = round(median(abs(rowdiff[grepl('^A', item) & abs(ht) > 0]), na.rm = TRUE), 3), amounts_p90 = round(quantile(abs(rowdiff[grepl('^A', item)]), 0.9, na.rm = TRUE), 2)), by = year])
cat("\nZIPs in the file (excl. 00000 / 99999) and ZIPs with 0 returns in every class\n"); print(K)
cat("\n(a) Share of ZIP x class cells with 0 returns (collapsed into another class of the ZIP), %, and smallest positive count\n")
print(dcast(C[, .(year, class = factor(CL[stub], CL), v = sprintf("%5.1f (min %g)", 100 * zero_cells / cells, min_pos))], year ~ class, value.var = "v"))
for (v in c("N1", "N2", "A00100")) {
  cat(sprintf("\n(a) %s: ZIP sums vs HT2 by class, gap = 100 x (1 - ZIP / HT2) (positive = short in the ZIP file); last column all classes\n", LAB[[v]]))
  print(dcast(rbind(D[item == v, .(year, class = CL[stub], g = f2(gap))], TOT[item == v, .(year, class = "all", g = f2(gap))])[, class := factor(class, c(CL, "all"))], year ~ class, value.var = "g")) }
cat("\n(a) folding / suppression part (class gap minus the all-class gap in returns, i.e. exclusions), median over 2012-2022 [min, max], %:\n")
print(dcast(D[item %in% c("N1", "N2", "A00100"), .(v = rng(fold)), by = .(item = LAB[item], class = factor(CL[stub], CL))], item ~ class, value.var = "v"))
for (v in c("N1", "A00100")) {
  cat(sprintf("\n(b) %s: share in 'other' (99999), %% of the ZIP sum, by class\n", LAB[[v]]))
  print(dcast(rbind(D[item == v, .(year, class = CL[stub], g = f2(other_sh))], TOT[item == v, .(year, class = "all", g = f2(other_sh))])[, class := factor(class, c(CL, "all"))], year ~ class, value.var = "g")) }
cat("\n(c) Items, all classes: gap ZIP file vs HT2 and share in 'other', median over years [min, max], %; and share of the HT2 total located in real ZIPs\n")
IT <- intersect(names(LAB), unique(TOT$item))
print(TOT[item %in% IT & ht > 0, .(years = paste(range(year), collapse = "-"), gap_vs_ht2 = rng(gap), in_other = rng(other_sh), in_real_zips = rng(inzip)), by = .(item, label = LAB[item])][order(-as.numeric(sub(" .*", "", gap_vs_ht2)))])
cat("\n(c) Items by class: gap ZIP file vs HT2, median over 2012-2022, % (net amounts near zero in a class, e.g. partnership income below $25k, give meaningless %)\n")
print(dcast(D[item %in% IT & ht > 0, .(g = f2(median(gap))), by = .(label = LAB[item], class = factor(CL[stub], CL))], label ~ class, value.var = "g"))
cat("\n(c) Cells with returns (N1 > 0) but a zero item count (item excluded or collapsed), % of cells, median over years\n")
print(dcast(NI[, .(v = f2(median(100 * zero_item / cells))), by = .(item, class = factor(CL[stub], CL))], item ~ class, value.var = "v"))
cat("\n(c) Per ZIP: sum over the six classes vs the ZIP-total file (zpallnoagi): ZIPs off by > 1% (and > 10), national gap 100 x (1 - classes / total), %\n")
print(dcast(NT[, .(year, item, v = sprintf("%d / %d, %.2f%%", zips_off1, zips, 100 * (1 - cls / tot)))], year ~ item, value.var = "v"))
sink()

g <- rbind(D[item %in% c("N1", "A00100"), .(year, panel = paste0("Gap vs Historic Table 2: ", LAB[item]), class = CL[stub], v = gap)],
           D[item == "N1", .(year, panel = "Returns in 'other' (99999)", class = CL[stub], v = other_sh)])
g[, `:=`(class = factor(class, CL), panel = factor(panel, unique(panel)))]
p <- ggplot(g, aes(year, v, colour = class)) + geom_hline(yintercept = 0, colour = "grey60") + geom_line(linewidth = 0.6) + geom_point(size = 1.2) +
  facet_wrap(~panel, nrow = 1, scales = "free_y") + scale_x_continuous(breaks = seq(2012, 2022, 2L)) +
  scale_colour_manual(values = c("#b2182b", "#ef8a62", "#fddbc7", "#d1e5f0", "#67a9cf", "#2166ac"), name = "AGI class") +
  labs(x = "Tax year", y = "%", title = "SOI ZIP files vs state totals by AGI class",
       subtitle = "Gap = 100 × (1 − sum over ZIPs / Historic Table 2) for the same AGI class (positive: missing in the ZIP file; HT2 classes mapped to the six ZIP classes, no-AGI class left out);\nright: share of the class's returns in the states' 'other' ZIP (99999: ZIPs with fewer than 100 returns). 50 states and DC.") +
  theme_ptax(9) + theme(plot.subtitle = element_text(size = 7), legend.position = "bottom")
ggsave(file.path(FIG, "03_zip_vs_state_totals.pdf"), p, width = 9.6, height = 4.2, bg = "white", device = qpdf)
ggsave(file.path(FIG, "03_zip_vs_state_totals.png"), p, width = 9.6, height = 4.2, dpi = 200, bg = "white")
