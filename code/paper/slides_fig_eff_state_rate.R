# Slide figure: national average state income tax rate on AGI, TY2012-2022, statutory vs after the federal deduction (2026-11-09).
# Extends designs/acs_itemizer/12 (2017-18 only) to every year. For state s, SOI AGI bin b (<$1, 1-10k, 10-25k, 25-50k, 50-75k,
# 75-100k, 100-200k, 200-500k, 500k-1m, 1m+) and tax year y:
#   ATR_sby    = state income tax paid / AGI: TAXSIM state tax of the ACS heads of state s, survey year y, nominal AGI in bin b
#                (build acs_itemizer/02, heads.parquet, hhwt-weighted sums); cells with < 30 heads use the state x bin cell
#                pooled over survey years y-1..y+1, and if still < 30 the state's all-years 200k+ pool (top bins of small states);
#   offset_sby = federal value of the state income tax deducted in the bin / bin AGI = MTR_by x A18425_sby / A00100_sby, SOI
#                Historic Table 2 state x AGI-stub files; from TY2018 A18425 is scaled by A18460 / total SALT claimed
#                (A18425 + A18450 + A18500 + A18800), i.e. the $10k cap allocated pro rata; MTR_by from the year's brackets
#                (2012: 10/10/15/15/15/25/25/33/35/35; 2013-17: ... 39.6; 2018+: 10/10/12/12/12/22/24/32/35/37), as in 12;
#   statutory_y = sum_sb AGI_sby ATR_sby / sum AGI;  effective_y = sum_sb AGI_sby (ATR_sby - offset_sby) / sum AGI,
#                50 states (no DC), bins 2-10 (bin 1 has negative AGI), AGI from SOI. 2022 has no ACS heads -> rates NA.
# Also the national totals (SOI "US" row, all returns) of real estate taxes deducted (A18500) and state and local income taxes
# deducted (A18425), $bn.
# Inputs: data/SOI/state_returns/{12..22}in5{4,5}cm*.{csv,xlsx}; data/built/acs_itemizer/heads.parquet (02).
# Outputs: text/slides/figures/eff_state_rate.csv, eff_state_rate_1.pdf (statutory only), eff_state_rate.pdf (3.2 x 2.3 in, right column).
suppressPackageStartupMessages({library(data.table); library(ggplot2); library(readxl)})
source("code/R/paths.R")
FIG <- file.path(ROOT, "text/slides/figures"); dir.create(FIG, recursive = TRUE, showWarnings = FALSE)
SOI_FILES <- c(`2012` = "12in54cmcsv.csv", `2013` = "13in54cmcsv.xlsx", `2014` = "14in54cmcsv.csv", `2015` = "15in54cmcsv.csv",
               `2016` = "16in54cmcsv.csv", `2017` = "17in54cmcsv.csv", `2018` = "18in55cmagi.csv", `2019` = "19in55cmcsv.csv",
               `2020` = "20in55cmcsv.csv", `2021` = "21in55cmcsv.csv", `2022` = "22in55cmcsv.csv")
YEARS <- as.integer(names(SOI_FILES))
mtr_of <- function(y) if (y <= 2012) c(.10, .10, .15, .15, .15, .25, .25, .33, .35, .35) else
  if (y <= 2017) c(.10, .10, .15, .15, .15, .25, .25, .33, .35, .396) else c(.10, .10, .12, .12, .12, .22, .24, .32, .35, .37)
fips_ab <- unique(as.data.table(tigris::fips_codes)[, .(fips = as.integer(state_code), st = state)])[fips <= 56 & fips != 11]

# ---- 1. SOI deductions and AGI by state x bin, every year ------------------------------------------------------------------------
rd <- function(y) { f <- file.path(DATA, "SOI/state_returns", SOI_FILES[as.character(y)])
  x <- if (grepl("xlsx$", f)) as.data.table(read_excel(f, sheet = 1, col_types = "text")) else fread(f, colClasses = "character")
  setnames(x, toupper(names(x))); num <- \(v) as.numeric(gsub(",", "", v))
  keep <- intersect(c("A00100", "N1", "A18425", "A18450", "A18500", "A18800", "A18460"), names(x))
  x <- x[, c(list(st = STATE, b = as.integer(AGI_STUB)), lapply(.SD, num)), .SDcols = keep]
  for (v in c("A18800", "A18460")) if (!v %in% names(x)) x[, (v) := NA_real_]
  x[, `:=`(year = y, claimed = A18425 + fcoalesce(A18450, 0) + fcoalesce(A18500, 0) + fcoalesce(A18800, 0))]
  x[, sit_ded := if (y >= 2018) A18425 * pmin(1, fcoalesce(A18460, 0) / pmax(claimed, 1)) else A18425]
  x[, mtr := mtr_of(y)[pmax(b, 1L)]] }
soi_all <- rbindlist(lapply(YEARS, rd), fill = TRUE)
tot <- soi_all[st == "US" & b == 0, .(year, A18500_bn = A18500 / 1e6, A18425_bn = A18425 / 1e6)]        # SOI amounts in $ thousands
stopifnot(nrow(tot) == length(YEARS))
soi <- merge(soi_all[b >= 1 & st %in% fips_ab$st], fips_ab, by = "st")
stopifnot(soi[, .N, by = year][, all(N == 500)])
soi[, offset := 100 * mtr * sit_ded / A00100]                                                            # % of bin AGI

# ---- 2. schedule-based ATR by state x bin x year: TAXSIM state tax of the ACS heads (aggregated in DuckDB) -------------------------
cells <- dq(sprintf("SELECT CAST(year AS INTEGER) AS year, statefip AS fips, b, sum(hhwt * sit) AS wsit, sum(hhwt * agi) AS wagi, count(*) AS n
  FROM (SELECT year, statefip, hhwt, agi, sit, CASE WHEN agi < 10e3 THEN 2 WHEN agi < 25e3 THEN 3 WHEN agi < 50e3 THEN 4 WHEN agi < 75e3 THEN 5
    WHEN agi < 100e3 THEN 6 WHEN agi < 200e3 THEN 7 WHEN agi < 500e3 THEN 8 WHEN agi < 1e6 THEN 9 ELSE 10 END AS b
    FROM read_parquet('%s') WHERE statefip <= 56 AND statefip <> 11 AND agi > 0) GROUP BY 1, 2, 3", file.path(DATA, "built/acs_itemizer/heads.parquet")))
cells[, atr := 100 * wsit / wagi]
win <- rbindlist(lapply(unique(cells$year), \(y) cells[abs(year - y) <= 1, .(year = y, atr_w = 100 * sum(wsit) / sum(wagi), n_w = sum(n)), by = .(fips, b)]))
top <- cells[b >= 8, .(atr_top = 100 * sum(wsit) / sum(wagi)), by = fips]
bins <- merge(merge(merge(soi, cells[, .(fips, b, year, atr, n)], by = c("fips", "b", "year"), all.x = TRUE), win, by = c("fips", "b", "year"), all.x = TRUE), top, by = "fips", all.x = TRUE)
bins[, atr_used := fifelse(!is.na(n) & n >= 30, atr, fifelse(!is.na(n_w) & n_w >= 30, atr_w, atr_top))]
bins[year > max(cells$year), atr_used := NA_real_]                                                      # no ACS heads for 2022
nat <- bins[b >= 2, .(statutory_rate = weighted.mean(atr_used, A00100), effective_rate = weighted.mean(atr_used - offset, A00100),
                      fed_value_rate = weighted.mean(offset, A00100), sit_deducted_rate = weighted.mean(100 * sit_ded / A00100, A00100),
                      thin_cells = sum(is.na(n) | n < 30), agi_tn = sum(A00100) / 1e9), by = year][order(year)]
out <- merge(nat, tot, by = "year")
fwrite(out[, lapply(.SD, \(v) if (is.numeric(v)) round(v, 4) else v)], file.path(FIG, "eff_state_rate.csv"))
print(out[, .(year, statutory_rate = round(statutory_rate, 2), effective_rate = round(effective_rate, 2), fed_value_rate = round(fed_value_rate, 2),
              thin_cells, A18500_bn = round(A18500_bn, 1), A18425_bn = round(A18425_bn, 1))])

# ---- 3. figure ---------------------------------------------------------------------------------------------------------------------
# Two files with identical axes for a two-step reveal on the slide: _1 = statutory only, full = statutory + after deduction.
# 3.2 x 2.3 in = the 0.56 right column of the slide; transparent background so it sits on the metropolis canvas.
COLS <- c(statutory_rate = "#8C8C8C", effective_rate = "#B2182B")
L <- melt(out[!is.na(statutory_rate), .(year, statutory_rate, effective_rate)], id.vars = "year")
last <- L[year == max(year)]
ymax <- max(L$value) * 1.08
draw <- function(vars, file) {
  d <- L[variable %in% vars]
  g <- ggplot(d, aes(year, value, colour = variable)) +
    geom_vline(xintercept = 2018, linetype = "dashed", colour = "grey55", linewidth = .4) +
    geom_line(linewidth = .7) + geom_point(size = 1) +
    annotate("text", x = last$year[1] + .35, y = last[variable == "statutory_rate", value], label = "statutory", hjust = 0, vjust = 0,
             size = 11 / .pt, colour = COLS[["statutory_rate"]], lineheight = .85) +
    scale_colour_manual(values = COLS, guide = "none") +
    scale_x_continuous(breaks = seq(2012, 2020, 4), expand = expansion(add = c(.3, 1.2))) +
    scale_y_continuous(labels = \(x) paste0(x, "%"), limits = c(0, ymax), expand = expansion(mult = 0)) +   # axis from zero, fixed across steps
    coord_cartesian(clip = "off") +                                                                          # labels run into the right margin
    labs(x = NULL, y = "% of AGI") + theme_ptax(base_size = 11) +
    theme(legend.position = "none", plot.margin = margin(4, 60, 2, 2),
          plot.background = element_rect(fill = "transparent", colour = NA), panel.background = element_rect(fill = "transparent", colour = NA))
  if ("effective_rate" %in% vars)
    g <- g + annotate("text", x = last$year[1] + .35, y = last[variable == "effective_rate", value], label = "after\nfederal\ndeduction",
                      hjust = 0, vjust = 1, size = 11 / .pt, colour = COLS[["effective_rate"]], lineheight = .85)
  ggsave(file.path(FIG, file), g, width = 3.2, height = 2.3, units = "in", bg = "transparent")
}
draw("statutory_rate", "eff_state_rate_1.pdf")
draw(c("statutory_rate", "effective_rate"), "eff_state_rate.pdf")
