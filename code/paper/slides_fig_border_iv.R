# Slide figures for the near-vs-far border instrument of designs/border_rd (12_balance_coefplot.R, 13_near_border_event_study.R),
# 2026-11-09: on the low-tax side of a state-border pair, tracts within 10 mi of the line vs tracts 10-50 mi away, rural pairs
# (45% metro cutoff: 42 pairs, 5,742 tracts, 1,977 near), unit FE + pair x year FE, SE by county. Nothing is re-estimated; the
# two coefficient figures redraw the saved CSVs in output/designs/border_rd/. Three PDFs in text/slides/figures/:
#   chicago_map.pdf (5.8 x 2.4 in). Left: school-district median effective property tax rate (%; sales-weighted median of tract
#     medians, sales 2017-19, districts with >= 20 sales, TIGER cb 2019 unified + elementary polygons, as in border_iv/04), the
#     IL-IN state line heavy. Right: the instrument on the low-tax (Indiana) side of the IL-IN pair: tracts within 10 mi of the
#     line red, 10-50 mi grey (dist_mi of data/built/geo/low_side_balance_tracts.rds, the file border_rd/12-13 use; Indiana
#     tracts whose nearest state line is Michigan's belong to the IN-MI pair and stay white), Illinois unshaded. Window: the
#     Chicago zoom of border_iv/04 (-88.5, 41.1, -86.8, 42.5) trimmed to 42.4 N at the top and widened east to -86.45 so that
#     50 mi into Indiana fit (the state line is at -87.53).
#   iv_balance.pdf (3.6 x 2.5 in): c25_balance_coefplot_c45.csv, rural 45% sample, near (< 10 mi) vs 10-50 mi, b and 95% CI in SD
#     units: the first stage (effective tax rate) in red on top, the 16 controls in grey; outcomes rows dropped.
#   iv_district_es.pdf (5.8 x 2.0 in): c26_near_border_event_study.csv, z = near, district unit: log current spending per pupil
#     (red) and log property tax per pupil (blue), F-33 FY2012-2023, b and 95% CI by year relative to 2017.
# Outputs (also iv_es_av/iv_es_ptpp/iv_es_move.pdf, backup event studies): text/slides/figures/{chicago_map,iv_balance,iv_district_es}.pdf, iv_balance.csv and iv_district_es.csv (the plotted rows).
suppressPackageStartupMessages({library(data.table); library(ggplot2); library(sf); library(tigris); library(duckdb); library(patchwork)})
options(tigris_use_cache = TRUE)
source("code/R/paths.R")
FIG <- file.path(ROOT, "text/slides/figures"); dir.create(FIG, recursive = TRUE, showWarnings = FALSE)
RDO <- file.path(OUTPUT, "designs/border_rd")
RED <- "#B2182B"; BLUE <- "#2166AC"; GREY <- "#8C8C8C"
transp <- theme(plot.background = element_rect(fill = "transparent", colour = NA), panel.background = element_rect(fill = "transparent", colour = NA))

# ---- 1. Chicago map ------------------------------------------------------------------------------------------------------------
# One panel, 5.8 x 2.4 in: school districts around Chicago shaded by own median effective rate minus the cheapest adjacent
# district's (gap_min, pp; border_iv/04's school_district_gaps.csv, sales 2017-19), IL-IN state line heavy. No data/ needed.
BB <- c(-90.9, 41.2, -86.1, 42.65)                                                 # Chicago and the IL-IN line; ~2.2:1
bbox_m <- st_bbox(st_transform(st_as_sfc(st_bbox(c(xmin = BB[1], ymin = BB[2], xmax = BB[3], ymax = BB[4]), crs = 4326)), 5070))
win <- st_as_sfc(bbox_m); cat("map window (lon/lat):", BB, "| aspect (w/h):", round(diff(bbox_m[c(1, 3)]) / diff(bbox_m[c(2, 4)]), 2), "\n")
gaps <- fread(file.path(OUTPUT, "designs/border_iv/school_district_gaps.csv"), colClasses = list(character = "GEOID"))
sd <- rbind(school_districts(cb = TRUE, year = 2019, type = "unified", progress_bar = FALSE)[, c("GEOID", "STATEFP")],
            school_districts(cb = TRUE, year = 2019, type = "elementary", progress_bar = FALSE)[, c("GEOID", "STATEFP")])
sd <- st_make_valid(st_transform(sd[sd$STATEFP %in% c("17", "18", "26", "55"), ], 5070)); sd <- sd[!duplicated(sd$GEOID), ]
sd <- merge(sd, gaps[, .(GEOID, gap_min)], by = "GEOID", all.x = TRUE)
sd <- sd[lengths(st_intersects(sd, win)) > 0, ]
states <- st_transform(states(cb = TRUE, year = 2020, progress_bar = FALSE), 5070)
il <- states[states$STUSPS == "IL", ]; ind <- states[states$STUSPS == "IN", ]
line <- st_intersection(st_boundary(il), st_boundary(ind))                           # the IL-IN state line
chi <- st_transform(places(state = "IL", cb = TRUE, year = 2019, progress_bar = FALSE), 5070); chi <- chi[chi$NAME == "Chicago", ]
cat("districts in window:", nrow(sd), "| with a gap:", sum(!is.na(sd$gap_min)), "| gap > 0.5 pp:", sum(sd$gap_min > .5, na.rm = TRUE), "\n")
px <- function(f) bbox_m[1] + f * diff(bbox_m[c(1, 3)]); py <- function(f) bbox_m[4] - f * diff(bbox_m[c(2, 4)])   # fractions of the window
sd$val <- pmin(pmax(sd$gap_min, 0), 2)
m1 <- ggplot() + geom_sf(data = sd, aes(fill = val), colour = "white", linewidth = .08) +
  geom_sf(data = states, fill = NA, colour = "grey40", linewidth = .25) +
  geom_sf(data = chi, fill = NA, colour = "grey45", linetype = "22", linewidth = .35) +                  # Chicago city limits
  scale_fill_gradient(low = "#F7F7F7", high = RED, limits = c(0, 2), breaks = c(0, 1, 2), labels = c("0", "1", "2+"),
                      na.value = "grey90", name = expression(max(tau[i] - tau[neighbor]))) +
  annotate("text", x = px(.24), y = py(.45), label = "IL", hjust = 0, vjust = 1, size = 11 / .pt) +
  annotate("text", x = px(.05), y = py(.01), label = "WI", hjust = 0, vjust = 1, size = 11 / .pt) +
  annotate("text", x = px(.90), y = py(.92), label = "IN", hjust = 0, vjust = 0, size = 11 / .pt) +
  coord_sf(crs = 5070, xlim = bbox_m[c(1, 3)], ylim = bbox_m[c(2, 4)], datum = NA, expand = FALSE) +
  theme_void(base_size = 11) + transp +
  theme(plot.margin = margin(0, 0, 0, 0), legend.position = c(.79, .74), legend.title = element_text(size = 9), legend.text = element_text(size = 9),
        legend.key.height = unit(.18, "in"), legend.key.width = unit(.12, "in"))
ggsave(file.path(FIG, "chicago_map.pdf"), m1, width = 5.8, height = 2.4, units = "in", bg = "transparent")

# ---- 2. balance of the continuous-distance instrument (border_rd/23, c36) ----------------------------------------------------------
# Instrument: distance to the state line, per 10 mi closer, low-tax side within 50 mi, tracts below 1,000 per sq mi (2026-11-10; was rural 45%);
# each standardised covariate on the instrument with pair FE, SE by county (raw spec, no density control). First stage = effective
# rate; the 15 controls include log density. Coefficients in SD units of the covariate.
# 2026-11-10: no fixed effects, to match the slide equation x_i = beta Z_i + e_i (border_rd/37, c49; county-clustered SE)
bal <- fread(file.path(OUTPUT, "designs/border_rd/c49_balance_without_pair_fe.csv"))
bal <- bal[sample == "density < 1,000/sq mi" & instrument == "per 10 mi closer" & fe == "(b) no FE" & cluster == "cty"]
LBL <- c(linc = "log median HH income", sh_agi100 = "share AGI >= $100k", sh_item = "itemiser share",
         age = "median age", hhsize = "household size", sh_u18 = "share under 18", sh_hh_kids = "share of HHs with children",
         sh_own = "owner share", sh_ba = "share BA+", sh_white = "share white", yrbuilt = "median year built",
         ldens = "log population density", ach = "district test scores", ses = "district SES")
bal <- bal[var %in% names(LBL)][, `:=`(lab = factor(LBL[var], rev(LBL)), fs = var == "med", lo = b - 1.96 * se, hi = b + 1.96 * se)]
cat("\nbalance, per 10 mi closer, density < 1,000/sq mi:", bal[, .N], "rows; n =", bal$n[1], "pairs =", bal$pairs[1], "\n")
print(bal[order(-as.integer(lab)), .(var, lab, sprintf("%+.3f [%+.3f, %+.3f]", b, lo, hi))], row.names = FALSE)
g2 <- ggplot(bal, aes(b, lab)) + geom_vline(xintercept = 0, colour = "grey55", linewidth = .4) +
  geom_errorbar(aes(xmin = lo, xmax = hi, colour = fs), width = 0, linewidth = .45, orientation = "y") + geom_point(aes(colour = fs), size = 1.5) +
  scale_colour_manual(values = c(`TRUE` = RED, `FALSE` = GREY), guide = "none") +
  labs(x = "Distance to border (10km)", y = NULL) + theme_ptax(base_size = 9) +
  theme(legend.position = "none", axis.text.y = element_text(colour = ifelse(bal[order(as.integer(lab))]$fs, RED, "grey30")),   # level order = bottom to top
        panel.grid.major.y = element_blank(), plot.margin = margin(4, 6, 2, 2)) + transp
ggsave(file.path(FIG, "iv_balance.pdf"), g2, width = 3.6, height = 2.5, units = "in", bg = "transparent")
fwrite(bal[, .(var, label = as.character(lab), b, se, lo, hi, n, pairs)], file.path(FIG, "iv_balance.csv"))

# ---- 3. district event studies with the continuous instrument (border_rd/13, c26, z = d10) ---------------------------------------
# distance / 10 mi x year, unit FE + pair x year FE, 2017 = 0, SE by county; sign flipped to "per 10 mi closer to the line".
# 2026-11-10: 2SLS estimates (border_rd/44, c54): beta_t per pp of the cross-border rate gap G_i, G x year instrumented by
# distance / 10 mi x year, unit + pair x year FE, SE by county. Replaces the reduced form of c26.
es <- fread(file.path(OUTPUT, "designs/border_rd/c54_near_border_2sls_xabs.csv"))
es <- es[unit == "district" & outcome == "log current spending per pupil (F-33 district)"]
es[, `:=`(series = fifelse(grepl("spending", outcome), "spend", "ptax"))]
es[, `:=`(lo = b - 1.96 * se, hi = b + 1.96 * se, x = y)]
ESC <- c(spend = RED, ptax = BLUE); ESL <- c(spend = "spending per pupil", ptax = "property tax per pupil")
su <- es[, .(pre = mean(b[y %in% 2013:2016]), post = mean(b[y >= 2018]), se_post = sqrt(mean(se[y >= 2018]^2)), n = n[1]), by = series][, diff := post - pre]
cat("\ndistrict event studies, per 10 mi closer (log points):\n"); print(es[order(series, y), .(series, y, b = sprintf("%+.4f (%.4f)", b, se))], row.names = FALSE)
cat("post (2018+) minus pre (2013-16), RMS post SE:\n"); print(su, row.names = FALSE)
YL <- c(-1, 1) * ceiling(es[, max(abs(c(lo, hi)))] * 100) / 100
g3 <- ggplot(es, aes(x, b, colour = series)) + geom_hline(yintercept = 0, colour = "grey55", linewidth = .4) +
  geom_vline(xintercept = 2017.5, linetype = "dashed", colour = "grey55", linewidth = .4) +
  geom_errorbar(data = es[y != 2017], aes(ymin = lo, ymax = hi), width = 0, linewidth = .45) + geom_point(size = 1.6) +
  scale_colour_manual(values = ESC, guide = "none") + scale_x_continuous(breaks = 2012:2023) + scale_y_continuous(limits = YL) +
  labs(x = NULL, y = "log spending") + theme_ptax(base_size = 11) + theme(legend.position = "none", plot.margin = margin(4, 6, 2, 2)) + transp +
    theme(axis.line = element_line(colour = "grey30", linewidth = .3), axis.ticks = element_line(colour = "grey30", linewidth = .3), panel.grid.major.x = element_blank(), panel.grid.minor = element_blank())
ggsave(file.path(FIG, "iv_district_es.pdf"), g3, width = 5.8, height = 2.0, units = "in", bg = "transparent")
fwrite(es[order(series, y), .(series, outcome, year = y, b, se, n)], file.path(FIG, "iv_district_es.csv"))

# ---- 4. backup event studies for the other outcomes that move (c26, z = d10, per 10 mi closer) ------------------------------------
bk <- fread(file.path(OUTPUT, "designs/border_rd/c54_near_border_2sls_xabs.csv"))
BK <- list(iv_es_av   = list(o = "log assessed value per parcel (CoreLogic)", y = "log points, vs 2017"),
           iv_es_ptpp = list(o = "log property tax per pupil (F-33 district)", y = "log points, vs 2017"),
           iv_es_move = list(o = "move-out rate, %/yr (Data Axle)",          y = "pp of households"))
for (nm in names(BK)) {
  e <- bk[outcome == BK[[nm]]$o][, `:=`(lo = b - 1.96 * se, hi = b + 1.96 * se)]
  yl <- c(-1, 1) * max(abs(c(e$lo, e$hi)))
  g <- ggplot(e, aes(y, b)) + geom_hline(yintercept = 0, colour = "grey55", linewidth = .4) +
    geom_vline(xintercept = 2017.5, linetype = "dashed", colour = "grey55", linewidth = .4) +
    geom_errorbar(data = e[y != 2017], aes(ymin = lo, ymax = hi), width = 0, linewidth = .45, colour = fifelse(e[y != 2017]$y > 2017, RED, GREY)) +
    geom_point(size = 1.6, colour = fifelse(e$y > 2017, RED, GREY)) +
    scale_x_continuous(breaks = seq(min(e$y), max(e$y))) + scale_y_continuous(limits = yl) +
    labs(x = NULL, y = BK[[nm]]$y) + theme_ptax(base_size = 11) + theme(legend.position = "none", plot.margin = margin(4, 6, 2, 2)) + transp +
    theme(axis.line = element_line(colour = "grey30", linewidth = .3), axis.ticks = element_line(colour = "grey30", linewidth = .3), panel.grid.major.x = element_blank(), panel.grid.minor = element_blank())
  ggsave(file.path(FIG, paste0(nm, ".pdf")), g, width = 5.8, height = 2.0, units = "in", bg = "transparent")
  cat(sprintf("%s: n = %d, pre (2013-16) %+.4f, post %+.4f, diff %+.4f (RMS post se %.4f)\n", nm, e$n[1], e[y %in% 2013:2016, mean(b)], e[y >= 2018, mean(b)],
              e[y >= 2018, mean(b)] - e[y %in% 2013:2016, mean(b)], e[y >= 2018, sqrt(mean(se^2))]))
}

# ---- 5. pooled post-2017 2SLS for the school-district outcomes (border_rd/47, c58) -----------------------------------------------
# beta per pp of cross-border gap, G x Post instrumented by distance x Post, unit + pair x year FE, SE by county. Outcomes whose
# pre-2017 event-study coefficients fail the joint zero test at 5% are drawn in orange.
po <- fread(file.path(OUTPUT, "designs/border_rd/c58_near_border_2sls_pooled.csv"))
po[, `:=`(lab = factor(outcome, rev(outcome)), lo = 100 * (b - 1.96 * se), hi = 100 * (b + 1.96 * se), est = 100 * b,
          col = fifelse(pre_fail, "fail", "pass"))]
g5 <- ggplot(po, aes(est, lab, colour = col)) + geom_vline(xintercept = 0, colour = "grey55", linewidth = .4) +
  geom_errorbar(aes(xmin = lo, xmax = hi), width = 0, linewidth = .5, orientation = "y") + geom_point(size = 1.8) +
  scale_colour_manual(values = c(pass = "#8C8C8C", fail = "#E66101"), guide = "none") +
  labs(x = "% per pp of cross-border gap, after 2017", y = NULL) + theme_ptax(base_size = 11) +
  theme(legend.position = "none", panel.grid.major.y = element_blank(), panel.grid.minor = element_blank(), plot.margin = margin(4, 6, 2, 2),
        axis.line.x = element_line(colour = "grey30", linewidth = .3), axis.ticks.x = element_line(colour = "grey30", linewidth = .3)) + transp
ggsave(file.path(FIG, "iv_pooled_districts.pdf"), g5, width = 5.8, height = 2.2, units = "in", bg = "transparent")
