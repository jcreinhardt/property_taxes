# Grouped difference in discontinuities (triple difference) across border pairs. Pairs are grouped by their initial
# effective-rate gap (high-rate minus low-rate side mean of tract 2016-17 effective rates within 15 mi; 2017-19 tract
# medians of tb_build as a check on the grouping) into below / above the median (main), terciles (check), and a continuous
# version (the pair-year side gap in levels, relative to 2017, regressed on the gap in pp across pairs by year); and by the
# pair's SALT-exposure gap (|county d_salt_own of the high-rate side minus the low-rate side|, build/exposure/05, as the
# 2026-10-28 exposure-side entry). Within each group and year: the RD at the line of the outcome's level (local linear,
# triangular kernel, pair-demeaned within the window, SE by county) and of the within-unit change vs 2017, as 39 but
# estimated by kernel-weighted least squares (fixest; identical point estimate to rdrobust with fixed h, conventional
# clustered SE) because of the number of fits. Bandwidths: one data-driven h per outcome (rdrobust MSE-optimal, mserd, on
# the pooled main sample within 60 mi for the outcome's 2017 level, pair-demeaned; the 2013 -> 2017 change as a check),
# capped to [3, 60] mi and flagged, held fixed across years, groups and samples ("outcome-specific"); h = 15 (and 30) kept
# as comparison columns. Each pair's tracts weighted 1 / n_pair (equal pair weights, main) or 1 (tract-weighted). Estimate
# of interest: the contrast above minus below (top minus bottom tercile) of the relative series, SE as independent.
# Summary per series as 39: weighted pre slope of the level series 2013-17, post means 2018-19 and 2020-24, flag flat pre /
# moves post. Balance in changes (the triple-difference balance test): the discontinuity in the pre-2017 change (2013 ->
# 2017; ACS release 2013 -> 2018, non-overlapping) within each group at the outcome-specific h, its contrast with SE / p
# and Holm across outcomes, and the pooled continuous version of 38 (change on D = signed pair gap, distance x side, side
# dummy, pair FE, SE by pair). Outcomes: the 40 of 39 (yr_panels.R) + 46 F-33 items per pupil + 9 SOI ZIP-year items
# (returns, itemiser share, SALT and property-tax deduction per itemiser, share AGI >= $100k, individuals and dependents
# per return, joint and elderly shares; tract -> modal situs ZIP of build/exposure/02). ZIP-level migration and ACS rent /
# poverty do not exist in data/built. REUSE=1 keeps the saved fits and adds only group-runs not yet in the CSV. Outputs c52_*.
source("code/designs/border_rd/tb_build.R"); source("code/designs/border_rd/yr_panels.R")
MX60 <- 60; HCAP <- c(3, 60)
# ---- extra panels: F-33 items per pupil (nb_panels::nb_extra_panels list + the rest of district_finance), SOI ZIP
fv <- c(totrev = "total revenue", fedrev = "federal revenue", title1 = "Title I (C14)", idea = "IDEA special ed (C15)", nutrition = "child nutrition (C25)",
        st_formula = "state formula aid (C01)", st_sped = "state special ed (C05)", st_transp = "state transportation (C06)", st_comp = "state compensatory (C07)",
        loc_parent = "parent govt contributions (T02)", loc_othertax = "other local taxes (T99)", loc_salestax = "local sales tax (T06)", loc_inctax = "local income tax (T09)", loc_othersys = "from other school systems (D11)", loc_cities = "from cities/counties (D23)",
        tuition = "tuition from pupils (A07)", lunch = "school lunch charges (A09)", activity = "district activity receipts (A13)", fees = "student fees (A15)", private_contrib = "private contributions (U50)",
        totexp = "total expenditure", inst = "instruction", ssvc = "support services", pupil_support = "pupil support (E17)", staff_support = "instr. staff support (E07)",
        gen_admin = "general administration (E08)", sch_admin = "school administration (E09)", om = "operations & maintenance (V40)", transp = "pupil transportation (V45)", other_support = "other support services",
        food = "food services (E11)", nonelsec = "non-elementary/secondary", capout = "capital outlay", construction = "construction (F12)", land = "land & existing structures", equip = "equipment (K09+K10)",
        pay_private = "payments to private schools (V91)", pay_charter = "payments to charter schools (V92)", pay_state = "payments to state (L12)", pay_local = "payments to other local govts (M12)", pay_othersys = "payments to other school systems (Q11)",
        interest = "interest on debt (I86)", salaries = "salaries & wages (Z32)", benefits = "employee benefits (Z33)", inst_salaries = "instruction salaries (V11)", inst_benefits = "instruction benefits (V13)",
        debt_issued = "long-term debt issued (_21F)", debt_retired = "long-term debt retired (_31F)", debt_end = "long-term debt outstanding (_41F)", stdebt_end = "short-term debt outstanding", cash = "cash & securities")
fr <- readRDS(file.path(DATA, "built/census_finances/district_finance.rds"))[enr > 0]; fv <- fv[names(fv) %in% names(fr)]
f33x <- fr[, c("leaid", "y", names(fv)), with = FALSE]; for (k in names(fv)) set(f33x, NULL, k, lg(f33x[[k]] / fr$enr))
tz <- fread(file.path(DATA, "built/exposure/salt_exposure_tract_zip2016.csv"), colClasses = c(tract = "character", zip = "character"))[order(-n)][!duplicated(tract), .(tract, zip)]
con <- db_open("database.db")
rz <- as.data.table(dbGetQuery(con, "SELECT year y, lpad(zipcode::VARCHAR, 5, '0') zip, returns, returns_w_items, taxes_paid_amount, property_taxes_amount FROM returns_zipcode"))
ra <- as.data.table(dbGetQuery(con, "SELECT year y, lpad(zipcode::VARCHAR, 5, '0') zip, sum(CASE WHEN agi_stub >= 5 THEN returns ELSE 0 END) r100, sum(returns) r FROM returns_zipcode_agi GROUP BY 1, 2"))
dbDisconnect(con, shutdown = TRUE)
zc <- fread(file.path(DATA, "built/soi/zip_composition.csv"), colClasses = c(zip = "character"))[, .(zip, y, ind_per_ret, dep_per_ret, sh_joint, sh_elderly)]
soi <- merge(merge(rz, ra, by = c("zip", "y"), all.x = TRUE), zc, by = c("zip", "y"), all.x = TRUE)[returns >= 100]
soi <- soi[, .(zip, y, lret = log(returns), sh_item = returns_w_items / returns, salt_item = taxes_paid_amount / returns_w_items, ptax_item = property_taxes_amount / returns_w_items, sh_agi100 = r100 / r, ind_per_ret, dep_per_ret, sh_joint, sh_elderly)]
for (k in c("salt_item", "ptax_item", "sh_agi100")) set(soi, which(!is.finite(soi[[k]])), k, NA)
soi <- merge(tz, soi, by = "zip", allow.cartesian = TRUE)[, zip := NULL]
SRCS$f33 <- list(tab = f33x, key = "leaid", vars = setNames(paste("F-33:", fv), names(fv)))
SRCS$soi <- list(tab = soi, key = "tract", vars = c(lret = "log returns (SOI ZIP)", sh_item = "itemiser share (SOI ZIP)", salt_item = "SALT deduction per itemiser, $k (SOI ZIP)", ptax_item = "property-tax deduction per itemiser, $k (SOI ZIP)",
                 sh_agi100 = "share of returns AGI >= $100k (SOI ZIP)", ind_per_ret = "individuals per return (SOI ZIP)", dep_per_ret = "dependents per return (SOI ZIP, to 2018)", sh_joint = "joint-filer share (SOI ZIP)", sh_elderly = "elderly-return share (SOI ZIP, 2015-18)"))
SLAB <- c(SLAB, f33 = "F-33 items, log per pupil", soi = "SOI ZIP-year (modal situs ZIP)")
THEME <- c(corelogic = "Tiebout: rates, bills, ratios, housing market", prices = "sorting: prices", acs = "sorting: households", district = "public finance", f33 = "public finance / public goods", seda = "schooling", rents = "sorting: rents", dataaxle = "sorting: moves", soi = "sorting: taxpayers")
LBL <- rbindlist(lapply(names(SRCS), \(sn) data.table(source = sn, outcome = names(SRCS[[sn]]$vars), label = unname(SRCS[[sn]]$vars))))
PRE1 <- c(acs = 2018L); pre_end <- function(sn) if (sn %in% names(PRE1)) PRE1[[sn]] else REF   # pre change: 2013 -> 2017 (ACS: release 2018, non-overlapping)
# ---- samples: main within 60 mi (for data-driven bandwidths), density-selected (within 50)
s60 <- merge(readRDS(file.path(DATA, "built/geo/iv_tract_side_ownstate.rds"))[, .(tract, pair, high, dist_mi = dist_own)], nb, by = "tract")[, sd_mi := ifelse(high == 1, dist_mi, -dist_mi)][abs(sd_mi) <= MX60]
samples60 <- list(`all borders` = s60, `density < 1,000 / sq mi` = ds)
# ---- pair groups (on the main sample within 15 mi)
e1617 <- tyr[y %in% 2016:2017, .(e1617 = mean(100 * eff50, na.rm = TRUE)), by = tract]
ex <- fread(file.path(DATA, "built/exposure/exposure_components_county.csv"))[, .(cty = sprintf("%05d", geo), d_salt_own)]
pt <- merge(merge(s[abs(sd_mi) <= 15], e1617, by = "tract", all.x = TRUE), ex, by = "cty", all.x = TRUE)
pg <- pt[, .(n_hi = sum(high == 1), n_lo = sum(high == 0), gap1617 = mean(e1617[high == 1], na.rm = TRUE) - mean(e1617[high == 0], na.rm = TRUE), gap1719 = mean(med[high == 1]) - mean(med[high == 0]),
             exp_hi = mean(d_salt_own[high == 1], na.rm = TRUE), exp_lo = mean(d_salt_own[high == 0], na.rm = TRUE)), by = pair][n_hi >= MINSIDE & n_lo >= MINSIDE & is.finite(gap1617)]
pg[, `:=`(exp_signed = exp_hi - exp_lo, exp_gap = abs(exp_hi - exp_lo), agree = exp_hi > exp_lo)]
pg[, `:=`(g_rate = fifelse(gap1617 > median(gap1617), "above-median rate gap", "below-median rate gap"), g_rate1719 = fifelse(gap1719 > median(gap1719), "above-median rate gap", "below-median rate gap"),
          g_ter = c("bottom tercile", "middle tercile", "top tercile")[cut(gap1617, quantile(gap1617, c(0, 1/3, 2/3, 1)), include.lowest = TRUE, labels = FALSE)],
          g_exp = fifelse(exp_gap > median(exp_gap, na.rm = TRUE), "above-median exposure gap", "below-median exposure gap"))]
fwrite(pg, file.path(OUT, "c52_pair_groups.csv"))
GR <- list(list(grouping = "rate gap median", gcol = "g_rate", sample = "all borders", bw = "h = 15", w = "equal"), list(grouping = "rate gap terciles", gcol = "g_ter", sample = "all borders", bw = "h = 15", w = "equal"),
           list(grouping = "exposure gap median", gcol = "g_exp", sample = "all borders", bw = "h = 15", w = "equal"), list(grouping = "rate gap median", gcol = "g_rate", sample = "all borders", bw = "h = 15", w = "tracts"),
           list(grouping = "rate gap median", gcol = "g_rate", sample = "all borders", bw = "h = 30", w = "equal"), list(grouping = "rate gap median", gcol = "g_rate", sample = "density < 1,000 / sq mi", bw = "h = 15", w = "equal"),
           list(grouping = "exposure gap median", gcol = "g_exp", sample = "density < 1,000 / sq mi", bw = "h = 15", w = "equal"),
           list(grouping = "rate gap median", gcol = "g_rate", sample = "all borders", bw = "outcome-specific", w = "equal"), list(grouping = "rate gap median", gcol = "g_rate", sample = "density < 1,000 / sq mi", bw = "outcome-specific", w = "equal"),
           list(grouping = "exposure gap median", gcol = "g_exp", sample = "all borders", bw = "outcome-specific", w = "equal"), list(grouping = "exposure gap median", gcol = "g_exp", sample = "density < 1,000 / sq mi", bw = "outcome-specific", w = "equal"))
HI <- c(`rate gap median` = "above-median rate gap", `rate gap terciles` = "top tercile", `exposure gap median` = "above-median exposure gap")
LO <- c(`rate gap median` = "below-median rate gap", `rate gap terciles` = "bottom tercile", `exposure gap median` = "below-median exposure gap")
# ---- fits: kernel-weighted local linear with pair demeaning (= rdrobust conventional estimate at fixed h)
rdk <- function(x, k, h, w) { x <- x[is.finite(get(k)) & abs(sd_mi) <= h]; if (nrow(x) < 100 || uniqueN(x$pair) < 3 || uniqueN(x$high) < 2) return(NULL)
  x[, yv := get(k) - mean(get(k)), by = pair]; x[, kw := pmax(1 - abs(sd_mi) / h, 1e-6) * (if (w == "equal") 1 / .N else 1), by = pair]
  m <- tryCatch(feols(yv ~ high + sd_mi + sd_mi:high, x, weights = ~kw, cluster = ~cty), error = \(e) NULL); if (is.null(m)) return(NULL); ct <- coeftable(m)
  list(est = ct["high", 1], se = ct["high", 2], p = ct["high", 4], n_eff = nrow(x), n_pairs = uniqueN(x$pair)) }
# ---- SD units and outcome-specific bandwidths (pooled main sample within 60 mi, 2017 level pair-demeaned; 2013 -> 2017 change as a check)
BWF <- file.path(OUT, "c52_bandwidths.csv")
if (Sys.getenv("REUSE") == "1" && file.exists(BWF)) { bw <- fread(BWF) } else { bw <- list()
  for (sn in names(SRCS)) { S <- SRCS[[sn]]; xs <- merge(s60[, .(tract, leaid, pair, sd_mi, cty)], S$tab, by = S$key, allow.cartesian = TRUE)
    for (k in names(S$vars)) { xs[, (paste0(k, "_d")) := get(k) - get(k)[y == REF][1], by = tract]
      sdy <- xs[abs(sd_mi) <= MX, .(sd = sd(get(k), na.rm = TRUE), n = sum(is.finite(get(k)))), by = y][is.finite(sd) & sd > 0]; by <- sdy[order(abs(y - REF), -n)][1]
      hsel <- function(v, yy) { x <- xs[y == yy & is.finite(get(v))]; if (nrow(x) < 500) return(NA_real_); yv <- x[[v]] - ave(x[[v]], x$pair)
        r <- tryCatch(rdrobust(yv, x$sd_mi, c = 0, bwselect = "mserd", cluster = x$cty, vce = "hc1"), error = \(e) NULL); if (is.null(r)) NA_real_ else r$bws[1, 1] }
      h_lev <- hsel(k, REF); h_chg <- hsel(paste0(k, "_d"), 2013L)
      bw[[length(bw) + 1]] <- data.table(source = sn, outcome = k, base_year = by$y, sd_base = by$sd, h_mse_level = h_lev, h_mse_change = h_chg) }
    cat(sprintf("bandwidths: %s\n", sn)) }
  bw <- rbindlist(bw); bw[, h_opt := pmin(pmax(fcoalesce(h_mse_level, 15), HCAP[1]), HCAP[2])][, capped := is.na(h_mse_level) | h_mse_level < HCAP[1] | h_mse_level > HCAP[2]]; fwrite(bw, BWF) }
sds <- bw[, .(source, outcome, base_year, sd_base)]; HOPT <- setNames(bw$h_opt, paste(bw$source, bw$outcome))
# ---- yearly fits by group (incremental under REUSE)
CSV <- file.path(OUT, "c52_grouped_diff_in_disc.csv.gz"); CSV0 <- sub("\\.gz$", "", CSV)   # gzipped: ~25k rows x 11 group-runs is 14 MB uncompressed
if (file.exists(CSV0) && !file.exists(CSV)) { fwrite(fread(CSV0), CSV, compress = "gzip"); file.remove(CSV0) }
res <- if (Sys.getenv("REUSE") == "1" && file.exists(CSV)) { r0 <- fread(CSV); if (!"bw" %in% names(r0)) r0[, bw := paste0("h = ", h)]; r0[!grepl("^contrast|^slope", group), .(source, outcome, grouping, group, year, h, bw, sample, weight, est, se, p, est_rel_2017, se_rel, p_rel, n_eff, n_pairs)] } else data.table()
done <- if (nrow(res)) unique(res[, .(grouping, sample, bw, weight)]) else data.table(grouping = character(), sample = character(), bw = character(), weight = character())
todo <- Filter(\(G) nrow(done[grouping == G$grouping & sample == G$sample & bw == G$bw & weight == G$w]) == 0, GR)
new <- list()
for (sn in names(SRCS)) { S <- SRCS[[sn]]
  for (nm in names(samples60)) { Gs <- Filter(\(G) G$sample == nm, todo); if (!length(Gs)) next
    x0 <- merge(samples60[[nm]][, .(tract, pair, high, sd_mi, cty, leaid)], pg[, .(pair, g_rate, g_ter, g_exp)], by = "pair")
    M <- merge(x0, S$tab, by = S$key, allow.cartesian = TRUE)
    for (k in names(S$vars)) M[, (paste0(k, "_d")) := get(k) - get(k)[y == REF][1], by = tract]
    for (G in Gs) for (g in sort(unique(M[[G$gcol]]))) { Mg <- M[get(G$gcol) == g]
      for (k in names(S$vars)) { hk <- if (G$bw == "outcome-specific") HOPT[paste(sn, k)] else as.numeric(sub("h = ", "", G$bw)); Xk <- Mg[abs(sd_mi) <= hk & is.finite(get(k)), c("tract", "pair", "high", "sd_mi", "cty", "y", k, paste0(k, "_d")), with = FALSE]
        for (yy in sort(unique(Xk$y))) { Xy <- Xk[y == yy]; a <- rdk(Xy, k, hk, G$w); if (is.null(a)) next
          b <- if (yy == REF) list(est = 0, se = 0, p = NA_real_, n_eff = a$n_eff, n_pairs = a$n_pairs) else rdk(Xy, paste0(k, "_d"), hk, G$w)
          if (is.null(b)) b <- list(est = NA_real_, se = NA_real_, p = NA_real_, n_eff = NA_integer_, n_pairs = NA_integer_)
          new[[length(new) + 1]] <- data.table(source = sn, outcome = k, grouping = G$grouping, group = g, year = yy, h = hk, bw = G$bw, sample = nm, weight = G$w, est = a$est, se = a$se, p = a$p,
                                               est_rel_2017 = b$est, se_rel = b$se, p_rel = b$p, n_eff = a$n_eff, n_pairs = a$n_pairs) } } } }
  cat(sprintf("%s: %d outcomes, %d new rows\n", sn, length(S$vars), length(new))) }
if (length(new)) { res <- rbind(res, rbindlist(new), fill = TRUE); fwrite(res, CSV, compress = "gzip") }   # saved before the contrasts so a later error loses nothing
res <- merge(res, sds, by = c("source", "outcome"))
# ---- continuous version: pair-year side gaps (levels, within 15 mi, main sample) relative to 2017 on the rate gap across pairs
cont <- list()
for (sn in names(SRCS)) { S <- SRCS[[sn]]; M <- merge(s[abs(sd_mi) <= 15, .(tract, pair, high, leaid)], S$tab, by = S$key, allow.cartesian = TRUE)
  gpt <- M[, c(.(n_hi = sum(high == 1), n_lo = sum(high == 0)), lapply(.SD, \(v) mean(v[high == 1], na.rm = TRUE) - mean(v[high == 0], na.rm = TRUE))), by = .(pair, y), .SDcols = names(S$vars)][n_hi >= MINSIDE & n_lo >= MINSIDE]
  gpt <- merge(gpt, pg[, .(pair, gap1617)], by = "pair")
  for (k in names(S$vars)) { gpt[, (paste0(k, "_d")) := get(k) - get(k)[y == REF][1], by = pair]
    for (yy in sort(unique(gpt$y))) { z <- gpt[y == yy & is.finite(get(k))]; if (nrow(z) < 10 || sd(z[[k]]) == 0) next
      m <- tryCatch(feols(as.formula(paste(k, "~ gap1617")), z, vcov = "hetero"), error = \(e) NULL); if (is.null(m)) next; zd <- z[is.finite(get(paste0(k, "_d")))]
      md <- if (yy == REF) NULL else if (nrow(zd) >= 10 && sd(zd[[paste0(k, "_d")]]) > 0) tryCatch(feols(as.formula(paste0(k, "_d ~ gap1617")), zd, vcov = "hetero"), error = \(e) NULL) else NULL
      cont[[length(cont) + 1]] <- data.table(source = sn, outcome = k, grouping = "continuous: per pp of rate gap", group = "slope", year = yy, h = 15, bw = "h = 15", sample = "all borders", weight = "equal",
        est = coef(m)[2], se = se(m)[2], p = pvalue(m)[2], est_rel_2017 = if (yy == REF) 0 else if (is.null(md)) NA_real_ else coef(md)[2], se_rel = if (yy == REF) 0 else if (is.null(md)) NA_real_ else se(md)[2],
        p_rel = if (is.null(md)) NA_real_ else pvalue(md)[2], n_eff = nrow(z), n_pairs = nrow(z)) } } }
cont <- merge(rbindlist(cont), sds, by = c("source", "outcome"))
# ---- contrasts: hi minus lo group, relative and level series
ctr <- list()
for (G in GR) { hi <- res[grouping == G$grouping & sample == G$sample & bw == G$bw & weight == G$w & group == HI[G$grouping]]; lo <- res[grouping == G$grouping & sample == G$sample & bw == G$bw & weight == G$w & group == LO[G$grouping]]
  m <- merge(hi, lo, by = c("source", "outcome", "grouping", "year", "h", "bw", "sample", "weight", "base_year", "sd_base"), suffixes = c("_hi", "_lo")); if (!nrow(m)) next
  ctr[[length(ctr) + 1]] <- m[, .(source, outcome, grouping, group = paste0("contrast: ", HI[G$grouping], " minus ", LO[G$grouping]), year, h, bw, sample, weight, est = est_hi - est_lo, se = sqrt(se_hi^2 + se_lo^2), p = NA_real_,
    est_rel_2017 = est_rel_2017_hi - est_rel_2017_lo, se_rel = sqrt(se_rel_hi^2 + se_rel_lo^2), p_rel = NA_real_, n_eff = n_eff_hi + n_eff_lo, n_pairs = n_pairs_hi + n_pairs_lo, base_year, sd_base)] }
ctr <- rbindlist(ctr); ctr[, p := 2 * pnorm(-abs(est / se))][, p_rel := 2 * pnorm(-abs(est_rel_2017 / se_rel))]
all <- rbind(res, ctr, cont, fill = TRUE)[, `:=`(contrast = fifelse(grepl("^contrast", group), est_rel_2017, NA_real_), contrast_se = fifelse(grepl("^contrast", group), se_rel, NA_real_))]
all <- merge(all, LBL, by = c("source", "outcome")); all[, `:=`(est_sd = est / sd_base, est_rel_sd = est_rel_2017 / sd_base, se_rel_sd = se_rel / sd_base)]
setorder(all, source, outcome, grouping, sample, bw, weight, group, year); fwrite(all, CSV, compress = "gzip")
# ---- summary per series
summ <- all[, { pre <- .SD[year %in% 2013:2017 & is.finite(se) & se > 0]
  sl <- if (nrow(pre) >= 3) { m <- lm(est ~ year, pre, weights = 1 / se^2); c(coef(m)[2], sqrt(vcov(m)[2, 2])) } else c(NA_real_, NA_real_)
  pm <- function(yrs) { z <- .SD[year %in% yrs & is.finite(se_rel) & se_rel > 0]; if (nrow(z) == 0) c(NA_real_, NA_real_, 0) else c(mean(z$est_rel_2017), sqrt(mean(z$se_rel^2)), as.numeric(nrow(z))) }
  a <- pm(2018:2019); b <- pm(2020:2024)
  .(label = label[1], theme = THEME[source[1]], h = h[1], sd_base = sd_base[1], years = paste(range(year), collapse = "-"), n_pairs_med = as.numeric(median(n_pairs)), pre_slope = sl[1], pre_slope_se = sl[2], pre_t = sl[1] / sl[2], pre_slope_sd = sl[1] / sd_base[1],
    post1819 = a[1], post1819_se = a[2], post1819_t = a[1] / a[2], post1819_sd = a[1] / sd_base[1], post2024 = b[1], post2024_se = b[2], post2024_t = b[1] / b[2], post2024_sd = b[1] / sd_base[1]) },
  by = .(source, outcome, grouping, group, sample, bw, weight)]
summ[, `:=`(flat_pre = is.finite(pre_t) & abs(pre_t) < 2, moves1819 = is.finite(post1819_t) & abs(post1819_t) > 2, moves2024 = is.finite(post2024_t) & abs(post2024_t) > 2)]
summ[, `:=`(flag_1819 = flat_pre & moves1819, flag_2024 = flat_pre & moves2024)][, flag := flag_1819 | flag_2024][, is_contrast := grepl("^contrast|^slope", group)]
summ <- merge(summ, bw[, .(source, outcome, h_mse_level, h_mse_change, h_opt, capped)], by = c("source", "outcome"))
fwrite(summ, file.path(OUT, "c52_grouped_summary.csv"))
# ---- balance in pre-2017 changes by group (outcome-specific h and h = 15), contrast with Holm; pooled continuous version of 38
chgsd <- list(); bal <- list(); balc <- list()
for (sn in names(SRCS)) { S <- SRCS[[sn]]; y1 <- pre_end(sn)
  C <- merge(S$tab[y == 2013, c(S$key, names(S$vars)), with = FALSE], S$tab[y == y1, c(S$key, names(S$vars)), with = FALSE], by = S$key, suffixes = c("_0", "_1"))
  for (k in names(S$vars)) C[, (k) := get(paste0(k, "_1")) - get(paste0(k, "_0"))]; C <- C[, c(S$key, names(S$vars)), with = FALSE]
  ref <- merge(s[, .(tract, leaid)], C, by = S$key); for (k in names(S$vars)) chgsd[[length(chgsd) + 1]] <- data.table(source = sn, outcome = k, sd_chg = sd(ref[[k]], na.rm = TRUE), pre_window = paste0("2013-", y1))
  for (nm in names(samples60)) { X0 <- merge(merge(samples60[[nm]][, .(tract, pair, high, sd_mi, cty, leaid)], pg[, .(pair, g_rate, g_exp, gap1617, exp_gap)], by = "pair"), C, by = S$key)
    for (k in names(S$vars)) for (bwk in c("outcome-specific", "h = 15")) { hk <- if (bwk == "outcome-specific") HOPT[paste(sn, k)] else 15
      for (gc in c("g_rate", "g_exp")) { gl <- if (gc == "g_rate") "rate gap median" else "exposure gap median"
        for (g in sort(unique(X0[[gc]]))) { a <- rdk(X0[get(gc) == g], k, hk, "equal"); if (is.null(a)) next
          bal[[length(bal) + 1]] <- data.table(source = sn, outcome = k, grouping = gl, group = g, sample = nm, bw = bwk, h = hk, est = a$est, se = a$se, p = a$p, n_eff = a$n_eff, n_pairs = a$n_pairs) }
        if (nm == "all borders") { x <- X0[abs(sd_mi) <= hk & is.finite(get(k))][, D := (2 * high - 1) * (if (gc == "g_rate") gap1617 else exp_gap / 1000)]
          if (nrow(x) >= 200) { m <- tryCatch(feols(as.formula(paste(k, "~ D + sd_mi + sd_mi:high + high | pair")), x, cluster = ~pair), error = \(e) NULL)
            if (!is.null(m) && "D" %in% rownames(coeftable(m))) { ct <- coeftable(m); balc[[length(balc) + 1]] <- data.table(source = sn, outcome = k, grouping = paste0("continuous: ", ifelse(gc == "g_rate", "per pp of rate gap", "per $1k of exposure gap")), group = "pooled, pair FE + side", sample = nm, bw = bwk, h = hk,
              est = ct["D", 1], se = ct["D", 2], p = ct["D", 4], n_eff = nobs(m), n_pairs = uniqueN(x$pair)) } } } } } } }
chgsd <- rbindlist(chgsd); bal <- rbindlist(bal); balc <- rbindlist(balc)
bc <- list(); for (gl in c("rate gap median", "exposure gap median")) { hi <- bal[grouping == gl & group == HI[gl]]; lo <- bal[grouping == gl & group == LO[gl]]
  m <- merge(hi, lo, by = c("source", "outcome", "grouping", "sample", "bw", "h"), suffixes = c("_hi", "_lo"))
  bc[[length(bc) + 1]] <- m[, .(source, outcome, grouping, group = paste0("contrast: ", HI[gl], " minus ", LO[gl]), sample, bw, h, est = est_hi - est_lo, se = sqrt(se_hi^2 + se_lo^2), n_eff = n_eff_hi + n_eff_lo, n_pairs = n_pairs_hi + n_pairs_lo)][, p := 2 * pnorm(-abs(est / se))] }
bal <- rbind(bal, rbindlist(bc), balc, fill = TRUE); bal <- merge(merge(bal, chgsd, by = c("source", "outcome")), LBL, by = c("source", "outcome"))
bal[, `:=`(est_sd = est / sd_chg, se_sd = se / sd_chg, is_contrast = grepl("^contrast|^pooled", group))]; bal[is_contrast == TRUE, p_holm := p.adjust(p, "holm"), by = .(grouping, sample, bw)]
setorder(bal, grouping, sample, bw, source, outcome, group); fwrite(bal, file.path(OUT, "c52_balance_changes.csv"))
# ---- text
sink(file.path(OUT, "c52_grouped_diff_in_disc.txt"), split = TRUE)
cat(sprintf("Grouped difference in discontinuities: %d outcomes from %d sources; %d pairs grouped (>= %d tracts per side within 15 mi, main sample).\n", uniqueN(all$outcome), uniqueN(all$source), nrow(pg), MINSIDE))
cat(sprintf("Rate gap 2016-17 (pp): median %.2f, terciles at %.2f / %.2f; corr with the 2017-19 gap %.3f; same median group under both: %.1f%% of pairs.\n", median(pg$gap1617), quantile(pg$gap1617, 1/3), quantile(pg$gap1617, 2/3), cor(pg$gap1617, pg$gap1719), 100 * mean(pg$g_rate == pg$g_rate1719)))
cat(sprintf("Exposure gap |high-rate side minus low-rate side| ($ lost subsidy per owner HH): median %.0f; pairs with exposure %d.\n", median(pg$exp_gap, na.rm = TRUE), sum(is.finite(pg$exp_gap))))
cat("\nOverlap: share of pairs whose high-rate side is also the high-exposure side, by group\n"); ov <- function(gc, gl) pg[is.finite(exp_gap), .(grouping = gl, n = .N, share_agree = round(mean(agree), 2), mean_gap1617 = round(mean(gap1617), 2), mean_exp_gap = round(mean(exp_gap), 0), mean_exp_signed = round(mean(exp_signed), 0)), by = .(group = get(gc))]
print(as.data.frame(rbind(ov("g_rate", "rate gap median"), ov("g_ter", "rate gap terciles"), ov("g_exp", "exposure gap median"))), row.names = FALSE)
cat("\nGroup sizes (pairs / tracts within 15 mi, main sample):\n"); print(as.data.frame(merge(pt, pg[, .(pair, g_rate)], by = "pair")[, .(pairs = uniqueN(pair), tracts = .N), by = g_rate]), row.names = FALSE)
cat("\n== outcome-specific bandwidths (rdrobust mserd, pooled main sample within 60 mi, 2017 level; change 2013->2017 as a check), capped to [3, 60]\n")
print(as.data.frame(bw[, .(outcomes = .N, median_h = round(median(h_opt), 1), min_h = round(min(h_opt), 1), max_h = round(max(h_opt), 1), capped = sum(capped), median_h_change = round(median(h_mse_change, na.rm = TRUE), 1), corr_level_change = round(cor(h_mse_level, h_mse_change, use = "complete"), 2))]), row.names = FALSE)
print(as.data.frame(merge(bw, LBL, by = c("source", "outcome"))[order(h_opt), .(label, h_level = round(h_mse_level, 1), h_change = round(h_mse_change, 1), h_opt = round(h_opt, 1), capped)]), row.names = FALSE)
cat("\n== contrasts: flags per grouping x sample x bandwidth x weight (flat pre |t| < 2 of the level contrast slope 2013-17; post |t| > 2)\n")
print(as.data.frame(summ[is_contrast == TRUE, .(series = .N, flat_pre = sum(flat_pre), flag_1819 = sum(flag_1819), flag_2024 = sum(flag_2024), flag = sum(flag), pre_trend_and_post = sum(!flat_pre & (moves1819 | moves2024))), by = .(grouping, sample, bw, weight)]), row.names = FALSE)
for (G in c(GR, list(list(grouping = "continuous: per pp of rate gap", sample = "all borders", bw = "h = 15", w = "equal")))) { z <- summ[is_contrast & grouping == G$grouping & sample == G$sample & bw == G$bw & weight == G$w]; if (!nrow(z)) next
  cat(sprintf("\n-- %s | %s | %s | %s: flagged contrasts (SD units of the 2017 level; natural units in brackets)\n", G$grouping, G$sample, G$bw, G$w))
  zz <- z[flag == TRUE][order(theme, source, outcome)]; if (nrow(zz)) print(as.data.frame(zz[, .(theme, label, h = round(h, 1), pre_sd = round(pre_slope_sd, 3), pre_t = round(pre_t, 1), post1819_sd = round(post1819_sd, 3), post1819 = round(post1819, 3), t1819 = round(post1819_t, 1), post2024_sd = round(post2024_sd, 3), post2024 = round(post2024, 3), t2024 = round(post2024_t, 1))]), row.names = FALSE) else cat("  none\n")
  cat("   contrasts with a pre-trend (|t| >= 2):", sum(!z$flat_pre & is.finite(z$pre_t)), "of", nrow(z), "\n") }
cat("\n== key outcomes, rate gap median, main sample, equal pair weights: relative series 2020-24 mean (t) pre-t, by group and contrast; h = 15 and outcome-specific\n")
key <- c("eff", "lbill", "lnom", "lratio", "lp50", "med_lp", "hed", "rep", "turn", "lsales", "lspend", "lptax", "lloc", "lst", "lenr", "ach", "linc", "lhval", "lpop", "sh_own", "lr_adj", "moveout", "lret", "sh_agi100", "sh_item")
for (bwk in c("h = 15", "outcome-specific")) { cat("--", bwk, "\n"); w <- summ[grouping == "rate gap median" & sample == "all borders" & bw == bwk & weight == "equal" & outcome %in% key][, cell := sprintf("%+.3f (%.1f) pre%.1f", post2024, post2024_t, pre_t)]
  if (nrow(w)) print(as.data.frame(dcast(w, label ~ group, value.var = "cell")[match(unique(w[, .(outcome, label)])[match(key, outcome), label], label)][!is.na(label)]), row.names = FALSE) }
cat("\n== balance in pre-2017 changes (2013 -> 2017; ACS release 2013 -> 2018) by group: contrast above minus below, SD units of the change; rejections at 5% / Holm of K\n")
print(as.data.frame(bal[is_contrast == TRUE, .(K = .N, p05 = sum(p < .05), holm05 = sum(p_holm < .05), median_abs_sd = round(median(abs(est_sd)), 3), max_abs_sd = round(max(abs(est_sd)), 2)), by = .(grouping, sample, bw)][order(grouping, sample, bw)]), row.names = FALSE)
for (gl in unique(bal[is_contrast == TRUE, grouping])) for (nm in names(samples60)) { z <- bal[is_contrast == TRUE & grouping == gl & sample == nm & bw == "outcome-specific"]; if (!nrow(z)) next
  cat(sprintf("\n-- %s | %s | outcome-specific h: contrasts at p < .05 (SD units; ** Holm)\n", gl, nm)); zz <- z[p < .05][order(p)]
  if (nrow(zz)) print(as.data.frame(zz[, .(theme = THEME[source], label, h = round(h, 1), est_sd = round(est_sd, 3), se_sd = round(se_sd, 3), p = round(p, 3), holm = round(p_holm, 2), n_pairs)]), row.names = FALSE) else cat("  none\n") }
sink()
# ---- figures: flagged contrasts (rate gap median) with their group series, main and density samples; exposure grouping main; outcome-specific h
figg <- function(G, file, maxp = 30) { fl <- summ[is_contrast & flag & grouping == G$grouping & sample == G$sample & bw == G$bw & weight == G$w][order(-pmax(abs(post1819_t), abs(post2024_t), na.rm = TRUE))][1:min(.N, maxp), .(source, outcome)]
  if (nrow(fl) == 0) return(invisible(NULL)); pl <- merge(all[grouping == G$grouping & sample == G$sample & bw == G$bw & weight == G$w & is.finite(est_rel_sd)], fl, by = c("source", "outcome"))
  pl[, `:=`(series = fifelse(grepl("^contrast", group), "contrast", group), panel = factor(label, merge(fl, LBL, by = c("source", "outcome"), sort = FALSE)$label))]
  g <- ggplot(pl, aes(year, est_rel_sd, colour = series)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = REF + .5, linetype = "22", colour = "grey50") +
    geom_pointrange(aes(ymin = (est_rel_2017 - 1.96 * se_rel) / sd_base, ymax = (est_rel_2017 + 1.96 * se_rel) / sd_base), position = position_dodge(width = .6), size = .15, linewidth = .3) + geom_line(position = position_dodge(width = .6), linewidth = .35) +
    facet_wrap(~ panel, scales = "free_y", ncol = 5, labeller = label_wrap_gen(28)) + scale_x_continuous(breaks = seq(2012, 2024, 4)) + scale_colour_manual(NULL, values = c("black", "#b2182b", "#2166ac")) +
    labs(x = NULL, y = "difference in discontinuities vs 2017, higher-rate minus lower-rate side, SD units of the 2017 level; 95% CI (contrast: groups treated as independent)",
         title = sprintf("Grouped difference in discontinuities: contrasts passing flat pre / moves post (%s, %s, %s, %s weights)", G$grouping, G$sample, G$bw, ifelse(G$w == "equal", "equal pair", "tract")),
         subtitle = sprintf("%d of %d contrasts flagged; shown: up to %d by |t|", nrow(summ[is_contrast & flag & grouping == G$grouping & sample == G$sample & bw == G$bw & weight == G$w]), nrow(summ[is_contrast & grouping == G$grouping & sample == G$sample & bw == G$bw & weight == G$w]), maxp)) + theme_ptax(7)
  ggsave(file.path(OUT, file), g, width = 13, height = 2.5 + 2.1 * ceiling(uniqueN(pl$panel) / 5), dpi = 150) }
figg(GR[[1]], "figures/c52_grouped_rate_main.png"); figg(GR[[6]], "figures/c52_grouped_rate_density.png"); figg(GR[[3]], "figures/c52_grouped_exposure_main.png")
figg(GR[[8]], "figures/c52_grouped_rate_main_hopt.png"); figg(GR[[9]], "figures/c52_grouped_rate_density_hopt.png"); figg(GR[[10]], "figures/c52_grouped_exposure_main_hopt.png")
# balance figure: contrast in the pre change by outcome, rate and exposure groupings, main sample, outcome-specific h
pb <- bal[is_contrast == TRUE & bw == "outcome-specific" & !grepl("^continuous", grouping)][, `:=`(label = factor(label, rev(unique(label))), sig = fifelse(p_holm < .05, "Holm < .05", fifelse(p < .05, "p < .05", "n.s.")))]
g <- ggplot(pb, aes(est_sd, label, colour = sig)) + geom_vline(xintercept = 0, colour = "grey50") + geom_pointrange(aes(xmin = est_sd - 1.96 * se_sd, xmax = est_sd + 1.96 * se_sd), size = .15, linewidth = .3) +
  facet_grid(source ~ grouping + sample, scales = "free", space = "free_y", labeller = label_wrap_gen(22)) + scale_colour_manual(NULL, values = c(`Holm < .05` = "#b2182b", `p < .05` = "#e08214", n.s. = "grey45")) +
  labs(x = "contrast (above minus below median) of the discontinuity in the 2013 -> 2017 change, SD units of the change; 95% CI", y = NULL, title = "Balance in pre-2017 changes between high-gap and low-gap pairs (outcome-specific bandwidths)") + theme_ptax(6) + theme(strip.text.y = element_text(angle = 0, size = 5), axis.text.y = element_text(size = 4.5))
ggsave(file.path(OUT, "figures/c52_balance_changes.png"), g, width = 12, height = 16, dpi = 150)
