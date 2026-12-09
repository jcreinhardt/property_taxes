# Helper sourced by 37_trend_balance.R and 38_trend_balance_weighted.R: the border tract tables (own-state assignment, or
# build/geo/06's with ASSIGN=nearest; the density-selected sample of 29), the covariate panels (ACS releases, CoreLogic tax
# years, F-33), the change of each covariate per period in SD units (winsorised 1/99, SD over the main sample within 30 mi),
# and pgap(): per pair the high-rate minus low-rate side mean within h and the rate gap. Objects: s, ds, samples, V, SRC,
# PER, PLAB, Z[[period]][[sample]], scale_info, nb (with pop = 2017 ACS population and parc = 2016 residential parcels).
suppressPackageStartupMessages({library(data.table); library(rdrobust); library(fixest); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/border_rd"); invisible(out_dir("designs/border_rd/figures"))
ASSIGN <- Sys.getenv("ASSIGN", "ownstate"); SFX <- if (ASSIGN == "ownstate") "" else "_nearest"; HS <- c(15, 30); MX <- 30; MINSIDE <- 5; MINPARC <- 50
nb <- unique(readRDS(file.path(DATA, "built/geo/iv_tract_nb.rds"))[, .(tract, leaid, cty, med, pop)])   # pop: 2017 ACS tract population (build/geo/05)
nb <- merge(nb, readRDS(file.path(DATA, "built/corelogic/tract_year.rds"))[y == 2016, .(tract, parc = n)], by = "tract", all.x = TRUE)   # residential parcels on the 2016 roll
if (ASSIGN == "ownstate") { s <- merge(readRDS(file.path(DATA, "built/geo/iv_tract_side_ownstate.rds"))[, .(tract, pair, high, dist_mi = dist_own)], nb, by = "tract")
} else s <- unique(readRDS(file.path(DATA, "built/geo/iv_tract_side.rds"))[T == 30, .(tract, pair, high, dist_mi, leaid, cty, med)])
s[, sd_mi := ifelse(high == 1, dist_mi, -dist_mi)]; s <- s[abs(sd_mi) <= MX]
ds <- fread(file.path(OUT, "c41_sample_competition.csv"), colClasses = c(tract = "character"))[, .(tract, pair, high = as.integer(side == "high"), dist_mi)]
ds <- merge(ds, nb, by = "tract"); ds[, sd_mi := ifelse(high == 1, dist_mi, -dist_mi)]
samples <- list(`all borders` = s, `density < 1,000 / sq mi` = ds)
U <- unique(c(s$tract, ds$tract))
# ---- panels: ACS releases, CoreLogic tax years, F-33 fiscal years (restricted to the border tracts / their districts)
VA <- c(linc = "log median HH income (ACS)", lhval = "log median home value (ACS)", lpop = "log population (ACS)", lhu = "log housing units (ACS)",
        sh_vac = "vacancy share (ACS)", sh_own = "owner share (ACS)", sh_ba = "share BA+ (ACS)", sh_white = "share white (ACS)", age = "median age (ACS)",
        yrbuilt = "median year built (ACS)")
VC <- c(lp50 = "log median sale price (CoreLogic)", lsales = "log sales (CoreLogic)", lnres = "log residential parcels (CoreLogic)",
        eff = "effective tax rate, pp (CoreLogic)", lratio = "log assessment ratio (CoreLogic)")
VD <- c(lenr = "log district pupils (F-33)")
V <- c(VA, VC, VD); SRC <- c(setNames(rep("acs", length(VA)), names(VA)), setNames(rep("cl", length(VC)), names(VC)), setNames(rep("dist", length(VD)), names(VD)))
acs <- readRDS(file.path(DATA, "built/acs/acs_tract_year.rds"))[tract %in% U, c("tract", "y", names(VA)), with = FALSE]
ty <- readRDS(file.path(DATA, "built/corelogic/tract_year.rds"))[tract %in% U & n >= MINPARC, .(tract, y, lp50 = log(p50), lsales = log(n_sales), lnres = log(n), eff = 100 * eff50, lratio = log(ratio50))]
for (k in names(VC)) set(ty, which(!is.finite(ty[[k]])), k, NA)
U_le <- unique(c(s$leaid, ds$leaid)); fin <- readRDS(file.path(DATA, "built/census_finances/district_finance.rds"))[enr > 0 & leaid %in% U_le, .(leaid, y, lenr = log(enr))]
PRE_ACS <- as.integer(Sys.getenv("PRE_ACS", 2018))
PER <- list(level = list(acs = 2013, cl = 2013, dist = 2013), pre = list(acs = c(2013, PRE_ACS), cl = c(2013, 2017), dist = c(2013, 2017)),
            pre17 = list(acs = c(2013, 2017)), post = list(acs = c(2018, 2023), cl = c(2017, 2022), dist = c(2017, 2022)))
PLAB <- c(level = "2013 level", pre = "pre: 2013 -> 2017 (ACS release 2018)", pre17 = "pre: ACS release 2013 -> 2017", post = "post: 2017 -> 2022 (ACS 2018 -> 2023)")
tabs <- list(acs = acs, cl = ty, dist = fin); keys <- c(acs = "tract", cl = "tract", dist = "leaid")
g <- function(src, yy) { tab <- tabs[[src]]; vars <- names(V)[SRC == src]; key <- keys[src]
  if (length(yy) == 1) return(tab[y == yy, c(key, vars), with = FALSE])
  m <- merge(tab[y == yy[1], c(key, vars), with = FALSE], tab[y == yy[2], c(key, vars), with = FALSE], by = key, suffixes = c("_0", "_1"))
  for (k in vars) m[, (k) := get(paste0(k, "_1")) - get(paste0(k, "_0"))]; m[, c(key, vars), with = FALSE] }
build <- function(x, p) { z <- copy(x); for (src in names(PER[[p]])) z <- merge(z, g(src, PER[[p]][[src]]), by = keys[src], all.x = TRUE); z }
# SD units: winsorise at 1/99 and divide by the SD over the main sample within 30 mi (the same cut-offs and SDs for the density sample)
scale_info <- list(); std <- function(z, p, ref) { for (k in intersect(names(V), names(z))) { q <- quantile(ref[[k]], c(.01, .99), na.rm = TRUE); rw <- pmin(pmax(ref[[k]], q[1]), q[2]); sdk <- sd(rw, na.rm = TRUE)
    scale_info[[length(scale_info) + 1]] <<- data.table(period = p, var = k, p01 = q[1], p99 = q[2], mean = mean(rw, na.rm = TRUE), sd = sdk, n = sum(is.finite(rw)))
    set(z, NULL, k, pmin(pmax(z[[k]], q[1]), q[2]) / sdk) }; z }
Z <- list(); for (p in names(PER)) { ref <- build(s, p); for (nm in names(samples)) Z[[p]][[nm]] <- std(build(samples[[nm]], p), p, ref) }
scale_info <- rbindlist(scale_info)[!duplicated(paste(period, var))]
pgap <- function(z, h) { x <- z[abs(sd_mi) <= h]; vars <- intersect(names(V), names(x))
  x[, c(.(n = .N, n_hi = sum(high == 1), n_lo = sum(high == 0), rategap = mean(med[high == 1], na.rm = TRUE) - mean(med[high == 0], na.rm = TRUE)),
        lapply(.SD, \(v) mean(v[high == 1], na.rm = TRUE) - mean(v[high == 0], na.rm = TRUE))), by = pair, .SDcols = vars][n_hi >= MINSIDE & n_lo >= MINSIDE] }
