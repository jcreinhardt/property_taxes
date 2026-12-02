# Point x year x outcome border discontinuities with their own bandwidths (Bouchet batch job; agreed with the user 2026-11-04).
# For every boundary point with a 2017 side sign (data/built/geo/border_points/points_sign.parquet, sign half): on each side the
# up-to-KMAX (10,000) nearest units of the same state pair and line piece that lie within RMAX (50) km of the point, distance in
# the plane of along-boundary position and perpendicular distance; for sale-event outcomes the window is re-drawn each year
# from that year's sales. At each point x year x outcome: local linear RD, triangular kernel, with its own MSE-optimal bandwidth
# from the closed-form Imbens-Kalyanaraman (2012) rule (uniform-kernel pilot for density and variances, global cubic for the
# third derivative, side-specific local quadratics for the curvature, IK regularisation), capped at the window radius;
# heteroskedasticity-robust (HC1) standard error. rdrobust (mserd) on 20,000-unit windows takes seconds per fit, too slow
# for ~600k fits; it runs on a random VAL share of fits (default 0.3%) for validation (est_rdr, se_rdr, h_rdr).
# Running variable = signed perpendicular distance (km, positive on the side with the higher 2017 effective rate); fits
# need >= NMIN units per side in the window.
# Outcome families (src):
#   ev   sale events 2012-2024 (events_corelogic.parquet, okp): eff_rate, log_eff, ratio, nominal_mv, log_bill, log_price,
#        effnet = eff_rate x (1 - sigma_L) with the parcel's saved share of the bill sigma_L = s_L / B from the 2017 imputation
#        (salt_parcels17.parquet; L = 2017 law through 2017, 2018 law from 2018; 0 for non-owner-occupied parcels), and
#        effnet_cf = eff_rate x (1 - sigma_2017) (2017 law kept).
#   ind  balanced parcel panel (units_corelogic.parquet, balanced): arm's-length sale and any-deed turnover indicators 2014-2024,
#        in levels (sale, turnover) and as within-parcel changes vs 2017 (sale_d, turnover_d).
#   chr  2017 parcel characteristics on the same parcel window: log living area, year built, log lot, bedrooms (balance).
#   salt SALT treatment on owner-occupied parcels (salt_parcels17.parquet), 2017: d_k, effnet2017_k, effnet2018_k for market
#        values k = 1 (2017 sale), 2 (indexed last sale), 3 (AV / fraction), and the saved shares sig17, sig18.
#   ev2  more sale-event outcomes 2012-2024 (same events and windows as ev; added 2026-11-05): eff_rate_t (sale-year bill / price),
#        ratio_mv (assessor's market value of t-1 / price), log_av (t-1), exempt_resid (log bill over the cell fit's a + nu AV),
#        hs (homestead flag of the sold parcel), and the sold homes' characteristics s_lsqft, s_ybuilt, s_llot (composition).
#   roll yearly roll of the balanced parcels (the ind family's parcels; build/corelogic/bouchet/m_border_parcels.sbatch, roll_Y.parquet),
#        2012-2024: r_log_bill, r_log_av, r_log_mv (assessor's market value), r_av_mv (AV / assessor's market value), r_hs (homestead
#        flag) in levels, and the within-parcel changes since 2017 r_log_bill_d, r_log_av_d, r_log_mv_d (added 2026-11-05).
#   hmda buyers of the estimation-half parcels (FAM=hmda): HMDA originations matched one-to-one to CoreLogic mortgages
#        (~/ptax_explore/hmda_match/hmda_cl_match_1to1.parquet, built by another session), owner-occupied first-lien home purchases of
#        1-4 family site-built homes, 2013-2024, placed at the parcel; window per year as ev: h_log_income (applicant income),
#        h_log_loan, h_black, h_asian (first race reported, among reported races), h_hispanic (first ethnicity, among reported).
#   rs   repeat-sales price index (FAM=rs), the 04_index_outcomes.R form per point: the ev windows of all years stacked, parcels with
#        >= 2 sales, feols(log_price ~ i(year, hi, ref = 2017) + rr:year + rr:hi:year | uid + year), triangular weights in rr at the
#        point's median IK bandwidth of the ev log_price fits (HRSF, the first run's file); the hi x year coefficients are the change
#        of the discontinuity since 2017 (rs_price_d); SE clustered by parcel.
# FAM selects the families (comma list; default ev,ind,chr,salt, the families of the first runs); FOUT names the output file.
# Halves (md5 parity of the parcel id, 00_points.R): outcome families ev / ind / chr on the estimation half (HALF_OUT = 1), the
# SALT treatment on the sign half (HALF_T = 0), the half that also set each point's side and D_b, so the noise of the 2017 sign
# does not enter the outcomes (regression to the mean on 2017) and the treatment's noise does not enter them either.
# Output (resumable, appended per batch of points): $OUTD/pointyear_rd.csv. NPTS = n runs a random test subset.
suppressPackageStartupMessages({library(data.table); library(duckdb); library(rdrobust); library(parallel)})
HMDA_DB <- Sys.getenv("HMDA_DB", "/home/jr2728/hmda/hmda.duckdb"); HMDA_M <- Sys.getenv("HMDA_M", "/home/jr2728/ptax_explore/hmda_match/hmda_cl_match_1to1.parquet")
FAM <- strsplit(Sys.getenv("FAM", "ev,ind,chr,salt"), "[,:]")[[1]]; ROLL <- Sys.getenv("ROLL", "/nfs/roberts/scratch/pi_csl53/jr2728/border_parcel")
KMAX <- as.integer(Sys.getenv("KMAX", "10000")); RMAX <- as.numeric(Sys.getenv("RMAX", "50")); NMIN <- as.integer(Sys.getenv("NMIN", "50"))
NT <- as.integer(Sys.getenv("SLURM_CPUS_PER_TASK", "4")); NPTS <- as.integer(Sys.getenv("NPTS", "0"))
OUTD <- Sys.getenv("OUTD", "/nfs/roberts/scratch/pi_csl53/jr2728/pointyear"); dir.create(OUTD, showWarnings = FALSE, recursive = TRUE)
FO <- file.path(OUTD, Sys.getenv("FOUT", "pointyear_rd.csv"))
BU <- path.expand("~/ptax_repo/data/built/corelogic/border_units"); GEO <- path.expand("~/ptax_repo/data/built/geo/border_points")
SALT <- "/nfs/roberts/scratch/pi_csl53/jr2728/salt17/salt_parcels17.parquet"
t0 <- Sys.time(); el <- function() round(as.numeric(difftime(Sys.time(), t0, units = "mins")), 1)
con <- dbConnect(duckdb()); invisible(dbExecute(con, sprintf("SET threads = %d", NT))); q <- function(s) as.data.table(dbGetQuery(con, s))
HO <- as.integer(Sys.getenv("HALF_OUT", "1")); HT <- as.integer(Sys.getenv("HALF_T", "0"))   # outcomes on the estimation half, SALT treatment on the sign half
pos <- sprintf("(SELECT uid, st, pair, seg_line, s_km, 1.609344 * d_mi AS y_km, half FROM read_parquet('%s/units_corelogic_points.parquet')
  WHERE pair IS NOT NULL AND st IS NOT NULL AND isfinite(s_km) AND isfinite(d_mi))", BU)
sig <- sprintf("(SELECT CAST(CAST(clip AS BIGINT) AS VARCHAR) AS uid, s2017 / B AS sig17, s2018 / B AS sig18 FROM read_parquet('%s'))", SALT)
EV <- c(if ("ev" %in% FAM) c("eff_rate", "log_eff", "ratio", "nominal_mv", "log_bill", "log_price", "effnet", "effnet_cf"),
        if ("ev2" %in% FAM) c("eff_rate_t", "ratio_mv", "log_av", "exempt_resid", "hs", "s_lsqft", "s_ybuilt", "s_llot"))
E <- if (!length(EV) && !"rs" %in% FAM) data.table(pair = character(), seg_line = integer(), s_km = numeric()) else q(sprintf("SELECT p.*, e.year, e.eff_rate, e.log_eff, e.ratio, e.nominal_mv, e.log_bill, e.log_price,
    e.eff_rate * (1 - coalesce(CASE WHEN e.year <= 2017 THEN g.sig17 ELSE g.sig18 END, 0)) AS effnet, e.eff_rate * (1 - coalesce(g.sig17, 0)) AS effnet_cf%s
  FROM read_parquet('%s/events_corelogic.parquet') e JOIN %s p USING (uid) LEFT JOIN %s g USING (uid)%s WHERE e.okp AND p.half = %d",
  if ("ev2" %in% FAM) ", e.eff_rate_t, e.ratio_mv, e.log_av, e.exempt_resid, e.hs::DOUBLE AS hs, CASE WHEN u.sqft > 0 THEN ln(u.sqft) END AS s_lsqft,
    CASE WHEN u.year_built BETWEEN 1700 AND 2024 THEN u.year_built END AS s_ybuilt, CASE WHEN u.lot > 0 THEN ln(u.lot) END AS s_llot" else "",
  BU, pos, sig, if ("ev2" %in% FAM) sprintf(" LEFT JOIN read_parquet('%s/units_corelogic.parquet') u USING (uid)", BU) else "", HO))
YI <- 2014:2024
I <- if (!any(c("ind", "chr") %in% FAM)) data.table(pair = character(), seg_line = integer(), s_km = numeric()) else q(sprintf("SELECT p.*, %s, %s, CASE WHEN u.sqft > 0 THEN ln(u.sqft) END AS lsqft, CASE WHEN u.year_built BETWEEN 1700 AND 2017 THEN u.year_built END AS ybuilt,
    CASE WHEN u.lot > 0 THEN ln(u.lot) END AS llot, u.beds FROM read_parquet('%s/units_corelogic.parquet') u JOIN %s p USING (uid) WHERE u.balanced AND p.half = %d",
  paste(sprintf("u.ind_sale_%d AS s%d", YI, YI), collapse = ", "), paste(sprintf("u.ind_turnover_%d AS t%d", YI, YI), collapse = ", "), BU, pos, HO))
YR <- 2012:2024; RV <- c("log_bill", "log_av", "log_mv", "av_mv", "hs")   # roll family: wide, one column per variable x year (<v>_<year>)
R <- if (!"roll" %in% FAM) data.table(pair = character(), seg_line = integer(), s_km = numeric()) else q(sprintf("WITH r AS (
    SELECT CAST(CAST(clip AS BIGINT) AS VARCHAR) AS uid, y, CASE WHEN bill > 0 THEN ln(bill) END lb, CASE WHEN av > 0 THEN ln(av) END la,
      CASE WHEN mv > 0 THEN ln(mv) END lm, CASE WHEN av > 0 AND mv > 0 THEN av / mv END am, hs::DOUBLE h FROM read_parquet([%s]))
  SELECT p.*, %s FROM r JOIN %s p USING (uid) SEMI JOIN (SELECT uid FROM read_parquet('%s/units_corelogic.parquet') WHERE balanced) b USING (uid)
  WHERE p.half = %d GROUP BY ALL", paste(sprintf("'%s/roll_%d.parquet'", ROLL, YR), collapse = ", "),
  paste(c(sprintf("max(lb) FILTER (WHERE y = %d) AS log_bill_%d", YR, YR), sprintf("max(la) FILTER (WHERE y = %d) AS log_av_%d", YR, YR),
          sprintf("max(lm) FILTER (WHERE y = %d) AS log_mv_%d", YR, YR), sprintf("max(am) FILTER (WHERE y = %d) AS av_mv_%d", YR, YR),
          sprintf("max(h) FILTER (WHERE y = %d) AS hs_%d", YR, YR)), collapse = ", "), pos, BU, HO))
HV <- c("h_log_income", "h_log_loan", "h_black", "h_asian", "h_hispanic")
if ("hmda" %in% FAM) invisible(dbExecute(con, sprintf("ATTACH '%s' AS hm (READ_ONLY)", HMDA_DB)))
H <- if (!"hmda" %in% FAM) data.table(pair = character(), seg_line = integer(), s_km = numeric()) else q(sprintf("WITH m AS (
    SELECT hmda_id, CAST(CAST(clip AS BIGINT) AS VARCHAR) AS uid FROM read_parquet('%s'))
  SELECT p.*, l.year::INT AS year, CASE WHEN l.income_000s > 0 THEN ln(l.income_000s * 1000.0) END AS h_log_income,
    CASE WHEN l.loan_amount > 0 THEN ln(l.loan_amount) END AS h_log_loan,
    CASE WHEN l.applicant_race_1 IN (1, 2, 3, 4, 5, 21, 22, 23, 24, 25, 26, 27, 41, 42, 43, 44) THEN (l.applicant_race_1 = 3)::DOUBLE END AS h_black,
    CASE WHEN l.applicant_race_1 IN (1, 2, 3, 4, 5, 21, 22, 23, 24, 25, 26, 27, 41, 42, 43, 44) THEN (l.applicant_race_1 IN (2, 21, 22, 23, 24, 25, 26, 27))::DOUBLE END AS h_asian,
    CASE WHEN l.applicant_ethnicity_1 IN (1, 11, 12, 13, 14, 2) THEN (l.applicant_ethnicity_1 <> 2)::DOUBLE END AS h_hispanic
  FROM m JOIN hm.lar l USING (hmda_id) JOIN %s p USING (uid)
  WHERE p.half = %d AND l.action_taken = 1 AND l.lien_status = 1 AND l.loan_purpose_h = 'home purchase' AND l.owner_occupied AND l.property_type_h = '1-4 family site-built'",
  HMDA_M, pos, HO))
SVARS <- Sys.getenv("SVARS", "")   # alternative treatment file (SALTF) and its columns, e.g. the ZIP-factor treatment dz_k
if (!"salt" %in% FAM) { S <- data.table(pair = character(), seg_line = integer(), s_km = numeric()); SV <- character()
} else if (nzchar(SVARS)) { SV <- strsplit(SVARS, "[,:]")[[1]]
  S <- q(sprintf("SELECT p.*, %s FROM read_parquet('%s') s JOIN %s p ON p.uid = CAST(CAST(s.clip AS BIGINT) AS VARCHAR) WHERE p.half = %d", paste(SV, collapse = ", "), Sys.getenv("SALTF"), pos, HT))
} else {
S <- q(sprintf("SELECT p.*, %s, s2017 / B AS sig17, s2018 / B AS sig18 FROM read_parquet('%s') s JOIN %s p ON p.uid = CAST(CAST(s.clip AS BIGINT) AS VARCHAR) WHERE p.half = %d",
  paste(c(paste0("d_", 1:3), paste0("effnet2017_", 1:3), paste0("effnet2018_", 1:3)), collapse = ", "), SALT, pos, HT))
SV <- c(paste0("d_", 1:3), paste0("effnet2017_", 1:3), paste0("effnet2018_", 1:3), "sig17", "sig18")
}
for (d in list(E, I, S, R, H)) setkey(d, pair, seg_line, s_km)
pts <- merge(q(sprintf("SELECT pt, pair, seg_line, arc_km FROM read_parquet('%s/points.parquet')", GEO)),
             q(sprintf("SELECT pt, hi_state FROM read_parquet('%s/points_sign.parquet') WHERE hi_state IS NOT NULL", GEO)), by = "pt")
cat(sprintf("[%.1f] families %s | events %s | balanced parcels %s | roll parcels %s | matched HMDA purchases %s | owner parcels (salt) %s | signed points %d\n", el(), paste(FAM, collapse = ","),
  format(nrow(E), big.mark = ","), format(nrow(I), big.mark = ","), format(nrow(R), big.mark = ","), format(nrow(H), big.mark = ","), format(nrow(S), big.mark = ","), nrow(pts)))
if ("hmda" %in% FAM) print(H[, c(.(purchases = .N), lapply(.SD, function(v) round(mean(v, na.rm = TRUE), 3))), by = year, .SDcols = HV][order(year)])
if ("rs" %in% FAM) { suppressPackageStartupMessages(library(fixest)); setFixest_notes(FALSE)
  HRS <- fread(Sys.getenv("HRSF", file.path(OUTD, "pointyear_rd.csv")), select = c("pt", "outcome", "h"))[outcome == "log_price" & is.finite(h), .(h_rs = median(h)), by = pt] }
dbDisconnect(con, shutdown = TRUE)
VAL <- as.numeric(Sys.getenv("VAL", "0.003"))
source(file.path(dirname(normalizePath(sub("^--file=", "", grep("^--file=", commandArgs(FALSE), value = TRUE)[1]))), "pyrd_fns.R"))   # win, ik, llr, rd
SALT_ONLY <- Sys.getenv("SALT_ONLY", "0") == "1"   # 1: only the SALT treatment family, at wider bandwidths (HMULT x own IK h; HFIX km)
HMULT <- as.numeric(strsplit(Sys.getenv("HMULT", "1"), "[,:]")[[1]]); HFIX <- as.numeric(strsplit(Sys.getenv("HFIX", ""), "[,:]")[[1]])
fit_point <- function(ptid) { setDTthreads(1L); b <- pts[pt == ptid]; out <- list()
  add <- function(src, outcome, year, x, y) { r <- rd(y, x$rr); out[[length(out) + 1]] <<- c(list(pt = ptid, src = src, outcome = outcome, year = year,
    r_lo = suppressWarnings(max(x$dist[!x$hi])), r_hi = suppressWarnings(max(x$dist[x$hi]))), r) }
  if (SALT_ONLY || (!length(EV) && !"rs" %in% FAM)) xe <- E[0] else xe <- E[.(b$pair, b$seg_line), nomatch = NULL][s_km >= b$arc_km - RMAX & s_km <= b$arc_km + RMAX]
  xw <- list()
  for (t in 2012:2024) { xt <- xe[year == t]; if (nrow(xt) < 2 * NMIN) next
    xt[, dist := sqrt((s_km - b$arc_km)^2 + y_km^2)]; xt <- xt[dist <= RMAX]; xt[, hi := st == b$hi_state]; setorder(xt, dist)
    xt <- xt[, head(.SD, KMAX), by = hi]; xt[, rr := fifelse(hi, y_km, -y_km)]; if ("rs" %in% FAM) xw[[length(xw) + 1]] <- xt[, .(uid, year, hi, rr, dist, log_price)]
    for (v in EV) add(if (v %in% c("eff_rate_t", "ratio_mv", "log_av", "exempt_resid", "hs", "s_lsqft", "s_ybuilt", "s_llot")) "ev2" else "ev", v, t, xt, xt[[v]]) }
  hb <- if ("rs" %in% FAM) HRS[pt == ptid, h_rs] else numeric()
  if (length(hb) && is.finite(hb) && length(xw)) { x <- rbindlist(xw)[is.finite(log_price) & abs(rr) < hb]; x <- x[uid %in% x[, .N, by = uid][N >= 2, uid]]
    if (x[hi == TRUE, .N] >= NMIN && x[hi == FALSE, .N] >= NMIN && x[year == 2017, .N] > 0) {
      x[, `:=`(w = 1 - abs(rr) / hb, h1 = as.integer(hi), yf = factor(year))]
      m <- tryCatch(feols(log_price ~ i(yf, h1, ref = "2017") + rr:yf + rr:h1:yf | uid + yf, data = x, weights = ~w, cluster = ~uid, nthreads = 1L), error = function(e) NULL)
      if (!is.null(m)) { cf <- coef(m); se_ <- se(m); k <- grep("^yf::[0-9]{4}:h1$", names(cf)); yy <- as.integer(sub("^yf::([0-9]{4}):h1$", "\\1", names(cf)[k]))
        for (j in seq_along(k)) out[[length(out) + 1]] <- list(pt = ptid, src = "rs", outcome = "rs_price_d", year = yy[j], r_lo = NA_real_, r_hi = NA_real_, est = unname(cf[k[j]]),
          se = unname(se_[k[j]]), h = hb, n_lo = x[hi == FALSE, .N], n_hi = x[hi == TRUE, .N], nw_lo = x[hi == FALSE, uniqueN(uid)], nw_hi = x[hi == TRUE, uniqueN(uid)],
          est_rdr = NA_real_, se_rdr = NA_real_, h_rdr = NA_real_) } } }
  if (nrow(H)) { xh <- H[.(b$pair, b$seg_line), nomatch = NULL][s_km >= b$arc_km - RMAX & s_km <= b$arc_km + RMAX]
    for (t in 2013:2024) { xt <- xh[year == t]; if (nrow(xt) < 2 * NMIN) next
      xt[, dist := sqrt((s_km - b$arc_km)^2 + y_km^2)]; xt <- xt[dist <= RMAX]; xt[, hi := st == b$hi_state]; setorder(xt, dist)
      xt <- xt[, head(.SD, KMAX), by = hi]; xt[, rr := fifelse(hi, y_km, -y_km)]
      for (v in HV) add("hmda", v, t, xt, xt[[v]]) } }
  xi <- if (SALT_ONLY || !nrow(I)) I[0] else win(I, b)
  if (nrow(xi) >= 2 * NMIN) {
    if ("ind" %in% FAM) for (t in YI) { add("ind", "sale", t, xi, xi[[paste0("s", t)]]); add("ind", "turnover", t, xi, xi[[paste0("t", t)]])
      if (t != 2017) { add("ind", "sale_d", t, xi, xi[[paste0("s", t)]] - xi$s2017); add("ind", "turnover_d", t, xi, xi[[paste0("t", t)]] - xi$t2017) } }
    if ("chr" %in% FAM) for (v in c("lsqft", "ybuilt", "llot", "beds")) add("chr", v, 2017L, xi, xi[[v]]) }
  xr <- if (SALT_ONLY || !nrow(R)) R[0] else win(R, b)
  if (nrow(xr) >= 2 * NMIN) for (t in YR) for (v in RV) { add("roll", paste0("r_", v), t, xr, xr[[paste0(v, "_", t)]])
    if (t != 2017 && v %in% c("log_bill", "log_av", "log_mv")) add("roll", paste0("r_", v, "_d"), t, xr, xr[[paste0(v, "_", t)]] - xr[[paste0(v, "_2017")]]) }
  xs <- if (!nrow(S)) S[0] else win(S, b)
  if (nrow(xs) >= 2 * NMIN) for (v in SV) {
    if (!SALT_ONLY) { add("salt", v, 2017L, xs, xs[[v]]); next }
    yv <- xs[[v]]; ok <- is.finite(yv); yy <- yv[ok]; rr <- xs$rr[ok]; if (sum(rr < 0) < NMIN || sum(rr > 0) < NMIN) next
    h0 <- tryCatch(ik(yy, rr, max(abs(rr))), error = function(e) NA_real_)
    hs <- c(setNames(h0 * HMULT, paste0("x", HMULT)), setNames(HFIX, paste0("f", HFIX)))
    for (k in names(hs)) { h <- min(hs[[k]], max(abs(rr))); if (!is.finite(h)) next
      f <- tryCatch(llr(yy, rr, h), error = function(e) NULL); if (is.null(f)) next
      out[[length(out) + 1]] <- list(pt = ptid, src = "salt_h", outcome = paste0(v, "_", k), year = 2017L, r_lo = NA_real_, r_hi = NA_real_, est = f$est, se = f$se, h = h,
        n_lo = f$n_lo, n_hi = f$n_hi, nw_lo = sum(rr < 0), nw_hi = sum(rr > 0), est_rdr = NA_real_, se_rdr = NA_real_, h_rdr = NA_real_) } }
  rbindlist(out) }
ids <- pts$pt; if (NPTS > 0) { set.seed(7); ids <- sample(ids, NPTS) }
if (file.exists(FO) && NPTS == 0) { done <- unique(fread(FO, select = "pt")$pt); ids <- setdiff(ids, done); cat("resuming:", length(done), "points done,", length(ids), "left\n") }
B <- split(ids, ceiling(seq_along(ids) / (NT * 6)))
for (k in seq_along(B)) { t1 <- Sys.time()
  r <- mclapply(B[[k]], function(i) tryCatch(fit_point(i), error = function(e) data.table(pt = i, src = "error", outcome = conditionMessage(e))), mc.cores = NT, mc.preschedule = FALSE)
  r <- rbindlist(r, fill = TRUE); fwrite(r, FO, append = file.exists(FO))
  cat(sprintf("[%.1f] batch %d/%d: %d points, %d fits (%d with estimates, %d errors) in %.1f min\n", el(), k, length(B), length(B[[k]]), nrow(r), sum(is.finite(r$est)),
              sum(r$src == "error"), as.numeric(difftime(Sys.time(), t1, units = "mins")))) }
cat(sprintf("done [%.1f min]\n", el()))
