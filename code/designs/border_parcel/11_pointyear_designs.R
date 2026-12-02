# Designs on the point x year x outcome discontinuities of 10_point_year_rd.R, averaging uniformly across boundary points.
# Usage: Rscript 11_pointyear_designs.R <pointyear_rd.csv> <points_sign.parquet> <outdir>
#  A. Event studies: delta_bt (discontinuity at point b in year t); Delta_bt = delta_bt - delta_b,2017 (for the within-parcel
#     change indicators sale_d / turnover_d, delta_bt is already relative to 2017); uniform mean over points with both years.
#     Robustness: mean after dropping each outcome-year's 1% tails of Delta_bt, and the median.
#  B. SALT exposure T_b: the 2017 jump in d_k (after-deduction effective rate, 2018 law minus 2017 law; market value k = 1, 2, 3)
#     and the ratio of jumps R_b = jump(effnet2018_k) / jump(effnet2017_k). Exposure split: points above vs below the median,
#     overall and within terciles of the 2017 gross gap D_b (sign half, independent of the estimation half).
#  C. Dose-response: Delta_bt = a_t + beta_t T_b + gamma_t D_b + e, by year and pooled pre (2013-16) / post (2018-24).
#  D. IV (pooled post 2018-24 minus 2017): reduced form of each outcome's mean post Delta on T_b; first stage of the
#     after-deduction effective rate (effnet) on T_b; 2SLS of the outcome on effnet instrumented by T_b; controls D_b.
#  E. Balance: 2017 jumps in parcel characteristics on T_b (cross-section) and pre-period Delta (2013-16) on T_b.
# Standard errors: clustered by state pair (points within a pair share windows and state law).
suppressPackageStartupMessages({library(data.table); library(duckdb); library(fixest); library(ggplot2)})
a <- commandArgs(TRUE); FI <- a[1]; FS <- a[2]; OD <- a[3]; dir.create(OD, showWarnings = FALSE, recursive = TRUE)
d <- fread(FI)[src != "error" & is.finite(est)]
con <- dbConnect(duckdb()); sg <- as.data.table(dbGetQuery(con, sprintf("SELECT pt, pair, D_b FROM read_parquet('%s')", FS))); dbDisconnect(con, shutdown = TRUE)
cat("fits with estimates:", nrow(d), "| points:", uniqueN(d$pt), "| outcomes:", paste(unique(d$outcome), collapse = " "), "\n")
## A. event studies -----------------------------------------------------------------------------------------------------------------
ev <- d[src %in% c("ev", "ind")]
ref <- ev[year == 2017 & !grepl("_d$", outcome), .(pt, outcome, ref = est)]
ev <- merge(ev, ref, by = c("pt", "outcome"), all.x = TRUE)
ev[, D := fifelse(grepl("_d$", outcome), est, est - ref)][grepl("_d$", outcome) & year == 2017, D := 0]
ev <- merge(ev[is.finite(D)], sg, by = "pt")
cl_mean <- function(x, g) { m <- mean(x); u <- tapply(x - m, g, sum); list(m = m, se = sqrt(sum(u^2)) / length(x), n = length(x), clusters = length(u)) }
es <- ev[, { r <- cl_mean(D, pair); lv <- cl_mean(est, pair); q <- quantile(D, c(.01, .99))
  tr <- D[D >= q[1] & D <= q[2]]; .(points = r$n, pairs = r$clusters, mean = r$m, se = r$se, mean_trim = mean(tr), median = median(D), level = lv$m, level_se = lv$se) }, by = .(outcome, year)][order(outcome, year)]
fwrite(es, file.path(OD, "A_event_studies_uniform.csv"))
g <- ggplot(es[year != 2017 | TRUE], aes(year, mean)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey60") +
  geom_pointrange(aes(ymin = mean - 1.96 * se, ymax = mean + 1.96 * se), size = 0.25, colour = "#b2182b") + geom_point(aes(y = median), shape = 1, colour = "grey30") +
  facet_wrap(~outcome, scales = "free_y", ncol = 3) + theme_minimal(base_size = 9) +
  labs(x = NULL, y = "uniform mean over points of (discontinuity in t - discontinuity in 2017)", title = "Point x year x outcome border discontinuities, uniform average over boundary points",
       subtitle = "own MSE-optimal bandwidth per point, year and outcome; 95% CI clustered by state pair; hollow = median")
ggsave(file.path(OD, "A_event_studies_uniform.png"), g, width = 10, height = 9, dpi = 150, bg = "white")
gl <- ggplot(es[!grepl("_d$", outcome)], aes(year, level)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey60") +
  geom_pointrange(aes(ymin = level - 1.96 * level_se, ymax = level + 1.96 * level_se), size = 0.25, colour = "#2166ac") + facet_wrap(~outcome, scales = "free_y", ncol = 3) +
  theme_minimal(base_size = 9) + labs(x = NULL, y = "uniform mean of the discontinuity (high minus low side)", title = "Border discontinuities by year, levels (not differenced)")
ggsave(file.path(OD, "A_levels_uniform.png"), gl, width = 10, height = 8, dpi = 150, bg = "white")
## B. SALT exposure ------------------------------------------------------------------------------------------------------------------
sl <- dcast(d[src == "salt"], pt ~ outcome, value.var = "est")
T <- sl[, .(pt, T1 = d_1, T2 = d_2, T3 = d_3, R1 = effnet2018_1 / effnet2017_1, R2 = effnet2018_2 / effnet2017_2, R3 = effnet2018_3 / effnet2017_3,
            J17_3 = effnet2017_3, J18_3 = effnet2018_3, jsig17 = sig17, jsig18 = sig18)]
for (v in c("R1", "R2", "R3")) set(T, which(!is.finite(T[[v]]) | abs(T[[v]]) > 10), v, NA_real_)   # ratio undefined near a zero 2017-law gap
T <- merge(T, sg, by = "pt"); fwrite(T, file.path(OD, "B_treatment_points.csv"))
ts <- melt(T[, .(pt, T1, T2, T3, R1, R2, R3)], id.vars = "pt")[is.finite(value), .(points = .N, mean = mean(value), p10 = quantile(value, .1), p25 = quantile(value, .25),
  p50 = median(value), p75 = quantile(value, .75), p90 = quantile(value, .9), sh_pos = mean(value > 0)), by = variable]
fwrite(ts, file.path(OD, "B_treatment_distribution.csv")); print(ts[, lapply(.SD, function(z) if (is.numeric(z)) round(z, 3) else z)])
ggsave(file.path(OD, "B_treatment_distribution.png"), ggplot(melt(T[, .(pt, T1, T2, T3)], id.vars = "pt")[is.finite(value)], aes(value)) +
  geom_histogram(bins = 80, fill = "#b2182b") + geom_vline(xintercept = 0, colour = "grey40") + facet_wrap(~variable, ncol = 1, scales = "free_y") +
  coord_cartesian(xlim = c(-0.3, 0.5)) + theme_minimal(base_size = 9) +
  labs(x = "T_b: jump in the after-deduction effective rate, 2018 law minus 2017 law (pp of market value)", y = "points", title = "SALT treatment across boundary points (T1: 2017 sales, T2: indexed last sale, T3: AV / fraction)"),
  width = 7, height = 7, dpi = 150, bg = "white")
## exposure split and dose-response, for each treatment measure
X <- merge(ev, T[, .(pt, T1, T2, T3, R1, R2, R3)], by = "pt")
X[, Dq := cut(D_b, quantile(D_b, c(0, 1/3, 2/3, 1), na.rm = TRUE), include.lowest = TRUE, labels = c("low gap", "mid gap", "high gap"))]
split_rows <- list(); dose_rows <- list(); pool_rows <- list(); iv_rows <- list()
for (tv in c("T1", "T2", "T3", "R1", "R2", "R3")) {
  Z <- X[is.finite(get(tv)) & is.finite(D_b)]; if (!nrow(Z)) next
  Z[, hiexp := get(tv) > median(get(tv)), by = .(outcome, year)][, hiexp_w := get(tv) > median(get(tv)), by = .(outcome, year, Dq)]
  sp <- Z[, { a1 <- tryCatch(coeftable(feols(D ~ hiexp, .SD, cluster = ~pair))["hiexpTRUE", 1:2], error = function(e) c(NA_real_, NA_real_))
              a2 <- tryCatch(coeftable(feols(D ~ hiexp_w | Dq, .SD, cluster = ~pair))["hiexp_wTRUE", 1:2], error = function(e) c(NA_real_, NA_real_))
              .(mean_hi = mean(D[hiexp]), mean_lo = mean(D[!hiexp]), diff = a1[1], se = a1[2], diff_within_gap = a2[1], se_within_gap = a2[2], points = .N) }, by = .(outcome, year)]
  split_rows[[tv]] <- sp[, treat := tv]
  ds <- Z[, { m <- tryCatch(feols(as.formula(paste("D ~", tv, "+ D_b")), .SD, cluster = ~pair), error = function(e) NULL)
              if (is.null(m)) .(beta = NA_real_, se = NA_real_) else .(beta = coef(m)[[tv]], se = se(m)[[tv]]) }, by = .(outcome, year)]
  dose_rows[[tv]] <- ds[, treat := tv]
  Zp <- Z[, .(pre = mean(D[year %in% 2013:2016]), post = mean(D[year %in% 2018:2024]), Tv = get(tv)[1], D_b = D_b[1], pair = pair[1]), by = .(pt, outcome)]
  pl <- Zp[, { f <- function(y) { m <- tryCatch(feols(as.formula(paste(y, "~ Tv + D_b")), .SD[is.finite(get(y))], cluster = ~pair), error = function(e) NULL); if (is.null(m)) c(NA_real_, NA_real_) else c(coef(m)[["Tv"]], se(m)[["Tv"]]) }
    a1 <- f("pre"); a2 <- f("post"); .(beta_pre = a1[1], se_pre = a1[2], beta_post = a2[1], se_post = a2[2], points = sum(is.finite(post))) }, by = outcome]
  pool_rows[[tv]] <- pl[, treat := tv]
  fs <- Zp[outcome == "effnet", .(pt, en = post)]
  iv <- merge(Zp[outcome != "effnet"], fs, by = "pt")[is.finite(post) & is.finite(en)]
  ivr <- iv[, { m <- tryCatch(feols(post ~ D_b | en ~ Tv, .SD, cluster = ~pair), error = function(e) NULL)
               if (is.null(m)) .(iv = NA_real_, se = NA_real_, fstat = NA_real_) else .(iv = coef(m)[["fit_en"]], se = se(m)[["fit_en"]], fstat = tryCatch(fitstat(m, "ivf")[[1]]$stat, error = function(e) NA_real_)) }, by = outcome]
  iv_rows[[tv]] <- ivr[, treat := tv] }
fwrite(rbindlist(split_rows), file.path(OD, "B_exposure_split.csv")); fwrite(rbindlist(dose_rows), file.path(OD, "C_dose_response_by_year.csv"))
fwrite(rbindlist(pool_rows), file.path(OD, "C_dose_response_pooled.csv")); fwrite(rbindlist(iv_rows), file.path(OD, "D_iv_post.csv"))
spl <- rbindlist(split_rows)[treat %in% c("T3", "R3")]
ggsave(file.path(OD, "B_exposure_split.png"), ggplot(spl, aes(year, diff_within_gap, colour = treat)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey60") +
  geom_pointrange(aes(ymin = diff_within_gap - 1.96 * se_within_gap, ymax = diff_within_gap + 1.96 * se_within_gap), size = 0.2, position = position_dodge(width = 0.4)) +
  facet_wrap(~outcome, scales = "free_y", ncol = 3) + theme_minimal(base_size = 9) +
  labs(x = NULL, y = "more minus less exposed (within terciles of the 2017 gap)", colour = NULL, title = "Exposure split: change in the discontinuity since 2017, above minus below median SALT exposure"),
  width = 10, height = 9, dpi = 150, bg = "white")
## E. balance ------------------------------------------------------------------------------------------------------------------------
ch <- merge(dcast(d[src == "chr"], pt ~ outcome, value.var = "est"), T[, .(pt, T1, T2, T3, D_b, pair)], by = "pt")
bal <- rbindlist(lapply(c("lsqft", "ybuilt", "llot", "beds"), function(v) rbindlist(lapply(c("T1", "T2", "T3"), function(tv) {
  m <- tryCatch(feols(as.formula(paste(v, "~", tv, "+ D_b")), ch[is.finite(get(v)) & is.finite(get(tv))], cluster = ~pair), error = function(e) NULL)
  data.table(characteristic = v, treat = tv, mean_jump = mean(ch[[v]], na.rm = TRUE), beta = if (is.null(m)) NA_real_ else coef(m)[[tv]], se = if (is.null(m)) NA_real_ else se(m)[[tv]], points = if (is.null(m)) NA_integer_ else nobs(m)) }))))
fwrite(bal, file.path(OD, "E_balance_characteristics.csv")); print(bal[, lapply(.SD, function(z) if (is.numeric(z)) round(z, 4) else z)])
cat("done\n")
