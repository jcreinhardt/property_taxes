# Does the balance of the border-distance instrument (23, spec "raw") survive without the pair fixed effects?
# Same tracts, covariates, standardisation and county clustering as 23: low-tax side, within 50 mi, the two samples
# "density < 1,000/sq mi" and "rural 45%" pairs; each covariate (first stage med + the 15 controls incl. log density) divided by
# its SD over the low side, all pairs, within 50 mi, regressed on Z (z = -distance / 10 mi, or near = 1(< 10 mi)) with
#   (a) pair FE (as in 23; must reproduce c36 "raw", term Z), (b) no FE (intercept only), (c) state FE (on the low side every pair
#   lies in one state, so pair FE nest state FE). SE by county throughout; for (b) also by state and by pair, since without pair FE
#   the pair-level component sits in the residual. Holm-adjusted p across the 15 controls per sample x instrument x FE x cluster.
#   95% CI = b +/- 1.96 se (as on the slide); p from fixest (t with G - 1 df).
suppressPackageStartupMessages({library(data.table); library(fixest)})
source("code/R/paths.R"); OUT <- out_dir("designs/border_rd"); MX <- 50; options(width = 250)
d <- readRDS(file.path(DATA, "built/geo/low_side_balance_tracts.rds"))[dist_mi < MX & is.finite(ldens)]
tz <- fread(file.path(DATA, "built/exposure/salt_exposure_tract_zip2016.csv"), colClasses = c(tract = "character", zip = "character"))[, .(tract, zip)]
cz <- fread(file.path(DATA, "built/exposure/exposure_components_zip.csv"), colClasses = c(geo = "character"))[returns16 >= 100 & is.finite(d_salt_own), .(zip = geo, d_salt_own)]
d <- merge(d, merge(tz, cz, by = "zip")[, .(tract, d_salt_own)], by = "tract", all.x = TRUE)  # as in 23 (keeps the row set identical)
d[, `:=`(dens = exp(ldens), z = -dist_mi / 10, near = as.integer(dist_mi < 10))]
metro_low <- fread(file.path(OUT, "c22_metro_shares_by_pair_side.csv"))[side == "low" & share >= .45, unique(pair)]
smp <- list(`density < 1,000/sq mi` = d[dens < 1000], `rural 45%` = d[!pair %in% metro_low])
v <- c(med = "effective tax rate, % (CoreLogic)",
       linc = "log median HH income (ACS)", sh_agi100 = "share of returns AGI >= $100k (SOI ZIP)", sh_item = "itemiser share (SOI ZIP)",
       age = "median age (ACS)", hhsize = "household size (ACS)", sh_u18 = "share under 18 (ACS)",
       sh_hh_kids = "share of HHs with children (ACS)", sh_own = "owner share (ACS)", sh_ba = "share BA+ (ACS)", sh_white = "share white (ACS)",
       yrbuilt = "median year built (ACS)", lpop = "log population (ACS)", ldens = "log population density (ACS, TIGER)",
       ach = "district test scores (SEDA)", ses = "district SES (SEDA)")
ctrl <- setdiff(names(v), "med")
sds <- sapply(names(v), \(k) sd(d[[k]], na.rm = TRUE))  # SD over the low side, all pairs, within 50 mi (as in 23)
fes <- c(`(a) pair FE` = " | pair", `(b) no FE` = "", `(c) state FE` = " | st")
cls <- list(`(a) pair FE` = "cty", `(b) no FE` = c("cty", "st", "pair"), `(c) state FE` = "cty")
run <- function(k, s, zz, fe, cl) {
  x <- smp[[s]][is.finite(get(k))][, y := get(k) / sds[k]]
  m <- feols(as.formula(sprintf("y ~ %s%s", zz, fes[[fe]])), x, cluster = as.formula(paste0("~", cl))); ct <- coeftable(m)
  data.table(var = k, sample = s, instrument = zz, fe = fe, cluster = cl, b = ct[zz, 1], se = ct[zz, 2], p = ct[zz, 4], n = nobs(m),
             pairs = uniqueN(x$pair), states = uniqueN(x$st), clusters = uniqueN(x[[cl]])) }
res <- list(); for (s in names(smp)) for (zz in c("z", "near")) for (fe in names(fes)) for (cl in cls[[fe]]) for (k in names(v)) res[[length(res) + 1]] <- run(k, s, zz, fe, cl)
res <- rbindlist(res)
res[var %in% ctrl, p_holm := p.adjust(p, "holm"), by = .(sample, instrument, fe, cluster)]
res[, `:=`(lo = b - 1.96 * se, hi = b + 1.96 * se, label = v[var], instrument = factor(instrument, c("z", "near"), c("per 10 mi closer", "near < 10 mi")))]
fwrite(res, file.path(OUT, "c49_balance_without_pair_fe.csv"))
# ---- reproduction check against c36 (raw, term Z), all four sample x instrument cells
c36 <- fread(file.path(OUT, "c36_balance_conditional_on_density.csv"))[spec == "raw" & term == "Z" & sample %in% names(smp) & var %in% names(v)]
chk <- merge(res[fe == "(a) pair FE", .(var, sample, instrument = as.character(instrument), b, se, p, p_holm, n)],
             c36[, .(var, sample, instrument, b0 = b, se0 = se, p0 = p, ph0 = p_holm, n0 = n)], by = c("var", "sample", "instrument"))
sink(file.path(OUT, "c49_balance_without_pair_fe.txt"), split = TRUE)
cat("Balance of distance to the border (23, spec raw) with the fixed effects varied: (a) pair FE, (b) none, (c) state FE.\n",
    "Low-tax side within 50 mi; coefficients in SD units of the covariate (SD over the low side, all pairs); 95% CI = b +/- 1.96 se;\n",
    "SE by county unless stated; p_holm across the", length(ctrl), "controls (incl. log density) within sample x instrument x FE x cluster.\n")
for (s in names(smp)) cat(sprintf("%s: %d tracts, %d pairs, %d states, %d counties\n", s, nrow(smp[[s]]), uniqueN(smp[[s]]$pair), uniqueN(smp[[s]]$st), uniqueN(smp[[s]]$cty)))
cat(sprintf("\nReproduction of c36 (pair FE, raw, Z): %d rows matched of %d; max |diff| b %.2e, se %.2e, p %.2e, p_holm %.2e; n identical: %s\n",
            nrow(chk), nrow(res[fe == "(a) pair FE"]), max(abs(chk$b - chk$b0)), max(abs(chk$se - chk$se0)), max(abs(chk$p - chk$p0)),
            max(abs(chk$p_holm - chk$ph0), na.rm = TRUE), all(chk$n == chk$n0)))
sm <- res[var %in% ctrl, .(gt_0.1 = sum(abs(b) > .1), p05 = sum(p < .05), holm05 = sum(p_holm < .05), median_abs = round(median(abs(b)), 3),
                           max_abs = round(max(abs(b)), 3), worst = var[which.max(abs(b))], k = .N), by = .(sample, instrument, fe, cluster)]
sm <- merge(sm, res[var == "med", .(sample, instrument, fe, cluster, first_stage = sprintf("%+.3f [%+.3f, %+.3f]", b, lo, hi))], by = c("sample", "instrument", "fe", "cluster"))
cat("\nSummary over the", length(ctrl), "controls: count with |b| > 0.1 SD / p < .05 / Holm p < .05, median and max |b|, worst control; first stage (med) b [95% CI]\n")
print(as.data.frame(sm[order(instrument, sample, fe, cluster)]), row.names = FALSE)
for (zz in levels(res$instrument)) for (s in names(smp)) {
  cat("\n==", zz, "|", s, "  (cells: b [95% CI], * p < .05, ** Holm p < .05; column = FE / cluster)\n")
  w <- dcast(res[instrument == zz & sample == s, .(var, col = paste(sub("^\\(.\\) ", "", fe), cluster, sep = " / "),
                 cell = sprintf("%+.3f [%+.3f, %+.3f]%s", b, lo, hi, fifelse(!is.na(p_holm) & p_holm < .05, "**", fifelse(p < .05, "*", ""))))], var ~ col, value.var = "cell")
  w <- w[match(names(v), var)][, variable := v[var]][, var := NULL]
  setcolorder(w, c("variable", "pair FE / cty", "no FE / cty", "no FE / st", "no FE / pair", "state FE / cty")); print(as.data.frame(w), row.names = FALSE) }
cat("\nLargest |b| among the controls without FE (b, CI by county; p by county / state / pair):\n")
wf <- dcast(res[fe == "(b) no FE" & var %in% ctrl], var + sample + instrument + b ~ cluster, value.var = c("lo", "hi", "p"))
wf <- wf[order(-abs(b))][, head(.SD, 5), by = .(instrument, sample)]
print(as.data.frame(wf[, .(instrument, sample, variable = v[var], b = round(b, 3), lo = round(lo_cty, 3), hi = round(hi_cty, 3),
                           p_cty = signif(p_cty, 2), p_st = signif(p_st, 2), p_pair = signif(p_pair, 2))]), row.names = FALSE)
sink()
