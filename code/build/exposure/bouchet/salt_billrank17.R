# Bill-rank SALT treatment on the 2017 border roll (Bouchet; agreed with the user 2026-11-05). Replaces the ACS property-tax
# and dollar-weighting steps of the ZIP factor (13_zip_deduction_factor.R) with an itemisation status and marginal rate per parcel:
#  1. owner-occupied parcels of salt_parcels17 (all halves), their 2017 bill B and effective rates eff_k = 100 B / MV_k, and
#     their 2017 situs ZIP (salt_zip17).
#  2. x_L,z = SOI returns deducting real estate tax in tax year L / ACS owner households of the ZIP (zip_deduction_factor).
#  3. parcels ranked by B within the ZIP: q = share of the ZIP's owner parcels with a higher bill.
#  4. itemiser under law L: I_L = 1[q < x_L,z].
#  5. income at the same rank: the ZIP's owners are the ACS 2017 owner households of the ZIP's PUMA, their income rank among all
#     households mapped onto the TY2017 SOI AGI distribution of the ZIP's county (linear within bins, Pareto above $200k); the
#     parcel at bill rank q takes the owner household at the same position q from the top of that income distribution (its AGI,
#     filing status, dependents).
#  6. state income tax SIT from the state grid (2017 law) at that AGI; federal marginal rate m_L from the TAXSIM grid
#     (trilinear in AGI, SALT = SIT + B, mortgage interest = the ZIP's mean per itemiser) under law L.
#  7. deductible share of the bill (option b): 2017 c = 1; 2018 c = min(1, max(0, $10,000 - SIT) / B), i.e. the part of the
#     bill that still fits under the cap after state income tax. Sales tax ignored (agreed earlier).
#  8. after-deduction rate under L: effb_L,k = eff_k (1 - g_L), g_2017 = I_2017 m_2017, g_2018 = I_2018 m_2018 c_2018;
#     treatment db_k = effb_2018,k - effb_2017,k = eff_k (g_2017 - g_2018), pp of market value.
# Output: scratch salt17/salt_billrank17.parquet (per parcel) and ~/ptax_explore/salt17/out/billrank_zip.csv (per ZIP, for the
# SOI benchmarks on the laptop). NZIP=n: test on n random ZIPs (output *_test).
suppressPackageStartupMessages({library(data.table); library(duckdb)})
IN <- path.expand("~/ptax_explore/salt17/in"); SC <- "/nfs/roberts/scratch/pi_csl53/jr2728/salt17"; OUT <- path.expand("~/ptax_explore/salt17/out"); dir.create(OUT, showWarnings = FALSE)
NT <- as.integer(Sys.getenv("SLURM_CPUS_PER_TASK", "4")); setDTthreads(NT); t0 <- Sys.time(); el <- function() round(as.numeric(difftime(Sys.time(), t0, units = "mins")), 1)
NZIP <- as.integer(Sys.getenv("NZIP", "0")); SFX <- if (NZIP > 0) "_test" else ""; CAP <- 10000; set.seed(20261105)
con <- dbConnect(duckdb()); invisible(dbExecute(con, sprintf("SET threads = %d", NT))); q <- function(s) as.data.table(dbGetQuery(con, s))
## 1-2. parcels, ZIPs, ZIP itemiser shares
p <- q(sprintf("SELECT CAST(p.clip AS UBIGINT) clip, p.st, p.half, p.B, p.eff_1, p.eff_2, p.eff_3, z.zip FROM read_parquet('%s/salt_parcels17.parquet') p
  JOIN read_parquet('%s/salt_zip17.parquet') z ON z.clip = CAST(p.clip AS UBIGINT) WHERE z.zip IS NOT NULL AND p.B > 0", SC, SC))
zf <- q(sprintf("SELECT zip, fips zfips, puma5 zpuma, owners, x17, x18, mi FROM read_parquet('%s/zip_deduction_factor.parquet')", IN))
n0 <- nrow(p); p <- merge(p, zf, by = "zip")
if (NZIP > 0) p <- p[zip %in% sample(unique(zip), NZIP)]
cat(sprintf("[%.1f] owner parcels with a ZIP: %s; with the ZIP's x: %s; ZIPs %s\n", el(), format(n0, big.mark = ","), format(nrow(p), big.mark = ","), format(uniqueN(p$zip), big.mark = ",")))
## 3-4. bill rank within the ZIP, itemisers
p[, `:=`(n_z = .N, qb = (frank(-B, ties.method = "random") - 0.5) / .N), by = zip]
p[, `:=`(I17 = qb < x17, I18 = qb < x18)]
## 5. income at the same rank: ZIP's PUMA owners on the ZIP's county AGI distribution
ow <- q(sprintf("SELECT puma5 zpuma, hhwt, u_inc, mstat, depx FROM read_parquet('%s/acs17_owners_ranked.parquet')", IN))
cdf <- q(sprintf("SELECT * FROM read_parquet('%s/soi17_county_cdf.parquet')", IN))
cf <- cdf[level == "county" & ok == TRUE, .(zfips = key, F1, F10k, F25k, F50k, F75k, F100k, F200k, alpha)]
cs <- cdf[level == "state", .(stf = key, F1, F10k, F25k, F50k, F75k, F100k, F200k, alpha)]
pc <- unique(p[, .(zpuma, zfips)])[, stf := substr(zfips, 1, 2)]
pc <- rbind(merge(pc, cf, by = "zfips"), merge(pc[!zfips %in% cf$zfips], cs, by = "stf"), fill = TRUE)[, stf := NULL]
m <- merge(pc, ow, by = "zpuma", allow.cartesian = TRUE)
E <- c(1, 1e4, 2.5e4, 5e4, 7.5e4, 1e5, 2e5); Fm <- as.matrix(m[, .(F1, F10k, F25k, F50k, F75k, F100k, F200k)]); u <- m$u_inc
agi <- numeric(nrow(m)); top <- u > Fm[, 7]; low <- u <= Fm[, 1]; mid <- !top & !low
k <- rowSums(u[mid] > Fm[mid, , drop = FALSE]); Fl <- Fm[mid, , drop = FALSE][cbind(seq_len(sum(mid)), k)]; Fh <- Fm[mid, , drop = FALSE][cbind(seq_len(sum(mid)), k + 1)]
agi[mid] <- E[k] + (E[k + 1] - E[k]) * (u[mid] - Fl) / pmax(Fh - Fl, 1e-12); agi[top] <- 2e5 * ((1 - Fm[top, 7]) / pmax(1 - u[top], 1e-6))^(1 / m$alpha[top])
m[, agi := pmin(agi, 3e6)][, depx := as.integer(pmin(fifelse(mstat == "head of household", pmax(depx, 1), as.numeric(depx)), 3))]
m <- m[order(zpuma, zfips, -agi)][, cw := cumsum(hhwt) / sum(hhwt), by = .(zpuma, zfips)][, .(zpuma, zfips, cw, agi, mstat, depx)]
setkey(m, zpuma, zfips, cw)
p[, cw := qb]; p <- m[p, on = .(zpuma, zfips, cw), roll = -Inf]   # the first owner whose top share reaches the parcel's bill rank
p[, cw := NULL]
cat(sprintf("[%.1f] income assigned: %.4f of parcels | AGI p10/50/90 of 2017 itemisers %s\n", el(), mean(is.finite(p$agi)), paste(round(p[I17 == TRUE, quantile(agi, c(.1, .5, .9), na.rm = TRUE)]), collapse = " / ")))
## 6. state income tax and federal marginal rates (only needed for itemisers under either law)
lin1 <- function(xg, x) { x <- pmin(pmax(x, xg[1]), xg[length(xg)]); i <- pmax(1L, pmin(findInterval(x, xg), length(xg) - 1L)); list(i = i, w = (x - xg[i]) / (xg[i + 1] - xg[i])) }
sg <- q(sprintf("SELECT * FROM read_parquet('%s/salt_state_grid.parquet')", IN)); AGs <- sort(unique(sg$agi)); setkey(sg, state, mstat, depx, agi)
fg <- q(sprintf("SELECT law, mstat, depx, agi, salt, mi, frate FROM read_parquet('%s/salt_fed_grid.parquet')", IN)); AG <- sort(unique(fg$agi)); SG <- sort(unique(fg$salt)); MG <- sort(unique(fg$mi))
setkey(fg, law, mstat, depx, agi, salt, mi)
it <- p[(I17 | I18) & is.finite(agi)]
ls_ <- lin1(AGs, it$agi); s0 <- sg[.(it$st, it$mstat, it$depx, AGs[ls_$i])]$siitax; s1 <- sg[.(it$st, it$mstat, it$depx, AGs[ls_$i + 1])]$siitax
set(it, j = "SIT", value = fcoalesce(s0 * (1 - ls_$w) + s1 * ls_$w, 0)); rm(s0, s1)
la <- lin1(AG, it$agi); lsl <- lin1(SG, it$SIT + it$B); lm <- lin1(MG, fcoalesce(it$mi, 0))
fr <- function(L) { r <- 0; for (da in 0:1) for (ds in 0:1) for (dm in 0:1) {
  w <- (if (da) la$w else 1 - la$w) * (if (ds) lsl$w else 1 - lsl$w) * (if (dm) lm$w else 1 - lm$w)
  r <- r + w * fg[.(L, it$mstat, it$depx, AG[la$i + da], SG[lsl$i + ds], MG[lm$i + dm])]$frate }
  r / 100 }
set(it, j = "m17", value = fr(2017L)); set(it, j = "m18", value = fr(2018L)); it[, c18 := pmin(1, pmax(0, CAP - SIT) / B)]
p <- merge(p, it[, .(clip, SIT, m17, m18, c18)], by = "clip", all.x = TRUE)
cat(sprintf("[%.1f] itemisers 2017 %.3f, 2018 %.3f of parcels | m17 among 2017 itemisers %.3f | m18 among 2018 itemisers %.3f | 2018 itemisers: mean c18 %.3f, fully capped (SIT >= 10k) %.3f, bill fully deductible %.3f\n",
            el(), mean(p$I17), mean(p$I18), p[I17 == TRUE, mean(m17, na.rm = TRUE)], p[I18 == TRUE, mean(m18, na.rm = TRUE)], p[I18 == TRUE, mean(c18, na.rm = TRUE)],
            p[I18 == TRUE, mean(c18 == 0, na.rm = TRUE)], p[I18 == TRUE, mean(c18 == 1, na.rm = TRUE)]))
## 7-8. saving rates, after-deduction rates, treatment
p[, `:=`(g17 = fifelse(I17, m17, 0), g18 = fifelse(I18, m18 * c18, 0))]   # NA for itemisers without an income (no PUMA owners / CDF)
cat(sprintf("itemisers without a marginal rate: 2017 %.4f, 2018 %.4f\n", p[I17 == TRUE, mean(is.na(g17))], p[I18 == TRUE, mean(is.na(g18))]))
for (k in 1:3) { e <- p[[paste0("eff_", k)]]
  set(p, j = paste0("effb17_", k), value = e * (1 - p$g17)); set(p, j = paste0("effb18_", k), value = e * (1 - p$g18)); set(p, j = paste0("db_", k), value = e * (p$g17 - p$g18)) }
keep <- c("clip", "zip", "st", "half", "B", "qb", "I17", "I18", "agi", "mstat", "SIT", "m17", "m18", "c18", "g17", "g18", paste0("eff_", 1:3), paste0("effb17_", 1:3), paste0("effb18_", 1:3), paste0("db_", 1:3))
res <- p[, ..keep]; duckdb_register(con, "res", res)
invisible(dbExecute(con, sprintf("COPY res TO '%s/salt_billrank17%s.parquet' (FORMAT parquet, COMPRESSION zstd)", SC, SFX)))
## summaries: per ZIP (benchmarks against the SOI ZIP files on the laptop) and per state
zs <- p[, .(parcels = .N, owners = owners[1], x17 = x17[1], x18 = x18[1], sumB = sum(B), sumB_I17 = sum(B[I17]), sumB_I18 = sum(B[I18]), n_I17 = sum(I17), n_I18 = sum(I18),
            salt_pre18 = sum((SIT + B)[I18], na.rm = TRUE), salt_ded18 = sum(pmin(CAP, SIT + B)[I18], na.rm = TRUE), sit18 = sum(SIT[I18], na.rm = TRUE),
            m17 = mean(m17[I17], na.rm = TRUE), m18 = mean(m18[I18], na.rm = TRUE), c18 = mean(c18[I18], na.rm = TRUE),
            g17 = mean(g17, na.rm = TRUE), g18 = mean(g18, na.rm = TRUE), G17 = sum(B * g17, na.rm = TRUE) / sum(B[!is.na(g17)]), G18 = sum(B * g18, na.rm = TRUE) / sum(B[!is.na(g18)])), by = .(zip, st)]
fwrite(zs, file.path(OUT, sprintf("billrank_zip%s.csv", SFX)))
ss <- p[, .(parcels = .N, I17 = mean(I17), I18 = mean(I18), dsh17 = sum(B[I17]) / sum(B), dsh18 = sum(B[I18]) / sum(B), m17 = mean(m17[I17], na.rm = TRUE), m18 = mean(m18[I18], na.rm = TRUE),
            c18 = mean(c18[I18], na.rm = TRUE), capped18 = mean(c18[I18] == 0, na.rm = TRUE), g17 = mean(g17, na.rm = TRUE), g18 = mean(g18, na.rm = TRUE), G17 = sum(B * g17, na.rm = TRUE) / sum(B[!is.na(g17)]), G18 = sum(B * g18, na.rm = TRUE) / sum(B[!is.na(g18)]),
            db3_mean = mean(db_3, na.rm = TRUE), db3_med = median(db_3, na.rm = TRUE), eff3_mean = mean(eff_3, na.rm = TRUE)), by = st][order(st)]
ss <- rbind(ss, p[, .(st = "ALL", parcels = .N, I17 = mean(I17), I18 = mean(I18), dsh17 = sum(B[I17]) / sum(B), dsh18 = sum(B[I18]) / sum(B), m17 = mean(m17[I17], na.rm = TRUE), m18 = mean(m18[I18], na.rm = TRUE),
            c18 = mean(c18[I18], na.rm = TRUE), capped18 = mean(c18[I18] == 0, na.rm = TRUE), g17 = mean(g17, na.rm = TRUE), g18 = mean(g18, na.rm = TRUE), G17 = sum(B * g17, na.rm = TRUE) / sum(B[!is.na(g17)]), G18 = sum(B * g18, na.rm = TRUE) / sum(B[!is.na(g18)]),
            db3_mean = mean(db_3, na.rm = TRUE), db3_med = median(db_3, na.rm = TRUE), eff3_mean = mean(eff_3, na.rm = TRUE))])
fwrite(ss, file.path(OUT, sprintf("billrank_state%s.csv", SFX))); options(width = 250)
print(ss[, lapply(.SD, function(z) if (is.numeric(z)) round(z, 3) else z)], nrows = 80)
cat(sprintf("done [%.1f min]\n", el()))
