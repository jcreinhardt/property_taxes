# Permutation placebo for the Diop & Green (2026) Figure 10 regression replicated in 06 (2026-11-09): is the post-2017 jump in
# dSALT x year mechanical? Specification (SOI 2011-2019, 50 states, all ordered dyads): y ~ dsalt + i(t, dsalt, ref 2011) + nst +
# 12 controls | o + t, White SEs, y in {emig, net} (k households per dyad). Two permutation nulls, 500 draws each (env NPERM), set.seed(1):
#  (A) flows: permute n1 across all dyads within each year (the year's set of flows is kept, the dyad-flow link is broken),
#      recompute n1_rev as the permuted n1 of the reverse dyad, emig and net; dsalt and controls as they are. Also with dsalt17.
#  (B) treatment: permute the state labels of the SALT series (each state gets another state's whole SALT_t path, the same
#      permutation for origins and destinations), recompute dsalt = SALT_o - SALT_d; flows and controls as they are.
# For each scheme and outcome: distribution of the permuted 2018 and 2019 coefficients and t-statistics, size of the White-SE
# test (share |t| > 1.96) under the permutation null, and the permutation p-value of the actual coefficient (share of draws >=).
# Inputs: data/built/soi/dg_dyad_panel_soi.csv (06), data/built/exposure/soi_state_salt_panel.csv (build/soi/11).
# Outputs: output/designs/acs_itemizer/23_dg_permutation.{txt,csv} (csv = all draws), figures/23_dg_permutation.png.
suppressPackageStartupMessages({library(data.table); library(fixest); library(ggplot2)})
source("code/R/paths.R"); OUT <- out_dir("designs/acs_itemizer"); FIG <- out_dir("designs/acs_itemizer/figures")
N <- as.integer(Sys.getenv("NPERM", "500")); set.seed(1)
D <- fread(file.path(DATA, "built/soi/dg_dyad_panel_soi.csv"))[t <= 2019]; setkey(D, o, d, t); st50 <- sort(unique(D$o))
S <- fread(file.path(DATA, "built/exposure/soi_state_salt_panel.csv"))[fips %in% st50 & ty %in% 2011:2019, .(fips, t = ty, salt = salt_inc / agi)]
stopifnot(all.equal(merge(D, S[, .(o = fips, t, s = salt)], by = c("o", "t"))[, max(abs(s - salt_o))], 0))   # same SALT series as 06
XV <- c("pc_income", "pop", "hpi", "dhpi", "unemp", "gdp_growth"); X <- paste(c(paste0(XV, "_o"), paste0(XV, "_d")), collapse = " + ")
fit <- function(d, x = "dsalt") feols(as.formula(sprintf("c(emig, net) ~ %s + i(t, %s, ref = 2011) + nst + %s | o + t", x, x, X)), d, vcov = "hetero")
grab <- function(ms, x = "dsalt") rbindlist(lapply(ms, \(m) { ct <- coeftable(m)[paste0("t::", 2018:2019, ":", x), ]
  data.table(outcome = as.character(m$fml[[2]]), b18 = ct[1, 1], t18 = ct[1, 3], b19 = ct[2, 1], t19 = ct[2, 3]) }))
act <- rbind(grab(fit(D))[, scheme := "A flows"], grab(fit(D))[, scheme := "B treatment"], grab(fit(D, "dsalt17"), "dsalt17")[, scheme := "A flows, dSALT17"])
cat("actual:\n"); print(act[, lapply(.SD, \(v) if (is.numeric(v)) round(v, 2) else v)])

permA <- function() { P <- copy(D); P[, n1 := n1[sample(.N)], by = t]                                # shuffle flows within year
  P <- merge(P[, !"n1_rev"], P[, .(o = d, d = o, t, n1_rev = n1)], by = c("o", "d", "t")); P[, `:=`(emig = n1 / 1e3, net = (n1 - n1_rev) / 1e3)]; P }
M <- as.matrix(dcast(S, fips ~ t, value.var = "salt")[order(fips)][, !"fips"]); rownames(M) <- st50                      # SALT[state, year]
permB <- function() { pm <- sample(st50); P <- copy(D)                                                   # state st50[j] gets state pm[j]'s SALT path
  P[, `:=`(salt_o = M[cbind(match(pm[match(o, st50)], st50), t - 2010L)], salt_d = M[cbind(match(pm[match(d, st50)], st50), t - 2010L)])]; P[, dsalt := salt_o - salt_d]; P }
t0 <- Sys.time()
R <- rbindlist(lapply(seq_len(N), \(i) { PA <- permA(); PB <- permB()
  rbind(grab(fit(PA))[, scheme := "A flows"], grab(fit(PA, "dsalt17"), "dsalt17")[, scheme := "A flows, dSALT17"], grab(fit(PB))[, scheme := "B treatment"])[, draw := i] }))
cat(sprintf("%d draws in %.1f min\n", N, as.numeric(difftime(Sys.time(), t0, units = "mins"))))
fwrite(R, file.path(OUT, "23_dg_permutation.csv"))

q <- function(v) c(mean = mean(v), sd = sd(v), p2.5 = unname(quantile(v, .025)), p97.5 = unname(quantile(v, .975)))
SM <- rbindlist(lapply(split(R, by = c("scheme", "outcome")), \(r) { a <- act[scheme == r$scheme[1] & outcome == r$outcome[1]]
  rbindlist(lapply(c(2018, 2019), \(y) { b <- r[[paste0("b", y - 2000)]]; tt <- r[[paste0("t", y - 2000)]]; ab <- a[[paste0("b", y - 2000)]]
    as.data.table(c(list(scheme = r$scheme[1], outcome = r$outcome[1], year = y, actual_b = ab, actual_t = a[[paste0("t", y - 2000)]]), as.list(setNames(q(b), paste0("b_", names(q(b))))),
                    as.list(setNames(q(tt), paste0("t_", names(q(tt))))), list(size_white = mean(abs(tt) > 1.96), p_perm = mean(b >= ab), p_perm_abs = mean(abs(b) >= abs(ab))))) })) }))
sink(file.path(OUT, "23_dg_permutation.txt"))
cat(sprintf("Permutation placebo for Diop & Green Figure 10 (06), SOI 2011-2019, %d dyad-years, %d draws, set.seed(1). Coefficients: dSALT x year, k households per dyad per unit dSALT, ref 2011.\n", nrow(D), N))
cat("(A) flows permuted across dyads within year (n1_rev = permuted n1 of the reverse dyad), dSALT and controls unchanged; also with dSALT fixed at TY2017.\n(B) SALT state labels permuted (whole series, same map for o and d), flows and controls unchanged.\n")
cat("size_white = share of draws with |White t| > 1.96 (nominal 0.05); p_perm = share of permuted coefficients >= actual; p_perm_abs = share with |b| >= |actual|.\n\n")
cat(sprintf("  %-17s %-5s %4s | %-12s | %-11s %-7s %-16s | %-11s %-7s %-16s | %-5s %-6s %-6s\n", "scheme", "y", "year", "actual b (t)", "perm b mean", "sd", "[2.5, 97.5]", "perm t mean", "sd", "[2.5, 97.5]", "size", "p_perm", "p_abs"))
for (i in seq_len(nrow(SM))) with(SM[i], cat(sprintf("  %-17s %-5s %4d | %+6.1f (%4.2f) | %+11.2f %7.2f [%+6.1f, %+6.1f] | %+11.2f %7.2f [%+6.2f, %+6.2f] | %5.3f %6.3f %6.3f\n", scheme, outcome, year, actual_b, actual_t,
  b_mean, b_sd, b_p2.5, b_p97.5, t_mean, t_sd, t_p2.5, t_p97.5, size_white, p_perm, p_perm_abs)))
cat("\nFlows under (A): mean n1 within year preserved, so emig keeps its mean; dsalt, controls and FE unchanged.\n")
sink()

PL <- melt(R[scheme %in% c("A flows", "B treatment")], id.vars = c("scheme", "outcome", "draw"), measure.vars = "b19", value.name = "b")
PL[, `:=`(outcome = factor(outcome, c("emig", "net"), c("Out-migration", "Net out-migration")), scheme = factor(scheme, c("A flows", "B treatment"), c("(A) flows permuted within year", "(B) SALT state labels permuted")))]
AL <- act[scheme %in% c("A flows", "B treatment")][, `:=`(outcome = factor(outcome, c("emig", "net"), c("Out-migration", "Net out-migration")), scheme = factor(scheme, c("A flows", "B treatment"), c("(A) flows permuted within year", "(B) SALT state labels permuted")))]
p <- ggplot(PL, aes(b)) + geom_histogram(bins = 40, fill = "grey65", colour = "white") + geom_vline(data = AL, aes(xintercept = b19), colour = unname(COL_SIDE["high"]), linewidth = 1) +
  geom_vline(xintercept = 0, linetype = 3) + facet_grid(outcome ~ scheme, scales = "free") +
  labs(x = "dSALT x 2019 coefficient (k households per dyad per unit dSALT, ref 2011)", y = "draws", title = sprintf("Permutation placebo for Diop & Green Figure 10: dSALT x 2019, %d draws", N),
       subtitle = "SOI 2011-2019, their specification, origin + year FE; red line = actual estimate") + theme_ptax()
ggsave(file.path(FIG, "23_dg_permutation.png"), p, width = 10, height = 7, dpi = 150)
cat(readLines(file.path(OUT, "23_dg_permutation.txt")), sep = "\n")
