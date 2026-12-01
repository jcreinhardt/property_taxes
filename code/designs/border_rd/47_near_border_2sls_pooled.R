# Pooled post-2017 version of 44_near_border_2sls.R (GAP=xabs) for the school-district outcomes, with a pre-period test (user,
# 2026-11-10, for the slides). Sample, G, instrument, FE and clustering are 44's (its code up to the panels is evaluated as is).
#   Pooled: y_it = beta (G_i x Post_t) + unit FE + pair x year FE, G x Post instrumented by distance / 10 mi x Post, Post = year > 2017;
#     the pre-period (all years <= 2017) is the reference. SE by county.
#   Pre-period test: in 44's event-study 2SLS (ref 2017), the joint Wald test that all pre-2017 coefficients are zero.
# Outcomes: the five F-33 district outcomes and the two Census of Governments school-district aggregates by county.
# Output: output/designs/border_rd/c58_near_border_2sls_pooled.csv (outcome, unit, b, se, n, F_first, pre_p, pre_fail).
Sys.setenv(GAP = "xabs")
src <- readLines("code/designs/border_rd/44_near_border_2sls.R"); eval(parse(text = src[seq_len(grep("^P <- nb_panels", src))]))
pooled <- function(p, k, lab, unit, fe_unit) { p[, yv := get(k)]; x <- p[is.finite(yv) & is.finite(G) & is.finite(d10)][, post := as.integer(y > REF)]
  x[, `:=`(Gp = G * post, Zp = d10 * post)]
  m <- feols(as.formula(sprintf("yv ~ 1 | %s + pair^y | Gp ~ Zp", fe_unit)), x, cluster = ~cty)
  es <- feols(as.formula(sprintf("yv ~ 1 | %s + pair^y | i(y, G, ref = %d) ~ i(y, d10, ref = %d)", fe_unit, REF, REF)), x, cluster = ~cty)
  pre <- grep(sprintf("y::(%s):G", paste(sort(unique(x$y[x$y < REF])), collapse = "|")), names(coef(es)), value = TRUE)
  w <- wald(es, keep = paste0("y::(", paste(sort(unique(x$y[x$y < REF])), collapse = "|"), "):G"), print = FALSE)
  data.table(outcome = lab, unit = unit, b = coef(m)[["fit_Gp"]], se = se(m)[["fit_Gp"]], n = nobs(m), F_first = fitstat(m, "ivwald")[[1]]$stat,
             n_pre = length(pre), pre_p = as.numeric(w[["p"]]), pre_fail = as.numeric(w[["p"]]) < .05) }
res <- rbind(
  rbindlist(Map(\(k, l) pooled(P$f, k, l, "district", "leaid"), c("lspend", "lptax", "lloc", "lst", "lenr"),
                c("Spending per pupil", "Property tax per pupil", "Local revenue per pupil", "State revenue per pupil", "Enrolment"))),
  rbindlist(Map(\(k, l) pooled(P$sd, k, l, "county", "cty"), c("lptax", "ltax"), c("Property tax, districts by county", "Total tax, districts by county"))))
fwrite(res, file.path(OUT, "c58_near_border_2sls_pooled.csv"))
print(res[, .(outcome, unit, b = sprintf("%+.4f (%.4f)", b, se), n, F_first = round(F_first, 1), n_pre, pre_p = round(pre_p, 3), pre_fail)])
