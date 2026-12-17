# Event-study dashboard for the SALT-cap filer analyses (user, 2026-12-11): pick the unit (state, county, ZIP), sample restrictions,
# outcome, treatment and controls on the left; the event study and the pooled coefficients appear on the right.
#   y_ut = sum_{k != 2016} beta_k 1[t = k] x T_u [+ controls] + unit FE + (year | state x year | county x year) FE,
#   T_u = dN18 (log change of the net-of-tax rate 1 - tau, TY2017 to TY2018) or dtau18 (change of tau, pp), tau = post-itemisation state
#   income tax rate of the unit (build/soi/17, 22, 26); weights = the unit's 2016 returns; SE clustered by state; TY2011-2022, ref 2016.
#   Controls (each with its own coefficient per year unless noted): 2016 log mean AGI per return; 2017 age shares (20-24 ... 75+); QCEW
#   wages at t (log average pay or its growth, one coefficient; county, ZIP: main county, state: state total).
#   Pooled: beta x T_u x (year >= 2018) with the same controls; pre-period Wald test on 2011-15 and 2017.
# Data: data/built/dashboard/ (code/dashboard/00_build_panels.R). Run from the repository root:
#   Rscript -e 'shiny::runApp("code/dashboard", port = 8765)'
suppressPackageStartupMessages({library(shiny); library(bslib); library(data.table); library(fixest); library(ggplot2)})
ROOT0 <- Sys.getenv("PTAX_ROOT"); if (!nzchar(ROOT0)) ROOT0 <- rprojroot::find_root(rprojroot::is_git_root)
source(file.path(ROOT0, "code/R/paths.R"))
DD <- file.path(DATA, "built/dashboard")
setFixest_nthreads(1); setFixest_notes(FALSE)
REF <- 2016L; AGE <- c("a20_24", "a25_34", "a35_44", "a45_54", "a55_64", "a65_74", "a75p")
NCORE <- max(1L, min(8L, parallel::detectCores() - 1L))

OL <- c(ret_level = "Returns (thousands)", l_ret = "Log returns", l_pers = "Log people (N2)",
        ret_c2 = "$1–10k", ret_c3 = "$10–25k", ret_c4 = "$25–50k", ret_c5 = "$50–75k", ret_c6 = "$75–100k", ret_c7 = "$100–200k", ret_c8 = "$200k+",
        ret_z1 = "$1–25k", ret_z2 = "$25–50k", ret_z3 = "$50–75k", ret_z4 = "$75–100k", ret_z5 = "$100–200k", ret_z6 = "$200k+",
        src_inc = "Total income (from 2013)", src_agi = "AGI", src_wages = "Wages", src_int = "Interest", src_div = "Dividends", src_cg = "Capital gains",
        src_bus = "Business income", src_pscorp = "Partnership / S-corp (from 2013)", src_pens = "IRA + pensions", src_ss = "Social Security")
UL <- c(state = "State", county = "County", zip = "ZIP")

# data, loaded once per unit
DATA_ <- new.env()
getu <- function(u) { if (is.null(DATA_[[u]])) DATA_[[u]] <- list(U = readRDS(file.path(DD, sprintf("units_%s.rds", u))), C = readRDS(file.path(DD, sprintf("controls_%s.rds", u))),
                                                                   O = setkey(readRDS(file.path(DD, sprintf("outcomes_%s.rds", u))), oid))
  DATA_[[u]] }
oids_for <- function(unit, outcome) switch(outcome, classes = if (unit == "zip") paste0("ret_z", 1:6) else paste0("ret_c", 2:8),
                                           sources = paste0("src_", c("inc", "agi", "wages", "int", "div", "cg", "bus", "pscorp", "pens", "ss")), outcome)

# one specification: event study and pooled coefficient for every outcome in the set
CACHE <- new.env()
run_spec <- function(s) {
  key <- paste(unlist(s), collapse = "|"); if (!is.null(CACHE[[key]])) return(CACHE[[key]])
  D <- getu(s$unit); U <- copy(D$U)
  if (!s$fltx) U <- U[fltx == FALSE]
  if (s$unit != "state" && s$cov10) U <- U[cov10 == TRUE]
  if (s$unit != "state" && s$nocens) U <- U[nocens == TRUE]
  if (s$unit != "state" && s$border) U <- U[border == TRUE]
  if (s$age) U <- U[!is.na(a20_24)]
  if (s$inc) U <- U[!is.na(l_mean16)]
  if (s$fe == "ucy") U <- U[!is.na(cfips)]
  U[, T := get(s$treat)]
  rhs_c <- paste0(if (s$inc) sprintf(" + i(year, l_mean16, ref = %d)", REF) else "",
                  if (s$age) paste(sprintf(" + i(year, %s, ref = %d)", AGE, REF), collapse = "") else "",
                  if (s$wage != "none") paste0(" + ", s$wage) else "")
  fe <- c(uy = "id + year", usy = "id + statefips^year", ucy = "id + cfips^year")[[s$fe]]
  oids <- oids_for(s$unit, s$outcome)
  one <- function(o) {
    d <- merge(D$O[.(o), .(id, year, y)], U, by = "id")
    if (s$wage != "none") d <- merge(d, D$C[, c("id", "year", s$wage), with = FALSE], by = c("id", "year"))[!is.na(get(s$wage))]
    d[, post := as.integer(year >= 2018L)]
    if (nrow(d) < 50) return(NULL)
    m <- suppressWarnings(feols(as.formula(sprintf("y ~ i(year, T, ref = %d)%s | %s", REF, rhs_c, fe)), d, weights = ~w16, cluster = ~statefips, warn = FALSE))
    ct <- as.data.table(coeftable(m), keep.rownames = "t")[grepl(":T$", t), .(year = as.integer(sub("year::(\\d+):.*", "\\1", t)), b = Estimate, se = `Std. Error`)]
    pre <- tryCatch(suppressWarnings(wald(m, keep = "year::(201[1-5]|2017):T$", print = FALSE)), error = function(e) NULL)
    mp <- suppressWarnings(feols(as.formula(sprintf("y ~ T:post%s | %s", rhs_c, fe)), d, weights = ~w16, cluster = ~statefips, warn = FALSE))
    hasT <- "T:post" %in% names(coef(mp))
    wcoef <- if (s$wage != "none" && s$wage %in% names(coef(mp))) coef(mp)[[s$wage]] else NA_real_
    list(es = rbind(ct, data.table(year = REF, b = 0, se = 0))[order(year)][, oid := o],
         pl = data.table(oid = o, b = if (hasT) coef(mp)[["T:post"]] else NA_real_, se = if (hasT) se(mp)[["T:post"]] else NA_real_,
                         units = uniqueN(d$id), obs = nobs(mp), years = paste(range(d$year), collapse = "–"), pre_p = if (is.list(pre)) pre$p else NA_real_,
                         wage_coef = wcoef, ret16_share = 100 * sum(U[id %in% d$id, w16]) / sum(D$U[if (!s$fltx) fltx == FALSE else TRUE, w16]))) }
  res <- tryCatch(parallel::mclapply(oids, function(o) tryCatch(one(o), error = function(e) conditionMessage(e)), mc.cores = min(NCORE, length(oids))),
                  error = function(e) lapply(oids, function(o) tryCatch(one(o), error = function(e) conditionMessage(e))))
  err <- unlist(res[sapply(res, is.character)]); res <- res[sapply(res, is.list)]
  out <- list(es = rbindlist(lapply(res, `[[`, "es")), pl = rbindlist(lapply(res, `[[`, "pl")), err = err, units = nrow(U), oids = oids)
  CACHE[[key]] <- out; out }

# ---- UI ------------------------------------------------------------------------------------------------------------------------------
ui <- page_sidebar(
  title = "SALT cap: filers, people and income on the 2017–18 change in the state income tax rate",
  theme = bs_theme(version = 5, base_font = font_collection("system-ui", "sans-serif"), font_scale = 0.9),
  sidebar = sidebar(width = 360, open = "always",
    h6("Unit"),
    radioButtons("unit", NULL, c(State = "state", County = "county", "ZIP code" = "zip"), selected = "county", inline = TRUE),
    hr(), h6("Sample"),
    checkboxInput("fltx", "Include Florida and Texas", FALSE),
    conditionalPanel("input.unit != 'state'",
      checkboxInput("cov10", "Only counties whose ZIP-observed state and local income tax deduction is within 10% of the county total (TY2017–18)", FALSE),
      checkboxInput("nocens", "Only counties whose state and local income tax deduction is censored in no AGI class (TY2017–18)", FALSE),
      checkboxInput("border", "Only units bordering another state (within 1 km of a state line)", FALSE),
      conditionalPanel("input.unit == 'zip'", helpText("ZIPs inherit the coverage and censoring flags of their main county (HUD crosswalk); the border flag is the ZIP's own (its ZCTA)."))),
    hr(), h6("Outcome"),
    radioButtons("outcome", NULL, c("Returns (thousands)" = "ret_level", "Log returns" = "l_ret", "Log people" = "l_pers",
                                    "Log returns by AGI class" = "classes", "Log income by source" = "sources"), selected = "l_ret"),
    h6("Treatment"),
    radioButtons("treat", NULL, c("dN18: log change of the net-of-tax rate" = "dN18", "dtau18: change of the tax rate (pp)" = "dtau18")),
    hr(), h6("Controls"),
    uiOutput("fe_ui"),
    radioButtons("wage", "Wages at t (QCEW)", c(None = "none", "Log average pay" = "l_pay", "Pay growth (%)" = "dlog_pay")),
    checkboxInput("age", "2017 age shares × year", FALSE),
    checkboxInput("inc", "2016 log mean AGI per return × year", FALSE),
    hr(),
    actionButton("run", "Run", class = "btn-primary", width = "100%"),
    helpText("Weights: 2016 returns. SE clustered by state. Reference year 2016. Pre-test: Wald on 2011–15 and 2017.")
  ),
  card(full_screen = TRUE, card_header(textOutput("spec_title")), plotOutput("plot", height = "auto")),
  card(card_header("Pooled: treatment × (year ≥ 2018)"), tableOutput("pooled"), uiOutput("notes"),
       downloadButton("dl", "Download coefficients (csv)", class = "btn-sm"))
)

# ---- server ---------------------------------------------------------------------------------------------------------------------------
server <- function(input, output, session) {
  output$fe_ui <- renderUI({
    ch <- switch(input$unit, state = c("State and year" = "uy"), county = c("County and year" = "uy", "County and state × year" = "usy"),
                 zip = c("ZIP and year" = "uy", "ZIP and state × year" = "usy", "ZIP and county × year" = "ucy"))
    sel <- if (!is.null(isolate(input$fe)) && isolate(input$fe) %in% ch) isolate(input$fe) else "uy"
    radioButtons("fe", "Fixed effects", ch, selected = sel) })
  spec <- eventReactive(input$run, {
    list(unit = input$unit, fltx = input$fltx, cov10 = isTRUE(input$cov10), nocens = isTRUE(input$nocens), border = isTRUE(input$border), outcome = input$outcome, treat = input$treat,
         fe = if (is.null(input$fe)) "uy" else input$fe, wage = input$wage, age = input$age, inc = input$inc) }, ignoreNULL = FALSE)
  res <- reactive({ s <- spec(); if (s$unit == "state" && s$fe != "uy") s$fe <- "uy"
    withProgress(message = sprintf("Running %s regressions…", UL[[s$unit]]), value = 0.3, run_spec(s)) })
  title_txt <- reactive({ s <- spec()
    paste0(UL[[s$unit]], " · ", c(ret_level = "Returns (thousands)", l_ret = "Log returns", l_pers = "Log people", classes = "Log returns by AGI class", sources = "Log income by source")[[s$outcome]],
           " on ", if (s$treat == "dN18") "dN18" else "dtau18", " × year · FE: ", c(uy = "unit + year", usy = "unit + state × year", ucy = "unit + county × year")[[s$fe]],
           if (s$inc) " · + 2016 income × year" else "", if (s$age) " · + age shares × year" else "",
           if (s$wage != "none") paste0(" · + ", c(l_pay = "log pay", dlog_pay = "pay growth")[[s$wage]]) else "",
           if (s$fltx) " · with FL, TX" else " · without FL, TX", if (s$unit != "state" && s$cov10) " · coverage within 10%" else "",
           if (s$unit != "state" && s$nocens) " · no censoring" else "", if (s$unit != "state" && s$border) " · border units" else "") })
  output$spec_title <- renderText(title_txt())
  nfac <- reactive(length(res()$oids))
  ncolp <- reactive({ w <- session$clientData$output_plot_width; if (is.null(w) || w <= 0) w <- 900; max(1L, min(4L, nfac(), as.integer(w %/% 300))) })
  output$plot <- renderPlot({
    r <- res(); validate(need(nrow(r$es) > 0, paste("No estimates.", paste(r$err, collapse = " "))))
    g <- copy(r$es)[, `:=`(lo = b - 1.96 * se, hi = b + 1.96 * se, panel = factor(OL[oid], OL[r$oids]))]
    s <- spec()
    ylab <- if (s$treat == "dN18") (if (s$outcome == "ret_level") "Thousand returns per unit of dN18" else "Elasticity w.r.t. the net-of-tax rate") else
            (if (s$outcome == "ret_level") "Thousand returns per pp of dtau18" else "Change in log outcome per pp of dtau18")
    ggplot(g, aes(year, b)) + geom_hline(yintercept = 0, colour = "grey60") + geom_vline(xintercept = 2017.5, linetype = 2, colour = "grey50") +
      geom_errorbar(aes(ymin = lo, ymax = hi), width = 0, linewidth = 0.6, colour = "#2166ac") + geom_line(colour = "#2166ac", linewidth = 0.6) +
      geom_point(colour = "#2166ac", size = 1.8) + facet_wrap(~panel, ncol = ncolp(), scales = "free_y") +
      scale_x_continuous(breaks = seq(2012, 2022, 2L)) + labs(x = "Tax year", y = ylab) + theme_ptax(12)
  }, height = function() 120 + 280 * ceiling(nfac() / ncolp()))
  output$pooled <- renderTable({
    r <- res(); req(nrow(r$pl) > 0); p <- copy(r$pl)
    stars <- function(z) fifelse(abs(z) > 2.576, "***", fifelse(abs(z) > 1.96, "**", fifelse(abs(z) > 1.645, "*", "")))
    p[, .(Outcome = OL[oid], Coefficient = fifelse(is.na(b), "absorbed", sprintf("%+.3f%s", b, stars(b / se))), SE = sprintf("%.3f", se), Units = format(units, big.mark = ","),
          Obs = format(obs, big.mark = ","), Years = years, `2016 returns kept (%)` = sprintf("%.1f", ret16_share), `Pre-trend p` = sprintf("%.3f", pre_p),
          `Wage coef.` = fifelse(is.na(wage_coef), "", sprintf("%+.3f", wage_coef)))] }, striped = TRUE, spacing = "xs", align = "l")
  output$notes <- renderUI({ r <- res(); s <- spec()
    n <- c(if (s$unit == "zip" && s$outcome == "classes") "ZIP classes: ZIPs where the class and the class above have returns in all 12 years (collapsed cells sit in another class)." else NULL,
           if (s$unit != "zip" && s$outcome == "classes") "Classes $1–10k and $10–25k start in 2012 (2011 has one $1–25k class)." else NULL,
           if (s$unit == "zip" && s$fe == "ucy" && s$wage != "none") "County wages are absorbed by county × year FE." else NULL,
           if (s$unit == "state") "State level: only state and year FE; ZIP-coverage, censoring and border filters do not apply." else NULL,
           if (length(r$err)) paste("Errors:", paste(unique(r$err), collapse = "; ")) else NULL)
    if (length(n)) tags$ul(lapply(n, tags$li), style = "font-size: 0.85em; color: #555;") })
  output$dl <- downloadHandler(filename = function() "dashboard_coefficients.csv", content = function(f) {
    r <- res(); fwrite(rbind(r$pl[, .(type = "pooled", outcome = OL[oid], year = NA_integer_, b, se, units, obs, pre_p)],
                             r$es[, .(type = "event study", outcome = OL[oid], year, b, se, units = NA_integer_, obs = NA_integer_, pre_p = NA_real_)]), f) })
}

shinyApp(ui, server)
