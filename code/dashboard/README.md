# dashboard: interactive event studies of filers, people and income on the 2017-18 tax-rate change

A Shiny app (user, 2026-12-11): pick on the left the unit (state, county, ZIP), the sample (Florida and Texas in or out; counties
whose ZIP-observed itemized state and local income tax deduction is within 10% of the county total; counties whose deduction is
censored in no AGI class; units bordering another state, i.e. within 1 km of a shared state land boundary, `build/geo/12`), the outcome (returns in thousands, log returns, log people, log returns by AGI class, log income by
source), the treatment (dN18 or dtau18) and the controls (unit + year / state × year / county × year FE; QCEW wages at t; 2017 age
shares × year; 2016 log mean AGI × year). The right side shows the event study (2016 = 0, 95% CI, SE clustered by state, 2016-return
weights) and the pooled coefficient on treatment × (year ≥ 2018) with the pre-period Wald p-value; the coefficients download as csv.

| Script | What | Writes |
|---|---|---|
| `00_build_panels.R` | unit, control and outcome panels for state, county and ZIP from the county files (`build/soi/19`), ZIP files (`build/soi/27`, `zpallnoagi`), the rates (`build/soi/17`, `22`, `26`), age shares (`build/geo/10`, `11`), QCEW wages (`build/bls/01`), the HUD ZIP-county crosswalk, `output/validation/soi/04` (coverage flag) and `build/geo/12` (border flag); ~10 s | `data/built/dashboard/{units,controls,outcomes}_{state,county,zip}.rds` |
| `app.R` | the app; regressions run live (fixest) and are cached per specification; outcome sets (classes, sources) in parallel | — |

Run from the repository root (needs `data/`; in a worktree, a temporary symlink to the main checkout's `data/`):

```
Rscript code/dashboard/00_build_panels.R          # once, or after the inputs change
Rscript -e 'shiny::runApp("code/dashboard", port = 8765)'
```

Run time: county and state specifications take under a second; ZIP specifications 2-20 s (ten income sources with age and income
controls ~20 s). Definitions follow `designs/acs_itemizer/47`, `51`-`60`: ZIP classes keep ZIPs where the class and the class above
have returns in all 12 years; county and state classes $1-10k and $10-25k start in 2012; ZIPs take the coverage flags and the wages of
their main county but have their own border flag (their ZCTA; ZIPs without one are not border ZIPs); at the state level only state and year FE apply and the coverage and border filters do not.
