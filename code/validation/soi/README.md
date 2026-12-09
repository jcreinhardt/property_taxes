# validation/soi: checks on the SOI county data

| Script | What | Output |
|---|---|---|
| `01_fold_direction.R` | which neighbouring AGI class receives an item SOI folded away (fewer than 20 returns; starred, NA in `build/soi/19`) when both neighbours are positive: county-years with interior class k folded vs county-years with 20-40 item returns in k; excess item returns in classes k-2..k+2 over N1 x county take-up x the comparison counties' relative take-up (take-up from all classes, and from the classes outside k-1..k+1); 11 items, 2012-2022, files with unreliable stars dropped | `output/validation/soi/01_fold_direction.txt`, `01_fold_direction.csv`, `figures/01_fold_direction.{pdf,png}` |
| `02_county_vs_state_totals.R` | county files (`build/soi/19`, county totals) summed by state vs Historic Table 2 state totals (raw `data/SOI/state_returns`), every count and amount in both files, TY2012-2022, 50 states and DC: national and state-year shortfall, starred county cells, the county files' own state rows. Counts and the state rows match; amount shortfalls = unmarked dominance drops (interest 2.5%, capital gains 2.1%, dividends 1.3%, partnership / S-corp 0.4%, wages / AGI / total income < 0.1%, median over years) | `output/validation/soi/02_county_vs_state_totals.{txt,csv}`, `figures/02_county_vs_state_totals.{pdf,png}`, `figures/02_{pscorp,wages,interest,dividends,business,capgain,irapens,unemp,ss}_gap_by_state.{pdf,png}` (gap in $bn by state and year for each component of AGI, common y-axis, TY2017 dashed) |

Run after `code/build/soi/19_county_agi_excel.py`.
