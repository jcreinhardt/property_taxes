# build/soi: IRS Statistics of Income into `data/database.db`

Imports the public SOI tables into the local DuckDB file `data/database.db` (tables `returns_state`, `returns_county`,
`returns_county_agi`, `returns_zipcode`, `returns_zipcode_agi`, `migration_state`, `migration_county`, plus the HUD
ZIP-to-county crosswalk). Run in order, from the repository root:

| Script | Reads | Writes |
|---|---|---|
| `01_importing_state_returns.R` | `data/SOI/state_returns/` | `returns_state` |
| `02_importing_county_returns.R` | `data/SOI/county_returns/` | `returns_county` |
| `03_importing_county_returns_w_agi.R` | `data/SOI/county_returns_w_agi/` | `returns_county_agi` (county × AGI stub; 2016 state rows carry `COUNTYFIPS` "0", later years "000") |
| `04_importing_hud_zip_to_county.R` | `data/hud/zip_to_county/` | `hud_zip_county` |
| `05_importing_zipcode_returns.R`, `06_importing_zipcode_returns_w_agi.R` | `data/SOI/zipcode_returns*/` | `returns_zipcode*` (counts < 20 are zero in the source) |
| `07_importing_state_migration.R`, `08_importing_county_migration.R` | `data/SOI/migration_*/` | `migration_state`, `migration_county` (dyads < 20 suppressed) |
| `10_state_dyads_panel.R` | `data/SOI/migration_state/stateoutflow1112-2122.csv` | `data/built/soi/state_dyads.csv`: origin × destination × file (returns, exemptions, AGI); both year labels (`y1` = Diop & Green's, `y2` = ours) |
| `11_state_salt_panel.R` | `data/SOI/state_returns/11in54cm.xlsx`, `12-22*.csv` | `data/built/exposure/soi_state_salt_panel.csv`: state × TY2011–22 returns, itemizers, AGI, SALT income / real estate / total deductions |
| `14_ht2_bins.py` (Python: the 1997-2003 files are Excel 4; `uv run --with xlrd --with openpyxl python code/build/soi/14_ht2_bins.py`) | `data/SOI/state_returns/` TY1997-2023 (all layouts below) | `data/built/soi/ht2_state_bins.csv`: area (states, DC, US, other areas, PR 2018+) × TY × AGI class: class bounds, returns, joint returns, AGI, wages, taxable interest, ordinary dividends, net capital gain, taxable IRA and pensions (2018: one item), unemployment, taxable Social Security, state and local income tax deduction, exemptions, dependents, individuals, elderly returns (60+), 2018+ SALT items; checks that classes add to All returns and the US total to the areas (2003 has no US block: summed) |
| `15_filing_status_by_income.R` | `ht2_state_bins.csv` (US) | `output/build/soi/figures/15_filing_status_{raw,smooth}.{png,pdf}`: joint vs non-joint share of returns by AGI, one panel per TY 1997-2023, raw (a step per class) and linear in AGI between class means; `output/build/soi/15_filing_status_smooth.csv` |
| `16_dpln_fit.R` | `ht2_state_bins.csv` | `data/built/soi/dpln_fits.csv`, `dpln_points.csv`: double Pareto lognormal AGI distribution per state × TY, fitted to class counts and class mean AGI (minimum distance); 15 points per class (conditional means of equal-probability slices, moved to average the SOI class mean) |
| `17_soi_taxsim_rates.R` | `ht2_state_bins.csv`, `dpln_points.csv` | post-itemisation state income tax rates by state × TY 1997-2023 from TAXSIM on synthetic SOI returns (filing status, income shares, dependants and, from 2015, ages interpolated in AGI between class means; dependants imputed 2001-2008, 2019-2023): `data/built/soi/soi_taxsim_rates.csv` (atr, offset, tau, no-ages variant), `soi_taxsim_bins.csv`, `taxsim_soi_cache.csv.gz`; checks in `output/build/soi/17_soi_taxsim_rates.txt` |
| `18_county_flows_migpuma.R` | `data/SOI/migration_county/countyoutflow1112-2021.csv`, `data/external/puma_rel/2010_Census_Tract_to_2010_PUMA.txt`, `data/built/acs/puma_migpuma_2010.csv` | `data/built/soi/migpuma_flows_soi.csv`: SOI county-to-county flows (listed pairs only: ≥ 10 returns in files 1112-1213, ≥ 20 from 1314; absent, suppressed or missing = 0) summed to the 982 2010 migration PUMAs (counties nest in them; post-2010 county codes mapped to their predecessors), year 2012-2021 = second file year × orig × dest: returns, individuals, AGI, listed county pairs |
| `19_county_agi_excel.py` (Python: `uv run --with xlrd python code/build/soi/19_county_agi_excel.py`) | `data/SOI/county_returns_w_agi_excel/{yy}incy{st}.xls(x)`, 51 states × TY2011-2022 (downloaded 2026-12-09 from https://www.irs.gov/pub/irs-soi/; the script fetches missing files), the `county_returns_w_agi/` CSVs for variable names and a value check | `data/built/soi/county_agi_excel.csv.gz`: county (and state) × AGI class (agi_stub 0 = total row) × TY, all CSV variables; cells SOI folded into another class of the county (fewer than 20 returns; `**` number format in the Excel files, 0 in the CSV) are NA, unstarred zeros kept; starred cells holding a value keep it, `.` cells (TX 2014-15) are NA; 2011 Excel columns are in another order than the CSV (matched by value); stars are unreliable in IA 2015, AK 2021, NE 2014 and TX 2021 (column `stars_unreliable` = 1; see the checks); items dropped because one return dominates a cell are unmarked and missing from all totals; all non-NA values of the income, filing-status and SALT columns equal the CSV; checks in `output/build/soi/19_county_agi_excel.txt` |
| `20_county_bins.R` | `county_agi_excel.csv.gz` (19) | `data/built/soi/county_bins.csv`: county × TY2011-2022 × AGI bin (classes with AGI > 0): bounds, returns, AGI, joint / elderly / dependants / exemptions-or-individuals per return, income shares of AGI, allocated SALT deduction amounts. Folds (NA in 19) go to the receiver found by walking down to the nearest published class > 0 (up if a published 0 comes first; `validation/soi/01`): folded returns merge the bin with its receiver; other items are pooled over the folded class and its receiver; items folded into the under-$1 class get 0; when the under-$1 class is folded up, the receiving bin's mean is not used (`mean_ok` = 0) and its AGI in the pooling is returns × the class midpoint (published AGI can be ≤ 0); checks in `output/build/soi/20_county_bins.txt` |
| `21_county_dpln_fit.R` | `county_bins.csv` | `data/built/soi/county_dpln_fits.csv`, `county_dpln_points.csv.gz`: dPlN per county × TY as in 16 (shares conditional on the lowest bin's lower bound; bins with `mean_ok` = 0 enter with their share only; points moved to the SOI mean only when it lies inside the bin); 15 points per bin; parallel (`NCORE`, default 8); checks in `output/build/soi/21_county_dpln_fit.txt` |
| `22_county_taxsim_rates.R` | `county_bins.csv`, `county_dpln_points.csv.gz`, `soi_taxsim_rates.csv` (check) | post-itemisation state income tax rates by county × TY 2011-2022 as in 17 (offset = federal MTR × deducted state and local income tax, 2018+ capped share): `data/built/soi/county_taxsim_rates.csv` (atr, offset, tau, no-ages variants, returns, AGI, bins, stars_unreliable), `county_taxsim_bins.csv`; TAXSIM one call per state × year in parallel workers, per-chunk results in `county_taxsim_chunks/` (`RESUME=1` reuses them); checks against the state rates in `output/build/soi/22_county_taxsim_rates.txt` |
| `12_zipcode_composition.R` | ZIP-year composition from the raw SOI ZIP files 2011-2022: returns, individuals (N2), dependents (NUMDEP, 2012-18), filing status (MARS1/2/4, 2012+), elderly returns (2015-18) and the per-return ratios → `data/built/soi/zip_composition.csv` |
| `13_state_controls.R` | `data/external/bea/SAINC1*, SAGDP1*` (apps.bea.gov), `data/external/fhfa/hpi_at_state.csv`, `data/external/bls/laus_state_annual.csv` (BLS API v1) | `data/built/exposure/state_controls.csv`: Diop & Green (2026) Table A.1 state × year controls 2011–22 (ln per-capita income, ln population, HPI and % change, unemployment, real GDP growth, no-income-tax / no-sales-tax) |

**Historic Table 2, TY1996-2010** (downloaded 2026-12-01 from https://www.irs.gov/pub/irs-soi/, the "Total file, all
states" of each year; 1997-2010 read by `14_ht2_bins.py`, the 1996 PDF by no script), in `data/SOI/state_returns/`:

| Files | Format | AGI size classes |
|---|---|---|
| `96in54cm.pdf` | PDF only (178 pages) | not checked |
| `97in54cm.xls`-`01in54cm.xls` | Excel 4 (BIFF4, one sheet, a block of rows per state): readxl/libxls cannot open them, Python `xlrd` can | 12: breakeven/loss, $0-10k, 10-20k, 20-30k, 30-50k, 50-75k, 75-100k, 100-150k, 150-200k, 200-500k, 500k-1m, 1m+ |
| `02in54cm.xls` | Excel 4, as above | 7: < $20k, 20-30k, 30-50k, 50-75k, 75-100k, 100-200k, 200k+ |
| `03in54cm.xls` | Excel 4, as above | 6: < $30k, 30-50k, 50-75k, 75-100k, 100-200k, 200k+ |
| `04in54cm.xls`-`09in54cm.xls` | Excel 97-2003 (readxl opens them; items in rows, states x classes in columns) | 5: < $50k, 50-75k, 75-100k, 100-200k, 200k+ |
| `10in54cm.xls` | Excel 97-2003, as above | 9: < $1, 1-25k, 25-50k, 50-75k, 75-100k, 100-200k, 200-500k, 500k-1m, 1m+ |

Every Excel file has a "state and local income taxes" item. `11in54cm.xlsx` has the 9 classes of 2010; `12in54cmcsv.csv`
onward have the 10 classes of `designs/acs_itemizer/12` (< $1, 1-10k, 10-25k, 25-50k, 50-75k, 75-100k, 100-200k,
200-500k, 500k-1m, 1m+; checked by mean AGI per return in 2012, 2014, 2017).

`10` and `11` were removed on main on 2026-10-28 with `designs/exposure_did/16` and restored on 2026-11-02: `designs/exposure_did/17-19` read `state_dyads.csv` and `soi_state_salt_panel.csv`.

The exposure measures in `build/exposure/` and the SOI designs in `designs/exposure_did/08-09` read the DuckDB tables.
Scripts `10` (state-to-state dyad panel) and `11` (state SALT deductions panel, Historic Table 2) fed the Diop & Green
Table 7 replication (`notebook/2026-10-27-diop-green-table7-replication`) and were removed on 2026-10-28; recover them
from commit 73f3a8e.
