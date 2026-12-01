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
| `12_zipcode_composition.R` | ZIP-year composition from the raw SOI ZIP files 2011-2022: returns, individuals (N2), dependents (NUMDEP, 2012-18), filing status (MARS1/2/4, 2012+), elderly returns (2015-18) and the per-return ratios → `data/built/soi/zip_composition.csv` |
| `13_state_controls.R` | `data/external/bea/SAINC1*, SAGDP1*` (apps.bea.gov), `data/external/fhfa/hpi_at_state.csv`, `data/external/bls/laus_state_annual.csv` (BLS API v1) | `data/built/exposure/state_controls.csv`: Diop & Green (2026) Table A.1 state × year controls 2011–22 (ln per-capita income, ln population, HPI and % change, unemployment, real GDP growth, no-income-tax / no-sales-tax) |

`10` and `11` were removed on main on 2026-10-28 with `designs/exposure_did/16` and restored on 2026-11-02: `designs/exposure_did/17-19` read `state_dyads.csv` and `soi_state_salt_panel.csv`.

The exposure measures in `build/exposure/` and the SOI designs in `designs/exposure_did/08-09` read the DuckDB tables.
Scripts `10` (state-to-state dyad panel) and `11` (state SALT deductions panel, Historic Table 2) fed the Diop & Green
Table 7 replication (`notebook/2026-10-27-diop-green-table7-replication`) and were removed on 2026-10-28; recover them
from commit 73f3a8e.
