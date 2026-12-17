# build/geo: state borders, border assignment of parcels and tracts, drive-time neighbours

Run in order (all read the 1% parcel panel `data/built/corelogic/parcel_1pct/` and TIGER files cached by `tigris`):

| Script | Writes |
|---|---|
| `01_border_distance.R` | distance of each 1% parcel to the nearest shared state border |
| `02_border_pair_buffers.R` | `data/built/geo/border20_sides.geojson`: 20-mile buffers per (state, neighbour) side |
| `03_border_parcels_1pct.R` | `border_parcels_1pct.parquet`, `sample_clips_1pct.parquet` |
| `04_tract_drive_neighbours.R` | tract medians vs tracts reachable by car (`data/external/csds_ttm/`) → `output/build/geo/tract_drive_differences_*.csv` and maps |
| `05_iv_tract_data.R` | `iv_tract.parquet`: tract medians, SEDA district scores, ACS 2017 covariates |
| `06_tract_border_side.R` | `iv_tract_side.rds`: nearest ranked border pair, high/low side (median of tract medians within 20 mi), near (< 10 mi). Reads `iv_tract_nb.rds`, which `designs/border_iv/01` writes |
| `07_tract_side_ownstate.R` | `iv_tract_side_ownstate.rds`: the own-state nearest-line assignment (60,982 tracts, 90 pairs), plus school-district coverage checks |
| `08_zcta_school_district.R` | `zcta_district_area.csv`: ZCTA (cb 2020) × school district (unified + elementary, cb 2019) area shares, for carrying SOI ZIP measures to districts (68,689 pieces; 33,316 ZCTAs, 12,762 districts) |
| `09_county_population.R` | `data/built/geo/county_population.csv`: county population (July 1), 2010-2020 from Census estimates vintage 2020 (old Connecticut counties), 2021-2023 from vintage 2023 (Connecticut planning regions); raw files in `data/external/census_popest/` (downloaded 2026-12-09) |
| `10_county_demographics_2017.R` | `data/built/geo/county_demographics_2017.csv`: county population shares (%) on July 1, 2017 by age (0–19, 20–24, 25–34, 35–44, 45–54, 55–64, 65–74, 75+), female, race / ethnicity (non-Hispanic white, Black, Asian, Hispanic, other), Census estimates vintage 2020 county characteristics; Valdez-Cordova AK rebuilt from its 2019 successors; raw file in `data/external/census_popest/cc_est2020/` (downloaded 2026-12-10) |
| `11_zcta_age_2017.R` | `data/built/geo/zcta_age_2017.csv`: ZCTA population shares by age (0-19 … 75+), ACS 2013-17 table B01001 via the Census API (key in `CENSUS_API_KEY`); raw table cached in `data/external/acs/acs5_2017_zcta_b01001.csv` |
| `12_state_border_units.R` | `data/built/geo/state_border_units.csv`: counties and ZCTAs (TIGER cb 2020 500k) within 200 m / 1 km of a shared land boundary between two states (the lines of `designs/border_parcel/00_points.R`, `border_points/lines.rds`), with the state pairs within 1 km; 1,143 of 3,143 counties and 3,921 of 33,791 ZCTAs within 1 km |

`iv_tract_side.rds` is the input of every border design (`designs/border_rd`, `border_iv`, `district_border`).
