# build/bls: BLS county wage data

| Script | Writes |
|---|---|
| `01_qcew_county_wages.R` | `data/built/bls/qcew_county_wages.csv`: county × year 2010-2022 QCEW annual averages (total covered, all industries, by place of work): employment, total wages, average annual pay and its year-on-year log growth (%); raw files in `data/external/bls/qcew/` (2014-2022 from the open-data API, 2010-2013 annual single files; downloaded 2026-12-10, the script downloads missing files) |
