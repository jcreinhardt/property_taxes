---
date: 2026-12-09
title: The move-and-purchase dataset — CoreLogic deeds linked to CL mortgages, HMDA and Data Axle families (Bouchet)
question: Build a unified dataset of everybody who moved and bought a home with the move, combining CoreLogic deeds and mortgages, HMDA and Data Axle; is it on Bouchet?
status: current
code: property_taxes f98c440 + uncommitted scripts on branch claude/corelogic-address-fields-2fbe0d (not committed, not pushed)
tags: dataset, CoreLogic, HMDA, Data Axle, mortgages, moves, linkage, SALT cap
---

## Answer
Yes: table `linked` in `/nfs/roberts/project/pi_johng/jr2728/ptax_link/link.duckdb` on **Bouchet** (project space, not home).
One row per priced arm's-length CoreLogic deed 2012–2024, **81.0M deeds**, with the first CL mortgage recorded with the deed,
the HMDA loan record, the Data Axle primary family at the address after the sale, and that family's earlier address.

| share of the 81.0M deeds with | |
|---|---|
| CL purchase mortgage | 63.6% |
| HMDA loan record | 43.2% |
| Data Axle primary family in a file 0–24 months after the sale | 65.6% (2012–22 70–76%; 2023 25%; 2024 none, files end 2023-06) |
| … whose surnames include a buyer surname ("tracked") | 51.0% |
| past address (earlier Data Axle address, or buyer mailing address if different) | 49.9% |
| HMDA and tracked / HMDA and past address | 31.9% / 22.1% (residential individual buyers 29.5%) |

HMDA side: 65–73% of HMDA first-lien purchase originations are linked in every year 2012–24 (2018–24: 67.6, 69.9, 67.9, 66.7,
70.3, 70.5, 67.6%). Validation: CL and HMDA loan type agree for 98% of lender-confirmed links vs 62% for rejected candidates.

Repeat appearances: deed, mortgage and HMDA ids are each unique. 7.3% of the 38.1M tracked families appear on more than one deed
(2.21M families buy different parcels more than a year apart — real repeat buyers; 0.28M buy several parcels the same day;
0.14M have duplicate deed records of one sale). 317k families sit at 2+ parcels in the same Data Axle file (693k deeds): parcels
sharing an address key, a linkage artefact to drop or resolve.

## How
- **Outline:** SOM `ownertransfer` (priced arm's-length, 2012–24) → first mortgage by composite id → HMDA LAR (tract × year × amount
  bin, lender crosswalk, staged tie-breaks) → parquet → Bouchet; Bouchet deed address / tax-roll address → Data Axle primary family
  (files 0–24 months after the sale) → surname match → earlier address of the family or its persons → `linked`.
- **Choices:**
  - Deed universe: `primary_category_code = 'A'`, not interfamily, `sale_amount > 0`, sale year 2012–24; `resid` (pic 10/11/21/22) and `indiv` (buyer 1 not corporate) are flags, not filters.
  - CL mortgage: `left(mortgage_composite_transaction_id, 18) = owner_transfer_composite_transaction_id`, first by sequence number; `mamt_all` = all mortgages recorded with the deed.
  - HMDA: first lien, originated, purchase; candidates in any tract the parcel has on any roll, origination or recording year, amount inside the HMDA bin ($1k rounding to 2017, $10k bins from 2018); lender crosswalk learned from single-candidate loans (≥ 20 loans and ≥ 10% share, per pre/post-2018 regime); stages L/U → R (rate within 0.0051) → V (price in property-value bin) → C (CLTV within 0.5 pt), a filter skipped if it leaves no candidate; each stage uses only unused HMDA records, 1:1.
  - Data Axle: address key `hash(zip5, upper(trim(street)), upper(trim(house)))`; round 1 deed address, round 2 tax-roll situs; unit must match if the deed has one, else exactly one primary family in the building; earliest file whose primary family carries a buyer surname (hashed surnames 1–5 vs buyer 1–2), else the earliest file; the truncated 2022 annual file is replaced by the quarterly rebuild.
  - Past address: latest earlier Data Axle address at another building by family id or any person id (files 2006–23); else the buyer mailing address if it differs from the property (`origin_src` 'DA' / 'mail').
- **Inputs:** `corelogic_public.db` (SOM, read-only), HMDA LAR 2012–22 in `/gpfs/project/gpl_realestate/reverse_mortgages/raw_data/hmda/`, 2023–24 in SOM `~/property_taxes/data/hmda/` (downloaded; not in git); `corelogic.db` on Bouchet (read-only); `~/ptax_explore/samples/da_annual_2022_from_quarters/` (Bouchet).
- **Scripts:** `code/build/corelogic/som/o_hmda_purch.sql`, `o_cl_hmda_link.sql` (+ `.sbatch`), `o_cl_hmda_export.sql`; `code/build/dataaxle/o_da_cl_link.sql`, `o_linked.sql`; run order and copy step in `code/build/dataaxle/README.md`. Checks: `code/validation/linked/repeat_buyers.sql`. Running notes: `text/data_exploration/dataaxle.md` §4.55, §4.58.
- **Check:** `linked` has 81,010,425 rows, all distinct `did`; 51,534,079 mortgage ids and 35,004,017 HMDA ids, all distinct; HMDA first-lien purchase linked share 2019 = 69.9%.

## Open
- CT from 2022: HMDA uses planning-region county codes, so the CT link rate falls from 82% to 59%; fix not done.
- Drop or resolve the 317k same-file multi-parcel families before using family histories.
- LLMA (SOM) covers only 24–56% of CL purchase first liens and ends in 2022 (§4.55); no LLMA link built.
- Step 4's full move history per family (beyond the one earlier address) is not yet extracted.
