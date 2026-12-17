---
date: 2026-12-17
title: The Florida / Texas TY2017 jump is concentrated in the counties hit by Harvey and Irma
question: Is the TY2017 jump in Florida and Texas returns (2026-12-09-fl-tx-ty2017-return-jump) the hurricanes, and what do the state results look like without the hit counties?
status: current
code: property_taxes 24a8483 (branch claude/state-1997-hurricane-counties, merged into main with this entry)
tags: SOI, county, state, Florida, Texas, hurricane, FEMA, itemisation, data anomaly, $200k+
---

## Answer
Mostly. Follows up the open question of 2026-12-09-fl-tx-ty2017-return-jump. In TY2017 the counties FEMA designated for individual
assistance after Harvey (41 Texas counties) and Irma (49 Florida counties) gain returns, itemisers and zero / negative-AGI returns far
faster than the rest of their state or the country; the rest of Florida and Texas still grows somewhat faster than the US. The Texas
hit counties dip in TY2016 and both hit groups lag in TY2018, consistent with part of the spike being TY2016 extended returns filed
under the postponed deadline (deadlines on or after 23 Aug / 4 Sep 2017, including TY2016 returns on extension due 16 Oct 2017,
moved to 31 Jan 2018; SOI counts returns by processing year). Taking the hit counties out removes most of the 2016-17 step in the
state regressions; the result then tracks the version without Florida and Texas.

| TY2016 -> TY2017 | FL hit | FL other | TX hit | TX other | rest of US |
|---|---|---|---|---|---|
| Itemisers, % of returns | 24.3 -> 26.6 | 19.3 -> 19.7 | 25.9 -> 30.0 | 23.5 -> 24.5 | 31.5 -> 31.9 |
| Growth: all returns / itemisers | 5.4 / 14.6 | 2.0 / 4.4 | 5.1 / 19.8 | 2.5 / 6.4 | 1.3 / 2.3 |
| Growth: AGI under $1 / $1-10k | 11.3 / 0.8 | 1.3 / -1.8 | 18.3 / 1.5 | -0.8 / -1.7 | -4.0 / -2.9 |
| Growth of returns TY2016 / TY2018 | 0.4 / 0.4 | 0.4 / 1.1 | -2.3 / -0.5 | 0.6 / 1.6 | 0.1 / 0.6 |

| State event study, no controls, 2017 = 0 | (a) HT2 all states | (b) HT2 without FL, TX | (c) county files without hit counties |
|---|---|---|---|
| Log $200k+ returns: 2016 / 2022 | -3.78 / 8.56 | -0.88 / 10.67 | -1.23 / 10.64 |
| Log $200k+ AGI: 2016 / 2022 | -6.05 / 12.79 | 1.79 / 15.42 | -0.29 / 14.78 |
| Pooled 2011-2022: $200k+ returns / AGI | 5.92 / 8.31 | 6.89 / 9.11 | 6.87 / 8.56 |
| $200k+ share of returns (pp per 1%): 2022 | -0.25 | -0.32 | -0.24 |

![Itemisers and low-AGI returns by hurricane exposure](67_hurricane_county_shares.png)
![State event studies with and without the hurricane counties](68_state_es_hit_counties.png)

## How
- **Outline:** `OpenFEMA DisasterDeclarationsSummaries DR-4332-TX, DR-4337-FL (ihProgramDeclared) -> hit counties -> SOI county files TY2011-2022: pooled group shares; state totals minus hit counties -> state event studies next to Historic Table 2`.
- **Choices:** hit = individual assistance (the other 18 FL and 12 TX declared counties got public assistance only); hurricane counties
  of other states stay in the rest; shares pooled over counties (return-weighted); AGI under $1 = class 1, $1-10k = class 2 (from
  TY2012); (c) = each state's county-file total row minus its hit counties (none starred), weights = remaining 2016 returns (FL keeps
  0.67m of 9.67m, TX 8.53m of 12.12m); all three regressions ref 2017, state + year FE, SE by state; (a), (b) as 66.
- **Inputs:** `data/external/fema/dds_4332_4337.json` (downloaded 2026-12-17, script 67 refetches it if missing),
  `data/built/soi/county_agi_excel.csv.gz`, `data/built/soi/ht2_state_bins.csv`, `data/built/dashboard/units_state.rds`; not in git.
- **Scripts:** `code/designs/acs_itemizer/67_hurricane_county_shares.R`, `68_state_es_hit_counties.R`.
- **Check:** 49 FL and 41 TX hit counties; TX hit itemisers +19.8% in TY2017; (c) $200k+ returns 2022 +10.64 (1.06).

## Open
The rest of Florida and Texas still shows a smaller TY2017 jump (+2.0%, +2.5% vs +1.3%); the deadline postponement covered all of
Florida (as recalled, not checked), so part of it may be the same timing effect. Not checked: returns by filing month or SOI
processing-year detail.
