# SOI Historic Table 2 (individual income and tax data by state and size of AGI), TY1997-2023 -> one long panel of returns,
# joint returns and AGI by state x AGI class (user, 2026-12-01: filing-status shares by income for a TAXSIM-on-SOI rate).
# The 1997-2003 files are Excel 4 (BIFF4), which readxl cannot open, hence Python (xlrd); run from the repository root:
#   uv run --with xlrd --with openpyxl python code/build/soi/14_ht2_bins.py
# Layouts (data/SOI/state_returns/, see README): 1997-2003 a block of rows per state (items in rows, classes in columns);
# 2004-2011 a block of columns per state (All returns + classes), states in one to three horizontal bands; 2012-2023 flat
# (STATE, AGI_STUB). Class lower bounds are read from each header row ("Under", 20000, 30000, ...); the first class is
# open below (1997-2001: "breakeven and loss", AGI <= 0). TY1996 exists only as PDF and is not read.
# Items (amounts in thousands of dollars; NaN where a year lacks the item): returns, joint returns, AGI; income in AGI
# (2026-12-01, for the TAXSIM-on-SOI rates): wages, taxable interest, ordinary dividends, net capital gain, taxable IRA
# distributions, taxable pensions and annuities (2018: one combined item, A01750, kept as pensions), unemployment compensation, taxable Social Security; the state and local
# income tax deduction (A18425); counts: exemptions (2002-2017; N2 in 2012-17), dependent exemptions (1997-2000, 2009-2018),
# individuals (N2, 2018+), elderly returns (primary filer 60+, 2015+); 2018+ also the general sales tax, real estate tax and
# personal property tax deductions and the limited SALT deduction (A18450, A18500, A18800, A18460); sit_n = returns with the state
# and local income tax deduction (N18425; added 2026-12-17 for designs/acs_itemizer/66, every year).
# Output: data/built/soi/ht2_state_bins.csv: year, area (postal code; US = the file's United States total, in 2003, which has
# none, the sum of the states, DC and other areas; OA = other areas; PR = Puerto Rico, 2018+), bin (1 = lowest class), lo, hi
# (AGI bounds in dollars; -inf / inf open), then the items above (columns in FIELDS).
import csv, math, re, sys
from pathlib import Path
import xlrd, openpyxl

SRC = Path("data/SOI/state_returns"); OUT = Path("data/built/soi/ht2_state_bins.csv")
NAMES = {"ALABAMA": "AL", "ALASKA": "AK", "ARIZONA": "AZ", "ARKANSAS": "AR", "CALIFORNIA": "CA", "COLORADO": "CO", "CONNECTICUT": "CT",
         "DELAWARE": "DE", "DISTRICT OF COLUMBIA": "DC", "FLORIDA": "FL", "GEORGIA": "GA", "HAWAII": "HI", "IDAHO": "ID", "ILLINOIS": "IL",
         "INDIANA": "IN", "IOWA": "IA", "KANSAS": "KS", "KENTUCKY": "KY", "LOUISIANA": "LA", "MAINE": "ME", "MARYLAND": "MD",
         "MASSACHUSETTS": "MA", "MICHIGAN": "MI", "MINNESOTA": "MN", "MISSISSIPPI": "MS", "MISSOURI": "MO", "MONTANA": "MT", "NEBRASKA": "NE",
         "NEVADA": "NV", "NEW HAMPSHIRE": "NH", "NEW JERSEY": "NJ", "NEW MEXICO": "NM", "NEW YORK": "NY", "NORTH CAROLINA": "NC",
         "NORTH DAKOTA": "ND", "OHIO": "OH", "OKLAHOMA": "OK", "OREGON": "OR", "PENNSYLVANIA": "PA", "RHODE ISLAND": "RI",
         "SOUTH CAROLINA": "SC", "SOUTH DAKOTA": "SD", "TENNESSEE": "TN", "TEXAS": "TX", "UTAH": "UT", "VERMONT": "VT", "VIRGINIA": "VA",
         "WASHINGTON": "WA", "WEST VIRGINIA": "WV", "WISCONSIN": "WI", "WYOMING": "WY", "UNITED STATES": "US", "OTHER AREAS": "OA"}
FLAT_LO = [-math.inf, 1, 10e3, 25e3, 50e3, 75e3, 100e3, 200e3, 500e3, 1e6]                 # AGI_STUB 1-10, 2012-2023

def norm(v): return re.sub(r"\s+", " ", str(v if v is not None else "")).strip()
def area(v):
    n = re.sub(r"\[.*?\]", "", norm(v)).strip().upper()
    return NAMES.get(n)
def num(v):
    if isinstance(v, (int, float)): return float(v)
    s = norm(v).replace(",", "")
    try: return float(s)
    except ValueError: return math.nan
def lo_num(v):                                 # header cell -> lower bound: 50000.0, or "$1\nunder\n$25,000" (2011 xlsx) -> 1
    if isinstance(v, (int, float)): return float(v)
    m = re.match(r"\$?([\d,.]+)", norm(v)); return float(m.group(1).replace(",", "")) if m else math.nan
def bounds(lo_vals, n):                       # lower bounds of classes 2..n from the header -> (lo, hi) of classes 1..n
    lo = [-math.inf] + [0.0 if 0 < x < 1 else x for x in lo_vals]                 # 1997-2001: "$0.01 under $10,000" starts at 0
    assert len(lo) == n and all(a < b for a, b in zip(lo, lo[1:])), (lo_vals, n)
    return list(zip(lo, lo[1:] + [math.inf]))

class Grid:                                   # uniform cell access for xls and xlsx
    def __init__(self, f):
        if f.suffix == ".xls":
            s = xlrd.open_workbook(f).sheet_by_index(0); self.rows = [s.row_values(r) for r in range(s.nrows)]
        else:
            ws = openpyxl.load_workbook(f, read_only=True, data_only=True).worksheets[0]; self.rows = [list(r) for r in ws.iter_rows(values_only=True)]
        w = max(len(r) for r in self.rows); self.rows = [r + [None] * (w - len(r)) for r in self.rows]
    def lab(self, r, c=0): return norm(self.rows[r][c])

def item_row(g, start, stop, pat):
    for r in range(start, stop):
        if re.match(pat, g.lab(r), re.I): return r
    raise ValueError(f"no row {pat} in {start}-{stop}")

ITEMS = {"returns": r"^(number of returns|returns count)$", "joint": r"^(number of joint returns|joint returns count)$",
         "agi": r"^(adjusted gross income \(agi\)|agi amount)"}                                     # value in the label row, required
COUNTS = {"exemptions": r"^number of exemptions$", "dependents": r"^(dependent exemptions count|number of dependent exemptions)$"}   # optional
AMOUNTS = {"wages": r"^salaries and wages", "interest": r"^taxable interest", "dividends": r"^(dividends|ordinary dividends)",
           "capgain": r"^net capital gain", "ira": r"^taxable (ira|individual retirement arrangements)", "pensions": r"^(taxable pensions|pensions and annuities)",
           "unemp": r"^unemployment compensation", "ss": r"^(taxable social security|social security benefits in agi)",
           "sit": r"^state and local income tax(es)?(?!\s*refunds)"}                                 # value in the next "Amount" row
FLAT = {"wages": "A00200", "interest": "A00300", "dividends": "A00600", "capgain": "A01000", "ira": "A01400", "pensions": "A01700", "unemp": "A02300",
        "ss": "A02500", "sit": "A18425", "sit_n": "N18425", "dependents": "NUMDEP", "elderly": "ELDERLY", "salestax": "A18450", "retax": "A18500", "pptax": "A18800", "salt_lim": "A18460"}
FIELDS = ["year", "area", "bin", "lo", "hi", "returns", "joint", "agi", *AMOUNTS, "exemptions", "dependents", "individuals", "elderly", "salestax", "retax", "pptax", "salt_lim", "sit_n"]

def lab0(g, r): return re.sub(r"\s*\[\d+\]", "", g.lab(r))
def find(g, start, stop, pat):
    return next((r for r in range(start, stop) if re.match(pat, lab0(g, r), re.I)), None)
def rows_of(g, start, stop):                  # item -> row holding its values (None if absent)
    rr = {k: item_row(g, start, stop, p) for k, p in ITEMS.items()}
    rr.update({k: find(g, start, stop, p) for k, p in COUNTS.items()})
    for k, p in AMOUNTS.items():
        r = find(g, start, stop, p)
        rr[k] = None if r is None else next((q for q in range(r + 1, r + 4) if lab0(g, q).lower() == "amount"), None)
        assert r is None or rr[k] is not None, (k, r)
        if k == "sit":                       # returns with the deduction: the label row ("...: Number") or the next "Number..." row (1997-2001)
            rr["sit_n"] = None if r is None else (r if re.search(r"number$", lab0(g, r), re.I) else
                                                 next((q for q in range(r + 1, r + 4) if re.match(r"^number", lab0(g, q), re.I)), None))
            assert r is None or rr["sit_n"] is not None, ("sit_n", r)
    return rr
def vals(g, rr, col):
    return {k: (num(g.rows[r][col]) if r is not None else math.nan) for k, r in rr.items()}

def row_blocks(g, year):                     # 1997-2003
    starts = [r for r in range(len(g.rows)) if re.match(ITEMS["returns"], g.lab(r), re.I) and any(area(g.rows[k][0]) for k in range(max(r - 6, 0), r))]
    out = []
    for i, r0 in enumerate(starts):
        a = next(area(g.rows[k][0]) for k in range(r0 - 1, r0 - 7, -1) if area(g.rows[k][0]))
        stop = starts[i + 1] if i + 1 < len(starts) else len(g.rows)
        hdr = next(k for k in range(r0 - 1, -1, -1) if re.match(r"^(breakeven|under)", g.lab(k, 2), re.I))   # nearest header row with the lower bounds
        ncol = max(c for c in range(2, len(g.rows[r0])) if not math.isnan(num(g.rows[r0][c]))) - 1
        lo_vals = [num(v) for v in g.rows[hdr][3:2 + ncol]]
        b = bounds(lo_vals, ncol); rr = rows_of(g, r0, stop)
        tot = num(g.rows[rr["returns"]][1])
        for j, (lo, hi) in enumerate(b):
            out.append(dict(year=year, area=a, bin=j + 1, lo=lo, hi=hi, **vals(g, rr, 2 + j), total=tot))
    return out

def col_blocks(g, year):                      # 2004-2011
    hdrs = [r for r in range(len(g.rows)) if any(g.lab(r, c) == "All returns" for c in range(len(g.rows[r])))]
    out = []
    for i, h in enumerate(hdrs):
        cols = [c for c in range(len(g.rows[h])) if g.lab(h, c) == "All returns"]; w = cols[1] - cols[0] if len(cols) > 1 else None
        nr = next(k for k in range(h - 1, -1, -1) if sum(1 for c in cols if area(g.rows[k][c])) > len(cols) // 2)
        stop = hdrs[i + 1] if i + 1 < len(hdrs) else len(g.rows)
        rr = rows_of(g, h + 1, stop)
        for c in cols:
            a = area(g.rows[nr][c])
            if a is None: continue
            w = w or len(g.rows[h]) - c
            lo_vals = next(v for hh in (h, h + 1, h + 2) for v in [[lo_num(g.rows[hh][k]) for k in range(c + 2, c + w)]] if not any(map(math.isnan, v)))   # 2011: one row below
            b = bounds(lo_vals, w - 1)
            for j, (lo, hi) in enumerate(b):
                out.append(dict(year=year, area=a, bin=j + 1, lo=lo, hi=hi, **vals(g, rr, c + 1 + j), total=num(g.rows[rr["returns"]][c])))
    return out

def flat(f, year):                            # 2012-2023
    if f.suffix == ".xlsx":
        ws = openpyxl.load_workbook(f, read_only=True, data_only=True).worksheets[0]; it = ws.iter_rows(values_only=True); head = next([norm(v).upper() for v in r] for r in it if any(norm(v).upper() == "STATE" for v in r))   # 2013: blank rows on top
        rows = [dict(zip(head, r)) for r in it]
    else:
        with open(f, newline="", encoding="latin-1") as fh: rows = [{k.upper(): v for k, v in r.items()} for r in csv.DictReader(fh)]
    tot = {norm(r["STATE"]): num(r["N1"]) for r in rows if num(r["AGI_STUB"]) == 0}
    out = []
    for r in rows:
        s = int(num(r["AGI_STUB"]));
        if s < 1: continue
        a = norm(r["STATE"]); lo = FLAT_LO[s - 1]; hi = FLAT_LO[s] if s < 10 else math.inf
        n2 = num(r["N2"]); it = {k: num(r.get(v)) for k, v in FLAT.items()}
        if math.isnan(it["pensions"]) and r.get("A01750") is not None:               # 2018 combines IRA, pensions and annuities (A01750)
            it["pensions"], it["ira"] = num(r["A01750"]), 0.0
        out.append(dict(year=year, area=a, bin=s, lo=lo, hi=hi, returns=num(r["N1"]), joint=num(r["MARS2"]), agi=num(r["A00100"]),
                        **it, exemptions=n2 if year <= 2017 else math.nan, individuals=n2 if year >= 2018 else math.nan, total=tot.get(a, math.nan)))
    return out

FILES = {**{y: f"{y % 100:02d}in54cm.xls" for y in range(1997, 2011)}, 2011: "11in54cm.xlsx", 2012: "12in54cmcsv.csv", 2013: "13in54cmcsv.xlsx",
         **{y: f"{y % 100:02d}in54cmcsv.csv" for y in range(2014, 2018)}, 2018: "18in55cmagi.csv", **{y: f"{y % 100:02d}in55cmcsv.csv" for y in range(2019, 2024)}}
rows = []
for y, fn in sorted(FILES.items()):
    f = SRC / fn
    x = flat(f, y) if y >= 2012 else (row_blocks(Grid(f), y) if y <= 2003 else col_blocks(Grid(f), y))
    if not any(r["area"] == "US" for r in x):                                  # 2003 has no United States block: sum of the states, DC and other areas
        for j in sorted({r["bin"] for r in x}):
            xs = [r for r in x if r["bin"] == j]
            x.append(dict(year=y, area="US", bin=j, lo=xs[0]["lo"], hi=xs[0]["hi"], **{k: sum(r.get(k, math.nan) for r in xs) for k in FIELDS[5:]}, total=sum(r["total"] for r in xs)))
        print(f"{y}: no United States block, US = sum of {len({r['area'] for r in x}) - 1} areas")
    areas = sorted({r["area"] for r in x}); nb = max(r["bin"] for r in x)
    allsum = sum(r["returns"] for r in x if r["area"] != "US")
    # checks: 50 states + DC (+ US, OA); classes add up to the All-returns column
    gap = {}
    for a in areas:
        s = sum(r["returns"] for r in x if r["area"] == a); t = next(r["total"] for r in x if r["area"] == a)
        gap[a] = abs(s - t) / t if t and not math.isnan(t) else math.nan
    st = [a for a in areas if a in set(NAMES.values()) - {"US", "OA"}]                 # 2018+ files also carry PR
    us = sum(r["returns"] for r in x if r["area"] == "US"); s51 = sum(r["returns"] for r in x if r["area"] in st)
    print(f"{y} {fn:18s} areas {len(areas)} ({' '.join(sorted(set(areas) - set(st)))}) classes {nb} | US returns {us/1e6:7.2f}m, sum 51 {s51/1e6:7.2f}m | "
          f"US - sum of areas {(us - allsum) / us:+.4f} | max |classes - All| / All {max(v for v in gap.values() if not math.isnan(v)):.4f} | joint share US {sum(r['joint'] for r in x if r['area']=='US')/us:.3f}")
    assert len(st) == 51, st
    U = [r for r in x if r["area"] == "US"]; A = sum(r["agi"] for r in U)
    def sh(k): v = sum(r.get(k, math.nan) for r in U); return f"{v / A:.3f}" if not math.isnan(v) else "  -  "
    def pr(k): v = sum(r.get(k, math.nan) for r in U); return f"{v / us:.2f}" if not math.isnan(v) else "  - "
    print(f"     US shares of AGI: wages {sh('wages')} int {sh('interest')} div {sh('dividends')} cg {sh('capgain')} ira {sh('ira')} pens {sh('pensions')} "
          f"unemp {sh('unemp')} ss {sh('ss')} sit {sh('sit')} | per return: exemptions {pr('exemptions')} dependents {pr('dependents')} individuals {pr('individuals')} elderly {pr('elderly')}")
    rows += x
OUT.parent.mkdir(parents=True, exist_ok=True)
with open(OUT, "w", newline="") as fh:
    w = csv.DictWriter(fh, fieldnames=FIELDS); w.writeheader()
    for r in rows: w.writerow({k: r.get(k, math.nan) for k in FIELDS})
print(f"wrote {OUT} ({len(rows)} rows)")
