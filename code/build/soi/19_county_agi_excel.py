# SOI county data by size of AGI, TY2011-2022, read from the per-state Excel files instead of the CSV (user, 2026-12-09):
# the Excel files mark items that SOI folded into another AGI class of the same county (fewer than 20 returns) with the
# number format "** "#,##0;...;"**" (the cell holds 0 and shows "**"); the CSV has a plain 0. Starred cells -> NA here,
# every other value (zeros included) as published. Starred cells that hold a value (a formatting slip, mostly IA 2015,
# AK 2021, NE 2014) keep the value; '.' cells (TX 2014-15) -> NA. The star does not say which class received the item, and items
# dropped because one return dominates a cell carry no mark (they are missing from the class and from all totals).
# Run from the repository root (the .xls files of 2011-2016 need xlrd):
#   uv run --with xlrd python code/build/soi/19_county_agi_excel.py
# Inputs: data/SOI/county_returns_w_agi_excel/{yy}incy{st}.xls(x), 51 states x 12 years, downloaded 2026-12-09 from
#   https://www.irs.gov/pub/irs-soi/ (missing files are downloaded); data/SOI/county_returns_w_agi/{yy}*agi.csv for the
#   variable names (Excel data columns are in the CSV's order after AGI_STUB) and the value check.
# Output: data/built/soi/county_agi_excel.csv.gz: year, statefips, state, countyfips (0 = state block), name (county or
#   state), agi_stub (0 = the block's total row; 1-8, 2011: 1-7, as in the CSV), stars_unreliable (1 = IA 2015, AK 2021,
#   NE 2014, TX 2021, whose stars are misplaced), then the CSV variables (union over years,
#   NA where a year lacks the item or the cell is starred). Checks: output/build/soi/19_county_agi_excel.txt.
import csv, glob, gzip, re, sys, urllib.request, zipfile, collections
import xml.etree.ElementTree as ET
from pathlib import Path
import xlrd

SRC = Path("data/SOI/county_returns_w_agi_excel"); CSV = Path("data/SOI/county_returns_w_agi")
OUT = Path("data/built/soi/county_agi_excel.csv.gz"); LOG = Path("output/build/soi/19_county_agi_excel.txt")
YEARS = range(2011, 2023)
# state files whose stars are misplaced (found in the checks, 2026-12-09); their rows get stars_unreliable = 1 (user)
UNRELIABLE = {(2015, "IA"), (2021, "AK"), (2014, "NE"), (2021, "TX")}
STATES = "al ak az ar ca co ct de dc fl ga hi id il in ia ks ky la me md ma mi mn ms mo mt ne nv nh nj nm ny nc nd oh ok or pa ri sc sd tn tx ut vt va wa wv wi wy".split()
NS = "{http://schemas.openxmlformats.org/spreadsheetml/2006/main}"
def is_star(fmt): return fmt is not None and '"**' in fmt          # the SOI disclosure format; not the "* " fill of accounting formats

def fname(y, st): return f"{y % 100:02d}incy{st}.{'xls' if y <= 2016 else 'xlsx'}"

def download():
    SRC.mkdir(parents=True, exist_ok=True)
    for y in YEARS:
        for st in STATES:
            f = SRC / fname(y, st)
            if f.exists() and f.stat().st_size > 0: continue
            req = urllib.request.Request("https://www.irs.gov/pub/irs-soi/" + f.name, headers={"User-Agent": "Mozilla/5.0"})
            f.write_bytes(urllib.request.urlopen(req).read())

def read_xls(f):
    """Rows of (value, starred) for columns 0.., via xlrd with formatting info."""
    b = xlrd.open_workbook(str(f), formatting_info=True); sh = b.sheet_by_index(0)
    fmt = {k: v.format_str for k, v in b.format_map.items()}
    out = []
    for r in range(sh.nrows):
        row = []
        for c in range(sh.ncols):
            v = sh.cell_value(r, c)
            row.append((v if v != "" else None, is_star(fmt.get(b.xf_list[sh.cell_xf_index(r, c)].format_key))))
        out.append(row)
    return out

def col2n(s):
    n = 0
    for ch in s: n = n * 26 + ord(ch) - 64
    return n - 1

def read_xlsx(f):
    z = zipfile.ZipFile(f)
    st = ET.fromstring(z.read("xl/styles.xml"))
    nf = st.find(NS + "numFmts")
    fmts = {int(e.get("numFmtId")): e.get("formatCode") for e in nf} if nf is not None else {}
    star_s = {i for i, x in enumerate(st.find(NS + "cellXfs")) if is_star(fmts.get(int(x.get("numFmtId"))))}
    ss = [''.join(t.itertext()) for t in ET.fromstring(z.read("xl/sharedStrings.xml"))] if "xl/sharedStrings.xml" in z.namelist() else []
    grid = collections.defaultdict(dict); nc = 0
    for c in ET.fromstring(z.read("xl/worksheets/sheet1.xml")).iter(NS + "c"):
        col, row = re.match(r"([A-Z]+)(\d+)", c.get("r")).groups(); t = c.get("t")
        if t == "inlineStr": v = ''.join(c.find(NS + "is").itertext())
        else:
            e = c.find(NS + "v"); v = e.text if e is not None else None
            if v is not None:
                if t == "s": v = ss[int(v)]
                elif t not in ("str", "e", "b"): v = float(v)
        j = col2n(col); nc = max(nc, j + 1)
        grid[int(row) - 1][j] = (v, int(c.get("s", 0)) in star_s)
    return [[grid[r].get(j, (None, False)) for j in range(nc)] for r in range(max(grid) + 1)]

def fnum(v):
    if isinstance(v, float): return v
    try: return float(str(v).replace(",", "").strip())
    except (TypeError, ValueError): return None

def read_year(y, ab2fips):
    """Data rows of all state files of year y: (state, statefips, county, name, agi_stub, cells); agi_stub by class label."""
    recs = []; classes = []; frozen = False; cnt = collections.Counter()
    for st in STATES:
        f = SRC / fname(y, st)
        g = read_xls(f) if f.suffix == ".xls" else read_xlsx(f)
        sf = ab2fips[st.upper()]; cty = None; name = None
        for row in g[6:]:
            lab = row[1][0] if len(row) > 1 else None
            if lab is None or str(lab).strip() == "": continue
            lab = re.sub(r"\s+", " ", str(lab)).strip(); fips = fnum(row[0][0])
            if lab.startswith("$") or lab.startswith("Under"):               # AGI class row
                if lab not in classes:
                    if not frozen: classes.append(lab)                          # the first block defines the classes
                    else: raise SystemExit(f"{f}: unknown class label {lab}")
                if cty is None or (fips is not None and int(fips) != cty): raise SystemExit(f"{f}: class row {lab} outside its county block")
                if fips is None: cnt["class_rows_without_fips"] += 1
                stub = classes.index(lab) + 1
            else:                                                               # total row of a state or county block
                if fips is None: continue                                       # footnotes
                frozen = frozen or bool(classes)
                cty, name, stub = int(fips), lab, 0
            recs.append((st.upper(), sf, cty, name, stub, row[2:]))
    return recs, classes, cnt

def main():
    download()
    log = []; allvars = []; out_rows = []
    for y in YEARS:
        csvf = sorted(glob.glob(str(CSV / f"{y % 100:02d}*agi.csv")))[0]
        with open(csvf, newline="", encoding="latin-1") as fh:
            rd = csv.reader(fh); hdr = [h.strip().upper() for h in next(rd)]
            names = hdr[hdr.index("AGI_STUB") + 1:]
            ref = {}; ab2fips = {}
            for r in rd:
                d = dict(zip(hdr, r)); ab2fips[d["STATE"]] = int(d["STATEFIPS"])
                ref[(int(d["STATEFIPS"]), int(d["COUNTYFIPS"]), int(d["AGI_STUB"]))] = [fnum(d[n]) for n in names]
        for n in names:
            if n not in allvars: allvars.append(n)
        k = len(names)
        recs, classes, cnt = read_year(y, ab2fips)
        # nothing numeric right of the k data columns
        extra = sum(1 for r in recs for v, _ in r[5][k:] if fnum(v) is not None)
        if extra: raise SystemExit(f"{y}: {extra} numeric cells beyond the {k} CSV variables")
        # column mapping Excel column j -> CSV variable: the CSV order unless the values say otherwise (2011)
        samp = [r for r in recs if r[4] > 0 and (r[1], r[2], r[4]) in ref]
        samp = samp[::max(1, len(samp) // 1500)]
        def score(j, n):
            ok = tot = 0
            for r in samp:
                v, s = r[5][j] if j < len(r[5]) else (None, False); x = fnum(v)
                if s or x is None or x == 0: continue
                c = ref[(r[1], r[2], r[4])][n]; tot += 1; ok += c is not None and abs(x - c) <= 0.5
            return ok / tot if tot else 1.0
        cmap = list(range(k))
        if min(score(j, j) for j in range(k)) < 0.98:
            cmap = []
            for j in range(k):
                sc = [score(j, n) for n in range(k)]; best = max(range(k), key=lambda n: (sc[n], n == j))
                cmap.append(best)
            if sorted(cmap) != list(range(k)): raise SystemExit(f"{y}: Excel columns do not map one-to-one onto the CSV variables")
        moved = sum(1 for j in range(k) if cmap[j] != j)
        # values: starred zero -> NA; starred nonzero kept (counted); '.' -> NA (counted); everything else as published
        star_by = collections.Counter(); zero_by = collections.Counter(); mism = []; seen = set()
        for (st, sf, cty, name, stub, cells) in recs:
            vals = [None] * k
            for j in range(k):
                v, s = cells[j] if j < len(cells) else (None, False); x = fnum(v); n = cmap[j]
                if s:
                    cnt["starred"] += 1
                    if x not in (None, 0.0): cnt["starred_nonzero"] += 1; cnt["starred_nonzero_" + st] += 1; vals[n] = x
                    else:
                        if stub > 0 and cty != 0: star_by[names[n]] += 1
                        vals[n] = None
                else:
                    if x is None and v is not None: cnt["text_cells"] += 1; cnt["text_" + str(v).strip()[:10] + "_" + st] += 1
                    if x == 0 and stub > 0 and cty != 0: zero_by[names[n]] += 1
                    vals[n] = x
            cnt["rows"] += 1; cnt["rows_total" if stub == 0 else "rows_class"] += 1
            if stub > 0:
                key = (sf, cty, stub); d = ref.get(key)
                if key in seen: raise SystemExit(f"{y}: duplicate row {key}")
                seen.add(key)
                if d is None: cnt["rows_not_in_csv"] += 1; continue
                for j in range(k):
                    n = cmap[j]; c = d[n]; x = vals[n]; v, s = cells[j] if j < len(cells) else (None, False)
                    cnt["cells_compared"] += 1
                    if x is None:
                        if s and c not in (0.0, None): cnt["starred_csv_" + ("0.0001" if c == 0.0001 else "other")] += 1
                        if not s and c not in (0.0, None): cnt["text_csv_nonzero"] += 1
                    elif c is None or abs(x - c) > 0.5:
                        cnt["mismatch"] += 1
                        if len(mism) < 10: mism.append(f"    {st} {cty:03d} stub {stub} {names[n]}: excel {x} csv {c}")
            out_rows.append((y, sf, st, cty, name, stub, dict(zip(names, vals))))
        missing = [key for key in ref if key not in seen]
        log.append(f"{y}: {k} variables ({moved} Excel columns in another order than the CSV, matched by value); rows {cnt['rows']} "
                   f"({cnt['rows_total']} total rows, {cnt['rows_class']} class rows; class rows without FIPS code {cnt['class_rows_without_fips']}); "
                   f"{len(classes)} classes ({' | '.join(classes)})")
        log.append(f"  vs CSV: class rows {cnt['rows_class'] - cnt['rows_not_in_csv']} matched, {cnt['rows_not_in_csv']} not in the CSV, "
                   f"{len(missing)} CSV rows not in the Excel files {missing[:5]}; cells compared {cnt['cells_compared']}, value mismatches "
                   f"{cnt['mismatch']}; starred cells where the CSV is 0.0001 {cnt['starred_csv_0.0001']}, other nonzero {cnt['starred_csv_other']}; "
                   f"text cells where the CSV is nonzero {cnt['text_csv_nonzero']}")
        log.extend(mism)
        sn = ", ".join(f"{kk[16:]} {v}" for kk, v in cnt.items() if kk.startswith("starred_nonzero_"))
        tx = ", ".join(f"'{kk[5:]}' {v}" for kk, v in cnt.items() if kk.startswith("text_") and kk not in ("text_cells", "text_csv_nonzero"))
        log.append(f"  starred cells {cnt['starred']}; of them holding a nonzero value (kept) {cnt['starred_nonzero']} ({sn}); "
                   f"unstarred text cells (-> NA) {cnt['text_cells']} ({tx})")
        keyv = [v for v in ["N1", "MARS2", "N2", "NUMDEP", "ELDERLY", "A00100", "A00200", "A00300", "A00600", "A01000", "A01750",
                            "A02300", "A18425", "A18460"] if v in names]
        log.append("  county class rows, starred zero (NA) / plain zero: " + ", ".join(f"{v} {star_by[v]}/{zero_by[v]}" for v in keyv))
        print(f"{y} done", file=sys.stderr)
    OUT.parent.mkdir(parents=True, exist_ok=True)
    def fmt(x): return "NA" if x is None else (int(x) if x == int(x) else x)
    with gzip.open(OUT, "wt", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["year", "statefips", "state", "countyfips", "name", "agi_stub", "stars_unreliable"] + allvars)
        for (y, sf, st, cty, name, stub, vals) in out_rows:
            w.writerow([y, sf, st, cty, name, stub, int((y, st) in UNRELIABLE)] + [fmt(vals.get(v)) for v in allvars])
    LOG.parent.mkdir(parents=True, exist_ok=True)
    LOG.write_text("SOI county x AGI class from the state Excel files (19_county_agi_excel.py)\n"
                   "starred zero = 0 in the '**' number format (folded into another class of the county) -> NA; starred cells holding "
                   "a value keep it; '.' (TX 2014-15) -> NA; plain zeros kept.\nStars are unreliable in a few files: IA 2015 (stars on 5,879 "
                   "nonzero cells, too few on zeros), AK 2021 (1,121 nonzero starred), NE 2014 (449 nonzero counts starred), TX 2021 "
                   "(26 empty classes, N1 = 0, without star).\n\n"
                   + "\n".join(log) + f"\n\nwrote {OUT}: {len(out_rows)} rows x {7 + len(allvars)} columns; stars_unreliable = 1 in "
                   f"{sum((r[0], r[2]) in UNRELIABLE for r in out_rows)} rows ({', '.join(f'{st} {y}' for y, st in sorted(UNRELIABLE))})\n")
    print(LOG.read_text())

if __name__ == "__main__":
    main()
