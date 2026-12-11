# SOI ZIP code data by size of AGI, TY2011-2022, read from the per-state Excel files instead of the CSV (user, 2026-12-10: ZIP-level
# post-itemisation rates with the county procedure, which needs the fold marks): as 19_county_agi_excel.py for the county files.
# The Excel files mark items that SOI collapsed into another AGI class of the same ZIP (fewer than 20 returns) with the number
# format "** "#,##0;...;"**" (the cell holds 0 and shows "**"); the CSV has a plain 0, which cannot be told apart from an item
# dropped because the whole ZIP has fewer than 20 returns with it. Starred zero cells -> NA here; starred cells holding a value keep
# it (counted); unstarred text cells -> NA (counted); everything else as published.
# Layout: per ZIP a total row (ZIP code, blank label; the state block: ZIP 0, "Total") and six class rows ($1 under $25,000 ...
# $200,000 or more); data columns in the order of the CSV variables after AGI_STUB, checked by value against the CSV for every
# kept variable. File names {yy}zp{##}{st}.xls(x), ## = the state's position in alphabetical order of state names (AL 01 ... WY 51).
# Only the variables of the rate pipeline (build/soi/24-26) and a few counts for checks are kept (KEEP below).
# Run from the repository root (parallel over files; NPROC, default 8):
#   uv run --with xlrd --with pandas python code/build/soi/23_zip_agi_excel.py
# Inputs: data/SOI/zipcode_returns_w_agi_excel/{yy}zp{##}{st}.xls(x), 51 states x 12 years, downloaded 2026-12-10 from
#   https://www.irs.gov/pub/irs-soi/ (missing files are downloaded); data/SOI/zipcode_returns_w_agi/{yy}zpallagi.csv (variable
#   order and the value check).
# The IRS has no Excel file for Maryland 2011 (11zp21md.xls, 404): its CSV values are used without stars and flagged stars_unreliable.
# Outputs: data/built/soi/zip_agi_excel.csv.gz: year, statefips, state, zip (0 = state block, 99999 = other), agi_stub (0 = the
#   block's total row; 1-6), stars_unreliable (see FLAG), then KEEP (NA where a year lacks the item or the cell is starred);
#   data/built/soi/zip_agi_excel_files.csv (per state file: rows, starred cells, mismatches vs the CSV); per-file chunks in
#   data/built/soi/zip_agi_excel_chunks/ (with a .json of the file's statistics; both reused when present); checks in output/build/soi/23_zip_agi_excel.txt.
import csv, gzip, json, os, re, sys, urllib.request, urllib.error, zipfile, collections
import multiprocessing as mp
from concurrent.futures import ThreadPoolExecutor
import xml.etree.ElementTree as ET
from pathlib import Path
import xlrd
import pandas as pd

SRC = Path("data/SOI/zipcode_returns_w_agi_excel"); CSVD = Path("data/SOI/zipcode_returns_w_agi")
OUT = Path("data/built/soi/zip_agi_excel.csv.gz"); FST = Path("data/built/soi/zip_agi_excel_files.csv")
CH = Path("data/built/soi/zip_agi_excel_chunks"); LOG = Path("output/build/soi/23_zip_agi_excel.txt")
YEARS = [int(v) for v in os.environ["YEARS"].split(",")] if os.environ.get("YEARS") else list(range(2011, 2023))   # YEARS=2017,2018 for a subset
STATES = "al ak az ar ca co ct de dc fl ga hi id il in ia ks ky la me md ma mi mn ms mo mt ne nv nh nj nm ny nc nd oh ok or pa ri sc sd tn tx ut vt va wa wv wi wy".split()
KEEP = ["N1", "MARS2", "N2", "NUMDEP", "ELDERLY", "A00100", "N00200", "A00200", "N00300", "A00300", "N00600", "A00600", "N01000", "A01000",
        "A01400", "A01700", "A01750", "A02300", "N02500", "A02500", "N04470", "A04470", "N18425", "A18425", "N18450", "A18450", "N18500", "A18500",
        "N18800", "A18800", "N18460", "A18460"]
NS = "{http://schemas.openxmlformats.org/spreadsheetml/2006/main}"
def is_star(fmt): return fmt is not None and '"**' in fmt
def fname(y, st): return f"{y % 100:02d}zp{STATES.index(st) + 1:02d}{st}.{'xls' if y <= 2016 else 'xlsx'}"

def get(f):
    if f.exists() and f.stat().st_size > 0: return None
    req = urllib.request.Request("https://www.irs.gov/pub/irs-soi/" + f.name, headers={"User-Agent": "Mozilla/5.0"})
    try: data = urllib.request.urlopen(req, timeout=300).read()
    except urllib.error.HTTPError as e:
        if e.code == 404: return f.name
        raise
    tmp = f.with_suffix(f.suffix + ".part"); tmp.write_bytes(data); tmp.rename(f); return None

def download():
    """Missing files are downloaded; returns the names the IRS does not have (404: 11zp21md.xls, Maryland 2011)."""
    SRC.mkdir(parents=True, exist_ok=True)
    with ThreadPoolExecutor(6) as ex: return [m for m in ex.map(get, [SRC / fname(y, st) for y in YEARS for st in STATES]) if m]

def read_xls(f):
    b = xlrd.open_workbook(str(f), formatting_info=True); sh = b.sheet_by_index(0)
    fmt = {k: v.format_str for k, v in b.format_map.items()}; xf = b.xf_list
    return [[(sh.cell_value(r, c) if sh.cell_value(r, c) != "" else None, is_star(fmt.get(xf[sh.cell_xf_index(r, c)].format_key))) for c in range(sh.ncols)] for r in range(sh.nrows)]

def col2n(s):
    n = 0
    for ch in s: n = n * 26 + ord(ch) - 64
    return n - 1

def read_xlsx(f):
    z = zipfile.ZipFile(f); st = ET.fromstring(z.read("xl/styles.xml")); nf = st.find(NS + "numFmts")
    fmts = {int(e.get("numFmtId")): e.get("formatCode") for e in nf} if nf is not None else {}
    star_s = {i for i, x in enumerate(st.find(NS + "cellXfs")) if is_star(fmts.get(int(x.get("numFmtId"))))}
    ss = [''.join(t.itertext()) for t in ET.fromstring(z.read("xl/sharedStrings.xml"))] if "xl/sharedStrings.xml" in z.namelist() else []
    grid = collections.defaultdict(dict); nc = 0
    for _, c in ET.iterparse(z.open("xl/worksheets/sheet1.xml")):
        if c.tag != NS + "c": continue
        col, row = re.match(r"([A-Z]+)(\d+)", c.get("r")).groups(); t = c.get("t")
        if t == "inlineStr": v = ''.join(c.find(NS + "is").itertext())
        else:
            e = c.find(NS + "v"); v = e.text if e is not None else None
            if v is not None:
                if t == "s": v = ss[int(v)]
                elif t not in ("str", "e", "b"): v = float(v)
        j = col2n(col); nc = max(nc, j + 1); grid[int(row) - 1][j] = (v, int(c.get("s", 0)) in star_s); c.clear()
    return [[grid[r].get(j, (None, False)) for j in range(nc)] for r in range(max(grid) + 1)]

def fnum(v):
    if isinstance(v, float): return v
    try: return float(str(v).replace(",", "").strip())
    except (TypeError, ValueError): return None

def parse(f, classes):
    """Blocks of the state file: (zip, agi_stub, cells); agi_stub by class label (the first file of the year defines the classes)."""
    g = read_xls(f) if f.suffix == ".xls" else read_xlsx(f)
    recs = []; z = None; cnt = collections.Counter()
    for row in g[5:]:
        zv = fnum(row[0][0]) if row else None
        lab = row[1][0] if len(row) > 1 else None; lab = re.sub(r"\s+", " ", str(lab)).strip() if lab is not None else ""
        if zv is None: continue                                              # blank, header and footnote rows
        if lab.startswith("$"):
            if lab not in classes:
                if len(classes) < 6: classes.append(lab)
                else: raise SystemExit(f"{f}: unknown class label {lab}")
            if z is None or int(zv) != z: cnt["class_rows_outside_block"] += 1; continue      # malformed rows (e.g. OR 2015), skipped and counted
            stub = classes.index(lab) + 1
        else: z, stub = int(zv), 0
        recs.append((z, stub, row[2:]))
    return recs, cnt

def work(job):
    y, st, sf, cols, ref, classes = job
    chunk = CH / f"{y}_{st}.csv"; side = CH / f"{y}_{st}.json"
    if chunk.exists() and side.exists():                                     # parsed before: reuse the chunk and its statistics
        j = json.loads(side.read_text()); return y, st, sf, j["cnt"], j["mism"]
    if not (SRC / fname(y, st)).exists():                                   # no Excel file at the IRS: the CSV values, without stars
        with open(chunk, "w", newline="") as fh:
            w = csv.writer(fh); w.writerow(["zip", "agi_stub"] + list(cols))
            for (z, stub), d in sorted(ref.items()): w.writerow([z, stub] + ["" if d[v] != d[v] else (int(d[v]) if d[v] == int(d[v]) else d[v]) for v in cols])
        return y, st, sf, {"rows": len(ref), "rows_class": len(ref), "no_excel": 1}, []
    recs, cnt = parse(SRC / fname(y, st), list(classes))
    out = []; seen = set(); mism = []
    for (z, stub, cells) in recs:
        vals = {}
        for v_name, j in cols.items():
            v, s = cells[j] if j < len(cells) else (None, False); x = fnum(v)
            if s:
                cnt["starred"] += 1
                if x not in (None, 0.0): cnt["starred_nonzero"] += 1; cnt["starred_nonzero_" + v_name] += 1; vals[v_name] = x
                else: vals[v_name] = None; cnt["starred_zero_" + v_name] += (stub > 0 and z not in (0, 99999))
            else:
                if x is None and v is not None: cnt["text_cells"] += 1
                if x == 0 and stub > 0 and z not in (0, 99999): cnt["plain_zero_" + v_name] += 1
                vals[v_name] = x
        cnt["rows"] += 1; cnt["rows_class" if stub else "rows_total"] += 1
        if stub > 0 and z not in (0, 99999) and vals.get("N1") == 0: cnt["n1_zero_unstarred"] += 1
        if stub > 0:
            key = (z, stub)
            if key in seen: raise SystemExit(f"{y} {st}: duplicate row {key}")
            seen.add(key); d = ref.get(key)
            if d is None: cnt["rows_not_in_csv"] += 1
            else:
                for v_name in cols:
                    c = d[v_name]; x = vals[v_name]; cnt["cells_compared"] += 1
                    if x is None:
                        if c not in (0.0, None) and c == c: cnt["starred_csv_nonzero"] += 1
                    elif c is None or c != c or abs(x - c) > 0.5:
                        cnt["mismatch"] += 1
                        if len(mism) < 5: mism.append(f"    {st} {z} stub {stub} {v_name}: excel {x} csv {c}")
        out.append((z, stub, vals))
    cnt["csv_not_in_excel"] = sum(1 for k in ref if k not in seen)
    with open(chunk, "w", newline="") as fh:
        w = csv.writer(fh); w.writerow(["zip", "agi_stub"] + list(cols))
        for (z, stub, vals) in out: w.writerow([z, stub] + ["" if vals[v] is None else (int(vals[v]) if vals[v] == int(vals[v]) else vals[v]) for v in cols])
    side.write_text(json.dumps({"cnt": dict(cnt), "mism": mism}))
    return y, st, sf, dict(cnt), mism

def colmap(y, names, ref_all, ab2fips):
    """Excel column of each kept variable: the CSV position, checked by value on the Alabama file; searched if it fails."""
    recs, _ = parse(SRC / fname(y, "al"), [])
    sf = ab2fips["AL"]; samp = [r for r in recs if r[1] > 0 and (sf, r[0], r[1]) in ref_all][::3]
    def score(j, n):                                                        # share of comparable cells that match; 0 with fewer than 50 (an empty column must not win)
        ok = tot = 0
        for (z, stub, cells) in samp:
            v, s = cells[j] if j < len(cells) else (None, False); x = fnum(v)
            if s or x is None or x == 0: continue
            c = ref_all[(sf, z, stub)][n]; tot += 1; ok += c == c and abs(x - c) <= 0.5
        return ok / tot if tot >= 50 else 0.0
    cols = {}
    for v in KEEP:
        if v not in names: continue
        n = names.index(v); j = n
        if score(j, n) < 0.98:
            sc = [(score(jj, n), jj) for jj in range(len(names))]; best = max(sc)
            if best[0] < 0.98: raise SystemExit(f"{y}: no Excel column matches {v}")
            j = best[1]
        cols[v] = j
    return cols

def main():
    missing = download(); CH.mkdir(parents=True, exist_ok=True)
    nproc = int(os.environ.get("NPROC", "8")); log = []; fst = []
    for y in YEARS:
        csvf = CSVD / f"{y % 100:02d}zpallagi.csv"
        df = pd.read_csv(csvf, dtype={"STATE": str, "state": str}); df.columns = [c.upper() for c in df.columns]
        names = list(df.columns[list(df.columns).index("AGI_STUB") + 1:])
        ab2fips = dict(zip(df["STATE"], df["STATEFIPS"].astype(int)))
        keepn = [v for v in KEEP if v in names]
        ref_all = {(int(a), int(b), int(c)): r for a, b, c, r in zip(df["STATEFIPS"], df["ZIPCODE"], df["AGI_STUB"], df[names].astype(float).values.tolist())}
        cols = colmap(y, names, ref_all, ab2fips)
        moved = [v for v in cols if cols[v] != names.index(v)]
        classes = []; parse(SRC / fname(y, "al"), classes)
        jobs = []
        for st in STATES:
            sf = ab2fips[st.upper()]; sub = df[df["STATEFIPS"] == sf]
            ref = {(int(b), int(c)): dict(zip(keepn, r)) for b, c, r in zip(sub["ZIPCODE"], sub["AGI_STUB"], sub[keepn].astype(float).values.tolist())}
            jobs.append((y, st, sf, cols, ref, tuple(classes)))
        with mp.Pool(nproc) as pool: res = pool.map(work, jobs, chunksize=1)
        tot = collections.Counter(); mism = []
        for (yy, st, sf, cnt, mm) in res:
            tot.update(cnt); mism.extend(mm)
            fst.append({"year": yy, "state": st.upper(), "statefips": sf, **{k: cnt.get(k, 0) for k in ["rows", "rows_class", "rows_total", "starred", "starred_nonzero",
                        "starred_nonzero_N1", "starred_zero_N1", "n1_zero_unstarred", "text_cells", "rows_not_in_csv", "csv_not_in_excel", "cells_compared", "mismatch", "starred_csv_nonzero", "no_excel"]}})
        log.append(f"{y}: {len(cols)} kept variables (Excel column other than the CSV position: {moved or 'none'}); classes {' | '.join(classes)}")
        log.append(f"  rows {tot['rows']} ({tot['rows_total']} total rows, {tot['rows_class']} class rows); vs CSV: class rows not in the CSV {tot['rows_not_in_csv']}, "
                   f"CSV rows not in the Excel files {tot['csv_not_in_excel']}; cells compared {tot['cells_compared']}, mismatches {tot['mismatch']}, "
                   f"starred where the CSV is nonzero {tot['starred_csv_nonzero']}")
        log.append(f"  starred cells {tot['starred']} (holding a value, kept: {tot['starred_nonzero']}); unstarred text cells {tot['text_cells']}; ZIP class rows with "
                   f"N1 = 0 unstarred {tot['n1_zero_unstarred']}")
        log.append("  ZIP class rows, starred zero (NA) / plain zero: " + ", ".join(f"{v} {tot['starred_zero_' + v]}/{tot['plain_zero_' + v]}" for v in cols))
        log.extend(mism[:10]); print(f"{y} done", file=sys.stderr)
    F = pd.DataFrame(fst)
    # FLAG: a file's stars are unreliable when more than 1% of its starred cells hold a value or more than 1% of its ZIP class rows
    # with N1 = 0 carry no star
    F["stars_unreliable"] = ((F["starred_nonzero"] > 0.01 * F["starred"]) | (F["n1_zero_unstarred"] > 0.01 * (F["starred_zero_N1"] + F["n1_zero_unstarred"])) | (F["no_excel"] == 1)).astype(int)
    F.to_csv(FST, index=False)
    allv = [v for v in KEEP]
    with gzip.open(OUT, "wt", newline="") as fh:
        w = csv.writer(fh); w.writerow(["year", "statefips", "state", "zip", "agi_stub", "stars_unreliable"] + allv)
        for r in F.itertuples():
            with open(CH / f"{r.year}_{r.state.lower()}.csv", newline="") as ch:
                rd = csv.reader(ch); hdr = next(rd); ix = {v: i for i, v in enumerate(hdr)}
                for row in rd: w.writerow([r.year, r.statefips, r.state, row[0], row[1], r.stars_unreliable] + [(row[ix[v]] if row[ix[v]] != "" else "NA") if v in ix else "NA" for v in allv])
    LOG.parent.mkdir(parents=True, exist_ok=True)
    bad = F[F["stars_unreliable"] == 1]
    LOG.write_text("SOI ZIP x AGI class from the state Excel files (23_zip_agi_excel.py)\nstarred zero -> NA (collapsed into another class of the ZIP); starred cells "
                   "holding a value keep it; unstarred text -> NA; plain zeros kept.\n"
                   f"Files the IRS does not have (CSV values used, no stars, stars_unreliable = 1): {', '.join(missing) or 'none'}\n\n" + "\n".join(log) +
                   f"\n\nFiles with unreliable stars (> 1% of starred cells nonzero or > 1% of N1 = 0 ZIP class rows unstarred): {len(bad)}\n" +
                   bad[["year", "state", "starred", "starred_nonzero", "starred_zero_N1", "n1_zero_unstarred"]].to_string(index=False) + f"\n\nwrote {OUT}\n")
    print(LOG.read_text())

if __name__ == "__main__":
    main()
