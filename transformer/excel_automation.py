"""
╔══════════════════════════════════════════════════════════════════════════╗
║           SALE FILE PROCESSOR  –  Production Version                    ║
╠══════════════════════════════════════════════════════════════════════════╣
║  RAW SALE FILES : .../Raw Extract/IMPORT/SALE/                          ║
║                   (8100_SALE.xlsx, 9060_SALE.xlsx, 9070_SALE.xlsx …)   ║
║  MAPPING FILE   : .../DATA/Sale_Data_v14_-Copy.xlsb                     ║
║    Sheet "Mapping"  → SS Code | Our Field | SS Field                    ║
║    Sheet "Customer" → SS Code | Client Cust Name | Our Cust Name        ║
║    Sheet "SS Code"  → Code | SS Name | short name | STATE               ║
║  FINAL OUTPUT   : .../OUTPUT/SALE_CONSOLIDATED.xlsx                     ║
║    19 columns exactly matching SD_SALES_STOCK format                    ║
╠══════════════════════════════════════════════════════════════════════════╣
║  INSTALL:  pip install pandas openpyxl pyxlsb xlrd                      ║
║  RUN    :  python sale_processor.py                                      ║
╚══════════════════════════════════════════════════════════════════════════╝
"""

import re
import sys
from pathlib import Path

import pandas as pd
from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
from openpyxl.utils import get_column_letter

# ══════════════════════════════════════════════════════════════════════════
#  ① CONFIGURE YOUR PATHS
# ══════════════════════════════════════════════════════════════════════════

SALE_FOLDER  = Path(r"C:\Users\prabhakaranp\Downloads\TO Prabha\TO Prabha\Raw Extract\IMPORT\SALE")
MAPPING_FILE = Path(r"C:\Users\prabhakaranp\Downloads\TO Prabha\TO Prabha\DATA\Sale Data v14.-Copy.xlsb")
OUTPUT_FOLDER = Path(r"C:\Users\prabhakaranp\Downloads\TO Prabha\TO Prabha\OUTPUT")
OUTPUT_FILE  = OUTPUT_FOLDER / "SALE_CONSOLIDATED.xlsx"

# ══════════════════════════════════════════════════════════════════════════
#  ② 19 FINAL OUTPUT COLUMNS  (exact match to SD_SALES_STOCK)
# ══════════════════════════════════════════════════════════════════════════

FINAL_COLS = [
    "BILLNO",            #  1  ← BillDocNo
    "BillType",          #  2
    "BillDate",          #  3
    "SDCODE",            #  4  ← filled from SS Code sheet
    "MaterialCode",      #  5
    "MaterialDesc",      #  6
    "Divison",           #  7  ← note: typo kept from SD_SALES_STOCK
    "BatchNo",           #  8
    "CustomerCode",      #  9
    "CustomerName",      # 10  ← enriched from Customer sheet
    "MaterialPTSPrice",  # 11
    "MaterialSaleQty",   # 12
    "PrimaryOffQty",     # 13
    "AddlOfferQty",      # 14
    "VALUE",             # 15  ← SalesGLValue
    "REMARKS",           # 16
    "SLOC",              # 17  ← SDLoc
    "SHORT NAME",        # 18  ← from SS Code sheet
    "SDNAME",            # 19  ← from SS Code sheet
]

# "Our Field" from Mapping sheet  →  final column name
OUR_FIELD_MAP = {
    "BillDocNo":        "BILLNO",
    "BillType":         "BillType",
    "BillDate":         "BillDate",
    "SDLoc":            "SLOC",
    "MaterialCode":     "MaterialCode",
    "MaterialDesc":     "MaterialDesc",
    "Division":         "Divison",
    "BatchNo":          "BatchNo",
    "CustomerCode":     "CustomerCode",
    "CustomerName":     "CustomerName",
    "MaterialPTSPrice": "MaterialPTSPrice",
    "MaterialSaleQty":  "MaterialSaleQty",
    "PrimaryOffQty":    "PrimaryOffQty",
    "AddlOfferQty":     "AddlOfferQty",
    "SalesGLValue":     "VALUE",
    "Remarks":          "REMARKS",
}

SUPPORTED = {".xlsx", ".xls", ".xlsm", ".csv"}

# ══════════════════════════════════════════════════════════════════════════
#  ③ HELPERS
# ══════════════════════════════════════════════════════════════════════════

def norm(text: str) -> str:
    """Lowercase, remove specials, collapse spaces for fuzzy matching."""
    t = re.sub(r"[^a-z0-9 ]", " ", str(text).lower().strip())
    return re.sub(r"\s+", " ", t).strip()


def extract_ssno(stem: str) -> str | None:
    """
    Pull 4-digit SSNO from filename stem.
    Skips temp files starting with ~$ or __.
    Examples:
        8100_SALE  →  '8100'
        __8100_SALE → None   (temp file)
        9060_SALE  →  '9060'
    """
    if stem.startswith(("~$", "__")):
        return None
    candidates = re.findall(r"(\d{4})(?!\d)", stem)
    for m in reversed(candidates):
        val = int(m)
        if 1000 <= val <= 9999 and not m.startswith("177"):
            return m
    return None


def read_xlsb(path: Path, sheet: str) -> pd.DataFrame:
    return pd.read_excel(path, sheet_name=sheet, engine="pyxlsb", dtype=str)


# ══════════════════════════════════════════════════════════════════════════
#  ④ LOAD ALL REFERENCE TABLES FROM MAPPING FILE
# ══════════════════════════════════════════════════════════════════════════

def load_col_mapping(path: Path) -> dict[str, dict[str, str]]:
    """
    Sheet "Mapping":  SS Code | Our Field | SS Field
    Returns { ssno : { norm(ss_field) → final_col } }
    """
    df = read_xlsb(path, "Mapping")
    df.columns = [c.strip() for c in df.columns]

    result: dict[str, dict[str, str]] = {}
    for _, row in df.iterrows():
        ssno    = str(row.get("SS Code", "")).strip()
        our_fld = str(row.get("Our Field", "")).strip()
        ss_fld  = str(row.get("SS Field", "")).strip()

        if any(v in ("nan", "") for v in (ssno, our_fld, ss_fld)):
            continue

        final_col = OUR_FIELD_MAP.get(our_fld)
        if final_col:
            result.setdefault(ssno, {})[norm(ss_fld)] = final_col

    total = sum(len(v) for v in result.values())
    print(f"[MAP]  {len(result)} SSNOs loaded  |  {total} column rules total")
    return result


def load_customer_lookup(path: Path) -> dict[str, str]:
    """
    Sheet "Customer":  SS Code | Client Cust Name | Our Cust Name
    Returns { norm('ssno|client_name') → our_cust_name }
    """
    df = read_xlsb(path, "Customer")
    df.columns = [c.strip() for c in df.columns]

    lookup: dict[str, str] = {}
    for _, row in df.iterrows():
        ssno      = str(row.get("SS Code", "")).strip()
        client_nm = str(row.get("Client Cust Name", "")).strip()
        our_nm    = str(row.get("Our Cust Name", "")).strip()
        if any(v in ("nan", "") for v in (ssno, client_nm, our_nm)):
            continue
        lookup[norm(f"{ssno}|{client_nm}")] = our_nm

    print(f"[CUST] Customer lookup: {len(lookup):,} entries")
    return lookup


def load_ss_lookup(path: Path) -> dict[str, dict]:
    """
    Sheet "SS Code":  Code | SS Name | short name | STATE
    Returns { ssno : {'name': ..., 'short': ..., 'state': ...} }
    """
    df = read_xlsb(path, "SS Code")
    df.columns = [c.strip() for c in df.columns]

    lookup: dict[str, dict] = {}
    for _, row in df.iterrows():
        code = str(row.get("Code", "")).strip()
        if code in ("nan", ""):
            continue
        lookup[code] = {
            "name":  str(row.get("SS Name", "")).strip(),
            "short": str(row.get("short name", "")).strip(),
            "state": str(row.get("STATE", "")).strip(),
        }

    print(f"[SSCD] SS Code lookup: {len(lookup)} distributors")
    return lookup


# ══════════════════════════════════════════════════════════════════════════
#  ⑤ READ ONE SALE FILE
# ══════════════════════════════════════════════════════════════════════════

def find_header_row(df_raw: pd.DataFrame, col_map: dict[str, str]) -> int:
    """Scan rows; return the one with the most matching SS Field names."""
    known = set(col_map.keys())
    best_row, best_score = 0, 0
    for i, row in df_raw.iterrows():
        score = sum(norm(str(v)) in known for v in row if pd.notna(v))
        if score > best_score:
            best_score, best_row = score, int(i)
        if score >= 3:
            break
    return best_row


def read_sale_file(path: Path, col_map: dict[str, str]) -> pd.DataFrame:
    suffix = path.suffix.lower()
    try:
        if suffix == ".csv":
            raw = pd.read_csv(path, header=None, dtype=str, encoding="utf-8-sig")
        else:
            raw = pd.read_excel(path, header=None, dtype=str)

        hr = find_header_row(raw, col_map)
        raw.columns = [str(c).strip() for c in raw.iloc[hr]]
        df = raw.iloc[hr + 1:].reset_index(drop=True).dropna(how="all")
        return df
    except Exception as e:
        print(f"    [ERROR] {e}")
        return pd.DataFrame()


# ══════════════════════════════════════════════════════════════════════════
#  ⑥ RENAME COLUMNS USING MAPPING
# ══════════════════════════════════════════════════════════════════════════

def apply_col_mapping(df: pd.DataFrame, col_map: dict[str, str]) -> pd.DataFrame:
    """
    Rename raw SS columns → final column names.
    Unmapped columns are dropped.
    """
    rename: dict[str, str] = {}
    used: set[str] = set()

    for col in df.columns:
        target = col_map.get(norm(col))
        if target and target not in used:
            rename[col] = target
            used.add(target)

    df = df.rename(columns=rename)
    return df[[c for c in df.columns if c in used]]


# ══════════════════════════════════════════════════════════════════════════
#  ⑦ ENRICH: CustomerName + SDCODE / SDNAME / SHORT NAME
# ══════════════════════════════════════════════════════════════════════════

def enrich(
    df: pd.DataFrame,
    ssno: str,
    cust_lookup: dict[str, str],
    ss_lookup: dict[str, dict],
) -> pd.DataFrame:
    df = df.copy()

    # CustomerName → Our Cust Name (Customer sheet)
    if "CustomerName" in df.columns:
        def resolve(raw: str) -> str:
            raw = str(raw).strip()
            return cust_lookup.get(norm(f"{ssno}|{raw}"), raw)
        df["CustomerName"] = df["CustomerName"].apply(resolve)

    # SD fields from SS Code sheet
    ss = ss_lookup.get(ssno, {})
    df["SDCODE"]     = ssno
    df["SDNAME"]     = ss.get("name", "")
    df["SHORT NAME"] = ss.get("short", "")

    return df


# ══════════════════════════════════════════════════════════════════════════
#  ⑧ STANDARDISE TO FINAL 19 COLUMNS  (no meta columns)
# ══════════════════════════════════════════════════════════════════════════

def standardise(df: pd.DataFrame, source_file: str, ssno: str) -> pd.DataFrame:
    """
    Keep only the 19 final columns. SourceFile and SSNO are retained
    internally for grouping/summary but are NOT written to the output sheet.
    """
    for col in FINAL_COLS:
        if col not in df.columns:
            df[col] = ""

    # Store meta internally for grouping — excluded from final export
    df["_SourceFile"] = source_file
    df["_SSNO"]       = ssno

    return df[["_SourceFile", "_SSNO"] + FINAL_COLS]


# ══════════════════════════════════════════════════════════════════════════
#  ⑨ WRITE FORMATTED EXCEL OUTPUT
# ══════════════════════════════════════════════════════════════════════════

PALETTE = [
    "1F4E79","2E75B6","70AD47","ED7D31","C00000",
    "7030A0","00B0F0","833C00","375623","404040",
]
_THIN   = Side(style="thin", color="AAAAAA")
_BORDER = Border(left=_THIN, right=_THIN, top=_THIN, bottom=_THIN)


def _fmt(ws, hdr_color: str = "1F4E79") -> None:
    """Header style + alternating rows + auto-width + freeze + autofilter."""
    for cell in ws[1]:
        cell.fill      = PatternFill("solid", start_color=hdr_color)
        cell.font      = Font(bold=True, color="FFFFFF", name="Arial", size=10)
        cell.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
        cell.border    = _BORDER
    ws.row_dimensions[1].height = 28

    alt = PatternFill("solid", start_color="D9E1F2")
    for r, row in enumerate(ws.iter_rows(min_row=2), 2):
        for cell in row:
            cell.font   = Font(name="Arial", size=9)
            cell.border = _BORDER
            if r % 2 == 0:
                cell.fill = alt

    for col_cells in ws.columns:
        w = max((len(str(c.value or "")) for c in col_cells), default=10)
        ws.column_dimensions[get_column_letter(col_cells[0].column)].width = min(w + 2, 38)

    ws.freeze_panes = "A2"
    ws.auto_filter.ref = ws.dimensions


def write_output(combined: pd.DataFrame, out_path: Path, ss_lookup: dict) -> None:
    out_path.parent.mkdir(parents=True, exist_ok=True)

    # Only the 19 final columns — no meta columns in any sheet
    export_cols = [c for c in FINAL_COLS if c in combined.columns]

    summary = [
        {
            "SSNO":         ssno,
            "SDNAME":       ss_lookup.get(ssno, {}).get("name", ""),
            "Source Files": ", ".join(sorted(g["_SourceFile"].unique())),
            "Total Rows":   len(g),
            "Unique Bills": g["BILLNO"].nunique(),
        }
        for ssno, g in combined.groupby("_SSNO", sort=True)
    ]

    with pd.ExcelWriter(out_path, engine="openpyxl") as writer:
        # ── Main consolidated sheet — named SALE_DETAIL ────────────────
        combined[export_cols].to_excel(writer, sheet_name="SALE_DETAIL", index=False)

        # ── One sheet per SSNO — named SSNO_XXXX ──────────────────────
        for i, ssno in enumerate(sorted(combined["_SSNO"].unique())):
            grp = combined[combined["_SSNO"] == ssno][export_cols]
            grp.to_excel(writer, sheet_name=f"SSNO_{ssno}"[:31], index=False)

        # ── Summary sheet ──────────────────────────────────────────────
        pd.DataFrame(summary).to_excel(writer, sheet_name="SUMMARY", index=False)

        wb = writer.book
        _fmt(wb["SALE_DETAIL"], "1F4E79")
        for i, ssno in enumerate(sorted(combined["_SSNO"].unique())):
            _fmt(wb[f"SSNO_{ssno}"[:31]], PALETTE[i % len(PALETTE)])

        ws_s = wb["SUMMARY"]
        for cell in ws_s[1]:
            cell.fill      = PatternFill("solid", start_color="203864")
            cell.font      = Font(bold=True, color="FFFFFF", name="Arial", size=10)
            cell.alignment = Alignment(horizontal="center")
        for r, row in enumerate(ws_s.iter_rows(min_row=2), 2):
            color = PALETTE[(r - 2) % len(PALETTE)]
            for ci, cell in enumerate(row):
                cell.font   = Font(name="Arial", size=10, bold=(ci == 0),
                                   color="FFFFFF" if ci == 0 else "000000")
                cell.border = _BORDER
                if ci == 0:
                    cell.fill = PatternFill("solid", start_color=color)
        for col_cells in ws_s.columns:
            w = max((len(str(c.value or "")) for c in col_cells), default=10)
            ws_s.column_dimensions[get_column_letter(col_cells[0].column)].width = min(w + 4, 55)

    print(f"\n✅  Output → {out_path}")


# ══════════════════════════════════════════════════════════════════════════
#  ⑩ MAIN
# ══════════════════════════════════════════════════════════════════════════

def main() -> None:
    print("=" * 70)
    print("   SALE FILE PROCESSOR  –  Production Version")
    print("=" * 70)

    for p, label in [(MAPPING_FILE, "Mapping file"), (SALE_FOLDER, "Sale folder")]:
        if not p.exists():
            print(f"[ERROR] {label} not found:\n        {p}")
            sys.exit(1)

    # ── Load reference tables ──────────────────────────────────────────
    print("\n[STEP 1] Loading reference data …")
    col_mapping = load_col_mapping(MAPPING_FILE)
    cust_lookup = load_customer_lookup(MAPPING_FILE)
    ss_lookup   = load_ss_lookup(MAPPING_FILE)
    print(f"         SSNOs in mapping: {sorted(col_mapping.keys())}")

    # ── Scan sale folder ───────────────────────────────────────────────
    print(f"\n[STEP 2] Scanning: {SALE_FOLDER}")
    all_files = sorted(
        f for f in SALE_FOLDER.iterdir()
        if f.is_file() and f.suffix.lower() in SUPPORTED
    )
    print(f"         {len(all_files)} file(s) found")

    # ── Process ────────────────────────────────────────────────────────
    print("\n[STEP 3] Processing files …")
    frames: list[pd.DataFrame] = []
    log: list[dict] = []

    for path in all_files:
        ssno   = extract_ssno(path.stem)
        status = ""

        if ssno is None:
            status = "SKIP – temp/invalid name"
            print(f"  ○  {path.name:<32}  {status}")
        elif ssno not in col_mapping:
            status = f"SKIP – SSNO {ssno} not in mapping"
            print(f"  ○  {path.name:<32}  {status}")
        else:
            cm = col_mapping[ssno]
            ss_name = ss_lookup.get(ssno, {}).get("name", "?")
            print(f"\n  ▶  {path.name}")
            print(f"     SSNO  : {ssno}  ({ss_name})")

            raw = read_sale_file(path, cm)
            if raw.empty:
                status = "ERROR – empty/unreadable"
                print(f"     Status: {status}")
            else:
                mapped   = apply_col_mapping(raw, cm)
                enriched = enrich(mapped, ssno, cust_lookup, ss_lookup)
                final    = standardise(enriched, path.name, ssno)
                frames.append(final)

                filled = [c for c in FINAL_COLS
                          if c in final.columns
                          and final[c].replace("", pd.NA).notna().any()]
                status = f"OK – {len(final):,} rows"
                print(f"     Rows  : {len(final):,}")
                print(f"     Filled: {filled}")

        log.append({"File": path.name, "SSNO": ssno or "?", "Status": status})

    if not frames:
        print("\n[ERROR] No data loaded.")
        sys.exit(1)

    # ── Merge ──────────────────────────────────────────────────────────
    print("\n[STEP 4] Merging …")
    combined = pd.concat(frames, ignore_index=True, sort=False)
    for col in FINAL_COLS:
        if col not in combined.columns:
            combined[col] = ""

    # ── Stats ──────────────────────────────────────────────────────────
    print(f"\n{'─'*70}")
    print(f"  Total rows    : {len(combined):,}")
    print(f"  Total columns : 19 final (no meta columns in output)")
    print(f"\n  Breakdown:")
    for ssno, g in combined.groupby("_SSNO"):
        name = ss_lookup.get(ssno, {}).get("name", "")
        print(f"    SSNO {ssno}  {name:<38} {len(g):>7,} rows")

    # ── Export ─────────────────────────────────────────────────────────
    print("\n[STEP 5] Writing Excel output …")
    write_output(combined, OUTPUT_FILE, ss_lookup)

    log_path = OUTPUT_FOLDER / "processing_log.xlsx"
    pd.DataFrame(log).to_excel(log_path, index=False)
    print(f"📋  Log → {log_path}")
    print(f"\n{'='*70}")


if __name__ == "__main__":
    main()