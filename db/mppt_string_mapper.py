"""
mppt_string_mapper.py — Bidirectional mapping between VCOM DC String telemetry
and physical plant layout from configurazione_mppt_string.xlsx.
"""

import json
import logging
import re
from pathlib import Path
import openpyxl

logger = logging.getLogger(__name__)

ROOT = Path(__file__).resolve().parent.parent
EXCEL_PATH = ROOT / "configuration" / "configurazione_mppt_string.xlsx"
CACHE_PATH = ROOT / "configuration" / "mppt_string_mapping.json"

_COL_TO_INFO = None
_INV_TO_STRINGS = None
_STRING_TO_INFO = None


def normalize_inverter_id(name: str) -> str:
    """Normalize 'TX1-INV1' or 'tx1_inv01' to canonical 'TX1-01'."""
    if not name:
        return ""
    m = re.match(r"(TX\d+)[-_]INV(\d+)", str(name).strip(), re.IGNORECASE)
    if m:
        return f"{m.group(1).upper()}-{int(m.group(2)):02d}"
    m2 = re.match(r"(TX\d+)[-_](\d+)", str(name).strip(), re.IGNORECASE)
    if m2:
        return f"{m2.group(1).upper()}-{int(m2.group(2)):02d}"
    return str(name).strip().upper()


def clean_string_code(code: str) -> str:
    """Clean string code typos like '1.,19.15' -> '1.10.15'."""
    if code is None:
        return "R"
    s = str(code).strip()
    if not s or s.upper() in ("R", "RISERVA", "VUOTO", "EMPTY", "-", "NONE", "NAN"):
        return "R"
    # Fix comma typos like '1.,19.15' or '1.,10.19'
    s = s.replace(",", "")
    if s.startswith("1.19."):
        # Typo in TX1-INV10 where 1.10 was written as 1.19
        s = s.replace("1.19.", "1.10.")
    # Remove accidental double dots
    while ".." in s:
        s = s.replace("..", ".")
    return s


def load_mapping(force_refresh: bool = False):
    """Load or build the complete mapping from Excel / JSON cache."""
    global _COL_TO_INFO, _INV_TO_STRINGS, _STRING_TO_INFO

    if _COL_TO_INFO is not None and not force_refresh:
        return _COL_TO_INFO, _INV_TO_STRINGS, _STRING_TO_INFO

    # Check cache if excel hasn't changed
    if not force_refresh and CACHE_PATH.exists() and EXCEL_PATH.exists():
        if CACHE_PATH.stat().st_mtime >= EXCEL_PATH.stat().st_mtime:
            try:
                with open(CACHE_PATH, "r", encoding="utf-8") as f:
                    data = json.load(f)
                    _COL_TO_INFO = data.get("col_to_info", {})
                    _INV_TO_STRINGS = data.get("inv_to_strings", {})
                    _STRING_TO_INFO = data.get("string_to_info", {})
                    return _COL_TO_INFO, _INV_TO_STRINGS, _STRING_TO_INFO
            except Exception as e:
                logger.warning(f"Could not load mapping from cache: {e}")

    # Build from Excel
    if not EXCEL_PATH.exists():
        raise FileNotFoundError(f"Configuration file not found: {EXCEL_PATH}")

    wb = openpyxl.load_workbook(str(EXCEL_PATH), data_only=True)
    sheet = wb.active

    inverters_data = {}
    current_inv = None

    for r in range(1, sheet.max_row + 1):
        c1 = sheet.cell(row=r, column=1).value
        c2 = sheet.cell(row=r, column=2).value
        if c1 and "NOME" in str(c1).upper():
            current_inv = str(c2).strip()
            inverters_data[current_inv] = {}
        elif c1 and "NUMERO DI MPPT" in str(c1).upper() and current_inv:
            inverters_data[current_inv]["mppts_raw"] = [sheet.cell(row=r, column=c).value for c in range(2, 26)]
        elif c1 and "INGRESSI" in str(c1).upper() and current_inv:
            inverters_data[current_inv]["inputs"] = [sheet.cell(row=r, column=c).value for c in range(2, 26)]
        elif c1 and "NUMERO DI STRINGA" in str(c1).upper() and current_inv:
            s_vals = [sheet.cell(row=r, column=c).value for c in range(2, 26)]
            if any(v is not None for v in s_vals):
                inverters_data[current_inv]["strings"] = s_vals

    col_to_info = {}
    inv_to_strings = {}
    string_to_info = {}

    for raw_inv_name, d in inverters_data.items():
        std_inv = normalize_inverter_id(raw_inv_name)
        mppts_raw = d.get("mppts_raw", [])
        inputs_raw = d.get("inputs", [])
        strings_raw = d.get("strings", [])

        # Fill forward MPPT numbers (1..12 across 24 columns)
        curr_mppt = 1
        mppt_numbers = []
        for m in mppts_raw:
            if m is not None:
                try:
                    curr_mppt = int(m)
                except ValueError:
                    pass
            mppt_numbers.append(curr_mppt)

        inv_string_list = []

        for idx in range(24):
            mppt = mppt_numbers[idx] if idx < len(mppt_numbers) else ((idx // 2) + 1)
            inp_letter = str(inputs_raw[idx]).strip().upper() if idx < len(inputs_raw) and inputs_raw[idx] else ("A" if idx % 2 == 0 else "B")
            raw_str = strings_raw[idx] if idx < len(strings_raw) else "R"
            str_code = clean_string_code(raw_str)
            inp_num = 1 if inp_letter == "A" else 2
            is_reserve = str_code == "R"

            vcom_col = f"Corrente DC ingresso {mppt}.{inp_num} (INV {std_inv})"

            info = {
                "inverter_id": std_inv,
                "mppt": mppt,
                "input_letter": inp_letter,
                "input_number": inp_num,
                "string_code": str_code,
                "is_reserve": is_reserve,
                "vcom_col": vcom_col,
                "position": idx + 1,
            }

            col_to_info[vcom_col] = info
            inv_string_list.append(info)

            if not is_reserve:
                string_to_info[str_code] = info

        inv_to_strings[std_inv] = inv_string_list

    # Save to JSON cache
    try:
        CACHE_PATH.parent.mkdir(parents=True, exist_ok=True)
        with open(CACHE_PATH, "w", encoding="utf-8") as f:
            json.dump({
                "col_to_info": col_to_info,
                "inv_to_strings": inv_to_strings,
                "string_to_info": string_to_info
            }, f, indent=2)
    except Exception as e:
        logger.warning(f"Could not write mapping cache: {e}")

    _COL_TO_INFO = col_to_info
    _INV_TO_STRINGS = inv_to_strings
    _STRING_TO_INFO = string_to_info
    return _COL_TO_INFO, _INV_TO_STRINGS, _STRING_TO_INFO


def get_col_info(col_name: str) -> dict | None:
    """Get metadata for a VCOM column header."""
    col_map, _, _ = load_mapping()
    return col_map.get(col_name)


def get_inverter_strings(inverter_id: str) -> list[dict]:
    """Get all 24 string metadata objects for an inverter."""
    std_inv = normalize_inverter_id(inverter_id)
    _, inv_map, _ = load_mapping()
    return inv_map.get(std_inv, [])


def get_string_info(string_code: str) -> dict | None:
    """Get metadata for a specific string code (e.g. '1.1.1')."""
    _, _, str_map = load_mapping()
    return str_map.get(clean_string_code(string_code))


if __name__ == "__main__":
    c_map, i_map, s_map = load_mapping(force_refresh=True)
    print(f"Loaded {len(c_map)} column mappings across {len(i_map)} inverters.")
    print(f"Total active physical strings: {len(s_map)}")
    sample_inv = "TX1-01"
    print(f"Strings for {sample_inv}:")
    for s in i_map[sample_inv][:4]:
        print(f"  Pos {s['position']:02d}: MPPT {s['mppt']:02d}-{s['input_letter']} -> String {s['string_code']} (Reserve: {s['is_reserve']})")

