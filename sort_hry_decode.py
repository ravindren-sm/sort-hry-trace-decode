"""
SORT HRY Decode — NVL Package Sort Array Repair HRY Analysis

Pulls sort-time repair iteration state from TRACE for NVL die substructures
(CPU/NCX, HUB/NHH, GCD/NGS, PCD/NPS), decodes using BRITA indicator XMLs,
and writes arr_records.csv into C:\\Brita_Work\\<lot>_hry_analysis\\ for each
sort lot — the same schema the ELFE dashboard reads.

Talks to the TRACE MCP daemon via HTTP JSON-RPC at localhost:9100/mcp.
Does NOT require BRITA+.exe — pure Python decode using the indicator XML.

Usage:
    python sort_hry_decode.py --raw-csv experiments/hv_elfe/raw.csv --tiles CPU GCD HUB
    python sort_hry_decode.py --raw-csv raw.csv --tiles CPU --vids D6J47Q4600825
    python sort_hry_decode.py --raw-csv raw.csv --tiles HUB GCD --out-dir C:\\Brita_Work

Known consumers (check before making a breaking change to CLI args, output
schema, or the TraceMCPClient interface):
  - nvl-elfe-dashboard: elfe_pipeline.py::run_hry_sort_pull() shells out to
    this script for the ELFE dashboard's "HRY (Sort)" independent pull.
"""

import argparse
import csv
import fnmatch
import json
import os
import sys
import time
import xml.etree.ElementTree as ET
from collections import defaultdict
from pathlib import Path

try:
    import truststore
    truststore.inject_into_ssl()
except ImportError:
    pass

try:
    import requests
    HAS_REQUESTS = True
except ImportError:
    HAS_REQUESTS = False

try:
    import pandas as pd
    HAS_PANDAS = True
except ImportError:
    HAS_PANDAS = False

# ── Paths ─────────────────────────────────────────────────────────────────────

_BRITA_DIR = Path(os.path.expanduser("~")) / (
    "OneDrive - Intel Corporation/Product QRE and CQN/AI projects/BRITA"
)
_NVL_IND = _BRITA_DIR / "NVL_Indicators"
BRITA_WORK = Path(r"C:\Brita_Work")
TRACE_MCP_URL = "http://localhost:9100/mcp"

# ── Tile configuration ─────────────────────────────────────────────────────────
#
# Each tile entry:
#   substructure: column value in raw.csv Substructure_ID
#   die_key:      Die_key value for arr_records.csv
#   die_family:   Die_family value
#   programs:     list of TRACE testProgramName prefixes to search
#   ops:          sort ops to try (first found wins)
#   indicator:    Path to BRITA indicator XML (ARR_ATOM for repair iterations)
#
TILE_CONFIG = {
    "CPU": {
        "substructure": "U1.U5",
        "die_key": "CPU_NCX",
        "die_family": "CPU",
        "programs": ["NCXSDJXP", "NCXSDJXA"],
        "ops": ["132322", "119325"],
        "indicator": _NVL_IND / "Compute" / "ARR_ATOM" / "brita_type2_Indicator_ARR_ATOM.xml",
        # LSA_ATOM_*_VATOM_*_R_HRY_RAWSTR — single-port Mode 0 repair iterations
        "repair_token_substr": "_R_HRY_RAWSTR",
        "indicator_type": "arr_atom",
    },
    "HUB": {
        "substructure": "U1.U2",
        "die_key": "HUB_NHH",
        "die_family": "HUB",
        "programs": ["NHHSDJXA"],
        "ops": ["119325"],
        "indicator": _NVL_IND / "Hub" / "ARR_ATOM" / "brita_type2_Indicator_ARR_ATOM.xml",
        # LSA_ATOM_*_LPATOM_*_M0R_HRY_RAWSTR — Mode 0 Repair iterations for NHH
        "repair_token_substr": "M0R_HRY_RAWSTR",
        "indicator_type": "arr_atom",
    },
    "GCD": {
        "substructure": "U1.U4",
        "die_key": "GCD_NGS",
        "die_family": "GCD",
        "programs": ["NGSSDJXA"],
        "ops": ["119325"],
        "indicator": _NVL_IND / "GT" / "192EU_ARR_GT" / "brita_type2_Indicator_192EU_ARR_GT.xml",
        # HRY-RAWSTR-MBIST — BIN format (0=pass, 1=fail); Iterations encodes pass/fail
        "repair_token_substr": "HRY-RAWSTR-MBIST",
        "indicator_type": "mbist_bin",
    },
    "PCD": {
        "substructure": "U1.U3",
        "die_key": "PCD_NPS",
        "die_family": "PCD",
        "programs": ["NPSSDJXA"],
        "ops": ["119325"],
        "indicator": _NVL_IND / "PCD" / "PCD_S_ARR_SOC" / "brita_type2_Indicator_PCD_S_ARR_SOC.xml",
        # HRY_RAWSTR_MBIST — BIN format (0=pass, 1=fail)
        "repair_token_substr": "HRY_RAWSTR_MBIST",
        "indicator_type": "mbist_bin",
    },
}

# ── arr_records.csv schema ─────────────────────────────────────────────────────

ARR_COLS = [
    "VID", "Die_key", "Die_family", "Sort_Lot", "Sort_Wafer", "Sort_X", "Sort_Y",
    "Op", "Op_VPO", "Op_Stage", "Eng_ID", "TP_Version", "Search_Mode",
    "TP_change_at_this_op", "Corner", "Freq_MHz", "Vmin_post", "Vmin_pre", "Vmax",
    "Iterations", "lp_address", "scrb_count", "scrb_addresses", "F1_F234_overlap",
    "Physical_Sets", "Physical_Way32s", "Physical_Rows", "SubBlock",
    "has_physical_decode", "Coord_basis", "Data_quality_flag",
]

# ── TRACE MCP HTTP client ──────────────────────────────────────────────────────

class TraceMCPClient:
    """Thin HTTP JSON-RPC client for the TRACE MCP daemon at localhost:9100/mcp."""

    def __init__(self, url=TRACE_MCP_URL, timeout=600):
        self.url = url
        self.timeout = timeout
        self._req_id = 0
        self._session = None
        self._initialized = False

    def _post(self, payload: dict) -> dict:
        if not HAS_REQUESTS:
            raise RuntimeError("requests package required: pip install requests")
        headers = {"Content-Type": "application/json",
                   "Accept": "application/json, text/event-stream"}
        if self._session:
            headers["mcp-session-id"] = self._session
        r = requests.post(self.url, json=payload, headers=headers, timeout=self.timeout)
        r.raise_for_status()
        # Capture session ID from response if present
        sid = r.headers.get("mcp-session-id")
        if sid:
            self._session = sid
        return r.json()

    def _next_id(self) -> int:
        self._req_id += 1
        return self._req_id

    def initialize(self):
        if self._initialized:
            return
        resp = self._post({
            "jsonrpc": "2.0", "id": self._next_id(), "method": "initialize",
            "params": {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": {"name": "sort_hry_decode", "version": "1"},
            },
        })
        if "error" in resp:
            raise RuntimeError(f"TRACE MCP initialize failed: {resp['error']}")
        self._initialized = True

    def call_tool(self, name: str, arguments: dict) -> dict:
        self.initialize()
        resp = self._post({
            "jsonrpc": "2.0", "id": self._next_id(), "method": "tools/call",
            "params": {"name": name, "arguments": arguments},
        })
        if "error" in resp:
            raise RuntimeError(f"TRACE MCP tool {name!r} failed: {resp['error']}")
        result = resp.get("result", {})
        # Extract text content from MCP tool result envelope
        content = result.get("content", [])
        if content and isinstance(content, list):
            text = "\n".join(c.get("text", "") for c in content if c.get("type") == "text")
            try:
                return json.loads(text)
            except json.JSONDecodeError:
                return {"raw": text}
        return result

    def find_jobs(self, filter_dict: dict) -> list:
        result = self.call_tool("find_jobs", {"filter": filter_dict})
        jobs = result if isinstance(result, list) else result.get("jobs", [])
        return jobs

    def get_test_results(self, jobs: list, test_instance_names: list,
                         visual_ids: list = None, save_to_file: bool = True) -> dict:
        args = {
            "jobs": jobs,
            "testInstanceNames": test_instance_names,
            "saveToFile": save_to_file,
        }
        if visual_ids:
            args["visualIds"] = visual_ids
        return self.call_tool("get_test_results", args)


# ── Indicator XML loading ──────────────────────────────────────────────────────

def load_repair_map(xml_path: str, repair_token_substr: str = "_R_HRY_RAWSTR") -> list:
    """Parse BRITA indicator XML into a list of repair element descriptors.

    repair_token_substr: substring that identifies repair-iteration tokens.
      - ARR_ATOM CPU: '_R_HRY_RAWSTR'
      - ARR_ATOM HUB: 'M0R_HRY_RAWSTR'
      - MBIST GCD:    'HRY-RAWSTR-MBIST'
      - MBIST PCD:    'HRY_RAWSTR_MBIST'

    Returns list of dicts, one per matching HRYItem:
        {
          'token_pattern': 'LSA_ATOM_HRY_E_BEGIN_TITO_VATOM_NOM_F1_R_HRY_RAWSTR',
          'corner': 'F1',
          'bitloc': 42,
          'subblock': 'L2-C6S-SCBD-0-0-0-0',
          'physical_sets': None,
          'physical_rows': None,
        }
    """
    tree = ET.parse(xml_path)
    root = tree.getroot()

    # Build parent map for hierarchy traversal
    parent_map = {c: p for p in root.iter() for c in p}

    def group_path(elem):
        """Return '/'-joined name path from root to this element's parent Groups."""
        parts = []
        node = elem
        while node in parent_map:
            node = parent_map[node]
            if node.tag == "Group":
                name = node.get("name") or node.get("tag") or ""
                if name:
                    parts.insert(0, name)
        return "/".join(parts)

    repair_items = []
    for item in root.findall(".//HRYItem"):
        raw_token = item.get("token", "")
        # Strip namespace prefix (e.g. "ARR_ATOM::")
        if "::" in raw_token:
            raw_token = raw_token.split("::", 1)[1]
        # Only care about tokens matching the tile's repair pattern
        if repair_token_substr.lower() not in raw_token.lower():
            continue
        try:
            bitloc = int(item.get("bitloc", -1))
        except ValueError:
            continue
        if bitloc < 0:
            continue

        # Determine corner from token name
        token_upper = raw_token.upper()
        if "_F4_" in token_upper or token_upper.endswith("_F4"):
            corner = "F4"
        elif "_F3_" in token_upper or token_upper.endswith("_F3"):
            corner = "F3"
        elif "_F2_" in token_upper or token_upper.endswith("_F2"):
            corner = "F2"
        else:
            corner = "F1"  # default: NOM / NOM_LFM tokens are F1

        # SubBlock from group hierarchy
        subblock = group_path(item) or "UNKNOWN"

        # Strip trailing '%' from pattern for fnmatch template
        pattern = raw_token.rstrip("%")

        repair_items.append({
            "token_pattern": pattern,
            "corner": corner,
            "bitloc": bitloc,
            "subblock": subblock,
        })

    return repair_items


# ── TRACE CSV parsing ──────────────────────────────────────────────────────────

def parse_trace_results(result: dict, visual_ids: list = None) -> dict:
    """Parse get_test_results output into {vid: {instance_name: raw_string}}.

    Handles both inline 'rows' and saved-to-file path responses.
    """
    vid_instances = defaultdict(dict)

    # Try filePath first (saveToFile=True lands here)
    file_path = result.get("filePath") or result.get("file_path")
    if file_path and os.path.exists(file_path):
        return _parse_trace_csv(file_path, visual_ids)

    # Inline rows
    rows = result.get("rows") or result.get("results") or []
    if rows and isinstance(rows, list):
        for row in rows:
            vid = row.get("VisualId") or row.get("visual_id") or row.get("VID", "")
            inst = row.get("TestInstanceName") or row.get("test_instance") or ""
            val = row.get("Value") or row.get("value") or ""
            if vid and inst and val:
                if visual_ids is None or vid in visual_ids:
                    vid_instances[vid][inst] = str(val)

    return dict(vid_instances)


def _parse_trace_csv(path: str, visual_ids=None) -> dict:
    """Parse a TRACE get_test_results CSV file."""
    vid_instances = defaultdict(dict)
    import csv as _csv
    try:
        with open(path, newline="", encoding="utf-8-sig", errors="replace") as f:
            reader = _csv.DictReader(f)
            # Normalize field names
            for row in reader:
                norm = {k.strip().lower(): v for k, v in row.items()}
                vid = norm.get("visualid") or norm.get("visual_id") or norm.get("vid", "")
                # Live TRACE get_test_results CSV exports use the column name
                # "TestName" (not "TestInstanceName") -- without "testname" here
                # this silently dropped every row's instance name, so repair
                # tokens never matched (masqueraded as "0 rows written").
                inst = (norm.get("testname") or norm.get("testinstancename")
                        or norm.get("test_instance_name") or norm.get("instance", ""))
                val = norm.get("value") or norm.get("hry_string") or norm.get("rawstr", "")
                if vid and inst and val and val.strip():
                    if visual_ids is None or vid in visual_ids:
                        vid_instances[vid][inst] = val.strip()
    except Exception as exc:
        print(f"[sort-hry] Warning: could not parse CSV {path}: {exc}")
    return dict(vid_instances)


# ── Decode ─────────────────────────────────────────────────────────────────────

def decode_repair_iterations(vid_instances: dict, repair_map: list) -> list:
    """Decode repair iteration counts from raw HRY string data.

    Returns list of (vid, corner, bitloc, subblock, iterations, token_pattern).
    """
    rows = []
    for vid, instances in vid_instances.items():
        # Index by lowercase token name for matching
        inst_lower = {k.lower(): v for k, v in instances.items()}

        for item in repair_map:
            pattern = item["token_pattern"].lower()
            # Find matching instance using fnmatch (% → *)
            glob_pattern = pattern.replace("%", "*")
            matched_val = None
            for inst_name, val in inst_lower.items():
                if fnmatch.fnmatch(inst_name, glob_pattern + "*"):
                    matched_val = val
                    break

            if matched_val is None:
                rows.append({
                    "vid": vid,
                    "corner": item["corner"],
                    "bitloc": item["bitloc"],
                    "subblock": item["subblock"],
                    "iterations": "not_pulled",
                    "token_pattern": item["token_pattern"],
                })
                continue

            # Extract character at bitloc
            bitloc = item["bitloc"]
            if bitloc < len(matched_val):
                char = matched_val[bitloc]
                # Decode: digit = literal count; letter A=10, B=11, ...
                if char.isdigit():
                    iterations = int(char)
                elif char.isalpha():
                    iterations = ord(char.upper()) - ord("A") + 10
                else:
                    iterations = "not_pulled"
            else:
                iterations = "not_pulled"

            rows.append({
                "vid": vid,
                "corner": item["corner"],
                "bitloc": bitloc,
                "subblock": item["subblock"],
                "iterations": iterations,
                "token_pattern": item["token_pattern"],
            })

    return rows


# ── arr_records.csv builder ────────────────────────────────────────────────────

def build_arr_records(decoded_rows: list, sort_origins: dict, tile_cfg: dict,
                      op: str, op_stage: str, tp_version: str = "not_pulled") -> list:
    """Convert decoded rows into arr_records.csv rows.

    sort_origins: {vid: (lot, wafer, sort_x, sort_y)}
    """
    records = []
    for row in decoded_rows:
        vid = row["vid"]
        lot, wafer, sx, sy = sort_origins.get(vid, ("", "", "", ""))
        records.append({
            "VID": vid,
            "Die_key": tile_cfg["die_key"],
            "Die_family": tile_cfg["die_family"],
            "Sort_Lot": lot,
            "Sort_Wafer": wafer,
            "Sort_X": sx,
            "Sort_Y": sy,
            "Op": op,
            "Op_VPO": "",
            "Op_Stage": op_stage,
            "Eng_ID": "SORT",
            "TP_Version": tp_version,
            "Search_Mode": "multi",
            "TP_change_at_this_op": False,
            "Corner": row["corner"],
            "Freq_MHz": "",
            "Vmin_post": "not_pulled",
            "Vmin_pre": "not_pulled",
            "Vmax": "not_pulled",
            "Iterations": row["iterations"],
            "lp_address": row["bitloc"],
            "scrb_count": "",
            "scrb_addresses": "",
            "F1_F234_overlap": False,
            "Physical_Sets": "",
            "Physical_Way32s": "",
            "Physical_Rows": "",
            "SubBlock": row["subblock"],
            "has_physical_decode": False,
            "Coord_basis": "not_decoded",
            "Data_quality_flag": "ok" if row["iterations"] != "not_pulled" else "not_pulled",
        })
    return records


def write_arr_records(records: list, lot: str, out_dir: Path) -> Path:
    """Write arr_records.csv for a lot into out_dir/<lot>_hry_analysis/."""
    folder = out_dir / f"{lot}_hry_analysis"
    folder.mkdir(parents=True, exist_ok=True)
    out_path = folder / "arr_records.csv"

    existing = []
    if out_path.exists():
        with open(out_path, newline="", encoding="utf-8") as f:
            existing = list(csv.DictReader(f))

    # Remove old rows for VIDs we're about to overwrite
    new_vids = {r["VID"] for r in records}
    kept = [r for r in existing if r.get("VID") not in new_vids]
    all_rows = kept + records

    with open(out_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=ARR_COLS, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(all_rows)

    print(f"[sort-hry] Wrote {len(records)} rows → {out_path} ({len(all_rows)} total)")
    return out_path


# ── Sort lot/wafer discovery ───────────────────────────────────────────────────

def discover_sort_origins(raw_csv: str, vids: list, substructure: str) -> dict:
    """Return {vid: (lot, wafer, sort_x, sort_y)} from raw.csv for a given substructure."""
    if not HAS_PANDAS:
        raise RuntimeError("pandas required for raw.csv parsing")

    df = pd.read_csv(raw_csv, usecols=[
        "Visual_ID", "Substructure_ID", "Sort_Lot", "Sort_Wafer_ID",
        "Sort_X_Location", "Sort_Y_Location",
    ], low_memory=False)

    df = df[df["Substructure_ID"] == substructure]
    if vids:
        df = df[df["Visual_ID"].isin(vids)]
    df = df[df["Sort_Lot"].notna() & df["Sort_Lot"].astype(str).str.strip().ne("")]

    origins = {}
    for row in df.drop_duplicates(subset=["Visual_ID"]).itertuples():
        origins[str(row.Visual_ID)] = (
            str(row.Sort_Lot),
            str(int(row.Sort_Wafer_ID)) if pd.notna(row.Sort_Wafer_ID) else "",
            str(row.Sort_X_Location) if pd.notna(row.Sort_X_Location) else "",
            str(row.Sort_Y_Location) if pd.notna(row.Sort_Y_Location) else "",
        )
    return origins


# ── Main pipeline ──────────────────────────────────────────────────────────────

def run_tile(tile: str, raw_csv: str, vids: list, out_dir: Path,
             trace: TraceMCPClient, on_progress=None) -> int:
    """Process one tile. Returns number of arr_records.csv rows written."""
    cfg = TILE_CONFIG[tile]
    substructure = cfg["substructure"]
    die_key = cfg["die_key"]
    indicator_path = cfg["indicator"]

    def log(msg):
        print(f"[sort-hry:{tile}] {msg}", flush=True)
        if on_progress:
            on_progress("running", f"SORT HRY {tile}: {msg}")

    log(f"Starting — die_key={die_key}, indicator={os.path.basename(str(indicator_path))}")

    # 1. Discover sort origins
    origins = discover_sort_origins(raw_csv, vids, substructure)
    if not origins:
        log(f"No sort origins found for substructure {substructure} in raw.csv")
        return 0

    log(f"Found {len(origins)} VIDs with sort data at {substructure}")

    # 2. Load indicator XML
    if not os.path.exists(str(indicator_path)):
        log(f"Indicator XML not found: {indicator_path}")
        return 0

    repair_token_substr = cfg.get("repair_token_substr", "_R_HRY_RAWSTR")
    repair_map = load_repair_map(str(indicator_path), repair_token_substr)
    repair_map = [r for r in repair_map if r["corner"] in ("F1", "F2", "F3", "F4")]
    if not repair_map:
        log("No repair items found in indicator XML")
        return 0

    log(f"Loaded {len(repair_map)} repair elements from indicator XML")

    all_vids = list(origins.keys())

    # 3. Find TRACE sort jobs for this tile's known ops.
    # maxResults=10 (default) keeps scope manageable; get_test_results over 50
    # jobs times out. We iterate in chunks of 5 until VID matches are found.
    jobs = []
    used_op = None
    for op in cfg["ops"]:
        log(f"find_jobs: type=Sort, op={op}, maxResults=10")
        try:
            found = trace.find_jobs({
                "type": "Sort",
                "operation": op,
                "maxResults": 10,
            })
            if found:
                jobs = found
                used_op = op
                log(f"Found {len(found)} sort jobs at op {op}")
                break
        except Exception as exc:
            log(f"find_jobs failed for op {op}: {exc}")

    if not jobs:
        log(f"No TRACE sort jobs found at ops {cfg['ops']} — likely outside TRACE retention window (~90 days)")
        return 0

    # 4. Pull HRY raw strings from TRACE, chunking to avoid per-call timeout.
    # Try 5 jobs at a time; stop early once VIDs are found.
    op_stage = f"SORT_op{used_op}"
    vid_instances: dict = {}
    chunk_size = 5
    for i in range(0, len(jobs), chunk_size):
        chunk = jobs[i:i + chunk_size]
        chunk_num = i // chunk_size + 1
        total_chunks = (len(jobs) - 1) // chunk_size + 1
        log(f"get_test_results chunk {chunk_num}/{total_chunks} ({len(chunk)} jobs) for {len(all_vids)} VIDs...")
        try:
            result = trace.get_test_results(
                jobs=chunk,
                test_instance_names=["HRY_RAWSTR"],
                visual_ids=all_vids,
                save_to_file=True,
            )
            parsed = parse_trace_results(result, visual_ids=all_vids)
            vid_instances.update(parsed)
            if vid_instances:
                log(f"Found data for {len(vid_instances)} VIDs — stopping")
                break
        except Exception as exc:
            log(f"Chunk {chunk_num} failed: {exc} — skipping")
            continue

    # 5. Check TRACE output
    if not vid_instances:
        log("No HRY data returned — VIDs not found in these sort jobs (likely outside TRACE retention)")
        return 0

    log(f"Got HRY data for {len(vid_instances)} VIDs")

    # 6. Decode repair iterations
    decoded = decode_repair_iterations(vid_instances, repair_map)
    if not decoded:
        log("No decoded rows")
        return 0

    # 7. Group by sort lot and write one arr_records.csv per lot
    lot_vids = defaultdict(list)
    for vid, (lot, _, _, _) in origins.items():
        if vid in vid_instances:
            lot_vids[lot].append(vid)

    total_written = 0
    for lot, lot_vid_list in lot_vids.items():
        lot_decoded = [r for r in decoded if r["vid"] in lot_vid_list]
        if not lot_decoded:
            continue
        records = build_arr_records(lot_decoded, origins, cfg, used_op, op_stage)
        write_arr_records(records, lot, out_dir)
        total_written += len(records)

    if not total_written:
        # VIDs had TRACE data but no lot match — write to a generic bucket
        records = build_arr_records(decoded, origins, cfg, used_op, op_stage)
        write_arr_records(records, f"{die_key}_sort", out_dir)
        total_written = len(records)

    return total_written


def main():
    parser = argparse.ArgumentParser(
        description="Decode SORT HRY repair iterations from TRACE for NVL packages.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__,
    )
    parser.add_argument("--raw-csv", required=True,
                        help="Path to experiment raw.csv (for sort lot/wafer discovery)")
    parser.add_argument("--tiles", nargs="+", choices=list(TILE_CONFIG.keys()),
                        default=list(TILE_CONFIG.keys()),
                        help="Tiles to process (default: all)")
    parser.add_argument("--vids", nargs="+", default=None,
                        help="Filter to specific VIDs (default: all VIDs in raw.csv)")
    parser.add_argument("--out-dir", default=str(BRITA_WORK),
                        help=f"Output base directory (default: {BRITA_WORK})")
    parser.add_argument("--trace-url", default=TRACE_MCP_URL,
                        help=f"TRACE MCP HTTP URL (default: {TRACE_MCP_URL})")
    args = parser.parse_args()

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    trace = TraceMCPClient(url=args.trace_url)

    # Verify TRACE connectivity
    try:
        trace.initialize()
        print(f"[sort-hry] Connected to TRACE MCP at {args.trace_url}")
    except Exception as exc:
        print(f"[sort-hry] ERROR: Cannot connect to TRACE MCP at {args.trace_url}: {exc}")
        print("  Is the TRACE MCP daemon running? Check: netstat -ano | findstr :9100")
        sys.exit(1)

    total = 0
    for tile in args.tiles:
        rows = run_tile(tile, args.raw_csv, args.vids, out_dir, trace)
        total += rows
        print(f"[sort-hry] {tile}: {rows} rows written")

    print(f"\n[sort-hry] Done. Total rows: {total}")
    return 0 if total > 0 else 1


if __name__ == "__main__":
    sys.exit(main())
