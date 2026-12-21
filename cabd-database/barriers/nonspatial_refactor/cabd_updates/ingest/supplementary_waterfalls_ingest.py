"""Review-first adapter for supplementary waterfall GeoPackages.

Creates a full review CSV and a standard waterfall updates CSV containing only
safe/approved records. Does NOT write to PostgreSQL or publish anything.

Requires: geopandas, pyproj, psycopg2-binary, PyYAML.
Run from the nonspatial_refactor repository root with its virtualenv active.
"""
from __future__ import annotations

import argparse
import csv
import os
import uuid
from datetime import datetime
from pathlib import Path

import geopandas as gpd
import psycopg2
import yaml
from pyproj import Geod

NOTE = "Likely over 5 m height and impassable to Atlantic salmon (CWF inferred from field photos)"
# Other *_code columns are detected automatically; province_territory_code is not a coded value.
IGNORED = {"fid", "revisit", "include_in_act", "snapped_ncc", "original_point", "last_modified"}
GEOD = Geod(ellps="WGS84")


def text(value):
    if value is None:
        return ""
    s = str(value).strip()
    return "" if s.lower() in ("nan", "none", "null", "<na>") else s


def truth(value):
    v = text(value).lower()
    if v in ("true", "t", "1", "1.0", "yes", "y"):
        return True
    if v in ("false", "f", "0", "0.0", "no", "n"):
        return False
    return None


def read_decisions(path):
    if not path:
        return {}
    with Path(path).open(encoding="utf-8-sig", newline="") as f:
        rows = list(csv.DictReader(f))
    out = {}
    for r in rows:
        key = text(r.get("record_key"))
        if not key or key in out:
            raise ValueError(f"Blank or duplicate record_key in decisions file: {key!r}")
        out[key] = r
    return out


def load_column_types(path):
    with Path(path).open(encoding="utf-8") as f:
        config = yaml.safe_load(f)
    types = config.get("column_types")
    if not isinstance(types, dict) or not types:
        raise ValueError("Waterfalls YAML must have a nonempty column_types mapping")
    needed = {"cabd_id", "entry_classification", "latitude", "longitude", "data_source_short_name", "submitted_on", "use_analysis", "fall_name_2_en", "passability_status_note"}
    missing = needed - set(types)
    if missing:
        raise ValueError(f"Add these fields to waterfall staging table and YAML column_types first: {sorted(missing)}")
    # Staging assigns processing_status; do not supply it in the CSV.
    return [column for column in types if column != "processing_status"]


def fetch_live(conn, ids):
    """Fetch current original and snapped points as WGS84 lon/lat; no writes."""
    if not ids:
        return {}
    sql = """
        SELECT cabd_id::text,
               ST_X(ST_Transform(original_point, 4326)),
               ST_Y(ST_Transform(original_point, 4326)),
               ST_X(ST_Transform(snapped_point, 4326)),
               ST_Y(ST_Transform(snapped_point, 4326))
        FROM waterfalls.waterfalls WHERE cabd_id = ANY(%s::uuid[])
    """
    with conn.cursor() as cur:
        cur.execute(sql, (ids,))
        return {r[0]: r[1:] for r in cur.fetchall()}


def write_csv(path, fields, rows):
    with Path(path).open("w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--gpkg", required=True, type=Path)
    p.add_argument("--layer", help="GeoPackage layer (default: first layer)")
    p.add_argument("--yaml", required=True, type=Path, help="Current waterfalls.yaml")
    p.add_argument("--dsn", default=os.getenv("CABD_DSN"), help="PostgreSQL DSN (default: CABD_DSN)")
    p.add_argument("--source-name", required=True, help="Source short name for this input (guidebook or spatial)")
    p.add_argument("--submitted-on", required=True, help="Actual submission date/time, e.g. '12/10/2026 9:30 AM'")
    p.add_argument("--output-prefix", required=True, type=Path)
    p.add_argument("--decisions", type=Path, help="Edited review CSV with approve_record / approve_move")
    p.add_argument("--no-move-m", type=float, default=10.0, help="Distances at or below this never move geometry")
    args = p.parse_args()
    if args.no_move_m < 0:
        p.error("--no-move-m must be nonnegative")
    # Parse metadata rather than fabricating timestamps. Match staging parser format.
    try:
        datetime.strptime(args.submitted_on, "%m/%d/%Y %I:%M %p")
    except ValueError:
        p.error("--submitted-on must be M/D/YYYY H:MI AM/PM")
    if not args.dsn:
        p.error("Provide --dsn or set CABD_DSN")
    columns = load_column_types(args.yaml)
    gdf = gpd.read_file(args.gpkg, layer=args.layer)
    if gdf.crs is None:
        raise ValueError("GeoPackage layer has no CRS; cannot safely derive coordinates")
    if gdf.geometry.isna().any() or not all(g.geom_type == "Point" for g in gdf.geometry.dropna()):
        raise ValueError("Every record must have a Point geometry; inspect missing/non-point records")
    source_fields = [c for c in gdf.columns if c != gdf.geometry.name]
    source_geometry_wkt = [g.wkt if g is not None else "" for g in gdf.geometry]
    gdf = gdf.to_crs("EPSG:4326")
    ids = []
    for raw in gdf.get("cabd_id", []):
        s = text(raw)
        if s:
            try:
                ids.append(str(uuid.UUID(s)))
            except ValueError:
                pass
    with psycopg2.connect(args.dsn) as conn:
        live = fetch_live(conn, list(set(ids)))
    decisions = read_decisions(args.decisions)
    review, staging = [], []
    seen = set()
    for pos, (_, series) in enumerate(gdf.iterrows(), start=1):
        src = series.to_dict()
        key = text(src.get("fid")) or str(pos)
        if key in seen:
            raise ValueError(f"Duplicate record_key {key}; use a unique fid in the GeoPackage")
        seen.add(key)
        problems = []
        raw_id = text(src.get("cabd_id"))
        cid = ""
        if raw_id:
            try:
                cid = str(uuid.UUID(raw_id))
            except ValueError:
                problems.append("invalid_cabd_id")
        else:
            problems.append("missing_cabd_id_review_required")
        existing = cid in live
        classification = "modify feature" if existing else "new feature"
        geom = series.geometry
        lon, lat = geom.x, geom.y
        if not (-180 <= lon <= 180 and -90 <= lat <= 90):
            problems.append("invalid_coordinates")
        current = live.get(cid)
        dist_original = dist_snapped = None
        if existing:
            if current[0] is None or current[1] is None:
                problems.append("missing_current_original_point")
            else:
                dist_original = abs(GEOD.inv(current[0], current[1], lon, lat)[2])
            if current[2] is not None and current[3] is not None:
                dist_snapped = abs(GEOD.inv(current[2], current[3], lon, lat)[2])
        # All coded fields in the input must be blank, even when not configured for staging.
        filled_codes = [c for c in src if c.endswith("_code") and c != "province_territory_code" and text(src.get(c))]
        if filled_codes:
            problems.append("unexpected_coded_values:" + ",".join(sorted(filled_codes)))
        height = text(src.get("fall_height_m"))
        wcrp = truth(src.get("wcrp_barrier"))
        if wcrp is None and text(src.get("wcrp_barrier")):
            problems.append("invalid_wcrp_barrier")
        use = truth(src.get("use_analysis"))
        # Missing use_analysis is intentional: leave the live value unchanged.
        # Flag only a nonblank value that cannot be interpreted as a boolean.
        if use is None and text(src.get("use_analysis")):
            problems.append("invalid_use_analysis")
        inferred_note = NOTE if wcrp is True and not height else ""
        decision = decisions.get(key, {})
        approved = truth(decision.get("approve_record")) is True
        # Move_point is the source technician's explicit 0/1 movement decision.
        # A decision in --decisions can override it after review.
        source_move_raw = text(src.get("Move_point"))
        source_move = truth(src.get("Move_point"))
        if source_move_raw and source_move is None:
            problems.append("invalid_Move_point")
        reviewed_move_raw = text(decision.get("approve_move"))
        reviewed_move = truth(decision.get("approve_move"))
        if reviewed_move_raw and reviewed_move is None:
            problems.append("invalid_approve_move")
        move = reviewed_move if reviewed_move is not None else source_move
        if existing and dist_original is None:
            problems.append("current_location_review_required")
        if existing and dist_original is not None:
            if dist_original <= args.no_move_m:
                # A source request to move a very short distance needs review;
                # never silently relocate within the no-move threshold.
                if move is True:
                    problems.append("move_requested_within_no_move_threshold")
                move = False
            elif move is None:
                problems.append("movement_decision_required")
        # For existing records, keep current coordinates unless movement is approved.
        output_lon, output_lat = lon, lat
        if existing and move is not True and current[0] is not None and current[1] is not None:
            output_lon, output_lat = current[0], current[1]
        # Do not include coded values in the output even if a user approves the record.
        # They must be corrected at source before the row can be staged.
        blocking = [x for x in problems if x != "movement_decision_required"]
        eligible = not blocking and ("movement_decision_required" not in problems or move is not None)
        # An explicit no-move decision allows valid attribute updates without
        # record approval. Proposed moves still require approve_record.
        if existing and dist_original is not None and dist_original > args.no_move_m:
            eligible = eligible and (move is False or approved)
        if not cid:
            eligible = False
        if not text(args.source_name):
            eligible = False
        rec = {c: "" for c in columns}
        for c in columns:
            if c in src and c not in IGNORED and not (c.endswith("_code") and c != "province_territory_code"):
                rec[c] = text(src[c])
        rec.update({
            "cabd_id": cid, "entry_classification": classification,
            "data_source_short_name": args.source_name,
            "submitted_on": args.submitted_on,
            "latitude": f"{output_lat:.6f}", "longitude": f"{output_lon:.6f}",
            "use_analysis": "true" if use else "false" if use is False else "",
            "fall_name_2_en": text(src.get("alternative_name")),
            "passability_status_note": inferred_note,
        })
        # Explicitly never populate passability_status_code or other coded fields.
        for c in columns:
            if c.endswith("_code") and c != "province_territory_code":
                rec[c] = ""
        if eligible:
            staging.append(rec)
        review_row = {
            "record_key": key, "cabd_id": cid or raw_id,
            "entry_classification": classification,
            "submitted_lon": f"{lon:.8f}", "submitted_lat": f"{lat:.8f}",
            "current_lon": "" if not current or current[0] is None else current[0],
            "current_lat": "" if not current or current[1] is None else current[1],
            "distance_original_m": "" if dist_original is None else round(dist_original, 2),
            "distance_snapped_m": "" if dist_snapped is None else round(dist_snapped, 2),
            "distance_band": "new feature" if not existing else "unknown" if dist_original is None else
                "0-10m" if dist_original <= 10 else "10-25m" if dist_original <= 25 else
                "25-100m" if dist_original <= 100 else ">100m",
            "wcrp_barrier": text(src.get("wcrp_barrier")),
            "fall_height_m": height, "inferred_passability_note": inferred_note,
            "coded_fields_with_values": ",".join(filled_codes),
            "use_analysis": text(src.get("use_analysis")),
            "approve_record": text(decision.get("approve_record")),
            "approve_move": text(decision.get("approve_move")),
            "source_Move_point": source_move_raw,
            "effective_move": "true" if move is True else "false" if move is False else "",
            "issues": "; ".join(problems),
            "included_in_staging_csv": "yes" if eligible else "no",
        }
        review_row.update({"source_" + c: text(src.get(c)) for c in source_fields})
        review_row["source_geometry_wkt"] = source_geometry_wkt[pos - 1]
        review.append(review_row)
    prefix = args.output_prefix
    review_path = Path(str(prefix) + "_review.csv")
    stage_path = Path(str(prefix) + "_staging.csv")
    write_csv(review_path, list(review[0]) if review else ["record_key", "issues"], review)
    write_csv(stage_path, columns, staging)
    print(f"Input: {len(gdf)}; staging candidates: {len(staging)}; held for review: {len(gdf)-len(staging)}")
    print(f"Review: {review_path}\nStaging CSV: {stage_path}")
    print("No database rows were inserted or updated.")


if __name__ == "__main__":
    main()
