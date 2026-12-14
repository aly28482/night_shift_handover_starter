import argparse
import csv
import hashlib
import json
import time
from collections import defaultdict
from concurrent.futures import ProcessPoolExecutor
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path


HANDOVER_REF = "NOC-9557"
INTERVAL = timedelta(minutes=5)

FIELDS = [
    "ingest_seq",
    "ts",
    "cell_id",
    "site_id",
    "vendor",
    "traffic_bytes",
    "traffic_gb",
    "prb_percent",
    "avail_sec",
    "is_down",
]


def parse_ts(value):
    value = value.strip()
    if value.endswith("Z"):
        value = value[:-1] + "+00:00"
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def load_inventory(path):
    inventory = {}
    with Path(path).open("r", newline="", encoding="utf-8-sig") as handle:
        for row in csv.DictReader(handle):
            inventory[row["cell_id"]] = {
                "site_id": row["site_id"],
                "vendor": row["vendor"],
            }
    return inventory


def normalize_prb(value, vendor):
    if value in (None, ""):
        return None
    prb = float(value)
    if vendor == "CHARLIE" and prb <= 1:
        prb *= 100
    return prb


def read_and_deduplicate(path, inventory):
    best = {}
    source_rows = 0
    duplicates_removed = 0

    with Path(path).open("r", newline="", encoding="utf-8-sig") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            if not row or not row.get("cell_id"):
                continue
            source_rows += 1
            cell_id = row["cell_id"].strip()
            if not cell_id or cell_id == "cell_id" or cell_id not in inventory:
                continue

            key = (cell_id, row["ts"])
            old = best.get(key)
            if old is None:
                best[key] = row
            elif Decimal(row["ingest_seq"]) > Decimal(old["ingest_seq"]):
                best[key] = row
                duplicates_removed += 1
            else:
                duplicates_removed += 1

    return best, source_rows, duplicates_removed


def worker_number(cell_id, workers):
    digest = hashlib.sha1(cell_id.encode("utf-8")).digest()
    return int.from_bytes(digest[:8], "big") % workers


def process_partition(rows, inventory):
    by_cell = defaultdict(list)
    for row in rows:
        by_cell[row["cell_id"]].append(row)

    processed = []
    incidents = []

    for cell_id, cell_rows in by_cell.items():
        cell_rows.sort(key=lambda row: parse_ts(row["ts"]))
        inv = inventory[cell_id]
        previous_counter = None

        for row in cell_rows:
            counter = int(Decimal(row["dl_bytes_total"]))
            if previous_counter is None:
                traffic = 0
            elif counter < previous_counter:
                traffic = counter
            else:
                traffic = counter - previous_counter
            previous_counter = counter

            prb = normalize_prb(row["prb_util"], inv["vendor"])
            if prb is not None and not 0 <= prb <= 100:
                prb = None

            ts = parse_ts(row["ts"])
            down = float(row["avail_sec"]) == 0.0
            processed.append({
                "ingest_seq": row["ingest_seq"],
                "ts": row["ts"],
                "cell_id": cell_id,
                "site_id": inv["site_id"],
                "vendor": inv["vendor"],
                "traffic_bytes": traffic,
                "traffic_gb": traffic / 1e9,
                "prb_percent": "" if prb is None else prb,
                "avail_sec": row["avail_sec"],
                "is_down": int(down),
            })

        run_start = None
        run_last = None
        run_count = 0

        def close_run():
            nonlocal run_start, run_last, run_count
            if run_count >= 2:
                incidents.append({
                    "cell_id": cell_id,
                    "site_id": inv["site_id"],
                    "start_utc": run_start.isoformat().replace("+00:00", "Z"),
                    "end_utc": (run_last + INTERVAL).isoformat().replace("+00:00", "Z"),
                })

        for row in processed[-len(cell_rows):]:
            ts = parse_ts(row["ts"])
            if row["is_down"] == 1:
                if run_last is not None and ts - run_last == INTERVAL:
                    run_last = ts
                    run_count += 1
                else:
                    close_run()
                    run_start = ts
                    run_last = ts
                    run_count = 1
            else:
                close_run()
                run_start = None
                run_last = None
                run_count = 0
        close_run()

    processed.sort(key=lambda row: (row["cell_id"], parse_ts(row["ts"])))
    return processed, incidents


def merge_intervals(intervals):
    if not intervals:
        return []
    intervals = sorted(intervals, key=lambda item: (item["start"], item["end"]))
    merged = [dict(intervals[0])]
    for interval in intervals[1:]:
        current = merged[-1]
        if interval["start"] <= current["end"]:
            current["end"] = max(current["end"], interval["end"])
            current["cell_ids"] = sorted(set(current["cell_ids"]) | set(interval["cell_ids"]))
        else:
            merged.append(dict(interval))
    return merged


def merge_site_incidents(cell_incident_files, maintenance_path=None):
    cell_incidents = []
    for path in cell_incident_files:
        with Path(path).open("r", newline="", encoding="utf-8-sig") as handle:
            reader = csv.DictReader(handle)
            for row in reader:
                cell_incidents.append({
                    "cell_id": row["cell_id"],
                    "site_id": row["site_id"],
                    "start": parse_ts(row["start_utc"]),
                    "end": parse_ts(row["end_utc"]),
                })

    by_site = defaultdict(list)
    for incident in cell_incidents:
        by_site[incident["site_id"]].append({
            "start": incident["start"],
            "end": incident["end"],
            "cell_ids": [incident["cell_id"]],
        })

    maintenance = []
    if maintenance_path:
        with Path(maintenance_path).open("r", newline="", encoding="utf-8-sig") as handle:
            for row in csv.DictReader(handle):
                start = datetime.strptime(row["start_ist"], "%Y-%m-%d %H:%M")
                end = datetime.strptime(row["end_ist"], "%Y-%m-%d %H:%M")
                ist = timezone(timedelta(hours=5, minutes=30))
                maintenance.append({
                    "site_id": row["site_id"],
                    "start": start.replace(tzinfo=ist).astimezone(timezone.utc),
                    "end": end.replace(tzinfo=ist).astimezone(timezone.utc),
                    "ticket": row["ticket"],
                })

    incidents = []
    for site_id, intervals in by_site.items():
        for interval in merge_intervals(intervals):
            planned = None
            for ticket in maintenance:
                if ticket["site_id"] == site_id:
                    if interval["start"] < ticket["end"] and interval["end"] > ticket["start"]:
                        planned = ticket
                        break
            incidents.append({
                "site_id": site_id,
                "start_utc": interval["start"].isoformat().replace("+00:00", "Z"),
                "end_utc": interval["end"].isoformat().replace("+00:00", "Z"),
                "cell_ids": sorted(set(interval["cell_ids"])),
                "planned": planned is not None,
                "classification": "planned" if planned is not None else "unplanned",
                "maintenance_ticket": planned["ticket"] if planned is not None else None,
            })

    incidents.sort(key=lambda item: (parse_ts(item["start_utc"]), item["site_id"]))
    return incidents


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--workers", type=int, default=1)
    parser.add_argument("--out", default="output")
    args = parser.parse_args()

    if args.workers < 1:
        parser.error("--workers must be at least 1")

    data_dir = Path("data")
    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)

    stage_start = time.perf_counter()
    inventory = load_inventory(data_dir / "cells.csv")
    best, source_rows, duplicates_removed = read_and_deduplicate(
        data_dir / "kpi_5min.csv", inventory
    )
    stage1_seconds = time.perf_counter() - stage_start

    partitions = [[] for _ in range(args.workers)]
    for row in best.values():
        partitions[worker_number(row["cell_id"], args.workers)].append(row)

    processing_start = time.perf_counter()
    if args.workers == 1:
        worker_results = [process_partition(partitions[0], inventory)]
    else:
        with ProcessPoolExecutor(max_workers=args.workers) as executor:
            worker_results = list(executor.map(
                process_partition,
                partitions,
                [inventory] * args.workers,
            ))
    processing_seconds = time.perf_counter() - processing_start

    all_rows = []
    incident_rows = []
    for worker in range(args.workers):
        processed, incidents = worker_results[worker]
        all_rows.extend(processed)
        incident_rows.extend(incidents)

        processed_path = out_dir / f"processed_{worker}.csv"
        with processed_path.open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=FIELDS)
            writer.writeheader()
            writer.writerows(processed)

    all_rows.sort(key=lambda row: (row["cell_id"], parse_ts(row["ts"])))

    incident_paths = []
    for worker in range(args.workers):
        processed, incidents = worker_results[worker]
        incident_path = out_dir / f"cell_incidents_{worker}.csv"
        incident_paths.append(incident_path)
        with incident_path.open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=[
                "cell_id", "site_id", "start_utc", "end_utc"
            ])
            writer.writeheader()
            writer.writerows(incidents)

    incidents = merge_site_incidents(incident_paths, data_dir / "maintenance.csv")
    with (out_dir / "incidents.json").open("w", encoding="utf-8") as handle:
        json.dump(incidents, handle, indent=2)

    total_bytes = sum(int(row["traffic_bytes"]) for row in all_rows)
    valid_prb = [float(row["prb_percent"])
                 for row in all_rows if row["prb_percent"] not in ("", None)]
    mean_prb = sum(valid_prb) / len(valid_prb) if valid_prb else None

    summary = {
        "handover_ref": HANDOVER_REF,
        "source_rows": source_rows,
        "clean_readings": len(all_rows),
        "duplicates_removed": duplicates_removed,
        "total_traffic_gb": round(total_bytes / 1e9, 2),
        "mean_prb_percent": round(mean_prb, 2) if mean_prb is not None else None,
        "unplanned_incidents": sum(item["classification"] == "unplanned" for item in incidents),
        "planned_incidents": sum(item["classification"] == "planned" for item in incidents),
        "incident_count": len(incidents),
        "workers": args.workers,
        "stage1_seconds": round(stage1_seconds, 3),
        "processing_seconds": round(processing_seconds, 3),
        "rows_per_second": round(source_rows / processing_seconds, 1) if processing_seconds else None,
        "sleeping_cell_suspects": [],
        "sleeping_cell_note": "Sleeping-cell rule has not been implemented: use the exact criterion in the assessment brief/change request; do not guess.",
    }

    with (out_dir / "summary.json").open("w", encoding="utf-8") as handle:
        json.dump(summary, handle, indent=2)

    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
