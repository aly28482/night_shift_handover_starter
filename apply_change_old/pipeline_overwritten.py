
import csv
import json
import argparse
from collections import defaultdict
from decimal import Decimal
from pathlib import Path

from pipeline import (
    HANDOVER_REF,
    INTERVAL,
    load_inventory,
    normalize_prb,
    parse_ts,
    merge_site_incidents,
)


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

INCIDENT_FIELDS = [
    "cell_id",
    "site_id",
    "start_utc",
    "end_utc",
    "down_intervals",
]


def read_best_rows(path, allowed_cells=None, record_unmatched=False):
    """
    Keep the highest numeric ingest_seq for every
    (cell_id, timestamp) pair.

    Repeated header rows are ignored.
    """
    best = {}
    rejected = []

    with path.open("r", newline="", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)

        for row in reader:
            cell = row.get("cell_id", "").strip()

            # Ignore repeated headers and empty rows.
            if not cell or cell == "cell_id":
                continue

            # Ignore cells that are not in the allowed set.
            if allowed_cells is not None and cell not in allowed_cells:
                if record_unmatched:
                    rejected.append({
                        **row,
                        "reason": "Cell ID absent from inventory",
                    })
                continue

            key = (cell, row["ts"])
            old = best.get(key)

            if (
                old is None
                or Decimal(row["ingest_seq"])
                > Decimal(old["ingest_seq"])
            ):
                best[key] = row

    return best, rejected


def calculate_affected_readings(merged_rows, inventory):
    """
    Recalculate traffic and PRB for affected cells.

    Traffic:
    - First reading = 0
    - Normal counter = current - previous
    - Counter reset = current counter
    """
    by_cell = defaultdict(list)

    for row in merged_rows.values():
        by_cell[row["cell_id"]].append(row)

    updated_rows = []
    invalid_prb = []

    for cell_id, rows in by_cell.items():

        rows.sort(key=lambda r: parse_ts(r["ts"]))

        inv = inventory[cell_id]
        vendor = inv["vendor"]

        previous_counter = None

        for row in rows:

            counter = int(Decimal(row["dl_bytes_total"]))

            if previous_counter is None:
                traffic = 0

            elif counter < previous_counter:
                # Counter reset.
                traffic = counter

            else:
                traffic = counter - previous_counter

            previous_counter = counter

            # Normalize vendor-specific PRB encoding.
            prb = normalize_prb(row["prb_util"], vendor)

            # Exclude out-of-range PRB values from the mean.
            # Keep the underlying reading.
            if prb is not None and not (0 <= prb <= 100):

                invalid_prb.append({
                    "cell_id": cell_id,
                    "ts": row["ts"],
                    "ingest_seq": row["ingest_seq"],
                    "original_prb": row["prb_util"],
                    "normalized_prb": prb,
                })

                prb = None

            down = float(row["avail_sec"]) == 0.0

            updated_rows.append({
                "ingest_seq": row["ingest_seq"],
                "ts": row["ts"],
                "cell_id": cell_id,
                "site_id": inv["site_id"],
                "vendor": vendor,
                "traffic_bytes": traffic,
                "traffic_gb": traffic / 1e9,
                "prb_percent": "" if prb is None else prb,
                "avail_sec": row["avail_sec"],
                "is_down": int(down),
            })

    return updated_rows, invalid_prb


def calculate_three_interval_incidents(all_rows, output_path):
    """
    A cell incident requires at least three consecutive
    down intervals.

    Missing intervals break the consecutive sequence.
    A non-down reading also breaks the sequence.
    """
    by_cell = defaultdict(list)

    for row in all_rows:
        by_cell[row["cell_id"]].append(row)

    with output_path.open("w", newline="", encoding="utf-8") as f:

        writer = csv.DictWriter(
            f,
            fieldnames=INCIDENT_FIELDS,
        )
        writer.writeheader()

        for cell_id, rows in by_cell.items():

            rows.sort(key=lambda r: parse_ts(r["ts"]))

            site_id = rows[0]["site_id"]

            run_start = None
            run_last = None
            run_count = 0

            def close_run():
                if run_count >= 3:
                    writer.writerow({
                        "cell_id": cell_id,
                        "site_id": site_id,
                        "start_utc": (
                            run_start.isoformat().replace("+00:00", "Z")
                        ),
                        "end_utc": (
                            (run_last + INTERVAL)
                            .isoformat()
                            .replace("+00:00", "Z")
                        ),
                        "down_intervals": run_count,
                    })

            for row in rows:

                ts = parse_ts(row["ts"])
                down = int(row["is_down"]) == 1

                if down:

                    if (
                        run_last is not None
                        and ts - run_last == INTERVAL
                    ):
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

            # Close any remaining outage at the end of the cell's data.
            close_run()


def main(data_dir, base_dir, out_dir):

    out_dir.mkdir(parents=True, exist_ok=True)

    # -------------------------------------------------
    # 1. Load inventory.
    # -------------------------------------------------

    inventory = load_inventory(data_dir / "cells.csv")

    recognised_cells = set(inventory)

    # -------------------------------------------------
    # 2. Read late batch and deduplicate it.
    # -------------------------------------------------

    late_best, rejected = read_best_rows(
        data_dir / "kpi_late.csv",
        recognised_cells,
        record_unmatched=True,
    )

    affected_cells = {
        cell_id
        for cell_id, timestamp in late_best
    }

    # -------------------------------------------------
    # 3. Read only affected cells from original feed.
    # -------------------------------------------------

    original_best, _ = read_best_rows(
        data_dir / "kpi_5min.csv",
        affected_cells,
    )

    # -------------------------------------------------
    # 4. Merge original and late readings using R1.
    # -------------------------------------------------

    merged = dict(original_best)

    new_readings = 0
    replacements = 0
    ignored = 0

    for key, late_row in late_best.items():

        old = merged.get(key)

        if old is None:

            merged[key] = late_row
            new_readings += 1

        elif (
            Decimal(late_row["ingest_seq"])
            > Decimal(old["ingest_seq"])
        ):

            merged[key] = late_row
            replacements += 1

        else:
            ignored += 1

    print("\nLATE BATCH MERGE")
    print("----------------")
    print("Unique recognised late readings:", len(late_best))
    print("Affected cells:", len(affected_cells))
    print("New readings:", new_readings)
    print("Replacements:", replacements)
    print("Late readings ignored:", ignored)
    print("Unrecognised late rows:", len(rejected))

    # -------------------------------------------------
    # 5. Recalculate affected cells.
    # -------------------------------------------------

    updated_affected, invalid_prb = calculate_affected_readings(
        merged,
        inventory,
    )

    # -------------------------------------------------
    # 6. Reuse unaffected processed rows from baseline.
    # -------------------------------------------------

    processed_files = sorted(
        base_dir.glob("processed_*.csv")
    )

    if not processed_files:
        raise FileNotFoundError(
            f"No processed_*.csv files found in {base_dir}. "
            "Check that --base points to your original 4-worker output."
        )

    all_rows = []
    baseline_clean_readings = 0

    for path in processed_files:

        with path.open(
            "r",
            newline="",
            encoding="utf-8-sig",
        ) as f:

            reader = csv.DictReader(f)

            for row in reader:

                baseline_clean_readings += 1

                # Retain baseline data for unaffected cells.
                if row["cell_id"] not in affected_cells:
                    all_rows.append(row)

    # Replace all baseline readings for affected cells
    # with the recalculated readings.
    all_rows.extend(updated_affected)

    all_rows.sort(
        key=lambda r: (
            r["cell_id"],
            parse_ts(r["ts"]),
        )
    )

    # -------------------------------------------------
    # 7. Write updated processed readings.
    # -------------------------------------------------

    processed_path = out_dir / "updated_processed.csv"

    with processed_path.open(
        "w",
        newline="",
        encoding="utf-8",
    ) as f:

        writer = csv.DictWriter(
            f,
            fieldnames=FIELDS,
        )

        writer.writeheader()
        writer.writerows(all_rows)

    # -------------------------------------------------
    # 8. Calculate updated traffic and PRB.
    # -------------------------------------------------

    total_bytes = sum(
        int(r["traffic_bytes"])
        for r in all_rows
    )

    valid_prb = []

    for row in all_rows:

        value = row["prb_percent"]

        if value in ("", None):
            continue

        value = float(value)

        if 0 <= value <= 100:
            valid_prb.append(value)

    mean_prb = (
        sum(valid_prb) / len(valid_prb)
        if valid_prb
        else None
    )

    # -------------------------------------------------
    # 9. Apply the new three-interval incident rule.
    # -------------------------------------------------

    incident_path = (
        out_dir / "cell_incidents_3_interval.csv"
    )

    calculate_three_interval_incidents(
        all_rows,
        incident_path,
    )

    # -------------------------------------------------
    # 10. Merge site incidents and classify maintenance.
    # -------------------------------------------------

    incidents = merge_site_incidents(
        [incident_path],
        data_dir / "maintenance.csv",
    )

    with (out_dir / "incidents.json").open(
        "w",
        encoding="utf-8",
    ) as f:

        json.dump(incidents, f, indent=2)

    # -------------------------------------------------
    # 11. Save data-quality exceptions.
    # -------------------------------------------------

    with (out_dir / "invalid_prb_rows.json").open(
        "w",
        encoding="utf-8",
    ) as f:

        json.dump(invalid_prb, f, indent=2)

    with (out_dir / "rejected_late_rows.json").open(
        "w",
        encoding="utf-8",
    ) as f:

        json.dump(rejected, f, indent=2)

    # -------------------------------------------------
    # 12. Create updated summary.
    # -------------------------------------------------

    updated_clean_readings = (
        baseline_clean_readings + new_readings
    )

    summary = {
        "handover_ref": HANDOVER_REF,

        "baseline_clean_readings": baseline_clean_readings,
        "new_readings": new_readings,
        "replacements": replacements,
        "updated_clean_readings": updated_clean_readings,

        "affected_cells": len(affected_cells),

        "total_traffic_gb": round(
            total_bytes / 1e9,
            2,
        ),

        "mean_prb_percent": (
            round(mean_prb, 2)
            if mean_prb is not None
            else None
        ),

        "unplanned_incidents": sum(
            x["classification"] == "unplanned"
            for x in incidents
        ),

        "planned_incidents": sum(
            x["classification"] == "planned"
            for x in incidents
        ),

        "incident_count": len(incidents),

        "incident_rule": "3 consecutive down intervals",

        "invalid_prb_rows": len(invalid_prb),

        "unrecognised_late_rows": len(rejected),
    }

    summary_path = out_dir / "summary_change.json"

    with summary_path.open(
        "w",
        encoding="utf-8",
    ) as f:

        json.dump(summary, f, indent=2)

    # -------------------------------------------------
    # 13. Display final results.
    # -------------------------------------------------

    print("\nCHANGE REQUEST RESULTS")
    print("----------------------")
    print(json.dumps(summary, indent=2))

    print("\nGenerated files:")
    print("1.", processed_path)
    print("2.", incident_path)
    print("3.", out_dir / "incidents.json")
    print("4.", out_dir / "summary_change.json")
    print("5.", out_dir / "invalid_prb_rows.json")
    print("6.", out_dir / "rejected_late_rows.json")


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--data",
        default="data",
    )

    parser.add_argument(
        "--base",
        default="output",
    )

    parser.add_argument(
        "--out",
        default="output_change",
    )

    args = parser.parse_args()

    main(
        Path(args.data),
        Path(args.base),
        Path(args.out),
    )
