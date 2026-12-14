import csv
import json
from collections import Counter
from pathlib import Path

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse

from pipeline import parse_ts

BASE = Path(__file__).resolve().parent
OUT = BASE / "output"

app = FastAPI()


def read_json(path: Path):
    if not path.exists():
        raise HTTPException(status_code=404, detail=f"{path.name} not found. Run the pipeline first.")
    return json.loads(path.read_text(encoding="utf-8"))


@app.get("/")
def index():
    return FileResponse(BASE / "dashboard.html")


@app.get("/api/summary")
def summary():
    return read_json(OUT / "summary.json")


@app.get("/api/incidents")
def incidents():
    data = read_json(OUT / "incidents.json")
    # The dashboard expects {"incidents": [...]}; accept either shape from the file.
    if isinstance(data, dict) and "incidents" in data:
        return data
    return {"incidents": data}


@app.get("/api/timeline")
def timeline():
    files = sorted(OUT.glob("processed_*.csv"))
    if not files:
        raise HTTPException(status_code=404, detail="No processed_*.csv files found in output/.")

    down_per_interval = Counter()

    for path in files:
        with path.open("r", newline="", encoding="utf-8-sig") as f:
            for row in csv.DictReader(f):
                # Register every timestamp, even when nothing is down,
                # so quiet intervals appear as 0 on the chart.
                down_per_interval[row["ts"]] += int(row["is_down"])

    ordered = sorted(down_per_interval.items(), key=lambda kv: parse_ts(kv[0]))
    return {
        "intervals": [{"timestamp": ts, "down_cells": n} for ts, n in ordered]
    }


@app.get("/api/sleeping-cells")
def sleeping_cells():
    # Your dashboard also calls this endpoint. Without it, the whole page fails to load.
    return {"suspects": [], "note": "Sleeping-cell rule not implemented yet."}