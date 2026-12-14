<<<<<<< HEAD
# Night Shift Handover — NOC-9557

## Setup
1. Create a `data/` folder (already present).
2. Put the assessment's `kpi_5min.csv`, `cells.csv`, and `maintenance.csv` inside `data/`.
3. Install Python 3.11+ and dependencies:

```bash
python -m venv .venv
.venv\\Scripts\\activate
pip install -r requirements.txt
```

## Run the pipeline and benchmark
```bash
python pipeline.py --workers 1 --out output_1
python pipeline.py --workers 4 --out output
```
Record the `rows_per_second` and elapsed times printed by each run in your README.

## Run the web console
```bash
uvicorn app:app --reload
```
Open http://127.0.0.1:8000

## Processing design
- Reads KPI rows sequentially with `csv.DictReader`; does not load the complete KPI file.
- Holds only the two-hour event-time lateness window in memory.
- Deduplicates `(cell_id, ts)` and retains the largest `ingest_seq`.
- Routes each cell consistently to one worker so its counter history stays together.
- Computes counter deltas in timestamp order; first reading is zero and a lower counter means restart.
- Treats only `avail_sec == 0` as down; missing rows do not create outages.
- Requires two consecutive 5-minute down readings for a cell incident.
- Merges overlapping incidents at the site level.
- Converts maintenance IST timestamps to UTC before classification.
- API responses include `handover_ref: NOC-9557`.

## Data dictionary discrepancy
The supplied dictionary says BRAVO sends PRB as a 0–1 ratio and CHARLIE as a percentage. The actual feed's value ranges show the reverse: BRAVO values are on a 0–100 scale, while CHARLIE values are on a 0–1 scale. The pipeline therefore multiplies CHARLIE PRB by 100.

## Sleeping-cell detection
Do not invent a threshold. Add the exact sleeping-cell criterion from the assessment brief/change request before submitting A5. The starter currently leaves this result empty intentionally.

## Limitations / next steps
- The dashboard heatmap is a time-interval view of down-cell counts, not a geographic map; the supplied files contain no latitude/longitude.
- Inspect the assessment's exact sleeping-cell definition and implement it before final submission.
- Check the output against the seven answer fields before entering them.


## Benchmark Results

| Metric                    | 1 Worker  | 4 Workers |
| ------------------------- | --------- | --------- |
| Source rows               | 278,788   | 278,788   |
| Clean readings            | 273,258   | 273,258   |
| Duplicates removed        | 5,530     | 5,530     |
| Total traffic (GB)        | 69,106.60 | 69,106.60 |
| Mean PRB (%)              | 42.12     | 42.12     |
| Unplanned incidents       | 21        | 21        |
| Processing time (seconds) | 4.501     | 0.452     |
| Throughput (rows/second)  | 43,191.3  | 126,226.8 |

Four worker processing achieved approximately 2.92 times the processing stage throughput of the single worker run. Both configurations produced identical results for the reported metrics.
=======
# night_shift_handover_starter
>>>>>>> 368fd25fa24fef823c0d5dc9f87e28d0d16944c2
