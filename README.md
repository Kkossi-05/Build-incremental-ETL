# SWYNEX Task 2: Build Incremental ETL (simulated retail ETL)

Incremental load of `practice-data.csv` using an **`updated_at` watermark** and an **upsert by `order_id`**.
Python 3 standard library only (csv, sqlite3). Target is a local SQLite file. All data is synthetic or derived from the supplied practice file; no credentials, no personal data.

## How it works
1. **Read** the source CSV as text (nothing coerced). A missing, empty or wrong-schema file returns `ERROR` and changes nothing.
2. **Validate** each row against the data dictionary; invalid rows are **rejected with a reason** (table `rejects`), never silently fixed.
3. **Watermark filter:** keep only rows with `updated_at` strictly greater than the stored watermark (the max `updated_at` already loaded).
4. **Collapse duplicates** inside the batch: the latest row per `order_id` wins.
5. **Upsert by `order_id`:** insert if new; update only if the incoming `updated_at` is newer.
6. **Commit** data, new watermark and run log in **one transaction**. A failed load rolls back and leaves the watermark untouched.

## Structure
- `etl.py`: the ETL code (deliverable)
- `run_tests.py`: runs all validation cases and writes the evidence
- `data/practice-data.csv`, `data/data-dictionary.csv`: supplied inputs (unchanged)
- `tests/`: test inputs. Files ending `_SYNTHETIC.csv` are synthetic; `baseline_rows_001-100_DERIVED.csv` is the first 100 rows of the practice file
- `output/`: `warehouse_demo.db` (target), `target_orders.csv`, `etl_runs.csv` (run log), `rejects.csv`, `test_log.txt`, `validation-template.csv` (completed), `evidence/T01-T05.json`

## Reproduce
```
python run_tests.py                                   # rebuilds output/ and runs T01-T05 (no install needed)
python etl.py data/practice-data.csv --db output/my.db   # run the ETL yourself
python etl.py --export-orders output/orders.csv --db output/my.db
```

## Workflow (original to output)
`data/practice-data.csv` -> `etl.py` (validate, watermark, dedupe, upsert) -> `output/warehouse_demo.db` -> `output/target_orders.csv`.
Rejected rows go to `rejects`; every run is logged in `etl_runs`.

## Baseline (input from the preceding task)
Task 1 produced a profile report, not a dataset, so a small baseline was reconstructed from the supplied input: **rows 1-100 of the practice file** are loaded first. The full practice file is then loaded incrementally: the watermark skips the 100 known rows and loads the 60 new ones.

## Documented constraints (violations are rejected)
`event_id` = `EVENT-####`; `order_id` = `ORDER-####`; `updated_at` = valid `YYYY-MM-DDTHH:MM:SSZ` (UTC); `amount` numeric and >= 0; no blank fields. Missing values are reported, never replaced. Field units: `amount` has no documented unit in the data dictionary, so none is assumed.

## Validation (expected vs observed, all with evidence)
| Test | Case | Result |
|---|---|---|
| T01 | Normal: baseline, then full re-read filtered by watermark | PASS |
| T02 | Missing or empty input (header-only, 0-byte, missing file, missing columns) | PASS |
| T03 | Constraint violation (5 invalid rows rejected, 1 valid row loaded) | PASS |
| T04 | Upsert: 3 updates, 2 inserts, 1 stale row skipped, 1 in-batch duplicate collapsed | PASS |
| T05 | Idempotency: rerunning a batch changes nothing | PASS |

Details: `output/validation-template.csv`, `output/test_log.txt`, `output/evidence/`.

## Assumptions
- `order_id` is the business key for upserts (per the task). `event_id` is stored but not used as a key.
- `updated_at` is UTC ISO-8601 with a `Z` suffix, so string comparison equals chronological comparison.
- The practice file contains one row per order, so updates are demonstrated with a labeled synthetic batch.

## Limitations
- **Strict `>` watermark:** a late row carrying a timestamp equal to or older than the watermark is skipped. Late-arriving data would need a lookback window or a full reload.
- **Hard deletes** in the source are not detected (the source has no delete flag).
- Single-process and file-based; no concurrent runs, no cloud target.
- Dates only validated for format and calendar validity, not business plausibility (e.g. future dates).
- Perfectly hourly timestamps in the practice file indicate synthetic data; results will not necessarily generalise to production feeds.
