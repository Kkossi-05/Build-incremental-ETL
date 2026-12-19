"""Runs all validation cases against etl.py and writes real evidence.
Expected values are written BEFORE running; observed values come from the actual runs.
Usage: python run_tests.py
"""
import csv, hashlib, json, os, shutil, sqlite3
import etl

OUT, EV = "output", "output/evidence"
DB = f"{OUT}/warehouse_demo.db"
BASELINE = "tests/baseline_rows_001-100_DERIVED.csv"
shutil.rmtree(OUT, ignore_errors=True); os.makedirs(EV)

# Baseline = first 100 rows of the supplied practice file (Task 1 produced a profile, not a dataset).
with open("data/practice-data.csv", newline="") as f: lines = f.read().splitlines(keepends=True)
with open(BASELINE, "w", newline="") as f: f.writelines(lines[:101])      # header + 100 rows

def checksum():
    con = sqlite3.connect(DB)
    rows = con.execute("SELECT * FROM orders ORDER BY order_id").fetchall(); con.close()
    return hashlib.sha256(repr(rows).encode()).hexdigest()[:12]
def q(sql, *a):
    con = sqlite3.connect(DB); r = con.execute(sql, a).fetchall(); con.close(); return r
def count(): return q("SELECT COUNT(*) FROM orders")[0][0]
def keys(s, *k): return {x: s[x] for x in k}
def save(name, obj): json.dump(obj, open(f"{EV}/{name}.json", "w"), indent=2)

results = {}

# ---- T01 Normal: baseline, then a full re-read of the practice file (watermark must filter) ----
exp = ("Run 1 (baseline, 100 rows): inserted=100, watermark=2026-01-05T11:00:00Z. "
       "Run 2 (full 160-row practice file): skipped_by_watermark=100, inserted=60, updated=0, "
       "watermark=2026-01-07T23:00:00Z, 160 rows in target.")
r1 = etl.run_etl(BASELINE, DB); r2 = etl.run_etl("data/practice-data.csv", DB); n = count()
obs = (f"Run 1: inserted={r1['rows_inserted']}, watermark={r1['watermark_after']}. Run 2: skipped_by_watermark="
       f"{r2['rows_skipped_by_watermark']}, inserted={r2['rows_inserted']}, updated={r2['rows_updated']}, "
       f"watermark={r2['watermark_after']}, target rows={n}.")
ok = (r1["rows_inserted"] == 100 and r1["watermark_after"] == "2026-01-05T11:00:00Z" and r2["rows_skipped_by_watermark"] == 100
      and r2["rows_inserted"] == 60 and r2["rows_updated"] == 0 and r2["watermark_after"] == "2026-01-07T23:00:00Z" and n == 160)
save("T01", {"run1": r1, "run2": r2, "target_rows": n}); results["T01"] = ("Normal input: baseline then incremental load", exp, obs, ok, "output/evidence/T01.json")

# ---- T04 Upsert: updates, new orders, stale row, in-batch duplicate ----
exp = ("7 rows read. ORDER-0010/0020/0030 updated (3), ORDER-0161/0162 inserted (2), stale ORDER-0005 (older than watermark) "
       "skipped_by_watermark=1, duplicate ORDER-0030 collapsed=1 with the latest row winning (pending, 123). "
       "ORDER-0005 unchanged. 162 rows; watermark=2026-01-08T05:00:00Z.")
before5 = q("SELECT * FROM orders WHERE order_id='ORDER-0005'")
s = etl.run_etl("tests/batch_updates_SYNTHETIC.csv", DB); n = count()
o30 = q("SELECT status,amount FROM orders WHERE order_id='ORDER-0030'")[0]; after5 = q("SELECT * FROM orders WHERE order_id='ORDER-0005'")
o10 = q("SELECT status,amount FROM orders WHERE order_id='ORDER-0010'")[0]
obs = (f"read={s['rows_read']}, updated={s['rows_updated']}, inserted={s['rows_inserted']}, skipped_by_watermark="
       f"{s['rows_skipped_by_watermark']}, collapsed={s['rows_collapsed_in_batch']}; ORDER-0030={o30}; ORDER-0010={o10}; "
       f"ORDER-0005 unchanged={before5 == after5}; rows={n}; watermark={s['watermark_after']}.")
ok = (s["rows_read"] == 7 and s["rows_updated"] == 3 and s["rows_inserted"] == 2 and s["rows_skipped_by_watermark"] == 1
      and s["rows_collapsed_in_batch"] == 1 and o30 == ("pending", 123) and before5 == after5 and n == 162
      and s["watermark_after"] == "2026-01-08T05:00:00Z")
save("T04", {"run": s, "ORDER-0030": o30, "ORDER-0010": o10, "ORDER-0005_unchanged": before5 == after5}); results["T04"] = ("Upsert: updates, new rows, stale row, in-batch duplicate", exp, obs, ok, "output/evidence/T04.json")

# ---- T05 Idempotency: rerun the same batch ----
exp = "Rerun of the same batch changes nothing: inserted=0, updated=0, status NO_NEW_DATA, table checksum and watermark unchanged."
c0 = checksum(); w0 = q("SELECT value FROM etl_state")[0][0]
s = etl.run_etl("tests/batch_updates_SYNTHETIC.csv", DB); c1 = checksum(); w1 = q("SELECT value FROM etl_state")[0][0]
obs = f"status={s['status']}, inserted={s['rows_inserted']}, updated={s['rows_updated']}, skipped_by_watermark={s['rows_skipped_by_watermark']}; checksum {c0} -> {c1}; watermark {w0} -> {w1}."
ok = s["status"] == "NO_NEW_DATA" and s["rows_inserted"] == 0 and s["rows_updated"] == 0 and c0 == c1 and w0 == w1
save("T05", {"run": s, "checksum_before": c0, "checksum_after": c1}); results["T05"] = ("Idempotency: rerun same batch", exp, obs, ok, "output/evidence/T05.json")

# ---- T02 Empty / missing input (against a NON-empty target) ----
exp = ("Header-only file -> NO_NEW_DATA; 0-byte file -> ERROR; missing file -> ERROR; file with missing columns -> ERROR. "
       "No crash, target checksum and watermark unchanged after all four.")
c0 = checksum(); w0 = q("SELECT value FROM etl_state")[0][0]
cases = {"header_only": "tests/header_only.csv", "empty_0bytes": "tests/empty_0bytes.csv",
         "missing_file": "tests/does_not_exist.csv", "missing_columns": "tests/missing_columns_SYNTHETIC.csv"}
runs = {k: etl.run_etl(p, DB) for k, p in cases.items()}
c1 = checksum(); w1 = q("SELECT value FROM etl_state")[0][0]
obs = "; ".join(f"{k}={v['status']}" for k, v in runs.items()) + f"; checksum {c0} -> {c1}; watermark {w0} -> {w1}; no crash."
ok = (runs["header_only"]["status"] == "NO_NEW_DATA" and all(runs[k]["status"] == "ERROR" for k in ("empty_0bytes", "missing_file", "missing_columns"))
      and c0 == c1 and w0 == w1)
save("T02", {"runs": runs, "checksum_before": c0, "checksum_after": c1}); results["T02"] = ("Missing or empty input", exp, obs, ok, "output/evidence/T02.json")

# ---- T03 Constraint violation: invalid rows are rejected, valid row still loads ----
exp = ("6 rows read: 1 valid (ORDER-0170) loaded; 5 rejected with reasons (blank order_id, non-numeric amount, negative amount, "
       "invalid timestamp, bad order_id pattern). Rejected rows NOT in target; nothing auto-fixed; status SUCCESS_WITH_REJECTS; "
       "watermark=2026-01-09T00:00:00Z; 163 rows.")
s = etl.run_etl("tests/batch_invalid_SYNTHETIC.csv", DB); n = count()
rej = q("SELECT line_no,reason FROM rejects ORDER BY line_no")
leaked = q("SELECT COUNT(*) FROM orders WHERE order_id IN ('ORDER-0172','ORDER-0173','ORDER-0174','BADID-9','')")[0][0]
obs = (f"status={s['status']}, read={s['rows_read']}, rejected={s['rows_rejected']}, inserted={s['rows_inserted']}; "
       f"reasons={[r[1] for r in rej]}; rejected rows in target={leaked}; rows={n}; watermark={s['watermark_after']}.")
ok = (s["status"] == "SUCCESS_WITH_REJECTS" and s["rows_rejected"] == 5 and s["rows_inserted"] == 1 and leaked == 0 and n == 163
      and s["watermark_after"] == "2026-01-09T00:00:00Z")
save("T03", {"run": s, "rejects": rej}); results["T03"] = ("Constraint violation: invalid rows", exp, obs, ok, "output/evidence/T03.json")

# ---- Outputs ----
etl.export_orders(DB, f"{OUT}/target_orders.csv")
con = sqlite3.connect(DB)
for tbl, fn in (("etl_runs", "etl_runs.csv"), ("rejects", "rejects.csv")):
    cur = con.execute(f"SELECT * FROM {tbl}")
    with open(f"{OUT}/{fn}", "w", newline="") as f:
        w = csv.writer(f); w.writerow([d[0] for d in cur.description]); w.writerows(cur.fetchall())
con.close()
with open(f"{OUT}/validation-template.csv", "w", newline="") as f:
    w = csv.writer(f); w.writerow(["test_id", "test_case", "expected", "observed", "pass_fail", "evidence"])
    for t in ("T01", "T02", "T03", "T04", "T05"):
        name, exp, obs, ok, ev = results[t]; w.writerow([t, name, exp, obs, "PASS" if ok else "FAIL", ev])
with open(f"{OUT}/test_log.txt", "w") as f:
    for t in ("T01", "T04", "T05", "T02", "T03"):
        name, exp, obs, ok, ev = results[t]
        f.write(f"[{t}] {name}\n  EXPECTED: {exp}\n  OBSERVED: {obs}\n  RESULT:   {'PASS' if ok else 'FAIL'}\n\n")
print(open(f"{OUT}/test_log.txt").read())
raise SystemExit(0 if all(r[3] for r in results.values()) else 1)
