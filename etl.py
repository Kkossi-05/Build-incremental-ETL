"""Incremental ETL: updated_at watermark + upsert by order_id (SQLite target, stdlib only).

Usage:
    python etl.py SOURCE.csv [--db output/warehouse.db]
    python etl.py --export-orders output/target_orders.csv [--db output/warehouse.db]

Rules (see README):
  * Source is read as text. Nothing is coerced or filled in; bad rows are rejected with a reason.
  * Only rows with updated_at strictly greater than the stored watermark are processed.
  * Within a batch, the latest row per order_id wins.
  * Upsert by order_id: insert if new, update only if the incoming updated_at is newer.
  * Watermark and data are committed in ONE transaction, so a failed run changes nothing.
"""
import argparse, csv, json, math, os, re, sqlite3, sys
from datetime import datetime

COLS = ["event_id", "order_id", "updated_at", "region", "amount", "status"]
EVENT_RE = re.compile(r"^EVENT-\d{4}$")
ORDER_RE = re.compile(r"^ORDER-\d{4}$")
TS_RE = re.compile(r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$")

SCHEMA = """
CREATE TABLE IF NOT EXISTS orders(
  order_id TEXT PRIMARY KEY, event_id TEXT NOT NULL, updated_at TEXT NOT NULL,
  region TEXT NOT NULL, amount NUMERIC NOT NULL, status TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS etl_state(key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS etl_runs(
  run_id INTEGER PRIMARY KEY AUTOINCREMENT, source TEXT, status TEXT, message TEXT,
  rows_read INT, rows_rejected INT, rows_skipped_by_watermark INT, rows_collapsed_in_batch INT,
  rows_inserted INT, rows_updated INT, watermark_before TEXT, watermark_after TEXT);
CREATE TABLE IF NOT EXISTS rejects(run_id INT, source TEXT, line_no INT, reason TEXT, raw TEXT);
"""

def valid_ts(v):
    if not TS_RE.match(v):
        return False
    try:
        datetime.strptime(v, "%Y-%m-%dT%H:%M:%SZ")
        return True
    except ValueError:
        return False

def validate_row(r):
    """Return a rejection reason, or None if the row satisfies the documented constraints."""
    for c in COLS:
        if r.get(c) is None or r[c].strip() == "":
            return f"missing value in {c}"
    if not EVENT_RE.match(r["event_id"]): return "event_id does not match EVENT-####"
    if not ORDER_RE.match(r["order_id"]): return "order_id does not match ORDER-####"
    if not valid_ts(r["updated_at"]):     return "updated_at is not valid ISO-8601 UTC (YYYY-MM-DDTHH:MM:SSZ)"
    try:
        a = float(r["amount"])
    except ValueError:
        return "amount is not numeric"
    if not math.isfinite(a): return "amount is not finite"
    if a < 0:                return "amount is negative"
    return None

def read_source(path):
    """Return (rows, error). rows = [(line_no, dict)]. Never raises on bad input files."""
    if not os.path.exists(path):          return None, "source file not found"
    if os.path.getsize(path) == 0:        return None, "source file is empty (0 bytes, no header)"
    with open(path, newline="", encoding="utf-8-sig") as f:
        rd = csv.DictReader(f)
        missing = [c for c in COLS if c not in (rd.fieldnames or [])]
        if missing:                       return None, f"missing columns: {missing}"
        return [(i, row) for i, row in enumerate(rd, start=2)], None   # line 1 = header

def connect(db):
    os.makedirs(os.path.dirname(db) or ".", exist_ok=True)
    con = sqlite3.connect(db)
    con.executescript(SCHEMA)
    return con

def get_watermark(con):
    r = con.execute("SELECT value FROM etl_state WHERE key='watermark'").fetchone()
    return r[0] if r else None

def log_run(con, s):
    cur = con.execute(
        "INSERT INTO etl_runs(source,status,message,rows_read,rows_rejected,rows_skipped_by_watermark,"
        "rows_collapsed_in_batch,rows_inserted,rows_updated,watermark_before,watermark_after) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
        (s["source"], s["status"], s["message"], s["rows_read"], s["rows_rejected"], s["rows_skipped_by_watermark"],
         s["rows_collapsed_in_batch"], s["rows_inserted"], s["rows_updated"], s["watermark_before"], s["watermark_after"]))
    return cur.lastrowid

def run_etl(source, db):
    con = connect(db)
    wm = get_watermark(con)
    s = dict(source=source, status="", message="", rows_read=0, rows_rejected=0, rows_skipped_by_watermark=0,
             rows_collapsed_in_batch=0, rows_inserted=0, rows_updated=0, watermark_before=wm, watermark_after=wm)
    rows, err = read_source(source)
    if err:                                   # bad input: touch nothing except the run log
        s.update(status="ERROR", message=err)
        log_run(con, s); con.commit(); con.close()
        return s
    s["rows_read"] = len(rows)
    if not rows:
        s.update(status="NO_NEW_DATA", message="header only, no records")
        log_run(con, s); con.commit(); con.close()
        return s

    valid, rejects = [], []
    for line_no, r in rows:
        reason = validate_row(r)
        (rejects.append((line_no, reason, json.dumps(r))) if reason else valid.append(r))
    s["rows_rejected"] = len(rejects)

    # Watermark filter: ISO-8601 UTC strings sort chronologically, so string comparison is safe.
    fresh = [r for r in valid if wm is None or r["updated_at"] > wm]
    s["rows_skipped_by_watermark"] = len(valid) - len(fresh)

    # Latest row per order_id wins inside the batch (ties: later line wins).
    latest = {}
    for r in fresh:
        k = r["order_id"]
        if k not in latest or r["updated_at"] >= latest[k]["updated_at"]:
            latest[k] = r
    s["rows_collapsed_in_batch"] = len(fresh) - len(latest)

    try:
        with con:                              # one transaction: data + watermark + logs
            for r in latest.values():
                cur = con.execute("SELECT updated_at FROM orders WHERE order_id=?", (r["order_id"],)).fetchone()
                vals = (r["event_id"], r["updated_at"], r["region"], r["amount"], r["status"], r["order_id"])
                if cur is None:
                    con.execute("INSERT INTO orders(event_id,updated_at,region,amount,status,order_id) VALUES(?,?,?,?,?,?)", vals)
                    s["rows_inserted"] += 1
                elif r["updated_at"] > cur[0]:
                    con.execute("UPDATE orders SET event_id=?,updated_at=?,region=?,amount=?,status=? WHERE order_id=?", vals)
                    s["rows_updated"] += 1
            loaded = s["rows_inserted"] + s["rows_updated"]
            if loaded:
                s["watermark_after"] = max(r["updated_at"] for r in latest.values())
                con.execute("INSERT INTO etl_state(key,value) VALUES('watermark',?) "
                            "ON CONFLICT(key) DO UPDATE SET value=excluded.value", (s["watermark_after"],))
            s["status"] = ("SUCCESS_WITH_REJECTS" if rejects else "SUCCESS") if loaded else "NO_NEW_DATA"
            s["message"] = (f"loaded {loaded} rows" if loaded else "nothing newer than the watermark")
            if rejects: s["message"] += f"; {len(rejects)} rows rejected (see rejects table)"
            run_id = log_run(con, s)
            con.executemany("INSERT INTO rejects VALUES(?,?,?,?,?)", [(run_id, source, *x) for x in rejects])
    except Exception as e:                     # rollback already happened; report, do not hide
        s.update(status="ERROR", message=f"load failed and was rolled back: {e}", watermark_after=wm,
                 rows_inserted=0, rows_updated=0)
    con.close()
    return s

def export_orders(db, out):
    con = connect(db)
    rows = con.execute("SELECT order_id,event_id,updated_at,region,amount,status FROM orders ORDER BY order_id").fetchall()
    os.makedirs(os.path.dirname(out) or ".", exist_ok=True)
    with open(out, "w", newline="") as f:
        w = csv.writer(f); w.writerow(["order_id","event_id","updated_at","region","amount","status"]); w.writerows(rows)
    con.close()
    return len(rows)

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("source", nargs="?")
    ap.add_argument("--db", default="output/warehouse.db")
    ap.add_argument("--export-orders")
    a = ap.parse_args()
    if a.export_orders:
        print(f"exported {export_orders(a.db, a.export_orders)} rows to {a.export_orders}"); return 0
    if not a.source: ap.error("provide SOURCE.csv or --export-orders")
    s = run_etl(a.source, a.db)
    print(json.dumps(s, indent=2))
    return 1 if s["status"] == "ERROR" else 0

if __name__ == "__main__":
    sys.exit(main())
