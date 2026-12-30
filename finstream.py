"""Synthetic transaction lakehouse-style pipeline. Python 3.10+; standard library only."""
from __future__ import annotations

import argparse
import csv
import hashlib
import html
import json
import random
import re
import sqlite3
from collections import Counter
from datetime import datetime, timezone, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path

FIELDS = ("transaction_id", "event_at", "account_id", "merchant_category", "currency", "amount", "status")
CATEGORIES = ("groceries", "transport", "dining", "retail", "utilities")
SCHEMA = """
PRAGMA foreign_keys=ON;
CREATE TABLE IF NOT EXISTS batch_run (
  batch_id TEXT PRIMARY KEY, source_name TEXT NOT NULL, received INTEGER NOT NULL,
  accepted INTEGER NOT NULL, duplicate INTEGER NOT NULL, rejected INTEGER NOT NULL,
  CHECK(received=accepted+duplicate+rejected)
);
CREATE TABLE IF NOT EXISTS transaction_fact (
  transaction_id TEXT PRIMARY KEY, event_at TEXT NOT NULL, account_id TEXT NOT NULL,
  merchant_category TEXT NOT NULL, currency TEXT NOT NULL CHECK(currency='USD'),
  amount_cents INTEGER NOT NULL CHECK(amount_cents>0),
  status TEXT NOT NULL CHECK(status IN ('settled','pending','declined')),
  batch_id TEXT NOT NULL REFERENCES batch_run(batch_id) DEFERRABLE INITIALLY DEFERRED
);
CREATE TABLE IF NOT EXISTS quarantine (
  batch_id TEXT NOT NULL REFERENCES batch_run(batch_id) DEFERRABLE INITIALLY DEFERRED,
  source_line INTEGER NOT NULL, reason TEXT NOT NULL, record_json TEXT NOT NULL,
  PRIMARY KEY(batch_id, source_line)
);
CREATE INDEX IF NOT EXISTS idx_fact_date_category ON transaction_fact(event_at, merchant_category);
CREATE VIEW IF NOT EXISTS daily_category AS
SELECT substr(event_at,1,10) AS event_date, merchant_category, count(*) AS transaction_count,
sum(CASE WHEN status='settled' THEN amount_cents ELSE 0 END) AS settled_cents,
sum(CASE WHEN status='declined' THEN 1 ELSE 0 END) AS declined_count
FROM transaction_fact GROUP BY 1,2;
"""

def generate(folder: Path, count: int=1000, seed: int=42) -> list[Path]:
    if count < 1:
        raise ValueError("count must be positive")
    folder.mkdir(parents=True, exist_ok=True)
    rand=random.Random(seed)
    old=None
    paths=[]
    for i in range(2):
        path=folder/f"batch_{i+1:02d}.csv"
        with path.open("w", newline="", encoding="utf-8") as out:
            writer=csv.DictWriter(out, fieldnames=FIELDS)
            writer.writeheader()
            for j in range(count):
                cents=rand.randrange(100,100_000)
                row=dict(transaction_id=f"tx-{i+1}-{j:06d}",
                         event_at=(datetime(2026,1,1,tzinfo=timezone.utc)+timedelta(days=i,minutes=rand.randrange(1440))).isoformat(),
                         account_id=f"acct-{rand.randrange(250):04d}", merchant_category=rand.choice(CATEGORIES),
                         currency="USD", amount=f"{cents//100}.{cents%100:02d}",
                         status=rand.choices(["settled","pending","declined"],[88,5,7])[0])
                writer.writerow(row)
                if old is None: old=row.copy()
            writer.writerow(old)
            writer.writerow({**old,"transaction_id":f"invalid-{i}","amount":"-4.00"})
            writer.writerow({**old,"transaction_id":f"bad-date-{i}","event_at":"yesterday"})
            writer.writerow({**old,"transaction_id":f"bad-category-{i}","merchant_category":"unknown"})
        paths.append(path)
    return paths

def validate(row:dict) -> tuple|str:
    if None in row or any(row.get(k) is None for k in FIELDS):
        return "malformed_row"
    tx, event, account, category, currency, amt, status = (row[k].strip() for k in FIELDS)
    if not tx or not account: return "missing_id"
    if category not in CATEGORIES: return "invalid_category"
    if currency != "USD": return "unsupported_currency"
    if status not in {"settled","pending","declined"}: return "invalid_status"
    try:
        stamp=datetime.fromisoformat(event)
        if stamp.tzinfo is None or stamp.utcoffset() is None: raise ValueError()
        stamp=stamp.astimezone(timezone.utc).isoformat(timespec="seconds")
    except (ValueError,OverflowError): return "invalid_timestamp"
    try:
        amount=Decimal(amt)
        if not amount.is_finite() or not re.fullmatch(r"\d{1,9}(\.\d{1,2})?", amt) or amount<=0:
            return "invalid_amount"
        cents=int(amount*100)
    except (InvalidOperation,ValueError): return "invalid_amount"
    return (tx,stamp,account,category,currency,cents,status)

def connect(db: Path)->sqlite3.Connection:
    db.parent.mkdir(parents=True,exist_ok=True)
    con=sqlite3.connect(db)
    con.row_factory=sqlite3.Row
    con.executescript(SCHEMA)
    return con

def ingest(db: Path, path: Path)->dict:
    batch_id=hashlib.sha256(path.read_bytes()).hexdigest()
    con=connect(db)
    try:
        with con:
            con.execute("BEGIN IMMEDIATE")
            existing=con.execute("SELECT * FROM batch_run WHERE batch_id=?",(batch_id,)).fetchone()
            if existing: return {"outcome":"skipped",**dict(existing)}
            counts=Counter(received=0,accepted=0,duplicate=0,rejected=0)
            with path.open(newline="",encoding="utf-8-sig") as f:
                reader=csv.DictReader(f,strict=True)
                if reader.fieldnames != list(FIELDS):
                    raise ValueError("unexpected CSV header; no batch records committed")
                for row in reader:
                    counts["received"]+=1
                    result=validate(row)
                    if not isinstance(result,str):
                        old=con.execute("SELECT transaction_id,event_at,account_id,merchant_category,currency,amount_cents,status FROM transaction_fact WHERE transaction_id=?",(result[0],)).fetchone()
                        if old:
                            if tuple(old)==result:
                                counts["duplicate"]+=1
                                continue
                            result="conflicting_transaction_id"
                        else:
                            con.execute("INSERT INTO transaction_fact VALUES (?,?,?,?,?,?,?,?)",(*result,batch_id))
                            counts["accepted"]+=1
                            continue
                    con.execute("INSERT INTO quarantine VALUES(?,?,?,?)",(batch_id,reader.line_num,result,json.dumps(row,sort_keys=False)))
                    counts["rejected"]+=1
            con.execute("INSERT INTO batch_run VALUES (?,?,?,?,?,?)",(batch_id,path.name,*[counts[x] for x in ("received","accepted","duplicate","rejected")]))
            return {"outcome":"committed","batch_id":batch_id,"source_name":path.name,**counts}
    finally: con.close()

def report(db: Path, folder: Path)->dict:
    folder.mkdir(parents=True,exist_ok=True)
    con=connect(db)
    try:
        metrics=dict(con.execute("SELECT count(*) AS batches,coalesce(sum(received),0) AS received,coalesce(sum(accepted),0) AS accepted,coalesce(sum(duplicate),0) AS duplicate,coalesce(sum(rejected),0) AS rejected FROM batch_run").fetchone())
        metrics.update(dict(con.execute("SELECT count(*) AS transaction_count,coalesce(sum(CASE WHEN status='settled' THEN amount_cents ELSE 0 END),0) AS settled_cents,coalesce(sum(CASE WHEN status='declined' THEN 1 ELSE 0 END),0) AS declined_count FROM transaction_fact").fetchone()))
        metrics["reconciled"]=metrics["received"]==metrics["accepted"]+metrics["duplicate"]+metrics["rejected"] and metrics["accepted"]==metrics["transaction_count"]
        daily=con.execute("SELECT * FROM daily_category ORDER BY event_date,merchant_category").fetchall()
        reject=con.execute("SELECT reason,count(*) AS rejected_count FROM quarantine GROUP BY reason ORDER BY reason").fetchall()
        for name, rows, fields in [("daily_category.csv",daily,("event_date","merchant_category","transaction_count","settled_cents","declined_count")),("quality_reasons.csv",reject,("reason","rejected_count"))]:
            with (folder/name).open("w",newline="",encoding="utf-8") as f:
                writer=csv.writer(f); writer.writerow(fields);writer.writerows(rows)
        (folder/"metrics.json").write_text(json.dumps(metrics,indent=2)+"\n",encoding="utf-8")
        cards="".join(f"<article><strong>{html.escape(k.replace('_',' ').title())}</strong><span>{html.escape(str(v))}</span></article>" for k,v in metrics.items())
        def table(title,rows):
            headers=rows[0].keys() if rows else []
            return f"<h2>{title}</h2><table><thead><tr>"+ "".join(f"<th>{html.escape(str(x))}</th>" for x in headers)+"</tr></thead><tbody>"+"".join("<tr>"+"".join(f"<td>{html.escape(str(x))}</td>" for x in row)+"</tr>" for row in rows)+"</tbody></table>"
        (folder/"dashboard.html").write_text('<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>FinStream | Synthetic transaction analytics</title><style>body{font:16px system-ui;background:#f4f7fa;color:#142b3e;max-width:1000px;margin:auto;padding:24px}h1{font-size:40px}section{display:grid;grid-template-columns:repeat(auto-fit,minmax(180px,1fr));gap:12px}article{padding:18px;background:white;border:1px solid #dce6ed;border-radius:12px}article span{display:block;font-size:26px;font-weight:bold;margin-top:12px}table{width:100%;border-collapse:collapse;background:white}th,td{text-align:left;padding:12px;border-bottom:1px solid #dce6ed;white-space:nowrap}th{background:#e5eef7}div{overflow:auto}small{color:#486172}</style><h1>FinStream</h1><p>Transaction analytics · Synthetic data only · USD amounts stored in cents</p><section>'+cards+'</section><div>'+table("Daily category totals",daily)+'</div><div>'+table("Quarantine summary",reject)+'</div><p><small>Reporting is local and batch-oriented; not a production payment system.</small></p></html>',encoding="utf-8")
        return metrics
    finally: con.close()

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--db",type=Path,default=Path("output/finstream.sqlite"))
    sub=p.add_subparsers(dest="cmd",required=True)
    gen=sub.add_parser("generate");gen.add_argument("--folder",type=Path,default=Path("data"));gen.add_argument("--count",type=int,default=1000);gen.add_argument("--seed",type=int,default=42)
    ing=sub.add_parser("ingest");ing.add_argument("batches",nargs="+",type=Path)
    rep=sub.add_parser("report");rep.add_argument("--folder",type=Path,default=Path("output"))
    demo=sub.add_parser("demo");demo.add_argument("--folder",type=Path,default=Path("data"));demo.add_argument("--count",type=int,default=1000);demo.add_argument("--report-folder",type=Path,default=Path("output"))
    a=p.parse_args()
    if a.cmd=="generate": result=[str(x) for x in generate(a.folder,a.count,a.seed)]
    elif a.cmd=="ingest": result=[ingest(a.db,x) for x in a.batches]
    elif a.cmd=="report": result=report(a.db,a.folder)
    else:
        batches=generate(a.folder,a.count)
        result={"runs":[ingest(a.db,x) for x in batches],"metrics":report(a.db,a.report_folder)}
    print(json.dumps(result,indent=2))

if __name__=="__main__": main()
