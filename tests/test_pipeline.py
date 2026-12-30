import csv
import sqlite3
import tempfile
import unittest
from pathlib import Path
from finstream import generate, ingest, report, FIELDS

class FinStreamTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name)
        self.db=self.root/"warehouse.db"

    def test_ingest_replay_reconciliation_and_exports(self):
        paths=generate(self.root/"raw", count=20)
        first=ingest(self.db, paths[0]); second=ingest(self.db, paths[1])
        for result in [first,second]:
            self.assertEqual((result["received"],result["accepted"],result["duplicate"],result["rejected"]),(24,20,1,3))
        self.assertEqual(ingest(self.db,paths[0])["outcome"],"skipped")
        metrics=report(self.db,self.root/"report")
        self.assertEqual((metrics["transaction_count"],metrics["received"],metrics["rejected"]),(40,48,6))
        self.assertTrue(metrics["reconciled"])
        for file in ["metrics.json","quality_reasons.csv","daily_category.csv","dashboard.html"]:
            self.assertTrue((self.root/"report"/file).is_file())
        with sqlite3.connect(self.db) as con:
            self.assertEqual(con.execute("select sum(transaction_count) from daily_category").fetchone()[0],40)
            self.assertEqual(con.execute("select sum(settled_cents) from daily_category").fetchone()[0],metrics["settled_cents"])

    def test_conflicting_id_quarantined(self):
        path=generate(self.root/"raw",count=2)[0]
        ingest(self.db,path)
        with path.open() as f: row=next(csv.DictReader(f))
        row["amount"]="0.01"
        conflict=self.root/"conflict.csv"
        with conflict.open("w",newline="") as f:
            w=csv.DictWriter(f,fieldnames=FIELDS);w.writeheader();w.writerow(row)
        self.assertEqual(ingest(self.db,conflict)["rejected"],1)
        with sqlite3.connect(self.db) as con:
            self.assertEqual(con.execute("select count(*) from quarantine where reason='conflicting_transaction_id'").fetchone()[0],1)
            self.assertEqual(con.execute("select count(*) from transaction_fact").fetchone()[0],2)

    def test_bad_header_and_truncated_csv_rollback(self):
        path=self.root/"bad.csv"
        path.write_text("wrong,header\nnot,valid\n")
        with self.assertRaises(ValueError): ingest(self.db,path)
        raw=generate(self.root/"raw",count=1)[0]
        bad=self.root/"truncated.csv"
        bad.write_text(raw.read_text()+'\n"unfinished')
        with self.assertRaises(csv.Error): ingest(self.db,bad)
        self.assertEqual(report(self.db,self.root/"report")["transaction_count"],0)
        with sqlite3.connect(self.db) as con:
            self.assertEqual(con.execute("select count(*) from batch_run").fetchone()[0],0)
            self.assertEqual(con.execute("select count(*) from quarantine").fetchone()[0],0)

if __name__=="__main__": unittest.main()
