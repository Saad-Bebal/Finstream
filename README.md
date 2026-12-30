# FinStream — Incremental Transaction Analytics

**Working AI-assisted portfolio project** · Python 3.10+ · SQLite · SQL · no third-party dependencies or financial data

FinStream demonstrates how transaction batches move through a reliable local analytics pipeline: deterministic synthetic data generation, validation, deduplication, incremental ingestion, quarantine, SQL aggregation, and reconciliation reporting. The source records represent fictional USD transactions only, not real people, accounts, merchants, or payment credentials.

## Verified result preview

![Chart of real synthetic batch results](docs/images/verified-synthetic-results.png)

This data-driven visualization was generated directly from the committed, verified [JSON metrics](example_output/metrics.json) and [daily category CSV](example_output/daily_category.csv), not a fabricated dashboard or transaction screenshot. The actual standalone report is [dashboard.html](example_output/dashboard.html).

## Architecture

```
Synthetic CSV files (two daily batches)
        │
        ├─ SHA-256 batch identity ──── already committed? → skip
        │
        ▼
Schema & per-record quality checks ── invalid → quarantine table
        │
        ├─ Exact transaction ID match → count duplicate
        ├─ Conflicting transaction ID → quarantine
        ▼
SQLite transaction_fact ← batch_run ledger
        │
        ▼
SQL view: category/date aggregation
        │
        └─ JSON metrics + two CSV exports + standalone HTML dashboard
```

The ledger, accepted rows and rejected rows are written in one database transaction. A malformed file rolls back that batch. Deliberate replays of identical files skip ingestion using their SHA-256 content hash; the transaction fact primary key prevents repeated rows across distinct batches. Conflicting payloads with a previously accepted ID are quarantined rather than silently replacing records. The generator creates 1,000 valid rows plus one duplicate and three intentionally invalid rows in each default batch.

## Quick start

From this project directory:

```bash
python -m unittest discover -s tests -v
python finstream.py demo
python finstream.py demo  # repeat: both batches are skipped, totals unchanged
```

Open `output/dashboard.html` in any browser. For an independent run in a fresh location:

```bash
python finstream.py --db fresh/warehouse.sqlite generate --folder fresh/raw
python finstream.py --db fresh/warehouse.sqlite ingest fresh/raw/batch_01.csv
python finstream.py --db fresh/warehouse.sqlite ingest fresh/raw/batch_02.csv
python finstream.py --db fresh/warehouse.sqlite report --folder fresh/report
```

Use `generate --count 5000 --seed 42` to change the number of valid rows per batch. Start with a fresh SQLite database when experimenting with a new random seed: transaction IDs are intentionally stable and conflicts are rejected, not updated.

## Verified default run

Generated and tested with Python 3.12 on a fresh local SQLite database. The repository includes a static copy of the resulting reports in [example_output](example_output/).

| Metric | Result |
|---|---:|
| Unique batches | 2 |
| Input batches' rows | 2,008 |
| Accepted transactions | 2,000 |
| Exact duplicates | 2 |
| Quarantined rows | 6 |
| Declined transactions (a valid business status) | 120 |
| Settled transaction value | $919,459.23 |
| Batch replays skipped | 2 |
| Record reconciliation | Pass |
| Unit/integration tests | 3 passing |

A declined transaction is still a valid fact unless its record fails validation; it is not an ingestion reject. The settled sum is derived from settled rows only. Dollar amounts are synthetic and represent no real financial activity.

## Quality rules

- Enforce exact input schema and validate required IDs, categories, currency, status and timestamp with timezone.
- Reject nonpositive or malformed amounts; store USD in integer cents to avoid floating-point rounding.
- Separate exact duplicates from conflicting transaction IDs.
- Preserve the raw rejected row and reason in the quarantine table with batch identity and source line.
- Reconcile input count = accepted + duplicate + rejected, and accepted = fact count.
- Generate count and settled value by event date and merchant category with declined counts using SQL.

## Data model and output

- `batch_run`: content hash, source filename and disposition counts.
- `transaction_fact`: unique transaction ID, UTC timestamp, synthetic account and category dimensions, status, currency and amount.
- `quarantine`: batch/source line, failure reason and source JSON.
- `daily_category`: SQL aggregation view.
- `metrics.json`: run reconciliation and business totals.
- `daily_category.csv`, `quality_reasons.csv`: portable report data.
- `dashboard.html`: standalone responsive report with summary metrics and both tables.

## Tests and limitations

The tests exercise incremental ingestion, repeat-run idempotency, conflict quarantine, reconciliation, report exports, malformed-header rejection and rollback on a truncated CSV. GitHub Actions is configured to run the tests and demo on Python 3.10 and 3.12; local tests passed on 3.12, and a hosted CI result is not claimed until observed.

This is a batch-oriented single-writer prototype using synthetic data and SQLite, not a deployed payment processor, large-scale benchmark, fraud detection system, production ledger, real-time stream or regulatory-compliance system. A production design would need access controls, stronger observability, a scalable storage layer, multi-currency handling, schema evolution, versioned correction policy, and event replay management.

## Project provenance

Built with AI assistance as a runnable portfolio project. The generated transaction data and execution results are reproducible through the commands above.
