# Pipeline demo: Airbyte + Dagster

A small, idempotent data pipeline with monitoring.

- **Source:** a pretend shop (Airbyte's faker connector), standing in for Razorpay
- **Ingestion:** Airbyte (PyAirbyte) copies the `users` and `purchases` streams
- **Destination:** `warehouse.duckdb`, a local DuckDB warehouse standing in for BigQuery
- **Orchestration:** Dagster runs the sync every hour
- **Monitoring:** Dagster asset checks test the data after every sync

## Files

| File | What it does |
| --- | --- |
| `ingest.py` | Airbyte sync: incremental on `updated_at`, deduped on `id` (idempotent) |
| `definitions.py` | Dagster: assets, hourly schedule, asset checks |
| `requirements.txt` | Python packages to install |
| `warehouse.duckdb` | The warehouse (tables in schema `raw_shop`) |

## Run it on a Mac

```bash
cd ~/pipeline_demo
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

python ingest.py                    # one Airbyte sync, prints row counts
dagster dev -f definitions.py       # Dagster UI at http://localhost:3000
```

In the Dagster UI: **Catalog** shows the two assets and their checks, **Automation**
shows the hourly schedule, **Runs** shows every run and its logs.

## Asset checks

| Check | Table | Fails when |
| --- | --- | --- |
| `no_duplicate_ids` | users, purchases | the same id is stored twice |
| `not_empty` | users, purchases | the table has no rows |
| `fresh_within_2_hours` | users, purchases | the last sync was over 2 hours ago |
| `every_purchase_has_a_real_customer` | purchases | a purchase's `user_id` has no matching user |

Tested by breaking a copy of the warehouse: a duplicate payment, a payment from an
unknown customer and a 5-hour-old sync all turned their checks red.

## Notes

- The faker shop's purchases have no amount column, only dates.
- The hourly schedule only fires while Dagster is running.
- Set `SHOP_SIZE` (default 20) for more fake rows, or `WAREHOUSE_PATH` to use another warehouse file.
