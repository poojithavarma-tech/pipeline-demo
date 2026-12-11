"""Step 2: Dagster takes charge of the Airbyte sync.

Dagster is the manager. It:
- treats the two warehouse tables (users, purchases) as assets,
- runs the Airbyte sync for them every hour (the schedule),
- tests the data after every sync (asset checks) and flags anything wrong,
- records every run, so you can see in its web screen what worked and what failed.

Start the web screen with:  dagster dev -f definitions.py
"""
import duckdb
import dagster as dg

from ingest import run_sync, warehouse_path

# The two tables Airbyte delivers. Each one is an asset on Dagster's map.
RAW_TABLES = [
    dg.AssetSpec(
        key=["raw_shop", name],
        group_name="airbyte_ingestion",
        kinds={"airbyte", "duckdb"},
        description=description,
    )
    for name, description in [
        ("users", "Pretend shop customers, copied by Airbyte (incremental, deduped on id)."),
        ("purchases", "Pretend shop payments, copied by Airbyte (incremental, deduped on id)."),
    ]
]


@dg.multi_asset(specs=RAW_TABLES)
def airbyte_shop_sync(context: dg.AssetExecutionContext):
    """One Airbyte sync fills both tables, so one Dagster step produces both assets."""
    row_counts = run_sync()
    context.log.info(f"Airbyte sync finished: {row_counts}")
    for name, count in row_counts.items():
        yield dg.MaterializeResult(
            asset_key=["raw_shop", name],
            metadata={"rows_in_table": count},  # shows up as a chart in Dagster's UI
        )


# ---------------------------------------------------------------------------
# Monitoring: asset checks. Each one asks a yes/no question of the data after a
# sync. A failed check turns red in Dagster's UI so bad data gets noticed.
# ---------------------------------------------------------------------------

def query_one(sql: str):
    """Ask the warehouse one question and return the single answer."""
    with duckdb.connect(warehouse_path(), read_only=True) as con:
        return con.sql(sql).fetchone()[0]


def make_no_duplicates_check(table: str):
    @dg.asset_check(asset=["raw_shop", table], name="no_duplicate_ids")
    def _check():
        dupes = query_one(f"select count(*) - count(distinct id) from raw_shop.{table}")
        return dg.AssetCheckResult(passed=dupes == 0, metadata={"duplicate_rows": dupes})
    return _check


def make_not_empty_check(table: str):
    @dg.asset_check(asset=["raw_shop", table], name="not_empty")
    def _check():
        rows = query_one(f"select count(*) from raw_shop.{table}")
        return dg.AssetCheckResult(passed=rows > 0, metadata={"rows": rows})
    return _check


def make_freshness_check(table: str, max_hours: int = 2):
    @dg.asset_check(asset=["raw_shop", table], name="fresh_within_2_hours")
    def _check():
        hours_old = query_one(
            # Airbyte stamps _airbyte_extracted_at in UTC (no time zone), so compare with UTC 'now'.
            "select coalesce(date_diff('minute', max(_airbyte_extracted_at), now() at time zone 'UTC') / 60.0, 1e9) "
            f"from raw_shop.{table}"
        )
        return dg.AssetCheckResult(
            passed=hours_old <= max_hours,
            metadata={"hours_since_last_sync": round(float(hours_old), 2)},
        )
    return _check


@dg.asset_check(asset=["raw_shop", "purchases"], name="every_purchase_has_a_real_customer")
def purchases_point_to_real_users():
    orphans = query_one(
        "select count(*) from raw_shop.purchases p "
        "left join raw_shop.users u on p.user_id = u.id where u.id is null"
    )
    return dg.AssetCheckResult(passed=orphans == 0, metadata={"purchases_without_customer": orphans})


ASSET_CHECKS = [
    make_check(table)
    for table in ["users", "purchases"]
    for make_check in (make_no_duplicates_check, make_not_empty_check, make_freshness_check)
] + [purchases_point_to_real_users]


# A job is a named group of steps; here, the Airbyte sync.
shop_sync_job = dg.define_asset_job(
    "shop_sync_job",
    selection=dg.AssetSelection.groups("airbyte_ingestion"),
)

# The schedule: at minute 0 of every hour (cron "0 * * * *"), India time.
hourly_shop_sync = dg.ScheduleDefinition(
    job=shop_sync_job,
    cron_schedule="0 * * * *",
    execution_timezone="Asia/Kolkata",
    default_status=dg.DefaultScheduleStatus.RUNNING,
)

defs = dg.Definitions(
    assets=[airbyte_shop_sync],
    asset_checks=ASSET_CHECKS,
    jobs=[shop_sync_job],
    schedules=[hourly_shop_sync],
)
