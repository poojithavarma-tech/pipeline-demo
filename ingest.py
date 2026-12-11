"""Step 1: Airbyte (PyAirbyte) copies the pretend shop into the DuckDB warehouse.

- Source: Airbyte's faker connector, standing in for Razorpay.
- Destination: warehouse.duckdb in this folder, standing in for BigQuery.
- Streams: users (customers) and purchases (payments).
- Sync: incremental (cursor = updated_at), deduped on the primary key id,
  so running it again never creates duplicate rows (idempotent).
"""
import os

os.environ.setdefault("AIRBYTE_OFFLINE_MODE", "1")  # use PyPI instead of Airbyte's registry
os.environ.setdefault("DO_NOT_TRACK", "1")

import tempfile
from pathlib import Path

import airbyte as ab
from airbyte.caches import DuckDBCache

HERE = os.path.dirname(os.path.abspath(__file__))
SHOP_SIZE = int(os.environ.get("SHOP_SIZE", "20"))  # how many fake customers/purchases


def warehouse_path():
    """Where the warehouse file lives (WAREHOUSE_PATH can point at a test copy)."""
    return os.environ.get("WAREHOUSE_PATH", os.path.join(HERE, "warehouse.duckdb"))


def get_shop():
    """The source: the pretend shop."""
    shop = ab.get_source(
        "source-faker",
        config={"count": SHOP_SIZE, "seed": 42},
        pip_url="airbyte-source-faker",
        install_if_missing=True,
        install_root=Path.home() / ".pyairbyte",  # connector installs stay out of the project
    )
    shop.select_streams(["users", "purchases"])
    return shop


def get_warehouse():
    """The destination: a DuckDB file. Airbyte also keeps its cursor (state) here."""
    return DuckDBCache(
        db_path=warehouse_path(),
        schema_name="raw_shop",
        cache_dir=os.path.join(tempfile.gettempdir(), "pyairbyte_tmp"),  # scratch files stay out of the project
    )


def run_sync():
    shop = get_shop()
    shop.check()  # connection test: is the shop's door open?
    result = shop.read(cache=get_warehouse(), write_strategy="merge")  # merge = dedupe on id
    return {name: len(ds) for name, ds in result.streams.items()}


if __name__ == "__main__":
    print(run_sync())
