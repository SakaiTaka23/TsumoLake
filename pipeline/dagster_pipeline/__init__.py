from __future__ import annotations

import os
from pathlib import Path

from dagster import Definitions

from .assets import silver_assets
from .bronze import bronze_assets
from .io_managers import ParquetIOManager

lake_root = os.environ.get(
    "TSUMOLAKE_LAKE_ROOT",
    str(Path(__file__).parent.parent.parent / "lake"),
)

defs = Definitions(
    assets=[*bronze_assets, *silver_assets],
    resources={
        "parquet_io_manager": ParquetIOManager(lake_root=lake_root),
    },
)
