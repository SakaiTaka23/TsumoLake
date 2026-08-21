from pathlib import Path

import polars as pl
from dagster import ConfigurableIOManager, InputContext, OutputContext


class ParquetIOManager(ConfigurableIOManager):
    """Hive パーティション Parquet を読み書きする IO Manager。

    アセット関数が `pl.DataFrame` を yield すると、Hive パーティション
    ディレクトリ（`table/source={source}/year={year}/month={month}/`）に
    `data.parquet` として書き出す。

    パーティションが確定している（Dagster が追跡済み）前提で動作するため、
    既存ファイルとの merge は行わず単純な上書きにする。冪等性は Dagster の
    パーティション管理が保証する。
    """

    lake_root: str

    def _asset_path(self, context: OutputContext | InputContext) -> Path:
        parts = context.asset_key.path  # e.g. ["silver", "games"]
        table = "/".join(parts[1:])     # "games"
        partition_key = context.partition_key  # "2026-01-01"

        # パーティション列を解決する
        date_str = partition_key.replace("-", "")  # "20260101"
        year = date_str[:4]
        month = date_str[4:6]

        part_path = f"source=tenhou/year={year}/month={month}"
        return Path(self.lake_root) / "silver" / table / part_path / "data.parquet"

    def handle_output(self, context: OutputContext, obj: pl.DataFrame) -> None:
        if obj is None or obj.is_empty():
            context.log.info(f"{context.asset_key}: 出力なし、スキップ")
            return
        path = self._asset_path(context)
        path.parent.mkdir(parents=True, exist_ok=True)
        obj.write_parquet(path, compression="zstd", statistics=True, row_group_size=100_000)
        context.log.info(f"{context.asset_key}: {path} に {obj.height} 行を書き出し")

    def load_input(self, context: InputContext) -> pl.DataFrame:
        path = self._asset_path(context)
        if not path.exists():
            return pl.DataFrame()
        return pl.read_parquet(path)
