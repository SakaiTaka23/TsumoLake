from pathlib import Path

import polars as pl
from dagster import ConfigurableIOManager, InputContext, OutputContext


class ParquetIOManager(ConfigurableIOManager):
    """Hive パーティション Parquet を読み書きする IO Manager。

    アセット関数が `pl.DataFrame` を返すと、Hive パーティションディレクトリに
    `{partition_key}.parquet` として書き出す。

    全テーブルで year=/month=/ の2階層パスを使用する。
    - actions（daily）: source=tenhou/year=2026/month=01/2026-01-01.parquet
    - games/kyoku/hora（monthly）: source=tenhou/year=2026/month=01/2026-01-01.parquet

    パーティションが確定している（Dagster が追跡済み）前提で動作するため、
    既存ファイルとの merge は行わず単純な上書きにする。同一パーティションの
    並行 run を Dagster 側で 1 同時実行に制限すること（run concurrency tag を使う）。
    """

    lake_root: str

    def _asset_path(self, context: OutputContext | InputContext) -> Path:
        parts = context.asset_key.path  # e.g. ["silver", "games"] or ["silver", "mjsoul_throne", "games"]
        table = parts[-1]  # "games"
        meta = getattr(context, "definition_metadata", None)
        source = meta.get("source", "tenhou") if isinstance(meta, dict) else "tenhou"
        partition_key = context.partition_key  # "2026-01-01" or "2026-01"

        date_str = partition_key.replace("-", "")  # "20260101" or "202601"
        year = date_str[:4]
        month = date_str[4:6]

        part_path = f"source={source}/year={year}/month={month}"
        return Path(self.lake_root) / "silver" / table / part_path / f"{partition_key}.parquet"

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
