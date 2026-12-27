"""Tests for ParquetIOManager._asset_path."""

from pathlib import Path
from unittest.mock import MagicMock

import pytest
from dagster_pipeline.io_managers import ParquetIOManager


def _ctx(asset_key_path: list[str], partition_key: str) -> MagicMock:
    ctx = MagicMock()
    ctx.asset_key.path = asset_key_path
    ctx.partition_key = partition_key
    return ctx


@pytest.fixture
def mgr() -> ParquetIOManager:
    return ParquetIOManager(lake_root="/lake")


class TestAssetPathAllTablesHaveMonthSegment:
    def test_actions_daily_key_full_path(self, mgr):
        """daily "2026-01-01" + actions → year=2026/month=01 の完全パス"""
        path = mgr._asset_path(_ctx(["silver", "actions"], "2026-01-01"))
        assert path == Path(
            "/lake/silver/actions/source=tenhou/year=2026/month=01/2026-01-01.parquet"
        )

    def test_kyoku_daily_key_has_month_segment(self, mgr):
        """daily "2026-01-01" + kyoku → month= セグメントあり"""
        path = mgr._asset_path(_ctx(["silver", "kyoku"], "2026-01-01"))
        assert path == Path(
            "/lake/silver/kyoku/source=tenhou/year=2026/month=01/2026-01-01.parquet"
        )

    def test_games_daily_key_has_month_segment(self, mgr):
        """daily "2026-02-01" + games → month= セグメントあり"""
        path = mgr._asset_path(_ctx(["silver", "games"], "2026-02-01"))
        assert path == Path(
            "/lake/silver/games/source=tenhou/year=2026/month=02/2026-02-01.parquet"
        )

    def test_hora_year_boundary(self, mgr):
        """daily "2027-01-01" + hora → year=2027/month=01（年をまたぐ）"""
        path = mgr._asset_path(_ctx(["silver", "hora"], "2027-01-01"))
        assert "year=2027" in str(path)
        assert "month=01" in str(path)
        assert path.name == "2027-01-01.parquet"

    def test_december_month_segment(self, mgr):
        """daily "2026-12-01" → month=12"""
        path = mgr._asset_path(_ctx(["silver", "kyoku"], "2026-12-01"))
        assert "year=2026" in str(path)
        assert "month=12" in str(path)
        assert path.name == "2026-12-01.parquet"

    def test_mjsoul_throne_source_metadata_path(self, mgr):
        """definition_metadata.source により source=mjsoul_throne になる"""
        ctx = _ctx(["silver", "mjsoul_throne", "games"], "2026-01-01")
        ctx.definition_metadata = {"source": "mjsoul_throne"}
        path = mgr._asset_path(ctx)
        assert path == Path(
            "/lake/silver/games/source=mjsoul_throne/year=2026/month=01/2026-01-01.parquet"
        )
