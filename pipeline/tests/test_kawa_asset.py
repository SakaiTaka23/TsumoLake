"""kawa アセット（Bronze → Silver）のテスト。"""

import json
import shutil
from pathlib import Path

import polars as pl
import pytest
from dagster import build_asset_context
from dagster_pipeline.assets import kawa
from dagster_pipeline.io_managers import ParquetIOManager
from dagster_pipeline.silver_schema import KawaSchema

FIXTURES = Path(__file__).parents[2] / "mjai-py" / "tests" / "fixtures"
# 赤五の打牌と鳴きを含む実対局ログ
FIXTURE = FIXTURES / "haitei_mochizuki.mjson"
GAME_ID = "2026011500gm-00a9-0000-deadbeef"
GAME_ID_2 = "2026012000gm-00a9-0000-cafebabe"


@pytest.fixture
def bronze(tmp_path, monkeypatch):
    root = tmp_path / "bronze"
    root.mkdir()
    shutil.copy(FIXTURE, root / f"{GAME_ID}.mjson")
    monkeypatch.setenv("TSUMOLAKE_BRONZE_ROOT", str(root))
    monkeypatch.setenv("TSUMOLAKE_QUARANTINE_ROOT", str(tmp_path / "quarantine"))
    return root


def _dahai_count() -> int:
    lines = FIXTURE.read_text().splitlines()
    return sum(1 for line in lines if line.strip() and json.loads(line)["type"] == "dahai")


def _run(partition_key: str) -> pl.DataFrame:
    return kawa(build_asset_context(partition_key=partition_key))


def test_kawa_asset_rows_and_columns(bronze):
    df = _run("2026-01-01")
    assert df.height == _dahai_count()
    assert set(KawaSchema.to_schema().columns) == set(df.columns)
    row = df.row(0, named=True)
    assert row["game_id"] == GAME_ID
    assert row["source"] == "tenhou"
    assert row["game_date"] == "20260115"
    assert row["year"] == 2026
    assert row["month"] == 1


def test_kawa_asset_dtypes(bronze):
    df = _run("2026-01-01")
    assert df.schema["called_by"] == pl.Int64
    assert df.schema["call_type"] == pl.String
    assert df.schema["was_called"] == pl.Boolean


def test_kawa_asset_tiles_normalized(bronze):
    df = _run("2026-01-01")
    assert not df["tile"].str.ends_with("r").any()
    assert df["tile"].is_in(["0m", "0p", "0s"]).any(), "fixture に赤五の打牌があるはず"


def test_kawa_asset_aggregates_month(bronze):
    """同じ月の別日の対局もまとめて 1 パーティションになる。"""
    shutil.copy(FIXTURE, bronze / f"{GAME_ID_2}.mjson")
    df = _run("2026-01-01")
    assert df.height == 2 * _dahai_count()
    assert sorted(df["game_date"].unique().to_list()) == ["20260115", "20260120"]


def test_kawa_asset_has_calls(bronze):
    df = _run("2026-01-01")
    called = df.filter(pl.col("was_called"))
    assert called.height > 0
    assert called["call_type"].is_in(["chi", "pon", "daiminkan"]).all()


def test_kawa_asset_empty_partition(bronze):
    assert _run("2026-02-01").is_empty()


def test_kawa_io_manager_path():
    from unittest.mock import MagicMock

    ctx = MagicMock()
    ctx.asset_key.path = ["silver", "kawa"]
    ctx.partition_key = "2026-01-01"
    path = ParquetIOManager(lake_root="/lake")._asset_path(ctx)
    assert path == Path("/lake/silver/kawa/source=tenhou/year=2026/month=01/2026-01-01.parquet")


def test_kawa_asset_excludes_ron(bronze):
    df = _run("2026-01-01")
    assert df["call_type"].drop_nulls().is_in(["chi", "pon", "daiminkan"]).all()


def test_ron_discard_reachable_via_hora_join(bronze):
    """hora(is_ron) と局キーで JOIN すると、放銃者のその局最後の打牌がロン牌になる。"""
    from dagster_pipeline.assets import _normalize_df_tiles
    from dagster_pipeline.processor import process_game
    from dagster_pipeline.to_records import game_to_hora_records
    from mjai import parse_mjson_lines

    df = _run("2026-01-01")
    events = parse_mjson_lines(FIXTURE.read_text())
    hora = _normalize_df_tiles(
        pl.DataFrame(game_to_hora_records(process_game(events), events))
    ).filter(pl.col("is_ron"))
    assert hora.height > 0, "fixture にロン和了があるはず"

    last_discards = (
        df.sort("discard_seq")
        .group_by(["bakaze", "kyoku", "honba", "player_id"])
        .agg(pl.col("tile").last().alias("last_tile"))
    )
    joined = hora.join(
        last_discards,
        left_on=["bakaze", "kyoku", "honba", "target"],
        right_on=["bakaze", "kyoku", "honba", "player_id"],
        how="left",
    )
    assert joined.height == hora.height
    assert (joined["last_tile"] == joined["hora_tile"]).all()
