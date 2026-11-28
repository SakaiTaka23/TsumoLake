"""全 Silver アセットを実対局ログ 1 局で通しで実行するテスト。"""

import shutil
from pathlib import Path

import pytest
from dagster import build_asset_context
from dagster_pipeline.assets import actions, games, hora, kawa, kyoku

FIXTURES = Path(__file__).parents[2] / "mjai-py" / "tests" / "fixtures"
# 先頭 100 行より後に初めて非 null になる列（outcome_hora_han 等）を含む実対局ログ
FIXTURE = FIXTURES / "haitei_mochizuki.mjson"
GAME_ID = "2026011500gm-00a9-0000-deadbeef"


@pytest.fixture
def bronze(tmp_path, monkeypatch):
    root = tmp_path / "bronze"
    root.mkdir()
    shutil.copy(FIXTURE, root / f"{GAME_ID}.mjson")
    monkeypatch.setenv("TSUMOLAKE_BRONZE_ROOT", str(root))
    monkeypatch.setenv("TSUMOLAKE_QUARANTINE_ROOT", str(tmp_path / "quarantine"))
    return root


@pytest.mark.parametrize(
    ("asset_fn", "partition_key"),
    [
        (games, "2026-01-01"),
        (kyoku, "2026-01-01"),
        (hora, "2026-01-01"),
        (kawa, "2026-01-01"),
        (actions, "2026-01-15"),
    ],
    ids=["games", "kyoku", "hora", "kawa", "actions"],
)
def test_asset_materializes(bronze, asset_fn, partition_key):
    df = asset_fn(build_asset_context(partition_key=partition_key))
    assert df.height > 0
    assert (df["game_id"] == GAME_ID).all()


def test_actions_late_non_null_column_inferred(bronze):
    """outcome_hora_han が先頭 100 行 null でも Int64 として読める（回帰テスト）。"""
    import polars as pl

    df = actions(build_asset_context(partition_key="2026-01-15"))
    assert df.height > 100
    assert df["outcome_hora_han"].head(100).is_null().all()
    assert df.schema["outcome_hora_han"] == pl.Int64
    assert df["outcome_hora_han"].drop_nulls().len() > 0
