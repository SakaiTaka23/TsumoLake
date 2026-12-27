"""全 Silver アセットを実対局ログ 1 局で通しで実行するテスト。"""

import shutil
from pathlib import Path

import pytest
from dagster import build_asset_context
from dagster_pipeline.assets import actions, games, hora, kawa, kyoku, shanten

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
        (shanten, "2026-01-01"),
    ],
    ids=["games", "kyoku", "hora", "kawa", "actions", "shanten"],
)
def test_asset_materializes(bronze, asset_fn, partition_key):
    df = asset_fn(build_asset_context(partition_key=partition_key))
    assert df.height > 0
    assert (df["game_id"] == GAME_ID).all()


def test_actions_late_non_null_column_inferred(bronze):
    """outcome_hora_han が先頭 100 行 null でも Int64 として読める（回帰テスト）。

    型推論は重複除去（行順が変わる）の前に行われるので、生成直後のレコード順で前提を確認する。
    """
    import polars as pl
    from dagster_pipeline.assets import _rows_to_df
    from dagster_pipeline.to_records import game_to_action_records
    from mjai import parse_mjson_lines

    events = parse_mjson_lines(FIXTURE.read_text())
    rows = game_to_action_records(events, game_id=GAME_ID)
    assert len(rows) > 100
    assert all(r["outcome_hora_han"] is None for r in rows[:100]), "fixture の前提が崩れている"

    assert _rows_to_df(rows).schema["outcome_hora_han"] == pl.Int64
    df = actions(build_asset_context(partition_key="2026-01-15"))
    assert df.schema["outcome_hora_han"] == pl.Int64
    assert df["outcome_hora_han"].drop_nulls().len() > 0


def test_missing_bronze_dir_warns(tmp_path, monkeypatch):
    """Bronze ディレクトリが無いと 0 件のまま成功するので、警告ログで気づけるようにする。"""
    missing = tmp_path / "no_such_dir"
    monkeypatch.setenv("TSUMOLAKE_BRONZE_ROOT", str(missing))
    monkeypatch.setenv("TSUMOLAKE_QUARANTINE_ROOT", str(tmp_path / "quarantine"))
    messages: list[str] = []

    class _Log:
        def __getattr__(self, level):
            return lambda msg, *a, **k: messages.append(f"{level}: {msg}")

    context = build_asset_context(partition_key="2026-01-01")
    monkeypatch.setattr(type(context), "log", _Log(), raising=False)
    df = games(context)

    assert df.height == 0
    assert any("warning" in m and str(missing) in m and "存在しません" in m for m in messages)
    assert any("warning" in m and "games" in m and "0 件" in m for m in messages)


def _capture_log(monkeypatch, context):
    messages: list[str] = []

    class _Log:
        def __getattr__(self, level):
            return lambda msg, *a, **k: messages.append(f"{level}: {msg}")

    monkeypatch.setattr(type(context), "log", _Log(), raising=False)
    return messages


def test_missing_bronze_dir_warns_once_for_monthly_asset(tmp_path, monkeypatch):
    """monthly アセットは日数分 _load_bronze_files を呼ぶが、ディレクトリ不在の警告は 1 回だけ。"""
    monkeypatch.setenv("TSUMOLAKE_BRONZE_ROOT", str(tmp_path / "no_such_dir"))
    monkeypatch.setenv("TSUMOLAKE_QUARANTINE_ROOT", str(tmp_path / "quarantine"))
    context = build_asset_context(partition_key="2026-01-01")
    messages = _capture_log(monkeypatch, context)
    games(context)
    assert sum("存在しません" in m for m in messages) == 1


def test_hora_empty_month_does_not_warn_about_bronze_placement(tmp_path, monkeypatch):
    """Bronze はあるが和了が 0 件（正常）の月では「0 件」警告を出さない。"""
    bronze = tmp_path / "bronze"
    bronze.mkdir()
    monkeypatch.setenv("TSUMOLAKE_BRONZE_ROOT", str(bronze))
    monkeypatch.setenv("TSUMOLAKE_QUARANTINE_ROOT", str(tmp_path / "quarantine"))
    context = build_asset_context(partition_key="2026-01-01")
    messages = _capture_log(monkeypatch, context)
    assert hora(context).height == 0
    assert not any("処理対象が 0 件" in m for m in messages)


def test_games_reads_mjai_json_zst(tmp_path, monkeypatch):
    """zstd 圧縮の .mjai.json.zst をそのまま読み込める（game_id から拡張子を正しく除去）。"""
    import zstandard

    bronze = tmp_path / "bronze"
    bronze.mkdir()
    out = bronze / f"{GAME_ID}.mjai.json.zst"
    out.write_bytes(zstandard.ZstdCompressor().compress(FIXTURE.read_bytes()))

    monkeypatch.setenv("TSUMOLAKE_BRONZE_ROOT", str(bronze))
    monkeypatch.setenv("TSUMOLAKE_QUARANTINE_ROOT", str(tmp_path / "quarantine"))

    df = games(build_asset_context(partition_key="2026-01-01"))
    assert df.height == 1
    assert df["game_id"][0] == GAME_ID


def test_mjsoul_throne_games_reads_short_date_filename(tmp_path, monkeypatch):
    """雀魂の YYMMDD_* ファイル名を読み、source/room_id/game_date を正しく設定する。"""
    import zstandard
    from dagster_pipeline.assets import mjsoul_throne_games

    mj_game_id = "260115_009fac7b_c497_4c17_9664_0d0b5e52b032"
    bronze = tmp_path / "bronze"
    bronze.mkdir()
    out = bronze / f"{mj_game_id}.mjai.json.zst"
    out.write_bytes(zstandard.ZstdCompressor().compress(FIXTURE.read_bytes()))

    monkeypatch.setenv("TSUMOLAKE_BRONZE_ROOT", str(bronze))
    monkeypatch.setenv("TSUMOLAKE_QUARANTINE_ROOT", str(tmp_path / "quarantine"))

    df = mjsoul_throne_games(build_asset_context(partition_key="2026-01-01"))
    assert df.height == 1
    assert df["game_id"][0] == mj_game_id
    assert df["source"][0] == "mjsoul_throne"
    assert df["room_id"][0] == "throne"
    assert df["game_date"][0] == "20260115"
