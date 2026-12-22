"""game_to_shanten_records / shanten アセットのテスト。"""

import shutil
from pathlib import Path

import polars as pl
import pytest
from dagster import build_asset_context
from dagster_pipeline.assets import shanten
from dagster_pipeline.processor import process_game
from dagster_pipeline.shanten import shanten as calc_shanten
from dagster_pipeline.silver_schema import ShantenSchema
from dagster_pipeline.to_records import game_to_kawa_records, game_to_shanten_records
from mjai import parse_mjson_lines

FIXTURES = Path(__file__).parents[2] / "mjai-py" / "tests" / "fixtures"
# リーチ・鳴き・暗槓（手の中の 4 枚）を含む実対局ログ
REAL_FIXTURES = ["haitei_mochizuki.mjson", "rinshan_kahou.mjson", "double_riichi.mjson"]
KEY = ["kyoku_seq", "player_id", "discard_seq", "event_seq", "tile"]


def _load(name: str):
    events = parse_mjson_lines((FIXTURES / name).read_text())
    return process_game(events), events


@pytest.fixture(scope="module", params=REAL_FIXTURES)
def game(request):
    result, events = _load(request.param)
    return events, game_to_shanten_records(result, events, game_id="gid")


def test_keys_match_kawa(game):
    events, recs = game
    result = process_game(events)
    kawa = game_to_kawa_records(result, events, game_id="gid")
    assert sorted(tuple(r[k] for k in KEY) for r in recs) == sorted(
        tuple(r[k] for k in KEY) for r in kawa
    )


def test_shanten_before_is_best(game):
    """打牌前のシャンテン数 ≤ 実際の打牌後。等号でないのはシャンテン戻し。"""
    _, recs = game
    for r in recs:
        assert r["shanten_before"] <= r["shanten_after"]


def test_best_ukeire_bounds(game):
    _, recs = game
    for r in recs:
        if r["in_riichi"]:
            assert r["best_ukeire_count"] is None
            assert r["best_ukeire_discards"] is None
            continue
        assert r["best_ukeire_discards"]
        if r["shanten_after"] == r["shanten_before"]:
            # 実際の打牌（食い替え禁止牌ではない）も候補に含まれるので、最善以下になる
            assert r["ukeire_count"] <= r["best_ukeire_count"]
            if r["ukeire_count"] == r["best_ukeire_count"]:
                assert r["tile"].replace("r", "") in r["best_ukeire_discards"]


def test_visible_le_theoretical(game):
    _, recs = game
    for r in recs:
        assert r["ukeire_count_visible"] <= r["ukeire_count"]
        if r["best_ukeire_count"] is not None:
            assert r["best_ukeire_count_visible"] <= r["best_ukeire_count"]


def test_haipai_shanten(game):
    events, recs = game
    starts = [e for e in events if e.type == "start_kyoku"]
    for r in recs:
        tehai = starts[r["kyoku_seq"]].tehais[r["player_id"]]
        assert r["shanten_haipai"] == calc_shanten(tehai)


def test_in_riichi_after_declaration(game):
    _, recs = game
    rows: dict[tuple, list[dict]] = {}
    for r in recs:
        rows.setdefault((r["kyoku_seq"], r["player_id"]), []).append(r)
    for group in rows.values():
        group.sort(key=lambda r: r["discard_seq"])
        declared = False
        for r in group:
            assert r["in_riichi"] == declared
            if r["is_riichi_discard"]:
                assert not r["in_riichi"]
                declared = True


def test_riichi_rows_exist():
    """fixture にリーチ後の打牌が含まれている（in_riichi の分岐が実際に通る）。"""
    result, events = _load("double_riichi.mjson")
    recs = game_to_shanten_records(result, events)
    assert any(r["in_riichi"] for r in recs)
    assert all(r["shanten_after"] == 0 for r in recs if r["in_riichi"])


def test_discard_from_complete_hand():
    """和了形（役なし・見逃し等）から打牌しても例外にならず、聴牌を保つ打牌を最善とする。"""
    lines = [
        '{"type":"start_game","names":["a","b","c","d"],"kyoku_first":0,"aka_flag":false}',
        '{"type":"start_kyoku","bakaze":"E","dora_marker":"S","kyoku":1,"honba":0,"kyotaku":0,'
        '"oya":0,"scores":[25000,25000,25000,25000],"tehais":[["1m","2m","3m","4p","5p","6p",'
        '"7s","8s","9s","2s","3s","4s","N"],["1m","9m","1p","4p","5p","7p","5s","9s","W","N",'
        '"P","P","F"],["6m","2p","7p","9p","1s","8s","9s","E","W","W","F","F","C"],'
        '["1p","1p","3p","3p","3s","3s","4s","4s","9s","E","E","S","S"]]}',
        '{"type":"tsumo","actor":0,"pai":"N"}',
        '{"type":"dahai","actor":0,"pai":"N","tsumogiri":true}',
        '{"type":"end_kyoku"}',
        '{"type":"end_game"}',
    ]
    events = parse_mjson_lines("\n".join(lines))
    recs = game_to_shanten_records(process_game(events), events, game_id="gid")
    assert len(recs) == 1
    r = recs[0]
    assert r["shanten_before"] == -1
    assert r["shanten_after"] == 0
    assert r["best_ukeire_count"] is not None
    assert r["best_ukeire_discards"]


# ---------------------------------------------------------------------------
# アセット
# ---------------------------------------------------------------------------


@pytest.fixture
def bronze(tmp_path, monkeypatch):
    root = tmp_path / "bronze"
    root.mkdir()
    shutil.copy(FIXTURES / "haitei_mochizuki.mjson", root / "2026011500gm-00a9-0000-deadbeef.mjson")
    monkeypatch.setenv("TSUMOLAKE_BRONZE_ROOT", str(root))
    monkeypatch.setenv("TSUMOLAKE_QUARANTINE_ROOT", str(tmp_path / "quarantine"))
    return root


def test_shanten_asset(bronze):
    df = shanten(build_asset_context(partition_key="2026-01-01"))
    assert set(ShantenSchema.to_schema().columns) == set(df.columns)
    assert df.schema["best_ukeire_count"] == pl.Int64
    assert df.schema["best_ukeire_discards"] == pl.List(pl.String)
    assert not df["tile"].str.ends_with("r").any()
    assert df.filter(pl.col("in_riichi"))["best_ukeire_count"].is_null().all()
