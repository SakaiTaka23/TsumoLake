"""TilePool の払い出しと枯渇時の挙動。"""

from __future__ import annotations

import pytest
from dagster_pipeline.yaku.conditions import HoraContext
from dagster_pipeline.yaku.evaluate import evaluate_hora
from dagster_pipeline.yaku.tiles136 import TilePool


def test_take_up_to_four_unique_ids():
    pool = TilePool()
    tids = [pool.take("1m") for _ in range(4)]
    assert len(set(tids)) == 4
    assert all(t // 4 == tids[0] // 4 for t in tids)


def test_fifth_tile_raises_value_error():
    pool = TilePool()
    for _ in range(4):
        pool.take("1m")
    with pytest.raises(ValueError, match="1m.*4枚を超えて使用"):
        pool.take("1m")


def test_red_five_falls_back_to_normal_when_red_exhausted():
    pool = TilePool()
    first = pool.take("5mr")
    second = pool.take("5mr")
    assert first != second
    assert first // 4 == second // 4


def test_normal_five_does_not_take_red_first():
    pool = TilePool()
    tids = [pool.take("5m") for _ in range(3)]
    assert 16 not in tids
    assert pool.take("5mr") == 16


def _ctx(tehai: list[str], hora_tile: str) -> HoraContext:
    return HoraContext(
        actor=0,
        target=0,
        is_tsumo=True,
        hora_tile=hora_tile,
        tehai=tehai,
        fuuros=[],
        dora_markers=["1p"],
        ura_markers=[],
        is_riichi=False,
        is_double_riichi=False,
        is_ippatsu=False,
        is_haitei=False,
        is_houtei=False,
        is_rinshan=False,
        is_chankan=False,
        player_wind="E",
        round_wind="E",
        honba=0,
        kyotaku=0,
        is_oya=True,
    )


def test_evaluate_hora_reports_exhaustion_in_error():
    ctx = _ctx(["1m"] * 4 + ["2m", "3m", "4m", "5m", "6m", "7m", "8m", "9m", "9m"], "1m")
    result = evaluate_hora(ctx)
    assert result.error is not None
    assert "1m" in result.error and "4枚を超えて使用" in result.error
    assert result.han is None
