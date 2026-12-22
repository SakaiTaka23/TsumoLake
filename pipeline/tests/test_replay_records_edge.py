"""GameReplay 載せ替え後の挙動固定テスト（現行出力を観測して固定）。

対象: game_to_action_records のダブロン・槍槓・流局・未完局・dora 挟み、
game_to_shanten_records の未完局、game_to_hora_records の events 指定時の挙動。
"""

from dagster_pipeline.processor import process_game
from dagster_pipeline.to_records import (
    game_to_action_records,
    game_to_hora_records,
    game_to_shanten_records,
)
from mjai.types.events import Dora, StartKyoku
from test_to_records import (
    _HAND1_WITH_E,
    _HAND13,
    _dahai,
    _eg,
    _ek,
    _hora,
    _kakan,
    _pon,
    _ryukyoku,
    _sg,
    _sk,
    _tsumo,
)

# 4p 待ち（一気通貫 + 4p 単騎）。_HAND13 は 1m-9m 1p-4p なので 4p が当たり牌
_DOUBLE_RON = [
    _sg(),
    _sk(),
    _tsumo(0, "4p"),
    _dahai(0, "4p", True),
    _hora(1, 0, (-5800, 5800, 0, 0)),
    _hora(2, 0, (-5800, 0, 5800, 0)),
    _ek(),
    _eg(),
]

_HAND_E_TANKI = ("1m", "2m", "3m", "4m", "5m", "6m", "7m", "8m", "9m", "1p", "2p", "3p", "E")


def _chankan_double_ron():
    sk = StartKyoku(
        type="start_kyoku",
        bakaze="E",
        doraMarker="1m",
        kyoku=1,
        honba=0,
        kyotaku=0,
        oya=0,
        scores=(25000, 25000, 25000, 25000),
        tehais=(_HAND13, _HAND1_WITH_E, _HAND_E_TANKI, _HAND_E_TANKI),
    )
    return [
        _sg(),
        sk,
        _tsumo(0, "E"),
        _dahai(0, "E", True),
        _pon(1, 0, "E", ("E", "E")),
        _dahai(1, "6m"),
        _tsumo(2, "9p"),
        _dahai(2, "9p", True),
        _tsumo(3, "9p"),
        _dahai(3, "9p", True),
        _tsumo(0, "9p"),
        _dahai(0, "9p", True),
        _tsumo(1, "E"),
        _kakan(1, "E", ("E", "E", "E")),
        _hora(2, 1, (0, -8000, 8000, 0)),
        _hora(3, 1, (0, -8000, 0, 8000)),
        _ek(),
        _eg(),
    ]


def _hora_rows(events):
    records = game_to_action_records(process_game(events), events, game_id="g")
    return [r for r in records if r["action_type"] == "hora"]


def test_double_ron_rows():
    rows = _hora_rows(_DOUBLE_RON)
    assert [r["actor"] for r in rows] == [1, 2]
    for r in rows:
        assert r["outcome_hora_yaku"] == ["ドラ", "一気通貫"]
        assert r["outcome_hora_han"] == 3
        assert r["is_double_ron"] is True
        assert r["outcome_hora_verified"] is False
        assert r["outcome_deltas"] == [-11600, 5800, 5800, 0]
        assert r["outcome_hora_winners"] == [1, 2]
        assert r["outcome_delta_actor"] == 5800


def test_chankan_double_ron_both_get_chankan():
    rows = _hora_rows(_chankan_double_ron())
    assert [r["actor"] for r in rows] == [2, 3]
    for r in rows:
        assert r["outcome_hora_yaku"] == ["槍槓", "ドラ", "一気通貫"]
        assert r["outcome_hora_han"] == 4
        assert r["is_double_ron"] is True
        assert r["outcome_hora_verified"] is False
        assert r["outcome_deltas"] == [0, -16000, 8000, 8000]
        assert r["outcome_delta_actor"] == 8000
        assert r["is_chankan_rinshan"] is True


def test_ryukyoku_outcome_deltas():
    events = [
        _sg(),
        _sk(),
        _tsumo(0, "1s"),
        _dahai(0, "1s", True),
        _ryukyoku((1500, -500, -500, -500)),
        _ek(),
        _eg(),
    ]
    records = game_to_action_records(process_game(events), events, game_id="g")
    assert [r["action_type"] for r in records] == ["tsumo", "dahai", "ryukyoku"]
    for r in records:
        assert r["outcome_is_hora"] is False
        assert r["outcome_deltas"] == [1500, -500, -500, -500]
    assert [r["outcome_delta_actor"] for r in records] == [1500, 1500, None]


_INCOMPLETE = [
    _sg(),
    _sk(),
    _tsumo(0, "1s"),
    _dahai(0, "1s", True),
    _ek(),
    _sk(kyoku=2),
    _tsumo(0, "1s"),
    _dahai(0, "1s", True),
    _tsumo(1, "2s"),  # end_kyoku が無い（打ち切られた局）
]


def test_incomplete_kyoku_not_in_action_records():
    records = game_to_action_records(process_game(_INCOMPLETE), _INCOMPLETE, game_id="g")
    assert {r["kyoku_seq"] for r in records} == {0}
    assert len(records) == 2


def test_incomplete_kyoku_keeps_shanten_rows():
    """旧仕様の固定: shanten は未完局でも行を出力する（action / kawa と異なる）。"""
    records = game_to_shanten_records(process_game(_INCOMPLETE), _INCOMPLETE, game_id="g")
    assert [(r["kyoku_seq"], r["discard_seq"]) for r in records] == [(0, 0), (1, 0)]


def test_dora_event_not_counted_in_event_seq():
    events = [
        _sg(),
        _sk(),
        _tsumo(0, "1s"),
        _dahai(0, "1s", True),
        Dora(type="dora", doraMarker="2m"),
        _tsumo(1, "2s"),
        _dahai(1, "2s", True),
        _ek(),
        _eg(),
    ]
    records = game_to_action_records(process_game(events), events, game_id="g")
    assert [r["action_type"] for r in records] == ["tsumo", "dahai", "tsumo", "dahai"]
    assert [r["event_seq"] for r in records] == [0, 1, 2, 3]
    assert records[1]["dora_markers"] == ["1m"]
    assert records[2]["dora_markers"] == ["1m", "2m"]


def test_hora_records_with_events_only_include_completed_kyoku():
    """events を渡す場合は GameReplay から作るので、完了した局の和了だけが対象。

    result にある和了行は、events が空 / 未完局のときは出力されない。
    """
    result = process_game(_DOUBLE_RON)
    assert len(game_to_hora_records(result)) == 2  # events なし: result から
    assert game_to_hora_records(result, events=[]) == []
    incomplete = _DOUBLE_RON[:-2]  # end_kyoku 以降を落とす
    assert game_to_hora_records(process_game(incomplete), incomplete) == []
