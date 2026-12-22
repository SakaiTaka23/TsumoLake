"""KyokuStats（分析用の派生値の観測クラス）のテスト。

``mjai-py/tests/state/test_state.py`` から移植したシナリオ（旧 ``KyokuState.junme`` /
``kan_count`` / ``RiichiPlayerInfo.junme``、旧 ``KawaState`` の ``naki_index`` /
``get_naki_calls`` / ``riichi_index``）を ``GameReplay`` 経由で検証する。
"""

from dagster_pipeline.observers import KyokuStats
from mjai.replay import GameReplay
from mjai.types.events import (
    Ankan,
    Chi,
    Dahai,
    Daiminkan,
    Event,
    Hora,
    Kakan,
    Pon,
    Reach,
    ReachAccepted,
    StartKyoku,
    Tsumo,
)

_HAND13 = ("1m", "2m", "3m", "4m", "5m", "6m", "7m", "8m", "9m", "1p", "2p", "3p", "4p")


def _start(oya: int = 0) -> StartKyoku:
    return StartKyoku(
        type="start_kyoku",
        bakaze="E",
        doraMarker="1m",
        kyoku=1,
        honba=0,
        kyotaku=0,
        oya=oya,
        scores=(25000, 25000, 25000, 25000),
        tehais=(_HAND13, _HAND13, _HAND13, _HAND13),
    )


def _tsumo(actor: int, pai: str) -> Tsumo:
    return Tsumo(type="tsumo", actor=actor, pai=pai)  # type: ignore[arg-type]


def _dahai(actor: int, pai: str) -> Dahai:
    return Dahai(type="dahai", actor=actor, pai=pai, tsumogiri=False)  # type: ignore[arg-type]


def _reach(actor: int) -> Reach:
    return Reach(type="reach", actor=actor)


def _reach_accepted(actor: int) -> ReachAccepted:
    return ReachAccepted(type="reach_accepted", actor=actor)


def _round() -> list[Event]:
    """全員がツモ切りで1周する（親の dahai で junme が 1 増える）。"""
    events: list[Event] = []
    for actor in range(4):
        events += [_tsumo(actor, "9m"), _dahai(actor, "9m")]
    return events


def _observe(events: list[Event]) -> KyokuStats:
    stats = KyokuStats()
    kyoku = next(iter(GameReplay([_start(), *events])))
    for _ in stats.watch(kyoku):
        pass
    return stats


class TestJunme:
    def test_riichi_accepted_records_junme(self):
        # oya=0: junme increments on each dahai by actor 0. reach_accepted at junme=3
        events = _round() * 2 + [
            _tsumo(0, "9m"),
            _dahai(0, "9m"),  # junme -> 3
            _tsumo(1, "1m"),
            _reach(1),
            _dahai(1, "1m"),
            _reach_accepted(1),
        ]
        stats = _observe(events)
        assert stats.junme == 3
        assert stats.riichi_junme == [3]

    def test_multiple_riichi_players_record_different_junme(self):
        # oya=0: player 1 reaches at junme=2, player 2 reaches at junme=5
        events: list[Event] = _round() * 2
        events += [_tsumo(1, "1m"), _reach(1), _dahai(1, "1m"), _reach_accepted(1)]
        events += _round() * 3
        events += [_tsumo(2, "1m"), _reach(2), _dahai(2, "1m"), _reach_accepted(2)]
        stats = _observe(events)
        assert stats.riichi_junme == [2, 5]

    def test_junme_counts_only_oya_discards(self):
        stats = _observe([_tsumo(1, "9m"), _dahai(1, "9m"), _tsumo(0, "9m"), _dahai(0, "9m")])
        assert stats.junme == 1

    def test_junme_read_inside_step_is_before_event(self):
        kyoku = next(iter(GameReplay([_start(), _tsumo(0, "9m"), _dahai(0, "9m")])))
        stats = KyokuStats()
        seen = [(step.event.type, stats.junme) for step in stats.watch(kyoku)]
        assert seen == [("tsumo", 0), ("dahai", 0)]
        assert stats.junme == 1


class TestKanCount:
    def test_kakan_increments_kan_count(self):
        stats = _observe([Kakan(type="kakan", actor=1, pai="E", consumed=("E", "E", "E"))])
        assert stats.kan_count == 1

    def test_no_kan(self):
        assert _observe(_round()).kan_count == 0


class TestNakiCalls:
    def test_daiminkan_naki_recorded(self):
        daiminkan = Daiminkan(
            type="daiminkan",
            actor=0,
            target=1,
            pai="1m",
            consumed=("1m", "1m", "1m"),
        )
        stats = _observe([_tsumo(1, "1m"), _dahai(1, "1m"), daiminkan])
        assert stats.naki_calls[1] == [(0, 0, "daiminkan")]
        assert stats.naki_calls[0] == []

    def test_ron_recorded_as_ron(self):
        hora = Hora(type="hora", actor=0, target=1, deltas=(0, 0, 0, 0), uraMarkers=[])
        stats = _observe([_tsumo(1, "1m"), _dahai(1, "1m"), hora])
        assert stats.naki_calls[1] == [(0, 0, "ron")]

    def test_tsumo_hora_not_recorded(self):
        hora = Hora(type="hora", actor=0, target=0, deltas=(0, 0, 0, 0), uraMarkers=[])
        stats = _observe([_tsumo(0, "1m"), hora])
        assert stats.naki_calls == [[], [], [], []]


class TestRiichiIndex:
    def test_riichi_index_set_after_dahai_following_riichi(self):
        # first dahai after reach -> index 0
        stats = _observe([_tsumo(0, "4p"), _reach(0), _dahai(0, "4p")])
        assert stats.riichi_index == [0, None, None, None]

    def test_riichi_index_is_position_in_kawa(self):
        stats = _observe(
            [_tsumo(0, "9m"), _dahai(0, "9m"), _tsumo(0, "4p"), _reach(0), _dahai(0, "4p")]
        )
        assert stats.riichi_index[0] == 1

    def test_no_riichi_index_without_reach(self):
        assert _observe(_round()).riichi_index == [None] * 4


class TestNakiAndKanVariants:
    def test_chi_recorded(self):
        chi = Chi(type="chi", actor=1, target=0, pai="9m", consumed=("7m", "8m"))
        stats = _observe([_tsumo(0, "9m"), _dahai(0, "9m"), chi])
        assert stats.naki_calls[0] == [(0, 1, "chi")]
        assert stats.kan_count == 0

    def test_pon_recorded(self):
        pon = Pon(type="pon", actor=2, target=0, pai="9m", consumed=("9m", "9m"))
        stats = _observe([_tsumo(0, "9m"), _dahai(0, "9m"), pon])
        assert stats.naki_calls[0] == [(0, 2, "pon")]
        assert stats.kan_count == 0

    def test_ankan_counts_kan_without_naki(self):
        ankan = Ankan(type="ankan", actor=1, consumed=("1m", "1m", "1m", "1m"))
        stats = _observe([ankan])
        assert stats.kan_count == 1
        assert stats.naki_calls == [[], [], [], []]

    def test_daiminkan_counts_kan_and_naki(self):
        daiminkan = Daiminkan(
            type="daiminkan", actor=0, target=1, pai="1m", consumed=("1m", "1m", "1m")
        )
        stats = _observe([_tsumo(1, "1m"), _dahai(1, "1m"), daiminkan])
        assert stats.kan_count == 1
        assert stats.naki_calls[1] == [(0, 0, "daiminkan")]

    def test_kakan_counts_kan_without_naki(self):
        stats = _observe([Kakan(type="kakan", actor=1, pai="E", consumed=("E", "E", "E"))])
        assert stats.kan_count == 1
        assert stats.naki_calls == [[], [], [], []]

    def test_double_ron_records_both_callers(self):
        ron1 = Hora(type="hora", actor=0, target=2, deltas=(0, 0, 0, 0), uraMarkers=[])
        ron2 = Hora(type="hora", actor=1, target=2, deltas=(0, 0, 0, 0), uraMarkers=[])
        stats = _observe([_tsumo(2, "1m"), _dahai(2, "1m"), ron1, ron2])
        assert stats.naki_calls[2] == [(0, 0, "ron"), (0, 1, "ron")]


class TestReadingKyokuStateInsideLoop:
    def test_riichi_index_and_junme_unchanged_when_reading_kyoku_state(self):
        events = [_start(), _tsumo(0, "4p"), _reach(0), _dahai(0, "4p"), _reach_accepted(0)]
        kyoku = next(iter(GameReplay(events)))
        stats = KyokuStats()
        seen = []
        for step in stats.watch(kyoku):
            _ = kyoku.state  # ループ内で読んでも step.state（処理前）は変わらない
            assert kyoku.state is step.state
            seen.append((step.event.type, stats.junme, list(stats.riichi_index)))
        assert seen == [
            ("tsumo", 0, [None] * 4),
            ("reach", 0, [None] * 4),
            ("dahai", 0, [None] * 4),
            ("reach_accepted", 1, [0, None, None, None]),
        ]
        assert stats.riichi_index == [0, None, None, None]
        assert stats.junme == 1
        assert stats.riichi_junme == [1]
