"""TDD: Unit tests for state layer (ScoreState, KyokuState, DoraState, KawaState)."""

import logging
from typing import cast

import pytest

from mjai.state.dora_state import DoraState
from mjai.state.kawa_state import KawaState
from mjai.state.kyoku_state import KyokuState
from mjai.state.score_state import ScoreState
from mjai.state.tehai_state import TehaiState, remove_tehai
from mjai.types.events import (
    Ankan,
    Chi,
    Dahai,
    Daiminkan,
    Dora,
    Hora,
    InitTehai,
    Kakan,
    Pon,
    Reach,
    ReachAccepted,
    StartKyoku,
    Tsumo,
)
from mjai.types.internal import KakanFuuro
from mjai.types.tiles import Tile

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

_HAND13 = ("1m", "2m", "3m", "4m", "5m", "6m", "7m", "8m", "9m", "1p", "2p", "3p", "4p")
_TEHAIS = cast(
    tuple[InitTehai, InitTehai, InitTehai, InitTehai], (_HAND13, _HAND13, _HAND13, _HAND13)
)


def _make_start_kyoku(
    *,
    scores=(25000, 25000, 25000, 25000),
    dora_marker: Tile = "1m",
    kyoku=1,
    honba=0,
    kyotaku=0,
    oya=0,
    bakaze="E",
) -> StartKyoku:
    return StartKyoku(
        type="start_kyoku",
        bakaze=bakaze,
        doraMarker=dora_marker,
        kyoku=kyoku,
        honba=honba,
        kyotaku=kyotaku,
        oya=oya,
        scores=scores,
        tehais=_TEHAIS,
    )


def _reach_accepted(actor: int) -> ReachAccepted:
    return ReachAccepted(type="reach_accepted", actor=actor)


def _hora(actor: int, target: int, deltas: tuple[int, int, int, int]) -> Hora:
    return Hora(type="hora", actor=actor, target=target, deltas=deltas, uraMarkers=[])


def _pon(actor: int, target: int, pai: Tile = "1m") -> Pon:
    return Pon(type="pon", actor=actor, target=target, pai=pai, consumed=("1m", "1m"))


def _chi(actor: int, target: int, pai: Tile = "3m") -> Chi:
    return Chi(type="chi", actor=actor, target=target, pai=pai, consumed=("1m", "2m"))


def _daiminkan(actor: int, target: int, pai: Tile = "1m") -> Daiminkan:
    return Daiminkan(
        type="daiminkan",
        actor=actor,
        target=target,
        pai=pai,
        consumed=("1m", "1m", "1m"),
    )


def _dora(dora_marker: Tile) -> Dora:
    return Dora(type="dora", doraMarker=dora_marker)


def _tsumo(actor: int, pai: Tile) -> Tsumo:
    return Tsumo(type="tsumo", actor=actor, pai=pai)


def _dahai(actor: int, pai: Tile) -> Dahai:
    return Dahai(type="dahai", actor=actor, pai=pai, tsumogiri=False)


def _riichi(actor: int) -> Reach:
    return Reach(type="reach", actor=actor)


# ---------------------------------------------------------------------------
# ScoreState
# ---------------------------------------------------------------------------


class TestScoreState:
    def test_initial_scores(self):
        start = _make_start_kyoku(scores=(30000, 20000, 25000, 25000))
        ss = ScoreState(start)
        assert ss.get() == (30000, 20000, 25000, 25000)

    def test_riichi_accepted_deducts_1000(self):
        start = _make_start_kyoku(scores=(25000, 25000, 25000, 25000))
        ss = ScoreState(start)
        ss.handle(_reach_accepted(actor=0))
        scores = ss.get()
        assert scores[0] == 24000
        # other players unaffected
        assert scores[1] == 25000
        assert scores[2] == 25000
        assert scores[3] == 25000

    def test_multiple_riichi_accepted(self):
        start = _make_start_kyoku(scores=(25000, 25000, 25000, 25000))
        ss = ScoreState(start)
        ss.handle(_reach_accepted(actor=0))
        ss.handle(_reach_accepted(actor=2))
        scores = ss.get()
        assert scores[0] == 24000
        assert scores[1] == 25000
        assert scores[2] == 24000
        assert scores[3] == 25000

    def test_hora_deltas_not_applied_by_score_state(self):
        """ScoreState does not apply hora deltas itself; that is process_game's job."""
        start = _make_start_kyoku(scores=(25000, 25000, 25000, 25000))
        ss = ScoreState(start)
        ss.handle(_hora(actor=0, target=0, deltas=(8000, -2000, -3000, -3000)))
        # ScoreState.handle ignores hora events
        assert ss.get() == (25000, 25000, 25000, 25000)

    def test_get_returns_tuple_of_4(self):
        start = _make_start_kyoku()
        ss = ScoreState(start)
        result = ss.get()
        assert isinstance(result, tuple)
        assert len(result) == 4


# ---------------------------------------------------------------------------
# KyokuState
# ---------------------------------------------------------------------------


class TestKyokuState:
    def test_riichi_accepted_registers_reach_player(self):
        start = _make_start_kyoku(kyotaku=0)
        ks = KyokuState(start)
        ks.handle(_reach_accepted(actor=1))
        assert len(ks.riichi_players) == 1
        assert ks.riichi_players[0].player_id == 1

    def test_riichi_accepted_sets_ipatsu(self):
        start = _make_start_kyoku()
        ks = KyokuState(start)
        ks.handle(_reach_accepted(actor=0))
        assert ks.riichi_players[0].is_ipatsu is True

    def test_riichi_accepted_increments_kyotaku(self):
        start = _make_start_kyoku(kyotaku=0)
        ks = KyokuState(start)
        ks.handle(_reach_accepted(actor=0))
        assert ks.kyotaku == 1

    def test_pon_clears_ipatsu(self):
        start = _make_start_kyoku()
        ks = KyokuState(start)
        ks.handle(_reach_accepted(actor=0))
        ks.handle(_pon(actor=1, target=2))
        assert ks.riichi_players[0].is_ipatsu is False

    def test_chi_clears_ipatsu(self):
        start = _make_start_kyoku()
        ks = KyokuState(start)
        ks.handle(_reach_accepted(actor=0))
        ks.handle(_chi(actor=1, target=0))
        assert ks.riichi_players[0].is_ipatsu is False

    def test_daiminkan_clears_ipatsu(self):
        start = _make_start_kyoku()
        ks = KyokuState(start)
        ks.handle(_reach_accepted(actor=2))
        ks.handle(_daiminkan(actor=1, target=0))
        assert ks.riichi_players[0].is_ipatsu is False

    def test_hora_appended_to_hora_players(self):
        start = _make_start_kyoku()
        ks = KyokuState(start)
        ks.handle(_tsumo(actor=0, pai="1s"))
        ks.handle(_hora(actor=0, target=0, deltas=(8000, -2000, -3000, -3000)))
        assert len(ks.hora_players) == 1
        hp = ks.hora_players[0]
        assert hp.player_id == 0
        assert hp.target_player_id == 0
        assert hp.is_ron is False
        assert hp.hora_tile == "1s"
        assert hp.deltas == (8000, -2000, -3000, -3000)

    def test_ron_is_detected(self):
        start = _make_start_kyoku()
        ks = KyokuState(start)
        ks.handle(_tsumo(actor=0, pai="1m"))
        ks.handle(_dahai(actor=0, pai="1m"))
        ks.handle(_hora(actor=1, target=0, deltas=(-8000, 8000, 0, 0)))
        assert ks.hora_players[0].is_ron is True

    def test_initial_hora_players_empty(self):
        start = _make_start_kyoku()
        ks = KyokuState(start)
        assert ks.hora_players == []

    def test_multiple_riichi_players(self):
        start = _make_start_kyoku(kyotaku=0)
        ks = KyokuState(start)
        ks.handle(_reach_accepted(actor=0))
        ks.handle(_reach_accepted(actor=2))
        assert len(ks.riichi_players) == 2
        assert ks.kyotaku == 2

    def test_dahai_by_riichi_player_clears_own_ipatsu(self):
        start = _make_start_kyoku(oya=0)
        ks = KyokuState(start)
        ks.handle(_reach_accepted(actor=0))
        # reach player discards after reach_accepted -> ipatsu should clear
        ks.handle(_dahai(actor=0, pai="4p"))
        assert ks.riichi_players[0].is_ipatsu is False

    def test_kakan_clears_ipatsu_on_riichi_player(self):
        start = _make_start_kyoku()
        ks = KyokuState(start)
        ks.handle(_reach_accepted(actor=0))
        ks.handle(Kakan(type="kakan", actor=1, pai="E", consumed=("E", "E", "E")))
        assert ks.riichi_players[0].is_ipatsu is False

    def test_kakan_sets_last_pai_for_chankan(self):
        start = _make_start_kyoku()
        ks = KyokuState(start)
        ks.handle(Kakan(type="kakan", actor=1, pai="E", consumed=("E", "E", "E")))
        assert ks._last_pai == "E"

    def test_kakan_sets_is_chankan_rinshan(self):
        start = _make_start_kyoku()
        ks = KyokuState(start)
        ks.handle(Kakan(type="kakan", actor=1, pai="E", consumed=("E", "E", "E")))
        assert ks.is_chankan_rinshan is True

    def test_dahai_clears_is_chankan_rinshan(self):
        start = _make_start_kyoku()
        ks = KyokuState(start)
        ks.handle(Kakan(type="kakan", actor=1, pai="E", consumed=("E", "E", "E")))
        ks.handle(_dahai(actor=1, pai="1m"))
        assert ks.is_chankan_rinshan is False

    def test_tsumo_does_not_clear_is_chankan_rinshan(self):
        # rinshan tsumo (after kakan) must keep is_chankan_rinshan True;
        # only a subsequent dahai should clear it
        start = _make_start_kyoku()
        ks = KyokuState(start)
        ks.handle(Kakan(type="kakan", actor=1, pai="E", consumed=("E", "E", "E")))
        ks.handle(_tsumo(actor=1, pai="1s"))
        assert ks.is_chankan_rinshan is True


# ---------------------------------------------------------------------------
# DoraState
# ---------------------------------------------------------------------------


class TestDoraState:
    def test_initial_dora_marker_from_start_kyoku(self):
        start = _make_start_kyoku(dora_marker="1m")
        ds = DoraState(start)
        assert ds.get() == ["1m"]

    def test_initial_actual_dora(self):
        start = _make_start_kyoku(dora_marker="1m")
        ds = DoraState(start)
        assert ds.get_actual_dora() == ["2m"]

    def test_dora_event_adds_marker(self):
        start = _make_start_kyoku(dora_marker="1m")
        ds = DoraState(start)
        ds.handle(_dora("3p"))
        assert ds.get() == ["1m", "3p"]

    def test_dora_event_adds_actual_dora(self):
        start = _make_start_kyoku(dora_marker="1m")
        ds = DoraState(start)
        ds.handle(_dora("3p"))
        # 3p -> actual dora is 4p
        assert ds.get_actual_dora() == ["2m", "4p"]

    def test_multiple_dora_events(self):
        start = _make_start_kyoku(dora_marker="1m")
        ds = DoraState(start)
        ds.handle(_dora("5s"))
        ds.handle(_dora("N"))
        assert len(ds.get()) == 3
        assert len(ds.get_actual_dora()) == 3

    def test_non_dora_event_ignored(self):
        start = _make_start_kyoku(dora_marker="1m")
        ds = DoraState(start)
        ds.handle(_tsumo(actor=0, pai="9s"))
        assert ds.get() == ["1m"]

    def test_wrap_around_suit(self):
        # 9m -> actual dora is 1m
        start = _make_start_kyoku(dora_marker="9m")
        ds = DoraState(start)
        assert ds.get_actual_dora() == ["1m"]

    def test_wind_wrap_around(self):
        # N (North) -> actual dora is E
        start = _make_start_kyoku(dora_marker="N")
        ds = DoraState(start)
        assert ds.get_actual_dora() == ["E"]

    def test_dragon_wrap_around(self):
        # C (Chun) -> actual dora is P (Haku)
        start = _make_start_kyoku(dora_marker="C")
        ds = DoraState(start)
        assert ds.get_actual_dora() == ["P"]


# ---------------------------------------------------------------------------
# KawaState
# ---------------------------------------------------------------------------


class TestKawaState:
    def test_initial_remaining_70(self):
        ks = KawaState()
        assert ks.remaining == 70

    def test_tsumo_decrements_remaining(self):
        ks = KawaState()
        ks.handle(_tsumo(actor=0, pai="1m"))
        assert ks.remaining == 69

    def test_multiple_tsumo_decrements(self):
        ks = KawaState()
        for i in range(5):
            ks.handle(_tsumo(actor=i % 4, pai="1m"))
        assert ks.remaining == 65

    def test_not_haitei_hotei_initially(self):
        ks = KawaState()
        assert ks.is_haitei_hotei is False

    def test_is_haitei_hotei_when_remaining_reaches_zero(self):
        ks = KawaState()
        for i in range(70):
            ks.handle(_tsumo(actor=i % 4, pai="1m"))
        assert ks.remaining == 0
        assert ks.is_haitei_hotei is True

    def test_rinshan_tsumo_after_ankan_decrements_remaining(self):
        ks = KawaState()
        ks.handle(_tsumo(actor=0, pai="1m"))
        ks.handle(Ankan(type="ankan", actor=0, consumed=("2m", "2m", "2m", "2m")))
        ks.handle(_tsumo(actor=0, pai="3m"))  # 嶺上ツモ（王牌補充で山が1枚減る）
        assert ks.remaining == 68

    def test_rinshan_tsumo_after_daiminkan_and_kakan_decrement_remaining(self):
        ks = KawaState()
        ks.handle(_dahai(actor=1, pai="1m"))
        ks.handle(_daiminkan(actor=0, target=1))
        ks.handle(_tsumo(actor=0, pai="3m"))  # 嶺上ツモ
        assert ks.remaining == 69
        ks.handle(Kakan(type="kakan", actor=2, pai="5p", consumed=("5p", "5p", "5p")))
        ks.handle(_tsumo(actor=2, pai="6p"))  # 嶺上ツモ
        assert ks.remaining == 68

    def test_dahai_does_not_change_remaining(self):
        ks = KawaState()
        ks.handle(_dahai(actor=0, pai="9m"))
        assert ks.remaining == 70

    def test_riichi_event_does_not_decrement_remaining(self):
        ks = KawaState()
        ks.handle(_riichi(actor=0))
        assert ks.remaining == 70

    def test_sutehai_recorded_on_dahai(self):
        ks = KawaState()
        ks.handle(_dahai(actor=0, pai="9m"))
        ks.handle(_dahai(actor=0, pai="8p"))
        kawas = ks.get_kawas()
        assert kawas[0].sutehai == ["9m", "8p"]


# ---------------------------------------------------------------------------
# TehaiState
# ---------------------------------------------------------------------------

_TEHAIS_WITH_E_PAIRS = cast(
    tuple[InitTehai, InitTehai, InitTehai, InitTehai],
    (
        _HAND13,
        ("E", "E", "S", "W", "N", "P", "F", "1m", "2m", "3m", "4m", "5m", "6m"),
        _HAND13,
        _HAND13,
    ),
)


def _make_start_kyoku_pon_kakan() -> StartKyoku:
    return StartKyoku(
        type="start_kyoku",
        bakaze="E",
        doraMarker="1m",
        kyoku=1,
        honba=0,
        kyotaku=0,
        oya=0,
        scores=(25000, 25000, 25000, 25000),
        tehais=_TEHAIS_WITH_E_PAIRS,
    )


class TestTehaiState:
    def _make_tehai_state_after_kakan(self) -> TehaiState:
        start = _make_start_kyoku_pon_kakan()
        ts = TehaiState(start)
        ts.handle(Tsumo(type="tsumo", actor=0, pai="E"))
        ts.handle(Dahai(type="dahai", actor=0, pai="E", tsumogiri=True))
        ts.handle(Pon(type="pon", actor=1, target=0, pai="E", consumed=("E", "E")))
        ts.handle(Dahai(type="dahai", actor=1, pai="6m", tsumogiri=False))
        ts.handle(Tsumo(type="tsumo", actor=1, pai="E"))
        ts.handle(Kakan(type="kakan", actor=1, pai="E", consumed=("E", "E", "E")))
        return ts

    def test_kakan_removes_pai_from_tehai(self):
        ts = self._make_tehai_state_after_kakan()
        hand = ts.get()[1]
        assert "E" not in hand.tehai
        assert hand.tsumo is None

    def test_kakan_replaces_pon_fuuro_with_kakan_fuuro(self):
        ts = self._make_tehai_state_after_kakan()
        fuuro = ts.get()[1].fuuros[0]
        assert isinstance(fuuro, KakanFuuro)
        assert fuuro.actor == 1
        assert fuuro.pai == "E"
        assert fuuro.consumed == ("E", "E", "E")
        assert fuuro.pon_target == 0
        assert fuuro.pon_pai == "E"
        assert fuuro.pon_consumed == ("E", "E")

    def test_kakan_fallback_no_prior_pon(self):
        # Defensive / known-defect path: kakan without a prior Pon fuuro
        # (e.g. partial replay or corrupt stream). TehaiState stores the raw
        # Kakan event in fuuros instead of a KakanFuuro.
        #
        # KNOWN DEFECT: without the Pon step, the 2 consumed tiles are never
        # removed from tehai. The handler only removes event.pai (1 tile),
        # leaving tehai.count("E") == 2 while consumed claims 3 tiles.
        # This is a partial-replay edge case; valid MJAI always has pon→kakan.
        start = _make_start_kyoku_pon_kakan()
        ts = TehaiState(start)
        ts.handle(Tsumo(type="tsumo", actor=1, pai="E"))
        ts.handle(Kakan(type="kakan", actor=1, pai="E", consumed=("E", "E", "E")))
        hand = ts.get()[1]
        fuuro = hand.fuuros[0]
        assert fuuro.type == "kakan"
        assert not isinstance(fuuro, KakanFuuro)
        assert hand.tsumo is None
        # consumed tiles were not removed (known defect): 2 E's remain in tehai
        assert hand.tehai.count("E") == 2

    def test_ankan_from_hand_keeps_unrelated_tsumo(self):
        """手の中の 4 枚で暗槓したとき、無関係なツモ牌が嶺上ツモで消えない。"""
        tehais = cast(
            tuple[InitTehai, InitTehai, InitTehai, InitTehai],
            (
                ("1s", "1s", "1s", "1s", "1m", "2m", "6m", "7m", "7m", "5pr", "6p", "7p", "2s"),
                _HAND13,
                _HAND13,
                _HAND13,
            ),
        )
        ts = TehaiState(_make_start_kyoku().model_copy(update={"tehais": tehais}))
        ts.handle(Tsumo(type="tsumo", actor=0, pai="4s"))
        ts.handle(Ankan(type="ankan", actor=0, consumed=("1s", "1s", "1s", "1s")))
        ts.handle(Tsumo(type="tsumo", actor=0, pai="4s"))  # 嶺上ツモ
        hand = ts.get()[0]
        assert len(hand.tehai) + (1 if hand.tsumo else 0) == 11
        assert hand.tehai.count("4s") == 1
        assert hand.tsumo == "4s"

    def test_ankan_with_tsumo_tile(self):
        """ツモ牌を含めて暗槓したときも 4 枚が手牌から消える。"""
        tehais = cast(
            tuple[InitTehai, InitTehai, InitTehai, InitTehai],
            (
                ("1s", "1s", "1s", "1m", "2m", "3m", "6m", "7m", "8m", "5pr", "6p", "7p", "2s"),
                _HAND13,
                _HAND13,
                _HAND13,
            ),
        )
        ts = TehaiState(_make_start_kyoku().model_copy(update={"tehais": tehais}))
        ts.handle(Tsumo(type="tsumo", actor=0, pai="1s"))
        ts.handle(Ankan(type="ankan", actor=0, consumed=("1s", "1s", "1s", "1s")))
        hand = ts.get()[0]
        assert "1s" not in hand.tehai
        assert hand.tsumo is None
        assert len(hand.tehai) == 10


class TestKakanRedFive:
    @staticmethod
    def _run(
        pon_pai: Tile,
        pon_consumed: tuple[Tile, Tile],
        hand_extra: Tile,
        kakan_pai: Tile,
        kakan_consumed: tuple[Tile, Tile, Tile],
    ) -> TehaiState:
        actor1: tuple[Tile, ...] = (
            *pon_consumed,
            "1m",
            "2m",
            "3m",
            "4m",
            "6m",
            "7m",
            "8m",
            "9m",
            "1s",
            "2s",
            "3s",
        )
        tehais = cast(
            tuple[InitTehai, InitTehai, InitTehai, InitTehai],
            (_HAND13, actor1, _HAND13, _HAND13),
        )
        ts = TehaiState(_make_start_kyoku().model_copy(update={"tehais": tehais}))
        ts.handle(Pon(type="pon", actor=1, target=0, pai=pon_pai, consumed=pon_consumed))
        ts.handle(Dahai(type="dahai", actor=1, pai="1m", tsumogiri=False))
        ts.handle(Tsumo(type="tsumo", actor=1, pai=hand_extra))
        ts.handle(Kakan(type="kakan", actor=1, pai=kakan_pai, consumed=kakan_consumed))
        return ts

    @pytest.mark.parametrize(
        ("pon_pai", "pon_consumed", "kakan_pai", "kakan_consumed"),
        [
            ("5pr", ("5p", "5p"), "5p", ("5pr", "5p", "5p")),
            ("5p", ("5p", "5pr"), "5p", ("5p", "5p", "5pr")),
            ("5p", ("5p", "5p"), "5pr", ("5p", "5p", "5p")),
        ],
    )
    def test_kakan_finds_pon_across_red_notation(
        self, caplog, pon_pai, pon_consumed, kakan_pai, kakan_consumed
    ):
        with caplog.at_level(logging.WARNING):
            ts = self._run(pon_pai, pon_consumed, kakan_pai, kakan_pai, kakan_consumed)
        hand = ts.get()[1]
        assert len(hand.fuuros) == 1
        fuuro = hand.fuuros[0]
        assert isinstance(fuuro, KakanFuuro)
        assert fuuro.pon_pai == pon_pai
        assert fuuro.pon_consumed == pon_consumed
        assert fuuro.pai == kakan_pai
        assert hand.tsumo is None
        assert hand.tehai.count("5p") + hand.tehai.count("5pr") == 0
        assert len(hand.tehai) == 10
        assert not caplog.records


class TestRemoveTehaiWarning:
    def test_warns_and_returns_unchanged(self, caplog):
        tehai: list[Tile] = ["1m", "2m"]
        with caplog.at_level(logging.WARNING, logger="mjai.state.tehai_state"):
            result = remove_tehai("9p", tehai)
        assert result == ["1m", "2m"]
        assert tehai == ["1m", "2m"]
        assert any("9p" in r.getMessage() for r in caplog.records)

    def test_no_warning_when_present(self, caplog):
        with caplog.at_level(logging.WARNING):
            assert remove_tehai("1m", ["1m", "2m"]) == ["2m"]
        assert not caplog.records
