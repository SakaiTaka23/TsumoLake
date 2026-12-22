"""Tests for game_to_dahai_records and extended game_to_kyoku_records."""

from pathlib import Path

from dagster_pipeline.processor import process_game
from dagster_pipeline.to_records import (
    game_to_action_records,
    game_to_dahai_records,
    game_to_kyoku_records,
)
from mjai import parse_mjson_lines
from mjai.types.events import (
    Dahai,
    EndGame,
    EndKyoku,
    Hora,
    Kakan,
    Pon,
    Reach,
    ReachAccepted,
    Ryukyoku,
    StartGame,
    StartKyoku,
    Tsumo,
)

FIXTURES = Path(__file__).parents[2] / "mjai-py" / "tests" / "fixtures"

_HAND13 = ("1m", "2m", "3m", "4m", "5m", "6m", "7m", "8m", "9m", "1p", "2p", "3p", "4p")
_T4 = (_HAND13, _HAND13, _HAND13, _HAND13)


def _sg(**kw) -> StartGame:
    defaults = dict(names=("p0", "p1", "p2", "p3"), kyokuFirst=0, akaFlag=True)
    defaults.update(kw)
    return StartGame(type="start_game", **defaults)


def _sk(
    *,
    scores=(25000, 25000, 25000, 25000),
    dora_marker="1m",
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
        tehais=_T4,
    )


def _tsumo(actor: int, pai: str) -> Tsumo:
    return Tsumo(type="tsumo", actor=actor, pai=pai)


def _dahai(actor: int, pai: str, tsumogiri: bool = False) -> Dahai:
    return Dahai(type="dahai", actor=actor, pai=pai, tsumogiri=tsumogiri)


def _riichi(actor: int) -> Reach:
    return Reach(type="reach", actor=actor)


def _reach_accepted(actor: int) -> ReachAccepted:
    return ReachAccepted(type="reach_accepted", actor=actor)


def _hora(actor: int, target: int, deltas: tuple[int, int, int, int], ura=()) -> Hora:
    return Hora(type="hora", actor=actor, target=target, deltas=deltas, uraMarkers=list(ura))


def _ryukyoku(deltas: tuple[int, int, int, int]) -> Ryukyoku:
    return Ryukyoku(type="ryukyoku", deltas=deltas)


def _ek() -> EndKyoku:
    return EndKyoku(type="end_kyoku")


def _eg() -> EndGame:
    return EndGame(type="end_game")


def _pon(actor: int, target: int, pai: str, consumed: tuple) -> Pon:
    return Pon(type="pon", actor=actor, target=target, pai=pai, consumed=consumed)


def _kakan(actor: int, pai: str, consumed: tuple) -> Kakan:
    return Kakan(type="kakan", actor=actor, pai=pai, consumed=consumed)


_HAND1_WITH_E = ("E", "E", "S", "W", "N", "P", "F", "1m", "2m", "3m", "4m", "5m", "6m")


def _make_pon_kakan_events():
    sk = StartKyoku(
        type="start_kyoku",
        bakaze="E",
        doraMarker="1m",
        kyoku=1,
        honba=0,
        kyotaku=0,
        oya=0,
        scores=(25000, 25000, 25000, 25000),
        tehais=(_HAND13, _HAND1_WITH_E, _HAND13, _HAND13),
    )
    return [
        _sg(),
        sk,
        _tsumo(0, "E"),
        _dahai(0, "E", tsumogiri=True),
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
        _tsumo(1, "1s"),
        _hora(1, 1, (-3000, 9000, -3000, -3000)),
        _ek(),
        _eg(),
    ]


# ---------------------------------------------------------------------------
# game_to_action_records — pon→kakan
# ---------------------------------------------------------------------------


class TestKakanActionRecords:
    def test_kakan_fuuro_type_is_kakan_in_action_records(self):
        # Snapshot order: actor_fuuro_types is captured BEFORE state.handle(event),
        # so the kakan record itself carries ['pon'] (pre-upgrade).
        # The hora record (post-upgrade) must carry ['kakan'].
        events = _make_pon_kakan_events()
        result = process_game(events)
        records = game_to_action_records(result, events)
        kakan_records = [
            r for r in records if r.get("action_type") == "kakan" and r.get("actor") == 1
        ]
        assert len(kakan_records) == 1
        assert kakan_records[0].get("actor_fuuro_types") == ["pon"], (
            "kakan record itself must show pre-upgrade ['pon'] fuuro"
        )
        hora_records = [r for r in records if r.get("action_type") == "hora"]
        assert len(hora_records) == 1
        assert "kakan" in hora_records[0].get("actor_fuuro_types", []), (
            "hora record must reflect post-upgrade ['kakan'] fuuro for actor 1"
        )

    def test_chankan_ron_is_chankan_rinshan_in_hora_record(self):
        # chankan ron (kakan → hora, no intervening tsumo):
        # the hora action record must carry is_chankan_rinshan=True
        sk = StartKyoku(
            type="start_kyoku",
            bakaze="E",
            doraMarker="1m",
            kyoku=1,
            honba=0,
            kyotaku=0,
            oya=0,
            scores=(25000, 25000, 25000, 25000),
            tehais=(_HAND13, _HAND1_WITH_E, _HAND13, _HAND13),
        )
        events = [
            _sg(),
            sk,
            _tsumo(0, "E"),
            _dahai(0, "E", tsumogiri=True),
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
            _ek(),
            _eg(),
        ]
        result = process_game(events)
        records = game_to_action_records(result, events)
        hora_records = [r for r in records if r.get("action_type") == "hora"]
        assert len(hora_records) == 1
        assert hora_records[0].get("is_chankan_rinshan") is True, (
            "chankan ron hora record must carry is_chankan_rinshan=True"
        )


# ---------------------------------------------------------------------------
# game_to_kyoku_records 拡張フィールド
# ---------------------------------------------------------------------------


class TestKyokuRecordsExtended:
    def _make_riichi_hora(self):
        events = [
            _sg(),
            _sk(scores=(25000, 25000, 25000, 25000), dora_marker="1m"),
            _tsumo(actor=0, pai="9p"),
            _dahai(actor=0, pai="9p"),
            _riichi(actor=0),
            _dahai(actor=0, pai="4p"),
            _reach_accepted(actor=0),
            _tsumo(actor=0, pai="1s"),
            _hora(actor=0, target=0, deltas=(9000, -3000, -3000, -3000), ura=["1m"]),
            _ek(),
            _eg(),
        ]
        result = process_game(events)
        return game_to_kyoku_records(result)

    def test_has_junme_final(self):
        recs = self._make_riichi_hora()
        assert "junme_final" in recs[0]

    def test_has_num_riichi_players(self):
        recs = self._make_riichi_hora()
        assert recs[0]["num_riichi_players"] == 1

    def test_has_riichi_player_ids(self):
        recs = self._make_riichi_hora()
        assert recs[0]["riichi_player_ids"] == [0]

    def test_num_kans_zero_when_no_kan(self):
        recs = self._make_riichi_hora()
        assert recs[0]["num_kans"] == 0

    def test_total_discards_counts_dahais(self):
        recs = self._make_riichi_hora()
        # actor 0 が 2 回打牌した（9p と 4p）
        assert recs[0]["total_discards"] == 2

    def test_deltas_match_scores_diff(self):
        recs = self._make_riichi_hora()
        rec = recs[0]
        sb = rec["scores_before"]
        sa = rec["scores_after"]
        expected = [sa[i] - sb[i] for i in range(4)]
        assert rec["deltas"] == expected

    def test_hora_tile(self):
        recs = self._make_riichi_hora()
        assert recs[0]["hora_tile"] == "1s"

    def test_hora_is_ron_false_for_tsumo(self):
        recs = self._make_riichi_hora()
        assert recs[0]["hora_is_ron"] is False

    def test_hora_winners(self):
        recs = self._make_riichi_hora()
        assert recs[0]["hora_winners"] == [0]

    def test_ura_dora_markers(self):
        recs = self._make_riichi_hora()
        assert recs[0]["ura_dora_markers"] == ["1m"]

    def test_ryukyoku_hora_tile_none(self):
        events = [
            _sg(),
            _sk(),
            _ryukyoku(deltas=(1500, -500, -500, -500)),
            _ek(),
            _eg(),
        ]
        result = process_game(events)
        recs = game_to_kyoku_records(result)
        assert recs[0]["hora_tile"] is None
        assert recs[0]["hora_is_ron"] is None
        assert recs[0]["hora_winners"] == []
        assert recs[0]["ura_dora_markers"] == []

    def test_no_riichi_players(self):
        events = [
            _sg(),
            _sk(),
            _tsumo(actor=0, pai="1s"),
            _hora(actor=0, target=0, deltas=(4000, -1000, -1500, -1500)),
            _ek(),
            _eg(),
        ]
        result = process_game(events)
        recs = game_to_kyoku_records(result)
        assert recs[0]["num_riichi_players"] == 0
        assert recs[0]["riichi_player_ids"] == []

    def test_existing_fields_still_present(self):
        events = [
            _sg(),
            _sk(),
            _tsumo(actor=0, pai="1s"),
            _hora(actor=0, target=0, deltas=(4000, -1000, -1500, -1500)),
            _ek(),
            _eg(),
        ]
        result = process_game(events)
        recs = game_to_kyoku_records(result)
        rec = recs[0]
        for key in (
            "bakaze",
            "kyoku",
            "honba",
            "kyotaku",
            "oya",
            "scores_before",
            "scores_after",
            "is_hora",
            "is_ryukyoku",
            "dora_markers",
        ):
            assert key in rec


# ---------------------------------------------------------------------------
# game_to_dahai_records
# ---------------------------------------------------------------------------


class TestDahaiRecords:
    def _make_simple_riichi_events(self):
        return [
            _sg(),
            _sk(scores=(25000, 25000, 25000, 25000), dora_marker="1m"),
            _tsumo(actor=0, pai="9p"),
            _dahai(actor=0, pai="9p"),
            _riichi(actor=0),
            _dahai(actor=0, pai="4p"),
            _reach_accepted(actor=0),
            _tsumo(actor=0, pai="1s"),
            _hora(actor=0, target=0, deltas=(9000, -3000, -3000, -3000), ura=["1m"]),
            _ek(),
            _eg(),
        ]

    def test_returns_list(self):
        events = self._make_simple_riichi_events()
        result = process_game(events)
        recs = game_to_dahai_records(result, events)
        assert isinstance(recs, list)

    def test_dahai_count_matches_dahai_events(self):
        events = self._make_simple_riichi_events()
        result = process_game(events)
        recs = game_to_dahai_records(result, events)
        dahai_count = sum(1 for e in events if e.type == "dahai")
        assert len(recs) == dahai_count

    def test_required_fields_present(self):
        events = self._make_simple_riichi_events()
        result = process_game(events)
        recs = game_to_dahai_records(result, events)
        required = [
            "game_id",
            "kyoku_seq",
            "actor",
            "pai",
            "tsumogiri",
            "tsumo_tile",
            "tehai_before",
            "tehai_after",
            "score_actor",
            "score_max_opponent",
            "dora_count_in_discard",
            "is_riichi_discard",
            "kawa_lengths",
            "outcome_tile_was_called",
            "outcome_tile_called_by",
        ]
        for rec in recs:
            for field in required:
                assert field in rec, f"Missing field: {field}"

    def test_game_id_propagated(self):
        events = self._make_simple_riichi_events()
        result = process_game(events)
        recs = game_to_dahai_records(result, events, game_id="test_game")
        for rec in recs:
            assert rec["game_id"] == "test_game"

    def test_first_dahai_tsumo_tile(self):
        # actor 0 の1枚目の打牌は tsumo=9p なので tsumo_tile == "9p"
        events = self._make_simple_riichi_events()
        result = process_game(events)
        recs = game_to_dahai_records(result, events)
        assert recs[0]["tsumo_tile"] == "9p"

    def test_first_dahai_tehai_before_contains_tsumo(self):
        events = self._make_simple_riichi_events()
        result = process_game(events)
        recs = game_to_dahai_records(result, events)
        assert "9p" in recs[0]["tehai_before"]

    def test_tehai_after_has_one_fewer(self):
        events = self._make_simple_riichi_events()
        result = process_game(events)
        recs = game_to_dahai_records(result, events)
        for rec in recs:
            assert len(rec["tehai_after"]) == len(rec["tehai_before"]) - 1

    def test_tehai_after_excludes_pai(self):
        events = self._make_simple_riichi_events()
        result = process_game(events)
        recs = game_to_dahai_records(result, events)
        for rec in recs:
            pai = rec["pai"]
            before_count = rec["tehai_before"].count(pai)
            after_count = rec["tehai_after"].count(pai)
            assert after_count == before_count - 1

    def test_is_riichi_discard_second_dahai(self):
        # 2枚目の dahai はリーチ宣言後なので is_riichi_discard=True
        events = self._make_simple_riichi_events()
        result = process_game(events)
        recs = game_to_dahai_records(result, events)
        assert recs[0]["is_riichi_discard"] is False
        assert recs[1]["is_riichi_discard"] is True

    def test_score_actor_matches_scores(self):
        events = self._make_simple_riichi_events()
        result = process_game(events)
        recs = game_to_dahai_records(result, events)
        # 最初の打牌時点 scores は全員 25000
        assert recs[0]["score_actor"] == 25000

    def test_score_max_opponent(self):
        events = self._make_simple_riichi_events()
        result = process_game(events)
        recs = game_to_dahai_records(result, events)
        assert recs[0]["score_max_opponent"] == 25000

    def test_kawa_lengths_initial(self):
        events = self._make_simple_riichi_events()
        result = process_game(events)
        recs = game_to_dahai_records(result, events)
        # 最初の打牌時点で捨て牌は0枚
        assert recs[0]["kawa_lengths"] == [0, 0, 0, 0]

    def test_kawa_lengths_after_first_dahai(self):
        events = self._make_simple_riichi_events()
        result = process_game(events)
        recs = game_to_dahai_records(result, events)
        # 2枚目の打牌時点で actor 0 の捨て牌は 1 枚
        assert recs[1]["kawa_lengths"][0] == 1

    def test_kyoku_seq_zero(self):
        events = self._make_simple_riichi_events()
        result = process_game(events)
        recs = game_to_dahai_records(result, events)
        for rec in recs:
            assert rec["kyoku_seq"] == 0

    def test_outcome_tile_was_called_false_when_not_called(self):
        events = self._make_simple_riichi_events()
        result = process_game(events)
        recs = game_to_dahai_records(result, events)
        # このゲームでは ron / 鳴きはない
        for rec in recs:
            assert rec["outcome_tile_was_called"] is False
            assert rec["outcome_tile_called_by"] is None

    def test_empty_events_returns_empty(self):
        events = [
            StartGame(
                type="start_game",
                names=("p0", "p1", "p2", "p3"),
                kyokuFirst=0,
                akaFlag=True,
            ),
            EndGame(type="end_game"),
        ]
        result = process_game(events)
        recs = game_to_dahai_records(result, events)
        assert recs == []

    def test_multi_kyoku_kyoku_seq(self):
        events = [
            _sg(),
            _sk(scores=(25000, 25000, 25000, 25000), kyoku=1, oya=0),
            _tsumo(actor=0, pai="9p"),
            _dahai(actor=0, pai="9p"),
            _hora(actor=0, target=0, deltas=(4000, -1000, -1500, -1500)),
            _ek(),
            _sk(scores=(29000, 24000, 23500, 23500), kyoku=2, honba=1, oya=1),
            _tsumo(actor=1, pai="8p"),
            _dahai(actor=1, pai="8p"),
            _hora(actor=1, target=1, deltas=(-1000, 4300, -1500, -1800)),
            _ek(),
            _eg(),
        ]
        result = process_game(events)
        recs = game_to_dahai_records(result, events)
        assert len(recs) == 2
        assert recs[0]["kyoku_seq"] == 0
        assert recs[1]["kyoku_seq"] == 1

    def test_ron_outcome_tile_was_called(self):
        # actor 0 が打牌 → actor 1 がロン
        events = [
            _sg(),
            _sk(scores=(25000, 25000, 25000, 25000), dora_marker="1m"),
            _tsumo(actor=0, pai="1m"),
            _dahai(actor=0, pai="1m", tsumogiri=True),
            _hora(actor=1, target=0, deltas=(-8000, 8000, 0, 0)),
            _ek(),
            _eg(),
        ]
        result = process_game(events)
        recs = game_to_dahai_records(result, events)
        assert len(recs) == 1
        assert recs[0]["outcome_tile_was_called"] is True
        assert recs[0]["outcome_tile_called_by"] == 1

    def test_dora_count_in_discard_for_dora_tile(self):
        # dora_marker="1m" -> actual_dora="2m"; actor 0 が 2m を捨てる
        events = [
            _sg(),
            _sk(scores=(25000, 25000, 25000, 25000), dora_marker="1m"),
            _tsumo(actor=0, pai="2m"),
            _dahai(actor=0, pai="2m"),
            _hora(actor=0, target=0, deltas=(4000, -1000, -1500, -1500)),
            _ek(),
            _eg(),
        ]
        result = process_game(events)
        recs = game_to_dahai_records(result, events)
        assert recs[0]["dora_count_in_discard"] == 1

    def test_dora_count_in_discard_for_non_dora(self):
        # dora_marker="1m" -> actual_dora="2m"; actor 0 が 9p を捨てる
        events = [
            _sg(),
            _sk(scores=(25000, 25000, 25000, 25000), dora_marker="1m"),
            _tsumo(actor=0, pai="9p"),
            _dahai(actor=0, pai="9p"),
            _hora(actor=0, target=0, deltas=(4000, -1000, -1500, -1500)),
            _ek(),
            _eg(),
        ]
        result = process_game(events)
        recs = game_to_dahai_records(result, events)
        assert recs[0]["dora_count_in_discard"] == 0

    def test_dora_count_red_five_counts_as_dora(self):
        # 赤五牌 5mr を捨てる → dora_count_in_discard == 1
        _HAND13_RED = (
            "1m",
            "2m",
            "3m",
            "4m",
            "5mr",
            "6m",
            "7m",
            "8m",
            "9m",
            "1p",
            "2p",
            "3p",
            "4p",
        )
        events = [
            _sg(),
            StartKyoku(
                type="start_kyoku",
                bakaze="E",
                doraMarker="9m",
                kyoku=1,
                honba=0,
                kyotaku=0,
                oya=0,
                scores=(25000, 25000, 25000, 25000),
                tehais=(_HAND13_RED, _HAND13, _HAND13, _HAND13),
            ),
            _tsumo(actor=0, pai="5mr"),
            _dahai(actor=0, pai="5mr"),
            _hora(actor=0, target=0, deltas=(4000, -1000, -1500, -1500)),
            _ek(),
            _eg(),
        ]
        result = process_game(events)
        recs = game_to_dahai_records(result, events)
        assert recs[0]["dora_count_in_discard"] == 1


# ---------------------------------------------------------------------------
# fixture ベース
# ---------------------------------------------------------------------------


class TestDahaiRecordsFixture:
    def test_full_sequence_dahai_count(self):
        text = (FIXTURES / "game_full_sequence.mjson").read_text()
        events = parse_mjson_lines(text)
        result = process_game(events)
        recs = game_to_dahai_records(result, events)
        dahai_count = sum(1 for e in events if e.type == "dahai")
        assert len(recs) == dahai_count

    def test_full_sequence_reach_discard_flag(self):
        # game_full_sequence は reach → reach_accepted の間に dahai がないため
        # is_riichi_discard=True の行はゼロ
        text = (FIXTURES / "game_full_sequence.mjson").read_text()
        events = parse_mjson_lines(text)
        result = process_game(events)
        recs = game_to_dahai_records(result, events)
        reach_discards = [r for r in recs if r["is_riichi_discard"]]
        assert len(reach_discards) == 0
