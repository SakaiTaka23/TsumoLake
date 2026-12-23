"""TDD: Integration tests for process_game covering full game flows."""

import pytest
from dagster_pipeline.processor import GameResult, HoraInfo, KyokuResult, process_game
from mjai.types.events import (
    Dahai,
    EndGame,
    EndKyoku,
    Hora,
    Reach,
    ReachAccepted,
    Ryukyoku,
    StartGame,
    StartKyoku,
    Tsumo,
)

# ---------------------------------------------------------------------------
# Helpers: build typed Event objects directly (no JSON parsing)
# ---------------------------------------------------------------------------

_HAND13 = ("1m", "2m", "3m", "4m", "5m", "6m", "7m", "8m", "9m", "1p", "2p", "3p", "4p")
_TEHAIS = (_HAND13, _HAND13, _HAND13, _HAND13)


def _start_game(names=("p0", "p1", "p2", "p3"), kyoku_first=0, aka_flag=True) -> StartGame:
    return StartGame(
        type="start_game",
        names=names,
        kyokuFirst=kyoku_first,
        akaFlag=aka_flag,
    )


def _start_kyoku(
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
        tehais=_TEHAIS,
    )


def _tsumo(actor: int, pai: str) -> Tsumo:
    return Tsumo(type="tsumo", actor=actor, pai=pai)


def _dahai(actor: int, pai: str) -> Dahai:
    return Dahai(type="dahai", actor=actor, pai=pai, tsumogiri=False)


def _riichi(actor: int) -> Reach:
    return Reach(type="reach", actor=actor)


def _reach_accepted(actor: int) -> ReachAccepted:
    return ReachAccepted(type="reach_accepted", actor=actor)


def _hora(actor: int, target: int, deltas: tuple[int, int, int, int], ura_markers=()) -> Hora:
    return Hora(
        type="hora",
        actor=actor,
        target=target,
        deltas=deltas,
        uraMarkers=list(ura_markers),
    )


def _ryukyoku(deltas: tuple[int, int, int, int]) -> Ryukyoku:
    return Ryukyoku(type="ryukyoku", deltas=deltas)


def _end_kyoku() -> EndKyoku:
    return EndKyoku(type="end_kyoku")


def _end_game() -> EndGame:
    return EndGame(type="end_game")


# ---------------------------------------------------------------------------
# Minimal full-game event sequences
# ---------------------------------------------------------------------------


def make_tsumo_agari_events():
    return [
        _start_game(),
        _start_kyoku(scores=(25000, 25000, 25000, 25000), dora_marker="5m"),
        _tsumo(actor=0, pai="1s"),
        _hora(actor=0, target=0, deltas=(8000, -2000, -3000, -3000), ura_markers=["2m"]),
        _end_kyoku(),
        _end_game(),
    ]


def make_riichi_hora_events():
    """start_kyoku → tsumo → dahai → reach → reach_accepted → tsumo → hora → end_kyoku → end_game"""
    return [
        _start_game(),
        _start_kyoku(scores=(25000, 25000, 25000, 25000), dora_marker="1m"),
        _tsumo(actor=0, pai="9p"),
        _dahai(actor=0, pai="9p"),
        _riichi(actor=0),
        _dahai(actor=0, pai="4p"),
        _reach_accepted(actor=0),
        _tsumo(actor=0, pai="1s"),
        _hora(actor=0, target=0, deltas=(9000, -3000, -3000, -3000), ura_markers=["1m"]),
        _end_kyoku(),
        _end_game(),
    ]


def make_ryukyoku_events():
    return [
        _start_game(aka_flag=False),
        _start_kyoku(scores=(25000, 25000, 25000, 25000), dora_marker="1m"),
        _ryukyoku(deltas=(1500, -500, -500, -500)),
        _end_kyoku(),
        _end_game(),
    ]


def make_multi_kyoku_events():
    return [
        _start_game(),
        _start_kyoku(scores=(25000, 25000, 25000, 25000), dora_marker="5m", kyoku=1, oya=0),
        _tsumo(actor=0, pai="1s"),
        _hora(actor=0, target=0, deltas=(4000, -1000, -1500, -1500)),
        _end_kyoku(),
        _start_kyoku(
            scores=(29000, 24000, 23500, 23500),
            dora_marker="3m",
            kyoku=2,
            honba=1,
            oya=1,
        ),
        _tsumo(actor=1, pai="2s"),
        _hora(actor=1, target=1, deltas=(-1000, 4300, -1500, -1800)),
        _end_kyoku(),
        _end_game(),
    ]


# ---------------------------------------------------------------------------
# Test: full reach → hora flow
# ---------------------------------------------------------------------------


class TestReachHoraFlow:
    def test_returns_game_result(self):
        result = process_game(make_riichi_hora_events())
        assert isinstance(result, GameResult)

    def test_kyoku_result_count(self):
        result = process_game(make_riichi_hora_events())
        assert len(result.kyoku_results) == 1

    def test_riichi_accepted_deducts_before_hora_deltas(self):
        """scores_before=25000 each; reach_accepted -> p0: 24000; hora deltas +9000/-3000 x3"""
        result = process_game(make_riichi_hora_events())
        kr = result.kyoku_results[0]
        assert kr.scores_after[0] == 25000 - 1000 + 9000  # 33000
        assert kr.scores_after[1] == 25000 - 3000  # 22000
        assert kr.scores_after[2] == 25000 - 3000  # 22000
        assert kr.scores_after[3] == 25000 - 3000  # 22000

    def test_hora_list_contains_one_hora(self):
        result = process_game(make_riichi_hora_events())
        kr = result.kyoku_results[0]
        assert len(kr.hora_list) == 1

    def test_hora_info_fields(self):
        result = process_game(make_riichi_hora_events())
        h = result.kyoku_results[0].hora_list[0]
        assert isinstance(h, HoraInfo)
        assert h.actor == 0
        assert h.target == 0
        assert h.is_ron is False
        assert h.hora_tile == "1s"
        assert h.ura_dora == ["1m"]
        assert h.deltas == (9000, -3000, -3000, -3000)

    def test_is_ryukyoku_false(self):
        result = process_game(make_riichi_hora_events())
        assert result.kyoku_results[0].is_ryukyoku is False

    def test_scores_before(self):
        result = process_game(make_riichi_hora_events())
        kr = result.kyoku_results[0]
        assert kr.scores_before == (25000, 25000, 25000, 25000)


# ---------------------------------------------------------------------------
# Test: ryukyoku
# ---------------------------------------------------------------------------


class TestRyukyoku:
    def test_is_ryukyoku_true(self):
        result = process_game(make_ryukyoku_events())
        kr = result.kyoku_results[0]
        assert kr.is_ryukyoku is True

    def test_hora_list_empty(self):
        result = process_game(make_ryukyoku_events())
        kr = result.kyoku_results[0]
        assert kr.hora_list == []

    def test_ryukyoku_deltas_applied_to_scores(self):
        result = process_game(make_ryukyoku_events())
        kr = result.kyoku_results[0]
        assert kr.scores_after == (26500, 24500, 24500, 24500)

    def test_game_result_names(self):
        result = process_game(make_ryukyoku_events())
        assert result.names == ("p0", "p1", "p2", "p3")

    def test_game_result_aka_flag(self):
        result = process_game(make_ryukyoku_events())
        assert result.aka_flag is False


# ---------------------------------------------------------------------------
# Test: final_rank ordering
# ---------------------------------------------------------------------------


class TestFinalRank:
    def test_final_rank_is_score_descending(self):
        """p1=28300 (1st), p0=28000 (2nd), p2=22000 (3rd), p3=21700 (4th)"""
        result = process_game(make_multi_kyoku_events())
        assert result.final_rank[1] == 1
        assert result.final_rank[0] == 2
        assert result.final_rank[2] == 3
        assert result.final_rank[3] == 4

    def test_final_scores_correct(self):
        result = process_game(make_multi_kyoku_events())
        assert result.final_scores == (28000, 28300, 22000, 21700)

    def test_rank_tuple_length_4(self):
        result = process_game(make_multi_kyoku_events())
        assert len(result.final_rank) == 4

    def test_rank_values_are_1_to_4(self):
        result = process_game(make_multi_kyoku_events())
        assert sorted(result.final_rank) == [1, 2, 3, 4]

    def test_tied_scores_lower_actor_index_ranks_higher(self):
        """When two players have the same score, lower actor index gets better rank."""
        # kyoku 1: all stay at 25000 (ryukyoku with zero deltas)
        events = [
            _start_game(),
            _start_kyoku(scores=(25000, 25000, 25000, 25000), dora_marker="1m"),
            _ryukyoku(deltas=(0, 0, 0, 0)),
            _end_kyoku(),
            # kyoku 2: p2 wins, p0/p1/p3 tied
            _start_kyoku(
                scores=(25000, 25000, 25000, 25000),
                dora_marker="2m",
                kyoku=2,
                honba=1,
                oya=1,
            ),
            _tsumo(actor=2, pai="1s"),
            # p2 wins 6000; p0, p1, p3 each lose 2000 -> p2=31000, p0=p1=p3=23000
            _hora(actor=2, target=2, deltas=(-2000, -2000, 6000, -2000)),
            _end_kyoku(),
            _end_game(),
        ]
        result = process_game(events)
        # p2 is 1st (31000)
        assert result.final_rank[2] == 1
        # p0, p1, p3 all have 23000; sorted by player_id: p0 -> 2nd, p1 -> 3rd, p3 -> 4th
        assert result.final_rank[0] == 2
        assert result.final_rank[1] == 3
        assert result.final_rank[3] == 4


# ---------------------------------------------------------------------------
# Test: GameResult structure
# ---------------------------------------------------------------------------


class TestGameResultStructure:
    def test_kyoku_result_type(self):
        result = process_game(make_tsumo_agari_events())
        assert all(isinstance(kr, KyokuResult) for kr in result.kyoku_results)

    def test_hora_info_type(self):
        result = process_game(make_tsumo_agari_events())
        for kr in result.kyoku_results:
            for h in kr.hora_list:
                assert isinstance(h, HoraInfo)

    def test_game_names_preserved(self):
        result = process_game(make_tsumo_agari_events())
        assert result.names == ("p0", "p1", "p2", "p3")

    def test_kyoku_result_dora_markers(self):
        result = process_game(make_tsumo_agari_events())
        kr = result.kyoku_results[0]
        assert kr.dora_markers == ["5m"]

    def test_kyoku_result_bakaze(self):
        result = process_game(make_tsumo_agari_events())
        assert result.kyoku_results[0].bakaze == "E"

    def test_kyoku_result_oya(self):
        result = process_game(make_tsumo_agari_events())
        assert result.kyoku_results[0].oya == 0

    def test_no_start_game_raises(self):
        events = [
            _start_kyoku(),
            _end_kyoku(),
            _end_game(),
        ]
        with pytest.raises(ValueError):
            process_game(events)

    def test_multi_kyoku_result_count(self):
        result = process_game(make_multi_kyoku_events())
        assert len(result.kyoku_results) == 2

    def test_multi_kyoku_scores_chain(self):
        result = process_game(make_multi_kyoku_events())
        kr1 = result.kyoku_results[0]
        kr2 = result.kyoku_results[1]
        assert kr1.scores_after == (29000, 24000, 23500, 23500)
        assert kr2.scores_after == (28000, 28300, 22000, 21700)

    def test_tsumo_agari_hora_tile(self):
        result = process_game(make_tsumo_agari_events())
        h = result.kyoku_results[0].hora_list[0]
        assert h.hora_tile == "1s"
        assert h.ura_dora == ["2m"]


# ---------------------------------------------------------------------------
# ura_dora_markers dedup / kyoku_first tie-break
# ---------------------------------------------------------------------------


def _double_ron_events(ura0, ura2, riichi=(0, 2)):
    """riichi: 立直が成立している actor（それ以外は立直なし）。"""
    reach = [e for a in riichi for e in (_riichi(actor=a), _reach_accepted(actor=a))]
    return [
        _start_game(),
        _start_kyoku(scores=(25000, 25000, 25000, 25000), dora_marker="5m", oya=3, kyoku=4),
        *reach,
        _hora(actor=0, target=3, deltas=(8000, 0, 0, -8000), ura_markers=ura0),
        _hora(actor=2, target=3, deltas=(0, 0, 8000, -8000), ura_markers=ura2),
        _end_kyoku(),
        _end_game(),
    ]


class TestUraDoraMarkers:
    def test_double_ron_both_riichi_not_duplicated(self):
        r = process_game(_double_ron_events(["2p"], ["2p"]))
        assert r.kyoku_results[0].ura_dora_markers == ["2p"]

    def test_double_ron_one_riichi(self):
        r = process_game(_double_ron_events([], ["3p"], riichi=(2,)))
        assert r.kyoku_results[0].ura_dora_markers == ["3p"]

    def test_double_ron_disagreeing_takes_longest(self):
        r = process_game(_double_ron_events(["2p"], ["2p", "4s"]))
        assert r.kyoku_results[0].ura_dora_markers == ["2p", "4s"]

    def test_single_win_and_ryukyoku_unchanged(self):
        r = process_game(make_tsumo_agari_events())
        assert r.kyoku_results[0].ura_dora_markers == ["2m"]
        r = process_game(make_ryukyoku_events())
        assert r.kyoku_results[0].ura_dora_markers == []


class TestTieBreakKyokuFirst:
    @staticmethod
    def _all_tied(kyoku_first):
        return process_game(
            [
                _start_game(kyoku_first=kyoku_first),
                _start_kyoku(oya=kyoku_first),  # 起家 = 初局の親
                _ryukyoku(deltas=(0, 0, 0, 0)),
                _end_kyoku(),
                _end_game(),
            ]
        )

    def test_kyoku_first_0(self):
        assert self._all_tied(0).final_rank == (1, 2, 3, 4)

    def test_kyoku_first_2(self):
        assert self._all_tied(2).final_rank == (3, 4, 1, 2)


# --- mjai-py の tests/replay から移動（process_game と build_hora_contexts の突き合わせ） ---

_H13 = '["1m","2m","3m","4m","5m","6m","7m","8m","9m","1p","2p","3p","4p"]'
_START_KYOKU_X = (
    '{{"type":"start_kyoku","bakaze":"E","kyoku":{k},"honba":0,"kyotaku":0,"oya":0,'
    '"scores":[25000,25000,25000,25000],"doraMarker":"1m","tehais":[' + ",".join([_H13] * 4) + "]}}"
)


def test_process_game_and_contexts_match_replay():
    from dagster_pipeline.yaku import build_hora_contexts
    from mjai import parse_mjson_lines

    lines = [
        '{"type":"start_game","names":["p0","p1","p2","p3"],"kyokuFirst":0,"akaFlag":true}',
        _START_KYOKU_X.format(k=1),
        '{"type":"tsumo","actor":0,"pai":"1s"}',
        '{"type":"hora","actor":0,"target":0,"deltas":[8000,-2000,-3000,-3000],"uraMarkers":[]}',
        '{"type":"end_kyoku"}',
        _START_KYOKU_X.format(k=2),
        '{"type":"ryukyoku","deltas":[0,0,0,0]}',
        '{"type":"end_kyoku"}',
        '{"type":"end_game"}',
    ]
    events = parse_mjson_lines("\n".join(lines))
    result = process_game(events)
    contexts = build_hora_contexts(events)
    assert len(result.kyoku_results) == 2
    assert [len(c) for c in contexts] == [1, 0]
    hora0 = result.kyoku_results[0].hora_list[0]
    assert contexts[0][0].hora_tile == hora0.hora_tile
    assert hora0.actor == 0
    assert hora0.deltas == (8000, -2000, -3000, -3000)
