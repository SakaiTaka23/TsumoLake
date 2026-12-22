"""Boundary and error-path tests for process_game."""

from pathlib import Path

import pytest
from dagster_pipeline.processor import GameResult, KyokuResult, process_game
from mjai import parse_mjson_lines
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

FIXTURES = Path(__file__).parents[2] / "mjai-py" / "tests" / "fixtures"

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

_H13 = ("1m", "2m", "3m", "4m", "5m", "6m", "7m", "8m", "9m", "1p", "2p", "3p", "4p")
_T4 = (_H13, _H13, _H13, _H13)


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


def _dahai(actor: int, pai: str) -> Dahai:
    return Dahai(type="dahai", actor=actor, pai=pai, tsumogiri=False)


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


# ---------------------------------------------------------------------------
# 1. 空イベント配列
# ---------------------------------------------------------------------------


class TestEmptyEvents:
    def test_empty_list_raises_no_start_game(self):
        """process_game([]) must raise ValueError (no start_game found)."""
        with pytest.raises(ValueError, match="start_game"):
            process_game([])

    def test_only_start_game_returns_empty_kyoku_results(self):
        """start_game with no kyoku gives empty kyoku_results and zero scores."""
        result = process_game([_sg(), _eg()])
        assert isinstance(result, GameResult)
        assert result.kyoku_results == []
        assert result.final_scores == (0, 0, 0, 0)

    def test_only_start_game_no_end_game(self):
        """Even without end_game the result is constructable."""
        result = process_game([_sg()])
        assert result.kyoku_results == []
        assert result.final_scores == (0, 0, 0, 0)


# ---------------------------------------------------------------------------
# 2. start_kyoku なしに hora / mid-kyoku events が来てもクラッシュしない
# ---------------------------------------------------------------------------


class TestHoraWithoutStartKyoku:
    def test_hora_without_start_kyoku_no_crash(self):
        events = [
            _sg(),
            _hora(actor=0, target=0, deltas=(8000, -2000, -3000, -3000)),
            _eg(),
        ]
        result = process_game(events)
        assert isinstance(result, GameResult)

    def test_hora_without_start_kyoku_gives_empty_kyoku_results(self):
        events = [
            _sg(),
            _hora(actor=0, target=0, deltas=(8000, -2000, -3000, -3000)),
            _eg(),
        ]
        result = process_game(events)
        assert result.kyoku_results == []

    def test_hora_without_start_kyoku_final_scores_zero(self):
        events = [
            _sg(),
            _hora(actor=0, target=0, deltas=(8000, -2000, -3000, -3000)),
            _eg(),
        ]
        result = process_game(events)
        assert result.final_scores == (0, 0, 0, 0)

    def test_tsumo_dahai_without_start_kyoku_raises(self):
        events = [
            _sg(),
            _tsumo(actor=0, pai="1m"),
            _dahai(actor=0, pai="9p"),
            _ek(),
            _eg(),
        ]
        with pytest.raises(ValueError, match="end_kyoku received before start_kyoku"):
            process_game(events)

    def test_end_kyoku_without_start_kyoku_raises(self):
        events = [_sg(), _ek(), _eg()]
        with pytest.raises(ValueError, match="end_kyoku received before start_kyoku"):
            process_game(events)


# ---------------------------------------------------------------------------
# 3. end_kyoku なしで終わっても final_scores が取れる
# ---------------------------------------------------------------------------


class TestNoEndKyoku:
    def test_no_end_kyoku_returns_game_result(self):
        events = [
            _sg(),
            _sk(),
            _tsumo(actor=0, pai="1s"),
            _hora(actor=0, target=0, deltas=(8000, -2000, -3000, -3000)),
            # no _ek(), no _eg()
        ]
        result = process_game(events)
        assert isinstance(result, GameResult)

    def test_no_end_kyoku_kyoku_results_empty(self):
        """Without end_kyoku the kyoku result is never committed."""
        events = [
            _sg(),
            _sk(),
            _tsumo(actor=0, pai="1s"),
            _hora(actor=0, target=0, deltas=(8000, -2000, -3000, -3000)),
        ]
        result = process_game(events)
        assert result.kyoku_results == []

    def test_no_end_kyoku_final_scores_zero(self):
        """final_scores defaults to (0,0,0,0) when no end_kyoku fires."""
        events = [
            _sg(),
            _sk(),
            _tsumo(actor=0, pai="1s"),
            _hora(actor=0, target=0, deltas=(8000, -2000, -3000, -3000)),
        ]
        result = process_game(events)
        assert result.final_scores == (0, 0, 0, 0)

    def test_completed_kyoku_then_orphan_kyoku_no_crash(self):
        """One closed kyoku + one open kyoku (no end_kyoku) should not crash."""
        events = [
            _sg(),
            _sk(scores=(25000, 25000, 25000, 25000), kyoku=1),
            _tsumo(actor=0, pai="1s"),
            _hora(actor=0, target=0, deltas=(4000, -1000, -1500, -1500)),
            _ek(),
            # second kyoku never closed
            _sk(scores=(29000, 24000, 23500, 23500), kyoku=2, oya=1),
            _tsumo(actor=1, pai="2s"),
            _eg(),
        ]
        result = process_game(events)
        assert len(result.kyoku_results) == 1


# ---------------------------------------------------------------------------
# 4. 点数保存: sum(scores_after) == sum(scores_before) in zero-kyotaku games
# ---------------------------------------------------------------------------


class TestScoreConservation:
    def _check_conservation(self, kr: KyokuResult) -> None:
        assert sum(kr.scores_after) == sum(kr.scores_before), (
            f"Score conservation failed: before={kr.scores_before} after={kr.scores_after}"
        )

    def test_tsumo_agari_score_conserved(self):
        events = [
            _sg(),
            _sk(scores=(25000, 25000, 25000, 25000)),
            _tsumo(actor=0, pai="1s"),
            _hora(actor=0, target=0, deltas=(8000, -2000, -3000, -3000)),
            _ek(),
            _eg(),
        ]
        result = process_game(events)
        self._check_conservation(result.kyoku_results[0])

    def test_ron_score_conserved(self):
        events = [
            _sg(),
            _sk(scores=(25000, 25000, 25000, 25000)),
            _tsumo(actor=0, pai="1m"),
            _dahai(actor=0, pai="1m"),
            _hora(actor=1, target=0, deltas=(-8000, 8000, 0, 0)),
            _ek(),
            _eg(),
        ]
        result = process_game(events)
        self._check_conservation(result.kyoku_results[0])

    def test_ryukyoku_score_conserved(self):
        events = [
            _sg(),
            _sk(scores=(25000, 25000, 25000, 25000)),
            _ryukyoku(deltas=(1500, -500, -500, -500)),
            _ek(),
            _eg(),
        ]
        result = process_game(events)
        self._check_conservation(result.kyoku_results[0])

    def test_multi_kyoku_each_conserved(self):
        events = [
            _sg(),
            _sk(scores=(25000, 25000, 25000, 25000), kyoku=1, oya=0),
            _tsumo(actor=0, pai="1s"),
            _hora(actor=0, target=0, deltas=(4000, -1000, -1500, -1500)),
            _ek(),
            _sk(scores=(29000, 24000, 23500, 23500), kyoku=2, honba=1, oya=1),
            _tsumo(actor=1, pai="2s"),
            _hora(actor=1, target=1, deltas=(-1000, 4300, -1500, -1800)),
            _ek(),
            _eg(),
        ]
        result = process_game(events)
        for kr in result.kyoku_results:
            self._check_conservation(kr)

    def test_riichi_bet_conservation(self):
        """reach_accepted deducts 1000 via score_state; hora deltas must include
        the kyotaku recovery (+1000 folded into winner's delta) so the total sum
        is still conserved when kyotaku=0 at start_kyoku."""
        events = [
            _sg(),
            _sk(scores=(25000, 25000, 25000, 25000)),  # kyotaku=0
            _riichi(actor=0),
            _dahai(actor=0, pai="4p"),
            _reach_accepted(actor=0),
            _tsumo(actor=0, pai="1s"),
            # hora deltas include the kyotaku recovery: 9000 base + 1000 kyotaku = 10000
            _hora(actor=0, target=0, deltas=(10000, -3000, -3000, -3000), ura=["1m"]),
            _ek(),
            _eg(),
        ]
        result = process_game(events)
        kr = result.kyoku_results[0]
        # scores_after[0] = 25000 - 1000 (reach_accepted) + 10000 (hora) = 34000
        # others = 25000 - 3000 = 22000 each
        assert kr.scores_after == (34000, 22000, 22000, 22000)
        # When deltas already fold in the kyotaku, total sum is conserved
        assert sum(kr.scores_after) == sum(kr.scores_before)

    def test_riichi_bet_without_recovery_in_deltas(self):
        """If hora deltas do NOT include the kyotaku, scores_after sum < scores_before sum
        (the 1000 is 'in transit' in kyotaku — this is the missing-kyotaku scenario)."""
        events = [
            _sg(),
            _sk(scores=(25000, 25000, 25000, 25000)),  # kyotaku=0
            _riichi(actor=0),
            _dahai(actor=0, pai="4p"),
            _reach_accepted(actor=0),
            _tsumo(actor=0, pai="1s"),
            # hora deltas do NOT include the kyotaku (base value only)
            _hora(actor=0, target=0, deltas=(9000, -3000, -3000, -3000), ura=["1m"]),
            _ek(),
            _eg(),
        ]
        result = process_game(events)
        kr = result.kyoku_results[0]
        # scores_after[0] = 25000 - 1000 + 9000 = 33000
        assert kr.scores_after == (33000, 22000, 22000, 22000)
        # 1000 kyotaku is missing from the total
        assert sum(kr.scores_after) == sum(kr.scores_before) - 1000


# ---------------------------------------------------------------------------
# 5. final_rank 正確性 — 同点は actor index 小が上位
# ---------------------------------------------------------------------------


class TestFinalRank:
    def test_rank_from_scores_30000_25000_20000_25000(self):
        """p0=30000 (1st), p1=25000 (2nd), p3=25000 (3rd), p2=20000 (4th)
        Tie between p1 and p3: p1 (index 1) beats p3 (index 3)."""
        events = [
            _sg(),
            _sk(scores=(25000, 25000, 25000, 25000)),
            _tsumo(actor=0, pai="1s"),
            _hora(actor=0, target=2, deltas=(5000, 0, -5000, 0)),
            _ek(),
            _eg(),
        ]
        result = process_game(events)
        assert result.final_scores == (30000, 25000, 20000, 25000)
        assert result.final_rank == (1, 2, 4, 3)

    def test_rank_sorted_strictly(self):
        """All different scores: rank order must be strictly correct."""
        events = [
            _sg(),
            _sk(scores=(25000, 25000, 25000, 25000)),
            _tsumo(actor=0, pai="1s"),
            _hora(actor=0, target=0, deltas=(12000, -4000, -4000, -4000)),
            _ek(),
            _eg(),
        ]
        result = process_game(events)
        # p0=37000 (1st), others: p1=21000, p2=21000, p3=21000
        # All tied non-winners: p1 < p2 < p3 by index
        assert result.final_rank[0] == 1
        assert result.final_rank[1] == 2
        assert result.final_rank[2] == 3
        assert result.final_rank[3] == 4

    def test_rank_values_cover_1_to_4(self):
        events = [
            _sg(),
            _sk(scores=(25000, 25000, 25000, 25000)),
            _tsumo(actor=0, pai="1s"),
            _hora(actor=0, target=0, deltas=(8000, -2000, -3000, -3000)),
            _ek(),
            _eg(),
        ]
        result = process_game(events)
        assert sorted(result.final_rank) == [1, 2, 3, 4]

    def test_rank_is_length_4(self):
        events = [
            _sg(),
            _sk(),
            _tsumo(actor=0, pai="1s"),
            _hora(actor=0, target=0, deltas=(8000, -2000, -3000, -3000)),
            _ek(),
            _eg(),
        ]
        result = process_game(events)
        assert len(result.final_rank) == 4

    def test_all_equal_scores_rank_by_index(self):
        """If all players end equal, rank order must follow actor index 0<1<2<3."""
        events = [
            _sg(),
            _sk(scores=(25000, 25000, 25000, 25000)),
            _ryukyoku(deltas=(0, 0, 0, 0)),
            _ek(),
            _eg(),
        ]
        result = process_game(events)
        assert result.final_scores == (25000, 25000, 25000, 25000)
        assert result.final_rank == (1, 2, 3, 4)

    def test_second_place_tie_lower_index_wins(self):
        """p0=30000 (1st); p1=p2=p3=23333 tie for 2nd — p1 beats p2 beats p3."""
        events = [
            _sg(),
            # use asymmetric deltas to get exact split
            _sk(scores=(25000, 25000, 25000, 25000)),
            _tsumo(actor=0, pai="1s"),
            _hora(actor=0, target=0, deltas=(15000, -5000, -5000, -5000)),
            _ek(),
            _eg(),
        ]
        result = process_game(events)
        assert result.final_scores == (40000, 20000, 20000, 20000)
        assert result.final_rank[0] == 1
        assert result.final_rank[1] == 2
        assert result.final_rank[2] == 3
        assert result.final_rank[3] == 4


# ---------------------------------------------------------------------------
# 6. 流局: is_ryukyoku=True かつ hora_list=[]
# ---------------------------------------------------------------------------


class TestRyukyoku:
    def test_is_ryukyoku_true(self):
        events = [
            _sg(),
            _sk(scores=(25000, 25000, 25000, 25000)),
            _ryukyoku(deltas=(1500, -500, -500, -500)),
            _ek(),
            _eg(),
        ]
        result = process_game(events)
        assert result.kyoku_results[0].is_ryukyoku is True

    def test_hora_list_empty_on_ryukyoku(self):
        events = [
            _sg(),
            _sk(scores=(25000, 25000, 25000, 25000)),
            _ryukyoku(deltas=(1500, -500, -500, -500)),
            _ek(),
            _eg(),
        ]
        result = process_game(events)
        assert result.kyoku_results[0].hora_list == []

    def test_ryukyoku_deltas_applied(self):
        events = [
            _sg(),
            _sk(scores=(25000, 25000, 25000, 25000)),
            _ryukyoku(deltas=(3000, 1000, -2000, -2000)),
            _ek(),
            _eg(),
        ]
        result = process_game(events)
        assert result.kyoku_results[0].scores_after == (28000, 26000, 23000, 23000)

    def test_ryukyoku_after_hora_does_not_apply_deltas(self):
        """If hora already fired, ryukyoku in the same kyoku is ignored."""
        events = [
            _sg(),
            _sk(scores=(25000, 25000, 25000, 25000)),
            _tsumo(actor=0, pai="1s"),
            _hora(actor=0, target=0, deltas=(8000, -2000, -3000, -3000)),
            _ryukyoku(deltas=(9999, -3333, -3333, -3333)),
            _ek(),
            _eg(),
        ]
        result = process_game(events)
        kr = result.kyoku_results[0]
        assert kr.is_ryukyoku is False
        assert len(kr.hora_list) == 1
        assert kr.scores_after == (33000, 23000, 22000, 22000)

    def test_zero_delta_ryukyoku_scores_unchanged(self):
        events = [
            _sg(),
            _sk(scores=(25000, 25000, 25000, 25000)),
            _ryukyoku(deltas=(0, 0, 0, 0)),
            _ek(),
            _eg(),
        ]
        result = process_game(events)
        kr = result.kyoku_results[0]
        assert kr.scores_after == kr.scores_before
        assert kr.is_ryukyoku is True


# ---------------------------------------------------------------------------
# 7. 複数局: kyoku_results の順番
# ---------------------------------------------------------------------------


class TestMultiKyokuOrdering:
    def _make_3kyoku_events(self):
        return [
            _sg(),
            _sk(scores=(25000, 25000, 25000, 25000), kyoku=1, oya=0),
            _tsumo(actor=0, pai="1s"),
            _hora(actor=0, target=0, deltas=(4000, -1000, -1500, -1500)),
            _ek(),
            _sk(scores=(29000, 24000, 23500, 23500), kyoku=2, honba=1, oya=1),
            _tsumo(actor=1, pai="2s"),
            _hora(actor=1, target=1, deltas=(-1000, 4300, -1500, -1800)),
            _ek(),
            _sk(scores=(28000, 28300, 22000, 21700), kyoku=3, bakaze="E", honba=0, oya=2),
            _ryukyoku(deltas=(0, -1500, 1500, 0)),
            _ek(),
            _eg(),
        ]

    def test_kyoku_results_count(self):
        result = process_game(self._make_3kyoku_events())
        assert len(result.kyoku_results) == 3

    def test_kyoku_order_ascending(self):
        result = process_game(self._make_3kyoku_events())
        kyokus = [kr.kyoku for kr in result.kyoku_results]
        assert kyokus == sorted(kyokus)

    def test_first_kyoku_fields(self):
        result = process_game(self._make_3kyoku_events())
        kr = result.kyoku_results[0]
        assert kr.kyoku == 1
        assert kr.honba == 0
        assert kr.oya == 0
        assert kr.is_ryukyoku is False

    def test_second_kyoku_fields(self):
        result = process_game(self._make_3kyoku_events())
        kr = result.kyoku_results[1]
        assert kr.kyoku == 2
        assert kr.honba == 1
        assert kr.oya == 1
        assert len(kr.hora_list) == 1

    def test_third_kyoku_is_ryukyoku(self):
        result = process_game(self._make_3kyoku_events())
        kr = result.kyoku_results[2]
        assert kr.is_ryukyoku is True
        assert kr.hora_list == []

    def test_scores_chain_between_kyoku(self):
        result = process_game(self._make_3kyoku_events())
        # Each kyoku's scores_before matches the previous kyoku's scores_after
        results = result.kyoku_results
        assert results[1].scores_before == results[0].scores_after
        assert results[2].scores_before == results[1].scores_after

    def test_final_scores_equal_last_kyoku_scores_after(self):
        result = process_game(self._make_3kyoku_events())
        last_after = result.kyoku_results[-1].scores_after
        assert result.final_scores == last_after


# ---------------------------------------------------------------------------
# Fixture-based tests
# ---------------------------------------------------------------------------


class TestFixtures:
    def test_full_sequence_parses_and_processes(self):
        text = (FIXTURES / "game_full_sequence.mjson").read_text()
        events = parse_mjson_lines(text)
        result = process_game(events)
        assert isinstance(result, GameResult)

    def test_full_sequence_one_kyoku(self):
        text = (FIXTURES / "game_full_sequence.mjson").read_text()
        result = process_game(parse_mjson_lines(text))
        assert len(result.kyoku_results) == 1

    def test_full_sequence_scores(self):
        text = (FIXTURES / "game_full_sequence.mjson").read_text()
        result = process_game(parse_mjson_lines(text))
        assert result.final_scores == (37000, 21000, 20000, 21000)

    def test_full_sequence_rank(self):
        text = (FIXTURES / "game_full_sequence.mjson").read_text()
        result = process_game(parse_mjson_lines(text))
        # p0=37000 (1st), p1=21000 (2nd, index 1 < 3), p3=21000 (3rd), p2=20000 (4th)
        assert result.final_rank == (1, 2, 4, 3)

    def test_full_sequence_dora_markers(self):
        text = (FIXTURES / "game_full_sequence.mjson").read_text()
        result = process_game(parse_mjson_lines(text))
        # dora event added 7s marker after ankan
        assert result.kyoku_results[0].dora_markers == ["3s", "7s"]

    def test_short_game_no_hora(self):
        """game_short has no hora events — kyoku_result should show empty hora_list."""
        text = (FIXTURES / "game_short.mjson").read_text()
        result = process_game(parse_mjson_lines(text))
        kr = result.kyoku_results[0]
        assert kr.hora_list == []
        assert kr.is_ryukyoku is True

    def test_blanks_file_no_start_kyoku(self):
        """game_with_blanks has no start_kyoku and no end_kyoku — kyoku_results is empty."""
        text = (FIXTURES / "game_with_blanks.mjson").read_text()
        result = process_game(parse_mjson_lines(text))
        assert result.kyoku_results == []
        assert result.final_scores == (0, 0, 0, 0)
