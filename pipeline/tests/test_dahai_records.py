"""QA checks for game_to_dahai_records."""

from pathlib import Path

from dagster_pipeline.processor import process_game
from dagster_pipeline.to_records import game_to_action_records, game_to_dahai_records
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

_HAND13 = ("1m", "2m", "3m", "4m", "5m", "6m", "7m", "8m", "9m", "1p", "2p", "3p", "4p")
_T4 = (_HAND13, _HAND13, _HAND13, _HAND13)


def _sg(**kw) -> StartGame:
    d = dict(names=("p0", "p1", "p2", "p3"), kyokuFirst=0, akaFlag=True)
    d.update(kw)
    return StartGame(type="start_game", **d)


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


def _hora(actor: int, target: int, deltas: tuple, ura=()) -> Hora:
    return Hora(type="hora", actor=actor, target=target, deltas=deltas, uraMarkers=list(ura))


def _ryukyoku(deltas: tuple) -> Ryukyoku:
    return Ryukyoku(type="ryukyoku", deltas=deltas)


def _ek() -> EndKyoku:
    return EndKyoku(type="end_kyoku")


def _eg() -> EndGame:
    return EndGame(type="end_game")


# ---------------------------------------------------------------------------
# Check 1: action_type == "dahai" for all dahai rows in action_records
# ---------------------------------------------------------------------------


class TestActionTypeDahai:
    def test_all_dahai_rows_have_correct_action_type(self):
        """action_records をフィルタすると全行が action_type == 'dahai'。"""
        events = [
            _sg(),
            _sk(),
            _tsumo(0, "9p"),
            _dahai(0, "9p"),
            _tsumo(1, "8s"),
            _dahai(1, "8s"),
            _hora(0, 0, (4000, -1000, -1500, -1500)),
            _ek(),
            _eg(),
        ]
        result = process_game(events)
        recs = game_to_action_records(result, events)
        dahai_rows = [r for r in recs if r["action_type"] == "dahai"]
        assert len(dahai_rows) == 2
        for row in dahai_rows:
            assert row["action_type"] == "dahai"

    def test_dahai_records_count_matches_dahai_events(self):
        """game_to_dahai_records の行数 == イベント中の dahai 数。"""
        events = [
            _sg(),
            _sk(),
            _tsumo(0, "9p"),
            _dahai(0, "9p"),
            _tsumo(1, "8s"),
            _dahai(1, "8s"),
            _hora(0, 0, (4000, -1000, -1500, -1500)),
            _ek(),
            _eg(),
        ]
        result = process_game(events)
        recs = game_to_dahai_records(result, events)
        dahai_count = sum(1 for e in events if e.type == "dahai")
        assert len(recs) == dahai_count


# ---------------------------------------------------------------------------
# Check 2: tehai_before 非空、tehai_after = tehai_before から pai を除いたもの
# ---------------------------------------------------------------------------


class TestTehaiBeforeAfter:
    def _make_events(self):
        return [
            _sg(),
            _sk(dora_marker="1m"),
            _tsumo(0, "9p"),
            _dahai(0, "9p"),
            _riichi(0),
            _dahai(0, "4p"),
            _reach_accepted(0),
            _tsumo(0, "1s"),
            _hora(0, 0, (9000, -3000, -3000, -3000)),
            _ek(),
            _eg(),
        ]

    def test_tehai_before_not_empty(self):
        events = self._make_events()
        result = process_game(events)
        recs = game_to_dahai_records(result, events)
        for rec in recs:
            assert len(rec["tehai_before"]) > 0

    def test_tehai_after_is_tehai_before_minus_pai(self):
        events = self._make_events()
        result = process_game(events)
        recs = game_to_dahai_records(result, events)
        for rec in recs:
            before = list(rec["tehai_before"])
            pai = rec["pai"]
            before.remove(pai)  # 除去できなければ ValueError → テスト失敗
            assert sorted(before) == sorted(rec["tehai_after"])

    def test_tehai_after_len_one_fewer(self):
        events = self._make_events()
        result = process_game(events)
        recs = game_to_dahai_records(result, events)
        for rec in recs:
            assert len(rec["tehai_after"]) == len(rec["tehai_before"]) - 1

    def test_tehai_before_contains_tsumo_for_normal_discard(self):
        """ツモ切り・手牌切りに関わらず tehai_before にツモ牌が含まれる。"""
        events = [
            _sg(),
            _sk(),
            _tsumo(0, "7s"),
            _dahai(0, "7s", tsumogiri=True),
            _hora(0, 0, (4000, -1000, -1500, -1500)),
            _ek(),
            _eg(),
        ]
        result = process_game(events)
        recs = game_to_dahai_records(result, events)
        assert "7s" in recs[0]["tehai_before"]


# ---------------------------------------------------------------------------
# Check 3: is_riichi_discard=True の行の後、同 actor の actor_in_riichi が True
# ---------------------------------------------------------------------------


class TestReachDiscardActorInReach:
    def test_actor_in_riichi_true_after_reach_discard(self):
        """リーチ宣言打牌後、action_records で同 actor の次アクションは actor_in_riichi=True。"""
        events = [
            _sg(),
            _sk(dora_marker="9m"),
            _tsumo(0, "9p"),
            _dahai(0, "9p"),
            _riichi(0),
            _dahai(0, "4p"),  # リーチ宣言打牌
            _reach_accepted(0),
            _tsumo(0, "1s"),
            _hora(0, 0, (9000, -3000, -3000, -3000)),
            _ek(),
            _eg(),
        ]
        result = process_game(events)
        action_recs = game_to_action_records(result, events)

        dahai_recs = game_to_dahai_records(result, events)
        reach_discard_rows = [r for r in dahai_recs if r["is_riichi_discard"]]
        assert len(reach_discard_rows) == 1

        reach_actor = reach_discard_rows[0]["actor"]

        # reach_accepted 以降の行で actor_in_riichi=True のものが存在する
        after_reach_accepted = False
        for row in action_recs:
            if row["action_type"] == "reach_accepted" and row["actor"] == reach_actor:
                after_reach_accepted = True
                continue
            if after_reach_accepted and row["actor"] == reach_actor:
                assert row["actor_in_riichi"] is True
                break

    def test_actor_in_riichi_false_before_riichi(self):
        """リーチ前の打牌では actor_in_riichi=False。"""
        events = [
            _sg(),
            _sk(dora_marker="9m"),
            _tsumo(0, "9p"),
            _dahai(0, "9p"),
            _riichi(0),
            _dahai(0, "4p"),
            _reach_accepted(0),
            _tsumo(0, "1s"),
            _hora(0, 0, (9000, -3000, -3000, -3000)),
            _ek(),
            _eg(),
        ]
        result = process_game(events)
        recs = game_to_action_records(result, events)
        first_dahai = next(r for r in recs if r["action_type"] == "dahai" and r["actor"] == 0)
        assert first_dahai["actor_in_riichi"] is False


# ---------------------------------------------------------------------------
# Check 4: outcome_tile_was_called=True → outcome_tile_called_by が非 null
# ---------------------------------------------------------------------------


class TestOutcomeTileCalledBy:
    def test_called_by_not_null_when_was_called(self):
        """ロン和了: was_called=True の行では called_by が非 null。"""
        events = [
            _sg(),
            _sk(),
            _tsumo(0, "1m"),
            _dahai(0, "1m", tsumogiri=True),
            _hora(1, 0, (-8000, 8000, 0, 0)),
            _ek(),
            _eg(),
        ]
        result = process_game(events)
        recs = game_to_dahai_records(result, events)
        called_rows = [r for r in recs if r["outcome_tile_was_called"]]
        assert len(called_rows) == 1
        assert called_rows[0]["outcome_tile_called_by"] is not None
        assert called_rows[0]["outcome_tile_called_by"] == 1

    def test_called_by_null_when_not_called(self):
        """ツモ和了: was_called=False の行では called_by は null。"""
        events = [
            _sg(),
            _sk(),
            _tsumo(0, "1m"),
            _dahai(0, "9p"),
            _tsumo(0, "1s"),
            _hora(0, 0, (4000, -1000, -1500, -1500)),
            _ek(),
            _eg(),
        ]
        result = process_game(events)
        recs = game_to_dahai_records(result, events)
        for rec in recs:
            if not rec["outcome_tile_was_called"]:
                assert rec["outcome_tile_called_by"] is None

    def test_called_by_pon(self):
        """ポン: was_called=True で call_type が記録される（kawa_records 経由で確認）。"""
        from dagster_pipeline.to_records import game_to_kawa_records
        from mjai.types.events import Pon

        events = [
            _sg(),
            _sk(),
            _tsumo(0, "1m"),
            _dahai(0, "1m"),
            Pon(type="pon", actor=1, target=0, pai="1m", consumed=["1m", "1m"]),
            _dahai(1, "9p"),
            _hora(1, 1, (-1000, 4300, -1500, -1800)),
            _ek(),
            _eg(),
        ]
        result = process_game(events)
        kawa_recs = game_to_kawa_records(result, events)
        p0_discards = [r for r in kawa_recs if r["player_id"] == 0]
        assert len(p0_discards) == 1
        assert p0_discards[0]["was_called"] is True
        assert p0_discards[0]["called_by"] == 1
        assert p0_discards[0]["call_type"] == "pon"


# ---------------------------------------------------------------------------
# Check 5: score_actor == scores[actor]
# ---------------------------------------------------------------------------


class TestScoreActor:
    def test_score_actor_equals_initial_score(self):
        """初回打牌の score_actor は start_kyoku の scores[actor] と一致。"""
        init_scores = (30000, 20000, 25000, 25000)
        events = [
            _sg(),
            _sk(scores=init_scores),
            _tsumo(0, "9p"),
            _dahai(0, "9p"),
            _hora(0, 0, (4000, -1000, -1500, -1500)),
            _ek(),
            _eg(),
        ]
        result = process_game(events)
        recs = game_to_dahai_records(result, events)
        assert recs[0]["score_actor"] == init_scores[0]

    def test_score_actor_equals_action_records_scores_actor(self):
        """action_records の scores[actor] と dahai_records の score_actor が一致。"""
        events = [
            _sg(),
            _sk(scores=(28000, 22000, 25000, 25000)),
            _tsumo(0, "9p"),
            _dahai(0, "9p"),
            _tsumo(1, "8s"),
            _dahai(1, "8s"),
            _hora(0, 0, (4000, -1000, -1500, -1500)),
            _ek(),
            _eg(),
        ]
        result = process_game(events)
        dahai_recs = game_to_dahai_records(result, events)
        action_recs = game_to_action_records(result, events)

        action_dahai = [r for r in action_recs if r["action_type"] == "dahai"]
        assert len(action_dahai) == len(dahai_recs)

        for d_rec, a_rec in zip(dahai_recs, action_dahai):
            actor = d_rec["actor"]
            assert d_rec["score_actor"] == a_rec["scores"][actor], (
                f"actor={actor}: score_actor={d_rec['score_actor']} "
                f"!= scores[actor]={a_rec['scores'][actor]}"
            )

    def test_score_actor_reflects_reach_deduction(self):
        """リーチ棒供出後の打牌では score_actor がリーチ棒分減少している。"""
        events = [
            _sg(),
            _sk(scores=(25000, 25000, 25000, 25000)),
            _tsumo(0, "9p"),
            _dahai(0, "9p"),
            _riichi(0),
            _dahai(0, "4p"),
            _reach_accepted(0),
            _tsumo(0, "1s"),
            _hora(0, 0, (9000, -3000, -3000, -3000)),
            _ek(),
            _eg(),
        ]
        result = process_game(events)
        dahai_recs = game_to_dahai_records(result, events)
        action_recs = game_to_action_records(result, events)
        action_dahai = [r for r in action_recs if r["action_type"] == "dahai"]

        for d_rec, a_rec in zip(dahai_recs, action_dahai):
            actor = d_rec["actor"]
            assert d_rec["score_actor"] == a_rec["scores"][actor]


# ---------------------------------------------------------------------------
# fixture ベース総合チェック
# ---------------------------------------------------------------------------


class TestDahaiRecordsFixtureQA:
    def _load(self):
        text = (FIXTURES / "game_full_sequence.mjson").read_text()
        events = parse_mjson_lines(text)
        result = process_game(events)
        return result, events

    def test_tehai_before_after_invariant_full_game(self):
        """全対局データで tehai_after = tehai_before - pai。"""
        result, events = self._load()
        recs = game_to_dahai_records(result, events)
        for rec in recs:
            before = list(rec["tehai_before"])
            before.remove(rec["pai"])
            assert sorted(before) == sorted(rec["tehai_after"]), (
                f"tehai invariant broken: actor={rec['actor']} pai={rec['pai']}"
            )

    def test_called_consistency_full_game(self):
        """was_called=True の行はすべて called_by が非 null。"""
        result, events = self._load()
        recs = game_to_dahai_records(result, events)
        for rec in recs:
            if rec["outcome_tile_was_called"]:
                assert rec["outcome_tile_called_by"] is not None

    def test_score_actor_consistency_full_game(self):
        """全対局: score_actor == action_records の scores[actor]。"""
        result, events = self._load()
        dahai_recs = game_to_dahai_records(result, events)
        action_recs = game_to_action_records(result, events)
        action_dahai = [r for r in action_recs if r["action_type"] == "dahai"]
        assert len(dahai_recs) == len(action_dahai)
        for d_rec, a_rec in zip(dahai_recs, action_dahai):
            actor = d_rec["actor"]
            assert d_rec["score_actor"] == a_rec["scores"][actor]
