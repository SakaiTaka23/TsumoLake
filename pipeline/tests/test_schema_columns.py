"""スキーマ改善（verified の三値、oya_junme/actor_junme、dora/aka/ura_count、キー列）のテスト。"""

from pathlib import Path

import pytest
from dagster_pipeline.processor import process_game
from dagster_pipeline.silver_schema import (
    ActionSchema,
    HoraSchema,
    KyokuSchema,
)
from dagster_pipeline.to_records import (
    count_dora_aka_ura,
    game_to_action_records,
    game_to_hora_records,
    game_to_kyoku_records,
)
from dagster_pipeline.yaku import evaluate_hora, to_hora_context
from mjai import parse_mjson_lines
from mjai.replay import GameReplay
from mjai.types.events import (
    Dahai as _Dahai,
)
from mjai.types.events import (
    EndGame as _EndGame,
)
from mjai.types.events import (
    EndKyoku as _EndKyoku,
)
from mjai.types.events import (
    Hora as _Hora,
)
from mjai.types.events import (
    Pon as _Pon,
)
from mjai.types.events import (
    Reach as _Reach,
)
from mjai.types.events import (
    ReachAccepted as _ReachAccepted,
)
from mjai.types.events import (
    Ryukyoku as _Ryukyoku,
)
from mjai.types.events import (
    StartGame,
    StartKyoku,
)
from mjai.types.events import (
    Tsumo as _Tsumo,
)

FIXTURES = Path(__file__).parents[2] / "mjai-py" / "tests" / "fixtures"
FIXTURE_FILES = sorted(FIXTURES.glob("*.mjson"))

_H = ("1m", "2m", "3m", "4m", "5m", "6m", "7m", "8m", "9m", "1p", "2p", "3p", "4p")


def _sk(oya=0, dora="1m", tehais=None):
    t = tehais or (_H, _H, _H, _H)
    return StartKyoku(
        type="start_kyoku",
        bakaze="E",
        kyoku=oya + 1,
        honba=0,
        kyotaku=0,
        oya=oya,
        scores=(25000, 25000, 25000, 25000),
        doraMarker=dora,
        tehais=t,
    )


def _sg():
    return StartGame(
        type="start_game", names=("a", "b", "c", "d"), kyokuFirst=0, akaFlag=True
    )


def Tsumo(**kw):
    return _Tsumo(type="tsumo", **kw)


def Dahai(**kw):
    return _Dahai(type="dahai", **kw)


def Pon(**kw):
    return _Pon(type="pon", **kw)


def Reach(**kw):
    return _Reach(type="reach", **kw)


def ReachAccepted(**kw):
    return _ReachAccepted(type="reach_accepted", **kw)


def Hora(**kw):
    return _Hora(type="hora", **kw)


def Ryukyoku(**kw):
    return _Ryukyoku(type="ryukyoku", **kw)


def EndKyoku():
    return _EndKyoku(type="end_kyoku")


def EndGame():
    return _EndGame(type="end_game")


def _events_with_double_dora():
    """親0 が 9p を切り、pon・打牌が混ざる。actor_junme を観測する。"""
    return [
        _sg(),
        _sk(),
        Tsumo(actor=0, pai="9p"),
        Dahai(actor=0, pai="9p", tsumogiri=True),
        Tsumo(actor=1, pai="9p"),
        Dahai(actor=1, pai="9p", tsumogiri=True),
        Tsumo(actor=2, pai="9p"),
        Dahai(actor=2, pai="9p", tsumogiri=True),
        Tsumo(actor=3, pai="9p"),
        Dahai(actor=3, pai="9p", tsumogiri=True),
        Tsumo(actor=0, pai="9p"),
        Dahai(actor=0, pai="9p", tsumogiri=True),
        EndKyoku(),
        EndGame(),
    ]


class TestActorJunme:
    def test_actor_junme_counts_own_discards_plus_one(self):
        recs = game_to_action_records(_events_with_double_dora(), game_id="g")
        got = [(r["action_type"], r["actor"], r["actor_junme"]) for r in recs]
        assert got == [
            ("tsumo", 0, 1),
            ("dahai", 0, 1),
            ("tsumo", 1, 1),
            ("dahai", 1, 1),
            ("tsumo", 2, 1),
            ("dahai", 2, 1),
            ("tsumo", 3, 1),
            ("dahai", 3, 1),
            ("tsumo", 0, 2),
            ("dahai", 0, 2),
        ]

    def test_oya_junme_unchanged_semantics(self):
        recs = game_to_action_records(_events_with_double_dora(), game_id="g")
        # 親の打牌回数。処理前の値なので親の最初の dahai は 0、2 周目の tsumo は 1
        assert [r["oya_junme"] for r in recs] == [0, 0, 1, 1, 1, 1, 1, 1, 1, 1]
        assert all("junme" not in r for r in recs)

    def test_actor_junme_null_without_actor(self):
        events = _events_with_double_dora()
        events.insert(-2, Ryukyoku(deltas=(0, 0, 0, 0)))
        recs = game_to_action_records(events, game_id="g")
        ryu = [r for r in recs if r["action_type"] == "ryukyoku"]
        assert len(ryu) == 1
        assert ryu[0]["actor"] is None and ryu[0]["actor_junme"] is None

    def test_actor_junme_with_pon_discard_counts_called_tile(self):
        # actor 0 が 9p を切り、1 が 9p をポン。1 の打牌は自分の 1 回目、ポン自体も 1
        h = ("1m", "2m", "3m", "4m", "5m", "6m", "7m", "8m", "9m", "9p", "9p", "3p", "4p")
        events = [
            _sg(),
            _sk(tehais=(_H, h, _H, _H)),
            Tsumo(actor=0, pai="9p"),
            Dahai(actor=0, pai="9p", tsumogiri=True),
            Pon(actor=1, target=0, pai="9p", consumed=("9p", "9p")),
            Dahai(actor=1, pai="1m", tsumogiri=False),
            EndKyoku(),
            EndGame(),
        ]
        recs = game_to_action_records(events, game_id="g")
        pon = next(r for r in recs if r["action_type"] == "pon")
        d1 = next(r for r in recs if r["action_type"] == "dahai" and r["actor"] == 1)
        assert pon["actor_junme"] == 1 and d1["actor_junme"] == 1


class TestKeyColumns:
    @pytest.mark.parametrize("path", FIXTURE_FILES, ids=lambda p: p.name)
    def test_kyoku_hora_actions_keys_consistent(self, path):
        events = parse_mjson_lines(path.read_text())
        result = process_game(events)
        kyoku = game_to_kyoku_records(result)
        hora = game_to_hora_records(result, events)
        actions = game_to_action_records(events, game_id="g")
        seqs = [k["kyoku_seq"] for k in kyoku]
        assert seqs == list(range(len(kyoku)))
        assert {h["kyoku_seq"] for h in hora} <= set(seqs)
        assert {a["kyoku_seq"] for a in actions} <= set(seqs)
        # hora_seq は局内で 0 始まりの連番
        by_kyoku: dict[int, list[int]] = {}
        for h in hora:
            by_kyoku.setdefault(h["kyoku_seq"], []).append(h["hora_seq"])
        for k, hs in by_kyoku.items():
            assert hs == list(range(len(hs)))
        # kyoku.is_hora と hora の件数
        for k in kyoku:
            n = len(by_kyoku.get(k["kyoku_seq"], []))
            assert (n > 0) == k["is_hora"]
            assert n == len(k["hora_winners"])

    def test_hora_without_events_has_keys_and_null_counts(self):
        path = FIXTURE_FILES[0]
        events = parse_mjson_lines(path.read_text())
        result = process_game(events)
        for r in game_to_hora_records(result, None):
            assert r["kyoku_seq"] >= 0 and r["hora_seq"] >= 0
            assert r["outcome_hora_verified"] is None
            assert r["dora_count"] is None


class TestVerifiedTriState:
    @pytest.mark.parametrize("path", FIXTURE_FILES, ids=lambda p: p.name)
    def test_hora_verified_is_null_only_for_double_ron(self, path):
        events = parse_mjson_lines(path.read_text())
        result = process_game(events)
        hora = game_to_hora_records(result, events)
        double = {
            (k.kyoku_seq) for k in result.kyoku_results if len(k.hora_list) > 1
        }
        for h in hora:
            if h["kyoku_seq"] in double:
                assert h["outcome_hora_verified"] is None
            elif h["outcome_hora_han"] is None:
                # 役計算失敗（no_win_shape等）は未検証 = null
                assert h["outcome_hora_verified"] is None
            else:
                assert h["outcome_hora_verified"] in (True, False)

    @pytest.mark.parametrize("path", FIXTURE_FILES, ids=lambda p: p.name)
    def test_actions_verified_null_except_single_hora_rows(self, path):
        events = parse_mjson_lines(path.read_text())
        recs = game_to_action_records(events, game_id="g")
        for r in recs:
            if r["action_type"] != "hora" or r["is_double_ron"]:
                assert r["outcome_hora_verified"] is None
            elif r["outcome_hora_han"] is None:
                assert r["outcome_hora_verified"] is None
            else:
                assert r["outcome_hora_verified"] in (True, False)


class TestDoraAkaUra:
    def test_counts_match_yaku_list_on_fixtures(self):
        checked = 0
        for path in FIXTURE_FILES:
            events = parse_mjson_lines(path.read_text())
            for kyoku in GameReplay(events):
                kyoku.play()
                for hora in kyoku.horas:
                    ctx = to_hora_context(hora)
                    d, a, u = count_dora_aka_ura(ctx)
                    assert d >= 0 and a >= 0 and u >= 0
                    if not ctx.is_riichi and not ctx.is_double_riichi:
                        assert u == 0
                    res = evaluate_hora(ctx)
                    if res.error is not None:
                        continue
                    if res.is_yakuman:
                        continue
                    checked += 1
                    assert ("ドラ" in res.yaku) == (d > 0), (path.name, res.yaku, d)
                    assert ("赤ドラ" in res.yaku) == (a > 0), (path.name, res.yaku, a)
                    assert ("裏ドラ" in res.yaku) == (u > 0), (path.name, res.yaku, u)
        assert checked > 0

    def test_hand_record_counts(self):
        # 親 0: 手牌に 2m(ドラ表示 1m) と赤 5m を含む。和了牌は 2m。裏ドラ表示 4m(→5m: 赤を含め 1 枚)
        hand = ("2m", "3m", "4m", "5mr", "6m", "7m", "2p", "2p", "3p", "4p", "5p", "E", "E")
        events = [
            _sg(),
            _sk(tehais=(hand, _H, _H, _H), dora="1m"),
            Tsumo(actor=0, pai="9p"),
            Dahai(actor=0, pai="9p", tsumogiri=True),
            Reach(actor=0),
            Tsumo(actor=1, pai="2p"),
            Dahai(actor=1, pai="2p", tsumogiri=True),
            ReachAccepted(actor=0),
            Hora(actor=0, target=1, deltas=(8000, -8000, 0, 0), uraMarkers=["4m"]),
            EndKyoku(),
            EndGame(),
        ]
        result = process_game(events)
        rec = game_to_hora_records(result, events)[0]
        # tehai: 2m,3m,4m,5mr,6m,7m -> ドラ(2m)=1、赤=1、裏(5m)=1(5mr)
        assert (rec["dora_count"], rec["aka_count"], rec["ura_count"]) == (1, 1, 1)


def test_schemas_accept_new_columns_on_fixtures():
    import polars as pl

    path = FIXTURE_FILES[0]
    events = parse_mjson_lines(path.read_text())
    result = process_game(events)
    base = {"game_id": "g", "source": "tenhou", "game_date": "20240101", "year": 2024, "month": 1}
    kyoku = [{**base, **r} for r in game_to_kyoku_records(result)]
    KyokuSchema.validate(pl.DataFrame(kyoku, infer_schema_length=None), lazy=True)
    hora = [{**base, **r} for r in game_to_hora_records(result, events)]
    if hora:
        HoraSchema.validate(pl.DataFrame(hora, infer_schema_length=None), lazy=True)
    acts = [{**base, **r} for r in game_to_action_records(events, game_id="g")]
    ActionSchema.validate(pl.DataFrame(acts, infer_schema_length=None), lazy=True)
