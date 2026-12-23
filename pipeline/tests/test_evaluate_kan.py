"""evaluate_hora のカン関連回避策と hora_points 定義の回帰テスト。

* riichienv 0.4.8 は ``(手牌枚数 + 副露の全牌数) % 3 == 1``（= カンがちょうど2つ）のとき
  和了牌を二重追加して is_win=False になる。evaluate_hora はその場合のみ和了牌を除いて渡す。
* hora_points は和了者が受け取る合計の素点（積み棒 honba*300・供託 kyotaku*1000 を含まない）。
"""

from __future__ import annotations

import asyncio

import pytest

riichienv = pytest.importorskip("riichienv", reason="riichienv not installed")

from dagster_pipeline.yaku import HoraContext, YakuResult, evaluate_hora  # noqa: E402
from dagster_pipeline.yaku.evaluate import _build_melds  # noqa: E402
from dagster_pipeline.yaku.tiles136 import TilePool  # noqa: E402
from mjai.types import Ankan, Chi, Daiminkan, Kakan, KakanFuuro, Pon  # noqa: E402
from riichienv import Meld, MeldType, Wind  # noqa: E402
from riichienv.hand import Conditions, HandEvaluator  # noqa: E402


def _ctx(tehai, hora_tile, fuuros, *, tsumo=True, oya=False, dora=("3s",), **kw):
    base = dict(
        actor=0,
        target=0 if tsumo else 1,
        is_tsumo=tsumo,
        hora_tile=hora_tile,
        tehai=list(tehai),
        fuuros=list(fuuros),
        dora_markers=list(dora),
        ura_markers=[],
        is_riichi=False,
        is_double_riichi=False,
        is_ippatsu=False,
        is_haitei=False,
        is_houtei=False,
        is_rinshan=False,
        is_chankan=False,
        player_wind="E" if oya else "S",
        round_wind="E",
        honba=0,
        kyotaku=0,
        is_oya=oya,
    )
    base.update(kw)
    return HoraContext(**base)


def _ankan(*tiles):
    return Ankan(type="ankan", actor=0, consumed=tiles)


def _kakan(t):
    return KakanFuuro(
        actor=0,
        pai=t,
        consumed=(t,) * 3,
        pon_target=1,
        pon_pai=t,
        pon_consumed=(t, t),
    )


def _chi(pai, consumed):
    return Chi(type="chi", actor=0, target=3, pai=pai, consumed=tuple(consumed))


def _pon(t):
    return Pon(type="pon", actor=0, target=1, pai=t, consumed=(t, t))


def _daiminkan(t):
    return Daiminkan(type="daiminkan", actor=0, target=1, pai=t, consumed=(t,) * 3)


def _direct(ctx: HoraContext):
    """evaluate_hora を経由せず HandEvaluator を直接呼ぶ（カン2つ以外専用: 和了牌込みで渡す）。"""
    pool = TilePool()
    tiles = pool.take_many(ctx.tehai)
    win = pool.take(ctx.hora_tile)
    melds = _build_melds(ctx.fuuros, pool)
    inds = pool.take_many(ctx.dora_markers)
    cond = Conditions(
        tsumo=ctx.is_tsumo,
        rinshan=ctx.is_rinshan,
        player_wind={"E": Wind.East, "S": Wind.South}[ctx.player_wind],
        round_wind=Wind.East,
    )
    return HandEvaluator(tiles + [win], melds or None).calc(win, inds, cond, [])


_BASE = ["1m", "2m", "3m", "4m", "5m", "6m", "7m", "8m", "9m", "1p", "2p", "5s", "5s"]

# (id, ctx, カン数)  カン数 != 2 は riichienv 直接呼び出しと一致することを確認する
_DIRECT_CASES = [
    ("0kan-tsumo", _ctx(_BASE, "3p", []), 0),
    (
        "0kan-ron-red",
        _ctx(
            ["2m", "3m", "4m", "5mr", "6m", "7m", "3p", "4p", "5p", "6s", "7s", "8s", "8s"],
            "8s",
            [],
            tsumo=False,
        ),
        0,
    ),
    (
        "1ankan",
        _ctx(
            ["1m", "2m", "3m", "4m", "5m", "6m", "9p", "9p", "3s", "4s"],
            "5s",
            [_ankan("N", "N", "N", "N")],
        ),
        1,
    ),
    (
        "chi-pon-kakan-red",
        _ctx(["5sr", "5s", "7p", "8p"], "9p", [_chi("1m", ["2m", "3m"]), _pon("P"), _kakan("E")]),
        1,
    ),
    (
        "3ankan",
        _ctx(
            ["4p", "5p", "8s", "8s"],
            "6p",
            [
                _ankan("2m", "2m", "2m", "2m"),
                _ankan("3m", "3m", "3m", "3m"),
                _ankan("4m", "4m", "4m", "4m"),
            ],
        ),
        3,
    ),
    (
        "4ankan-yakuman",
        _ctx(
            ["E"],
            "E",
            [
                _ankan("1m", "1m", "1m", "1m"),
                _ankan("9m", "9m", "9m", "9m"),
                _ankan("1p", "1p", "1p", "1p"),
                _ankan("9p", "9p", "9p", "9p"),
            ],
        ),
        4,
    ),
]


@pytest.mark.parametrize(
    ("ctx", "kans"), [(c, k) for _, c, k in _DIRECT_CASES], ids=[i for i, _, _ in _DIRECT_CASES]
)
def test_matches_direct_hand_evaluator(ctx, kans):
    assert kans != 2  # カン2つは回避策の対象のため直接比較できない（別テストで手計算値を固定）
    assert sum(f.type in ("ankan", "kakan", "daiminkan") for f in ctx.fuuros) == kans
    direct = _direct(ctx)
    assert direct.is_win
    result = evaluate_hora(ctx)
    assert result.error is None
    # 天鳳はダブル役満を認めないため evaluate_hora は han を 13 に丸める
    expected_han = min(direct.han, 13) if direct.yakuman else direct.han
    assert (result.han, result.fu) == (expected_han, direct.fu)
    assert result.yaku == [y.name for y in direct.yaku_list()]


# カン2つ（回避策の対象）: 手計算の期待値 (han, fu, yaku, hora_points)
_TWO_KAN_CASES = [
    # 暗槓2(字牌32+中張16)+嶺上ツモ, 親: 20+48+2(ツモ)=70符, 2翻 → 2300オール
    (
        "2ankan-oya-rinshan",
        _ctx(
            ["5m", "6m", "7m", "2p", "2p", "2s", "3s"],
            "1s",
            [_ankan("W", "W", "W", "W"), _ankan("2m", "2m", "2m", "2m")],
            oya=True,
            is_rinshan=True,
            dora=("E",),
        ),
        2,
        70,
        {"門前清自摸和", "嶺上開花"},
        6900,
    ),
    # 暗槓+大明槓の混在ロン: 白(役牌1翻), 20+16(明槓字牌)+16(暗槓中張)=52→60符 → 2000
    (
        "ankan+daiminkan-ron",
        _ctx(
            ["4p", "5p", "6p", "1s", "1s", "7m", "8m"],
            "9m",
            [_daiminkan("P"), _ankan("2s", "2s", "2s", "2s")],
            tsumo=False,
        ),
        1,
        60,
        {"役牌 白"},
        2000,
    ),
    # 暗槓+加槓+チー+ポンの混在ロン・単騎: 白加槓1翻, 20+16+16+2(ポン中張)+2(単騎)=56→60符
    (
        "ankan+kakan+chi+pon-ron",
        _ctx(
            ["N"],
            "N",
            [_ankan("2p", "2p", "2p", "2p"), _kakan("P"), _chi("5m", ["4m", "6m"]), _pon("3s")],
            tsumo=False,
            dora=("1s",),
        ),
        1,
        60,
        {"役牌 白"},
        2000,
    ),
]


@pytest.mark.parametrize(
    ("ctx", "han", "fu", "yaku", "points"),
    [c[1:] for c in _TWO_KAN_CASES],
    ids=[c[0] for c in _TWO_KAN_CASES],
)
def test_two_kans_expected_values(ctx, han, fu, yaku, points):
    result = evaluate_hora(ctx)
    assert result.error is None
    assert (result.han, result.fu) == (han, fu)
    assert set(result.yaku) == yaku
    assert result.hora_points == points


def test_riichienv_two_kan_double_win_tile_canary():
    """カナリア: riichienv 0.4.8 のバグ（カン2つ + 和了牌込みで is_win=False）を直接固定する。

    このテストが失敗したら riichienv が修正された可能性が高い。
    evaluate.py の「(len(手牌+和了牌) + 副露全牌数) % 3 == 1 のとき和了牌を除く」回避策を
    見直し、不要なら削除すること（回避策が残ったままだと正しい手が壊れる恐れがある）。
    """
    pool = TilePool()
    tiles = pool.take_many(["5m", "6m", "7m", "2p", "2p", "2s", "3s"])
    win = pool.take("1s")
    melds = [
        Meld(MeldType.Ankan, sorted(pool.take_many(["W"] * 4)), False, 0),
        Meld(MeldType.Ankan, sorted(pool.take_many(["2m"] * 4)), False, 0),
    ]
    cond = Conditions(tsumo=True, player_wind=Wind.East, round_wind=Wind.East)
    with_win = HandEvaluator(tiles + [win], melds).calc(win, [], cond, [])
    without_win = HandEvaluator(tiles, melds).calc(win, [], cond, [])
    assert with_win.is_win is False  # 現行バグ: 修正されたらここで失敗する
    assert without_win.is_win is True  # 回避策の前提


# hora_points: 合計素点（積み棒・供託を含まない）
@pytest.mark.parametrize(
    ("ctx", "expected"),
    [
        (_ctx(_BASE, "3p", []), 4000),  # 子ツモ 3翻30符: 1000/2000
        (_ctx(_BASE, "3p", [], oya=True), 6000),  # 親ツモ 3翻30符: 2000オール（0 ではない）
        (_ctx(_BASE, "3p", [], tsumo=False), 2600),  # 子ロン 2翻40符
        (_ctx(_BASE, "3p", [], tsumo=False, oya=True), 3900),  # 親ロン 2翻40符
        # 積み棒・供託があっても素点は不変
        (_ctx(_BASE, "3p", [], honba=3, kyotaku=2), 4000),
        (_ctx(_BASE, "3p", [], oya=True, honba=3, kyotaku=2), 6000),
        (_ctx(_BASE, "3p", [], tsumo=False, honba=3, kyotaku=2), 2600),
        (_ctx(_BASE, "3p", [], tsumo=False, oya=True, honba=3, kyotaku=2), 3900),
        # 九のドラ表示牌による再計算分岐（needs_recalc 相当: 4翻30符）
        (_ctx(_BASE, "3p", [], dora=("9m",)), 7900),
        (_ctx(_BASE, "3p", [], dora=("9m",), oya=True, honba=2), 11700),
        (_ctx(_BASE, "3p", [], dora=("9m",), tsumo=False, honba=2), 5200),
        # 役満（四槓子）: 子ツモ 32000 / 親ツモ 48000 / 子ロン 32000
        (_DIRECT_CASES[5][1], 32000),
        (
            _ctx(_DIRECT_CASES[5][1].tehai, "E", _DIRECT_CASES[5][1].fuuros, oya=True, honba=1),
            48000,
        ),
    ],
)
def test_hora_points_is_total_base_points(ctx, expected):
    result = evaluate_hora(ctx)
    assert result.error is None
    assert result.hora_points == expected


@pytest.mark.parametrize("han", [13, 20, 26, 30])
@pytest.mark.parametrize(
    "oya,tsumo,expected",
    [
        (False, True, 32000),
        (True, True, 48000),
        (False, False, 32000),
        (True, False, 48000),
    ],
)
def test_score_han_caps_at_single_yakuman(han, oya, tsumo, expected):
    from dagster_pipeline.yaku.evaluate import _score_han, verify_against_deltas
    from riichienv import calculate_score

    assert _score_han(12) == 12
    assert _score_han(han) == 13
    assert calculate_score(_score_han(han), 30, oya, tsumo, 0).total == expected
    ctx = _ctx([], "1m", [], tsumo=tsumo, oya=oya, honba=1, kyotaku=1)
    res = YakuResult(han, 30, [], expected, False, False, None)
    delta = expected + 300 + 1000
    assert verify_against_deltas(ctx, res, delta)


_NINE_WINS = {
    "9m": ["1m", "1m", "1m", "2m", "3m", "4m", "5m", "6m", "7m", "2p", "3p", "4p", "8s"],
    "9p": ["1p", "1p", "1p", "2p", "3p", "4p", "5p", "6p", "7p", "2m", "3m", "4m", "8s"],
    "9s": ["1s", "1s", "1s", "2s", "3s", "4s", "5s", "6s", "7s", "2m", "3m", "4m", "8s"],
}


def test_riichienv_nine_indicator_wraps_within_suit_canary():
    """カナリア: evaluate_hora は riichienv が 9X 表示牌を同スートの 1X として数えることに依存する。

    0.4.8 以前は 9X 表示牌が次のスート（9m→1p 等）へ誤循環した（0.4.12 で修正済み）。
    このテストが失敗したら riichienv が退行しており、9X 表示牌の han が誤る。
    """
    for indicator, tehai in _NINE_WINS.items():
        pool = TilePool()
        tiles = pool.take_many(tehai)
        win = pool.take("8s")
        inds = pool.take_many([indicator])
        cond = Conditions(tsumo=True, player_wind=Wind.South, round_wind=Wind.East)
        base = HandEvaluator(tiles + [win], None).calc(win, [], cond, [])
        with_dora = HandEvaluator(tiles + [win], None).calc(win, inds, cond, [])
        assert with_dora.han - base.han == 3, indicator  # 1X が 3 枚 → ドラ 3


@pytest.mark.parametrize("indicator", list(_NINE_WINS))
def test_evaluate_hora_counts_nine_indicator_dora(indicator):
    """9X 表示牌でも han が一致し、yaku 名リストにも「ドラ」が載る（補正は不要）。"""
    tehai = _NINE_WINS[indicator]
    base = evaluate_hora(_ctx(tehai, "8s", [], dora=("C",)))  # C→E: 手に字牌なし（ドラなし）
    result = evaluate_hora(_ctx(tehai, "8s", [], dora=(indicator,)))
    assert result.error is None and base.error is None
    assert result.han - base.han == 3
    assert "ドラ" in result.yaku
    assert "ドラ" not in base.yaku


def test_evaluate_hora_bare_kakan_fuuro():
    """元のポンが見つからず素の Kakan のまま fuuros に入る手（白の加槓）の独立した期待値。

    手計算: 役は役牌白の 1 翻のみ（副露あり→門前清自摸なし）。符は 20 + ツモ 2 +
    明槓（加槓）の幺九牌 16 + 単騎待ち 2 = 40 符。ドラなし。
    """
    tehai = ["1m", "2m", "3m", "4p", "5p", "6p", "7s", "8s", "9s", "3p"]
    kakan = Kakan(type="kakan", actor=0, pai="P", consumed=("P", "P", "P"))
    result = evaluate_hora(_ctx(tehai, "3p", [kakan]))
    assert result.error is None
    assert result.han == 1
    assert result.fu == 40
    assert result.yaku == ["役牌 白"]
    assert result.hora_points == 1500  # 子ツモ 1 翻 40 符: 400/700（合計 400*2+700）


class _FakePanic(BaseException):
    """PyO3 の PanicException（Exception を継承しない BaseException）の代役。"""


def test_evaluate_hora_converts_rust_panic_to_error(monkeypatch):
    import dagster_pipeline.yaku.evaluate as ev

    class Boom:
        def __init__(self, *a, **k):
            pass

        def calc(self, *a, **k):
            raise _FakePanic("index out of bounds")

    monkeypatch.setattr(ev, "HandEvaluator", Boom)
    result = evaluate_hora(_ctx(_BASE, "3p", []))
    assert result.han is None and result.error == "index out of bounds"


def test_real_pyo3_panic_is_converted(monkeypatch):
    """実際の PanicException（riichienv が不正入力で上げる）でも YakuResult.error になる。"""
    import dagster_pipeline.yaku.evaluate as ev

    def boom(*a, **k):
        riichienv.calculate_shanten([0] * 14)  # 重複 ID で Rust が panic

    class Real:
        def __init__(self, *a, **k):
            pass

        calc = staticmethod(boom)

    monkeypatch.setattr(ev, "HandEvaluator", Real)
    result = evaluate_hora(_ctx(_BASE, "3p", []))
    assert result.han is None and result.error


@pytest.mark.parametrize(
    "exc", [KeyboardInterrupt, SystemExit, GeneratorExit, asyncio.CancelledError]
)
def test_evaluate_hora_reraises_control_flow_exceptions(monkeypatch, exc):
    import dagster_pipeline.yaku.evaluate as ev

    class Boom:
        def __init__(self, *a, **k):
            pass

        def calc(self, *a, **k):
            raise exc()

    monkeypatch.setattr(ev, "HandEvaluator", Boom)
    with pytest.raises(exc):
        evaluate_hora(_ctx(_BASE, "3p", []))


def test_verify_against_deltas_reraises_cancelled_error(monkeypatch):
    import dagster_pipeline.yaku.evaluate as ev

    def boom(*a, **k):
        raise asyncio.CancelledError()

    monkeypatch.setattr(ev, "calculate_score", boom)
    res = YakuResult(1, 30, [], 1000, False, False, None)
    with pytest.raises(asyncio.CancelledError):
        ev.verify_against_deltas(_ctx(_BASE, "3p", []), res, 1000)
