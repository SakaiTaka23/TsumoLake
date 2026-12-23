"""Yaku recalculation regression tests (doc/yaku-recalculation.md §7).

Main test:   first 300 real Bronze logs, solo-hora score check must be 100%.
Fixture tests: minimal skip stubs for special yaku (files not yet created).

riichienv および dagster_pipeline.yaku.evaluate が未インストール/未実装の場合はスキップ。
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest
from mjai.types import Ankan, KakanFuuro

# ---------------------------------------------------------------------------
# optional dependency guards
# ---------------------------------------------------------------------------

riichienv = pytest.importorskip("riichienv", reason="riichienv not installed")

try:
    from dagster_pipeline.yaku import (
        HoraContext,
        build_hora_contexts,
        evaluate_hora,
        verify_against_deltas,
    )

    _YAKU_AVAILABLE = True
except ImportError:
    _YAKU_AVAILABLE = False

pytestmark = pytest.mark.skipif(
    not _YAKU_AVAILABLE,
    reason="dagster_pipeline.yaku.evaluate not yet implemented",
)

# ---------------------------------------------------------------------------
# paths
# ---------------------------------------------------------------------------

LOG_DIR = Path(
    os.environ.get(
        "TSUMOLAKE_BRONZE_ROOT",
        str(Path(__file__).parents[2] / "lake" / "bronze" / "landing" / "tenhou"),
    )
)
REAL_LOG_SAMPLE_SIZE = 300
FIXTURES = Path(__file__).parents[2] / "mjai-py" / "tests" / "fixtures"

# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------


def _load_events(path: Path) -> list:
    """Plain-JSON の .mjson ファイルを読み込みイベントリストを返す。"""
    from mjai.parser.parse_input import parse_mjson_lines

    text = path.read_text(encoding="utf-8")
    return parse_mjson_lines(text)


def _collect_hora_events_by_kyoku(events: list) -> list[dict]:
    """局ごとに hora イベント・start_kyoku.kyotaku・reach_accepted 累計をまとめる。

    Returns list of dicts with keys:
        hora_events: list of hora event objects
        kyotaku: int  (start_kyoku.kyotaku + reach_accepted count in that kyoku)
    """
    kyokus: list[dict] = []
    current_kyotaku = 0
    current_hora: list = []
    in_kyoku = False

    for ev in events:
        t = ev.type
        if t == "start_kyoku":
            if in_kyoku:
                kyokus.append({"hora_events": current_hora, "kyotaku": current_kyotaku})
            current_hora = []
            current_kyotaku = ev.kyotaku
            in_kyoku = True
        elif t == "reach_accepted":
            current_kyotaku += 1
        elif t == "hora":
            current_hora.append(ev)
        elif t == "end_kyoku":
            kyokus.append({"hora_events": current_hora, "kyotaku": current_kyotaku})
            current_hora = []
            current_kyotaku = 0
            in_kyoku = False

    if in_kyoku and current_hora:
        kyokus.append({"hora_events": current_hora, "kyotaku": current_kyotaku})

    return kyokus


# ---------------------------------------------------------------------------
# 1. 実ログ回帰テスト
# ---------------------------------------------------------------------------


def test_real_logs_match_rate():
    """実データ（Bronze）の単独和了で点数検算が 100% 一致することを確認する。

    - 実データの場所: 環境変数 TSUMOLAKE_BRONZE_ROOT があればそれ、なければ
      リポジトリルートの lake/bronze/landing/tenhou（assets.py の _bronze_root と同じ）。
      直下の *.mjson（平置き）が無ければ <year>/ 配下も探す。
      ディレクトリや .mjson が無い環境（CI など）では skip する。
    - サンプル: ファイル名をソートして先頭 REAL_LOG_SAMPLE_SIZE (=300) 件（決定的）。
    - 対象: 1 局に和了が 1 件だけの局（ダブロンは検算しない）。
    - 整合性: 局数、および各局の和了コンテキスト件数が result 側（イベント列）の和了件数と
      一致しない場合は、その局を黙って除外せず AssertionError で失敗にする
      （現在の GameReplay / HoraEvent 実装では不一致は起きない）。
    - 判定: evaluate_hora が error（no_win_shape 含む）を返す、または例外を投げたら
      失敗。verify_against_deltas の不一致も失敗。実測では error=0 / 一致率 100%
      なので、しきい値は 100%（error 0 件、不一致 0 件）。
    """
    if not LOG_DIR.exists():
        pytest.skip(f"Log directory not found: {LOG_DIR}")

    # 平置き（tenhou/*.mjson）と、ドキュメントの配置（tenhou/<year>/*.mjson）の両方を探す
    log_files = sorted(LOG_DIR.glob("*.mjson")) or sorted(LOG_DIR.glob("*/*.mjson"))
    log_files = log_files[:REAL_LOG_SAMPLE_SIZE]
    if not log_files:
        pytest.skip("No .mjson files found in log directory")

    total_evaluated = 0
    total_verified = 0
    errors: list[str] = []
    mismatches: list[str] = []

    for path in log_files:
        events = _load_events(path)
        kyoku_contexts: list[list[HoraContext]] = build_hora_contexts(events)
        kyoku_hora_info = _collect_hora_events_by_kyoku(events)

        # 局数・各局の和了件数がイベント列と和了コンテキストで食い違ったら、黙って除外せず失敗にする
        assert len(kyoku_contexts) == len(kyoku_hora_info), (
            f"{path.name}: 局数の不一致 contexts={len(kyoku_contexts)} "
            f"events={len(kyoku_hora_info)}"
        )

        for kyoku_idx, contexts in enumerate(kyoku_contexts):
            hora_events = kyoku_hora_info[kyoku_idx]["hora_events"]
            assert len(contexts) == len(hora_events), (
                f"{path.name} kyoku={kyoku_idx}: 和了件数の不一致 "
                f"contexts={len(contexts)} hora_events={len(hora_events)}"
            )

            # ダブルロン局は検算しない
            if len(hora_events) != 1:
                continue

            ctx = contexts[0]
            actor = ctx.actor
            if not (0 <= actor <= 3):
                continue
            hora_delta_gross = hora_events[0].deltas[actor]
            where = f"{path.name} kyoku={kyoku_idx} actor={actor} delta={hora_delta_gross}"

            total_evaluated += 1
            try:
                result = evaluate_hora(ctx)
            except Exception as e:  # noqa: BLE001
                errors.append(f"{where} exception={e!r}")
                continue
            if result.error is not None or result.han is None:
                errors.append(f"{where} error={result.error}")
                continue

            if verify_against_deltas(ctx, result, hora_delta_gross):
                total_verified += 1
            else:
                mismatches.append(where)

    assert total_evaluated > 0, "評価対象の単独和了が 0 件"
    assert not errors, f"evaluate_hora の error {len(errors)} 件。最初の 5 件:\n" + "\n".join(
        errors[:5]
    )
    assert total_verified == total_evaluated, (
        f"検算不一致 {len(mismatches)}/{total_evaluated} 件。最初の 5 件:\n"
        + "\n".join(mismatches[:5])
    )


# ---------------------------------------------------------------------------
# 2. フィクスチャテスト（ファイル未作成のため skip）
# ---------------------------------------------------------------------------

RINSHAN_FIXTURE = FIXTURES / "rinshan_kahou.mjson"
HAITEI_FIXTURE = FIXTURES / "haitei_mochizuki.mjson"
DOUBLE_RIICHI_FIXTURE = FIXTURES / "double_riichi.mjson"


def test_fixture_rinshan():
    """嶋上開花の固定フィクスチャで evaluate_hora が正しく rinshan を検出する。"""
    events = _load_events(RINSHAN_FIXTURE)
    kyoku_contexts = build_hora_contexts(events)
    kyoku_hora_info = _collect_hora_events_by_kyoku(events)

    for kyoku_idx, contexts in enumerate(kyoku_contexts):
        if kyoku_idx >= len(kyoku_hora_info):
            continue
        hora_info = kyoku_hora_info[kyoku_idx]
        hora_events = hora_info["hora_events"]
        if len(hora_events) != 1 or len(contexts) != 1:
            continue
        ctx = contexts[0]
        if not ctx.is_rinshan:
            continue
        result = evaluate_hora(ctx)
        assert result is not None
        assert any("嶺上" in n for n in result.yaku), f"嶺上開花が役リストにない: {result.yaku}"
        break
    else:
        pytest.fail("rinshan_kahou.mjson に嶋上開花の和了局が見つからない")


def test_fixture_haitei():
    """海底摸月の固定フィクスチャで evaluate_hora が正しく haitei を検出する。"""
    events = _load_events(HAITEI_FIXTURE)
    kyoku_contexts = build_hora_contexts(events)
    kyoku_hora_info = _collect_hora_events_by_kyoku(events)

    for kyoku_idx, contexts in enumerate(kyoku_contexts):
        if kyoku_idx >= len(kyoku_hora_info):
            continue
        hora_info = kyoku_hora_info[kyoku_idx]
        hora_events = hora_info["hora_events"]
        if len(hora_events) != 1 or len(contexts) != 1:
            continue
        ctx = contexts[0]
        if not ctx.is_haitei:
            continue
        result = evaluate_hora(ctx)
        assert result is not None
        assert any("海底" in n for n in result.yaku), f"海底摸月が役リストにない: {result.yaku}"
        break
    else:
        pytest.fail("haitei_mochizuki.mjson に海底摸月の和了局が見つからない")


def test_fixture_double_riichi():
    """ダブルリーチの固定フィクスチャで evaluate_hora が正しく double_riichi を検出する。"""
    events = _load_events(DOUBLE_RIICHI_FIXTURE)
    kyoku_contexts = build_hora_contexts(events)
    kyoku_hora_info = _collect_hora_events_by_kyoku(events)

    for kyoku_idx, contexts in enumerate(kyoku_contexts):
        if kyoku_idx >= len(kyoku_hora_info):
            continue
        hora_info = kyoku_hora_info[kyoku_idx]
        hora_events = hora_info["hora_events"]
        if len(hora_events) != 1 or len(contexts) != 1:
            continue
        ctx = contexts[0]
        if not ctx.is_double_riichi:
            continue
        result = evaluate_hora(ctx)
        assert result is not None
        assert any("ダブル" in n or "W立直" in n or "ダブリー" in n for n in result.yaku), (
            f"ダブルリーチが役リストにない: {result.yaku}"
        )
        break
    else:
        pytest.fail("double_riichi.mjson にダブルリーチの和了局が見つからない")


def _kan_events(rinshan_hora: bool):
    """カン1回を含む局。通常ツモ69回 + 嶺上ツモ1回 = Tsumo 70個で山が尽きる。"""
    from mjai.types.events import Ankan, Dahai, Hora, StartKyoku, Tsumo

    hand = ("1m", "2m", "3m", "4p", "5p", "6p", "7s", "8s", "9s", "E", "E", "S", "S")
    events: list = [
        StartKyoku(
            type="start_kyoku",
            bakaze="E",
            doraMarker="1m",
            kyoku=1,
            honba=0,
            kyotaku=0,
            oya=0,
            scores=(25000, 25000, 25000, 25000),
            tehais=(hand, hand, hand, hand),
        )
    ]
    # 他家の通常ツモ切り 67回
    for i in range(67):
        actor = (i % 3) + 1
        events.append(Tsumo(type="tsumo", actor=actor, pai="N"))
        events.append(Dahai(type="dahai", actor=actor, pai="N", tsumogiri=True))
    # 親: 通常ツモ(68回目)で暗槓 -> 嶺上ツモ(69個目)
    events.append(Tsumo(type="tsumo", actor=0, pai="E"))
    events.append(Ankan(type="ankan", actor=0, consumed=("E", "E", "E", "E")))
    events.append(Tsumo(type="tsumo", actor=0, pai="P"))
    if rinshan_hora:
        events.append(Hora(type="hora", actor=0, target=0, deltas=(0, 0, 0, 0), uraMarkers=[]))
        return events
    events.append(Dahai(type="dahai", actor=0, pai="P", tsumogiri=True))
    # 通常ツモ 69回目(Tsumo 70個目) = 最後のツモ
    events.append(Tsumo(type="tsumo", actor=1, pai="N"))
    events.append(Hora(type="hora", actor=1, target=1, deltas=(0, 0, 0, 0), uraMarkers=[]))
    return events


def test_rinshan_tsumo_is_not_haitei():
    """嶺上ツモで山が0でも海底ではない。"""
    ctx = build_hora_contexts(_kan_events(rinshan_hora=True))[0][0]
    assert ctx.is_rinshan is True
    assert ctx.is_haitei is False


def test_last_normal_tsumo_after_kan_is_haitei():
    """カン後でも、全Tsumoが70個目の通常ツモ和了は海底。"""
    ctx = build_hora_contexts(_kan_events(rinshan_hora=False))[0][0]
    assert ctx.is_rinshan is False
    assert ctx.is_haitei is True


def _start_kyoku(hands=None):
    from mjai.types.events import StartKyoku

    hand = ("1m", "2m", "3m", "4p", "5p", "6p", "7s", "8s", "9s", "E", "E", "S", "S")
    return StartKyoku(
        type="start_kyoku",
        bakaze="E",
        doraMarker="1m",
        kyoku=1,
        honba=0,
        kyotaku=0,
        oya=0,
        scores=(25000, 25000, 25000, 25000),
        tehais=hands or (hand, hand, hand, hand),
    )


def _hora(actor, target):
    from mjai.types.events import Hora

    return Hora(type="hora", actor=actor, target=target, deltas=(0, 0, 0, 0), uraMarkers=[])


def _discard_filler(events, n):
    from mjai.types.events import Dahai, Tsumo

    for i in range(n):
        actor = (i % 3) + 1
        events.append(Tsumo(type="tsumo", actor=actor, pai="N"))
        events.append(Dahai(type="dahai", actor=actor, pai="N", tsumogiri=True))


def test_rinshan_tsumo_with_empty_wall_is_rinshan_not_haitei():
    """remaining==0 の嶺上ツモ和了は嶺上であり海底ではない。"""
    from mjai.types.events import Ankan, Tsumo

    events: list = [_start_kyoku()]
    _discard_filler(events, 68)  # Tsumo 68個
    events.append(Tsumo(type="tsumo", actor=0, pai="E"))  # 69個目
    events.append(Ankan(type="ankan", actor=0, consumed=("E", "E", "E", "E")))
    events.append(Tsumo(type="tsumo", actor=0, pai="P"))  # 70個目(嶺上)
    events.append(_hora(0, 0))
    ctx = build_hora_contexts(events)[0][0]
    assert ctx.is_rinshan is True
    assert ctx.is_haitei is False


def test_ron_after_rinshan_discard_with_empty_wall_is_houtei():
    """山が尽きた後の嶺上ツモの打牌が最後の打牌なら河底（天鳳の実データで確認）。"""
    from mjai.types.events import Ankan, Dahai, Tsumo

    events: list = [_start_kyoku()]
    _discard_filler(events, 68)
    events.append(Tsumo(type="tsumo", actor=0, pai="E"))
    events.append(Ankan(type="ankan", actor=0, consumed=("E", "E", "E", "E")))
    events.append(Tsumo(type="tsumo", actor=0, pai="P"))
    events.append(Dahai(type="dahai", actor=0, pai="P", tsumogiri=True))
    events.append(_hora(1, 0))
    ctx = build_hora_contexts(events)[0][0]
    assert ctx.is_houtei is True
    assert ctx.is_chankan is False


def test_ron_after_rinshan_discard_with_wall_left_is_not_houtei():
    from mjai.types.events import Ankan, Dahai, Tsumo

    events: list = [_start_kyoku()]
    _discard_filler(events, 30)
    events.append(Tsumo(type="tsumo", actor=0, pai="E"))
    events.append(Ankan(type="ankan", actor=0, consumed=("E", "E", "E", "E")))
    events.append(Tsumo(type="tsumo", actor=0, pai="P"))
    events.append(Dahai(type="dahai", actor=0, pai="P", tsumogiri=True))
    events.append(_hora(1, 0))
    ctx = build_hora_contexts(events)[0][0]
    assert ctx.is_houtei is False


def test_ron_after_haitei_discard_is_houtei():
    from mjai.types.events import Dahai, Tsumo

    events: list = [_start_kyoku()]
    _discard_filler(events, 69)
    events.append(Tsumo(type="tsumo", actor=0, pai="P"))  # 70個目 = 海底
    events.append(Dahai(type="dahai", actor=0, pai="P", tsumogiri=True))
    events.append(_hora(1, 0))
    ctx = build_hora_contexts(events)[0][0]
    assert ctx.is_houtei is True
    assert ctx.is_chankan is False


def _kakan_events(filler):
    from mjai.types.events import Dahai, Pon, Tsumo

    # 0番: 1p を3枚持ち、他家の打牌 1p をポン -> 加槓
    h0 = ("1p", "1p", "2m", "3m", "4m", "5p", "6p", "7p", "7s", "8s", "9s", "E", "E")
    h1 = ("1m", "2m", "3m", "4p", "5p", "6p", "7s", "8s", "9s", "E", "E", "S", "S")
    events: list = [_start_kyoku((h0, h1, h1, h1))]
    events.append(Tsumo(type="tsumo", actor=1, pai="1p"))
    events.append(Dahai(type="dahai", actor=1, pai="1p", tsumogiri=True))
    events.append(Pon(type="pon", actor=0, target=1, pai="1p", consumed=("1p", "1p")))
    events.append(Dahai(type="dahai", actor=0, pai="E", tsumogiri=False))
    _discard_filler(events, filler)
    return events


def test_chankan_ron_with_empty_wall_is_not_houtei():
    from mjai.types.events import Kakan, Tsumo

    events = _kakan_events(66)  # Tsumo 67個
    events.append(Tsumo(type="tsumo", actor=2, pai="N"))  # 68
    events.append(Tsumo(type="tsumo", actor=3, pai="N"))  # 69
    events.append(Tsumo(type="tsumo", actor=0, pai="1p"))  # 70: 山が尽きる
    events.append(Kakan(type="kakan", actor=0, pai="1p", consumed=("1p", "1p", "1p")))
    events.append(_hora(1, 0))
    ctx = build_hora_contexts(events)[0][0]
    assert ctx.is_chankan is True
    assert ctx.is_houtei is False


def test_chankan_double_ron_both_chankan_and_normal_double_ron_not():
    from mjai.types.events import Kakan, Tsumo

    events = _kakan_events(2)
    events.append(Tsumo(type="tsumo", actor=0, pai="1p"))
    events.append(Kakan(type="kakan", actor=0, pai="1p", consumed=("1p", "1p", "1p")))
    events.append(_hora(1, 0))
    events.append(_hora(2, 0))
    ctxs = build_hora_contexts(events)[0]
    assert [c.is_chankan for c in ctxs] == [True, True]
    assert [c.hora_tile for c in ctxs] == ["1p", "1p"]

    from mjai.types.events import Dahai

    events = [_start_kyoku()]
    events.append(Tsumo(type="tsumo", actor=0, pai="P"))
    events.append(Dahai(type="dahai", actor=0, pai="P", tsumogiri=True))
    events.append(_hora(1, 0))
    events.append(_hora(2, 0))
    ctxs = build_hora_contexts(events)[0]
    assert [c.is_chankan for c in ctxs] == [False, False]
    assert [c.hora_tile for c in ctxs] == ["P", "P"]


def _kan_ctx(tehai, hora_tile, fuuros):
    return HoraContext(
        actor=0,
        target=0,
        is_tsumo=True,
        hora_tile=hora_tile,
        tehai=tehai,
        fuuros=fuuros,
        dora_markers=["E"],
        ura_markers=[],
        is_riichi=False,
        is_double_riichi=False,
        is_ippatsu=False,
        is_haitei=False,
        is_houtei=False,
        is_rinshan=True,
        is_chankan=False,
        player_wind="E",
        round_wind="E",
        honba=0,
        kyotaku=0,
        is_oya=True,
    )


@pytest.mark.parametrize(
    ("tehai", "hora_tile", "fuuros"),
    [
        # 暗槓2つ（実データ 2026010120gm-...13bc9fcf 局10 の形）
        (
            ["5m", "6m", "7m", "2p", "2p", "2s", "3s"],
            "1s",
            [
                Ankan(type="ankan", actor=0, consumed=("W", "W", "W", "W")),
                Ankan(type="ankan", actor=0, consumed=("2m", "2m", "2m", "2m")),
            ],
        ),
        # 加槓2つ（実データ 2026010103gm-...6c81feda 局10 の形）
        (
            ["2p", "2p", "2p", "6p", "6p", "1s", "3s"],
            "2s",
            [
                KakanFuuro(
                    actor=0,
                    pai="S",
                    consumed=("S", "S", "S"),
                    pon_target=1,
                    pon_pai="S",
                    pon_consumed=("S", "S"),
                ),
                KakanFuuro(
                    actor=0,
                    pai="1m",
                    consumed=("1m", "1m", "1m"),
                    pon_target=1,
                    pon_pai="1m",
                    pon_consumed=("1m", "1m"),
                ),
            ],
        ),
    ],
)
def test_two_kans_do_not_yield_no_win_shape(tehai, hora_tile, fuuros):
    # riichienv は (全牌数 % 3 == 1) で和了牌を二重追加するため、カン2つの手で壊れていた
    ctx = _kan_ctx(tehai, hora_tile, fuuros)
    result = evaluate_hora(ctx)
    assert result.error is None
    assert result.han is not None and result.han >= 1


def test_to_hora_context_does_not_share_lists_with_hora_event():
    from dagster_pipeline.yaku import to_hora_context
    from mjai import GameReplay, parse_mjson_lines

    text = (
        Path(__file__).parents[2] / "mjai-py" / "tests" / "fixtures" / "game_full_sequence.mjson"
    ).read_text()
    kyokus = list(GameReplay(parse_mjson_lines(text)))
    checked = 0
    for kyoku in kyokus:
        kyoku.play()
        for hora in kyoku.horas:
            ctx = to_hora_context(hora)
            before = (
                list(hora.tehai),
                list(hora.fuuros),
                list(hora.dora_markers),
                list(hora.ura_markers),
            )
            assert ctx.tehai is not hora.tehai and ctx.fuuros is not hora.fuuros
            assert ctx.dora_markers is not hora.dora_markers
            assert ctx.ura_markers is not hora.ura_markers
            ctx.tehai.append("1m")
            ctx.fuuros.append(object())
            ctx.dora_markers.append("1m")
            ctx.ura_markers.append("1m")
            assert (
                hora.tehai,
                hora.fuuros,
                hora.dora_markers,
                hora.ura_markers,
            ) == before
            checked += 1
    assert checked > 0
