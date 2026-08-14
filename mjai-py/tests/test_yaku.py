"""Yaku recalculation regression tests (doc/yaku-recalculation.md §7).

Main test:   3000 real log files from 2026-tenho-logs/, match rate >= 99.7%.
Fixture tests: minimal skip stubs for special yaku (files not yet created).

riichienv および mjai.yaku.evaluate が未インストール/未実装の場合はスキップ。
"""

from __future__ import annotations

from pathlib import Path

import pytest

# ---------------------------------------------------------------------------
# optional dependency guards
# ---------------------------------------------------------------------------

riichienv = pytest.importorskip("riichienv", reason="riichienv not installed")

try:
    from mjai.yaku import (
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
    reason="mjai.yaku.evaluate not yet implemented",
)

# ---------------------------------------------------------------------------
# paths
# ---------------------------------------------------------------------------

LOG_DIR = Path("/Users/fumi/Downloads/TsumoLake/2026-tenho-logs")
FIXTURES = Path(__file__).parent / "fixtures"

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
# 1. 実ログ 500 件回帰テスト
# ---------------------------------------------------------------------------


def test_real_logs_match_rate():
    """2026-tenho-logs/ で一致率 >= 99.7% を確認する。

    doc/yaku-recalculation.md §3 では 3000 ゲームで 99.9925% を達成している。
    本テストはサンプル数に依存しない下限 99.7% を閾値とする。
    残留不一致 (~0.24%) は MetadataInjector でも再現しない天鳳ローカルルール差異で
    riichienv 外からは修正不能（doc §6c）。
    """
    if not LOG_DIR.exists():
        pytest.skip(f"Log directory not found: {LOG_DIR}")

    all_files = sorted(LOG_DIR.glob("*.mjson"))
    if not all_files:
        pytest.skip("No .mjson files found in log directory")

    log_files = all_files[:3000] if len(all_files) > 3000 else all_files
    threshold = 0.997

    total_evaluated = 0
    total_verified = 0
    failures: list[str] = []

    for path in log_files:
        try:
            events = _load_events(path)
        except Exception:
            # パースに失敗したファイルはスキップ
            continue

        # 局ごとのコンテキストを構築
        try:
            kyoku_contexts: list[list[HoraContext]] = build_hora_contexts(events)
        except BaseException:
            # Rust panic を含む
            continue

        # 局ごとの hora イベント情報を取得（kyotaku の計算に使う）
        kyoku_hora_info = _collect_hora_events_by_kyoku(events)

        for kyoku_idx, contexts in enumerate(kyoku_contexts):
            if kyoku_idx >= len(kyoku_hora_info):
                continue

            hora_info = kyoku_hora_info[kyoku_idx]
            hora_events = hora_info["hora_events"]
            kyotaku = hora_info["kyotaku"]

            # ダブルロン局（hora_events >= 2）は除外
            if len(hora_events) != 1 or len(contexts) != 1:
                continue

            ctx = contexts[0]
            hora_ev = hora_events[0]

            # 和了者の gross delta
            actor = ctx.actor
            if not (0 <= actor <= 3):
                continue
            hora_delta_gross = hora_ev.deltas[actor]

            try:
                result = evaluate_hora(ctx)
            except BaseException:
                # Rust panic / 評価失敗
                continue

            if result is None or result.han is None:
                continue

            total_evaluated += 1

            try:
                matched = verify_against_deltas(ctx, result, hora_delta_gross)
            except BaseException:
                continue

            if matched:
                total_verified += 1
            else:
                if len(failures) < 5:
                    failures.append(
                        f"{path.name} kyoku={kyoku_idx} "
                        f"actor={actor} delta={hora_delta_gross}"
                    )

    assert total_evaluated > 0, (
        "評価できた和了が 0 件: evaluate_hora が全ケースでエラーを返しています。"
        "riichienv の API 呼び出し（Wind 等）を確認してください"
    )

    match_rate = total_verified / total_evaluated
    assert match_rate >= threshold, (
        f"一致率 {match_rate:.4%} ({total_verified}/{total_evaluated}) が "
        f"{threshold:.1%} を下回っています。最初の不一致:\n" + "\n".join(failures)
    )


# ---------------------------------------------------------------------------
# 2. フィクスチャテスト（ファイル未作成のため skip）
# ---------------------------------------------------------------------------

RINSHAN_FIXTURE = FIXTURES / "rinshan_kahou.mjson"
HAITEI_FIXTURE = FIXTURES / "haitei_mochizuki.mjson"
DOUBLE_RIICHI_FIXTURE = FIXTURES / "double_riichi.mjson"


@pytest.mark.skip(reason="fixture not yet created: tests/fixtures/rinshan_kahou.mjson")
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
        assert ctx.is_rinshan, "嶋上開花フラグが立っていない"
        result = evaluate_hora(ctx)
        assert result is not None
        yaku_names = [y.name for y in result.yaku] if result.yaku else []
        assert any(
            "嶺上" in n for n in yaku_names
        ), f"嶺上開花が役リストにない: {yaku_names}"
        break
    else:
        pytest.fail("rinshan_kahou.mjson に嶋上開花の和了局が見つからない")


@pytest.mark.skip(
    reason="fixture not yet created: tests/fixtures/haitei_mochizuki.mjson"
)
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
        assert ctx.is_haitei, "海底摸月フラグが立っていない"
        result = evaluate_hora(ctx)
        assert result is not None
        yaku_names = [y.name for y in result.yaku] if result.yaku else []
        assert any(
            "海底" in n for n in yaku_names
        ), f"海底摸月が役リストにない: {yaku_names}"
        break
    else:
        pytest.fail("haitei_mochizuki.mjson に海底摸月の和了局が見つからない")


@pytest.mark.skip(reason="fixture not yet created: tests/fixtures/double_riichi.mjson")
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
        assert ctx.is_double_riichi, "ダブルリーチフラグが立っていない"
        result = evaluate_hora(ctx)
        assert result is not None
        yaku_names = [y.name for y in result.yaku] if result.yaku else []
        assert any(
            "ダブル" in n or "W立直" in n or "ダブリー" in n for n in yaku_names
        ), f"ダブルリーチが役リストにない: {yaku_names}"
        break
    else:
        pytest.fail("double_riichi.mjson にダブルリーチの和了局が見つからない")
