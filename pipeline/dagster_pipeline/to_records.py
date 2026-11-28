from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

from mjai.shanten import (
    KIND_TILES,
    NUM_KINDS,
    evaluate_discards,
    kuikae_forbidden,
    shanten_counts,
    tile_kind,
    to_counts,
    ukeire_counts,
)
from mjai.state.game_state import GameState
from mjai.state.tehai_state import sort_hand

if TYPE_CHECKING:
    from mjai.processor.models import GameResult
    from mjai.types.events import Event

try:
    from mjai.yaku import (
        HoraContext,  # noqa: F401
        YakuResult,  # noqa: F401
        build_hora_contexts,
        evaluate_hora,
        verify_against_deltas,
    )

    _yaku_available = True
except ImportError:
    _yaku_available = False

try:
    from dagster_pipeline import wait_core as _wait_core
    _wait_core_available = True
except ImportError:
    _wait_core_available = False


_log = logging.getLogger(__name__)

_ACTION_TYPES = frozenset(
    {
        "tsumo",
        "dahai",
        "chi",
        "pon",
        "daiminkan",
        "ankan",
        "kakan",
        "reach",
        "reach_accepted",
        "hora",
        "ryukyoku",
    }
)


def game_to_kyoku_records(result: GameResult) -> list[dict[str, Any]]:
    records = []
    for kyoku in result.kyoku_results:
        scores_before = list(kyoku.scores_before)
        scores_after = list(kyoku.scores_after)
        deltas = [scores_after[i] - scores_before[i] for i in range(4)]

        hora_tile: str | None = None
        hora_is_ron: bool | None = None
        hora_winners: list[int] = []
        if kyoku.hora_list:
            hora_tile = kyoku.hora_list[0].hora_tile
            hora_is_ron = kyoku.hora_list[0].is_ron
            hora_winners = [h.actor for h in kyoku.hora_list]

        records.append(
            {
                "bakaze": kyoku.bakaze,
                "kyoku": kyoku.kyoku,
                "honba": kyoku.honba,
                "kyotaku": kyoku.kyotaku,
                "oya": kyoku.oya,
                "scores_before": scores_before,
                "scores_after": scores_after,
                "is_hora": len(kyoku.hora_list) > 0,
                "is_ryukyoku": kyoku.is_ryukyoku,
                "dora_markers": list(kyoku.dora_markers),
                "junme_final": kyoku.junme_final,
                "num_riichi_players": kyoku.num_riichi_players,
                "riichi_player_ids": list(kyoku.riichi_player_ids),
                "riichi_junme": list(kyoku.riichi_junme),
                "num_kans": kyoku.num_kans,
                "total_discards": kyoku.total_discards,
                "deltas": deltas,
                "hora_tile": hora_tile,
                "hora_is_ron": hora_is_ron,
                "hora_winners": hora_winners,
                "ura_dora_markers": list(kyoku.ura_dora_markers),
            }
        )
    return records


def _collect_hora_hand_snapshots(
    events: list[Event],
    result: GameResult,
) -> list[list[tuple[list[str], int]]]:
    snapshots: list[list[tuple[list[str], int]]] = []
    kyoku_idx = -1
    state: GameState | None = None
    kyoku_snapshots: list[tuple[list[str], int]] = []
    hora_idx = 0
    for event in events:
        if event.type == 'start_kyoku':
            kyoku_idx += 1
            state = GameState(event)
            kyoku_snapshots = []
            hora_idx = 0
            continue
        elif event.type == 'end_kyoku':
            snapshots.append(kyoku_snapshots)
            state = None
        elif event.type == 'hora' and state is not None:
            actor = event.actor
            hand = state.tehai_state.get()[actor]
            fuuro_count = len(hand.fuuros)
            hora_tile: str | None = None
            is_ron: bool = False
            if kyoku_idx < len(result.kyoku_results):
                kr = result.kyoku_results[kyoku_idx]
                if hora_idx < len(kr.hora_list):
                    hora_tile = kr.hora_list[hora_idx].hora_tile
                    is_ron = kr.hora_list[hora_idx].is_ron
            if hora_tile is not None:
                if is_ron:
                    hand_tiles = sort_hand(list(hand.tehai) + [hora_tile])
                else:
                    tsumo = hand.tsumo
                    if tsumo is None:
                        logging.warning(
                            "tsumo is None for tsumo hora (kyoku=%d, hora_idx=%d); "
                            "falling back to hora_tile",
                            kyoku_idx,
                            hora_idx,
                        )
                    win_tile = tsumo if tsumo is not None else hora_tile
                    hand_tiles = sort_hand(list(hand.tehai) + [win_tile])
            else:
                hand_tiles = sort_hand(list(hand.tehai))
            kyoku_snapshots.append((hand_tiles, fuuro_count))
            hora_idx += 1
        if state is not None:
            state.handle(event)
    return snapshots


def game_to_hora_records(
    result: GameResult, events: list[Event] | None = None
) -> list[dict[str, Any]]:
    contexts: list[list[Any]] = []
    if _yaku_available and events is not None:
        contexts = build_hora_contexts(events)

    hora_snapshots: list[list[tuple[list[str], int]]] = []
    if events is not None:
        hora_snapshots = _collect_hora_hand_snapshots(events, result)

    records = []
    for kyoku_idx, kyoku in enumerate(result.kyoku_results):
        kyoku_contexts = contexts[kyoku_idx] if kyoku_idx < len(contexts) else []
        is_double_ron = len(kyoku.hora_list) > 1

        for hora_idx, hora in enumerate(kyoku.hora_list):
            ctx: Any = kyoku_contexts[hora_idx] if hora_idx < len(kyoku_contexts) else None

            outcome_hora_han: int | None = None
            outcome_hora_fu: int | None = None
            outcome_hora_yaku: list[str] = []
            outcome_hora_points: int | None = None
            outcome_hora_verified: bool = False

            hora_hand: list[str] = []
            wait_tiles: list[str] = []
            wait_type: str | None = None
            if hora_snapshots and kyoku_idx < len(hora_snapshots):
                kyoku_snaps = hora_snapshots[kyoku_idx]
                if hora_idx < len(kyoku_snaps):
                    snap_tiles, fuuro_count = kyoku_snaps[hora_idx]
                    hora_hand = list(snap_tiles)
                    if _wait_core_available and hora.hora_tile is not None:
                        tenpai = _wait_core.remove_winning_tile(snap_tiles, hora.hora_tile)
                        wait_tiles = _wait_core.waits(tenpai, fuuro_count)
                        wait_type = _wait_core.classify_wait(tenpai, fuuro_count, hora.hora_tile)

            if _yaku_available and ctx is not None:
                try:
                    yaku_result = evaluate_hora(ctx)
                    outcome_hora_han = yaku_result.han
                    outcome_hora_fu = yaku_result.fu
                    outcome_hora_yaku = list(yaku_result.yaku)
                    outcome_hora_points = yaku_result.hora_points
                    if not is_double_ron:
                        actor_delta = hora.deltas[hora.actor]
                        outcome_hora_verified = verify_against_deltas(ctx, yaku_result, actor_delta)
                except Exception:
                    _log.warning(
                        "evaluate_hora failed at kyoku_idx=%d hora_idx=%d",
                        kyoku_idx,
                        hora_idx,
                        exc_info=True,
                    )

            records.append(
                {
                    "bakaze": kyoku.bakaze,
                    "kyoku": kyoku.kyoku,
                    "honba": kyoku.honba,
                    "actor": hora.actor,
                    "target": hora.target,
                    "is_ron": hora.is_ron,
                    "hora_tile": hora.hora_tile,
                    "deltas": list(hora.deltas),
                    "ura_dora": list(hora.ura_dora),
                    "outcome_hora_han": outcome_hora_han,
                    "outcome_hora_fu": outcome_hora_fu,
                    "outcome_hora_yaku": outcome_hora_yaku,
                    "outcome_hora_points": outcome_hora_points,
                    "outcome_hora_verified": outcome_hora_verified,
                    "hora_hand": hora_hand,
                    "wait_tiles": wait_tiles,
                    "wait_type": wait_type,
                }
            )
    return records


def _is_dora(tile: str, actual_doras: list[str]) -> bool:
    """赤五牌を含む実ドラ判定。"""
    if tile in actual_doras:
        return True
    # 赤五牌はドラ扱い
    if tile in ("5mr", "5pr", "5sr"):
        return True
    return False


def _count_dora_in_tiles(tiles: list[str], actual_doras: list[str]) -> int:
    return sum(1 for t in tiles if _is_dora(t, actual_doras))


def game_to_dahai_records(
    _result: GameResult, events: list[Event], game_id: str = ""
) -> list[dict[str, Any]]:
    """1打牌1行のレコードリストを返す。"""
    records: list[dict[str, Any]] = []

    kyoku_seq = -1
    state: GameState | None = None
    # row buffer (rows appended during kyoku, outcome patched at end_kyoku)
    row_buf: list[dict[str, Any]] = []

    # riichi_pending: リーチ宣言後の次の dahai を is_riichi_discard=True にするフラグ
    riichi_pending: bool = False

    for event in events:
        if event.type == "start_kyoku":
            kyoku_seq += 1
            state = GameState(event)
            row_buf = []
            riichi_pending = False

        elif event.type in ("start_game", "end_game"):
            continue

        elif event.type == "end_kyoku":
            # アウトカムをパッチ
            ks = state.kyoku_state if state else None
            kawa_state = state.kawa_state if state else None

            if ks is not None and kawa_state is not None:
                # 各打牌について outcome_tile_was_called / outcome_tile_called_by を解決
                for buf_idx, (actor, discard_seq) in enumerate(_get_dahai_buf_meta(row_buf)):
                    naki_calls = kawa_state.get_naki_calls(actor)
                    called_by: int | None = None
                    was_called = False
                    for seq, caller, _call_type in naki_calls:
                        if seq == discard_seq:
                            was_called = True
                            called_by = caller
                            break
                    row_buf[buf_idx]["outcome_tile_was_called"] = was_called
                    row_buf[buf_idx]["outcome_tile_called_by"] = called_by

            for row in row_buf:
                row.pop("_actor", None)
                row.pop("_discard_seq", None)
            records.extend(row_buf)
            row_buf = []
            state = None
            riichi_pending = False

        else:
            if state is None:
                continue

            # reach フラグ管理（state.handle の前に確認）
            is_riichi_discard = False
            if event.type == "reach":
                riichi_pending = True
            elif event.type == "dahai":
                if riichi_pending:
                    is_riichi_discard = True
                    riichi_pending = False

            if event.type == "dahai":
                actor = event.actor
                pai = event.pai

                # スナップショット (handle 前)
                scores = list(state.score_state.get())
                actual_doras = state.dora_state.get_actual_dora()
                hands = state.tehai_state.get()
                hand = hands[actor]
                kawas = state.kawa_state.get_kawas()
                kawa_lengths = [len(kawas[p].sutehai) for p in range(4)]

                # tehai_before: ツモ牌があれば手牌に加える
                if hand.tsumo is not None:
                    tsumo_tile: str | None = hand.tsumo
                    tehai_before = sort_hand(list(hand.tehai) + [hand.tsumo])
                else:
                    tsumo_tile = None
                    tehai_before = sort_hand(list(hand.tehai))

                tehai_after_list = list(tehai_before)
                try:
                    tehai_after_list.remove(pai)
                except ValueError:
                    pass
                tehai_after = sort_hand(tehai_after_list)

                score_actor = scores[actor]
                score_max_opponent = max(scores[i] for i in range(4) if i != actor)
                dora_count_in_discard = 1 if _is_dora(pai, actual_doras) else 0

                # handle 前の sutehai 長 = この打牌の discard_seq
                discard_seq = len(kawas[actor].sutehai)

                row: dict[str, Any] = {
                    "game_id": game_id,
                    "kyoku_seq": kyoku_seq,
                    "actor": actor,
                    "pai": pai,
                    "tsumogiri": event.tsumogiri,
                    "tsumo_tile": tsumo_tile,
                    "tehai_before": tehai_before,
                    "tehai_after": tehai_after,
                    "score_actor": score_actor,
                    "score_max_opponent": score_max_opponent,
                    "dora_count_in_discard": dora_count_in_discard,
                    "is_riichi_discard": is_riichi_discard,
                    "kawa_lengths": kawa_lengths,
                    # アウトカム: end_kyoku でパッチ
                    "outcome_tile_was_called": False,
                    "outcome_tile_called_by": None,
                    # buf meta (パッチ時参照用)
                    "_actor": actor,
                    "_discard_seq": discard_seq,
                }
                row_buf.append(row)

            state.handle(event)

    return records


def _get_dahai_buf_meta(
    row_buf: list[dict[str, Any]],
) -> list[tuple[int, int]]:
    return [(row["_actor"], row["_discard_seq"]) for row in row_buf]


def _get_fuuro_types(fuuros: list[Any]) -> list[str]:
    return [f.type for f in fuuros]


def game_to_action_records(
    result: GameResult,
    events: list[Event],
    game_id: str = "",
) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    kyoku_seq = -1
    state: GameState | None = None
    kyoku_buf: list[dict[str, Any]] = []
    event_seq = 0
    ryukyoku_deltas: tuple[int, int, int, int] | None = None

    hora_contexts: list[list[Any]] = []
    if _yaku_available:
        hora_contexts = build_hora_contexts(events)
    hora_index_in_kyoku: int = 0

    for event in events:
        if event.type == "start_game":
            continue

        if event.type == "start_kyoku":
            kyoku_seq += 1
            state = GameState(event)
            kyoku_buf = []
            event_seq = 0
            ryukyoku_deltas = None
            hora_index_in_kyoku = 0
            continue

        if event.type == "end_kyoku":
            if state is None:
                continue
            ks = state.kyoku_state
            is_hora = len(ks.hora_players) > 0
            outcome_hora_winners = [hp.player_id for hp in ks.hora_players]
            outcome_deltas = [0, 0, 0, 0]
            if is_hora:
                for hp in ks.hora_players:
                    for j in range(4):
                        outcome_deltas[j] += hp.deltas[j]
            elif ryukyoku_deltas is not None:
                outcome_deltas = list(ryukyoku_deltas)

            is_double_ron_kyoku = len(outcome_hora_winners) > 1
            for row in kyoku_buf:
                row["outcome_is_hora"] = is_hora
                row["outcome_hora_winners"] = list(outcome_hora_winners)
                row["outcome_deltas"] = list(outcome_deltas)
                a = row["actor"]
                row["outcome_delta_actor"] = outcome_deltas[a] if a is not None else None
                if row["action_type"] == "hora":
                    row["is_double_ron"] = is_double_ron_kyoku
                    # ダブルロン局では delta が分割されるため検証不能: False に確定
                    if is_double_ron_kyoku:
                        row["outcome_hora_verified"] = False

            records.extend(kyoku_buf)
            state = None
            continue

        if event.type == "end_game":
            continue

        if state is None:
            continue

        if event.type == "ryukyoku":
            ryukyoku_deltas = event.deltas

        if event.type in _ACTION_TYPES:
            ks = state.kyoku_state
            ss = state.score_state
            ds = state.dora_state
            kws = state.kawa_state
            ts = state.tehai_state

            scores = list(ss.get())
            remaining = kws.remaining
            is_haitei_hotei = kws.is_haitei_hotei
            dora_markers = list(ds.get())
            actual_doras = ds.get_actual_dora()

            actor: int | None = getattr(event, "actor", None)

            if actor is not None:
                hand_state = ts.get()[actor]
                tehai = list(hand_state.tehai)
                tsumo = hand_state.tsumo
                full_hand = sort_hand(tehai + ([tsumo] if tsumo is not None else []))
                dora_count_in_hand = _count_dora_in_tiles(
                    tehai + ([tsumo] if tsumo is not None else []),
                    actual_doras,
                )
                actor_fuuro_count = len(hand_state.fuuros)
                actor_fuuro_types = _get_fuuro_types(hand_state.fuuros)
                actor_wind: str | None = ks.wind(actor)
            else:
                full_hand = []
                dora_count_in_hand = 0
                actor_fuuro_count = 0
                actor_fuuro_types = []
                actor_wind = None

            kawas = kws.get_kawas()
            all_kawa_lengths = [len(k.sutehai) for k in kawas]

            riichi_player_ids = {rp.player_id for rp in ks.riichi_players}
            riichi_bitmask = sum(1 << pid for pid in riichi_player_ids)
            ipatsu_bitmask = sum(1 << rp.player_id for rp in ks.riichi_players if rp.is_ipatsu)
            actor_in_riichi = bool(actor is not None and actor in riichi_player_ids)

            actor_riichi_index: int | None = None
            if actor is not None and kawas[actor].riichi_index is not None:
                actor_riichi_index = kawas[actor].riichi_index

            is_tenchiho_actor: bool | None = ks.is_tenchiho[actor] if actor is not None else None

            target: int | None = getattr(event, "target", None)
            pai: str | None = getattr(event, "pai", None)
            if event.type in ("reach", "reach_accepted", "ryukyoku"):
                pai = None
            tsumogiri: bool | None = event.tsumogiri if event.type == "dahai" else None
            consumed: list[str] | None = None
            if event.type in ("chi", "pon", "daiminkan", "ankan", "kakan"):
                consumed = list(getattr(event, "consumed", []))

            # end_kyoku で is_double_ron_kyoku に基づいて正しい値に上書きされる
            is_double_ron = False

            outcome_hora_han: int | None = None
            outcome_hora_fu: int | None = None
            outcome_hora_yaku: list[str] = []
            outcome_hora_points: int | None = None
            outcome_hora_verified: bool = False

            if event.type == "hora":
                kyoku_hora_ctxs = hora_contexts[kyoku_seq] if kyoku_seq < len(hora_contexts) else []
                ctx = (
                    kyoku_hora_ctxs[hora_index_in_kyoku]
                    if hora_index_in_kyoku < len(kyoku_hora_ctxs)
                    else None
                )
                if _yaku_available and ctx is not None:
                    try:
                        yaku_result = evaluate_hora(ctx)
                        outcome_hora_han = yaku_result.han
                        outcome_hora_fu = yaku_result.fu
                        outcome_hora_yaku = list(yaku_result.yaku)
                        outcome_hora_points = yaku_result.hora_points
                        # ダブルロン時は end_kyoku で outcome_hora_verified を False に上書きする
                        hora_deltas = getattr(event, "deltas", None)
                        if hora_deltas is not None and actor is not None:
                            actor_delta = hora_deltas[actor]
                            outcome_hora_verified = verify_against_deltas(
                                ctx, yaku_result, actor_delta
                            )
                    except Exception:
                        _log.warning(
                            "evaluate_hora failed at game_id=%s kyoku_seq=%d hora_index=%d",
                            game_id,
                            kyoku_seq,
                            hora_index_in_kyoku,
                            exc_info=True,
                        )
                hora_index_in_kyoku += 1

            row: dict[str, Any] = {
                "game_id": game_id,
                "kyoku_seq": kyoku_seq,
                "bakaze": ks.bakaze,
                "kyoku": ks.kyoku,
                "honba": ks.honba,
                "kyotaku": ks.kyotaku,
                "oya": ks.oya,
                "junme": ks.junme,
                "event_seq": event_seq,
                "action_type": event.type,
                "actor": actor,
                "target": target,
                "pai": pai,
                "tsumogiri": tsumogiri,
                "consumed": consumed,
                "is_double_ron": is_double_ron,
                "scores": scores,
                "remaining": remaining,
                "is_haitei_hotei": is_haitei_hotei,
                "dora_markers": dora_markers,
                "dora_count_in_hand": dora_count_in_hand,
                "actor_tehai": full_hand,
                "actor_fuuro_count": actor_fuuro_count,
                "actor_fuuro_types": actor_fuuro_types,
                "all_kawa_lengths": all_kawa_lengths,
                "actor_riichi_index": actor_riichi_index,
                "riichi_bitmask": riichi_bitmask,
                "ipatsu_bitmask": ipatsu_bitmask,
                "actor_in_riichi": actor_in_riichi,
                "actor_wind": actor_wind,
                "is_chankan_rinshan": ks.is_chankan_rinshan,
                "is_tenchiho_actor": is_tenchiho_actor,
                "outcome_is_hora": False,
                "outcome_hora_winners": [],
                "outcome_deltas": [0, 0, 0, 0],
                "outcome_delta_actor": None,
                "outcome_hora_han": outcome_hora_han,
                "outcome_hora_fu": outcome_hora_fu,
                "outcome_hora_yaku": outcome_hora_yaku,
                "outcome_hora_points": outcome_hora_points,
                "outcome_hora_verified": outcome_hora_verified,
            }
            kyoku_buf.append(row)
            event_seq += 1

        state.handle(event)

    return records


_KAWA_CALL_TYPES: frozenset[str] = frozenset({"chi", "pon", "daiminkan"})


def game_to_kawa_records(
    _result: GameResult,
    events: list[Event],
    game_id: str = "",
) -> list[dict[str, Any]]:
    """打牌 1 枚 = 1 行の河牌レコードを返す。

    ``was_called`` / ``called_by`` / ``call_type`` は鳴き（chi / pon / daiminkan）のみを表す。
    ロンは含めない（ダブロン・槍槓を正しく表現できないため）。ロンされた牌は
    ``hora`` テーブルと ``(game_id, bakaze, kyoku, honba)`` で JOIN して特定する。
    """
    records: list[dict[str, Any]] = []
    kyoku_seq = -1
    state: GameState | None = None
    kyoku_key: dict[str, Any] = {}
    kawa_bufs: list[list[dict[str, Any]]] = []
    discard_seqs: list[int] = []
    is_riichi_pending: list[bool] = []
    event_seq = 0

    for event in events:
        if event.type == "start_game":
            continue

        if event.type == "start_kyoku":
            kyoku_seq += 1
            state = GameState(event)
            kyoku_key = {"bakaze": event.bakaze, "kyoku": event.kyoku, "honba": event.honba}
            kawa_bufs = [[] for _ in range(4)]
            discard_seqs = [0, 0, 0, 0]
            is_riichi_pending = [False, False, False, False]
            event_seq = 0  # kyoku ごとにリセット
            continue

        if event.type == "end_kyoku":
            if state is None:
                continue
            kws = state.kawa_state
            for pid in range(4):
                # KawaState はロンも "ron" として記録するが、kawa では鳴きのみを扱う
                naki_map: dict[int, tuple[int, str]] = {
                    ds: (caller, ctype)
                    for ds, caller, ctype in kws.get_naki_calls(pid)
                    if ctype in _KAWA_CALL_TYPES
                }
                for row in kawa_bufs[pid]:
                    ds_key = row["discard_seq"]
                    if ds_key in naki_map:
                        caller, ctype = naki_map[ds_key]
                        row["was_called"] = True
                        row["called_by"] = caller
                        row["call_type"] = ctype
            for pid in range(4):
                records.extend(kawa_bufs[pid])
            state = None
            continue

        if event.type == "end_game":
            continue

        if state is None:
            continue

        if event.type == "reach":
            is_riichi_pending[event.actor] = True

        elif event.type == "dahai":
            actor = event.actor
            is_riichi_discard = is_riichi_pending[actor]
            is_riichi_pending[actor] = False

            kawa_row: dict[str, Any] = {
                "game_id": game_id,
                "kyoku_seq": kyoku_seq,
                **kyoku_key,
                "player_id": actor,
                "discard_seq": discard_seqs[actor],
                "tile": event.pai,
                "event_seq": event_seq,
                "tsumogiri": event.tsumogiri,
                "is_riichi_discard": is_riichi_discard,
                "was_called": False,
                "called_by": None,
                "call_type": None,
            }
            kawa_bufs[actor].append(kawa_row)
            discard_seqs[actor] += 1

        state.handle(event)
        event_seq += 1

    return records


def game_to_shanten_records(
    _result: GameResult,
    events: list[Event],
    game_id: str = "",
) -> list[dict[str, Any]]:
    """打牌 1 枚 = 1 行のシャンテン数・有効牌レコードを返す。

    行のキーは ``game_to_kawa_records`` と同じ ``(game_id, kyoku_seq, player_id, discard_seq)``
    （``event_seq`` も同じ採番）で、kawa と 1 対 1 で JOIN できる。

    - ``shanten_before``: 打牌前（ツモ後・鳴き後の 3n+2 枚）。最善打牌後のシャンテン数と同じ
    - ``shanten_after`` / ``ukeire_*``: 実際の打牌後（3n+1 枚）
    - 理論枚数（``ukeire_count``）は 4 − 打牌前の自分の手牌（天鳳の牌理と同じ）
    - 見え枚数（``*_visible``）は 4 − (自分の打牌前の手牌 + 全員の河・副露 + ドラ表示牌)
    - ``best_*``: シャンテン数を落とさない打牌の中で理論枚数が最大のもの。チー・ポン直後は
      食い替え禁止牌を候補から除く。リーチ後の打牌（宣言牌を除く）は選択の余地がないので null
    - ``shanten_haipai``: 配牌 13 枚のシャンテン数（その局のそのプレイヤーの全行に同じ値）
    """
    records: list[dict[str, Any]] = []
    kyoku_seq = -1
    state: GameState | None = None
    kyoku_key: dict[str, Any] = {}
    event_seq = 0
    discard_seqs = [0, 0, 0, 0]
    haipai_shanten = [0, 0, 0, 0]
    riichi_pending = [False] * 4
    in_riichi = [False] * 4
    forbidden: list[set[int]] = [set() for _ in range(4)]
    # 全員から見えている牌（河・副露・ドラ表示牌）。各自の手牌は打牌時に足す
    visible = [0] * NUM_KINDS

    for event in events:
        if event.type in ("start_game", "end_game"):
            continue

        if event.type == "start_kyoku":
            kyoku_seq += 1
            state = GameState(event)
            kyoku_key = {"bakaze": event.bakaze, "kyoku": event.kyoku, "honba": event.honba}
            event_seq = 0
            discard_seqs = [0, 0, 0, 0]
            haipai_shanten = [shanten_counts(to_counts(t)) for t in event.tehais]
            riichi_pending = [False] * 4
            in_riichi = [False] * 4
            forbidden = [set() for _ in range(4)]
            visible = [0] * NUM_KINDS
            visible[tile_kind(event.dora_marker)] += 1
            continue

        if event.type == "end_kyoku":
            state = None
            continue

        if state is None:
            continue

        if event.type == "reach":
            riichi_pending[event.actor] = True

        elif event.type == "dora":
            visible[tile_kind(event.dora_marker)] += 1

        elif event.type in ("chi", "pon", "daiminkan", "ankan"):
            for t in event.consumed:
                visible[tile_kind(t)] += 1
            if event.type in ("chi", "pon"):
                forbidden[event.actor] = kuikae_forbidden(event.pai, event.consumed, event.type)

        elif event.type == "kakan":
            visible[tile_kind(event.pai)] += 1

        elif event.type == "dahai":
            actor = event.actor
            hand = state.tehai_state.get()[actor]
            before = to_counts(
                list(hand.tehai) + ([hand.tsumo] if hand.tsumo is not None else [])
            )
            seen_visible = [v + h for v, h in zip(visible, before, strict=True)]
            shanten_before = shanten_counts(before)
            actual_kind = tile_kind(event.pai)
            after = list(before)
            after[actual_kind] -= 1
            actual = ukeire_counts(after, before, seen_visible)

            is_riichi_discard = riichi_pending[actor]
            best_count: int | None = None
            best_count_visible: int | None = None
            best_discards: list[str] | None = None
            if not in_riichi[actor]:
                # シャンテン数を保つ打牌のみ評価（食い替え禁止牌は除く。全て禁止なら制限なし）
                keep = evaluate_discards(
                    before, seen_visible, forbidden[actor], keep_shanten_only=True
                ) or evaluate_discards(before, seen_visible, keep_shanten_only=True)
                best_count = max(e.ukeire.count for e in keep)
                best_count_visible = max(e.ukeire.count_visible or 0 for e in keep)
                best_discards = [KIND_TILES[e.kind] for e in keep if e.ukeire.count == best_count]

            records.append(
                {
                    "game_id": game_id,
                    "kyoku_seq": kyoku_seq,
                    **kyoku_key,
                    "player_id": actor,
                    "discard_seq": discard_seqs[actor],
                    "event_seq": event_seq,
                    "tile": event.pai,
                    "is_riichi_discard": is_riichi_discard,
                    "in_riichi": in_riichi[actor],
                    "shanten_haipai": haipai_shanten[actor],
                    "shanten_before": shanten_before,
                    "shanten_after": actual.shanten,
                    "ukeire_tiles": actual.tiles,
                    "ukeire_kinds": len(actual.kinds),
                    "ukeire_count": actual.count,
                    "ukeire_count_visible": actual.count_visible,
                    "best_ukeire_count": best_count,
                    "best_ukeire_count_visible": best_count_visible,
                    "best_ukeire_discards": best_discards,
                }
            )

            visible[tile_kind(event.pai)] += 1
            discard_seqs[actor] += 1
            forbidden[actor] = set()
            if is_riichi_discard:
                riichi_pending[actor] = False
                in_riichi[actor] = True

        state.handle(event)
        event_seq += 1

    return records
