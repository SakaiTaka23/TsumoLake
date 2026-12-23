from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

from mjai.replay import GameReplay
from mjai.state.dora_state import calc_actual_dora
from mjai.state.game_state import GameState
from mjai.state.tehai_state import sort_hand
from mjai.types import Ankan, KakanFuuro

from dagster_pipeline import wait_core
from dagster_pipeline.observers import KyokuStats
from dagster_pipeline.shanten import (
    KIND_TILES,
    NUM_KINDS,
    evaluate_discards,
    kuikae_forbidden,
    shanten_counts,
    tile_kind,
    to_counts,
    ukeire_counts,
)
from dagster_pipeline.yaku.conditions import HoraContext
from dagster_pipeline.yaku import evaluate_hora, to_hora_context, verify_against_deltas

if TYPE_CHECKING:
    from mjai.replay import HoraEvent
    from mjai.types.events import Event
    from mjai.types.internal import Fuuro

    from dagster_pipeline.processor import GameResult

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
                "kyoku_seq": kyoku.kyoku_seq,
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


def game_to_hora_records(
    result: GameResult, events: list[Event] | None = None
) -> list[dict[str, Any]]:
    """1和了 = 1 行のレコードを返す。

    ``events`` があれば再生して役・待ち・和了時手牌を付ける。``None`` のときは
    ``result`` の情報だけ（評価列は空）。
    """
    records: list[dict[str, Any]] = []
    if events is None:
        for kyoku in result.kyoku_results:
            for hora_seq, hora in enumerate(kyoku.hora_list):
                records.append(
                    _hora_record(
                        kyoku.bakaze,
                        kyoku.kyoku,
                        kyoku.honba,
                        hora.actor,
                        hora.target,
                        hora.is_ron,
                        hora.hora_tile,
                        hora.deltas,
                        hora.ura_dora,
                        kyoku_seq=kyoku.kyoku_seq,
                        hora_seq=hora_seq,
                    )
                )
        return records

    for kyoku in GameReplay(events):
        kyoku.play()
        # end_kyoku で閉じなかった局（途中で打ち切られた局）は process_game と同じく除く
        if not kyoku.ended:
            continue
        start = kyoku.start
        is_double_ron = len(kyoku.horas) > 1
        for hora in kyoku.horas:
            records.append(
                _hora_record(
                    start.bakaze,
                    start.kyoku,
                    start.honba,
                    hora.actor,
                    hora.target,
                    not hora.is_tsumo,
                    hora.hora_tile,
                    hora.deltas,
                    hora.event.ura_markers,
                    hora,
                    is_double_ron,
                    kyoku.kyoku_seq,
                    hora.index,
                )
            )
    return records


def _hora_record(
    bakaze: str,
    kyoku: int,
    honba: int,
    actor: int,
    target: int,
    is_ron: bool,
    hora_tile: str,
    deltas: tuple[int, int, int, int],
    ura_dora: list[str],
    hora: HoraEvent | None = None,
    is_double_ron: bool = False,
    kyoku_seq: int = -1,
    hora_seq: int = 0,
) -> dict[str, Any]:
    outcome_hora_han: int | None = None
    outcome_hora_fu: int | None = None
    outcome_hora_yaku: list[str] = []
    outcome_hora_points: int | None = None
    # None=未検証（ダブロン・評価未実施）、True=役計算が天鳳の得点と一致、False=不一致
    outcome_hora_verified: bool | None = None
    dora_count: int | None = None
    aka_count: int | None = None
    ura_count: int | None = None
    hora_hand: list[str] = []
    wait_tiles: list[str] = []
    wait_type: str | None = None

    if hora is not None:
        hora_hand = sort_hand(hora.hand_with_hora)
        fuuro_count = len(hora.fuuros)
        tenpai = wait_core.remove_winning_tile(hora_hand, hora_tile)
        wait_tiles = wait_core.waits(tenpai, fuuro_count)
        wait_type = wait_core.classify_wait(tenpai, fuuro_count, hora_tile)

        ctx = to_hora_context(hora)
        dora_count, aka_count, ura_count = count_dora_aka_ura(ctx)
        try:
            yaku_result = evaluate_hora(ctx)
            outcome_hora_han = yaku_result.han
            outcome_hora_fu = yaku_result.fu
            outcome_hora_yaku = list(yaku_result.yaku)
            outcome_hora_points = yaku_result.hora_points
            if not is_double_ron and yaku_result.error is None:
                outcome_hora_verified = verify_against_deltas(ctx, yaku_result, deltas[actor])
        except Exception:
            _log.warning(
                "evaluate_hora failed at kyoku_seq=%d hora_idx=%d",
                kyoku_seq,
                hora.index,
                exc_info=True,
            )

    return {
        "kyoku_seq": kyoku_seq,
        "hora_seq": hora_seq,
        "bakaze": bakaze,
        "kyoku": kyoku,
        "honba": honba,
        "actor": actor,
        "target": target,
        "is_ron": is_ron,
        "hora_tile": hora_tile,
        "deltas": list(deltas),
        "ura_dora": list(ura_dora),
        "outcome_hora_han": outcome_hora_han,
        "outcome_hora_fu": outcome_hora_fu,
        "outcome_hora_yaku": outcome_hora_yaku,
        "outcome_hora_points": outcome_hora_points,
        "outcome_hora_verified": outcome_hora_verified,
        "dora_count": dora_count,
        "aka_count": aka_count,
        "ura_count": ura_count,
        "hora_hand": hora_hand,
        "wait_tiles": wait_tiles,
        "wait_type": wait_type,
    }


def _fuuro_tiles(fuuro: Fuuro) -> list[str]:
    """副露に含まれる全牌（加槓は元のポンの牌も含む）。"""
    if isinstance(fuuro, KakanFuuro):
        return [*fuuro.pon_consumed, fuuro.pon_pai, fuuro.pai]
    if isinstance(fuuro, Ankan):
        return list(fuuro.consumed)
    return [*fuuro.consumed, fuuro.pai]


def count_dora_aka_ura(ctx: HoraContext) -> tuple[int, int, int]:
    """和了形の (ドラ枚数, 赤ドラ枚数, 裏ドラ枚数) を数える。

    手牌（和了牌を含む）と副露の全牌を対象に、``ctx.dora_markers`` の次牌（カンドラを含む。
    表示牌が複数あれば表示牌ごとに加算）、赤五（``5mr`` 等）、``ctx.ura_markers`` の次牌を数える。
    赤五が実ドラでもある場合は dora_count と aka_count の両方に入る（役リストの「ドラ」「赤ドラ」の
    両方に載る扱いと同じ）。立直していなければ ``ura_markers`` が空なので裏ドラは 0。
    役計算の成否（no_win_shape など）には依存しない。
    """
    tiles = [*ctx.tehai, ctx.hora_tile]
    for f in ctx.fuuros:
        tiles.extend(_fuuro_tiles(f))
    plain = [t[:-1] if t.endswith("r") else t for t in tiles]
    aka = sum(1 for t in tiles if t.endswith("r"))
    dora = sum(plain.count(calc_actual_dora(m)) for m in ctx.dora_markers)
    ura = sum(plain.count(calc_actual_dora(m)) for m in ctx.ura_markers)
    return dora, aka, ura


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


def game_to_dahai_records(events: list[Event], game_id: str = "") -> list[dict[str, Any]]:
    """1打牌1行のレコードリストを返す。"""
    records: list[dict[str, Any]] = []

    for kyoku in GameReplay(events):
        row_buf: list[dict[str, Any]] = []
        stats = KyokuStats()
        # riichi_pending: リーチ宣言後の次の dahai を is_riichi_discard=True にするフラグ
        riichi_pending = False

        for step in stats.watch(kyoku):
            event = step.event
            if event.type == "reach":
                riichi_pending = True
            elif event.type == "dahai":
                is_riichi_discard = riichi_pending
                riichi_pending = False
                row_buf.append(
                    _dahai_row(step.state, event, game_id, kyoku.kyoku_seq, is_riichi_discard)
                )

        # end_kyoku で閉じなかった局は出力しない
        if not kyoku.ended:
            continue

        # アウトカム: 各打牌について outcome_tile_was_called / outcome_tile_called_by を解決
        for row in row_buf:
            actor = row.pop("_actor")
            discard_seq = row.pop("_discard_seq")
            for seq, caller, _call_type in stats.naki_calls[actor]:
                if seq == discard_seq:
                    row["outcome_tile_was_called"] = True
                    row["outcome_tile_called_by"] = caller
                    break
        records.extend(row_buf)

    return records


def _dahai_row(
    state: GameState, event: Any, game_id: str, kyoku_seq: int, is_riichi_discard: bool
) -> dict[str, Any]:
    """dahai を処理する前の ``state`` から 1 打牌ぶんの行を作る（アウトカム列は未解決）。"""
    actor = event.actor
    pai = event.pai

    scores = list(state.score_state.get())
    actual_doras = state.dora_state.get_actual_dora()
    hand = state.tehai_state.get()[actor]
    kawas = state.kawa_state.get_kawas()

    # tehai_before: ツモ牌があれば手牌に加える
    tsumo_tile: str | None = hand.tsumo
    tehai_before = sort_hand(list(hand.tehai) + ([hand.tsumo] if hand.tsumo is not None else []))

    tehai_after_list = list(tehai_before)
    try:
        tehai_after_list.remove(pai)
    except ValueError:
        pass

    return {
        "game_id": game_id,
        "kyoku_seq": kyoku_seq,
        "actor": actor,
        "pai": pai,
        "tsumogiri": event.tsumogiri,
        "tsumo_tile": tsumo_tile,
        "tehai_before": tehai_before,
        "tehai_after": sort_hand(tehai_after_list),
        "score_actor": scores[actor],
        "score_max_opponent": max(scores[i] for i in range(4) if i != actor),
        "dora_count_in_discard": 1 if _is_dora(pai, actual_doras) else 0,
        "is_riichi_discard": is_riichi_discard,
        "kawa_lengths": [len(k.sutehai) for k in kawas],
        # アウトカム: end_kyoku 後に解決
        "outcome_tile_was_called": False,
        "outcome_tile_called_by": None,
        # buf meta (解決時に参照。出力前に除く)。handle 前の sutehai 長 = この打牌の discard_seq
        "_actor": actor,
        "_discard_seq": len(kawas[actor].sutehai),
    }


def _get_fuuro_types(fuuros: list[Any]) -> list[str]:
    return [f.type for f in fuuros]


def game_to_action_records(
    events: list[Event],
    game_id: str = "",
) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []

    for kyoku in GameReplay(events):
        kyoku_seq = kyoku.kyoku_seq
        kyoku_buf: list[dict[str, Any]] = []
        event_seq = 0
        stats = KyokuStats()

        for step in stats.watch(kyoku):
            event = step.event
            if event.type not in _ACTION_TYPES:
                continue
            state = step.state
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
            ipatsu_bitmask = sum(1 << rp.player_id for rp in ks.riichi_players if rp.is_ippatsu)
            actor_in_riichi = bool(actor is not None and actor in riichi_player_ids)

            actor_riichi_index: int | None = None
            if actor is not None and stats.riichi_index[actor] is not None:
                actor_riichi_index = stats.riichi_index[actor]

            is_tenchiho_actor: bool | None = ks.is_tenchiho[actor] if actor is not None else None
            # actor 自身の打牌済み回数（このイベント処理前）+ 1。actor なしのイベントは None
            actor_junme: int | None = (
                all_kawa_lengths[actor] + 1 if actor is not None else None
            )

            target: int | None = getattr(event, "target", None)
            pai: str | None = getattr(event, "pai", None)
            if event.type in ("reach", "reach_accepted", "ryukyoku"):
                pai = None
            tsumogiri: bool | None = event.tsumogiri if event.type == "dahai" else None
            consumed: list[str] | None = None
            if event.type in ("chi", "pon", "daiminkan", "ankan", "kakan"):
                consumed = list(getattr(event, "consumed", []))

            is_double_ron = False

            outcome_hora_han: int | None = None
            outcome_hora_fu: int | None = None
            outcome_hora_yaku: list[str] = []
            outcome_hora_points: int | None = None
            # None=未検証（hora 以外の行・ダブロン・評価失敗）、True/False=検証結果
            outcome_hora_verified: bool | None = None

            hora = step.hora
            if hora is not None:
                ctx = to_hora_context(hora)
                try:
                    yaku_result = evaluate_hora(ctx)
                    outcome_hora_han = yaku_result.han
                    outcome_hora_fu = yaku_result.fu
                    outcome_hora_yaku = list(yaku_result.yaku)
                    outcome_hora_points = yaku_result.hora_points
                    # ダブルロン時は局終了時に outcome_hora_verified を None に上書きする
                    if yaku_result.error is None:
                        outcome_hora_verified = verify_against_deltas(
                            ctx, yaku_result, hora.deltas[hora.actor]
                        )
                except Exception:
                    _log.warning(
                        "evaluate_hora failed at game_id=%s kyoku_seq=%d hora_index=%d",
                        game_id,
                        kyoku_seq,
                        hora.index,
                        exc_info=True,
                    )

            row: dict[str, Any] = {
                "game_id": game_id,
                "kyoku_seq": kyoku_seq,
                "bakaze": ks.bakaze,
                "kyoku": ks.kyoku,
                "honba": ks.honba,
                "kyotaku": ks.kyotaku,
                "oya": ks.oya,
                "oya_junme": stats.junme,
                "actor_junme": actor_junme,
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
                "is_chankan_rinshan": ks.after_kan,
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

        # end_kyoku で閉じなかった局（途中で打ち切られた局）は出力しない
        if not kyoku.ended:
            continue

        ks = kyoku.state.kyoku_state
        is_hora = len(ks.hora_players) > 0
        outcome_hora_winners = [hp.player_id for hp in ks.hora_players]
        outcome_deltas = [0, 0, 0, 0]
        if is_hora:
            for hp in ks.hora_players:
                for j in range(4):
                    outcome_deltas[j] += hp.deltas[j]
        elif kyoku.ryukyoku_deltas is not None:
            outcome_deltas = list(kyoku.ryukyoku_deltas)

        is_double_ron_kyoku = len(outcome_hora_winners) > 1
        for row in kyoku_buf:
            row["outcome_is_hora"] = is_hora
            row["outcome_hora_winners"] = list(outcome_hora_winners)
            row["outcome_deltas"] = list(outcome_deltas)
            a = row["actor"]
            row["outcome_delta_actor"] = outcome_deltas[a] if a is not None else None
            if row["action_type"] == "hora":
                row["is_double_ron"] = is_double_ron_kyoku
                # ダブルロン局では delta が分割されるため検証不能: None（未検証）に確定
                if is_double_ron_kyoku:
                    row["outcome_hora_verified"] = None

        records.extend(kyoku_buf)

    return records


_KAWA_CALL_TYPES: frozenset[str] = frozenset({"chi", "pon", "daiminkan"})


def game_to_kawa_records(
    events: list[Event],
    game_id: str = "",
) -> list[dict[str, Any]]:
    """打牌 1 枚 = 1 行の河牌レコードを返す。

    ``was_called`` / ``called_by`` / ``call_type`` は鳴き（chi / pon / daiminkan）のみを表す。
    ロンは含めない（ダブロン・槍槓を正しく表現できないため）。ロンされた牌は
    ``hora`` テーブルと ``(game_id, bakaze, kyoku, honba)`` で JOIN して特定する。
    """
    records: list[dict[str, Any]] = []

    for kyoku in GameReplay(events):
        start = kyoku.start
        kyoku_key = {"bakaze": start.bakaze, "kyoku": start.kyoku, "honba": start.honba}
        kawa_bufs: list[list[dict[str, Any]]] = [[] for _ in range(4)]
        is_riichi_pending = [False] * 4
        stats = KyokuStats()

        for step in stats.watch(kyoku):
            event = step.event
            if event.type == "reach":
                is_riichi_pending[event.actor] = True
            elif event.type == "dahai":
                actor = event.actor
                is_riichi_discard = is_riichi_pending[actor]
                is_riichi_pending[actor] = False
                kawa_bufs[actor].append(
                    {
                        "game_id": game_id,
                        "kyoku_seq": kyoku.kyoku_seq,
                        **kyoku_key,
                        "player_id": actor,
                        "discard_seq": len(kawa_bufs[actor]),
                        "tile": event.pai,
                        "event_seq": step.event_seq,
                        "tsumogiri": event.tsumogiri,
                        "is_riichi_discard": is_riichi_discard,
                        "was_called": False,
                        "called_by": None,
                        "call_type": None,
                    }
                )

        # end_kyoku で閉じなかった局は出力しない
        if not kyoku.ended:
            continue

        for pid in range(4):
            # KawaState はロンも "ron" として記録するが、kawa では鳴きのみを扱う
            naki_map: dict[int, tuple[int, str]] = {
                ds: (caller, ctype)
                for ds, caller, ctype in stats.naki_calls[pid]
                if ctype in _KAWA_CALL_TYPES
            }
            for row in kawa_bufs[pid]:
                if row["discard_seq"] in naki_map:
                    caller, ctype = naki_map[row["discard_seq"]]
                    row["was_called"] = True
                    row["called_by"] = caller
                    row["call_type"] = ctype
            records.extend(kawa_bufs[pid])

    return records


def game_to_shanten_records(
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

    for kyoku in GameReplay(events):
        start = kyoku.start
        kyoku_key = {"bakaze": start.bakaze, "kyoku": start.kyoku, "honba": start.honba}
        discard_seqs = [0, 0, 0, 0]
        haipai_shanten = [shanten_counts(to_counts(t)) for t in start.tehais]
        riichi_pending = [False] * 4
        in_riichi = [False] * 4
        forbidden: list[set[int]] = [set() for _ in range(4)]
        # 全員から見えている牌（河・副露・ドラ表示牌）。各自の手牌は打牌時に足す
        visible = [0] * NUM_KINDS
        visible[tile_kind(start.dora_marker)] += 1

        for step in kyoku:
            event = step.event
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
                hand = step.state.tehai_state.get()[actor]
                before = to_counts(
                    list(hand.tehai) + ([hand.tsumo] if hand.tsumo is not None else [])
                )
                seen_visible = [v + h for v, h in zip(visible, before, strict=True)]
                shanten_before = shanten_counts(before)
                after = list(before)
                after[tile_kind(event.pai)] -= 1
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
                    best_discards = [
                        KIND_TILES[e.kind] for e in keep if e.ukeire.count == best_count
                    ]

                records.append(
                    {
                        "game_id": game_id,
                        "kyoku_seq": kyoku.kyoku_seq,
                        **kyoku_key,
                        "player_id": actor,
                        "discard_seq": discard_seqs[actor],
                        "event_seq": step.event_seq,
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

    return records
