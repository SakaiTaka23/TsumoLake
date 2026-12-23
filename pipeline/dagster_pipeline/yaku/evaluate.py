from __future__ import annotations

import asyncio
from dataclasses import dataclass, field

from mjai.types import Ankan, Chi, Daiminkan, Fuuro, Kakan, KakanFuuro, Pon
from riichienv import Meld, MeldType, Wind, calculate_score
from riichienv.hand import Conditions, HandEvaluator

from dagster_pipeline.yaku.conditions import HoraContext
from dagster_pipeline.yaku.tiles136 import TilePool

_WIND_TO_ENUM = {
    "E": Wind.East,
    "S": Wind.South,
    "W": Wind.West,
    "N": Wind.North,
}


@dataclass(frozen=True)
class YakuResult:
    han: int | None
    fu: int | None
    yaku: list[str] = field(default_factory=list)
    hora_points: int | None = None
    verified: bool = False
    is_yakuman: bool = False
    error: str | None = None


def _build_melds(fuuros: list[Fuuro], pool: TilePool) -> list[Meld]:
    melds: list[Meld] = []
    for f in fuuros:
        actor = f.actor
        match f:
            case Chi():
                pai_tids = pool.take_many([*f.consumed, f.pai])
                melds.append(Meld(MeldType.Chi, sorted(pai_tids), True, actor))
            case Pon():
                pai_tids = pool.take_many([*f.consumed, f.pai])
                melds.append(Meld(MeldType.Pon, sorted(pai_tids), True, actor))
            case Daiminkan():
                pai_tids = pool.take_many([*f.consumed, f.pai])
                melds.append(Meld(MeldType.Daiminkan, sorted(pai_tids), True, actor))
            case Ankan():
                pai_tids = pool.take_many(list(f.consumed))
                melds.append(Meld(MeldType.Ankan, sorted(pai_tids), False, actor))
            case KakanFuuro():
                # pon_consumed (2) + pon_pai (1) + kakan pai (1) = 4 tiles
                pai_tids = pool.take_many([*f.pon_consumed, f.pon_pai, f.pai])
                melds.append(Meld(MeldType.Kakan, sorted(pai_tids), True, actor))
            case Kakan():
                # Kakan event directly (source pon not found at state build time)
                pai_tids = pool.take_many([*f.consumed, f.pai])
                melds.append(Meld(MeldType.Kakan, sorted(pai_tids), True, actor))

    return melds


def evaluate_hora(ctx: HoraContext) -> YakuResult:
    try:
        pool = TilePool()
        tiles_136 = pool.take_many(ctx.tehai)
        win_tile = pool.take(ctx.hora_tile)
        # HandEvaluator expects the full hand including win tile
        tiles_136_with_win = tiles_136 + [win_tile]

        melds = _build_melds(ctx.fuuros, pool)

        fuuro_tids: list[int] = [t for meld in melds for t in meld.tiles]

        dora_indicators = pool.take_many(ctx.dora_markers)
        ura_indicators = pool.take_many(ctx.ura_markers)

        cond = Conditions(
            tsumo=ctx.is_tsumo,
            riichi=ctx.is_riichi,
            double_riichi=ctx.is_double_riichi,
            ippatsu=ctx.is_ippatsu,
            haitei=ctx.is_haitei,
            houtei=ctx.is_houtei,
            rinshan=ctx.is_rinshan,
            chankan=ctx.is_chankan,
            player_wind=_WIND_TO_ENUM[ctx.player_wind],
            round_wind=_WIND_TO_ENUM[ctx.round_wind],
            riichi_sticks=ctx.kyotaku,
            honba=ctx.honba,
        )

        # riichienv 0.4.8 の HandEvaluator.calc は、(手牌枚数 + 副露の全牌数) % 3 == 1 のとき
        # 和了牌を手牌へ「再度」追加する。カンがちょうど2つの手は 14 + 2 = 16 枚となり
        # これに該当して和了牌が二重化し no_win_shape になる。その場合のみ和了牌を除いて渡す。
        meld_tile_count = len(fuuro_tids)
        eval_tiles = (
            tiles_136
            if (len(tiles_136_with_win) + meld_tile_count) % 3 == 1
            else tiles_136_with_win
        )

        win_result = HandEvaluator(eval_tiles, melds or None).calc(
            win_tile, dora_indicators, cond, ura_indicators
        )

        if not win_result.is_win:
            return YakuResult(None, None, [], None, False, False, "no_win_shape")

        han = win_result.han
        fu = win_result.fu
        is_yakuman = bool(win_result.yakuman)
        yaku_names: list[str] = [y.name for y in win_result.yaku_list()]

        # Tenhou does not recognise double yakuman; cap at single (13 han)
        if is_yakuman and han > 13:
            han = 13

        # hora_points = 和了者が受け取る合計の素点（積み棒 honba*300・供託 kyotaku*1000 を含まない）。
        # riichienv の WinResult.tsumo_agari_* は「1人あたり支払額」（親ツモの tsumo_agari_oya は 0 か
        # 積み棒のみ）、ron_agari は積み棒込みなので使わない。calculate_score(honba=0).total は
        # ツモ（親/子）・ロン・役満いずれも合計素点になる。
        hora_points = calculate_score(_score_han(han), fu, ctx.is_oya, ctx.is_tsumo, 0).total

        return YakuResult(
            han=han,
            fu=fu,
            yaku=yaku_names,
            hora_points=hora_points,
            verified=False,
            is_yakuman=is_yakuman,
            error=None,
        )

    except (KeyboardInterrupt, SystemExit, GeneratorExit, asyncio.CancelledError):
        raise
    # PyO3 の Rust panic は pyo3_runtime.PanicException（BaseException 直下で Exception を
    # 継承しない）として上がる。この型は実在のモジュールではなく import できないため、
    # BaseException を捕捉して制御系の例外だけを再送出する。
    except BaseException as exc:  # noqa: BLE001
        return YakuResult(None, None, [], None, False, False, str(exc))


def _score_han(han: int) -> int:
    """点数計算用の翻数。天鳳は倍役満を認めないため 13 翻で頭打ちにする。

    riichienv の calculate_score は han>=26 を倍役満として扱うので、数え役満も含め上限 13 とする。
    """
    return min(han, 13)


def verify_against_deltas(ctx: HoraContext, result: YakuResult, actor_delta_gross: int) -> bool:
    if result.han is None or result.fu is None:
        return False

    try:
        observed = actor_delta_gross - 1000 * ctx.kyotaku
        score = calculate_score(
            _score_han(result.han), result.fu, ctx.is_oya, ctx.is_tsumo, ctx.honba
        )
        return score.total == observed
    except (KeyboardInterrupt, SystemExit, GeneratorExit, asyncio.CancelledError):
        raise
    except BaseException:  # noqa: BLE001 — Rust panic（evaluate_hora 参照）
        return False
