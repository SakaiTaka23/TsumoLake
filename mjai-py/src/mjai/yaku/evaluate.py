from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

try:
    from riichienv import Meld, MeldType, Wind, calculate_score
    from riichienv.hand import Conditions, HandEvaluator

    _WIND_TO_ENUM = {
        "E": Wind.East,
        "S": Wind.South,
        "W": Wind.West,
        "N": Wind.North,
    }
    _RIICHIENV_AVAILABLE = True
except ImportError:
    _WIND_TO_ENUM = {}
    _RIICHIENV_AVAILABLE = False

from mjai.yaku.conditions import HoraContext
from mjai.yaku.tiles136 import TilePool

# 9X indicator cycling: riichienv does not wrap 9→1 within a suit.
# Tenhou treats 9m/9p/9s indicator as dora=1m/1p/1s respectively.
# group indices: 9m=8, 9p=17, 9s=26 → 1m=0, 1p=9, 1s=18
_NINE_TO_ONE_GROUP: dict[int, int] = {8: 0, 17: 9, 26: 18}


def _split_nine_indicators(
    indicators: list[int],
) -> tuple[list[int], list[int]]:
    """Split indicators into (normal, nine_suit).

    riichienv mis-cycles 9X → next group (9s→E, 9m→1p, 9p→1s) instead of
    9X → 1X within the same suit. Strip the nine-suit indicators before
    passing to riichienv and count their dora manually.
    """
    normal: list[int] = []
    nines: list[int] = []
    for ind in indicators:
        (nines if ind // 4 in _NINE_TO_ONE_GROUP else normal).append(ind)
    return normal, nines


def _count_nine_cycling_dora(all_tile_tids: list[int], nine_inds: list[int]) -> int:
    """Count 1X tiles that are dora because of a 9X indicator (suit cycling)."""
    extra = 0
    for ind in nine_inds:
        one_group = _NINE_TO_ONE_GROUP[ind // 4]
        extra += sum(1 for t in all_tile_tids if t // 4 == one_group)
    return extra


@dataclass(frozen=True)
class YakuResult:
    han: int | None
    fu: int | None
    yaku: list[str] = field(default_factory=list)
    hora_points: int | None = None
    verified: bool = False
    is_yakuman: bool = False
    error: str | None = None


def _get(obj: Any, attr: str) -> Any:
    """Attribute or dict key access for Pydantic models and plain dicts."""
    if isinstance(obj, dict):
        return obj.get(attr)
    return getattr(obj, attr, None)


def _build_melds(fuuros: list[Any], pool: TilePool) -> list[Any]:
    melds = []
    for f in fuuros:
        ftype = _get(f, "type")
        actor = _get(f, "actor")

        if ftype == "chi":
            pai_tids = pool.take_many(list(_get(f, "consumed")) + [_get(f, "pai")])
            melds.append(Meld(MeldType.Chi, sorted(pai_tids), True, actor))

        elif ftype == "pon":
            pai_tids = pool.take_many(list(_get(f, "consumed")) + [_get(f, "pai")])
            melds.append(Meld(MeldType.Pon, sorted(pai_tids), True, actor))

        elif ftype == "daiminkan":
            pai_tids = pool.take_many(list(_get(f, "consumed")) + [_get(f, "pai")])
            melds.append(Meld(MeldType.Daiminkan, sorted(pai_tids), True, actor))

        elif ftype == "ankan":
            pai_tids = pool.take_many(list(_get(f, "consumed")))
            melds.append(Meld(MeldType.Ankan, sorted(pai_tids), False, actor))

        elif ftype == "kakan":
            # KakanFuuro: pon_consumed (2) + pai (1) + kakan pai (1) = 4 tiles
            pon_consumed = _get(f, "pon_consumed")
            if pon_consumed is not None:
                all_tiles = list(pon_consumed) + [_get(f, "pon_pai"), _get(f, "pai")]
            else:
                # Kakan event directly (source pon not found at state build time)
                all_tiles = list(_get(f, "consumed")) + [_get(f, "pai")]
            pai_tids = pool.take_many(all_tiles)
            melds.append(Meld(MeldType.Kakan, sorted(pai_tids), True, actor))

    return melds


def evaluate_hora(ctx: HoraContext) -> YakuResult:
    if not _RIICHIENV_AVAILABLE:
        raise ImportError("riichienv is required for evaluate_hora")

    try:
        pool = TilePool()
        tiles_136 = pool.take_many(ctx.tehai)
        win_tile = pool.take(ctx.hora_tile)
        # HandEvaluator expects the full hand including win tile
        tiles_136_with_win = tiles_136 + [win_tile]

        melds = _build_melds(ctx.fuuros, pool)

        # all physical tile IDs in this hand (closed + fuuro) for 9→1 cycling correction
        fuuro_tids: list[int] = [t for meld in melds for t in meld.tiles]
        all_tile_tids = tiles_136_with_win + fuuro_tids

        raw_dora = pool.take_many(ctx.dora_markers)
        raw_ura = pool.take_many(ctx.ura_markers)
        dora_indicators, nine_dora = _split_nine_indicators(raw_dora)
        ura_indicators, nine_ura = _split_nine_indicators(raw_ura)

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

        win_result = HandEvaluator(tiles_136_with_win, melds or None).calc(
            win_tile, dora_indicators, cond, ura_indicators
        )

        if not win_result.is_win:
            return YakuResult(None, None, [], None, False, False, "no_win_shape")

        han = win_result.han
        fu = win_result.fu
        is_yakuman = bool(win_result.yakuman)
        yaku_names: list[str] = [y.name for y in win_result.yaku_list()]

        if not is_yakuman:
            han += _count_nine_cycling_dora(all_tile_tids, nine_dora)
            han += _count_nine_cycling_dora(all_tile_tids, nine_ura)

        # Tenhou does not recognise double yakuman; cap at single (13 han)
        if is_yakuman and han > 13:
            han = 13

        needs_recalc = han != win_result.han
        if needs_recalc:
            recalc = calculate_score(han, fu, ctx.is_oya, ctx.is_tsumo, ctx.honba)
            if ctx.is_tsumo:
                hora_points = (
                    recalc.pay_tsumo_oya if ctx.is_oya else recalc.pay_tsumo_ko
                )
            else:
                hora_points = recalc.pay_ron
        elif ctx.is_tsumo:
            hora_points = (
                win_result.tsumo_agari_oya if ctx.is_oya else win_result.tsumo_agari_ko
            )
        else:
            hora_points = win_result.ron_agari

        return YakuResult(
            han=han,
            fu=fu,
            yaku=yaku_names,
            hora_points=hora_points,
            verified=False,
            is_yakuman=is_yakuman,
            error=None,
        )

    except (KeyboardInterrupt, SystemExit):
        raise
    except BaseException as exc:  # noqa: BLE001 — catches PyO3 Rust panics
        return YakuResult(None, None, [], None, False, False, str(exc))


def verify_against_deltas(
    ctx: HoraContext, result: YakuResult, actor_delta_gross: int
) -> bool:
    if result.han is None or result.fu is None:
        return False

    try:
        observed = actor_delta_gross - 1000 * ctx.kyotaku
        score = calculate_score(
            result.han, result.fu, ctx.is_oya, ctx.is_tsumo, ctx.honba
        )
        return score.total == observed
    except (KeyboardInterrupt, SystemExit):
        raise
    except BaseException:  # noqa: BLE001
        return False
