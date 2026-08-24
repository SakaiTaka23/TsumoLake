from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, cast

from mjai.state.game_state import GameState
from mjai.types.events import Event, Hora


@dataclass(frozen=True)
class HoraContext:
    """1和了ぶんの評価に必要な、riichienv 非依存の情報。"""

    actor: int
    target: int
    is_tsumo: bool
    hora_tile: str
    tehai: list[str]
    fuuros: list[Any]
    dora_markers: list[str]
    ura_markers: list[str]
    is_riichi: bool
    is_double_riichi: bool
    is_ippatsu: bool
    is_haitei: bool
    is_houtei: bool
    is_rinshan: bool
    is_chankan: bool
    player_wind: str
    round_wind: str
    honba: int
    kyotaku: int
    is_oya: bool


def _riichi_flags(state: GameState, actor: int) -> tuple[bool, bool, bool]:
    for player in state.kyoku_state.riichi_players:
        if player.player_id == actor:
            return True, player.is_double_riichi, player.is_ipatsu
    return False, False, False


def _hora_tile(state: GameState, event: Hora, previous_event: Any | None, is_tsumo: bool) -> str:
    if is_tsumo:
        tile = state.tehai_state.get()[event.actor].tsumo
        if tile is not None:
            return tile

    if previous_event is not None and previous_event.type in ("dahai", "kakan"):
        return previous_event.pai
    return state.kyoku_state._last_pai


def _build_context(
    state: GameState,
    event: Hora,
    previous_event: Any | None,
    live_wall_remaining: int,
) -> HoraContext:
    is_tsumo = event.actor == event.target
    is_chankan = not is_tsumo and previous_event is not None and previous_event.type == "kakan"
    is_riichi, is_double_riichi, is_ippatsu = _riichi_flags(state, event.actor)
    hand = state.tehai_state.get()[event.actor]

    return HoraContext(
        actor=event.actor,
        target=event.target,
        is_tsumo=is_tsumo,
        hora_tile=_hora_tile(state, event, previous_event, is_tsumo),
        tehai=list(hand.tehai),
        fuuros=list(hand.fuuros),
        dora_markers=list(state.dora_state.get()),
        ura_markers=list(event.ura_markers) if is_riichi else [],
        is_riichi=is_riichi,
        is_double_riichi=is_double_riichi,
        is_ippatsu=is_ippatsu,
        is_haitei=is_tsumo and live_wall_remaining == 0,
        is_houtei=not is_tsumo and live_wall_remaining == 0,
        is_rinshan=is_tsumo and state.kyoku_state.is_chankan_rinshan,
        is_chankan=is_chankan,
        player_wind=state.kyoku_state.wind(event.actor),
        round_wind=state.kyoku_state.bakaze,
        honba=state.kyoku_state.honba,
        kyotaku=state.kyoku_state.kyotaku,
        is_oya=event.actor == state.kyoku_state.oya,
    )


def build_hora_contexts(events: Sequence[Event]) -> list[list[HoraContext]]:
    """イベント列を再生し、局ごとの和了評価コンテキストを構築する。"""
    contexts: list[list[HoraContext]] = []
    state: GameState | None = None
    previous_event: Event | None = None
    live_wall_remaining = 70
    after_kan = False

    for event in events:
        if event.type == "start_kyoku":
            state = GameState(event)
            contexts.append([])
            previous_event = event
            live_wall_remaining = 70
            after_kan = False
            continue

        if state is None:
            previous_event = event
            continue

        if event.type == "tsumo":
            if not after_kan:
                live_wall_remaining -= 1
            after_kan = False
        elif event.type in ("ankan", "daiminkan", "kakan"):
            after_kan = True

        if event.type == "hora":
            contexts[-1].append(
                _build_context(state, cast(Hora, event), previous_event, live_wall_remaining)
            )

        if event.type not in ("end_kyoku", "end_game", "start_game"):
            state.handle(event)
        previous_event = event

    return contexts
