from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from mjai.replay import GameReplay, HoraEvent
from mjai.types.events import Event
from mjai.types.internal import Fuuro


@dataclass(frozen=True)
class HoraContext:
    """1和了ぶんの評価に必要な、riichienv 非依存の情報。"""

    actor: int
    target: int
    is_tsumo: bool
    hora_tile: str
    tehai: list[str]
    fuuros: list[Fuuro]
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


def to_hora_context(hora: HoraEvent) -> HoraContext:
    """``HoraEvent`` から和了評価用の ``HoraContext`` を作る。

    リストはコピーを持つ（``HoraEvent`` とは共有しない）。副露の要素は再生中の状態と
    共有する浅いコピーなので、``HoraContext`` を評価に使う側は副露オブジェクトを
    変更してはならない。
    """
    return HoraContext(
        actor=hora.actor,
        target=hora.target,
        is_tsumo=hora.is_tsumo,
        hora_tile=hora.hora_tile,
        tehai=list(hora.tehai),
        fuuros=list(hora.fuuros),
        dora_markers=list(hora.dora_markers),
        ura_markers=list(hora.ura_markers),
        is_riichi=hora.is_riichi,
        is_double_riichi=hora.is_double_riichi,
        is_ippatsu=hora.is_ippatsu,
        is_haitei=hora.is_haitei,
        is_houtei=hora.is_houtei,
        is_rinshan=hora.is_rinshan,
        is_chankan=hora.is_chankan,
        player_wind=hora.player_wind,
        round_wind=hora.round_wind,
        honba=hora.honba,
        kyotaku=hora.kyotaku,
        is_oya=hora.is_oya,
    )


def build_hora_contexts(events: Sequence[Event]) -> list[list[HoraContext]]:
    """イベント列を再生し、局ごとの和了評価コンテキストを構築する。"""
    contexts: list[list[HoraContext]] = []
    for kyoku in GameReplay(events):
        kyoku.play()
        contexts.append([to_hora_context(hora) for hora in kyoku.horas])
    return contexts
