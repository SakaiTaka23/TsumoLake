from dataclasses import dataclass

from mjai.types.common import PlayerID
from mjai.types.events import (
    Ankan,
    Chi,
    Dahai,
    Daiminkan,
    Event,
    Hora,
    Kakan,
    Pon,
    Reach,
    ReachAccepted,
    StartKyoku,
    Tsumo,
)
from mjai.types.tiles import Tile


@dataclass
class RiichiPlayerInfo:
    player_id: PlayerID
    is_ipatsu: bool
    is_double_riichi: bool
    junme: int = 0


@dataclass
class HoraPlayerInfo:
    player_id: PlayerID
    target_player_id: PlayerID
    is_ron: bool
    hora_tile: Tile
    ura_dora: list[Tile]
    deltas: tuple[int, int, int, int]


class KyokuState:
    def __init__(self, start: StartKyoku) -> None:
        self.kyoku = start.kyoku
        self.honba = start.honba
        self.kyotaku = start.kyotaku
        self.bakaze = start.bakaze
        self.oya = start.oya
        self.is_chankan_rinshan = False
        self.is_tenchiho: list[bool] = [True, True, True, True]
        self.riichi_players: list[RiichiPlayerInfo] = []
        self.hora_players: list[HoraPlayerInfo] = []
        self.junme = 0
        self.kan_count: int = 0
        self._is_double_riichi: list[bool] = [True, True, True, True]
        self._pending_riichi_double: dict[PlayerID, bool] = {}
        self._last_pai: Tile = "1m"
        self._winds: list[str] = ["E", "S", "W", "N"]

    def handle(self, event: Event) -> None:
        if isinstance(event, Reach):
            # Snapshot before the following dahai clears _is_double_riichi[actor]
            self._pending_riichi_double[event.actor] = self._is_double_riichi[event.actor]

        elif isinstance(event, ReachAccepted):
            self.kyotaku += 1
            self.riichi_players.append(
                RiichiPlayerInfo(
                    player_id=event.actor,
                    is_ipatsu=True,
                    is_double_riichi=self._pending_riichi_double.pop(event.actor, False),
                    junme=self.junme,
                )
            )

        elif isinstance(event, (Ankan, Daiminkan, Chi, Kakan, Pon)):
            self.is_tenchiho = [False, False, False, False]
            self._is_double_riichi = [False, False, False, False]
            for rp in self.riichi_players:
                rp.is_ipatsu = False

        elif isinstance(event, Dahai) and event.actor == self.oya:
            self.junme += 1

        if isinstance(event, (Ankan, Daiminkan, Kakan)):
            self.is_chankan_rinshan = True
            self.kan_count += 1

        if isinstance(event, Dahai):
            self.is_chankan_rinshan = False
            self.is_tenchiho[event.actor] = False
            self._is_double_riichi[event.actor] = False
            for rp in self.riichi_players:
                if rp.player_id == event.actor:
                    rp.is_ipatsu = False
            self._last_pai = event.pai

        if isinstance(event, Tsumo):
            self._last_pai = event.pai

        if isinstance(event, Kakan):
            self._last_pai = event.pai

        if isinstance(event, Hora):
            self.hora_players.append(
                HoraPlayerInfo(
                    player_id=event.actor,
                    target_player_id=event.target,
                    is_ron=event.target != event.actor,
                    hora_tile=self._last_pai,
                    ura_dora=list(event.ura_markers),
                    deltas=event.deltas,
                )
            )

    def wind(self, player_id: PlayerID) -> str:
        return self._winds[(player_id - self.oya + 4) % 4]
