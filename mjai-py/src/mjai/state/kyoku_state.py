from dataclasses import dataclass

from mjai.types.common import PlayerID
from mjai.types.events import Event, StartKyoku
from mjai.types.tiles import Tile


@dataclass
class ReachPlayerInfo:
    player_id: PlayerID
    is_ipatsu: bool
    is_double_reach: bool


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
        self.reach_players: list[ReachPlayerInfo] = []
        self.hora_players: list[HoraPlayerInfo] = []
        self.junme = 0
        self.kan_count: int = 0
        self._is_double_reach: list[bool] = [True, True, True, True]
        self._last_pai: Tile = "1m"
        self._winds: list[str] = ["E", "S", "W", "N"]

    def handle(self, event: Event) -> None:
        if event.type == "reach_accepted":
            self.kyotaku += 1
            self.reach_players.append(
                ReachPlayerInfo(
                    player_id=event.actor,
                    is_ipatsu=True,
                    is_double_reach=self._is_double_reach[event.actor],
                )
            )

        elif event.type in ("ankan", "daiminkan", "chi", "kakan", "pon"):
            self.is_tenchiho = [False, False, False, False]
            self._is_double_reach = [False, False, False, False]
            for rp in self.reach_players:
                rp.is_ipatsu = False

        elif event.type == "dahai" and event.actor == self.oya:
            self.junme += 1

        if event.type in ("ankan", "daiminkan", "kakan"):
            self.is_chankan_rinshan = True
            self.kan_count += 1

        if event.type == "dahai":
            self.is_chankan_rinshan = False
            self.is_tenchiho[event.actor] = False
            self._is_double_reach[event.actor] = False
            for rp in self.reach_players:
                if rp.player_id == event.actor:
                    rp.is_ipatsu = False
            self._last_pai = event.pai

        if event.type == "tsumo":
            self._last_pai = event.pai

        if event.type == "kakan":
            self._last_pai = event.pai

        if event.type == "hora":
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
