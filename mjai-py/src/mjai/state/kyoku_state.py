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
    is_ippatsu: bool
    is_double_riichi: bool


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
        # カン（暗槓・大明槓・加槓）の直後かどうか。カンで True、次の Dahai で False。
        # 嶺上ツモ（ツモ和了が嶺上開花）と槍槓（加槓へのロン）の判定の両方に使う。
        self.after_kan = False
        self.is_tenchiho: list[bool] = [True, True, True, True]
        self.riichi_players: list[RiichiPlayerInfo] = []
        self.hora_players: list[HoraPlayerInfo] = []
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
                    is_ippatsu=True,
                    is_double_riichi=self._pending_riichi_double.pop(event.actor, False),
                )
            )

        elif isinstance(event, (Ankan, Daiminkan, Chi, Kakan, Pon)):
            self.is_tenchiho = [False, False, False, False]
            self._is_double_riichi = [False, False, False, False]
            for rp in self.riichi_players:
                rp.is_ippatsu = False

        if isinstance(event, (Ankan, Daiminkan, Kakan)):
            self.after_kan = True

        if isinstance(event, Dahai):
            self.after_kan = False
            self.is_tenchiho[event.actor] = False
            self._is_double_riichi[event.actor] = False
            for rp in self.riichi_players:
                if rp.player_id == event.actor:
                    rp.is_ippatsu = False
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

    @property
    def last_pai(self) -> Tile:
        """直近の tsumo / dahai / kakan の牌（和了牌の決定に使う）。"""
        return self._last_pai

    def wind(self, player_id: PlayerID) -> str:
        return self._winds[(player_id - self.oya + 4) % 4]
