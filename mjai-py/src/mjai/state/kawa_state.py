from dataclasses import dataclass, field

from mjai.types.common import PlayerID
from mjai.types.events import (
    Chi,
    Dahai,
    Daiminkan,
    Event,
    Hora,
    Pon,
    Reach,
    ReachAccepted,
    Tsumo,
)
from mjai.types.tiles import Tile


@dataclass
class Kawa:
    sutehai: list[Tile] = field(default_factory=list)
    naki_index: list[int] = field(default_factory=list)
    riichi_index: int | None = None


class KawaState:
    def __init__(self) -> None:
        self._kawas: list[Kawa] = [Kawa() for _ in range(4)]
        self._remaining: int = 70
        self._is_haitei_hotei: bool = False
        self._riichi_called: PlayerID | None = None
        self._naki_calls: list[list[tuple[int, int, str]]] = [[] for _ in range(4)]

    def handle(self, event: Event) -> None:
        if isinstance(event, (Dahai)):
            self._kawas[event.actor].sutehai.append(event.pai)
            if self._riichi_called is not None:
                self._kawas[event.actor].riichi_index = len(self._kawas[event.actor].sutehai) - 1
            self._riichi_called = None

        elif isinstance(event, Tsumo):
            self._remaining -= 1

        elif isinstance(event, (Chi, Daiminkan, Pon)):
            target = event.target
            discard_seq = len(self._kawas[target].sutehai) - 1
            self._kawas[target].naki_index.append(discard_seq)
            self._naki_calls[target].append((discard_seq, event.actor, event.type))

        elif isinstance(event, Hora) and event.target != event.actor:
            target = event.target
            discard_seq = len(self._kawas[target].sutehai) - 1
            self._naki_calls[target].append((discard_seq, event.actor, "ron"))

        elif isinstance(event, Reach):
            self._riichi_called = event.actor

        elif isinstance(event, ReachAccepted):
            self._riichi_called = None

        if self._remaining == 0:
            self._is_haitei_hotei = True

    def get_kawas(self) -> list[Kawa]:
        return self._kawas

    def get_naki_calls(self, player_id: int) -> list[tuple[int, int, str]]:
        return self._naki_calls[player_id]

    @property
    def riichi_called(self) -> int | None:
        return self._riichi_called

    @property
    def remaining(self) -> int:
        return self._remaining

    @property
    def is_haitei_hotei(self) -> bool:
        return self._is_haitei_hotei
