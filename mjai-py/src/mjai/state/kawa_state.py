from dataclasses import dataclass, field

from mjai.types.events import Dahai, Event, Tsumo
from mjai.types.tiles import Tile


@dataclass
class Kawa:
    sutehai: list[Tile] = field(default_factory=list)


class KawaState:
    def __init__(self) -> None:
        self._kawas: list[Kawa] = [Kawa() for _ in range(4)]
        self._remaining: int = 70
        self._is_haitei_hotei: bool = False

    def handle(self, event: Event) -> None:
        if isinstance(event, (Dahai)):
            self._kawas[event.actor].sutehai.append(event.pai)

        elif isinstance(event, Tsumo):
            self._remaining -= 1

        if self._remaining == 0:
            self._is_haitei_hotei = True

    def get_kawas(self) -> list[Kawa]:
        return self._kawas

    @property
    def remaining(self) -> int:
        return self._remaining

    @property
    def is_haitei_hotei(self) -> bool:
        return self._is_haitei_hotei
