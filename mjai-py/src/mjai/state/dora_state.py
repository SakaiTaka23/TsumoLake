from mjai.types.events import Dora, Event, StartKyoku
from mjai.types.tiles import VALID_TILES, Tile


def calc_actual_dora(tile: Tile) -> Tile:
    if tile not in VALID_TILES:
        raise ValueError(f"invalid dora indicator: {tile!r}")
    for suit in ("m", "p", "s"):
        if tile.endswith(suit):
            num_str = tile[:-1]
            if num_str.isdigit():
                num = int(num_str)
                next_num = 1 if num == 9 else num + 1
                return f"{next_num}{suit}"  # type: ignore[return-value]

    winds: list[Tile] = ["E", "S", "W", "N"]
    if tile in winds:
        return winds[(winds.index(tile) + 1) % 4]

    dragons: list[Tile] = ["P", "F", "C"]
    if tile in dragons:
        return dragons[(dragons.index(tile) + 1) % 3]

    # red fives
    if tile == "5mr":
        return "6m"
    if tile == "5pr":
        return "6p"
    if tile == "5sr":
        return "6s"

    raise ValueError(f"invalid dora indicator: {tile!r}")


class DoraState:
    def __init__(self, start: StartKyoku) -> None:
        self._dora_markers: list[Tile] = [start.dora_marker]
        self._actual_doras: list[Tile] = [calc_actual_dora(start.dora_marker)]

    def handle(self, event: Event) -> None:
        if isinstance(event, Dora):
            self._dora_markers.append(event.dora_marker)
            self._actual_doras.append(calc_actual_dora(event.dora_marker))

    def get(self) -> list[Tile]:
        return list(self._dora_markers)

    def get_actual_dora(self) -> list[Tile]:
        return list(self._actual_doras)
