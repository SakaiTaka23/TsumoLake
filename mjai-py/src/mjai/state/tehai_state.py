from dataclasses import dataclass, field
from typing import Any

from mjai.types.events import Event, StartKyoku
from mjai.types.internal import KakanFuuro
from mjai.types.tiles import Tile

TILE_ORDER: dict[str, int] = {
    "1m": 0,
    "2m": 1,
    "3m": 2,
    "4m": 3,
    "5m": 4,
    "5mr": 5,
    "6m": 6,
    "7m": 7,
    "8m": 8,
    "9m": 9,
    "1p": 10,
    "2p": 11,
    "3p": 12,
    "4p": 13,
    "5p": 14,
    "5pr": 15,
    "6p": 16,
    "7p": 17,
    "8p": 18,
    "9p": 19,
    "1s": 20,
    "2s": 21,
    "3s": 22,
    "4s": 23,
    "5s": 24,
    "5sr": 25,
    "6s": 26,
    "7s": 27,
    "8s": 28,
    "9s": 29,
    "E": 30,
    "S": 31,
    "W": 32,
    "N": 33,
    "P": 34,
    "F": 35,
    "C": 36,
}


def sort_hand(tiles: list[Tile]) -> list[Tile]:
    return sorted(tiles, key=lambda t: TILE_ORDER.get(t, 99))


def remove_tehai(tile: Tile, tehai: list[Tile]) -> list[Tile]:
    result = list(tehai)
    try:
        result.remove(tile)
    except ValueError:
        pass
    return result


@dataclass
class HandState:
    tehai: list[Tile]
    tsumo: Tile | None = None
    fuuros: list[Any] = field(default_factory=list)


class TehaiState:
    def __init__(self, start: StartKyoku) -> None:
        self._hands: list[HandState] = [
            HandState(tehai=sort_hand(list(start.tehais[i]))) for i in range(4)
        ]

    def handle(self, event: Event) -> None:
        if event.type == "tsumo":
            self._hands[event.actor].tsumo = event.pai

        elif event.type == "dahai":
            hand = self._hands[event.actor]
            if hand.tsumo is not None:
                hand.tehai.append(hand.tsumo)
                hand.tsumo = None
            hand.tehai = sort_hand(remove_tehai(event.pai, hand.tehai))

        elif event.type == "ankan":
            hand = self._hands[event.actor]
            if hand.tsumo is not None and hand.tsumo in event.consumed:
                hand.tehai.append(hand.tsumo)
                hand.tsumo = None
            for tile in event.consumed:
                hand.tehai = remove_tehai(tile, hand.tehai)
            hand.fuuros.append(event)

        elif event.type == "chi":
            hand = self._hands[event.actor]
            for tile in event.consumed:
                hand.tehai = remove_tehai(tile, hand.tehai)
            hand.fuuros.append(event)

        elif event.type == "daiminkan":
            hand = self._hands[event.actor]
            for tile in event.consumed:
                hand.tehai = remove_tehai(tile, hand.tehai)
            hand.fuuros.append(event)

        elif event.type == "pon":
            hand = self._hands[event.actor]
            for tile in event.consumed:
                hand.tehai = remove_tehai(tile, hand.tehai)
            hand.fuuros.append(event)

        elif event.type == "kakan":
            hand = self._hands[event.actor]
            # find the source pon fuuro and replace with kakan
            source_pon_index = next(
                (
                    i
                    for i, f in enumerate(hand.fuuros)
                    if f.type == "pon"
                    and (f.pai == event.pai or f.pai == event.consumed[0])
                ),
                None,
            )
            if hand.tsumo is not None:
                hand.tehai.append(hand.tsumo)
                hand.tehai = sort_hand(hand.tehai)
            hand.tehai = remove_tehai(event.pai, hand.tehai)
            hand.tsumo = None
            if source_pon_index is not None:
                source_pon = hand.fuuros.pop(source_pon_index)
                hand.fuuros.append(
                    KakanFuuro(
                        actor=event.actor,
                        pai=event.pai,
                        consumed=event.consumed,
                        pon_target=source_pon.target,
                        pon_pai=source_pon.pai,
                        pon_consumed=source_pon.consumed,
                    )
                )
            else:
                hand.fuuros.append(event)

    def get(self) -> list[HandState]:
        return self._hands

    def fuuros(self) -> list[list[Any]]:
        return [h.fuuros for h in self._hands]
