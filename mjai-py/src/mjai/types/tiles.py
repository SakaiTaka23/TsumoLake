from typing import Literal

Manzu = Literal["1m", "2m", "3m", "4m", "5m", "6m", "7m", "8m", "9m", "5mr"]
Pinzu = Literal["1p", "2p", "3p", "4p", "5p", "6p", "7p", "8p", "9p", "5pr"]
Souzu = Literal["1s", "2s", "3s", "4s", "5s", "6s", "7s", "8s", "9s", "5sr"]
Wind = Literal["E", "S", "W", "N"]
Dragon = Literal["P", "F", "C"]

Tile = Literal[
    "1m",
    "2m",
    "3m",
    "4m",
    "5m",
    "6m",
    "7m",
    "8m",
    "9m",
    "5mr",
    "1p",
    "2p",
    "3p",
    "4p",
    "5p",
    "6p",
    "7p",
    "8p",
    "9p",
    "5pr",
    "1s",
    "2s",
    "3s",
    "4s",
    "5s",
    "6s",
    "7s",
    "8s",
    "9s",
    "5sr",
    "E",
    "S",
    "W",
    "N",
    "P",
    "F",
    "C",
]

VALID_TILES: frozenset[str] = frozenset(Tile.__args__)  # type: ignore[attr-defined]
