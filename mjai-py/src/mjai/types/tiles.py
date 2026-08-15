from typing import Literal, get_args

type Manzu = Literal["1m", "2m", "3m", "4m", "5m", "6m", "7m", "8m", "9m", "5mr"]
type Pinzu = Literal["1p", "2p", "3p", "4p", "5p", "6p", "7p", "8p", "9p", "5pr"]
type Souzu = Literal["1s", "2s", "3s", "4s", "5s", "6s", "7s", "8s", "9s", "5sr"]
type Wind = Literal["E", "S", "W", "N"]
type Dragon = Literal["P", "F", "C"]

type Tile = Manzu | Pinzu | Souzu | Wind | Dragon

VALID_TILES: frozenset[str] = frozenset(
    value for alias in (Manzu, Pinzu, Souzu, Wind, Dragon) for value in get_args(alias.__value__)
)
