from typing import Annotated, Literal

from pydantic import BaseModel, Field

from .common import BaKaze, PlayerID
from .tiles import Tile


class StartGame(BaseModel):
    type: Literal["start_game"]
    names: tuple[str, str, str, str]
    kyoku_first: PlayerID = Field(alias="kyokuFirst")
    aka_flag: bool = Field(alias="akaFlag")

    model_config = {"populate_by_name": True}


InitTehai = Annotated[tuple[Tile, ...], Field(min_length=13, max_length=13)]


class StartKyoku(BaseModel):
    type: Literal["start_kyoku"]
    bakaze: BaKaze
    dora_marker: Tile = Field(alias="doraMarker")
    kyoku: Annotated[int, Field(ge=1, le=4)]
    honba: Annotated[int, Field(ge=0)]
    kyotaku: Annotated[int, Field(ge=0)]
    oya: PlayerID
    scores: tuple[int, int, int, int]
    tehais: tuple[InitTehai, InitTehai, InitTehai, InitTehai]

    model_config = {"populate_by_name": True}


class Tsumo(BaseModel):
    type: Literal["tsumo"]
    actor: PlayerID
    pai: Tile


class Dahai(BaseModel):
    type: Literal["dahai"]
    actor: PlayerID
    pai: Tile
    tsumogiri: bool


class Chi(BaseModel):
    type: Literal["chi"]
    actor: PlayerID
    target: PlayerID
    pai: Tile
    consumed: tuple[Tile, Tile]


class Pon(BaseModel):
    type: Literal["pon"]
    actor: PlayerID
    target: PlayerID
    pai: Tile
    consumed: tuple[Tile, Tile]


class Daiminkan(BaseModel):
    type: Literal["daiminkan"]
    actor: PlayerID
    target: PlayerID
    pai: Tile
    consumed: tuple[Tile, Tile, Tile]


class Kakan(BaseModel):
    type: Literal["kakan"]
    actor: PlayerID
    pai: Tile
    consumed: tuple[Tile, Tile, Tile]


class Ankan(BaseModel):
    type: Literal["ankan"]
    actor: PlayerID
    consumed: tuple[Tile, Tile, Tile, Tile]


class Dora(BaseModel):
    type: Literal["dora"]
    dora_marker: Tile = Field(alias="doraMarker")

    model_config = {"populate_by_name": True}


class Reach(BaseModel):
    type: Literal["reach"]
    actor: PlayerID


class ReachAccepted(BaseModel):
    type: Literal["reach_accepted"]
    actor: PlayerID


class Hora(BaseModel):
    type: Literal["hora"]
    actor: PlayerID
    target: PlayerID
    deltas: tuple[int, int, int, int]
    ura_markers: list[Tile] = Field(alias="uraMarkers")

    model_config = {"populate_by_name": True}


class Ryukyoku(BaseModel):
    type: Literal["ryukyoku"]
    deltas: tuple[int, int, int, int]


class EndKyoku(BaseModel):
    type: Literal["end_kyoku"]


class EndGame(BaseModel):
    type: Literal["end_game"]


Event = Annotated[
    StartGame
    | StartKyoku
    | Tsumo
    | Dahai
    | Chi
    | Pon
    | Daiminkan
    | Kakan
    | Ankan
    | Dora
    | Reach
    | ReachAccepted
    | Hora
    | Ryukyoku
    | EndKyoku
    | EndGame,
    Field(discriminator="type"),
]
