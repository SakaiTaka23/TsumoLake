from typing import Annotated, Literal

from pydantic import Field

PlayerID = Annotated[int, Field(ge=0, le=3)]
Wind = Literal["E", "S", "W", "N"]
Dragon = Literal["P", "F", "C"]
BaKaze = Literal["E", "S", "W"]
