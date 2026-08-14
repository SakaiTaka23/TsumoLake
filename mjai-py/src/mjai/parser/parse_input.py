import gzip
import json
from pathlib import Path
from typing import Annotated, Union

from pydantic import Field, TypeAdapter

from ..types.events import (
    Ankan,
    Chi,
    Dahai,
    Daiminkan,
    Dora,
    EndGame,
    EndKyoku,
    Hora,
    Kakan,
    Pon,
    Reach,
    ReachAccepted,
    Ryukyoku,
    StartGame,
    StartKyoku,
    Tsumo,
)

Event = Annotated[
    Union[
        StartGame,
        StartKyoku,
        Tsumo,
        Dahai,
        Chi,
        Pon,
        Daiminkan,
        Kakan,
        Ankan,
        Dora,
        Reach,
        ReachAccepted,
        Hora,
        Ryukyoku,
        EndKyoku,
        EndGame,
    ],
    Field(discriminator="type"),
]

_adapter: TypeAdapter[Event] = TypeAdapter(Event)


def parse_mjson_lines(text: str) -> list:
    events = []
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        data = json.loads(line)
        events.append(_adapter.validate_python(data))
    return events


def parse_mjson_gz(path: Path) -> list:
    with gzip.open(path, "rt", encoding="utf-8") as f:
        return parse_mjson_lines(f.read())
