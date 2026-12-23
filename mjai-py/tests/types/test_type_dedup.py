import pytest
from pydantic import TypeAdapter, ValidationError

import mjai
import mjai.types
from mjai.parser import parse_input
from mjai.types import events
from mjai.types.tiles import VALID_TILES, Tile


def test_parse_input_uses_single_event_definition():
    assert parse_input.Event is events.Event
    assert mjai.types.Event is events.Event


def test_valid_tiles_unchanged():
    expected = {f"{n}{s}" for n in range(1, 10) for s in "mps"}
    expected |= {"5mr", "5pr", "5sr", "E", "S", "W", "N", "P", "F", "C"}
    assert len(VALID_TILES) == 37
    assert VALID_TILES == expected


@pytest.mark.parametrize("tile", sorted(VALID_TILES))
def test_tile_accepts_valid(tile):
    assert TypeAdapter(Tile).validate_python(tile) == tile


@pytest.mark.parametrize("tile", ["0m", "10m", "0p", "5z", "X", "e", "", "1x", "5mR", "?"])
def test_tile_rejects_invalid(tile):
    with pytest.raises(ValidationError):
        TypeAdapter(Tile).validate_python(tile)


def test_wind_dragon_exports():
    from mjai import Dragon, Wind
    from mjai.types import Dragon as D2
    from mjai.types import Wind as W2

    assert Wind is W2 is mjai.types.common.Wind
    assert Dragon is D2 is mjai.types.common.Dragon
    assert "Wind" in mjai.__all__ and "Dragon" in mjai.__all__
    assert "Wind" in mjai.types.__all__ and "Dragon" in mjai.types.__all__
