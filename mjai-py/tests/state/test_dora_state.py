import pytest

from mjai.state.dora_state import calc_actual_dora

_ALL_TILES = (
    [f"{n}{s}" for s in "mps" for n in range(1, 10)]
    + ["5mr", "5pr", "5sr"]
    + ["E", "S", "W", "N", "P", "F", "C"]
)


@pytest.mark.parametrize("tile", _ALL_TILES)
def test_calc_actual_dora_valid_tiles(tile):
    assert calc_actual_dora(tile) in _ALL_TILES


def test_nine_wraps_to_one_within_suit():
    assert [calc_actual_dora(f"9{s}") for s in "mps"] == ["1m", "1p", "1s"]


def test_invalid_indicator_raises():
    with pytest.raises(ValueError):
        calc_actual_dora("?")  # type: ignore[arg-type]


@pytest.mark.parametrize("tile", ["0m", "10m", "5z", "0p", "0s", "1z", "", "5mR", "Z"])
def test_invalid_indicator_rejected_before_digit_parsing(tile):
    with pytest.raises(ValueError, match="invalid dora indicator"):
        calc_actual_dora(tile)  # type: ignore[arg-type]
