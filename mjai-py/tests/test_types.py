"""TDD tests for mjai.types — type definitions and discriminated-union Event."""

import pytest
from pydantic import TypeAdapter, ValidationError

from mjai.types import (
    Ankan,
    Chi,
    Dahai,
    Daiminkan,
    Dora,
    EndGame,
    EndKyoku,
    Event,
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
from mjai.types.tiles import VALID_TILES

_event_adapter: TypeAdapter[Event] = TypeAdapter(Event)


# ---------------------------------------------------------------------------
# 1. Tile 定義
# ---------------------------------------------------------------------------


def test_valid_tiles_count():
    # 9×3 通常牌 + 3 赤五 + 4 風牌 + 3 三元牌 = 37
    assert len(VALID_TILES) == 37


def test_red_fives_in_valid_tiles():
    assert "5mr" in VALID_TILES
    assert "5pr" in VALID_TILES
    assert "5sr" in VALID_TILES


def test_red_five_accepted_as_tile():
    for pai in ("5mr", "5pr", "5sr"):
        e = Tsumo.model_validate({"type": "tsumo", "actor": 0, "pai": pai})
        assert e.pai == pai


def test_invalid_tile_rejected():
    with pytest.raises(ValidationError):
        Dahai.model_validate(
            {"type": "dahai", "actor": 0, "pai": "10m", "tsumogiri": False}
        )


def test_unknown_tile_rejected():
    with pytest.raises(ValidationError):
        Tsumo.model_validate({"type": "tsumo", "actor": 0, "pai": "0m"})


# ---------------------------------------------------------------------------
# 2. PlayerID バリデーション
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("actor", [0, 1, 2, 3])
def test_player_id_valid_range(actor: int):
    e = Tsumo.model_validate({"type": "tsumo", "actor": actor, "pai": "1m"})
    assert e.actor == actor


@pytest.mark.parametrize("actor", [-1, 4, 5, 100])
def test_player_id_out_of_range(actor: int):
    with pytest.raises(ValidationError):
        Tsumo.model_validate({"type": "tsumo", "actor": actor, "pai": "1m"})


# ---------------------------------------------------------------------------
# 3. 全 15 イベント型が discriminator "type" で判別されること
# ---------------------------------------------------------------------------


def test_discriminator_start_game():
    e = _event_adapter.validate_python(
        {
            "type": "start_game",
            "names": ["a", "b", "c", "d"],
            "kyokuFirst": 0,
            "akaFlag": True,
        }
    )
    assert isinstance(e, StartGame)
    assert e.type == "start_game"


def test_discriminator_start_kyoku():
    e = _event_adapter.validate_python(
        {
            "type": "start_kyoku",
            "bakaze": "E",
            "doraMarker": "5m",
            "kyoku": 1,
            "honba": 0,
            "kyotaku": 0,
            "oya": 0,
            "scores": [25000, 25000, 25000, 25000],
            "tehais": [
                [
                    "1m",
                    "2m",
                    "3m",
                    "4m",
                    "5m",
                    "6m",
                    "7m",
                    "8m",
                    "9m",
                    "1p",
                    "2p",
                    "3p",
                    "4p",
                ],
                [
                    "1m",
                    "2m",
                    "3m",
                    "4m",
                    "5m",
                    "6m",
                    "7m",
                    "8m",
                    "9m",
                    "1p",
                    "2p",
                    "3p",
                    "4p",
                ],
                [
                    "1m",
                    "2m",
                    "3m",
                    "4m",
                    "5m",
                    "6m",
                    "7m",
                    "8m",
                    "9m",
                    "1p",
                    "2p",
                    "3p",
                    "4p",
                ],
                [
                    "1m",
                    "2m",
                    "3m",
                    "4m",
                    "5m",
                    "6m",
                    "7m",
                    "8m",
                    "9m",
                    "1p",
                    "2p",
                    "3p",
                    "4p",
                ],
            ],
        }
    )
    assert isinstance(e, StartKyoku)


def test_discriminator_tsumo():
    e = _event_adapter.validate_python({"type": "tsumo", "actor": 0, "pai": "1m"})
    assert isinstance(e, Tsumo)


def test_discriminator_dahai():
    e = _event_adapter.validate_python(
        {"type": "dahai", "actor": 0, "pai": "1m", "tsumogiri": True}
    )
    assert isinstance(e, Dahai)


def test_discriminator_chi():
    e = _event_adapter.validate_python(
        {
            "type": "chi",
            "actor": 1,
            "target": 0,
            "pai": "3m",
            "consumed": ["1m", "2m"],
        }
    )
    assert isinstance(e, Chi)


def test_discriminator_pon():
    e = _event_adapter.validate_python(
        {
            "type": "pon",
            "actor": 1,
            "target": 0,
            "pai": "E",
            "consumed": ["E", "E"],
        }
    )
    assert isinstance(e, Pon)


def test_discriminator_daiminkan():
    e = _event_adapter.validate_python(
        {
            "type": "daiminkan",
            "actor": 1,
            "target": 0,
            "pai": "1p",
            "consumed": ["1p", "1p", "1p"],
        }
    )
    assert isinstance(e, Daiminkan)


def test_discriminator_kakan():
    e = _event_adapter.validate_python(
        {
            "type": "kakan",
            "actor": 0,
            "pai": "E",
            "consumed": ["E", "E", "E"],
        }
    )
    assert isinstance(e, Kakan)


def test_discriminator_ankan():
    e = _event_adapter.validate_python(
        {
            "type": "ankan",
            "actor": 0,
            "consumed": ["9m", "9m", "9m", "9m"],
        }
    )
    assert isinstance(e, Ankan)


def test_discriminator_dora():
    e = _event_adapter.validate_python({"type": "dora", "doraMarker": "9s"})
    assert isinstance(e, Dora)


def test_discriminator_reach():
    e = _event_adapter.validate_python({"type": "reach", "actor": 2})
    assert isinstance(e, Reach)


def test_discriminator_reach_accepted():
    e = _event_adapter.validate_python({"type": "reach_accepted", "actor": 2})
    assert isinstance(e, ReachAccepted)


def test_discriminator_hora():
    e = _event_adapter.validate_python(
        {
            "type": "hora",
            "actor": 0,
            "target": 0,
            "deltas": [8000, -2000, -3000, -3000],
            "uraMarkers": [],
        }
    )
    assert isinstance(e, Hora)


def test_discriminator_ryukyoku():
    e = _event_adapter.validate_python(
        {
            "type": "ryukyoku",
            "deltas": [1500, -500, -500, -500],
        }
    )
    assert isinstance(e, Ryukyoku)


def test_discriminator_end_kyoku():
    e = _event_adapter.validate_python({"type": "end_kyoku"})
    assert isinstance(e, EndKyoku)


def test_discriminator_end_game():
    e = _event_adapter.validate_python({"type": "end_game"})
    assert isinstance(e, EndGame)


def test_unknown_type_raises():
    with pytest.raises(ValidationError):
        _event_adapter.validate_python({"type": "unknown_event"})


# ---------------------------------------------------------------------------
# 4. 必須フィールド欠落で ValidationError
# ---------------------------------------------------------------------------


def test_tsumo_missing_pai():
    with pytest.raises(ValidationError):
        Tsumo.model_validate({"type": "tsumo", "actor": 0})


def test_tsumo_missing_actor():
    with pytest.raises(ValidationError):
        Tsumo.model_validate({"type": "tsumo", "pai": "1m"})


def test_dahai_missing_tsumogiri():
    with pytest.raises(ValidationError):
        Dahai.model_validate({"type": "dahai", "actor": 0, "pai": "1m"})


def test_start_game_missing_names():
    with pytest.raises(ValidationError):
        StartGame.model_validate(
            {"type": "start_game", "kyokuFirst": 0, "akaFlag": True}
        )


def test_hora_missing_deltas():
    with pytest.raises(ValidationError):
        Hora.model_validate(
            {
                "type": "hora",
                "actor": 0,
                "target": 0,
                "uraMarkers": [],
            }
        )


def test_chi_missing_consumed():
    with pytest.raises(ValidationError):
        Chi.model_validate({"type": "chi", "actor": 1, "target": 0, "pai": "3m"})


# ---------------------------------------------------------------------------
# 5. camelCase / snake_case エイリアス
# ---------------------------------------------------------------------------


def test_start_game_camel_case():
    e = StartGame.model_validate(
        {
            "type": "start_game",
            "names": ["a", "b", "c", "d"],
            "kyokuFirst": 0,
            "akaFlag": True,
        }
    )
    assert e.kyoku_first == 0
    assert e.aka_flag is True


def test_start_game_snake_case():
    e = StartGame.model_validate(
        {
            "type": "start_game",
            "names": ["a", "b", "c", "d"],
            "kyoku_first": 1,
            "aka_flag": False,
        }
    )
    assert e.kyoku_first == 1


def test_start_kyoku_dora_marker_alias():
    e = StartKyoku.model_validate(
        {
            "type": "start_kyoku",
            "bakaze": "E",
            "doraMarker": "5mr",
            "kyoku": 1,
            "honba": 0,
            "kyotaku": 0,
            "oya": 0,
            "scores": [25000, 25000, 25000, 25000],
            "tehais": [
                [
                    "1m",
                    "2m",
                    "3m",
                    "4m",
                    "5m",
                    "6m",
                    "7m",
                    "8m",
                    "9m",
                    "1p",
                    "2p",
                    "3p",
                    "4p",
                ],
                [
                    "1m",
                    "2m",
                    "3m",
                    "4m",
                    "5m",
                    "6m",
                    "7m",
                    "8m",
                    "9m",
                    "1p",
                    "2p",
                    "3p",
                    "4p",
                ],
                [
                    "1m",
                    "2m",
                    "3m",
                    "4m",
                    "5m",
                    "6m",
                    "7m",
                    "8m",
                    "9m",
                    "1p",
                    "2p",
                    "3p",
                    "4p",
                ],
                [
                    "1m",
                    "2m",
                    "3m",
                    "4m",
                    "5m",
                    "6m",
                    "7m",
                    "8m",
                    "9m",
                    "1p",
                    "2p",
                    "3p",
                    "4p",
                ],
            ],
        }
    )
    assert e.dora_marker == "5mr"


def test_hora_ura_markers_alias():
    e = Hora.model_validate(
        {
            "type": "hora",
            "actor": 0,
            "target": 0,
            "deltas": [8000, -2000, -3000, -3000],
            "uraMarkers": ["1m", "2p"],
        }
    )
    assert e.ura_markers == ["1m", "2p"]


def test_dora_camel_case():
    e = Dora.model_validate({"type": "dora", "doraMarker": "9s"})
    assert e.dora_marker == "9s"


# ---------------------------------------------------------------------------
# 6. その他フィールド検証
# ---------------------------------------------------------------------------


def test_start_game_names_must_be_4():
    with pytest.raises(ValidationError):
        StartGame.model_validate(
            {
                "type": "start_game",
                "names": ["a", "b", "c"],
                "kyokuFirst": 0,
                "akaFlag": True,
            }
        )


def test_scores_must_be_4():
    with pytest.raises(ValidationError):
        StartKyoku.model_validate(
            {
                "type": "start_kyoku",
                "bakaze": "E",
                "doraMarker": "5m",
                "kyoku": 1,
                "honba": 0,
                "kyotaku": 0,
                "oya": 0,
                "scores": [25000, 25000, 25000],
                "tehais": [[], [], [], []],
            }
        )


def test_hora_deltas_must_be_4():
    with pytest.raises(ValidationError):
        Hora.model_validate(
            {
                "type": "hora",
                "actor": 0,
                "target": 0,
                "deltas": [8000, -2000, -3000],
                "uraMarkers": [],
            }
        )


def test_ryukyoku_deltas():
    e = Ryukyoku.model_validate(
        {
            "type": "ryukyoku",
            "deltas": [1500, -500, -500, -500],
        }
    )
    assert e.deltas == (1500, -500, -500, -500)


def test_ankan_consumed_must_be_4():
    with pytest.raises(ValidationError):
        Ankan.model_validate(
            {
                "type": "ankan",
                "actor": 0,
                "consumed": ["9m", "9m", "9m"],
            }
        )


def test_end_game_type_field():
    e = EndGame.model_validate({"type": "end_game"})
    assert e.type == "end_game"


def test_end_kyoku_type_field():
    e = EndKyoku.model_validate({"type": "end_kyoku"})
    assert e.type == "end_kyoku"
