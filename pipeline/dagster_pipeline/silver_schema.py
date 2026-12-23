from __future__ import annotations

import pandera.polars as pa
import polars as pl


class GamesSchema(pa.DataFrameModel):
    game_id: str = pa.Field(nullable=False)
    source: str = pa.Field(nullable=False)
    game_date: str = pa.Field(nullable=False)  # YYYYMMDD
    year: int = pa.Field(nullable=False)
    month: int = pa.Field(ge=1, le=12, nullable=False)
    player_names: pl.List(pl.String) = pa.Field(nullable=False)
    final_scores: pl.List(pl.Int64) = pa.Field(nullable=False)
    final_ranks: pl.List(pl.Int64) = pa.Field(nullable=False)
    num_kyoku: int = pa.Field(ge=0, nullable=False)
    room_id: str = pa.Field(nullable=True)
    aka_flag: bool = pa.Field(nullable=False)

    class Config:
        coerce = True


class KyokuSchema(pa.DataFrameModel):
    game_id: str = pa.Field(nullable=False)
    source: str = pa.Field(nullable=False)
    game_date: str = pa.Field(nullable=False)
    year: int = pa.Field(nullable=False)
    month: int = pa.Field(ge=1, le=12, nullable=False)
    kyoku_seq: int = pa.Field(ge=0, nullable=False)
    bakaze: str = pa.Field(nullable=False)
    kyoku: int = pa.Field(ge=1, nullable=False)
    honba: int = pa.Field(ge=0, nullable=False)
    kyotaku: int = pa.Field(ge=0, nullable=False)
    oya: int = pa.Field(ge=0, le=3, nullable=False)
    scores_before: pl.List(pl.Int64) = pa.Field(nullable=False)
    scores_after: pl.List(pl.Int64) = pa.Field(nullable=False)
    is_hora: bool = pa.Field(nullable=False)
    is_ryukyoku: bool = pa.Field(nullable=False)
    dora_markers: pl.List(pl.String) = pa.Field(nullable=False)
    junme_final: int = pa.Field(ge=0, nullable=False)
    num_riichi_players: int = pa.Field(ge=0, le=4, nullable=False)
    riichi_player_ids: pl.List(pl.Int64) = pa.Field(nullable=False)
    riichi_junme: pl.List(pl.Int64) = pa.Field(nullable=False)
    num_kans: int = pa.Field(ge=0, nullable=False)
    total_discards: int = pa.Field(ge=0, nullable=False)
    deltas: pl.List(pl.Int64) = pa.Field(nullable=False)
    hora_tile: str = pa.Field(nullable=True)
    hora_is_ron: bool = pa.Field(nullable=True)
    hora_winners: pl.List(pl.Int64) = pa.Field(nullable=False)
    ura_dora_markers: pl.List(pl.String) = pa.Field(nullable=False)

    class Config:
        coerce = True
        unique = ["game_id", "kyoku_seq"]


class HoraSchema(pa.DataFrameModel):
    game_id: str = pa.Field(nullable=False)
    source: str = pa.Field(nullable=False)
    game_date: str = pa.Field(nullable=False)
    year: int = pa.Field(nullable=False)
    month: int = pa.Field(ge=1, le=12, nullable=False)
    kyoku_seq: int = pa.Field(ge=0, nullable=False)
    hora_seq: int = pa.Field(ge=0, nullable=False)
    bakaze: str = pa.Field(nullable=False)
    kyoku: int = pa.Field(ge=1, nullable=False)
    honba: int = pa.Field(ge=0, nullable=False)
    actor: int = pa.Field(ge=0, le=3, nullable=False)
    target: int = pa.Field(ge=0, le=3, nullable=True)
    is_ron: bool = pa.Field(nullable=False)
    hora_tile: str = pa.Field(nullable=True)
    deltas: pl.List(pl.Int64) = pa.Field(nullable=False)
    ura_dora: pl.List(pl.String) = pa.Field(nullable=False)
    hora_hand: pl.List(pl.String) = pa.Field(nullable=False)
    wait_tiles: pl.List(pl.String) = pa.Field(nullable=False)
    wait_type: str = pa.Field(nullable=True)
    outcome_hora_han: int = pa.Field(nullable=True)
    outcome_hora_fu: int = pa.Field(nullable=True)
    outcome_hora_yaku: pl.List(pl.String) = pa.Field(nullable=False)
    outcome_hora_points: int = pa.Field(nullable=True)
    # True=役計算が天鳳の得点と一致 / False=不一致 / null=未検証（ダブロン等）
    outcome_hora_verified: bool = pa.Field(nullable=True)
    dora_count: int = pa.Field(ge=0, nullable=True)  # null は手牌情報なしで数えられない場合のみ
    aka_count: int = pa.Field(ge=0, nullable=True)
    ura_count: int = pa.Field(ge=0, nullable=True)

    class Config:
        coerce = True
        unique = ["game_id", "kyoku_seq", "hora_seq"]


class ActionSchema(pa.DataFrameModel):
    game_id: str = pa.Field(nullable=False)
    source: str = pa.Field(nullable=False)
    game_date: str = pa.Field(nullable=False)
    year: int = pa.Field(nullable=False)
    month: int = pa.Field(ge=1, le=12, nullable=False)
    kyoku_seq: int = pa.Field(ge=0, nullable=False)
    event_seq: int = pa.Field(ge=0, nullable=False)
    bakaze: str = pa.Field(nullable=False)
    kyoku: int = pa.Field(ge=1, nullable=False)
    honba: int = pa.Field(ge=0, nullable=False)
    kyotaku: int = pa.Field(ge=0, nullable=False)
    oya: int = pa.Field(ge=0, le=3, nullable=False)
    oya_junme: int = pa.Field(ge=0, nullable=False)
    actor_junme: int = pa.Field(ge=1, nullable=True)
    action_type: str = pa.Field(nullable=False)
    actor: int = pa.Field(ge=0, le=3, nullable=True)
    target: int = pa.Field(ge=0, le=3, nullable=True)
    pai: str = pa.Field(nullable=True)
    tsumogiri: bool = pa.Field(nullable=True)
    consumed: pl.List(pl.String) = pa.Field(nullable=True)
    is_double_ron: bool = pa.Field(nullable=False)
    scores: pl.List(pl.Int64) = pa.Field(nullable=False)
    remaining: int = pa.Field(ge=0, nullable=False)
    is_haitei_hotei: bool = pa.Field(nullable=False)
    dora_markers: pl.List(pl.String) = pa.Field(nullable=False)
    dora_count_in_hand: int = pa.Field(ge=0, nullable=False)
    actor_tehai: pl.List(pl.String) = pa.Field(nullable=False)
    actor_fuuro_count: int = pa.Field(ge=0, nullable=False)
    actor_fuuro_types: pl.List(pl.String) = pa.Field(nullable=False)
    all_kawa_lengths: pl.List(pl.Int64) = pa.Field(nullable=False)
    actor_riichi_index: int = pa.Field(ge=0, nullable=True)
    riichi_bitmask: int = pa.Field(ge=0, le=15, nullable=False)
    ipatsu_bitmask: int = pa.Field(ge=0, le=15, nullable=False)
    actor_in_riichi: bool = pa.Field(nullable=False)
    actor_wind: str = pa.Field(nullable=True)
    is_chankan_rinshan: bool = pa.Field(nullable=False)
    is_tenchiho_actor: bool = pa.Field(nullable=True)
    outcome_is_hora: bool = pa.Field(nullable=False)
    outcome_hora_winners: pl.List(pl.Int64) = pa.Field(nullable=False)
    outcome_deltas: pl.List(pl.Int64) = pa.Field(nullable=False)
    outcome_delta_actor: int = pa.Field(nullable=True)
    outcome_hora_han: int = pa.Field(nullable=True)
    outcome_hora_fu: int = pa.Field(nullable=True)
    outcome_hora_yaku: pl.List(pl.String) = pa.Field(nullable=False)
    outcome_hora_points: int = pa.Field(nullable=True)
    outcome_hora_verified: bool = pa.Field(nullable=True)

    class Config:
        coerce = True
        unique = ["game_id", "kyoku_seq", "event_seq"]


class KawaSchema(pa.DataFrameModel):
    game_id: str = pa.Field(nullable=False)
    source: str = pa.Field(nullable=False)
    game_date: str = pa.Field(nullable=False)
    year: int = pa.Field(nullable=False)
    month: int = pa.Field(ge=1, le=12, nullable=False)
    kyoku_seq: int = pa.Field(ge=0, nullable=False)
    bakaze: str = pa.Field(nullable=False)
    kyoku: int = pa.Field(ge=1, nullable=False)
    honba: int = pa.Field(ge=0, nullable=False)
    player_id: int = pa.Field(ge=0, le=3, nullable=False)
    discard_seq: int = pa.Field(ge=0, nullable=False)
    tile: str = pa.Field(nullable=False)
    event_seq: int = pa.Field(ge=0, nullable=False)
    tsumogiri: bool = pa.Field(nullable=False)
    is_riichi_discard: bool = pa.Field(nullable=False)
    was_called: bool = pa.Field(nullable=False)
    called_by: int = pa.Field(ge=0, le=3, nullable=True)
    call_type: str = pa.Field(isin=["chi", "pon", "daiminkan"], nullable=True)

    class Config:
        coerce = True
        unique = ["game_id", "kyoku_seq", "player_id", "discard_seq"]


class ShantenSchema(pa.DataFrameModel):
    game_id: str = pa.Field(nullable=False)
    source: str = pa.Field(nullable=False)
    game_date: str = pa.Field(nullable=False)
    year: int = pa.Field(nullable=False)
    month: int = pa.Field(ge=1, le=12, nullable=False)
    kyoku_seq: int = pa.Field(ge=0, nullable=False)
    bakaze: str = pa.Field(nullable=False)
    kyoku: int = pa.Field(ge=1, nullable=False)
    honba: int = pa.Field(ge=0, nullable=False)
    player_id: int = pa.Field(ge=0, le=3, nullable=False)
    discard_seq: int = pa.Field(ge=0, nullable=False)
    event_seq: int = pa.Field(ge=0, nullable=False)
    tile: str = pa.Field(nullable=False)
    is_riichi_discard: bool = pa.Field(nullable=False)
    in_riichi: bool = pa.Field(nullable=False)
    shanten_haipai: int = pa.Field(ge=0, le=6, nullable=False)
    shanten_before: int = pa.Field(ge=-1, le=6, nullable=False)
    shanten_after: int = pa.Field(ge=0, le=6, nullable=False)
    ukeire_tiles: pl.List(pl.String) = pa.Field(nullable=False)
    ukeire_kinds: int = pa.Field(ge=0, le=34, nullable=False)
    ukeire_count: int = pa.Field(ge=0, le=136, nullable=False)
    ukeire_count_visible: int = pa.Field(ge=0, le=136, nullable=False)
    best_ukeire_count: int = pa.Field(ge=0, le=136, nullable=True)
    best_ukeire_count_visible: int = pa.Field(ge=0, le=136, nullable=True)
    best_ukeire_discards: pl.List(pl.String) = pa.Field(nullable=True)

    class Config:
        coerce = True
        unique = ["game_id", "kyoku_seq", "player_id", "discard_seq"]
