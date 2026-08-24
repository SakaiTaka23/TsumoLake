from dataclasses import dataclass, field

from mjai.types.common import PlayerID
from mjai.types.tiles import Tile


@dataclass
class HoraInfo:
    actor: PlayerID
    target: PlayerID
    is_ron: bool
    hora_tile: Tile
    ura_dora: list[Tile]
    deltas: tuple[int, int, int, int]


@dataclass
class KyokuResult:
    kyoku: int
    honba: int
    kyotaku: int
    bakaze: str
    oya: PlayerID
    scores_before: tuple[int, int, int, int]
    scores_after: tuple[int, int, int, int]
    hora_list: list[HoraInfo]
    is_ryukyoku: bool
    dora_markers: list[Tile]
    junme_final: int = 0
    num_riichi_players: int = 0
    riichi_player_ids: list[PlayerID] = field(default_factory=list)
    riichi_junme: list[int] = field(default_factory=list)
    num_kans: int = 0
    total_discards: int = 0
    ura_dora_markers: list[Tile] = field(default_factory=list)


@dataclass
class GameResult:
    names: tuple[str, str, str, str]
    kyoku_first: PlayerID
    aka_flag: bool
    kyoku_results: list[KyokuResult] = field(default_factory=list)
    final_scores: tuple[int, int, int, int] = (0, 0, 0, 0)
    final_rank: tuple[int, int, int, int] = (1, 2, 3, 4)
