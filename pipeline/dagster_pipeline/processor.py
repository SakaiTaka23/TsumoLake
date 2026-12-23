"""Silver の games / kyoku テーブル用の対局集計（mjai.replay の上に構築）。"""

from dataclasses import dataclass, field

from mjai.replay import GameReplay
from mjai.types.common import PlayerID
from mjai.types.events import Event
from mjai.types.tiles import Tile

from dagster_pipeline.observers import KyokuStats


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
    kyoku_seq: int = -1  # GameReplay 上の局の連番（0 始まり。他テーブルの kyoku_seq と同じ）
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


def process_game(events: list[Event]) -> GameResult:
    game = GameReplay(events, strict=True)
    kyoku_results: list[KyokuResult] = []
    final_scores: tuple[int, int, int, int] = (0, 0, 0, 0)

    for kyoku in game:
        stats = KyokuStats()
        for step in stats.watch(kyoku):
            pass
        # end_kyoku で閉じなかった局（途中で打ち切られた局）は結果に含めない
        if not kyoku.ended:
            continue

        current_state = kyoku.state
        ks = current_state.kyoku_state
        ss = current_state.score_state
        ds = current_state.dora_state

        scores_before = kyoku.start.scores
        scores_after_list = list(ss.get())

        hora_list: list[HoraInfo] = []
        is_ryukyoku = len(kyoku.horas) == 0

        # Double-ron: each winner's deltas are stored independently and applied
        # separately below. The loser's score decrease is already embedded in
        # each hora's deltas, so summing them is correct — no special-casing
        # is required.
        if is_ryukyoku:
            if kyoku.ryukyoku_deltas is not None:
                for i in range(4):
                    scores_after_list[i] += kyoku.ryukyoku_deltas[i]
        else:
            for hora in kyoku.horas:
                hora_list.append(
                    HoraInfo(
                        actor=hora.actor,
                        target=hora.target,
                        is_ron=not hora.is_tsumo,
                        hora_tile=hora.hora_tile,
                        ura_dora=list(hora.event.ura_markers),
                        deltas=hora.deltas,
                    )
                )
                for i in range(4):
                    scores_after_list[i] += hora.deltas[i]

        scores_after = (
            scores_after_list[0],
            scores_after_list[1],
            scores_after_list[2],
            scores_after_list[3],
        )
        final_scores = scores_after

        kw = current_state.kawa_state
        total_discards = sum(len(kw.get_kawas()[p].sutehai) for p in range(4))
        # Ura-dora indicators are shared by the whole kyoku, so they must
        # not be concatenated per winner (double ron with two riichi
        # winners would duplicate them). Winners normally report either
        # the same list or [] (non-riichi winner); if they disagree, take
        # the longest list as the most complete view of the shared row.
        ura_dora_markers: list[str] = []
        for hora in kyoku.horas:
            if len(hora.event.ura_markers) > len(ura_dora_markers):
                ura_dora_markers = list(hora.event.ura_markers)

        kyoku_results.append(
            KyokuResult(
                kyoku=ks.kyoku,
                honba=ks.honba,
                kyotaku=kyoku.start.kyotaku,
                bakaze=ks.bakaze,
                oya=ks.oya,
                scores_before=scores_before,
                scores_after=scores_after,
                hora_list=hora_list,
                is_ryukyoku=is_ryukyoku,
                dora_markers=ds.get(),
                kyoku_seq=kyoku.kyoku_seq,
                junme_final=stats.junme,
                num_riichi_players=len(ks.riichi_players),
                riichi_player_ids=[rp.player_id for rp in ks.riichi_players],
                riichi_junme=list(stats.riichi_junme),
                num_kans=stats.kan_count,
                total_discards=total_discards,
                ura_dora_markers=ura_dora_markers,
            )
        )

    start_game = game.start_game
    if start_game is None:
        raise ValueError("No start_game event found")

    # Tie-break: the player seated closest to the first dealer ranks higher.
    first = start_game.kyoku_first
    sorted_scores = sorted(enumerate(final_scores), key=lambda x: (-x[1], (x[0] - first) % 4))
    final_rank_list = [0] * 4
    for rank, (player_id, _) in enumerate(sorted_scores, start=1):
        final_rank_list[player_id] = rank
    final_rank = (
        final_rank_list[0],
        final_rank_list[1],
        final_rank_list[2],
        final_rank_list[3],
    )

    return GameResult(
        names=start_game.names,
        kyoku_first=start_game.kyoku_first,
        aka_flag=start_game.aka_flag,
        kyoku_results=kyoku_results,
        final_scores=final_scores,
        final_rank=final_rank,
    )
