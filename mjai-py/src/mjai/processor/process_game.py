from mjai.state.game_state import GameState
from mjai.types.events import Event, StartGame, StartKyoku

from .models import GameResult, HoraInfo, KyokuResult


def process_game(events: list[Event]) -> GameResult:
    start_game: StartGame | None = None
    current_state: GameState | None = None
    current_start: StartKyoku | None = None
    kyoku_results: list[KyokuResult] = []
    final_scores: tuple[int, int, int, int] = (0, 0, 0, 0)

    ryukyoku_deltas: tuple[int, int, int, int] | None = None

    for event in events:
        if event.type == "start_game":
            start_game = event

        elif event.type == "start_kyoku":
            current_start = event
            current_state = GameState(event)
            ryukyoku_deltas = None

        elif event.type == "end_kyoku":
            if current_state is None or current_start is None:
                raise ValueError("end_kyoku received before start_kyoku")

            ks = current_state.kyoku_state
            ss = current_state.score_state
            ds = current_state.dora_state

            scores_before = current_start.scores
            scores_after_list = list(ss.get())

            hora_list: list[HoraInfo] = []
            is_ryukyoku = len(ks.hora_players) == 0

            # Double-ron: each winner's deltas are stored independently in
            # hora_players and applied separately below. The loser's score
            # decrease is already embedded in each HoraPlayerInfo.deltas, so
            # summing them is correct — no special-casing is required.
            if is_ryukyoku and ryukyoku_deltas is not None:
                for i in range(4):
                    scores_after_list[i] += ryukyoku_deltas[i]
            else:
                for hp in ks.hora_players:
                    hora_list.append(
                        HoraInfo(
                            actor=hp.player_id,
                            target=hp.target_player_id,
                            is_ron=hp.is_ron,
                            hora_tile=hp.hora_tile,
                            ura_dora=hp.ura_dora,
                            deltas=hp.deltas,
                        )
                    )
                    for i in range(4):
                        scores_after_list[i] += hp.deltas[i]

            scores_after = (
                scores_after_list[0],
                scores_after_list[1],
                scores_after_list[2],
                scores_after_list[3],
            )
            final_scores = scores_after

            kw = current_state.kawa_state
            total_discards = sum(len(kw.get_kawas()[p].sutehai) for p in range(4))
            ura_dora_markers: list[str] = []
            for hp in ks.hora_players:
                ura_dora_markers.extend(hp.ura_dora)

            kyoku_results.append(
                KyokuResult(
                    kyoku=ks.kyoku,
                    honba=ks.honba,
                    kyotaku=current_start.kyotaku,
                    bakaze=ks.bakaze,
                    oya=ks.oya,
                    scores_before=scores_before,
                    scores_after=scores_after,
                    hora_list=hora_list,
                    is_ryukyoku=is_ryukyoku,
                    dora_markers=ds.get(),
                    junme_final=ks.junme,
                    num_riichi_players=len(ks.riichi_players),
                    riichi_player_ids=[rp.player_id for rp in ks.riichi_players],
                    riichi_junme=[rp.junme for rp in ks.riichi_players],
                    num_kans=ks.kan_count,
                    total_discards=total_discards,
                    ura_dora_markers=ura_dora_markers,
                )
            )

        elif event.type == "ryukyoku":
            ryukyoku_deltas = event.deltas
            if current_state is not None:
                current_state.handle(event)
            continue

        elif event.type == "end_game":
            pass

        if current_state is not None and event.type not in (
            "start_game",
            "start_kyoku",
            "end_kyoku",
            "end_game",
        ):
            current_state.handle(event)

    if start_game is None:
        raise ValueError("No start_game event found")

    sorted_scores = sorted(enumerate(final_scores), key=lambda x: (-x[1], x[0]))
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
