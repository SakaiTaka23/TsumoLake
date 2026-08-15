from mjai.types.events import Event, ReachAccepted, StartKyoku


class ScoreState:
    def __init__(self, start: StartKyoku) -> None:
        self._scores: list[int] = list(start.scores)

    def handle(self, event: Event) -> None:
        if isinstance(event, ReachAccepted):
            self._scores[event.actor] -= 1000

    def get(self) -> tuple[int, int, int, int]:
        return (self._scores[0], self._scores[1], self._scores[2], self._scores[3])
