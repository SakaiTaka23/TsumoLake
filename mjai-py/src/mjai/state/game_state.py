from mjai.types.events import Event, StartKyoku

from .dora_state import DoraState
from .kawa_state import KawaState
from .kyoku_state import KyokuState
from .score_state import ScoreState
from .tehai_state import TehaiState


class GameState:
    def __init__(self, start: StartKyoku) -> None:
        self.score_state = ScoreState(start)
        self.kyoku_state = KyokuState(start)
        self.dora_state = DoraState(start)
        self.kawa_state = KawaState()
        self.tehai_state = TehaiState(start)

    def handle(self, event: Event) -> None:
        self.score_state.handle(event)
        self.kyoku_state.handle(event)
        self.dora_state.handle(event)
        self.kawa_state.handle(event)
        self.tehai_state.handle(event)
