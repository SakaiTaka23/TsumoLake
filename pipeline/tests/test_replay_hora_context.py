"""to_hora_context と build_hora_contexts の整合テスト（mjai.replay を用いる）。"""

from dagster_pipeline.yaku import build_hora_contexts, to_hora_context
from mjai import GameReplay, parse_mjson_lines

_HAND13 = '["1m","2m","3m","4m","5m","6m","7m","8m","9m","1p","2p","3p","4p"]'
_HANDS4 = f"[{_HAND13},{_HAND13},{_HAND13},{_HAND13}]"

_START_GAME = '{"type":"start_game","names":["p0","p1","p2","p3"],"kyokuFirst":0,"akaFlag":true}'
_END_KYOKU = '{"type":"end_kyoku"}'


def _start_kyoku(kyoku: int = 1, hands: str = _HANDS4, oya: int = 0) -> str:
    return (
        f'{{"type":"start_kyoku","bakaze":"E","doraMarker":"1m","kyoku":{kyoku},"honba":0,'
        f'"kyotaku":0,"oya":{oya},"scores":[25000,25000,25000,25000],"tehais":{hands}}}'
    )


def _events(*lines: str):
    return parse_mjson_lines("\n".join(lines) + "\n")


def _tsumo(actor: int, pai: str) -> str:
    return f'{{"type":"tsumo","actor":{actor},"pai":"{pai}"}}'


def _hora(actor: int, target: int, deltas: str = "[0,0,0,0]", ura: str = "[]") -> str:
    return (
        f'{{"type":"hora","actor":{actor},"target":{target},"deltas":{deltas},"uraMarkers":{ura}}}'
    )


def test_to_hora_context_matches_build_hora_contexts():
    events = _events(
        _START_GAME,
        _start_kyoku(),
        _tsumo(0, "1s"),
        _hora(0, 0, "[8000,-2000,-3000,-3000]", '["2m"]'),
        _END_KYOKU,
    )
    kyoku = next(iter(GameReplay(events)))
    kyoku.play()
    assert [to_hora_context(h) for h in kyoku.horas] == build_hora_contexts(events)[0]
    ctx = to_hora_context(kyoku.horas[0])
    assert (ctx.actor, ctx.hora_tile, ctx.is_tsumo) == (0, "1s", True)
