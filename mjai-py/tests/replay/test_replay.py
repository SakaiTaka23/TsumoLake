import pytest

from mjai import GameReplay, parse_mjson_lines

_HAND13 = '["1m","2m","3m","4m","5m","6m","7m","8m","9m","1p","2p","3p","4p"]'
_HANDS4 = f"[{_HAND13},{_HAND13},{_HAND13},{_HAND13}]"
_HAND_KAKAN_1 = '["E","E","S","W","N","P","F","1m","2m","3m","4m","5m","6m"]'
_HANDS_KAKAN = f"[{_HAND13},{_HAND_KAKAN_1},{_HAND13},{_HAND13}]"

_START_GAME = '{"type":"start_game","names":["p0","p1","p2","p3"],"kyokuFirst":0,"akaFlag":true}'


def _start_kyoku(kyoku: int = 1, hands: str = _HANDS4, oya: int = 0) -> str:
    return (
        f'{{"type":"start_kyoku","bakaze":"E","doraMarker":"1m","kyoku":{kyoku},"honba":0,'
        f'"kyotaku":0,"oya":{oya},"scores":[25000,25000,25000,25000],"tehais":{hands}}}'
    )


def _events(*lines: str):
    return parse_mjson_lines("\n".join(lines) + "\n")


_END_KYOKU = '{"type":"end_kyoku"}'
_END_GAME = '{"type":"end_game"}'


def _tsumo(actor: int, pai: str) -> str:
    return f'{{"type":"tsumo","actor":{actor},"pai":"{pai}"}}'


def _dahai(actor: int, pai: str, tsumogiri: bool = True) -> str:
    return f'{{"type":"dahai","actor":{actor},"pai":"{pai}","tsumogiri":{str(tsumogiri).lower()}}}'


def _hora(actor: int, target: int, deltas: str = "[0,0,0,0]", ura: str = "[]") -> str:
    return (
        f'{{"type":"hora","actor":{actor},"target":{target},"deltas":{deltas},"uraMarkers":{ura}}}'
    )


def test_splits_by_kyoku_and_keeps_start_game():
    game = GameReplay(
        _events(
            _START_GAME,
            _start_kyoku(1),
            _tsumo(0, "1s"),
            _END_KYOKU,
            _start_kyoku(2),
            _tsumo(1, "2s"),
            _tsumo(2, "3s"),
            _END_KYOKU,
            _END_GAME,
        )
    )
    assert game.start_game is None  # 未イテレート
    kyokus = list(game)
    assert [k.kyoku_seq for k in kyokus] == [0, 1]
    assert [k.start.kyoku for k in kyokus] == [1, 2]
    assert game.start_game is not None
    assert game.start_game.names == ("p0", "p1", "p2", "p3")
    assert all(k.ended for k in kyokus)
    # 局ごとに別の GameState
    assert kyokus[0].state is not kyokus[1].state


def test_steps_exclude_game_level_and_end_kyoku_events():
    kyoku = next(
        iter(
            GameReplay(
                _events(
                    _START_GAME,
                    _start_kyoku(),
                    _tsumo(0, "1s"),
                    _dahai(0, "1s"),
                    _END_KYOKU,
                    _END_GAME,
                )
            )
        )
    )
    steps = list(kyoku)
    assert [s.event.type for s in steps] == ["tsumo", "dahai"]
    assert [s.event_seq for s in steps] == [0, 1]
    assert kyoku.ended


def test_event_seq_and_kyoku_seq_reset_per_kyoku():
    seqs = []
    for kyoku in GameReplay(
        _events(
            _START_GAME,
            _start_kyoku(1),
            _tsumo(0, "1s"),
            _dahai(0, "1s"),
            _END_KYOKU,
            _start_kyoku(2),
            _tsumo(1, "2s"),
            _END_KYOKU,
        )
    ):
        seqs.append((kyoku.kyoku_seq, [s.event_seq for s in kyoku]))
    assert seqs == [(0, [0, 1]), (1, [0])]


def test_step_state_is_before_handle_and_post_state_visible_next_iteration():
    kyoku = next(
        iter(
            GameReplay(
                _events(_START_GAME, _start_kyoku(), _tsumo(0, "1s"), _dahai(0, "1s"), _END_KYOKU)
            )
        )
    )
    seen = []
    for step in kyoku:
        hand = step.state.tehai_state.get()[0]
        seen.append(
            (step.event.type, hand.tsumo, len(step.state.kawa_state.get_kawas()[0].sutehai))
        )
    # tsumo の処理前は tsumo 牌なし、dahai の処理前は tsumo 済み・河は空
    assert seen == [("tsumo", None, 0), ("dahai", "1s", 0)]
    # ループを抜けた後は最終状態（dahai 処理済み）
    assert kyoku.state.tehai_state.get()[0].tsumo is None
    assert len(kyoku.state.kawa_state.get_kawas()[0].sutehai) == 1


def test_post_state_readable_at_next_iteration():
    kyoku = next(
        iter(
            GameReplay(
                _events(_START_GAME, _start_kyoku(), _tsumo(0, "1s"), _dahai(0, "1s"), _END_KYOKU)
            )
        )
    )
    it = iter(kyoku)
    first = next(it)
    assert first.state.tehai_state.get()[0].tsumo is None
    second = next(it)
    # 次のイテレーションの時点で tsumo は処理済み
    assert second.state.tehai_state.get()[0].tsumo == "1s"


def test_unconsumed_kyoku_is_played_when_advancing():
    game = GameReplay(
        _events(
            _START_GAME, _start_kyoku(1), _tsumo(0, "1s"), _END_KYOKU, _start_kyoku(2), _END_KYOKU
        )
    )
    it = iter(game)
    first = next(it)
    second = next(it)
    assert first.ended
    assert first.state.tehai_state.get()[0].tsumo == "1s"
    assert second.kyoku_seq == 1


def test_events_before_start_kyoku_are_ignored():
    game = GameReplay(
        _events(_tsumo(0, "1s"), _START_GAME, _dahai(0, "1s"), _start_kyoku(), _END_KYOKU)
    )
    kyokus = list(game)
    assert len(kyokus) == 1
    assert list(kyokus[0]) == []
    assert game.start_game is not None


def test_unterminated_kyoku_is_not_ended():
    kyokus = list(
        GameReplay(
            _events(_START_GAME, _start_kyoku(1), _tsumo(0, "1s"), _start_kyoku(2), _tsumo(1, "2s"))
        )
    )
    assert [k.ended for k in kyokus] == [False, False]
    for k in kyokus:
        k.play()
    assert kyokus[0].state.tehai_state.get()[0].tsumo == "1s"


def test_end_kyoku_before_start_kyoku():
    events = _events(_START_GAME, _END_KYOKU, _start_kyoku(), _END_KYOKU)
    assert len(list(GameReplay(events))) == 1  # 既定では無視
    with pytest.raises(ValueError, match="end_kyoku received before start_kyoku"):
        list(GameReplay(events, strict=True))


def test_ryukyoku_deltas():
    kyokus = list(
        GameReplay(
            _events(
                _START_GAME,
                _start_kyoku(1),
                '{"type":"ryukyoku","deltas":[1500,-500,-500,-500]}',
                _END_KYOKU,
                _start_kyoku(2),
                _END_KYOKU,
            )
        )
    )
    for k in kyokus:
        k.play()
    assert kyokus[0].ryukyoku_deltas == (1500, -500, -500, -500)
    assert kyokus[0].horas == []
    assert kyokus[1].ryukyoku_deltas is None


def test_tsumo_hora():
    kyoku = next(
        iter(
            GameReplay(
                _events(
                    _START_GAME,
                    _start_kyoku(),
                    _tsumo(0, "1s"),
                    _hora(0, 0, "[8000,-2000,-3000,-3000]", '["2m"]'),
                    _END_KYOKU,
                )
            )
        )
    )
    steps = list(kyoku)
    assert steps[0].hora is None
    hora = steps[1].hora
    assert hora is not None
    assert kyoku.horas == [hora]
    assert (hora.index, hora.actor, hora.target) == (0, 0, 0)
    assert hora.is_tsumo
    assert hora.hora_tile == "1s"
    assert hora.tehai == [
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
    ]
    assert hora.hand_with_hora[-1] == "1s"
    assert hora.deltas == (8000, -2000, -3000, -3000)
    assert hora.ura_markers == []  # 立直していないので空
    assert hora.event.ura_markers == ["2m"]
    assert not (hora.is_riichi or hora.is_rinshan or hora.is_chankan or hora.is_houtei)
    assert hora.is_oya
    assert hora.player_wind == "E"
    assert hora.round_wind == "E"


def test_ron_and_double_ron():
    (kyoku,) = GameReplay(
        _events(
            _START_GAME,
            _start_kyoku(),
            _tsumo(0, "1s"),
            _dahai(0, "1s"),
            _hora(1, 0, "[-8000,8000,0,0]"),
            _hora(2, 0, "[-8000,0,8000,0]"),
            _END_KYOKU,
        )
    )
    kyoku.play()
    assert [h.index for h in kyoku.horas] == [0, 1]
    assert [h.actor for h in kyoku.horas] == [1, 2]
    assert all(h.hora_tile == "1s" and not h.is_tsumo for h in kyoku.horas)
    assert not any(h.is_chankan for h in kyoku.horas)
    # ロンの手牌は和了牌を含まない
    assert len(kyoku.horas[0].tehai) == 13
    assert kyoku.horas[0].hand_with_hora[-1] == "1s"
    assert kyoku.horas[1].is_oya is False
    assert kyoku.horas[1].player_wind == "W"


def test_chankan_and_rinshan():
    pre = [
        _START_GAME,
        _start_kyoku(hands=_HANDS_KAKAN),
        _tsumo(0, "E"),
        _dahai(0, "E"),
        '{"type":"pon","actor":1,"target":0,"pai":"E","consumed":["E","E"]}',
        _dahai(1, "6m", False),
        _tsumo(2, "9p"),
        _dahai(2, "9p"),
        _tsumo(3, "9p"),
        _dahai(3, "9p"),
        _tsumo(0, "9p"),
        _dahai(0, "9p"),
        _tsumo(1, "E"),
        '{"type":"kakan","actor":1,"pai":"E","consumed":["E","E","E"]}',
    ]
    (chankan,) = GameReplay(_events(*pre, _hora(2, 1), _END_KYOKU))
    chankan.play()
    (h,) = chankan.horas
    assert h.is_chankan and h.hora_tile == "E" and not h.is_houtei and not h.is_tsumo

    (rinshan,) = GameReplay(_events(*pre, _tsumo(1, "1s"), _hora(1, 1), _END_KYOKU))
    rinshan.play()
    (h,) = rinshan.horas
    assert h.is_rinshan and h.is_tsumo and h.hora_tile == "1s" and not h.is_haitei


def test_riichi_flags():
    (kyoku,) = GameReplay(
        _events(
            _START_GAME,
            _start_kyoku(),
            '{"type":"reach","actor":0}',
            _dahai(0, "4p", False),
            '{"type":"reach_accepted","actor":0}',
            _tsumo(0, "1s"),
            _hora(0, 0, "[9000,-3000,-3000,-3000]", '["1m"]'),
            _END_KYOKU,
        )
    )
    kyoku.play()
    (h,) = kyoku.horas
    assert h.is_riichi and h.is_ippatsu
    assert h.ura_markers == ["1m"]
    assert h.kyotaku == 1


def test_haitei_and_houtei():
    # 山が尽きるまでツモ・打牌を回す（配牌 52 + 王牌 14 を除き 70 ツモ）
    def run(last: str):
        lines = [_START_GAME, _start_kyoku()]
        for i in range(70):
            lines += [_tsumo(i % 4, "9p"), _dahai(i % 4, "9p")]
        lines.pop()  # 最後の打牌を取り除く
        lines.pop()
        lines += [_tsumo(69 % 4, "9p")]
        lines += [last, _END_KYOKU]
        return _events(*lines)

    (tsumo,) = GameReplay(run(_hora(1, 1)))
    tsumo.play()
    assert tsumo.horas[0].is_haitei and not tsumo.horas[0].is_houtei

    (ron,) = GameReplay(run(_dahai(1, "9p") + "\n" + _hora(2, 1)))
    ron.play()
    assert ron.horas[0].is_houtei and not ron.horas[0].is_haitei


_HORA_GAME = (
    _START_GAME,
    _start_kyoku(1),
    _tsumo(0, "1s"),
    _hora(0, 0, "[8000,-2000,-3000,-3000]"),
    _END_KYOKU,
    _start_kyoku(2),
    _tsumo(1, "2s"),
    _END_KYOKU,
    _END_GAME,
)


def test_game_replay_is_single_use():
    game = GameReplay(_events(*_HORA_GAME))
    assert len(list(game)) == 2
    with pytest.raises(RuntimeError, match="once"):
        iter(game)
    with pytest.raises(RuntimeError, match="once"):
        list(game)


def test_game_replay_second_iter_raises_even_before_consumption():
    game = GameReplay(_events(*_HORA_GAME))
    first = iter(game)
    with pytest.raises(RuntimeError, match="once"):
        iter(game)
    assert next(first).kyoku_seq == 0


def test_kyoku_replay_is_single_use():
    kyoku = next(iter(GameReplay(_events(*_HORA_GAME))))
    steps = list(kyoku)
    assert len(steps) == 2
    with pytest.raises(RuntimeError, match="once"):
        iter(kyoku)


def test_kyoku_replay_iter_after_play_is_empty():
    kyoku = next(iter(GameReplay(_events(*_HORA_GAME))))
    kyoku.play()
    assert list(kyoku) == []  # 消費済みの局は空（例外にはしない）
    with pytest.raises(RuntimeError, match="once"):
        iter(kyoku)


def test_kyoku_replay_iter_after_partial_iteration_and_play_raises():
    kyoku = next(iter(GameReplay(_events(*_HORA_GAME))))
    for _ in kyoku:
        break
    kyoku.play()
    with pytest.raises(RuntimeError, match="once"):
        iter(kyoku)


def test_kyoku_replay_play_after_partial_iteration_continues():
    kyoku = next(iter(GameReplay(_events(*_HORA_GAME))))
    for step in kyoku:
        break
    assert step.event.type == "tsumo"
    kyoku.play()
    assert kyoku.ended and len(kyoku.horas) == 1
    assert [h.player_id for h in kyoku.state.kyoku_state.hora_players] == [0]


def test_break_at_hora_applies_pending_event():
    game = GameReplay(_events(*_HORA_GAME))
    kyokus = iter(game)
    kyoku = next(kyokus)
    for step in kyoku:
        if step.hora is not None:
            break
    # break 直後でも hora が state に反映済みで、horas と整合する
    assert len(kyoku.horas) == 1
    assert [h.player_id for h in kyoku.state.kyoku_state.hora_players] == [0]
    # 続行できる: 次の局へ進める
    nxt = next(kyokus)
    assert nxt.kyoku_seq == 1
    assert kyoku.ended
    assert [s.event.type for s in nxt] == ["tsumo"]


def test_exception_in_loop_body_applies_pending_event():
    kyoku = next(iter(GameReplay(_events(*_HORA_GAME))))
    with pytest.raises(KeyError):
        for step in kyoku:
            if step.hora is not None:
                raise KeyError("boom")
    assert [h.player_id for h in kyoku.state.kyoku_state.hora_players] == [0]
    kyoku.play()
    assert kyoku.ended


def test_saved_step_state_is_live_reference():
    kyoku = next(iter(GameReplay(_events(*_HORA_GAME))))
    saved = [step for step in kyoku]
    # state は全ステップで共有されるライブな参照で、ループ後は最終状態を指す
    assert all(s.state is kyoku.state for s in saved)
    assert kyoku.state.kyoku_state.hora_players  # 保存した state から最終状態が読める
    assert (
        len(saved[0].state.kyoku_state.hora_players) == 1
    )  # 最初のステップの state でも最終状態が見える


def test_break_with_held_iterator_needs_play_to_apply_pending():
    kyoku = next(iter(GameReplay(_events(*_HORA_GAME))))
    it = iter(kyoku)  # イテレータを保持したままなので finally は即時に動かない
    for step in it:
        if step.hora is not None:
            break
    # play() を呼ばずに読むと、最後のイベント（hora）は未適用（ドキュメントされた挙動）
    assert kyoku.state.kyoku_state.hora_players == []
    # play() で保留イベントが適用され、最終状態まで進む
    kyoku.play()
    assert [h.player_id for h in kyoku.state.kyoku_state.hora_players] == [0]
    assert len(kyoku.horas) == 1
    assert it is not None


def test_accessors_do_not_apply_pending_with_held_iterator():
    kyoku = next(iter(GameReplay(_events(*_HORA_GAME))))
    it = iter(kyoku)
    for step in it:
        if step.hora is not None:
            break
    # アクセサは保留イベントを適用しない（読むだけ）。horas は yield 時点で積まれている
    assert kyoku.ended is False and kyoku.ryukyoku_deltas is None
    assert len(kyoku.horas) == 1
    assert kyoku.state.kyoku_state.hora_players == []
    kyoku.play()
    assert kyoku.ended
    assert [h.player_id for h in kyoku.state.kyoku_state.hora_players] == [0]
    assert it is not None


def test_reading_kyoku_accessors_inside_loop_keeps_step_state_before_handle():
    kyoku = next(iter(GameReplay(_events(*_HORA_GAME))))
    seen = []
    for step in kyoku:
        # ループ内で kyoku のアクセサを読んでも、現在のイベントは適用されない
        assert kyoku.state is step.state
        _ = (kyoku.ended, kyoku.horas, kyoku.ryukyoku_deltas)
        hand = (
            step.state.tehai_state.get()[step.event.actor] if step.event.type == "tsumo" else None
        )
        seen.append((step.event.type, None if hand is None else hand.tsumo))
        if step.hora is not None:
            assert step.state.kyoku_state.hora_players == []
    assert seen[0] == ("tsumo", None)  # tsumo 処理前は tsumo 牌なし
    assert [h.player_id for h in kyoku.state.kyoku_state.hora_players] == [0]
