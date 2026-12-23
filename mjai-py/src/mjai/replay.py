"""イベント列を1局ごとに再生するプリミティブ。

``GameReplay`` はイベントを順に ``GameState.handle`` へ流し、観測する側には
「各イベントと、そのイベントを処理する前の ``GameState``」を渡す。観測側は
``GameState`` を読むだけで、``handle`` を呼ぶ必要も順序を気にする必要もない
（``handle`` は観測側のループ本体が終わってから、次のイテレーション開始時に
ライブラリが適用する）。観測側が ``GameState`` を書き換えてはならない。

- 処理前の状態: ``step.state``（そのイベントの処理中）
- 処理後の状態: 次のイテレーションの開始時、または局のループを抜けた後の
  ``kyoku.state``（同じオブジェクトが更新されている）

``step.state`` は再生中のライブな参照で、ステップ処理中のみ「処理前の状態」を指す
（全ステップで同じオブジェクトで、ループが進むと更新され、終了後は最終状態を指す）。
値を保存したいときはコピーして取り出すこと。観測側は state を変更してはならない。
ループ内で ``kyoku.state`` / ``kyoku.horas`` / ``kyoku.ended`` を読んでも ``handle`` は
適用されず、``step.state`` と同一の処理前の状態のまま（読むだけで安全）。
内側のループを ``break`` / 例外で抜けた場合は、``for`` が普通に終わる限り ``finally`` で
保留イベントが適用される。ただしイテレータを変数に保持したまま ``break`` すると
（CPython が参照を保つため ``finally`` が即時には走らない）最後のイベントが未適用なので、
``kyoku.play()`` を呼ぶこと。呼ばずに ``kyoku.state`` を読むと最後のイベントは未適用。

``GameReplay`` / ``KyokuReplay`` は1回限りのイテレータ（イベント列を消費するため）。

既知の制約: 国士無双の暗槓ロン（天鳳は認めない）の和了牌は扱わない。

使用例::

    game = GameReplay(events)
    for kyoku in game:
        for step in kyoku:
            ...  # step.event / step.state（処理前）/ step.hora を読む
        # ここで kyoku.state は局の最終状態
        ...  # kyoku.horas / kyoku.ryukyoku_deltas / kyoku.ended を読む
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator
from dataclasses import dataclass

from mjai.state.game_state import GameState
from mjai.types.common import PlayerID
from mjai.types.events import Dahai, Event, Hora, Kakan, StartGame, StartKyoku
from mjai.types.internal import Fuuro
from mjai.types.tiles import Tile


@dataclass(frozen=True, slots=True)
class HoraEvent:
    """1和了ぶんの情報。和了イベントの処理前の状態から算出する。"""

    event: Hora
    index: int  # 局内の和了の通し番号（ダブロンなら 0, 1）
    actor: PlayerID
    target: PlayerID
    is_tsumo: bool
    hora_tile: Tile
    tehai: list[Tile]  # 和了牌を含まない手牌（ツモ牌も含まない）
    fuuros: list[Fuuro]
    dora_markers: list[Tile]
    ura_markers: list[Tile]  # 立直していなければ []
    is_riichi: bool
    is_double_riichi: bool
    is_ippatsu: bool
    is_haitei: bool
    is_houtei: bool
    is_rinshan: bool
    is_chankan: bool
    player_wind: str
    round_wind: str
    honba: int
    kyotaku: int
    is_oya: bool

    @property
    def deltas(self) -> tuple[int, int, int, int]:
        return self.event.deltas

    @property
    def hand_with_hora(self) -> list[Tile]:
        """和了牌を加えた手牌（ソートしない）。"""
        return [*self.tehai, self.hora_tile]


@dataclass(slots=True)
class ReplayStep:
    """局内の1イベント。``state`` は ``event`` を処理する前の状態。

    ``state`` は全ステップで共有される可変のライブ参照（``KyokuReplay.state`` と同一）で、
    ステップ処理中のみ処理前の状態を指す。保存すると後から最終状態を指すので、
    値が必要ならコピーして取り出すこと。変更してはならない。ループ内で ``kyoku.state`` を
    読んでも同じオブジェクトで、現在のイベントは適用されない。
    """

    event: Event
    # 局内の連番。start_kyoku の次のイベントが 0。ドラ表示など全イベントを数える
    # （``actions`` テーブルの連番とは別物）
    event_seq: int
    state: GameState
    hora: HoraEvent | None  # event が hora のときだけ


def _build_hora_event(
    state: GameState, event: Hora, ron_source: Dahai | Kakan | None, index: int
) -> HoraEvent:
    """和了イベントの処理前の状態から ``HoraEvent`` を作る。

    ``ron_source`` は直近の dahai / kakan（hora を挟んでも保持。ダブロン対応）。
    """
    ks = state.kyoku_state
    actor = event.actor
    is_tsumo = actor == event.target
    hand = state.tehai_state.get()[actor]

    if is_tsumo and hand.tsumo is not None:
        hora_tile = hand.tsumo
    elif ron_source is not None:
        hora_tile = ron_source.pai
    else:
        hora_tile = ks.last_pai

    is_riichi, is_double_riichi, is_ippatsu = False, False, False
    for player in ks.riichi_players:
        if player.player_id == actor:
            is_riichi, is_double_riichi, is_ippatsu = (
                True,
                player.is_double_riichi,
                player.is_ippatsu,
            )
            break

    is_chankan = not is_tsumo and ron_source is not None and ron_source.type == "kakan"
    is_rinshan = is_tsumo and ks.after_kan
    # 嶺上ツモも山を1枚消費する（王牌補充）ため remaining は全ツモ数ベース
    wall_empty = state.kawa_state.remaining == 0

    return HoraEvent(
        event=event,
        index=index,
        actor=actor,
        target=event.target,
        is_tsumo=is_tsumo,
        hora_tile=hora_tile,
        tehai=list(hand.tehai),
        fuuros=list(hand.fuuros),
        dora_markers=list(state.dora_state.get()),
        ura_markers=list(event.ura_markers) if is_riichi else [],
        is_riichi=is_riichi,
        is_double_riichi=is_double_riichi,
        is_ippatsu=is_ippatsu,
        is_haitei=is_tsumo and wall_empty and not is_rinshan,
        # 河底は山が尽きた後の最後の打牌へのロン。嶺上ツモ後の打牌も含む（天鳳は河底を付与する。実データで確認）。槍槓は除く
        is_houtei=not is_tsumo and wall_empty and not is_chankan,
        is_rinshan=is_rinshan,
        is_chankan=is_chankan,
        player_wind=ks.wind(actor),
        round_wind=ks.bakaze,
        honba=ks.honba,
        kyotaku=ks.kyotaku,
        is_oya=actor == ks.oya,
    )


class KyokuReplay:
    """1局ぶんの再生。イテレートすると ``ReplayStep`` を返す。

    ``start_kyoku`` の次のイベントから ``end_kyoku``（または次の ``start_kyoku`` /
    イベント列の終わり）の手前までが対象。``end_kyoku`` / ``start_game`` /
    ``end_game`` は ``ReplayStep`` にもならず ``handle`` にも渡さない。

    イテレートは1回限り。``__iter__`` を既に呼んでいれば（読み終えていても、途中で
    ``break`` していても）2回目は ``RuntimeError``。黙って空や途中からのイテレータを
    返すと取りこぼしに気づけないため。一方 ``__iter__`` を呼ぶ前に ``play()`` で
    （``GameReplay`` が次局へ進むときの自動再生を含む）最終状態まで進めた局は、
    「ステップ未取得の消費済みの局」として空のイテレータを返す（例外にはしない。
    ``list(game)`` で局を集めた後に各局を触っても壊れないようにするため）。
    ``play()`` は部分的にイテレートした後の続行にも使える。内側ループを ``break`` /
    例外で抜けた場合は保留イベントを適用してから抜ける（``finally``）。ただしイテレータを
    変数に保持したまま ``break`` した場合は ``finally`` が即時に走らないので、``state`` を
    読む前に ``play()`` を呼ぶこと（呼ばないと最後のイベントは未適用）。

    ``state`` / ``horas`` / ``ryukyoku_deltas`` / ``ended`` は読んでも ``handle`` を適用しない
    ライブな参照を返す。ループ内で読んでも ``step.state`` は処理前のまま。
    """

    def __init__(self, game: GameReplay, start: StartKyoku, kyoku_seq: int) -> None:
        self._game = game
        self._pending: Event | None = None  # yield 済みで handle 待ちのイベント
        self._finished = False
        self._iterated = False
        self._ron_source: Dahai | Kakan | None = None
        self._event_seq = 0
        self.start = start
        self.kyoku_seq = kyoku_seq  # start_kyoku の連番（0 始まり）
        self._state = GameState(start)
        self._horas: list[HoraEvent] = []
        self._ryukyoku_deltas: tuple[int, int, int, int] | None = None
        self._ended = False

    # 公開アクセサ。ライブな参照を返すだけで ``handle`` は適用しない（ループ内で読んでも
    # ``step.state`` は処理前のまま）。``break`` 後にイテレータを変数に保持している場合は
    # ``play()`` を呼ぶと保留イベントが適用される。
    @property
    def state(self) -> GameState:
        return self._state

    @property
    def horas(self) -> list[HoraEvent]:
        return self._horas

    @property
    def ryukyoku_deltas(self) -> tuple[int, int, int, int] | None:
        return self._ryukyoku_deltas

    @property
    def ended(self) -> bool:
        """end_kyoku で閉じたか（False なら途中で打ち切られた局）。"""
        return self._ended

    def _flush(self) -> None:
        """yield 済みで未適用のイベントを state に適用する。"""
        if self._pending is not None:
            event, self._pending = self._pending, None  # handle が例外でも二重適用しない
            self._state.handle(event)

    def _advance(self) -> ReplayStep | None:
        self._flush()
        if self._finished:
            return None

        for event in self._game._events:
            if event.type == "start_game":
                self._game.start_game = event
                continue
            if event.type == "end_game":
                continue
            if event.type == "start_kyoku":
                self._game._carry = event
                break
            if event.type == "end_kyoku":
                self._ended = True
                break

            hora: HoraEvent | None = None
            if event.type == "hora":
                hora = _build_hora_event(self._state, event, self._ron_source, len(self._horas))
                self._horas.append(hora)
            elif event.type == "ryukyoku":
                self._ryukyoku_deltas = event.deltas
            elif event.type == "dahai" or event.type == "kakan":
                self._ron_source = event

            step = ReplayStep(event, self._event_seq, self._state, hora)
            self._event_seq += 1
            self._pending = event
            return step

        self._finished = True
        return None

    def __iter__(self) -> Iterator[ReplayStep]:
        if self._iterated:
            raise RuntimeError("KyokuReplay can be iterated only once (already iterated)")
        self._iterated = True
        return self._steps()

    def _steps(self) -> Iterator[ReplayStep]:
        try:
            while (step := self._advance()) is not None:
                yield step
        finally:
            # break / 例外 / close で抜けても保留イベントを適用し、state と horas を整合させる
            self._flush()

    def play(self) -> None:
        """局を最後まで再生する（``state`` を最終状態にする）。ステップを読まない観測側用。

        部分的にイテレートした後の続行にも使える。
        """
        while self._advance() is not None:
            pass


class GameReplay:
    """イベント列を1局ごとに再生する。イテレートすると ``KyokuReplay`` を返す。

    - ``start_kyoku`` が来るたびに新しい ``GameState`` を持つ ``KyokuReplay`` を作る
    - 最初の ``start_kyoku`` より前のイベントは（``start_game`` を除き）無視する
    - ``start_game`` は局に属さないイベントとして ``start_game`` 属性に保持する
      （複数あれば最後のもの。イテレーションが進むまで ``None``）
    - 前の局を読み終えていなくても、次の局へ進むときに自動で最後まで再生する
    - 1回限りのイテレータ。2回目の ``__iter__`` は ``RuntimeError``
    - ``strict=True`` のとき、最初の ``start_kyoku`` より前に ``end_kyoku`` が来たら ``ValueError``
    """

    def __init__(self, events: Iterable[Event], *, strict: bool = False) -> None:
        self._events: Iterator[Event] = iter(events)
        self._strict = strict
        self._iterated = False
        self._carry: StartKyoku | None = None  # 局の終端で先読みした start_kyoku
        self.start_game: StartGame | None = None

    def _next_start(self, seen_kyoku: bool) -> StartKyoku | None:
        if self._carry is not None:
            start, self._carry = self._carry, None
            return start
        for event in self._events:
            if event.type == "start_kyoku":
                return event
            if event.type == "start_game":
                self.start_game = event
            elif event.type == "end_kyoku" and self._strict and not seen_kyoku:
                raise ValueError("end_kyoku received before start_kyoku")
        return None

    def __iter__(self) -> Iterator[KyokuReplay]:
        if self._iterated:
            raise RuntimeError("GameReplay can be iterated only once")
        self._iterated = True
        return self._kyokus()

    def _kyokus(self) -> Iterator[KyokuReplay]:
        kyoku_seq = -1
        previous: KyokuReplay | None = None
        while True:
            if previous is not None:
                previous.play()
            start = self._next_start(kyoku_seq >= 0)
            if start is None:
                return
            kyoku_seq += 1
            previous = KyokuReplay(self, start, kyoku_seq)
            yield previous
