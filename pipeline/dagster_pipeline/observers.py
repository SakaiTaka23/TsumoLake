"""Silver の列のための「分析用の派生値」を再生中に集計する観測クラス。

``mjai.state`` はルール判定に必要な状態だけを持つ。巡目・カン数・鳴かれた捨牌など
Silver の列のためだけの値は、``mjai.replay`` の ``ReplayStep``（処理前の ``GameState`` と
``event``）を1つずつ受け取って集計するこちら側で持つ。``GameState`` は読むだけで書き換えない。

新しい特徴量を足したいときは、State を変えずにここへ観測クラスを足す。
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator

from mjai.replay import ReplayStep


class KyokuStats:
    """1局ぶんの派生値。局ごとに作り直す。

    ``observe(step)`` は ``step.event`` を処理した後の値に更新する。ステップ処理中に
    ``junme`` などを読むと「そのイベントを処理する前の値」になるよう、``observe`` は
    ステップの最後に呼ぶ。``watch`` を使うと ``continue`` / 例外で本体を抜けても
    呼び忘れない::

        stats = KyokuStats()
        for step in stats.watch(kyoku):
            ...  # stats.junme は step.event の処理前の値

    ``break`` や例外でループ本体が最後まで実行されないステップは ``observe`` されない。
    ``process_game`` などの完走する処理では問題にならない。
    """

    def __init__(self) -> None:
        # 親の打牌回数（全員共通の局の進行度。一般の「自分の何巡目か」とは異なり、
        # 鳴きが入ると各自の打牌数より少なくなりうる。actor 本人の巡目は actions.actor_junme）
        self.junme = 0
        self.kan_count = 0  # ankan / daiminkan / kakan の回数
        # reach_accepted ごとの、その時点の junme（``KyokuState.riichi_players`` と同じ順）
        self.riichi_junme: list[int] = []
        # 立直宣言牌の河上の位置（宣言牌なら河のインデックス）。立直していなければ None
        self.riichi_index: list[int | None] = [None] * 4
        # 河の持ち主ごとの (discard_seq, 鳴いた/ロンした人, 種別: chi/pon/daiminkan/ron)
        self.naki_calls: list[list[tuple[int, int, str]]] = [[] for _ in range(4)]
        self._riichi_declared = False  # reach 後、次の dahai までの間 True

    def observe(self, step: ReplayStep) -> None:
        """``step.event`` を反映する。``step.state`` は処理前の状態。"""
        event = step.event
        state = step.state
        etype = event.type

        if etype == "dahai":
            if event.actor == state.kyoku_state.oya:
                self.junme += 1
            if self._riichi_declared:
                self.riichi_index[event.actor] = len(
                    state.kawa_state.get_kawas()[event.actor].sutehai
                )
            self._riichi_declared = False
        elif etype == "reach":
            self._riichi_declared = True
        elif etype == "reach_accepted":
            self._riichi_declared = False
            self.riichi_junme.append(self.junme)
        elif etype in ("ankan", "daiminkan", "kakan"):
            self.kan_count += 1

        if etype in ("chi", "pon", "daiminkan"):
            self._record_call(step, event.target, event.actor, etype)
        elif etype == "hora" and event.target != event.actor:
            self._record_call(step, event.target, event.actor, "ron")

    def _record_call(self, step: ReplayStep, target: int, caller: int, call_type: str) -> None:
        discard_seq = len(step.state.kawa_state.get_kawas()[target].sutehai) - 1
        self.naki_calls[target].append((discard_seq, caller, call_type))

    def watch(self, steps: Iterable[ReplayStep]) -> Iterator[ReplayStep]:
        """``steps`` を素通しし、本体の処理が終わるたびに ``observe`` を呼ぶ。"""
        for step in steps:
            yield step
            self.observe(step)
