"""シャンテン数・有効牌（受け入れ）の計算。

計算本体は ``riichienv.calculate_shanten``（Rust 実装）に委ね、このモジュールは
MJAI 表記 ⇔ 34 種インデックス ⇔ 136 牌 ID の変換と、有効牌・打牌候補の評価を担う。

- 手牌は 34 種ごとの枚数配列（``counts``、長さ 34）で扱う。赤五は通常の五と同じ種類。
- ``riichienv`` は 136 牌 ID のリストを受け取り、不正な入力（同一 ID の重複など）で
  Rust 側が panic する（``PanicException`` は ``Exception`` を継承しない）。そのため
  ``counts`` から重複のない ID 列を組み立て、枚数・合計を事前に検証してから渡す。
- 副露がある手（10 / 7 / 4 / 1 枚、またはその +1 枚）もそのまま渡せる。
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass

import riichienv  # type: ignore[import-untyped]

NUM_KINDS = 34

#: 34 種インデックス順の MJAI 表記（赤なし）
KIND_TILES: tuple[str, ...] = tuple(
    [f"{n}{suit}" for suit in "mps" for n in range(1, 10)] + ["E", "S", "W", "N", "P", "F", "C"]
)

_KIND_INDEX: dict[str, int] = {t: i for i, t in enumerate(KIND_TILES)}
# 赤五: tenhou-to-mjai / mjai-py 表記（5mr）と mjai-ts / Silver 表記（0m）の両方を受け付ける
_KIND_INDEX.update({"5mr": 4, "5pr": 13, "5sr": 22, "0m": 4, "0p": 13, "0s": 22})

_YAOCHU: tuple[int, ...] = (0, 8, 9, 17, 18, 26, 27, 28, 29, 30, 31, 32, 33)


def tile_kind(tile: str) -> int:
    """MJAI 表記の牌を 34 種インデックス（0〜33）に変換する。"""
    try:
        return _KIND_INDEX[tile]
    except KeyError:
        raise ValueError(f"不正な牌表記: {tile!r}") from None


def to_counts(tiles: Iterable[str]) -> list[int]:
    """牌のリストを 34 種ごとの枚数配列に変換する。"""
    counts = [0] * NUM_KINDS
    for t in tiles:
        counts[tile_kind(t)] += 1
    return counts


def _to_tids(counts: Sequence[int]) -> list[int]:
    if len(counts) != NUM_KINDS:
        raise ValueError(f"counts の長さは {NUM_KINDS} である必要がある: {len(counts)}")
    total = 0
    tids: list[int] = []
    for kind, c in enumerate(counts):
        if c < 0 or c > 4:
            raise ValueError(f"{KIND_TILES[kind]} の枚数が不正: {c}")
        total += c
        base = kind * 4
        tids.extend(range(base, base + c))
    if total == 0 or total > 14 or total % 3 == 0:
        raise ValueError(f"手牌の枚数が不正（3n+1 か 3n+2 で 14 枚以下）: {total}")
    return tids


def shanten_counts(counts: Sequence[int]) -> int:
    """枚数配列のシャンテン数を返す（-1=和了形、0=聴牌）。

    3n+2 枚の手では「最善の 1 枚を切ったときの」シャンテン数になる。
    通常形・七対子・国士無双の最小値（副露がある枚数では七対子・国士は考慮されない）。
    """
    return riichienv.calculate_shanten(_to_tids(counts))


def shanten(tiles: Iterable[str]) -> int:
    """MJAI 表記の手牌（副露を除く）のシャンテン数を返す。"""
    return shanten_counts(to_counts(tiles))


def _candidate_kinds(counts: Sequence[int]) -> set[int]:
    """シャンテン数を下げうる牌の候補（手牌と同種・同色 ±2 以内の数牌、么九牌）。

    手牌のどの牌とも同種でなく、同色 ±2 以内にもない中張牌は、足しても面子・塔子・対子を
    作れず国士の種類も増やさないため、シャンテン数を下げない（字牌は全て么九なので常に候補）。
    """
    cands: set[int] = set(_YAOCHU)
    for kind, c in enumerate(counts):
        if c == 0:
            continue
        cands.add(kind)
        if kind < 27:
            suit_base = kind - kind % 9
            for d in (-2, -1, 1, 2):
                k = kind + d
                if suit_base <= k < suit_base + 9:
                    cands.add(k)
    return cands


@dataclass(frozen=True)
class Ukeire:
    """3n+1 枚の手の有効牌（引くとシャンテン数が下がる牌）。"""

    shanten: int
    kinds: tuple[int, ...]
    """有効牌の 34 種インデックス（昇順）。残り枚数が 0 の種類も含む。"""
    count: int
    """有効牌の残り枚数の合計（``seen`` に基づく）。"""
    count_visible: int | None
    """``seen_visible`` を渡したときの残り枚数の合計。"""

    @property
    def tiles(self) -> list[str]:
        return [KIND_TILES[k] for k in self.kinds]


def _remaining(kinds: Iterable[int], seen: Sequence[int]) -> int:
    return sum(max(0, 4 - seen[k]) for k in kinds)


def ukeire_counts(
    counts: Sequence[int],
    seen: Sequence[int] | None = None,
    seen_visible: Sequence[int] | None = None,
) -> Ukeire:
    """3n+1 枚の手の有効牌を返す。

    Args:
        counts: 手牌（副露を除く）の枚数配列。合計は 3n+1。
        seen: 理論枚数の計算で「使用済み」とみなす枚数。省略時は ``counts``。
        seen_visible: 見えている牌（河・副露・ドラ表示牌・自分の手牌）の枚数。
            渡したときだけ ``count_visible`` を計算する。
    """
    base = list(counts)
    tids = _to_tids(base)  # 検証はここで 1 回だけ行う
    if len(tids) % 3 != 1:
        raise ValueError(f"有効牌の計算は 3n+1 枚の手が対象: {len(tids)}")
    s = riichienv.calculate_shanten(tids)
    kinds: list[int] = []
    for k in sorted(_candidate_kinds(base)):
        c = base[k]
        if c >= 4:
            continue
        # 136 牌 ID は種類 k の (c+1) 枚目 = k*4+c。重複しないので riichienv に安全に渡せる
        if riichienv.calculate_shanten([*tids, k * 4 + c]) < s:
            kinds.append(k)
    seen = counts if seen is None else seen
    return Ukeire(
        shanten=s,
        kinds=tuple(kinds),
        count=_remaining(kinds, seen),
        count_visible=None if seen_visible is None else _remaining(kinds, seen_visible),
    )


def ukeire(tiles: Iterable[str]) -> Ukeire:
    """MJAI 表記の 3n+1 枚の手の有効牌を返す（理論枚数 = 4 − 自分の手牌）。"""
    return ukeire_counts(to_counts(tiles))


@dataclass(frozen=True)
class DiscardEval:
    """3n+2 枚の手から 1 種を切ったときの評価。"""

    kind: int
    ukeire: Ukeire

    @property
    def tile(self) -> str:
        return KIND_TILES[self.kind]

    @property
    def shanten_after(self) -> int:
        return self.ukeire.shanten


def evaluate_discards(
    counts: Sequence[int],
    seen_visible: Sequence[int] | None = None,
    forbidden: Iterable[int] = (),
    keep_shanten_only: bool = False,
) -> list[DiscardEval]:
    """3n+2 枚の手について、切れる牌の種類ごとに打牌後のシャンテン数と有効牌を返す。

    理論枚数は打牌前の 3n+2 枚（切った牌を含む）を使用済みとして数える（天鳳の牌理と同じ）。

    Args:
        counts: 打牌前の手牌（副露を除く）の枚数配列。合計は 3n+2。
        seen_visible: 見えている牌の枚数（自分の打牌前の手牌を含む）。
        forbidden: 切れない牌の種類（食い替え禁止など）。
        keep_shanten_only: True なら、シャンテン数が戻る打牌（打牌前のシャンテン数より
            打牌後が大きくなるもの）を結果から除き、その有効牌計算を省く。
            打牌前が和了形（-1）の場合は聴牌（0）を保つ打牌を残す。
    """
    tids = _to_tids(counts)
    if len(tids) % 3 != 2:
        raise ValueError(f"打牌前の手牌は 3n+2 枚である必要がある: {len(tids)}")
    # 和了形（-1）は打牌すると必ず 0 以上になるため、基準は 0 に切り上げる
    # （和了せずに切る場合は、聴牌を保つ打牌群を「最善」とみなす）
    target = max(riichienv.calculate_shanten(tids), 0) if keep_shanten_only else None
    forbidden_set = set(forbidden)
    results: list[DiscardEval] = []
    after = list(counts)
    for k in range(NUM_KINDS):
        if counts[k] == 0 or k in forbidden_set:
            continue
        after[k] -= 1
        if target is None or shanten_counts(after) == target:
            results.append(DiscardEval(kind=k, ukeire=ukeire_counts(after, counts, seen_visible)))
        after[k] += 1
    return results


def kuikae_forbidden(pai: str, consumed: Sequence[str], call_type: str) -> set[int]:
    """チー・ポン直後に切れない牌の種類（現物・筋の食い替え。天鳳ルール）。"""
    called = tile_kind(pai)
    forbidden = {called}
    if call_type == "chi" and called < 27:
        others = sorted(tile_kind(t) for t in consumed)
        num = called % 9
        if others == [called + 1, called + 2] and num <= 5:
            forbidden.add(called + 3)
        elif others == [called - 2, called - 1] and num >= 3:
            forbidden.add(called - 3)
    return forbidden
